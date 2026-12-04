// Copyright 2026 The Agent Substrate Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Shared fixed-delay deadline timer for request-body buffering.
//!
//! A `FilterConfig` with body caching enabled runs one timer thread. Every
//! item waits the same delay, and its deadline is set under the queue mutex, so
//! deadlines never decrease along the queue and a [`VecDeque`] keeps them in
//! order.
//!
//! Dropping a [`TimerHandle`] cancels its wakeup without taking the mutex.
//! Dropping the [`BodyTimer`] stops and joins the thread. Envoy ignores a
//! wakeup for a filter that is gone.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use envoy_proxy_dynamic_modules_rust_sdk::EnvoyHttpFilterScheduler;

/// Queue length at which `schedule` first drops cancelled items, so a long
/// delay doesn't keep every cancelled scheduler until its deadline.
const COMPACT_THRESHOLD: usize = 4096;

struct Item {
  deadline: Instant,
  cancelled: Arc<AtomicBool>,
  scheduler: Box<dyn EnvoyHttpFilterScheduler>,
  event_id: u64,
}

struct Queue {
  items: VecDeque<Item>,
  /// Queue length at which `schedule` next drops cancelled items.
  compact_at: usize,
  stopped: bool,
}

struct Shared {
  queue: Mutex<Queue>,
  wake: Condvar,
}

/// Cancels a scheduled wakeup when dropped.
pub struct TimerHandle {
  cancelled: Arc<AtomicBool>,
}

impl Drop for TimerHandle {
  fn drop(&mut self) {
    self.cancelled.store(true, Ordering::Release);
  }
}

/// Fixed-delay timer thread shared by the streams of a
/// [`crate::config::FilterConfig`].
pub struct BodyTimer {
  delay: Duration,
  shared: Arc<Shared>,
  thread: Option<JoinHandle<()>>,
}

impl BodyTimer {
  pub fn new(delay: Duration) -> Self {
    let shared = Arc::new(Shared {
      queue: Mutex::new(Queue {
        items: VecDeque::new(),
        compact_at: COMPACT_THRESHOLD,
        stopped: false,
      }),
      wake: Condvar::new(),
    });
    let thread_shared = Arc::clone(&shared);
    let thread = thread::Builder::new()
      .name("ate-body-timer".to_string())
      .spawn(move || run(&thread_shared))
      .expect("spawn ingress-cache body timer thread");
    Self {
      delay,
      shared,
      thread: Some(thread),
    }
  }

  /// Schedules `scheduler.commit(event_id)` after the delay, unless the
  /// returned [`TimerHandle`] is dropped first.
  pub fn schedule(
    &self,
    scheduler: Box<dyn EnvoyHttpFilterScheduler>,
    event_id: u64,
  ) -> TimerHandle {
    let cancelled = Arc::new(AtomicBool::new(false));
    let mut queue = self.shared.queue.lock().unwrap();
    if queue.items.len() >= queue.compact_at {
      queue
        .items
        .retain(|item| !item.cancelled.load(Ordering::Acquire));
      queue.compact_at = (queue.items.len() * 2).max(COMPACT_THRESHOLD);
    }
    // The thread sleeps without a deadline only while the queue is empty.
    if queue.items.is_empty() {
      self.shared.wake.notify_one();
    }
    queue.items.push_back(Item {
      deadline: Instant::now() + self.delay,
      cancelled: Arc::clone(&cancelled),
      scheduler,
      event_id,
    });
    TimerHandle { cancelled }
  }
}

impl Drop for BodyTimer {
  fn drop(&mut self) {
    self.shared.queue.lock().unwrap().stopped = true;
    self.shared.wake.notify_one();
    if let Some(thread) = self.thread.take() {
      let _ = thread.join();
    }
  }
}

/// Commits each item at its deadline, skipping cancelled ones, until stopped.
fn run(shared: &Shared) {
  let mut queue = shared.queue.lock().unwrap();
  while !queue.stopped {
    let front = queue
      .items
      .front()
      .map(|item| (item.cancelled.load(Ordering::Acquire), item.deadline));
    let now = Instant::now();
    queue = match front {
      None => {
        queue.compact_at = COMPACT_THRESHOLD;
        shared.wake.wait(queue).unwrap()
      }
      Some((false, deadline)) if deadline > now => {
        shared.wake.wait_timeout(queue, deadline - now).unwrap().0
      }
      Some((cancelled, _)) => {
        let item = queue.items.pop_front().expect("front item");
        if cancelled {
          queue
        } else {
          // Commit without the lock, so worker threads can keep scheduling.
          drop(queue);
          item.scheduler.commit(item.event_id);
          shared.queue.lock().unwrap()
        }
      }
    };
  }
}

// ==========================================
// Tests
// ==========================================

#[cfg(test)]
mod tests {
  use super::*;
  use std::sync::mpsc;

  struct ChannelScheduler {
    tx: mpsc::Sender<u64>,
  }

  impl EnvoyHttpFilterScheduler for ChannelScheduler {
    fn commit(&self, event_id: u64) {
      let _ = self.tx.send(event_id);
    }
  }

  fn scheduler(tx: &mpsc::Sender<u64>) -> Box<ChannelScheduler> {
    Box::new(ChannelScheduler { tx: tx.clone() })
  }

  #[test]
  fn test_fires_in_fifo_order() {
    let timer = BodyTimer::new(Duration::from_millis(10));
    let (tx, rx) = mpsc::channel();
    let _handles = [10, 20, 30].map(|id| timer.schedule(scheduler(&tx), id));
    let fired = [(); 3].map(|()| rx.recv_timeout(Duration::from_secs(1)).unwrap());
    assert_eq!(fired, [10, 20, 30]);
  }

  #[test]
  fn test_dropped_handle_does_not_fire() {
    let timer = BodyTimer::new(Duration::from_millis(10));
    let (tx, rx) = mpsc::channel();
    drop(timer.schedule(scheduler(&tx), 1));
    let _handle = timer.schedule(scheduler(&tx), 2);
    assert_eq!(rx.recv_timeout(Duration::from_secs(1)).unwrap(), 2);
    assert!(rx.try_recv().is_err());
  }

  #[test]
  fn test_drop_joins_with_pending_items() {
    let (tx, rx) = mpsc::channel();
    let timer = BodyTimer::new(Duration::from_secs(60));
    let _pending = timer.schedule(scheduler(&tx), 99);
    drop(timer);
    assert!(rx.try_recv().is_err());
  }

  #[test]
  fn test_compacts_cancelled_items_at_threshold() {
    let timer = BodyTimer::new(Duration::from_secs(60));
    let (tx, _rx) = mpsc::channel();
    // A live item at the front keeps the thread from dropping the cancelled ones.
    let _front = timer.schedule(scheduler(&tx), 0);
    for _ in 1..COMPACT_THRESHOLD {
      drop(timer.schedule(scheduler(&tx), 1));
    }
    let _back = timer.schedule(scheduler(&tx), 2);
    assert_eq!(timer.shared.queue.lock().unwrap().items.len(), 2);
  }
}
