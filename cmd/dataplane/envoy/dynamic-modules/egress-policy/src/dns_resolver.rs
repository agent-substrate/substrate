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

//! Forwards DNS queries for allowed names to the upstream resolvers.
//!
//! Envoy gives an HTTP filter no way to send a DNS query, so the module owns
//! the sockets. The request path stays on the Envoy worker thread: it
//! registers the query and sends the datagram itself. Background threads only
//! receive answers, expire queries, and retry truncated answers over TCP.
//!
//! - One connected UDP socket per nameserver, so the kernel drops datagrams
//!   from any other address.
//! - In-flight queries live in a table sharded by transaction ID. Workers
//!   rarely contend, and no lock is held across a call back into the filter.
//! - A query is sent to the first nameserver. It moves to the next one when
//!   an attempt times out or the answer is SERVFAIL, NOTIMP or REFUSED, the
//!   same rule atunnel's relay applies. It fails when the total timeout ends.
//! - An answer with the TC bit is retried over TCP on a small fixed pool.

use std::cell::Cell;
use std::collections::HashMap;
use std::hash::{BuildHasher, RandomState};
use std::io::{self, Read, Write};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, TcpStream, UdpSocket};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{sync_channel, Receiver, RecvTimeoutError, SyncSender};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::{Duration, Instant};

use crate::dns_wire::{self, Query, HEADER_LEN};

/// Number of shards of the in-flight table.
const SHARDS: usize = 16;

/// How many random transaction IDs to try before giving up on a query.
const ID_PROBES: usize = 32;

/// How long a background thread blocks before it checks for shutdown.
const POLL_INTERVAL: Duration = Duration::from_millis(200);

/// Bound on a blocked UDP send. A full socket buffer is rare; when it
/// happens the attempt is lost and the retry timer sends it again.
const SEND_TIMEOUT: Duration = Duration::from_millis(2);

/// Why a lookup produced no answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Failure {
  /// No nameserver is configured.
  NoUpstream,
  /// Too many lookups are in flight.
  Overloaded,
  /// No usable answer arrived within the total timeout.
  Timeout,
  /// The TCP retry of a truncated answer failed.
  Tcp,
}

/// Result of a lookup.
#[derive(Debug, PartialEq, Eq)]
pub enum Outcome {
  /// The upstream's response, carrying the transaction ID of the query.
  Answer(Vec<u8>),
  Failed(Failure),
}

/// Called once, from a resolver thread, when a lookup finishes. Not called
/// for a cancelled lookup.
pub type Completion = Box<dyn FnOnce(Outcome) + Send + 'static>;

/// Resolver configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Settings {
  /// Nameservers in the order they are tried.
  pub upstreams: Vec<SocketAddr>,
  /// How long to wait for one nameserver before trying the next.
  pub attempt_timeout: Duration,
  /// How long a lookup may take in total.
  pub total_timeout: Duration,
  /// Lookups in flight beyond this fail at once.
  pub max_pending: usize,
  /// Threads that retry truncated answers over TCP.
  pub tcp_workers: usize,
  /// Truncated answers that may wait for a TCP thread.
  pub tcp_queue: usize,
}

impl Settings {
  pub fn new(upstreams: Vec<SocketAddr>) -> Self {
    Self {
      upstreams,
      attempt_timeout: Duration::from_secs(1),
      // Below the 5 s atunnel waits for the PEP, so a slow resolver reaches
      // the actor as this gateway's SERVFAIL and not as atunnel's timeout.
      total_timeout: Duration::from_secs(4),
      max_pending: 16384,
      tcp_workers: 2,
      tcp_queue: 64,
    }
  }
}

/// Identifies an in-flight lookup for [`Resolver::cancel`].
#[derive(Debug, Clone, Copy)]
pub struct Ticket {
  id: u16,
  token: u64,
}

struct Pending {
  token: u64,
  /// Transaction ID the client sent, restored in the answer.
  client_id: u16,
  /// The query with the upstream transaction ID.
  query: Vec<u8>,
  question: Query,
  upstream: usize,
  tries: usize,
  attempt_deadline: Instant,
  deadline: Instant,
  done: Completion,
}

struct TcpJob {
  upstream: SocketAddr,
  client_id: u16,
  query: Vec<u8>,
  question: Query,
  deadline: Instant,
  done: Completion,
}

struct Inner {
  settings: Settings,
  sockets: Vec<UdpSocket>,
  shards: Vec<Mutex<HashMap<u16, Pending>>>,
  pending: AtomicUsize,
  next_token: AtomicU64,
  shutdown: AtomicBool,
  tcp_jobs: SyncSender<TcpJob>,
}

/// A running resolver. Dropping the last handle stops its threads.
pub struct Resolver {
  inner: Arc<Inner>,
}

impl Drop for Resolver {
  fn drop(&mut self) {
    self.inner.shutdown.store(true, Ordering::Relaxed);
  }
}

thread_local! {
  static ID_SOURCE: (RandomState, Cell<u64>) = (RandomState::new(), Cell::new(0));
}

/// A transaction ID an off-path sender cannot predict: SipHash of a counter
/// under a random per-thread key.
fn random_id() -> u16 {
  ID_SOURCE.with(|(state, counter)| {
    let n = counter.get();
    counter.set(n.wrapping_add(1));
    state.hash_one(n) as u16
  })
}

fn is_failover_rcode(rcode: u8) -> bool {
  // SERVFAIL, NOTIMP, REFUSED: this server could not answer, another might.
  matches!(rcode, 2 | 4 | 5)
}

impl Resolver {
  /// Opens a socket to each nameserver and starts the background threads.
  pub fn start(settings: Settings) -> io::Result<Self> {
    let mut sockets = Vec::with_capacity(settings.upstreams.len());
    for addr in &settings.upstreams {
      let local: SocketAddr = match addr {
        SocketAddr::V4(_) => (Ipv4Addr::UNSPECIFIED, 0).into(),
        SocketAddr::V6(_) => (Ipv6Addr::UNSPECIFIED, 0).into(),
      };
      let socket = UdpSocket::bind(local)?;
      socket.connect(addr)?;
      socket.set_read_timeout(Some(POLL_INTERVAL))?;
      socket.set_write_timeout(Some(SEND_TIMEOUT))?;
      sockets.push(socket);
    }
    let receivers = sockets
      .iter()
      .map(UdpSocket::try_clone)
      .collect::<io::Result<Vec<_>>>()?;

    let (tcp_jobs, tcp_queue) = sync_channel(settings.tcp_queue);
    let tcp_workers = settings.tcp_workers;
    let inner = Arc::new(Inner {
      settings,
      sockets,
      shards: (0 .. SHARDS).map(|_| Mutex::new(HashMap::new())).collect(),
      pending: AtomicUsize::new(0),
      next_token: AtomicU64::new(0),
      shutdown: AtomicBool::new(false),
      tcp_jobs,
    });

    for (i, socket) in receivers.into_iter().enumerate() {
      let inner = Arc::clone(&inner);
      std::thread::Builder::new()
        .name(format!("ate-dns-recv-{i}"))
        .spawn(move || inner.receive_loop(i, socket))?;
    }
    {
      let inner = Arc::clone(&inner);
      std::thread::Builder::new()
        .name("ate-dns-timer".to_string())
        .spawn(move || inner.timer_loop())?;
    }
    let tcp_queue = Arc::new(Mutex::new(tcp_queue));
    for i in 0 .. tcp_workers {
      let inner = Arc::clone(&inner);
      let queue = Arc::clone(&tcp_queue);
      std::thread::Builder::new()
        .name(format!("ate-dns-tcp-{i}"))
        .spawn(move || inner.tcp_loop(queue))?;
    }
    Ok(Self { inner })
  }

  /// Returns the resolver for `settings`, starting one if none is running.
  /// The two stages of the DoH filter have equal settings and share one.
  pub fn shared(settings: &Settings) -> io::Result<Arc<Self>> {
    static RUNNING: OnceLock<Mutex<Vec<(Settings, Weak<Resolver>)>>> = OnceLock::new();
    let mut running = RUNNING
      .get_or_init(|| Mutex::new(Vec::new()))
      .lock()
      .unwrap_or_else(|e| e.into_inner());
    running.retain(|(_, resolver)| resolver.strong_count() > 0);
    if let Some(found) = running
      .iter()
      .find(|(s, _)| s == settings)
      .and_then(|(_, resolver)| resolver.upgrade())
    {
      return Ok(found);
    }
    let resolver = Arc::new(Self::start(settings.clone())?);
    running.push((settings.clone(), Arc::downgrade(&resolver)));
    Ok(resolver)
  }

  /// Sends `query`, whose question is `question`, and calls `done` with the
  /// result. An `Err` means nothing was sent and `done` will not be called.
  pub fn submit(&self, query: &[u8], question: &Query, done: Completion) -> Result<Ticket, Failure> {
    self.inner.submit(query, question, done)
  }

  /// Forgets a lookup whose stream ended. Its completion is not called
  /// unless the answer is already being delivered.
  pub fn cancel(&self, ticket: Ticket) {
    self.inner.cancel(ticket);
  }

  /// Number of lookups in flight.
  #[cfg(test)]
  pub fn pending(&self) -> usize {
    self.inner.pending.load(Ordering::Relaxed)
  }
}

impl Inner {
  fn shard(&self, id: u16) -> std::sync::MutexGuard<'_, HashMap<u16, Pending>> {
    // A panic while the lock is held cannot leave the map inconsistent:
    // every mutation is a single insert or remove.
    self.shards[usize::from(id) % SHARDS]
      .lock()
      .unwrap_or_else(|e| e.into_inner())
  }

  fn send(&self, pending: &Pending) {
    // A failed send is not reported: the attempt times out and is retried.
    let _ = self.sockets[pending.upstream].send(&pending.query);
  }

  fn submit(&self, query: &[u8], question: &Query, done: Completion) -> Result<Ticket, Failure> {
    if self.sockets.is_empty() {
      return Err(Failure::NoUpstream);
    }
    if query.len() < HEADER_LEN {
      return Err(Failure::NoUpstream);
    }
    if self.pending.fetch_add(1, Ordering::Relaxed) >= self.settings.max_pending {
      self.pending.fetch_sub(1, Ordering::Relaxed);
      return Err(Failure::Overloaded);
    }
    let token = self.next_token.fetch_add(1, Ordering::Relaxed);
    let now = Instant::now();
    let mut pending = Pending {
      token,
      client_id: dns_wire::id(query),
      query: query.to_vec(),
      question: question.clone(),
      upstream: 0,
      tries: 1,
      attempt_deadline: now + self.settings.attempt_timeout,
      deadline: now + self.settings.total_timeout,
      done,
    };
    for _ in 0 .. ID_PROBES {
      let id = random_id();
      let mut shard = self.shard(id);
      if shard.contains_key(&id) {
        continue;
      }
      dns_wire::set_id(&mut pending.query, id);
      // Registered before the send, and sent under the shard lock, so the
      // answer cannot be handled before the entry exists.
      let entry = shard.entry(id).or_insert(pending);
      self.send(entry);
      return Ok(Ticket { id, token });
    }
    self.pending.fetch_sub(1, Ordering::Relaxed);
    Err(Failure::Overloaded)
  }

  fn cancel(&self, ticket: Ticket) {
    let removed = {
      let mut shard = self.shard(ticket.id);
      match shard.get(&ticket.id) {
        Some(p) if p.token == ticket.token => shard.remove(&ticket.id),
        _ => None,
      }
    };
    if removed.is_some() {
      self.pending.fetch_sub(1, Ordering::Relaxed);
    }
  }

  fn receive_loop(&self, upstream: usize, socket: UdpSocket) {
    let mut buf = vec![0u8; 65535];
    while !self.shutdown.load(Ordering::Relaxed) {
      match socket.recv(&mut buf) {
        Ok(n) => self.on_datagram(upstream, &buf[.. n]),
        Err(e) if matches!(e.kind(), io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut) => {}
        // A connected UDP socket reports ICMP errors (for example port
        // unreachable) here. The affected attempt times out and fails over.
        Err(_) => std::thread::sleep(Duration::from_millis(1)),
      }
    }
  }

  fn on_datagram(&self, upstream: usize, response: &[u8]) {
    if response.len() < HEADER_LEN {
      return;
    }
    let id = dns_wire::id(response);
    let pending = {
      let mut shard = self.shard(id);
      let Some(p) = shard.get_mut(&id) else {
        return; // Late, cancelled, or not ours.
      };
      if !dns_wire::answers_question(&p.query, &p.question, response) {
        return;
      }
      let now = Instant::now();
      if is_failover_rcode(dns_wire::rcode(response))
        && p.tries < self.sockets.len()
        && now < p.deadline
      {
        p.upstream = (p.upstream + 1) % self.sockets.len();
        p.tries += 1;
        p.attempt_deadline = now + self.settings.attempt_timeout;
        self.send(p);
        return;
      }
      shard.remove(&id)
    };
    let Some(pending) = pending else {
      return;
    };
    self.pending.fetch_sub(1, Ordering::Relaxed);

    if dns_wire::is_truncated(response) {
      let job = TcpJob {
        upstream: self.settings.upstreams[upstream],
        client_id: pending.client_id,
        query: pending.query,
        question: pending.question,
        deadline: pending.deadline,
        done: pending.done,
      };
      if let Err(e) = self.tcp_jobs.try_send(job) {
        let job = match e {
          std::sync::mpsc::TrySendError::Full(job) => job,
          std::sync::mpsc::TrySendError::Disconnected(job) => job,
        };
        (job.done)(Outcome::Failed(Failure::Overloaded));
      }
      return;
    }
    let mut answer = response.to_vec();
    dns_wire::set_id(&mut answer, pending.client_id);
    (pending.done)(Outcome::Answer(answer));
  }

  fn timer_loop(&self) {
    let tick = (self.settings.attempt_timeout / 4)
      .clamp(Duration::from_millis(1), Duration::from_millis(50));
    while !self.shutdown.load(Ordering::Relaxed) {
      std::thread::sleep(tick);
      if self.pending.load(Ordering::Relaxed) == 0 {
        continue;
      }
      let now = Instant::now();
      for shard in &self.shards {
        let expired: Vec<Pending> = {
          let mut shard = shard.lock().unwrap_or_else(|e| e.into_inner());
          let mut expired_ids = Vec::new();
          for (id, p) in shard.iter_mut() {
            if now >= p.deadline {
              expired_ids.push(*id);
            } else if now >= p.attempt_deadline {
              p.upstream = (p.upstream + 1) % self.sockets.len();
              p.tries += 1;
              p.attempt_deadline = now + self.settings.attempt_timeout;
              self.send(p);
            }
          }
          expired_ids
            .into_iter()
            .filter_map(|id| shard.remove(&id))
            .collect()
        };
        for p in expired {
          self.pending.fetch_sub(1, Ordering::Relaxed);
          (p.done)(Outcome::Failed(Failure::Timeout));
        }
      }
    }
  }

  fn tcp_loop(&self, queue: Arc<Mutex<Receiver<TcpJob>>>) {
    while !self.shutdown.load(Ordering::Relaxed) {
      let job = {
        let queue = queue.lock().unwrap_or_else(|e| e.into_inner());
        queue.recv_timeout(POLL_INTERVAL)
      };
      let job = match job {
        Ok(job) => job,
        Err(RecvTimeoutError::Timeout) => continue,
        Err(RecvTimeoutError::Disconnected) => return,
      };
      let outcome = match tcp_exchange(job.upstream, &job.query, job.deadline) {
        Ok(mut answer)
          if answer.len() >= HEADER_LEN
            && dns_wire::id(&answer) == dns_wire::id(&job.query)
            && dns_wire::answers_question(&job.query, &job.question, &answer) =>
        {
          dns_wire::set_id(&mut answer, job.client_id);
          Outcome::Answer(answer)
        }
        _ => Outcome::Failed(Failure::Tcp),
      };
      (job.done)(outcome);
    }
  }
}

fn remaining(deadline: Instant) -> io::Result<Duration> {
  let left = deadline.saturating_duration_since(Instant::now());
  if left.is_zero() {
    return Err(io::ErrorKind::TimedOut.into());
  }
  Ok(left)
}

/// One DNS exchange over TCP (RFC 1035 section 4.2.2), finished by `deadline`.
fn tcp_exchange(upstream: SocketAddr, query: &[u8], deadline: Instant) -> io::Result<Vec<u8>> {
  let mut stream = TcpStream::connect_timeout(&upstream, remaining(deadline)?)?;
  stream.set_nodelay(true)?;
  stream.set_write_timeout(Some(remaining(deadline)?))?;
  let len = u16::try_from(query.len()).map_err(|_| io::ErrorKind::InvalidInput)?;
  let mut framed = Vec::with_capacity(query.len() + 2);
  framed.extend_from_slice(&len.to_be_bytes());
  framed.extend_from_slice(query);
  stream.write_all(&framed)?;

  let mut len = [0u8; 2];
  stream.set_read_timeout(Some(remaining(deadline)?))?;
  stream.read_exact(&mut len)?;
  let mut answer = vec![0u8; usize::from(u16::from_be_bytes(len))];
  stream.set_read_timeout(Some(remaining(deadline)?))?;
  stream.read_exact(&mut answer)?;
  Ok(answer)
}

/// Returns the nameservers listed in resolv.conf text, on port 53. Entries
/// that are not plain IP addresses (for example scoped IPv6) are skipped.
pub fn nameservers_from_resolv_conf(text: &str) -> Vec<SocketAddr> {
  text
    .lines()
    .filter_map(|line| {
      let mut fields = line.split_whitespace();
      if fields.next()? != "nameserver" {
        return None;
      }
      let ip: IpAddr = fields.next()?.parse().ok()?;
      Some(SocketAddr::new(ip, 53))
    })
    .collect()
}

// ==========================================
// Tests
// ==========================================

#[cfg(test)]
pub mod testutil {
  use super::*;
  use std::net::TcpListener;

  /// A UDP nameserver on loopback. `answer` maps a query to a reply, or to
  /// `None` to stay silent. Stops when dropped.
  pub struct FakeUpstream {
    pub addr: SocketAddr,
    pub queries: Arc<AtomicUsize>,
    stop: Arc<AtomicBool>,
  }

  impl Drop for FakeUpstream {
    fn drop(&mut self) {
      self.stop.store(true, Ordering::Relaxed);
    }
  }

  impl FakeUpstream {
    pub fn start(answer: impl Fn(&[u8]) -> Option<Vec<u8>> + Send + 'static) -> Self {
      let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
      socket
        .set_read_timeout(Some(Duration::from_millis(20)))
        .unwrap();
      let addr = socket.local_addr().unwrap();
      let queries = Arc::new(AtomicUsize::new(0));
      let stop = Arc::new(AtomicBool::new(false));
      let (q, s) = (Arc::clone(&queries), Arc::clone(&stop));
      std::thread::spawn(move || {
        let mut buf = [0u8; 4096];
        while !s.load(Ordering::Relaxed) {
          let Ok((n, peer)) = socket.recv_from(&mut buf) else {
            continue;
          };
          q.fetch_add(1, Ordering::Relaxed);
          if let Some(reply) = answer(&buf[.. n]) {
            let _ = socket.send_to(&reply, peer);
          }
        }
      });
      Self {
        addr,
        queries,
        stop,
      }
    }

    /// Serves one DNS-over-TCP exchange on the same port number.
    pub fn serve_tcp_once(&self, answer: impl Fn(&[u8]) -> Vec<u8> + Send + 'static) {
      let listener = TcpListener::bind(self.addr).unwrap();
      std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut len = [0u8; 2];
        stream.read_exact(&mut len).unwrap();
        let mut query = vec![0u8; usize::from(u16::from_be_bytes(len))];
        stream.read_exact(&mut query).unwrap();
        let reply = answer(&query);
        stream
          .write_all(&(reply.len() as u16).to_be_bytes())
          .unwrap();
        stream.write_all(&reply).unwrap();
      });
    }
  }

  /// A response to `query`: the query with QR and RA set, `rcode`, and one
  /// A record 192.0.2.1 when the rcode is NOERROR.
  pub fn reply_to(query: &[u8], rcode: u8) -> Vec<u8> {
    let mut r = query.to_vec();
    r[2] |= 0x80;
    r[3] = 0x80 | rcode;
    if rcode == 0 {
      r[7] = 1;
      // The answer goes before any additional record; these tests send none.
      r.extend_from_slice(&[0xc0, 0x0c, 0, 1, 0, 1, 0, 0, 0, 60, 0, 4, 192, 0, 2, 1]);
    }
    r
  }

  /// Settings with short timeouts for tests.
  pub fn fast_settings(upstreams: Vec<SocketAddr>) -> Settings {
    Settings {
      attempt_timeout: Duration::from_millis(100),
      total_timeout: Duration::from_millis(400),
      ..Settings::new(upstreams)
    }
  }
}

#[cfg(test)]
mod tests {
  use super::testutil::*;
  use super::*;
  use crate::dns_wire::testutil::query;
  use std::sync::mpsc::channel;

  fn lookup(resolver: &Resolver, msg: &[u8]) -> Receiver<Outcome> {
    let (tx, rx) = channel();
    let question = dns_wire::parse_query(msg).unwrap();
    resolver
      .submit(
        msg,
        &question,
        Box::new(move |outcome| {
          let _ = tx.send(outcome);
        }),
      )
      .unwrap();
    rx
  }

  fn wait(rx: &Receiver<Outcome>) -> Outcome {
    rx.recv_timeout(Duration::from_secs(5)).expect("no outcome")
  }

  #[test]
  fn test_answer_restores_client_id() {
    let upstream = FakeUpstream::start(|q| Some(reply_to(q, 0)));
    let resolver = Resolver::start(fast_settings(vec![upstream.addr])).unwrap();
    let msg = query(0, "example.com", 1, false);

    let Outcome::Answer(answer) = wait(&lookup(&resolver, &msg)) else {
      panic!("want an answer");
    };
    assert_eq!(dns_wire::id(&answer), 0);
    assert_eq!(&answer[answer.len() - 4 ..], &[192, 0, 2, 1]);
    assert_eq!(resolver.pending(), 0);
  }

  #[test]
  fn test_concurrent_lookups_get_their_own_answers() {
    // The upstream echoes the queried name back, so a mixed-up answer shows.
    let upstream = FakeUpstream::start(|q| Some(reply_to(q, 3)));
    let resolver = Resolver::start(fast_settings(vec![upstream.addr])).unwrap();

    let lookups: Vec<_> = (0 .. 200)
      .map(|i| {
        let msg = query(i, &format!("host-{i}.example.com"), 1, false);
        (lookup(&resolver, &msg), msg)
      })
      .collect();
    for (rx, msg) in lookups {
      let Outcome::Answer(answer) = wait(&rx) else {
        panic!("want an answer");
      };
      assert_eq!(dns_wire::id(&answer), dns_wire::id(&msg));
      assert_eq!(&answer[HEADER_LEN ..], &msg[HEADER_LEN ..]);
    }
    assert_eq!(resolver.pending(), 0);
  }

  #[test]
  fn test_silent_upstream_times_out() {
    let upstream = FakeUpstream::start(|_| None);
    let resolver = Resolver::start(fast_settings(vec![upstream.addr])).unwrap();
    let started = Instant::now();

    let outcome = wait(&lookup(&resolver, &query(0, "example.com", 1, false)));
    assert_eq!(outcome, Outcome::Failed(Failure::Timeout));
    assert!(started.elapsed() >= Duration::from_millis(400));
    // One nameserver: every attempt goes back to it.
    assert!(upstream.queries.load(Ordering::Relaxed) >= 2);
    assert_eq!(resolver.pending(), 0);
  }

  #[test]
  fn test_answer_to_another_question_is_ignored() {
    let upstream = FakeUpstream::start(|q| {
      let mut other = query(dns_wire::id(q), "other.example", 1, false);
      other[2] |= 0x80;
      Some(other)
    });
    let resolver = Resolver::start(fast_settings(vec![upstream.addr])).unwrap();

    let outcome = wait(&lookup(&resolver, &query(0, "example.com", 1, false)));
    assert_eq!(outcome, Outcome::Failed(Failure::Timeout));
  }

  #[test]
  fn test_fails_over_when_an_attempt_times_out() {
    let silent = FakeUpstream::start(|_| None);
    let good = FakeUpstream::start(|q| Some(reply_to(q, 0)));
    let resolver = Resolver::start(fast_settings(vec![silent.addr, good.addr])).unwrap();

    let outcome = wait(&lookup(&resolver, &query(0, "example.com", 1, false)));
    assert!(matches!(outcome, Outcome::Answer(_)));
    assert_eq!(silent.queries.load(Ordering::Relaxed), 1);
    assert_eq!(good.queries.load(Ordering::Relaxed), 1);
  }

  #[test]
  fn test_fails_over_on_servfail_then_returns_the_last_answer() {
    let failing = FakeUpstream::start(|q| Some(reply_to(q, 2)));
    let good = FakeUpstream::start(|q| Some(reply_to(q, 0)));
    let resolver = Resolver::start(fast_settings(vec![failing.addr, good.addr])).unwrap();
    let Outcome::Answer(answer) = wait(&lookup(&resolver, &query(0, "example.com", 1, false))) else {
      panic!("want an answer");
    };
    assert_eq!(dns_wire::rcode(&answer), 0);

    // Every nameserver refuses: the actor gets that response code.
    let refusing = FakeUpstream::start(|q| Some(reply_to(q, 5)));
    let resolver = Resolver::start(fast_settings(vec![failing.addr, refusing.addr])).unwrap();
    let Outcome::Answer(answer) = wait(&lookup(&resolver, &query(0, "example.com", 1, false))) else {
      panic!("want an answer");
    };
    assert_eq!(dns_wire::rcode(&answer), 5);
  }

  #[test]
  fn test_truncated_answer_is_retried_over_tcp() {
    let upstream = FakeUpstream::start(|q| {
      let mut r = reply_to(q, 3);
      r[2] |= 0x02;
      Some(r)
    });
    upstream.serve_tcp_once(|q| reply_to(q, 0));
    let resolver = Resolver::start(fast_settings(vec![upstream.addr])).unwrap();

    let Outcome::Answer(answer) = wait(&lookup(&resolver, &query(0, "example.com", 16, false))) else {
      panic!("want an answer");
    };
    assert!(!dns_wire::is_truncated(&answer));
    assert_eq!(dns_wire::rcode(&answer), 0);
    assert_eq!(dns_wire::id(&answer), 0);
  }

  #[test]
  fn test_truncated_answer_without_tcp_fails() {
    let upstream = FakeUpstream::start(|q| {
      let mut r = reply_to(q, 0);
      r[2] |= 0x02;
      Some(r)
    });
    let resolver = Resolver::start(fast_settings(vec![upstream.addr])).unwrap();

    let outcome = wait(&lookup(&resolver, &query(0, "example.com", 16, false)));
    assert_eq!(outcome, Outcome::Failed(Failure::Tcp));
  }

  #[test]
  fn test_cancel_drops_the_lookup() {
    let upstream = FakeUpstream::start(|_| None);
    let resolver = Resolver::start(fast_settings(vec![upstream.addr])).unwrap();
    let (tx, rx) = channel();
    let msg = query(0, "example.com", 1, false);
    let ticket = resolver
      .submit(
        &msg,
        &dns_wire::parse_query(&msg).unwrap(),
        Box::new(move |outcome| {
          let _ = tx.send(outcome);
        }),
      )
      .unwrap();
    assert_eq!(resolver.pending(), 1);

    resolver.cancel(ticket);
    assert_eq!(resolver.pending(), 0);
    resolver.cancel(ticket);
    assert_eq!(resolver.pending(), 0);
    // The completion was dropped without being called.
    assert!(rx.recv_timeout(Duration::from_secs(5)).is_err());
  }

  #[test]
  fn test_limits_lookups_in_flight() {
    let upstream = FakeUpstream::start(|_| None);
    let resolver = Resolver::start(Settings {
      max_pending: 2,
      ..fast_settings(vec![upstream.addr])
    })
    .unwrap();
    let msg = query(0, "example.com", 1, false);
    let question = dns_wire::parse_query(&msg).unwrap();

    let _a = lookup(&resolver, &msg);
    let _b = lookup(&resolver, &msg);
    let third = resolver.submit(&msg, &question, Box::new(|_| {}));
    assert_eq!(third.err(), Some(Failure::Overloaded));
    assert_eq!(resolver.pending(), 2);
  }

  #[test]
  fn test_no_upstream() {
    let resolver = Resolver::start(fast_settings(Vec::new())).unwrap();
    let msg = query(0, "example.com", 1, false);
    let question = dns_wire::parse_query(&msg).unwrap();
    let result = resolver.submit(&msg, &question, Box::new(|_| {}));
    assert_eq!(result.err(), Some(Failure::NoUpstream));
  }

  #[test]
  fn test_shared_reuses_a_running_resolver() {
    let upstream = FakeUpstream::start(|_| None);
    let settings = fast_settings(vec![upstream.addr]);
    let a = Resolver::shared(&settings).unwrap();
    let b = Resolver::shared(&settings).unwrap();
    assert!(Arc::ptr_eq(&a, &b));

    let other = Resolver::shared(&Settings {
      max_pending: 7,
      ..settings.clone()
    })
    .unwrap();
    assert!(!Arc::ptr_eq(&a, &other));

    drop((a, b));
    let again = Resolver::shared(&settings).unwrap();
    assert_eq!(again.pending(), 0);
  }

  #[test]
  fn test_nameservers_from_resolv_conf() {
    let text = "# comment\nsearch svc.cluster.local\nnameserver 10.96.0.10\n  nameserver  fd00::a \nnameserver fe80::1%eth0\nnameserver\noptions ndots:5\n";
    assert_eq!(
      nameservers_from_resolv_conf(text),
      vec![
        "10.96.0.10:53".parse::<SocketAddr>().unwrap(),
        "[fd00::a]:53".parse::<SocketAddr>().unwrap(),
      ]
    );
  }
}
