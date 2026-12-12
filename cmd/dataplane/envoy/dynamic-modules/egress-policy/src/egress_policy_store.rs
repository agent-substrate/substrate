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

//! Per-thread egress policy store shared across Envoy filters in the dynamic module.

use std::cell::{Ref, RefCell, RefMut};
use std::collections::{HashMap, VecDeque};
use std::rc::Rc;
use std::time::{Duration, Instant};

use thread_local::ThreadLocal;

use crate::egress_policy::EgressPolicy;

/// Maximum number of actors cached per worker thread before oldest entries are evicted.
pub const DEFAULT_MAX_CACHED_ACTORS: usize = 10_000;

/// Returned by [`EgressPolicyStore::intern`] when two distinct policies share a 64-bit hash.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HashCollision;

/// Summary of side effects from [`EgressPolicyStore::upsert_actor`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UpsertResult {
  /// Number of unique policies removed from `policies` because no stream or actor references them.
  pub removed_unique_policies: usize,
  /// True when an existing cached entry for the actor was replaced with a different policy hash.
  pub policy_changed: bool,
}

#[derive(Debug)]
struct ActorPolicyEntry {
  policy: Rc<EgressPolicy>,
  created_at: Instant,
  seq: u64,
}

/// Per-thread store for egress policies, deduplicated by content hash and indexed by actor.
#[derive(Debug, Default)]
pub struct EgressPolicyStore {
  // Unique policies deduplicated by 64-bit Rapidhash. Looked up by hash on the inner listener.
  policies: HashMap<u64, Rc<EgressPolicy>>,
  // Latest cached policy and retrieval timestamp per actor identity.
  by_actor: HashMap<String, ActorPolicyEntry>,
  // FIFO insertion order using monotonic sequence numbers to avoid Instant tie collisions.
  actor_order: VecDeque<(String, u64)>,
  next_seq: u64,
}

// Required so ThreadLocal can hold RefCell<EgressPolicyStore>; each instance is
// created and accessed only on its owning Envoy worker thread and never dropped.
unsafe impl Send for EgressPolicyStore {}

impl EgressPolicyStore {
  /// Creates an empty [`EgressPolicyStore`].
  pub fn new() -> Self {
    Self::default()
  }

  /// Looks up a policy by content hash and returns a cloned [`Rc<EgressPolicy>`].
  pub fn lookup_by_hash(&self, key: u64) -> Option<Rc<EgressPolicy>> {
    self.policies.get(&key).cloned()
  }

  /// Looks up `actor_id`'s cached policy if its age at `now` is within `ttl`.
  /// Zero `ttl` or a backwards clock jump (`now < created_at`) always misses.
  pub fn lookup_by_actor(
    &self,
    actor_id: &str,
    now: Instant,
    ttl: Duration,
  ) -> Option<Rc<EgressPolicy>> {
    if ttl.is_zero() {
      return None;
    }
    let entry = self.by_actor.get(actor_id)?;
    let age = now.checked_duration_since(entry.created_at)?;
    (age <= ttl).then(|| Rc::clone(&entry.policy))
  }

  /// Deduplicates `policy` in `policies` by hash, returning `(canonical, inserted_new)`
  /// or [`HashCollision`] if another policy with the same hash already exists.
  pub fn intern(&mut self, policy: Rc<EgressPolicy>) -> Result<(Rc<EgressPolicy>, bool), HashCollision> {
    if let Some(existing) = self.policies.get(&policy.hash) {
      if existing.rules != policy.rules {
        return Err(HashCollision);
      }
      return Ok((Rc::clone(existing), false));
    }
    self.policies.insert(policy.hash, Rc::clone(&policy));
    Ok((policy, true))
  }

  /// Records `policy` as the latest policy for `actor_id` at `now`, bounding
  /// `by_actor` to `max_actors` via FIFO eviction.
  pub fn upsert_actor(
    &mut self,
    actor_id: String,
    policy: Rc<EgressPolicy>,
    now: Instant,
    max_actors: usize,
  ) -> UpsertResult {
    if max_actors == 0 {
      let mut removed = 0usize;
      self.actor_order.clear();
      for (_, entry) in std::mem::take(&mut self.by_actor) {
        let old_hash = entry.policy.hash;
        drop(entry);
        if self.remove_if_unused(old_hash) {
          removed += 1;
        }
      }
      return UpsertResult {
        removed_unique_policies: removed,
        policy_changed: false,
      };
    }

    let seq = self.next_seq;
    self.next_seq = self.next_seq.wrapping_add(1);
    let new_hash = policy.hash;
    let mut removed = 0usize;
    let mut policy_changed = false;

    if let Some(old) = self.by_actor.insert(
      actor_id.clone(),
      ActorPolicyEntry {
        policy,
        created_at: now,
        seq,
      },
    ) {
      policy_changed = old.policy.hash != new_hash;
      let old_hash = old.policy.hash;
      drop(old);
      if self.remove_if_unused(old_hash) {
        removed += 1;
      }
    }
    self.actor_order.push_back((actor_id, seq));

    while self.by_actor.len() > max_actors {
      let Some((oldest_id, oldest_seq)) = self.actor_order.pop_front() else {
        break;
      };
      if self
        .by_actor
        .get(&oldest_id)
        .is_some_and(|e| e.seq == oldest_seq)
      {
        if let Some(evicted) = self.by_actor.remove(&oldest_id) {
          let evicted_hash = evicted.policy.hash;
          drop(evicted);
          if self.remove_if_unused(evicted_hash) {
            removed += 1;
          }
        }
      }
    }

    // Compact superseded queue entries once they exceed active entries with headroom.
    if self.actor_order.len() > 2 * max_actors + 64 {
      self
        .actor_order
        .retain(|(id, seq)| self.by_actor.get(id).is_some_and(|e| e.seq == *seq));
    }

    UpsertResult {
      removed_unique_policies: removed,
      policy_changed,
    }
  }

  /// Removes `actor_id` from the actor cache and frees its unique policy if no
  /// stream or other actor holds a reference. Returns 1 if freed, 0 otherwise.
  pub fn remove_actor(&mut self, actor_id: &str) -> usize {
    let Some(old) = self.by_actor.remove(actor_id) else {
      return 0;
    };
    let old_hash = old.policy.hash;
    drop(old);
    usize::from(self.remove_if_unused(old_hash))
  }

  /// Removes the policy under `key` when `policies` holds the only remaining
  /// reference, returning whether it was removed.
  pub fn remove_if_unused(&mut self, key: u64) -> bool {
    if self.policies.get(&key).is_some_and(|p| Rc::strong_count(p) == 1) {
      self.policies.remove(&key);
      return true;
    }
    false
  }

  #[cfg(test)]
  pub fn clear(&mut self) {
    self.policies.clear();
    self.by_actor.clear();
    self.actor_order.clear();
    self.next_seq = 0;
  }

  #[cfg(test)]
  pub fn unique_policy_count(&self) -> usize {
    self.policies.len()
  }

  #[cfg(test)]
  pub fn actor_count(&self) -> usize {
    self.by_actor.len()
  }

  #[cfg(test)]
  pub fn order_queue_len(&self) -> usize {
    self.actor_order.len()
  }
}

/// Global store for egress policies holding a thread-local [`EgressPolicyStore`].
#[derive(Debug, Default)]
pub struct GlobalEgressPolicyStore {
  pub store: ThreadLocal<RefCell<EgressPolicyStore>>,
}

impl GlobalEgressPolicyStore {
  /// Creates a new [`GlobalEgressPolicyStore`].
  pub const fn new() -> Self {
    Self {
      store: ThreadLocal::new(),
    }
  }

  /// Returns a mutable reference to the current thread's [`EgressPolicyStore`],
  /// initializing it on first access.
  pub fn get_local_store() -> RefMut<'static, EgressPolicyStore> {
    GLOBAL_EGRESS_POLICY_STORE
      .store
      .get_or(|| RefCell::new(EgressPolicyStore::new()))
      .borrow_mut()
  }

  /// Returns a shared read-only reference to the current thread's [`EgressPolicyStore`],
  /// initializing it on first access.
  pub fn get_local_store_ref() -> Ref<'static, EgressPolicyStore> {
    GLOBAL_EGRESS_POLICY_STORE
      .store
      .get_or(|| RefCell::new(EgressPolicyStore::new()))
      .borrow()
  }
}

/// Process-wide [`GlobalEgressPolicyStore`] instance.
pub static GLOBAL_EGRESS_POLICY_STORE: GlobalEgressPolicyStore = GlobalEgressPolicyStore::new();

// ==========================================
// Tests
// ==========================================

#[cfg(test)]
mod tests {
  use super::*;
  use crate::egress_policy::{PolicyRule, Protocol};

  fn sample_policy(pattern: &str) -> Rc<EgressPolicy> {
    Rc::new(EgressPolicy::from_rules(vec![PolicyRule {
      pattern: pattern.to_string(),
      protocol: Protocol::Https,
      ports: vec![443],
      any_port: false,
      has_effects: false,
    }]))
  }

  #[test]
  fn test_intern_dedup_collision_and_remove_if_unused() {
    let mut store = EgressPolicyStore::new();
    let p1 = sample_policy("api.example.com");
    let (canon1, inserted) = store.intern(Rc::clone(&p1)).unwrap();
    assert!(inserted);
    assert!(Rc::ptr_eq(&canon1, &p1));
    assert!(Rc::ptr_eq(&store.lookup_by_hash(p1.hash).unwrap(), &p1));
    assert!(store.lookup_by_hash(p1.hash.wrapping_add(1)).is_none());

    // Distinct Rc with identical rules reuses the existing canonical Rc.
    let p1_dup = sample_policy("api.example.com");
    let (canon2, inserted2) = store.intern(p1_dup).unwrap();
    assert!(!inserted2);
    assert!(Rc::ptr_eq(&canon2, &canon1));

    // Different rules forced onto the same hash trigger HashCollision.
    let mut colliding = EgressPolicy::from_rules(vec![PolicyRule {
      pattern: "other.example.com".to_string(),
      protocol: Protocol::Https,
      ports: vec![443],
      any_port: false,
      has_effects: false,
    }]);
    colliding.hash = canon1.hash;
    assert_eq!(store.intern(Rc::new(colliding)), Err(HashCollision));

    // External Rc holders keep strong_count > 1.
    let hash = canon1.hash;
    assert!(!store.remove_if_unused(hash));
    drop(p1);
    drop(canon1);
    drop(canon2);
    assert!(store.remove_if_unused(hash));
    assert!(store.lookup_by_hash(hash).is_none());
    assert!(!store.remove_if_unused(hash));
  }

  #[test]
  fn test_lookup_by_actor_ttl_and_clock_safety() {
    let mut store = EgressPolicyStore::new();
    let p = sample_policy("api.example.com");
    let (canon, _) = store.intern(p).unwrap();
    let t0 = Instant::now();
    let res = store.upsert_actor("actor-a".to_string(), canon, t0, DEFAULT_MAX_CACHED_ACTORS);
    assert_eq!(
      res,
      UpsertResult {
        removed_unique_policies: 0,
        policy_changed: false,
      }
    );

    let ttl = Duration::from_secs(5);
    assert!(store.lookup_by_actor("actor-a", t0, ttl).is_some());
    assert!(store.lookup_by_actor("actor-a", t0 + ttl, ttl).is_some());
    // Expired is a miss, and does not mutate store or evict policy_a.
    assert!(store.lookup_by_actor("actor-a", t0 + ttl + Duration::from_nanos(1), ttl).is_none());
    // Backwards clock (`now < created_at`) is a miss.
    if let Some(earlier) = t0.checked_sub(Duration::from_secs(1)) {
      assert!(store.lookup_by_actor("actor-a", earlier, ttl).is_none());
    }
    // Zero TTL always misses.
    assert!(store.lookup_by_actor("actor-a", t0, Duration::ZERO).is_none());
    // Different actor misses.
    assert!(store.lookup_by_actor("actor-b", t0, ttl).is_none());
    // Store retains entry cleanly without gauge drift.
    assert_eq!(store.actor_count(), 1);
  }

  #[test]
  fn test_upsert_actor_tracks_policy_change_and_reclaims_old_policy() {
    let mut store = EgressPolicyStore::new();
    let now = Instant::now();
    let (p1, _) = store.intern(sample_policy("a.example.com")).unwrap();
    let (p2, _) = store.intern(sample_policy("b.example.com")).unwrap();
    let p1_hash = p1.hash;

    let first = store.upsert_actor("actor-a".to_string(), Rc::clone(&p1), now, 10);
    assert!(!first.policy_changed);
    assert_eq!(first.removed_unique_policies, 0);

    // Same hash refresh does not report policy_changed.
    let same = store.upsert_actor("actor-a".to_string(), p1, now + Duration::from_secs(1), 10);
    assert!(!same.policy_changed);
    assert_eq!(same.removed_unique_policies, 0);

    // Updating to a different hash reports policy_changed and frees old unique policy.
    let updated = store.upsert_actor("actor-a".to_string(), p2, now + Duration::from_secs(2), 10);
    assert!(updated.policy_changed);
    assert_eq!(updated.removed_unique_policies, 1);
    assert!(store.lookup_by_hash(p1_hash).is_none());
    assert_eq!(store.unique_policy_count(), 1);
  }

  #[test]
  fn test_fifo_eviction_and_compaction_with_identical_instant() {
    let mut store = EgressPolicyStore::new();
    let fixed_now = Instant::now();

    // Upsert actor-0 many times at the exact same Instant to test seq-based dedup & compaction.
    for _ in 0..100 {
      let (p, _) = store.intern(sample_policy("shared.example.com")).unwrap();
      store.upsert_actor("actor-0".to_string(), p, fixed_now, 2);
    }
    assert_eq!(store.actor_count(), 1);
    assert!(store.order_queue_len() <= 200);

    let (p1, _) = store.intern(sample_policy("one.example.com")).unwrap();
    store.upsert_actor("actor-1".to_string(), p1, fixed_now, 2);
    // actor-0 has a newer seq than actor-1 only after this re-upsert!
    let (p0, _) = store.intern(sample_policy("shared.example.com")).unwrap();
    store.upsert_actor("actor-0".to_string(), p0, fixed_now, 2);
    assert_eq!(store.actor_count(), 2);

    // Adding actor-2 evicts actor-1 (the oldest active seq), keeping actor-0 and actor-2.
    let (p2, _) = store.intern(sample_policy("two.example.com")).unwrap();
    let evict = store.upsert_actor("actor-2".to_string(), p2, fixed_now, 2);
    assert_eq!(evict.removed_unique_policies, 1);
    assert_eq!(store.actor_count(), 2);
    assert!(store.lookup_by_actor("actor-0", fixed_now, Duration::from_secs(5)).is_some());
    assert!(store.lookup_by_actor("actor-1", fixed_now, Duration::from_secs(5)).is_none());
    assert!(store.lookup_by_actor("actor-2", fixed_now, Duration::from_secs(5)).is_some());

    // Compaction triggers cleanly past 2 * max_actors + 64 without dropping live actors.
    for i in 0..80 {
      let name = if i % 2 == 0 { "actor-0" } else { "actor-2" };
      let pat = if i % 2 == 0 { "shared.example.com" } else { "two.example.com" };
      let (p, _) = store.intern(sample_policy(pat)).unwrap();
      store.upsert_actor(name.to_string(), p, fixed_now, 2);
    }
    assert_eq!(store.actor_count(), 2);
    assert!(store.order_queue_len() <= 2 * 2 + 64);
    assert!(store.lookup_by_actor("actor-0", fixed_now, Duration::from_secs(5)).is_some());
    assert!(store.lookup_by_actor("actor-2", fixed_now, Duration::from_secs(5)).is_some());
  }

  #[test]
  fn test_max_actors_zero_drains_store_and_remove_actor() {
    let mut store = EgressPolicyStore::new();
    let now = Instant::now();
    let (p1, _) = store.intern(sample_policy("a.example.com")).unwrap();
    let (p2, _) = store.intern(sample_policy("b.example.com")).unwrap();
    store.upsert_actor("actor-a".to_string(), p1, now, 10);
    store.upsert_actor("actor-b".to_string(), p2, now, 10);
    assert_eq!(store.actor_count(), 2);

    assert_eq!(store.remove_actor("actor-a"), 1);
    assert_eq!(store.remove_actor("missing"), 0);
    assert_eq!(store.actor_count(), 1);
    assert_eq!(store.unique_policy_count(), 1);

    // Shrinking max_actors to 0 drains all remaining cached actors and frees unused policies.
    let (p3, _) = store.intern(sample_policy("c.example.com")).unwrap();
    let res = store.upsert_actor("actor-c".to_string(), p3, now, 0);
    assert_eq!(store.actor_count(), 0);
    assert_eq!(res.removed_unique_policies, 1);
    assert!(!res.policy_changed);
    assert_eq!(store.unique_policy_count(), 1); // p3 still held by caller
  }
}
