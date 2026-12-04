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

//! HTTP filter implementation for storing the egress policy.

use std::cell::RefCell;
use std::rc::Rc;
use std::time::Instant;

use envoy_proxy_dynamic_modules_rust_sdk::{
  abi::envoy_dynamic_module_type_on_http_filter_request_headers_status, envoy_log_trace,
  EnvoyCounterId, EnvoyGaugeId, EnvoyHttpFilter, EnvoyHttpFilterConfig, HttpFilter,
  HttpFilterConfig,
};

use crate::constants::{ATE_ACTOR_IDENTITY, ATE_POLICY_EGRESS_HASH_NOT_SHARED};
use crate::egress_policy::EgressPolicy;
use crate::egress_policy_store::{
  GlobalEgressPolicyStore, UpsertResult, DEFAULT_MAX_CACHED_ACTORS,
};

/// Gauge for the number of unique egress policies in the per-thread store.
pub const EGRESS_POLICY_STORE_SIZE: &str = "ate_egress.policy_store_size";

/// Counter for egress policy parse errors.
pub const EGRESS_POLICY_PARSE_ERRORS: &str = "ate_egress.parse_errors";

/// Counter for policies already present in the per-thread store.
pub const EGRESS_POLICY_SHARED: &str = "ate_egress.policy_shared";

/// Counter for cached actor policy updates where the policy hash changed.
pub const EGRESS_POLICY_UPDATED: &str = "ate_egress.policy_updated";

/// Configuration for the egress-policy-store HTTP filter.
pub struct EgressPolicyStoreFilterConfig {
  pub store_size: EnvoyGaugeId,
  pub parse_errors: EnvoyCounterId,
  pub policy_shared: EnvoyCounterId,
  pub policy_updated: EnvoyCounterId,
}

impl<EHF: EnvoyHttpFilter> HttpFilterConfig<EHF> for EgressPolicyStoreFilterConfig {
  fn new_http_filter(&self, _envoy: &mut EHF) -> Box<dyn HttpFilter<EHF>> {
    Box::new(EgressPolicyStoreFilter {
      policy: RefCell::new(None),
      store_size: self.store_size,
      parse_errors: self.parse_errors,
      policy_shared: self.policy_shared,
      policy_updated: self.policy_updated,
    })
  }
}

/// Per-stream HTTP filter instance for egress-policy-store.
pub struct EgressPolicyStoreFilter {
  pub policy: RefCell<Option<Rc<EgressPolicy>>>,
  pub store_size: EnvoyGaugeId,
  pub parse_errors: EnvoyCounterId,
  pub policy_shared: EnvoyCounterId,
  pub policy_updated: EnvoyCounterId,
}

impl Default for EgressPolicyStoreFilter {
  fn default() -> Self {
    Self {
      policy: RefCell::new(None),
      store_size: EnvoyGaugeId(0),
      parse_errors: EnvoyCounterId(0),
      policy_shared: EnvoyCounterId(0),
      policy_updated: EnvoyCounterId(0),
    }
  }
}

fn read_actor_identity<EHF: EnvoyHttpFilter>(envoy_filter: &mut EHF) -> Option<String> {
  let bytes = envoy_filter.get_filter_state_bytes(ATE_ACTOR_IDENTITY)?;
  let id = std::str::from_utf8(bytes.as_slice()).ok()?;
  (!id.is_empty()).then(|| id.to_owned())
}

impl EgressPolicyStoreFilter {
  fn release_stream_policy<EHF: EnvoyHttpFilter>(&self, envoy_filter: &mut EHF) {
    let Some(policy) = self.policy.borrow_mut().take() else {
      return;
    };
    let hash = policy.hash;
    drop(policy);
    let removed = GlobalEgressPolicyStore::get_local_store().remove_if_unused(hash);
    if removed {
      let _ = envoy_filter.decrease_gauge(self.store_size, 1);
    }
  }

  fn on_request_headers_with_max_actors<EHF: EnvoyHttpFilter>(
    &self,
    envoy_filter: &mut EHF,
    max_actors: usize,
  ) -> envoy_dynamic_module_type_on_http_filter_request_headers_status {
    let actor_id = read_actor_identity(envoy_filter);
    let Some(policy) = EgressPolicy::new_from_metadata(envoy_filter) else {
      if let Some(ref actor) = actor_id {
        let removed = GlobalEgressPolicyStore::get_local_store().remove_actor(actor);
        if removed > 0 {
          let _ = envoy_filter.decrease_gauge(self.store_size, removed as u64);
        }
      }
      let _ = envoy_filter.increment_counter(self.parse_errors, 1);
      // Evict the actor cache entry above so malformed metadata is not cached,
      // leave the stream hash unset so TLS still fails closed at mitm_listener,
      // and continue so an already ext_proc-authorized HTTP/MITM request can finish.
      return envoy_dynamic_module_type_on_http_filter_request_headers_status::Continue;
    };
    envoy_log_trace!("egress policy store: policy={:?}", policy);
    let hash = policy.hash;

    enum StoreOutcome {
      Stored {
        canonical: Rc<EgressPolicy>,
        inserted_new: bool,
        upsert: UpsertResult,
      },
      Collision {
        removed_unique_policies: usize,
      },
    }

    // Drop the RefMut before invoking any Envoy ABI callback so nested stream
    // lifecycle hooks cannot re-borrow GLOBAL_EGRESS_POLICY_STORE.
    let outcome = {
      let mut local_store = GlobalEgressPolicyStore::get_local_store();
      match local_store.intern(policy) {
        Ok((canonical, inserted_new)) => {
          let upsert = match actor_id {
            Some(actor) => local_store.upsert_actor(
              actor,
              Rc::clone(&canonical),
              Instant::now(),
              max_actors,
            ),
            None => UpsertResult {
              removed_unique_policies: 0,
              policy_changed: false,
            },
          };
          StoreOutcome::Stored {
            canonical,
            inserted_new,
            upsert,
          }
        }
        Err(_) => {
          let removed_unique_policies = actor_id
            .as_deref()
            .map_or(0, |actor| local_store.remove_actor(actor));
          StoreOutcome::Collision {
            removed_unique_policies,
          }
        }
      }
    };

    match outcome {
      StoreOutcome::Collision {
        removed_unique_policies,
      } => {
        if removed_unique_policies > 0 {
          let _ = envoy_filter.decrease_gauge(self.store_size, removed_unique_policies as u64);
        }
        envoy_filter.send_response(400, &[], Some(b"hash collision"), Some("hash_collision"));
        envoy_dynamic_module_type_on_http_filter_request_headers_status::StopIteration
      }
      StoreOutcome::Stored {
        canonical,
        inserted_new,
        upsert,
      } => {
        if inserted_new {
          let _ = envoy_filter.increase_gauge(self.store_size, 1);
        } else {
          let _ = envoy_filter.increment_counter(self.policy_shared, 1);
        }
        if upsert.policy_changed {
          let _ = envoy_filter.increment_counter(self.policy_updated, 1);
        }
        if upsert.removed_unique_policies > 0 {
          let _ =
            envoy_filter.decrease_gauge(self.store_size, upsert.removed_unique_policies as u64);
        }
        // Release any previous stream reference if on_request_headers is invoked again.
        self.release_stream_policy(envoy_filter);
        *self.policy.borrow_mut() = Some(canonical);
        // Write non-shared filter state; set_filter_state copies it into shared upstream state.
        envoy_filter.set_filter_state_bytes(
          ATE_POLICY_EGRESS_HASH_NOT_SHARED,
          hash.to_string().as_bytes(),
        );
        envoy_dynamic_module_type_on_http_filter_request_headers_status::Continue
      }
    }
  }
}

impl<EHF: EnvoyHttpFilter> HttpFilter<EHF> for EgressPolicyStoreFilter {
  fn on_request_headers(
    &self,
    envoy_filter: &mut EHF,
    _end_of_stream: bool,
  ) -> envoy_dynamic_module_type_on_http_filter_request_headers_status {
    self.on_request_headers_with_max_actors(envoy_filter, DEFAULT_MAX_CACHED_ACTORS)
  }

  fn on_stream_complete(&self, envoy_filter: &mut EHF) {
    // Release this filter's reference immediately. Envoy 1.40 defers filter
    // destruction until later in the event loop, so multiple streams sharing a
    // policy can run on_stream_complete before any filter is dropped.
    self.release_stream_policy(envoy_filter);
  }
}

/// Called when a new HTTP filter configuration is created.
pub fn new_http_filter_config_fn<EC: EnvoyHttpFilterConfig, EHF: EnvoyHttpFilter>(
  envoy_filter_config: &mut EC,
  _name: &str,
  _config: &[u8],
) -> Option<Box<dyn HttpFilterConfig<EHF>>> {
  let store_size = envoy_filter_config.define_gauge(EGRESS_POLICY_STORE_SIZE).ok()?;
  let parse_errors = envoy_filter_config
    .define_counter(EGRESS_POLICY_PARSE_ERRORS)
    .ok()?;
  let policy_shared = envoy_filter_config
    .define_counter(EGRESS_POLICY_SHARED)
    .ok()?;
  let policy_updated = envoy_filter_config
    .define_counter(EGRESS_POLICY_UPDATED)
    .ok()?;
  Some(Box::new(EgressPolicyStoreFilterConfig {
    store_size,
    parse_errors,
    policy_shared,
    policy_updated,
  }))
}

// ==========================================
// Tests
// ==========================================

#[cfg(test)]
mod tests {
  use super::*;
  use envoy_proxy_dynamic_modules_rust_sdk::{
    abi::envoy_dynamic_module_type_metadata_source, EnvoyBuffer, MockEnvoyHttpFilter,
  };
  use crate::egress_policy::{
    PolicyRule, Protocol, ATE_POLICY_EGRESS_NAMESPACE, ATE_POLICY_JSON_KEY,
  };

  fn clear_store() {
    GlobalEgressPolicyStore::get_local_store().clear();
  }

  fn test_config() -> EgressPolicyStoreFilterConfig {
    EgressPolicyStoreFilterConfig {
      store_size: EnvoyGaugeId(1),
      parse_errors: EnvoyCounterId(2),
      policy_shared: EnvoyCounterId(3),
      policy_updated: EnvoyCounterId(4),
    }
  }

  fn new_filter(config: &EgressPolicyStoreFilterConfig) -> EgressPolicyStoreFilter {
    EgressPolicyStoreFilter {
      policy: RefCell::new(None),
      store_size: config.store_size,
      parse_errors: config.parse_errors,
      policy_shared: config.policy_shared,
      policy_updated: config.policy_updated,
    }
  }

  #[test]
  fn test_on_request_headers_parses_policy_without_actor_identity() {
    clear_store();
    let config = test_config();
    let filter = new_filter(&config);
    let policy_json = br#"{"rules":[{"pattern":"api.example.com","protocol":"https","ports":[443]},{"pattern":"*.example.com","protocol":"tls_passthrough","any_port":true}]}"#;
    let mut mock_filter = MockEnvoyHttpFilter::default();
    mock_filter
      .expect_get_filter_state_bytes()
      .withf(|key| key == ATE_ACTOR_IDENTITY)
      .returning(|_| None)
      .once();
    mock_filter
      .expect_get_metadata_string()
      .withf(|source, namespace, key| {
        *source == envoy_dynamic_module_type_metadata_source::Dynamic
          && namespace == ATE_POLICY_EGRESS_NAMESPACE
          && key == ATE_POLICY_JSON_KEY
      })
      .returning(move |_, _, _| Some(EnvoyBuffer::new(policy_json)))
      .once();
    mock_filter
      .expect_set_dynamic_metadata_string()
      .withf(|namespace, key, value| {
        namespace == ATE_POLICY_EGRESS_NAMESPACE && key == ATE_POLICY_JSON_KEY && value.is_empty()
      })
      .return_const(())
      .once();
    mock_filter
      .expect_increase_gauge()
      .withf(|id, value| *id == EnvoyGaugeId(1) && *value == 1)
      .returning(|_, _| Ok(()))
      .once();
    mock_filter
      .expect_set_filter_state_bytes()
      .withf(|key, value| {
        key == ATE_POLICY_EGRESS_HASH_NOT_SHARED
          && std::str::from_utf8(value)
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .is_some()
      })
      .returning(|_, _| true)
      .once();

    assert_eq!(
      filter.on_request_headers(&mut mock_filter, false),
      envoy_dynamic_module_type_on_http_filter_request_headers_status::Continue
    );
    let stored_policy = filter.policy.borrow().clone().unwrap();
    assert_eq!(
      stored_policy.rules,
      vec![
        PolicyRule {
          pattern: "api.example.com".to_string(),
          protocol: Protocol::Https,
          ports: vec![443],
          any_port: false,
          has_effects: false,
        },
        PolicyRule {
          pattern: "*.example.com".to_string(),
          protocol: Protocol::TlsPassthrough,
          ports: Vec::new(),
          any_port: true,
          has_effects: false,
        },
      ]
    );
    assert_ne!(stored_policy.hash, 0);

    let hash = stored_policy.hash;
    assert!(Rc::ptr_eq(
      &GlobalEgressPolicyStore::get_local_store_ref()
        .lookup_by_hash(hash)
        .unwrap(),
      &stored_policy
    ));

    // A second filter receiving the same policy reuses the stored Rc<EgressPolicy>.
    let second_filter = new_filter(&config);
    mock_filter
      .expect_get_filter_state_bytes()
      .withf(|key| key == ATE_ACTOR_IDENTITY)
      .returning(|_| None)
      .once();
    mock_filter
      .expect_get_metadata_string()
      .withf(|source, namespace, key| {
        *source == envoy_dynamic_module_type_metadata_source::Dynamic
          && namespace == ATE_POLICY_EGRESS_NAMESPACE
          && key == ATE_POLICY_JSON_KEY
      })
      .returning(move |_, _, _| Some(EnvoyBuffer::new(policy_json)))
      .once();
    mock_filter
      .expect_set_dynamic_metadata_string()
      .withf(|namespace, key, value| {
        namespace == ATE_POLICY_EGRESS_NAMESPACE && key == ATE_POLICY_JSON_KEY && value.is_empty()
      })
      .return_const(())
      .once();
    mock_filter
      .expect_increment_counter()
      .withf(|id, value| *id == EnvoyCounterId(3) && *value == 1)
      .returning(|_, _| Ok(()))
      .once();
    let hash_bytes_second = hash.to_string().into_bytes();
    mock_filter
      .expect_set_filter_state_bytes()
      .withf(move |key, value| {
        key == ATE_POLICY_EGRESS_HASH_NOT_SHARED && value == hash_bytes_second
      })
      .returning(|_, _| true)
      .once();

    assert_eq!(
      second_filter.on_request_headers(&mut mock_filter, false),
      envoy_dynamic_module_type_on_http_filter_request_headers_status::Continue
    );
    assert!(Rc::ptr_eq(
      second_filter.policy.borrow().as_ref().unwrap(),
      &stored_policy
    ));
    drop(stored_policy);

    filter.on_stream_complete(&mut mock_filter);
    assert!(GlobalEgressPolicyStore::get_local_store_ref()
      .lookup_by_hash(hash)
      .is_some());

    mock_filter
      .expect_decrease_gauge()
      .withf(|id, value| *id == EnvoyGaugeId(1) && *value == 1)
      .returning(|_, _| Ok(()))
      .once();
    second_filter.on_stream_complete(&mut mock_filter);
    assert!(GlobalEgressPolicyStore::get_local_store_ref()
      .lookup_by_hash(hash)
      .is_none());

    clear_store();
  }

  #[test]
  fn test_on_request_headers_stores_and_updates_actor_cache() {
    clear_store();
    let config = test_config();
    let actor_spiffe = b"spiffe://substrate-actor.local/worker-for-actor/default/a1";
    let policy_a = br#"{"rules":[{"pattern":"a.example.com","protocol":"https","ports":[443]}]}"#;
    let policy_b = br#"{"rules":[{"pattern":"b.example.com","protocol":"https","ports":[443]}]}"#;

    // 1. First request stores policy A for actor-1 and keeps it cached after stream completion.
    let f1 = new_filter(&config);
    let mut mock = MockEnvoyHttpFilter::default();
    mock
      .expect_get_filter_state_bytes()
      .withf(|key| key == ATE_ACTOR_IDENTITY)
      .returning(move |_| Some(EnvoyBuffer::new(actor_spiffe)))
      .once();
    mock
      .expect_get_metadata_string()
      .returning(move |_, _, _| Some(EnvoyBuffer::new(policy_a)))
      .once();
    mock.expect_set_dynamic_metadata_string().return_const(()).once();
    mock
      .expect_increase_gauge()
      .withf(|id, value| *id == EnvoyGaugeId(1) && *value == 1)
      .returning(|_, _| Ok(()))
      .once();
    mock.expect_set_filter_state_bytes().returning(|_, _| true).once();

    assert_eq!(
      f1.on_request_headers(&mut mock, false),
      envoy_dynamic_module_type_on_http_filter_request_headers_status::Continue
    );
    let hash_a = f1.policy.borrow().as_ref().unwrap().hash;
    f1.on_stream_complete(&mut mock);
    assert!(GlobalEgressPolicyStore::get_local_store_ref()
      .lookup_by_actor(
        std::str::from_utf8(actor_spiffe).unwrap(),
        Instant::now(),
        std::time::Duration::from_secs(5),
      )
      .is_some());

    // 2. Policy refresh changes to policy B: increments store_size +1, increments policy_updated,
    // and frees old unreferenced policy A (store_size -1).
    let f2 = new_filter(&config);
    mock
      .expect_get_filter_state_bytes()
      .withf(|key| key == ATE_ACTOR_IDENTITY)
      .returning(move |_| Some(EnvoyBuffer::new(actor_spiffe)))
      .once();
    mock
      .expect_get_metadata_string()
      .returning(move |_, _, _| Some(EnvoyBuffer::new(policy_b)))
      .once();
    mock.expect_set_dynamic_metadata_string().return_const(()).once();
    mock
      .expect_increase_gauge()
      .withf(|id, value| *id == EnvoyGaugeId(1) && *value == 1)
      .returning(|_, _| Ok(()))
      .once();
    mock
      .expect_increment_counter()
      .withf(|id, value| *id == EnvoyCounterId(4) && *value == 1)
      .returning(|_, _| Ok(()))
      .once();
    mock
      .expect_decrease_gauge()
      .withf(|id, value| *id == EnvoyGaugeId(1) && *value == 1)
      .returning(|_, _| Ok(()))
      .once();
    mock.expect_set_filter_state_bytes().returning(|_, _| true).once();

    assert_eq!(
      f2.on_request_headers(&mut mock, false),
      envoy_dynamic_module_type_on_http_filter_request_headers_status::Continue
    );
    assert!(GlobalEgressPolicyStore::get_local_store_ref()
      .lookup_by_hash(hash_a)
      .is_none());
    f2.on_stream_complete(&mut mock);
    assert_eq!(GlobalEgressPolicyStore::get_local_store_ref().unique_policy_count(), 1);
    clear_store();
  }

  #[test]
  fn test_on_request_headers_parse_error_invalidates_actor_cache() {
    clear_store();
    let config = test_config();
    let actor = "spiffe://substrate-actor.local/worker-for-actor/default/a1";
    let existing = Rc::new(EgressPolicy::from_rules(vec![PolicyRule {
      pattern: "api.example.com".to_string(),
      protocol: Protocol::Https,
      ports: vec![443],
      any_port: false,
      has_effects: false,
    }]));
    {
      let mut store = GlobalEgressPolicyStore::get_local_store();
      let (canon, _) = store.intern(existing).unwrap();
      store.upsert_actor(actor.to_string(), canon, Instant::now(), DEFAULT_MAX_CACHED_ACTORS);
    }

    let filter = new_filter(&config);
    let mut mock_filter = MockEnvoyHttpFilter::default();
    mock_filter
      .expect_get_filter_state_bytes()
      .withf(|key| key == ATE_ACTOR_IDENTITY)
      .returning(move |_| Some(EnvoyBuffer::new(actor.as_bytes())))
      .once();
    mock_filter
      .expect_get_metadata_string()
      .withf(|source, namespace, key| {
        *source == envoy_dynamic_module_type_metadata_source::Dynamic
          && namespace == ATE_POLICY_EGRESS_NAMESPACE
          && key == ATE_POLICY_JSON_KEY
      })
      .returning(|_, _, _| Some(EnvoyBuffer::new(b"not-json")))
      .once();
    mock_filter
      .expect_decrease_gauge()
      .withf(|id, value| *id == EnvoyGaugeId(1) && *value == 1)
      .returning(|_, _| Ok(()))
      .once();
    mock_filter
      .expect_increment_counter()
      .withf(|id, value| *id == EnvoyCounterId(2) && *value == 1)
      .returning(|_, _| Ok(()))
      .once();

    assert_eq!(
      filter.on_request_headers(&mut mock_filter, false),
      envoy_dynamic_module_type_on_http_filter_request_headers_status::Continue
    );
    assert!(filter.policy.borrow().is_none());
    assert_eq!(GlobalEgressPolicyStore::get_local_store_ref().actor_count(), 0);
    assert_eq!(GlobalEgressPolicyStore::get_local_store_ref().unique_policy_count(), 0);
    clear_store();
  }

  #[test]
  fn test_on_request_headers_hash_collision_invalidates_actor_and_returns_400() {
    clear_store();
    let actor = "spiffe://substrate-actor.local/worker-for-actor/default/a1";
    let mut setup_mock = MockEnvoyHttpFilter::default();
    setup_mock
      .expect_get_metadata_string()
      .returning(|_, _, _| {
        Some(EnvoyBuffer::new(
          br#"{"rules":[{"pattern":"api.example.com","protocol":"https","ports":[443]}]}"#,
        ))
      })
      .once();
    setup_mock
      .expect_set_dynamic_metadata_string()
      .return_const(())
      .once();
    let incoming_policy = EgressPolicy::new_from_metadata(&mut setup_mock).unwrap();
    let colliding_hash = incoming_policy.hash;

    // Seed store with a distinct policy forced onto the same hash for `actor`.
    let mut colliding_existing = EgressPolicy::from_rules(vec![PolicyRule {
      pattern: "other.example.com".to_string(),
      protocol: Protocol::TlsPassthrough,
      ports: vec![443],
      any_port: false,
      has_effects: false,
    }]);
    colliding_existing.hash = colliding_hash;
    {
      let mut store = GlobalEgressPolicyStore::get_local_store();
      let (canon, _) = store.intern(Rc::new(colliding_existing)).unwrap();
      store.upsert_actor(actor.to_string(), canon, Instant::now(), DEFAULT_MAX_CACHED_ACTORS);
    }

    let filter = new_filter(&test_config());
    let mut mock_filter = MockEnvoyHttpFilter::default();
    mock_filter
      .expect_get_filter_state_bytes()
      .withf(|key| key == ATE_ACTOR_IDENTITY)
      .returning(move |_| Some(EnvoyBuffer::new(actor.as_bytes())))
      .once();
    mock_filter
      .expect_get_metadata_string()
      .withf(|source, namespace, key| {
        *source == envoy_dynamic_module_type_metadata_source::Dynamic
          && namespace == ATE_POLICY_EGRESS_NAMESPACE
          && key == ATE_POLICY_JSON_KEY
      })
      .returning(|_, _, _| {
        Some(EnvoyBuffer::new(
          br#"{"rules":[{"pattern":"api.example.com","protocol":"https","ports":[443]}]}"#,
        ))
      })
      .once();
    mock_filter
      .expect_set_dynamic_metadata_string()
      .withf(|namespace, key, value| {
        namespace == ATE_POLICY_EGRESS_NAMESPACE && key == ATE_POLICY_JSON_KEY && value.is_empty()
      })
      .return_const(())
      .once();
    mock_filter
      .expect_decrease_gauge()
      .withf(|id, value| *id == EnvoyGaugeId(1) && *value == 1)
      .returning(|_, _| Ok(()))
      .once();
    mock_filter
      .expect_send_response()
      .withf(|status_code, headers, body, details| {
        *status_code == 400
          && headers.is_empty()
          && body == &Some(&b"hash collision"[..])
          && details == &Some("hash_collision")
      })
      .return_const(())
      .once();

    assert_eq!(
      filter.on_request_headers(&mut mock_filter, false),
      envoy_dynamic_module_type_on_http_filter_request_headers_status::StopIteration
    );
    assert!(filter.policy.borrow().is_none());
    assert_eq!(GlobalEgressPolicyStore::get_local_store_ref().actor_count(), 0);
    assert_eq!(GlobalEgressPolicyStore::get_local_store_ref().unique_policy_count(), 0);
    clear_store();
  }

  #[test]
  fn test_on_request_headers_fifo_eviction_updates_store_size_gauge() {
    clear_store();
    let config = test_config();
    let actor_a = b"spiffe://substrate-actor.local/worker-for-actor/default/a";
    let actor_b = b"spiffe://substrate-actor.local/worker-for-actor/default/b";
    let policy_a = br#"{"rules":[{"pattern":"a.example.com","protocol":"https","ports":[443]}]}"#;
    let policy_b = br#"{"rules":[{"pattern":"b.example.com","protocol":"https","ports":[443]}]}"#;

    let fa = new_filter(&config);
    let mut mock = MockEnvoyHttpFilter::default();
    mock
      .expect_get_filter_state_bytes()
      .withf(|key| key == ATE_ACTOR_IDENTITY)
      .returning(move |_| Some(EnvoyBuffer::new(actor_a)))
      .once();
    mock
      .expect_get_metadata_string()
      .returning(move |_, _, _| Some(EnvoyBuffer::new(policy_a)))
      .once();
    mock.expect_set_dynamic_metadata_string().return_const(()).once();
    mock
      .expect_increase_gauge()
      .withf(|id, value| *id == EnvoyGaugeId(1) && *value == 1)
      .returning(|_, _| Ok(()))
      .once();
    mock.expect_set_filter_state_bytes().returning(|_, _| true).once();
    assert_eq!(
      fa.on_request_headers_with_max_actors(&mut mock, 1),
      envoy_dynamic_module_type_on_http_filter_request_headers_status::Continue
    );
    fa.on_stream_complete(&mut mock);

    // Storing actor B with capacity 1 inserts policy B (+1) and evicts actor A's policy A (-1).
    let fb = new_filter(&config);
    mock
      .expect_get_filter_state_bytes()
      .withf(|key| key == ATE_ACTOR_IDENTITY)
      .returning(move |_| Some(EnvoyBuffer::new(actor_b)))
      .once();
    mock
      .expect_get_metadata_string()
      .returning(move |_, _, _| Some(EnvoyBuffer::new(policy_b)))
      .once();
    mock.expect_set_dynamic_metadata_string().return_const(()).once();
    mock
      .expect_increase_gauge()
      .withf(|id, value| *id == EnvoyGaugeId(1) && *value == 1)
      .returning(|_, _| Ok(()))
      .once();
    mock
      .expect_decrease_gauge()
      .withf(|id, value| *id == EnvoyGaugeId(1) && *value == 1)
      .returning(|_, _| Ok(()))
      .once();
    mock.expect_set_filter_state_bytes().returning(|_, _| true).once();
    assert_eq!(
      fb.on_request_headers_with_max_actors(&mut mock, 1),
      envoy_dynamic_module_type_on_http_filter_request_headers_status::Continue
    );
    fb.on_stream_complete(&mut mock);

    assert_eq!(GlobalEgressPolicyStore::get_local_store_ref().actor_count(), 1);
    assert_eq!(GlobalEgressPolicyStore::get_local_store_ref().unique_policy_count(), 1);
    clear_store();
  }

  #[test]
  fn test_on_request_headers_shared_policy_update_and_reentry_gauge_accounting() {
    clear_store();
    let config = test_config();
    let actor_a = b"spiffe://substrate-actor.local/worker-for-actor/default/a";
    let actor_b = b"spiffe://substrate-actor.local/worker-for-actor/default/b";
    let policy_a = br#"{"rules":[{"pattern":"a.example.com","protocol":"https","ports":[443]}]}"#;
    let policy_b = br#"{"rules":[{"pattern":"b.example.com","protocol":"https","ports":[443]}]}"#;

    let mut mock = MockEnvoyHttpFilter::default();
    for (actor, pol) in [(actor_a, policy_a), (actor_b, policy_b)] {
      let f = new_filter(&config);
      mock
        .expect_get_filter_state_bytes()
        .withf(|key| key == ATE_ACTOR_IDENTITY)
        .returning(move |_| Some(EnvoyBuffer::new(actor)))
        .once();
      mock
        .expect_get_metadata_string()
        .returning(move |_, _, _| Some(EnvoyBuffer::new(pol)))
        .once();
      mock.expect_set_dynamic_metadata_string().return_const(()).once();
      mock
        .expect_increase_gauge()
        .withf(|id, value| *id == EnvoyGaugeId(1) && *value == 1)
        .returning(|_, _| Ok(()))
        .once();
      mock.expect_set_filter_state_bytes().returning(|_, _| true).once();
      assert_eq!(
        f.on_request_headers(&mut mock, false),
        envoy_dynamic_module_type_on_http_filter_request_headers_status::Continue
      );
      f.on_stream_complete(&mut mock);
    }

    // Actor A updates to policy B already interned for actor B:
    // increments policy_shared (+1) and policy_updated (+1), frees old policy A (-1).
    let fa_update = new_filter(&config);
    mock
      .expect_get_filter_state_bytes()
      .withf(|key| key == ATE_ACTOR_IDENTITY)
      .returning(move |_| Some(EnvoyBuffer::new(actor_a)))
      .once();
    mock
      .expect_get_metadata_string()
      .returning(move |_, _, _| Some(EnvoyBuffer::new(policy_b)))
      .once();
    mock.expect_set_dynamic_metadata_string().return_const(()).once();
    mock
      .expect_increment_counter()
      .withf(|id, value| *id == EnvoyCounterId(3) && *value == 1)
      .returning(|_, _| Ok(()))
      .once();
    mock
      .expect_increment_counter()
      .withf(|id, value| *id == EnvoyCounterId(4) && *value == 1)
      .returning(|_, _| Ok(()))
      .once();
    mock
      .expect_decrease_gauge()
      .withf(|id, value| *id == EnvoyGaugeId(1) && *value == 1)
      .returning(|_, _| Ok(()))
      .once();
    mock.expect_set_filter_state_bytes().returning(|_, _| true).once();
    assert_eq!(
      fa_update.on_request_headers(&mut mock, false),
      envoy_dynamic_module_type_on_http_filter_request_headers_status::Continue
    );
    fa_update.on_stream_complete(&mut mock);
    assert_eq!(GlobalEgressPolicyStore::get_local_store_ref().actor_count(), 2);
    assert_eq!(GlobalEgressPolicyStore::get_local_store_ref().unique_policy_count(), 1);

    // Re-invoking on_request_headers on the same filter releases its previous
    // stream Rc via remove_if_unused before attaching the new policy.
    let policy_c = br#"{"rules":[{"pattern":"c.example.com","protocol":"https","ports":[443]}]}"#;
    let reentrant = new_filter(&config);
    mock
      .expect_get_filter_state_bytes()
      .withf(|key| key == ATE_ACTOR_IDENTITY)
      .returning(|_| None)
      .once();
    mock
      .expect_get_metadata_string()
      .returning(move |_, _, _| Some(EnvoyBuffer::new(policy_c)))
      .once();
    mock.expect_set_dynamic_metadata_string().return_const(()).once();
    mock
      .expect_increase_gauge()
      .withf(|id, value| *id == EnvoyGaugeId(1) && *value == 1)
      .returning(|_, _| Ok(()))
      .once();
    mock.expect_set_filter_state_bytes().returning(|_, _| true).once();
    assert_eq!(
      reentrant.on_request_headers(&mut mock, false),
      envoy_dynamic_module_type_on_http_filter_request_headers_status::Continue
    );
    mock
      .expect_get_filter_state_bytes()
      .withf(|key| key == ATE_ACTOR_IDENTITY)
      .returning(|_| None)
      .once();
    mock
      .expect_get_metadata_string()
      .returning(move |_, _, _| Some(EnvoyBuffer::new(policy_b)))
      .once();
    mock.expect_set_dynamic_metadata_string().return_const(()).once();
    mock
      .expect_increment_counter()
      .withf(|id, value| *id == EnvoyCounterId(3) && *value == 1)
      .returning(|_, _| Ok(()))
      .once();
    mock
      .expect_decrease_gauge()
      .withf(|id, value| *id == EnvoyGaugeId(1) && *value == 1)
      .returning(|_, _| Ok(()))
      .once();
    mock.expect_set_filter_state_bytes().returning(|_, _| true).once();
    assert_eq!(
      reentrant.on_request_headers(&mut mock, false),
      envoy_dynamic_module_type_on_http_filter_request_headers_status::Continue
    );
    reentrant.on_stream_complete(&mut mock);
    assert_eq!(GlobalEgressPolicyStore::get_local_store_ref().unique_policy_count(), 1);
    clear_store();
  }
}
