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

//! The egress-policy-pep HTTP filter enforces egress policy on HTTPS requests
//! in the MITM filter chain.
//!
//! The filter checks whether the cached policy is fresh by reading the Unix
//! epoch timestamp (seconds) from the `dev.ate.egress.policy.created_at`
//! filter state and comparing its age against `cache_ttl` (5s default).
//! `created_at` is written on the outer CONNECT chain and refreshed by
//! `policy_refresh_filter`. If the policy is stale (or `created_at` is in the
//! future due to a clock jump), the filter falls through to `ext_proc`.
//!
//! When the policy is fresh:
//! - Nested `CONNECT` requests are denied locally with 403.
//! - Protocol upgrades (including WebSocket handshakes), requests whose
//!   normalized `:authority` hostname differs from the normalized TLS SNI, and
//!   requests matching a rule with `has_effects` fall through to `ext_proc`.
//! - Requests matching an effect-free MITM rule skip `ext_proc` by setting
//!   `dev.ate.policy.egress.skip_callout = true` and the egress routing
//!   dynamic metadata directly.

use std::{
  rc::Rc,
  time::{Duration, SystemTime, UNIX_EPOCH},
};

use crate::constants::{ATE_EGRESS_POLICY_CREATED_AT, ATE_POLICY_EGRESS_HASH, SNI_MODE_MITM};
use crate::egress_policy::{normalize_hostname, EgressPolicy, SniRule};
use crate::egress_policy_store::GlobalEgressPolicyStore;
use crate::pep_config::Config;
use envoy_proxy_dynamic_modules_rust_sdk::{
  abi::{
    envoy_dynamic_module_type_attribute_id,
    envoy_dynamic_module_type_on_http_filter_request_headers_status,
  },
  envoy_log_trace, EnvoyCounterId, EnvoyHttpFilter, HttpFilter,
};

/// Filter state key indicating that ext_proc callout should be skipped for the
/// current request.
pub const ATE_POLICY_EGRESS_SKIP_CALLOUT: &[u8] = b"dev.ate.policy.egress.skip_callout";

/// Dynamic metadata namespace for egress routing decisions.
pub const EGRESS_METADATA_NAMESPACE: &str = "dev.ate.egress";

/// Dynamic metadata key for the egress dial mode.
pub const EGRESS_DIAL_KEY: &str = "dial";

/// Dynamic metadata value for dialing by hostname.
pub const EGRESS_DIAL_NAME: &str = "name";

/// Dynamic metadata key for the hostname to dial.
pub const EGRESS_DIAL_HOST_KEY: &str = "host";

/// Response body returned when a CONNECT request is rejected.
const CONNECT_DENIED_BODY: &[u8] = b"CONNECT egress is not supported";

/// Outcome of local policy evaluation in [`EgressPolicyPepFilter`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EnforcementOutcome {
  /// Allowed locally; `ext_proc` callout is skipped.
  AllowedLocally,
  /// Deferred to `ext_proc` (rule has effects, upgrade, SNI/`:authority` mismatch, or unmatched).
  ForwardToExtProc,
  /// Rejected locally with an HTTP error response.
  Rejected,
}

/// Per-stream HTTP filter instance for egress policy enforcement.
pub struct EgressPolicyPepFilter {
  pub(crate) config: Config,
  pub(crate) cache_hit_counter: EnvoyCounterId,
  pub(crate) cache_miss_counter: EnvoyCounterId,
  pub(crate) allowed_counter: EnvoyCounterId,
  pub(crate) rejected_counter: EnvoyCounterId,
  pub(crate) has_effects_counter: EnvoyCounterId,
}

/// Returns the hostname portion of an `:authority` header value, stripping any
/// `:port` suffix if present.
fn authority_hostname(authority: &[u8]) -> &[u8] {
  match authority.iter().position(|&b| b == b':') {
    Some(idx) => &authority[..idx],
    None => authority,
  }
}

/// Reports whether the current request carries an `Upgrade` header.
fn is_upgrade_request<EHF: EnvoyHttpFilter>(envoy_filter: &mut EHF) -> bool {
  envoy_filter.get_request_header_value("upgrade").is_some()
}

/// Reports whether the current request is an HTTP CONNECT request.
fn is_connect_request<EHF: EnvoyHttpFilter>(envoy_filter: &mut EHF) -> bool {
  envoy_filter
    .get_request_header_value(":method")
    .is_some_and(|v| v.as_slice().eq_ignore_ascii_case(b"CONNECT"))
}

impl EgressPolicyPepFilter {
  fn get_policy<EHF: EnvoyHttpFilter>(&self, envoy_filter: &mut EHF) -> Option<Rc<EgressPolicy>> {
    let created_at_secs = envoy_filter
      .get_filter_state_bytes(ATE_EGRESS_POLICY_CREATED_AT)
      .and_then(|value| std::str::from_utf8(value.as_slice()).ok()?.parse::<u64>().ok())?;
    let created_at = UNIX_EPOCH.checked_add(Duration::from_secs(created_at_secs))?;
    // Treat negative age (clock stepped backwards so created_at is in the future) as stale.
    let age = SystemTime::now().duration_since(created_at).ok()?;
    if age > self.config.cache_ttl {
      return None;
    }
    envoy_filter
      .get_filter_state_bytes(ATE_POLICY_EGRESS_HASH)
      .and_then(|value| std::str::from_utf8(value.as_slice()).ok()?.parse::<u64>().ok())
      .and_then(|hash| GlobalEgressPolicyStore::get_local_store().lookup(hash))
  }

  fn maybe_skip_extproc<EHF: EnvoyHttpFilter>(
    &self,
    envoy_filter: &mut EHF,
    rule: &SniRule,
    hostname: &str,
  ) -> EnforcementOutcome {
    if rule.has_effects {
      let _ = envoy_filter.increment_counter(self.has_effects_counter, 1);
      return EnforcementOutcome::ForwardToExtProc;
    }
    let _ = envoy_filter.set_filter_state_bytes(ATE_POLICY_EGRESS_SKIP_CALLOUT, b"true");
    envoy_filter.set_dynamic_metadata_string(
      EGRESS_METADATA_NAMESPACE,
      EGRESS_DIAL_KEY,
      EGRESS_DIAL_NAME,
    );
    envoy_filter.set_dynamic_metadata_string(
      EGRESS_METADATA_NAMESPACE,
      EGRESS_DIAL_HOST_KEY,
      hostname,
    );
    envoy_filter.clear_route_cache();
    EnforcementOutcome::AllowedLocally
  }

  /// Enforces the egress policy on the current HTTP request.
  fn enforce_egress_policy<EHF: EnvoyHttpFilter>(
    &self,
    envoy_filter: &mut EHF,
    policy: &EgressPolicy,
  ) -> EnforcementOutcome {
    // TODO(yanavlasov): prevent CONNECT in the filter chain config, so this additional
    // check is not needed.
    if is_connect_request(envoy_filter) {
      envoy_filter.send_response(403, &[], Some(CONNECT_DENIED_BODY), None);
      return EnforcementOutcome::Rejected;
    }
    // Defer protocol upgrades (WebSocket handshakes and unsupported upgrades)
    // to ext_proc so upgrade policy and credential injection stay in one place.
    if is_upgrade_request(envoy_filter) {
      return EnforcementOutcome::ForwardToExtProc;
    }

    let Some(sni) = envoy_filter
      .get_attribute_string(envoy_dynamic_module_type_attribute_id::ConnectionRequestedServerName)
      .and_then(|s| std::str::from_utf8(s.as_slice()).ok().map(normalize_hostname))
    else {
      return EnforcementOutcome::ForwardToExtProc;
    };
    let Some(authority_host) = envoy_filter
      .get_request_header_value(":authority")
      .and_then(|a| {
        std::str::from_utf8(authority_hostname(a.as_slice()))
          .ok()
          .map(normalize_hostname)
      })
    else {
      return EnforcementOutcome::ForwardToExtProc;
    };
    // Defer requests whose Host/:authority differs from TLS SNI to ext_proc.
    if sni != authority_host {
      return EnforcementOutcome::ForwardToExtProc;
    }

    let Some(rule) = policy
      .rules
      .iter()
      .find(|rule| rule.mode == SNI_MODE_MITM && rule.pattern_matches(&sni))
    else {
      return EnforcementOutcome::ForwardToExtProc;
    };
    self.maybe_skip_extproc(envoy_filter, rule, &sni)
  }
}

impl<EHF: EnvoyHttpFilter> HttpFilter<EHF> for EgressPolicyPepFilter {
  fn on_request_headers(
    &self,
    envoy_filter: &mut EHF,
    end_of_stream: bool,
  ) -> envoy_dynamic_module_type_on_http_filter_request_headers_status {
    envoy_log_trace!(
      "egress policy pep: on_request_headers end_of_stream={}",
      end_of_stream
    );
    if !self.config.cache_enabled {
      return envoy_dynamic_module_type_on_http_filter_request_headers_status::Continue;
    }
    match self.get_policy(envoy_filter) {
      Some(policy) => {
        let _ = envoy_filter.increment_counter(self.cache_hit_counter, 1);
        match self.enforce_egress_policy(envoy_filter, &policy) {
          EnforcementOutcome::AllowedLocally => {
            let _ = envoy_filter.increment_counter(self.allowed_counter, 1);
            envoy_dynamic_module_type_on_http_filter_request_headers_status::Continue
          }
          EnforcementOutcome::ForwardToExtProc => {
            envoy_dynamic_module_type_on_http_filter_request_headers_status::Continue
          }
          EnforcementOutcome::Rejected => {
            let _ = envoy_filter.increment_counter(self.rejected_counter, 1);
            envoy_dynamic_module_type_on_http_filter_request_headers_status::StopIteration
          }
        }
      }
      None => {
        let _ = envoy_filter.increment_counter(self.cache_miss_counter, 1);
        envoy_dynamic_module_type_on_http_filter_request_headers_status::Continue
      }
    }
  }
}

// ==========================================
// Tests
// ==========================================

#[cfg(test)]
mod tests {
  use super::*;
  use envoy_proxy_dynamic_modules_rust_sdk::{EnvoyBuffer, MockEnvoyHttpFilter};

  fn test_filter() -> EgressPolicyPepFilter {
    EgressPolicyPepFilter {
      config: Config::default(),
      cache_hit_counter: EnvoyCounterId(1),
      cache_miss_counter: EnvoyCounterId(2),
      allowed_counter: EnvoyCounterId(3),
      rejected_counter: EnvoyCounterId(4),
      has_effects_counter: EnvoyCounterId(5),
    }
  }

  fn expect_no_connect_or_upgrade(mock_filter: &mut MockEnvoyHttpFilter) {
    mock_filter
      .expect_get_request_header_value()
      .withf(|key| key == ":method")
      .times(1)
      .returning(|_| Some(EnvoyBuffer::new(b"GET")));
    mock_filter
      .expect_get_request_header_value()
      .withf(|key| key == "upgrade")
      .times(1)
      .returning(|_| None);
  }

  #[test]
  fn test_enforce_egress_policy_defers_upgrade_to_ext_proc() {
    let filter = test_filter();
    let policy = EgressPolicy {
      rules: Vec::new(),
      hash: 1,
    };
    let mut mock_filter = MockEnvoyHttpFilter::new();
    mock_filter
      .expect_get_request_header_value()
      .withf(|key| key == ":method")
      .times(1)
      .returning(|_| Some(EnvoyBuffer::new(b"GET")));
    mock_filter
      .expect_get_request_header_value()
      .withf(|key| key == "upgrade")
      .times(1)
      .returning(|_| Some(EnvoyBuffer::new(b"websocket")));
    mock_filter.expect_send_response().times(0);
    mock_filter.expect_set_filter_state_bytes().times(0);

    assert_eq!(
      filter.enforce_egress_policy(&mut mock_filter, &policy),
      EnforcementOutcome::ForwardToExtProc
    );
  }

  #[test]
  fn test_enforce_egress_policy_rejects_connect() {
    let filter = test_filter();
    let policy = EgressPolicy {
      rules: Vec::new(),
      hash: 1,
    };
    let mut mock_filter = MockEnvoyHttpFilter::new();
    mock_filter
      .expect_get_request_header_value()
      .withf(|key| key == ":method")
      .times(1)
      .returning(|_| Some(EnvoyBuffer::new(b"CONNECT")));
    mock_filter
      .expect_send_response()
      .withf(|status, headers, body, details| {
        *status == 403
          && headers.is_empty()
          && *body == Some(CONNECT_DENIED_BODY)
          && details.is_none()
      })
      .times(1)
      .returning(|_, _, _, _| {});

    assert_eq!(
      filter.enforce_egress_policy(&mut mock_filter, &policy),
      EnforcementOutcome::Rejected
    );
  }

  #[test]
  fn test_enforce_egress_policy_defers_missing_sni_to_ext_proc() {
    let filter = test_filter();
    let policy = EgressPolicy {
      rules: Vec::new(),
      hash: 1,
    };
    let mut mock_filter = MockEnvoyHttpFilter::new();
    expect_no_connect_or_upgrade(&mut mock_filter);
    mock_filter
      .expect_get_attribute_string()
      .withf(|id| *id == envoy_dynamic_module_type_attribute_id::ConnectionRequestedServerName)
      .times(1)
      .returning(|_| None);
    mock_filter.expect_send_response().times(0);
    mock_filter.expect_set_filter_state_bytes().times(0);

    assert_eq!(
      filter.enforce_egress_policy(&mut mock_filter, &policy),
      EnforcementOutcome::ForwardToExtProc
    );
  }

  #[test]
  fn test_enforce_egress_policy_defers_sni_authority_mismatch_to_ext_proc() {
    let filter = test_filter();
    let policy = EgressPolicy {
      rules: vec![SniRule {
        pattern: "example.com".to_string(),
        mode: SNI_MODE_MITM.to_string(),
        has_effects: false,
      }],
      hash: 1,
    };

    for authority in [
      Some(&b"other.example.com"[..]),
      Some(&b"other.example.com:8443"[..]),
      None,
    ] {
      let mut mock_filter = MockEnvoyHttpFilter::new();
      expect_no_connect_or_upgrade(&mut mock_filter);
      mock_filter
        .expect_get_attribute_string()
        .withf(|id| *id == envoy_dynamic_module_type_attribute_id::ConnectionRequestedServerName)
        .times(1)
        .returning(|_| Some(EnvoyBuffer::new(b"example.com")));
      mock_filter
        .expect_get_request_header_value()
        .withf(|key| key == ":authority")
        .times(1)
        .returning(move |_| authority.map(EnvoyBuffer::new));
      mock_filter.expect_send_response().times(0);
      mock_filter.expect_set_filter_state_bytes().times(0);

      assert_eq!(
        filter.enforce_egress_policy(&mut mock_filter, &policy),
        EnforcementOutcome::ForwardToExtProc
      );
    }
  }

  #[test]
  fn test_enforce_egress_policy_rule_with_effects_does_not_skip_ext_proc() {
    let filter = test_filter();
    let policy = EgressPolicy {
      rules: vec![SniRule {
        pattern: "example.com".to_string(),
        mode: SNI_MODE_MITM.to_string(),
        has_effects: true,
      }],
      hash: 1,
    };
    let mut mock_filter = MockEnvoyHttpFilter::new();
    expect_no_connect_or_upgrade(&mut mock_filter);
    mock_filter
      .expect_get_attribute_string()
      .withf(|id| *id == envoy_dynamic_module_type_attribute_id::ConnectionRequestedServerName)
      .times(1)
      .returning(|_| Some(EnvoyBuffer::new(b"example.com")));
    mock_filter
      .expect_get_request_header_value()
      .withf(|key| key == ":authority")
      .times(1)
      .returning(|_| Some(EnvoyBuffer::new(b"example.com:443")));
    let has_effects_counter = filter.has_effects_counter;
    mock_filter
      .expect_increment_counter()
      .withf(move |id, value| *id == has_effects_counter && *value == 1)
      .times(1)
      .returning(|_, _| Ok(()));
    mock_filter.expect_set_filter_state_bytes().times(0);
    mock_filter.expect_set_dynamic_metadata_string().times(0);
    mock_filter.expect_clear_route_cache().times(0);

    assert_eq!(
      filter.enforce_egress_policy(&mut mock_filter, &policy),
      EnforcementOutcome::ForwardToExtProc
    );
  }

  #[test]
  fn test_enforce_egress_policy_rule_without_effects_skips_ext_proc() {
    let filter = test_filter();
    let policy = EgressPolicy {
      rules: vec![SniRule {
        pattern: "example.com".to_string(),
        mode: SNI_MODE_MITM.to_string(),
        has_effects: false,
      }],
      hash: 1,
    };
    for (sni, authority) in [
      (&b"example.com"[..], &b"example.com:443"[..]),
      (&b"EXAMPLE.COM."[..], &b"example.com.:443"[..]),
      (&b"example.com"[..], &b"Example.Com."[..]),
    ] {
      let mut mock_filter = MockEnvoyHttpFilter::new();
      expect_no_connect_or_upgrade(&mut mock_filter);
      mock_filter
        .expect_get_attribute_string()
        .withf(|id| *id == envoy_dynamic_module_type_attribute_id::ConnectionRequestedServerName)
        .times(1)
        .returning(move |_| Some(EnvoyBuffer::new(sni)));
      mock_filter
        .expect_get_request_header_value()
        .withf(|key| key == ":authority")
        .times(1)
        .returning(move |_| Some(EnvoyBuffer::new(authority)));
      mock_filter
        .expect_set_filter_state_bytes()
        .withf(|key, value| key == ATE_POLICY_EGRESS_SKIP_CALLOUT && value == b"true")
        .times(1)
        .returning(|_, _| true);
      mock_filter
        .expect_set_dynamic_metadata_string()
        .withf(|namespace, key, value| {
          namespace == EGRESS_METADATA_NAMESPACE
            && key == EGRESS_DIAL_KEY
            && value == EGRESS_DIAL_NAME
        })
        .times(1)
        .returning(|_, _, _| {});
      mock_filter
        .expect_set_dynamic_metadata_string()
        .withf(|namespace, key, value| {
          namespace == EGRESS_METADATA_NAMESPACE
            && key == EGRESS_DIAL_HOST_KEY
            && value == "example.com"
        })
        .times(1)
        .returning(|_, _, _| {});
      mock_filter
        .expect_clear_route_cache()
        .times(1)
        .returning(|| {});
      mock_filter.expect_increment_counter().times(0);

      assert_eq!(
        filter.enforce_egress_policy(&mut mock_filter, &policy),
        EnforcementOutcome::AllowedLocally
      );
    }
  }

  #[test]
  fn test_on_request_headers_does_not_count_forwarded_requests_as_allowed() {
    let filter = test_filter();
    let policy = Rc::new(EgressPolicy {
      rules: vec![SniRule {
        pattern: "example.com".to_string(),
        mode: SNI_MODE_MITM.to_string(),
        has_effects: true,
      }],
      hash: 77,
    });
    GlobalEgressPolicyStore::get_local_store().store(77, &policy);

    let now_secs = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .unwrap()
      .as_secs()
      .to_string();
    let mut mock_filter = MockEnvoyHttpFilter::new();
    mock_filter
      .expect_get_filter_state_bytes()
      .withf(|key| key == ATE_EGRESS_POLICY_CREATED_AT)
      .times(1)
      .returning(move |_| Some(EnvoyBuffer::new(now_secs.as_bytes())));
    mock_filter
      .expect_get_filter_state_bytes()
      .withf(|key| key == ATE_POLICY_EGRESS_HASH)
      .times(1)
      .returning(|_| Some(EnvoyBuffer::new(b"77")));
    let cache_hit_counter = filter.cache_hit_counter;
    let has_effects_counter = filter.has_effects_counter;
    mock_filter
      .expect_increment_counter()
      .withf(move |id, value| *id == cache_hit_counter && *value == 1)
      .times(1)
      .returning(|_, _| Ok(()));
    expect_no_connect_or_upgrade(&mut mock_filter);
    mock_filter
      .expect_get_attribute_string()
      .withf(|id| *id == envoy_dynamic_module_type_attribute_id::ConnectionRequestedServerName)
      .times(1)
      .returning(|_| Some(EnvoyBuffer::new(b"example.com")));
    mock_filter
      .expect_get_request_header_value()
      .withf(|key| key == ":authority")
      .times(1)
      .returning(|_| Some(EnvoyBuffer::new(b"example.com")));
    mock_filter
      .expect_increment_counter()
      .withf(move |id, value| *id == has_effects_counter && *value == 1)
      .times(1)
      .returning(|_, _| Ok(()));

    assert_eq!(
      filter.on_request_headers(&mut mock_filter, false),
      envoy_dynamic_module_type_on_http_filter_request_headers_status::Continue
    );
    GlobalEgressPolicyStore::get_local_store().remove(77);
  }

  #[test]
  fn test_get_policy_fresh_stale_and_future_clock() {
    let filter = test_filter();
    let policy = Rc::new(EgressPolicy {
      rules: Vec::new(),
      hash: 42,
    });
    GlobalEgressPolicyStore::get_local_store().store(42, &policy);

    let now_secs = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .unwrap()
      .as_secs();

    let fresh_timestamp = now_secs.to_string();
    let mut mock_filter = MockEnvoyHttpFilter::new();
    mock_filter
      .expect_get_filter_state_bytes()
      .withf(|key| key == ATE_EGRESS_POLICY_CREATED_AT)
      .times(1)
      .returning(move |_| Some(EnvoyBuffer::new(fresh_timestamp.as_bytes())));
    mock_filter
      .expect_get_filter_state_bytes()
      .withf(|key| key == ATE_POLICY_EGRESS_HASH)
      .times(1)
      .returning(|_| Some(EnvoyBuffer::new(b"42")));
    assert_eq!(filter.get_policy(&mut mock_filter), Some(Rc::clone(&policy)));

    let stale_timestamp = (now_secs - filter.config.cache_ttl.as_secs() - 1).to_string();
    let mut stale_mock = MockEnvoyHttpFilter::new();
    stale_mock
      .expect_get_filter_state_bytes()
      .withf(|key| key == ATE_EGRESS_POLICY_CREATED_AT)
      .times(1)
      .returning(move |_| Some(EnvoyBuffer::new(stale_timestamp.as_bytes())));
    stale_mock.expect_get_filter_state_bytes().times(0);
    assert!(filter.get_policy(&mut stale_mock).is_none());

    // A timestamp in the future (clock stepped backwards) must be treated as stale.
    let future_timestamp = (now_secs + 60).to_string();
    let mut future_mock = MockEnvoyHttpFilter::new();
    future_mock
      .expect_get_filter_state_bytes()
      .withf(|key| key == ATE_EGRESS_POLICY_CREATED_AT)
      .times(1)
      .returning(move |_| Some(EnvoyBuffer::new(future_timestamp.as_bytes())));
    future_mock.expect_get_filter_state_bytes().times(0);
    assert!(filter.get_policy(&mut future_mock).is_none());

    GlobalEgressPolicyStore::get_local_store().remove(42);
  }
}
