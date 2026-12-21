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
//! The filter looks up the actor's cached policy in `GlobalEgressPolicyStore`
//! using `dev.ate.actor.identity` and checks freshness against `cache_ttl`
//! (5s default). If no cached entry exists or its age exceeds `cache_ttl`, the
//! filter falls through to `ext_proc`.
//!
//! When a fresh cached policy is found:
//! - Nested `CONNECT` requests are denied locally with 403.
//! - Protocol upgrades (including WebSocket handshakes), requests whose
//!   normalized `:authority` hostname differs from the normalized TLS SNI,
//!   requests without a valid dialed port in `dev.ate.connect.authority`,
//!   and requests matching a rule with `has_effects` fall through to `ext_proc`.
//! - Requests matching an effect-free `https` rule for the SNI and dialed port
//!   skip `ext_proc` by setting `dev.ate.policy.egress.skip_callout = true`
//!   and the egress routing dynamic metadata directly.

use std::rc::Rc;
use std::time::Instant;

use envoy_proxy_dynamic_modules_rust_sdk::{
  abi::{
    envoy_dynamic_module_type_attribute_id,
    envoy_dynamic_module_type_on_http_filter_request_headers_status,
  },
  envoy_log_trace, EnvoyCounterId, EnvoyHttpFilter, HttpFilter,
};

use crate::constants::{ATE_ACTOR_IDENTITY, ATE_CONNECT_AUTHORITY};
use crate::egress_policy::{
  normalize_hostname, parse_authority_port, parse_request_authority_hostname, EgressPolicy,
  PolicyRule,
};
use crate::egress_policy_store::GlobalEgressPolicyStore;
use crate::pep_config::Config;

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
    let actor_buf = envoy_filter.get_filter_state_bytes(ATE_ACTOR_IDENTITY)?;
    let actor_id = std::str::from_utf8(actor_buf.as_slice())
      .ok()
      .filter(|s| !s.is_empty())?;
    GlobalEgressPolicyStore::get_local_store_ref().lookup_by_actor(
      actor_id,
      Instant::now(),
      self.config.cache_ttl,
    )
  }

  fn maybe_skip_extproc<EHF: EnvoyHttpFilter>(
    &self,
    envoy_filter: &mut EHF,
    rule: &PolicyRule,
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
      .and_then(|s| normalize_hostname(std::str::from_utf8(s.as_slice()).ok()?))
    else {
      return EnforcementOutcome::ForwardToExtProc;
    };
    let Some(authority_host) = envoy_filter
      .get_request_header_value(":authority")
      .and_then(|a| parse_request_authority_hostname(a.as_slice()))
    else {
      return EnforcementOutcome::ForwardToExtProc;
    };
    // Defer requests whose Host/:authority differs from TLS SNI to ext_proc.
    if sni != authority_host {
      return EnforcementOutcome::ForwardToExtProc;
    }
    let Some(port) = envoy_filter
      .get_filter_state_bytes(ATE_CONNECT_AUTHORITY)
      .and_then(|a| parse_authority_port(a.as_slice()))
    else {
      return EnforcementOutcome::ForwardToExtProc;
    };

    let Some(rule) = policy.match_https(&sni, port) else {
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
    if !self.config.is_cache_enabled() {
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
  use crate::egress_policy::Protocol;
  use crate::egress_policy_store::DEFAULT_MAX_CACHED_ACTORS;
  use envoy_proxy_dynamic_modules_rust_sdk::{EnvoyBuffer, MockEnvoyHttpFilter};
  use std::time::Duration;

  fn clear_store() {
    GlobalEgressPolicyStore::get_local_store().clear();
  }

  fn https_rule(pattern: &str, ports: &[u16], any_port: bool, has_effects: bool) -> PolicyRule {
    PolicyRule {
      pattern: pattern.to_string(),
      protocol: Protocol::Https,
      ports: ports.to_vec(),
      any_port,
      has_effects,
    }
  }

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

  fn expect_sni_authority_and_dialed(
    mock_filter: &mut MockEnvoyHttpFilter,
    sni: &'static [u8],
    authority: &'static [u8],
    dialed: &'static [u8],
  ) {
    expect_no_connect_or_upgrade(mock_filter);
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
      .expect_get_filter_state_bytes()
      .withf(|key| key == ATE_CONNECT_AUTHORITY)
      .times(1)
      .returning(move |_| Some(EnvoyBuffer::new(dialed)));
  }

  #[test]
  fn test_enforce_egress_policy_defers_upgrade_to_ext_proc() {
    let filter = test_filter();
    let policy = EgressPolicy::from_rules(Vec::new());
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
    let policy = EgressPolicy::from_rules(Vec::new());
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
  fn test_enforce_egress_policy_defers_missing_or_invalid_sni_and_authority() {
    let filter = test_filter();
    let policy = EgressPolicy::from_rules(vec![https_rule("*", &[], true, false)]);

    for bad_sni in [None, Some(&b"192.0.2.1"[..]), Some(&b"exa mple.com"[..])] {
      let mut mock_filter = MockEnvoyHttpFilter::new();
      expect_no_connect_or_upgrade(&mut mock_filter);
      mock_filter
        .expect_get_attribute_string()
        .withf(|id| *id == envoy_dynamic_module_type_attribute_id::ConnectionRequestedServerName)
        .times(1)
        .returning(move |_| bad_sni.map(EnvoyBuffer::new));
      mock_filter.expect_send_response().times(0);
      mock_filter.expect_set_filter_state_bytes().times(0);

      assert_eq!(
        filter.enforce_egress_policy(&mut mock_filter, &policy),
        EnforcementOutcome::ForwardToExtProc
      );
    }

    for authority in [
      Some(&b"other.example.com"[..]),
      Some(&b"other.example.com:8443"[..]),
      Some(&b"example.com:0"[..]),
      Some(&b"example.com:99999"[..]),
      Some(&b"example.com:notaport"[..]),
      Some(&b"192.0.2.1:443"[..]),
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
  fn test_enforce_egress_policy_checks_dialed_port_and_protocol() {
    let filter = test_filter();
    let policy = EgressPolicy::from_rules(vec![
      PolicyRule {
        pattern: "http-only.example.com".to_string(),
        protocol: Protocol::Http,
        ports: vec![443],
        any_port: false,
        has_effects: false,
      },
      PolicyRule {
        pattern: "pinned.example.com".to_string(),
        protocol: Protocol::TlsPassthrough,
        ports: vec![443],
        any_port: false,
        has_effects: false,
      },
      https_rule("example.com", &[8443], false, false),
    ]);

    // Dialed port 443 does not match rule restricted to 8443, and missing/invalid authority defers.
    for dialed in [None, Some(&b"93.184.216.34:443"[..]), Some(&b"example.com"[..])] {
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
        .returning(|_| Some(EnvoyBuffer::new(b"example.com:8443")));
      mock_filter
        .expect_get_filter_state_bytes()
        .withf(|key| key == ATE_CONNECT_AUTHORITY)
        .times(1)
        .returning(move |_| dialed.map(EnvoyBuffer::new));
      assert_eq!(
        filter.enforce_egress_policy(&mut mock_filter, &policy),
        EnforcementOutcome::ForwardToExtProc
      );
    }

    // Http and tls_passthrough rules are never matched on the MITM leg.
    for host in [&b"http-only.example.com"[..], &b"pinned.example.com"[..]] {
      let mut mock_filter = MockEnvoyHttpFilter::new();
      expect_sni_authority_and_dialed(&mut mock_filter, host, host, b"93.184.216.34:443");
      assert_eq!(
        filter.enforce_egress_policy(&mut mock_filter, &policy),
        EnforcementOutcome::ForwardToExtProc
      );
    }

    // Matching dialed port 8443 on an IPv6 or named CONNECT authority skips ext_proc.
    for dialed in [&b"[2001:db8::1]:8443"[..], b"example.com:8443"] {
      let mut allowed_mock = MockEnvoyHttpFilter::new();
      expect_sni_authority_and_dialed(&mut allowed_mock, b"example.com", b"example.com", dialed);
      allowed_mock
        .expect_set_filter_state_bytes()
        .withf(|key, value| key == ATE_POLICY_EGRESS_SKIP_CALLOUT && value == b"true")
        .times(1)
        .returning(|_, _| true);
      allowed_mock
        .expect_set_dynamic_metadata_string()
        .times(2)
        .returning(|_, _, _| {});
      allowed_mock
        .expect_clear_route_cache()
        .times(1)
        .returning(|| {});
      assert_eq!(
        filter.enforce_egress_policy(&mut allowed_mock, &policy),
        EnforcementOutcome::AllowedLocally
      );
    }
  }

  #[test]
  fn test_enforce_egress_policy_rule_with_effects_does_not_skip_ext_proc() {
    let filter = test_filter();
    let policy = EgressPolicy::from_rules(vec![https_rule("example.com", &[443], false, true)]);
    let mut mock_filter = MockEnvoyHttpFilter::new();
    expect_sni_authority_and_dialed(
      &mut mock_filter,
      b"example.com",
      b"example.com:443",
      b"93.184.216.34:443",
    );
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
    let policy = EgressPolicy::from_rules(vec![https_rule("example.com", &[443], false, false)]);
    for (sni, authority) in [
      (&b"example.com"[..], &b"example.com:443"[..]),
      (&b"EXAMPLE.COM."[..], &b"example.com.:443"[..]),
      (&b"example.com"[..], &b"Example.Com."[..]),
    ] {
      let mut mock_filter = MockEnvoyHttpFilter::new();
      expect_sni_authority_and_dialed(&mut mock_filter, sni, authority, b"93.184.216.34:443");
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
    clear_store();
    let filter = test_filter();
    let actor = "spiffe://substrate-actor.local/worker-for-actor/default/a1";
    let policy = Rc::new(EgressPolicy::from_rules(vec![https_rule(
      "example.com",
      &[443],
      false,
      true,
    )]));
    {
      let mut store = GlobalEgressPolicyStore::get_local_store();
      let (canon, _) = store.intern(Rc::clone(&policy)).unwrap();
      store.upsert_actor(actor.to_string(), canon, Instant::now(), DEFAULT_MAX_CACHED_ACTORS);
    }

    let mut mock_filter = MockEnvoyHttpFilter::new();
    mock_filter
      .expect_get_filter_state_bytes()
      .withf(|key| key == ATE_ACTOR_IDENTITY)
      .times(1)
      .returning(move |_| Some(EnvoyBuffer::new(actor.as_bytes())));
    let cache_hit_counter = filter.cache_hit_counter;
    let has_effects_counter = filter.has_effects_counter;
    mock_filter
      .expect_increment_counter()
      .withf(move |id, value| *id == cache_hit_counter && *value == 1)
      .times(1)
      .returning(|_, _| Ok(()));
    expect_sni_authority_and_dialed(
      &mut mock_filter,
      b"example.com",
      b"example.com",
      b"93.184.216.34:443",
    );
    mock_filter
      .expect_increment_counter()
      .withf(move |id, value| *id == has_effects_counter && *value == 1)
      .times(1)
      .returning(|_, _| Ok(()));

    assert_eq!(
      filter.on_request_headers(&mut mock_filter, false),
      envoy_dynamic_module_type_on_http_filter_request_headers_status::Continue
    );
    clear_store();
  }

  #[test]
  fn test_get_policy_actor_lookup_fresh_stale_and_zero_ttl() {
    clear_store();
    let mut filter = test_filter();
    let actor = "spiffe://substrate-actor.local/worker-for-actor/default/a1";
    let policy = Rc::new(EgressPolicy::from_rules(Vec::new()));
    let now = Instant::now();
    {
      let mut store = GlobalEgressPolicyStore::get_local_store();
      let (canon, _) = store.intern(Rc::clone(&policy)).unwrap();
      store.upsert_actor(actor.to_string(), canon, now, DEFAULT_MAX_CACHED_ACTORS);
    }

    let mut hit_mock = MockEnvoyHttpFilter::new();
    hit_mock
      .expect_get_filter_state_bytes()
      .withf(|key| key == ATE_ACTOR_IDENTITY)
      .times(1)
      .returning(move |_| Some(EnvoyBuffer::new(actor.as_bytes())));
    assert_eq!(filter.get_policy(&mut hit_mock), Some(Rc::clone(&policy)));

    // Missing or empty actor identity misses.
    for val in [None, Some(&b""[..])] {
      let mut missing_mock = MockEnvoyHttpFilter::new();
      missing_mock
        .expect_get_filter_state_bytes()
        .withf(|key| key == ATE_ACTOR_IDENTITY)
        .times(1)
        .returning(move |_| val.map(EnvoyBuffer::new));
      assert!(filter.get_policy(&mut missing_mock).is_none());
    }

    // Backdate the actor entry beyond TTL to verify expiry without sleeping.
    {
      let mut store = GlobalEgressPolicyStore::get_local_store();
      if let Some(old_now) = now.checked_sub(Duration::from_secs(10)) {
        let (canon, _) = store.intern(Rc::clone(&policy)).unwrap();
        store.upsert_actor(actor.to_string(), canon, old_now, DEFAULT_MAX_CACHED_ACTORS);
      } else {
        filter.config.cache_ttl = Duration::ZERO;
      }
    }
    let mut stale_mock = MockEnvoyHttpFilter::new();
    stale_mock
      .expect_get_filter_state_bytes()
      .withf(|key| key == ATE_ACTOR_IDENTITY)
      .times(1)
      .returning(move |_| Some(EnvoyBuffer::new(actor.as_bytes())));
    assert!(filter.get_policy(&mut stale_mock).is_none());

    clear_store();
  }

  #[test]
  fn test_on_request_headers_cache_disabled_skips_lookup_and_counters() {
    clear_store();
    let mut filter = test_filter();
    filter.config.cache_ttl = Duration::ZERO;
    let mut mock_filter = MockEnvoyHttpFilter::new();
    mock_filter.expect_get_filter_state_bytes().times(0);
    mock_filter.expect_increment_counter().times(0);

    assert_eq!(
      filter.on_request_headers(&mut mock_filter, false),
      envoy_dynamic_module_type_on_http_filter_request_headers_status::Continue
    );
    clear_store();
  }

  #[test]
  fn test_on_request_headers_allowed_locally_increments_hit_and_allowed() {
    clear_store();
    let filter = test_filter();
    let actor = "spiffe://substrate-actor.local/worker-for-actor/default/a1";
    let policy = Rc::new(EgressPolicy::from_rules(vec![https_rule(
      "example.com",
      &[443],
      false,
      false,
    )]));
    {
      let mut store = GlobalEgressPolicyStore::get_local_store();
      let (canon, _) = store.intern(policy).unwrap();
      store.upsert_actor(actor.to_string(), canon, Instant::now(), DEFAULT_MAX_CACHED_ACTORS);
    }

    let mut mock_filter = MockEnvoyHttpFilter::new();
    mock_filter
      .expect_get_filter_state_bytes()
      .withf(|key| key == ATE_ACTOR_IDENTITY)
      .times(1)
      .returning(move |_| Some(EnvoyBuffer::new(actor.as_bytes())));
    let cache_hit_counter = filter.cache_hit_counter;
    let allowed_counter = filter.allowed_counter;
    mock_filter
      .expect_increment_counter()
      .withf(move |id, value| *id == cache_hit_counter && *value == 1)
      .times(1)
      .returning(|_, _| Ok(()));
    expect_sni_authority_and_dialed(
      &mut mock_filter,
      b"example.com",
      b"example.com:443",
      b"93.184.216.34:443",
    );
    mock_filter
      .expect_set_filter_state_bytes()
      .withf(|key, value| key == ATE_POLICY_EGRESS_SKIP_CALLOUT && value == b"true")
      .times(1)
      .returning(|_, _| true);
    mock_filter.expect_set_dynamic_metadata_string().times(2).returning(|_, _, _| {});
    mock_filter.expect_clear_route_cache().times(1).returning(|| {});
    mock_filter
      .expect_increment_counter()
      .withf(move |id, value| *id == allowed_counter && *value == 1)
      .times(1)
      .returning(|_, _| Ok(()));

    assert_eq!(
      filter.on_request_headers(&mut mock_filter, false),
      envoy_dynamic_module_type_on_http_filter_request_headers_status::Continue
    );
    clear_store();
  }

  #[test]
  fn test_on_request_headers_rejected_connect_increments_rejected_and_stops() {
    clear_store();
    let filter = test_filter();
    let actor = "spiffe://substrate-actor.local/worker-for-actor/default/a1";
    let policy = Rc::new(EgressPolicy::from_rules(vec![https_rule(
      "example.com",
      &[443],
      false,
      false,
    )]));
    {
      let mut store = GlobalEgressPolicyStore::get_local_store();
      let (canon, _) = store.intern(policy).unwrap();
      store.upsert_actor(actor.to_string(), canon, Instant::now(), DEFAULT_MAX_CACHED_ACTORS);
    }

    let mut mock_filter = MockEnvoyHttpFilter::new();
    mock_filter
      .expect_get_filter_state_bytes()
      .withf(|key| key == ATE_ACTOR_IDENTITY)
      .times(1)
      .returning(move |_| Some(EnvoyBuffer::new(actor.as_bytes())));
    let cache_hit_counter = filter.cache_hit_counter;
    let rejected_counter = filter.rejected_counter;
    mock_filter
      .expect_increment_counter()
      .withf(move |id, value| *id == cache_hit_counter && *value == 1)
      .times(1)
      .returning(|_, _| Ok(()));
    mock_filter
      .expect_get_request_header_value()
      .withf(|key| key == ":method")
      .times(1)
      .returning(|_| Some(EnvoyBuffer::new(b"CONNECT")));
    mock_filter
      .expect_send_response()
      .withf(|status, _, body, _| *status == 403 && *body == Some(CONNECT_DENIED_BODY))
      .times(1)
      .returning(|_, _, _, _| {});
    mock_filter
      .expect_increment_counter()
      .withf(move |id, value| *id == rejected_counter && *value == 1)
      .times(1)
      .returning(|_, _| Ok(()));

    assert_eq!(
      filter.on_request_headers(&mut mock_filter, false),
      envoy_dynamic_module_type_on_http_filter_request_headers_status::StopIteration
    );
    clear_store();
  }

  #[test]
  fn test_on_request_headers_cache_miss_increments_miss_counter() {
    clear_store();
    let filter = test_filter();
    let actor = "spiffe://substrate-actor.local/worker-for-actor/default/a1";

    let mut absent_mock = MockEnvoyHttpFilter::new();
    absent_mock
      .expect_get_filter_state_bytes()
      .withf(|key| key == ATE_ACTOR_IDENTITY)
      .times(1)
      .returning(move |_| Some(EnvoyBuffer::new(actor.as_bytes())));
    let cache_miss_counter = filter.cache_miss_counter;
    absent_mock
      .expect_increment_counter()
      .withf(move |id, value| *id == cache_miss_counter && *value == 1)
      .times(1)
      .returning(|_, _| Ok(()));

    assert_eq!(
      filter.on_request_headers(&mut absent_mock, false),
      envoy_dynamic_module_type_on_http_filter_request_headers_status::Continue
    );

    // Seed an already-expired entry to confirm cache_miss fires on expiry too.
    let policy = Rc::new(EgressPolicy::from_rules(Vec::new()));
    let mut ttl_filter = test_filter();
    let (expired_at, ttl) = match Instant::now().checked_sub(Duration::from_secs(10)) {
      Some(past) => (past, Duration::from_secs(5)),
      None => (
        Instant::now().checked_sub(Duration::from_millis(2)).unwrap(),
        Duration::from_millis(1),
      ),
    };
    ttl_filter.config.cache_ttl = ttl;
    {
      let mut store = GlobalEgressPolicyStore::get_local_store();
      let (canon, _) = store.intern(policy).unwrap();
      store.upsert_actor(actor.to_string(), canon, expired_at, DEFAULT_MAX_CACHED_ACTORS);
    }
    let mut expired_mock = MockEnvoyHttpFilter::new();
    expired_mock
      .expect_get_filter_state_bytes()
      .withf(|key| key == ATE_ACTOR_IDENTITY)
      .times(1)
      .returning(move |_| Some(EnvoyBuffer::new(actor.as_bytes())));
    expired_mock
      .expect_increment_counter()
      .withf(move |id, value| *id == cache_miss_counter && *value == 1)
      .times(1)
      .returning(|_, _| Ok(()));

    assert_eq!(
      ttl_filter.on_request_headers(&mut expired_mock, false),
      envoy_dynamic_module_type_on_http_filter_request_headers_status::Continue
    );
    clear_store();
  }
}
