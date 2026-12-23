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

//! Listener filter implementation for the egress-policy dynamic module.

use envoy_proxy_dynamic_modules_rust_sdk::{
  abi::envoy_dynamic_module_type_on_listener_filter_status, envoy_log_trace, EnvoyListenerFilter,
  EnvoyListenerFilterConfig, ListenerFilter, ListenerFilterConfig,
};

use crate::constants::{ATE_CONNECT_AUTHORITY, ATE_POLICY_EGRESS_HASH};
use crate::egress_policy::{parse_authority_port, EgressPolicy, Protocol};
use crate::egress_policy_store::GlobalEgressPolicyStore;

/// Filter state this filter writes the chosen chain name to.
pub const ATE_EGRESS_FILTER_CHAIN: &[u8] = b"dev.ate.egress.filter_chain";

/// Verdict for TLS an https rule allows.
pub const ATE_EGRESS_FILTER_CHAIN_MITM: &str = "mitm";

/// Verdict for TLS a tls_passthrough rule allows.
pub const ATE_EGRESS_FILTER_CHAIN_PASSTHROUGH: &str = "passthrough";

/// Verdict for anything that is not TLS.
pub const ATE_EGRESS_FILTER_CHAIN_CLEARTEXT: &str = "cleartext";

/// Verdict for a denied connection. No chain has this name.
pub const ATE_EGRESS_FILTER_CHAIN_DENIED: &str = "denied";

/// Transport protocol tls_inspector sets for TLS.
const TRANSPORT_TLS: &str = "tls";

/// Transport protocol Envoy assumes when no inspector detected one.
const TRANSPORT_RAW_BUFFER: &str = "raw_buffer";

/// Returns the verdict from the transport alone, or None for TLS, which is
/// decided by SNI and dialed port. Unknown transports are denied.
pub fn transport_verdict(transport: Option<&str>) -> Option<&'static str> {
  match transport {
    Some(TRANSPORT_TLS) => None,
    None | Some(TRANSPORT_RAW_BUFFER) => Some(ATE_EGRESS_FILTER_CHAIN_CLEARTEXT),
    Some(_) => Some(ATE_EGRESS_FILTER_CHAIN_DENIED),
  }
}

/// Returns the filter chain verdict for the first TLS rule matching `sni` and `port`, or denied.
pub fn tls_verdict(
  policy: Option<&EgressPolicy>,
  sni: Option<&str>,
  port: Option<u16>,
) -> &'static str {
  let (Some(policy), Some(sni), Some(port)) = (policy, sni, port) else {
    return ATE_EGRESS_FILTER_CHAIN_DENIED;
  };
  match policy.match_tls_sni(sni, port).map(|r| r.protocol) {
    Some(Protocol::Https) => ATE_EGRESS_FILTER_CHAIN_MITM,
    Some(Protocol::TlsPassthrough) => ATE_EGRESS_FILTER_CHAIN_PASSTHROUGH,
    _ => ATE_EGRESS_FILTER_CHAIN_DENIED,
  }
}

/// The filter takes no configuration.
pub struct EgressPolicyFilterConfig;

impl<ELF: EnvoyListenerFilter> ListenerFilterConfig<ELF> for EgressPolicyFilterConfig {
  fn new_listener_filter(&self, _envoy: &mut ELF) -> Box<dyn ListenerFilter<ELF>> {
    Box::new(EgressPolicyFilter)
  }
}

/// Runs after tls_inspector and http_inspector, once per connection.
pub struct EgressPolicyFilter;

impl<ELF: EnvoyListenerFilter> ListenerFilter<ELF> for EgressPolicyFilter {
  fn on_accept(
    &mut self,
    envoy_filter: &mut ELF,
  ) -> envoy_dynamic_module_type_on_listener_filter_status {
    let transport_buf = envoy_filter.get_detected_transport_protocol();
    let verdict = match transport_buf {
      None => ATE_EGRESS_FILTER_CHAIN_CLEARTEXT,
      Some(ref buf) => match std::str::from_utf8(buf.as_slice()) {
        Err(_) => ATE_EGRESS_FILTER_CHAIN_DENIED,
        Ok(transport) => match transport_verdict(Some(transport)) {
          Some(verdict) => verdict,
          None => {
            let sni_buf = envoy_filter.get_requested_server_name();
            let sni = sni_buf
              .as_ref()
              .and_then(|v| std::str::from_utf8(v.as_slice()).ok());
            let port = envoy_filter
              .get_filter_state_bytes(ATE_CONNECT_AUTHORITY)
              .and_then(|v| parse_authority_port(v.as_slice()));
            let hash = envoy_filter
              .get_filter_state_bytes(ATE_POLICY_EGRESS_HASH)
              .and_then(|v| std::str::from_utf8(v.as_slice()).ok()?.parse::<u64>().ok());
            let policy = hash.and_then(|h| GlobalEgressPolicyStore::get_local_store_ref().lookup_by_hash(h));
            let verdict = tls_verdict(policy.as_deref(), sni, port);
            envoy_log_trace!(
              "egress policy: sni={:?} port={:?} chain={}",
              sni,
              port,
              verdict
            );
            verdict
          }
        },
      },
    };

    envoy_filter.set_filter_state_bytes(ATE_EGRESS_FILTER_CHAIN, verdict.as_bytes());
    envoy_log_trace!("egress policy: chain={}", verdict);
    envoy_dynamic_module_type_on_listener_filter_status::Continue
  }
}

/// Called when a new listener filter configuration is created.
pub fn new_listener_filter_config_fn<
  EC: EnvoyListenerFilterConfig,
  ELF: EnvoyListenerFilter,
>(
  _envoy_filter_config: &mut EC,
  _name: &str,
  _config: &[u8],
) -> Option<Box<dyn ListenerFilterConfig<ELF>>> {
  Some(Box::new(EgressPolicyFilterConfig))
}

// ==========================================
// Tests
// ==========================================

#[cfg(test)]
mod tests {
  use super::*;
  use crate::egress_policy::PolicyRule;
  use envoy_proxy_dynamic_modules_rust_sdk::{
    EnvoyBuffer, MockEnvoyListenerFilter, MockEnvoyListenerFilterConfig,
  };

  fn https_policy(rules: &[&str], ports: &[u16]) -> EgressPolicy {
    EgressPolicy::from_rules(
      rules
        .iter()
        .map(|pattern| PolicyRule {
          pattern: (*pattern).to_string(),
          protocol: Protocol::Https,
          ports: ports.to_vec(),
          any_port: false,
          has_effects: false,
        })
        .collect(),
    )
  }

  #[test]
  fn test_transport_verdict() {
    assert_eq!(transport_verdict(Some("tls")), None);
    assert_eq!(transport_verdict(None), Some(ATE_EGRESS_FILTER_CHAIN_CLEARTEXT));
    assert_eq!(
      transport_verdict(Some("raw_buffer")),
      Some(ATE_EGRESS_FILTER_CHAIN_CLEARTEXT)
    );
    assert_eq!(transport_verdict(Some("quic")), Some(ATE_EGRESS_FILTER_CHAIN_DENIED));
    assert_eq!(transport_verdict(Some("")), Some(ATE_EGRESS_FILTER_CHAIN_DENIED));
  }

  #[test]
  fn test_tls_verdict_denies_without_inputs() {
    let p = https_policy(&["*"], &[443]);
    assert_eq!(tls_verdict(None, Some("api.example.com"), Some(443)), ATE_EGRESS_FILTER_CHAIN_DENIED);
    assert_eq!(tls_verdict(Some(&p), None, Some(443)), ATE_EGRESS_FILTER_CHAIN_DENIED);
    assert_eq!(tls_verdict(Some(&p), Some(""), Some(443)), ATE_EGRESS_FILTER_CHAIN_DENIED);
    assert_eq!(tls_verdict(Some(&p), Some("api.example.com"), None), ATE_EGRESS_FILTER_CHAIN_DENIED);
    assert_eq!(
      tls_verdict(Some(&p), Some("192.0.2.1"), Some(443)),
      ATE_EGRESS_FILTER_CHAIN_DENIED
    );
    assert_eq!(
      tls_verdict(Some(&https_policy(&[], &[443])), Some("api.example.com"), Some(443)),
      ATE_EGRESS_FILTER_CHAIN_DENIED
    );
  }

  // A client can dial a permitted port and send `host:port` as the SNI, which Envoy
  // would read as the upstream port. A port-bearing SNI must never match a rule,
  // wildcard or not, so a rule limited to 443 cannot reach another port.
  #[test]
  fn test_tls_verdict_denies_port_bearing_sni() {
    let passthrough_any = EgressPolicy::from_rules(vec![PolicyRule {
      pattern: "*".to_string(),
      protocol: Protocol::TlsPassthrough,
      ports: vec![443],
      any_port: false,
      has_effects: false,
    }]);
    let policies = [
      https_policy(&["*"], &[443]),
      https_policy(&["api.example.com"], &[443]),
      passthrough_any,
    ];
    for p in &policies {
      assert_ne!(tls_verdict(Some(p), Some("api.example.com"), Some(443)), ATE_EGRESS_FILTER_CHAIN_DENIED);
      for sni in ["api.example.com:8443", "api.example.com:443", "api.example.com:"] {
        assert_eq!(tls_verdict(Some(p), Some(sni), Some(443)), ATE_EGRESS_FILTER_CHAIN_DENIED, "sni {sni}");
      }
    }
  }

  #[test]
  fn test_tls_verdict_matches_wildcards_and_ports() {
    let p = https_policy(&["api.example.com", "*.example.org"], &[443]);
    assert_eq!(tls_verdict(Some(&p), Some("api.example.com"), Some(443)), ATE_EGRESS_FILTER_CHAIN_MITM);
    assert_eq!(tls_verdict(Some(&p), Some("API.EXAMPLE.COM."), Some(443)), ATE_EGRESS_FILTER_CHAIN_MITM);
    assert_eq!(tls_verdict(Some(&p), Some("www.example.org"), Some(443)), ATE_EGRESS_FILTER_CHAIN_MITM);
    assert_eq!(tls_verdict(Some(&p), Some("api.example.com"), Some(8443)), ATE_EGRESS_FILTER_CHAIN_DENIED);
    assert_eq!(tls_verdict(Some(&p), Some("example.org"), Some(443)), ATE_EGRESS_FILTER_CHAIN_DENIED);
    assert_eq!(tls_verdict(Some(&p), Some("a.b.example.org"), Some(443)), ATE_EGRESS_FILTER_CHAIN_DENIED);
    assert_eq!(tls_verdict(Some(&p), Some("www.example.com"), Some(443)), ATE_EGRESS_FILTER_CHAIN_DENIED);

    let any = https_policy(&["*"], &[443]);
    assert_eq!(tls_verdict(Some(&any), Some("whatever.test"), Some(443)), ATE_EGRESS_FILTER_CHAIN_MITM);
  }

  #[test]
  fn test_tls_verdict_respects_protocol_and_first_match() {
    // An HTTP rule must never allow a TLS connection or shadow an HTTPS/passthrough rule.
    let policy = EgressPolicy::from_rules(vec![
      PolicyRule {
        pattern: "api.example.com".to_string(),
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
      PolicyRule {
        pattern: "*.example.com".to_string(),
        protocol: Protocol::Https,
        ports: vec![443],
        any_port: false,
        has_effects: false,
      },
    ]);
    assert_eq!(
      tls_verdict(Some(&policy), Some("api.example.com"), Some(443)),
      ATE_EGRESS_FILTER_CHAIN_MITM
    );
    assert_eq!(
      tls_verdict(Some(&policy), Some("pinned.example.com"), Some(443)),
      ATE_EGRESS_FILTER_CHAIN_PASSTHROUGH
    );
    assert_eq!(
      tls_verdict(Some(&policy), Some("www.example.com"), Some(443)),
      ATE_EGRESS_FILTER_CHAIN_MITM
    );
    assert_eq!(
      tls_verdict(Some(&policy), Some("www.example.org"), Some(443)),
      ATE_EGRESS_FILTER_CHAIN_DENIED
    );
  }

  fn new_filter_config() -> Box<dyn ListenerFilterConfig<MockEnvoyListenerFilter>> {
    let mut mock_config = MockEnvoyListenerFilterConfig::new();
    new_listener_filter_config_fn::<MockEnvoyListenerFilterConfig, MockEnvoyListenerFilter>(
      &mut mock_config,
      "envoy_substrate_egress_policy",
      b"",
    )
    .expect("a filter config")
  }

  fn assert_tls_verdict_with_state(
    sni: Option<&'static [u8]>,
    authority: Option<&'static [u8]>,
    hash_state: Option<Vec<u8>>,
    want: &'static str,
  ) {
    let config = new_filter_config();
    let mut mock_filter = MockEnvoyListenerFilter::new();
    mock_filter
      .expect_get_detected_transport_protocol()
      .returning(|| Some(EnvoyBuffer::new(b"tls")));
    mock_filter
      .expect_get_requested_server_name()
      .returning(move || sni.map(EnvoyBuffer::new));
    mock_filter
      .expect_get_filter_state_bytes()
      .withf(|key| key == ATE_CONNECT_AUTHORITY)
      .returning(move |_| authority.map(EnvoyBuffer::new));
    mock_filter
      .expect_get_filter_state_bytes()
      .withf(|key| key == ATE_POLICY_EGRESS_HASH)
      .returning(move |_| hash_state.as_deref().map(EnvoyBuffer::new));
    mock_filter
      .expect_set_filter_state_bytes()
      .withf(move |key, value| key == ATE_EGRESS_FILTER_CHAIN && value == want.as_bytes())
      .times(1)
      .returning(|_, _| true);

    let mut filter = config.new_listener_filter(&mut mock_filter);
    assert_eq!(
      filter.on_accept(&mut mock_filter),
      envoy_dynamic_module_type_on_listener_filter_status::Continue
    );
  }

  fn assert_tls_verdict(
    sni: Option<&'static [u8]>,
    authority: Option<&'static [u8]>,
    policy: Option<EgressPolicy>,
    want: &'static str,
  ) {
    GlobalEgressPolicyStore::get_local_store().clear();
    let _pinned = policy.as_ref().map(|_| ());
    let (rc, hash_state) = match policy {
      Some(p) => {
        let rc = std::rc::Rc::new(p);
        let hash = rc.hash;
        GlobalEgressPolicyStore::get_local_store().intern(std::rc::Rc::clone(&rc)).unwrap();
        (Some(rc), Some(hash.to_string().into_bytes()))
      }
      None => (None, None),
    };
    assert_tls_verdict_with_state(sni, authority, hash_state, want);
    drop(rc);
    GlobalEgressPolicyStore::get_local_store().clear();
  }

  fn assert_transport_verdict(transport: Option<&'static [u8]>, want: &'static str) {
    let config = new_filter_config();
    let mut mock_filter = MockEnvoyListenerFilter::new();
    mock_filter
      .expect_get_detected_transport_protocol()
      .returning(move || transport.map(EnvoyBuffer::new));
    mock_filter
      .expect_set_filter_state_bytes()
      .withf(move |key, value| key == ATE_EGRESS_FILTER_CHAIN && value == want.as_bytes())
      .times(1)
      .returning(|_, _| true);

    let mut filter = config.new_listener_filter(&mut mock_filter);
    assert_eq!(
      filter.on_accept(&mut mock_filter),
      envoy_dynamic_module_type_on_listener_filter_status::Continue
    );
    assert_eq!(
      filter.on_data(&mut mock_filter, 0),
      envoy_dynamic_module_type_on_listener_filter_status::Continue
    );
  }

  #[test]
  fn test_on_accept_no_transport_is_cleartext() {
    assert_transport_verdict(None, ATE_EGRESS_FILTER_CHAIN_CLEARTEXT);
  }

  #[test]
  fn test_on_accept_raw_buffer_is_cleartext() {
    assert_transport_verdict(Some(b"raw_buffer"), ATE_EGRESS_FILTER_CHAIN_CLEARTEXT);
  }

  #[test]
  fn test_on_accept_unknown_or_invalid_transport_is_denied() {
    assert_transport_verdict(Some(b"quic"), ATE_EGRESS_FILTER_CHAIN_DENIED);
    assert_transport_verdict(Some(&[0xff, 0xfe]), ATE_EGRESS_FILTER_CHAIN_DENIED);
  }

  fn google_rules() -> EgressPolicy {
    https_policy(&["api.google.com", "*.google.com"], &[443])
  }

  #[test]
  fn test_on_accept_matching_sni_ipv4_and_ipv6() {
    assert_tls_verdict(
      Some(b"api.google.com"),
      Some(b"93.184.216.34:443"),
      Some(google_rules()),
      ATE_EGRESS_FILTER_CHAIN_MITM,
    );
    assert_tls_verdict(
      Some(b"api.google.com"),
      Some(b"[2001:db8::1]:443"),
      Some(google_rules()),
      ATE_EGRESS_FILTER_CHAIN_MITM,
    );
  }

  #[test]
  fn test_on_accept_wildcard_and_case_insensitive_sni() {
    assert_tls_verdict(
      Some(b"mail.google.com"),
      Some(b"93.184.216.34:443"),
      Some(google_rules()),
      ATE_EGRESS_FILTER_CHAIN_MITM,
    );
    assert_tls_verdict(
      Some(b"API.Google.COM."),
      Some(b"93.184.216.34:443"),
      Some(google_rules()),
      ATE_EGRESS_FILTER_CHAIN_MITM,
    );
  }

  #[test]
  fn test_on_accept_mismatched_sni_or_port() {
    assert_tls_verdict(
      Some(b"google.com"),
      Some(b"93.184.216.34:443"),
      Some(google_rules()),
      ATE_EGRESS_FILTER_CHAIN_DENIED,
    );
    assert_tls_verdict(
      Some(b"api.google.com"),
      Some(b"93.184.216.34:8443"),
      Some(google_rules()),
      ATE_EGRESS_FILTER_CHAIN_DENIED,
    );
    assert_tls_verdict(
      Some(b"api.google.com"),
      None,
      Some(google_rules()),
      ATE_EGRESS_FILTER_CHAIN_DENIED,
    );
    assert_tls_verdict(
      Some(b"api.google.com"),
      Some(b"api.google.com:8443"),
      Some(google_rules()),
      ATE_EGRESS_FILTER_CHAIN_DENIED,
    );
  }

  // atunnel sends name:port for a name it correlated; the SNI still decides.
  #[test]
  fn test_on_accept_named_authority() {
    assert_tls_verdict(
      Some(b"api.google.com"),
      Some(b"api.google.com:443"),
      Some(google_rules()),
      ATE_EGRESS_FILTER_CHAIN_MITM,
    );
  }

  #[test]
  fn test_on_accept_invalid_or_missing_hash_or_sni() {
    assert_tls_verdict(
      Some(b"api.google.com"),
      Some(b"93.184.216.34:443"),
      Some(https_policy(&[], &[443])),
      ATE_EGRESS_FILTER_CHAIN_DENIED,
    );
    assert_tls_verdict_with_state(
      Some(b"api.google.com"),
      Some(b"93.184.216.34:443"),
      Some(b"not-a-hash".to_vec()),
      ATE_EGRESS_FILTER_CHAIN_DENIED,
    );
    assert_tls_verdict_with_state(
      Some(b"api.google.com"),
      Some(b"93.184.216.34:443"),
      Some(b"9999999999999999999".to_vec()),
      ATE_EGRESS_FILTER_CHAIN_DENIED,
    );
    assert_tls_verdict(
      Some(b"api.google.com"),
      Some(b"93.184.216.34:443"),
      None,
      ATE_EGRESS_FILTER_CHAIN_DENIED,
    );
    assert_tls_verdict(
      None,
      Some(b"93.184.216.34:443"),
      Some(google_rules()),
      ATE_EGRESS_FILTER_CHAIN_DENIED,
    );
  }
}
