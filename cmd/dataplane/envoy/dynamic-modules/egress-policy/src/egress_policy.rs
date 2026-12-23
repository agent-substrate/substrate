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

//! Shared egress policy types for Substrate Envoy dynamic modules.

use std::hash::{Hash, Hasher};
use std::net::SocketAddr;
use std::rc::Rc;

use envoy_proxy_dynamic_modules_rust_sdk::{
  abi::envoy_dynamic_module_type_metadata_source, EnvoyHttpFilter,
};
// Use quality flavor of Rapidhash to trade collision resistance over performance.
use rapidhash::quality::RapidHasher;
use serde::Deserialize;

/// Dynamic metadata namespace holding the egress policy JSON.
pub const ATE_POLICY_EGRESS_NAMESPACE: &str = "dev.ate.policy.egress";

/// Dynamic metadata key under [`ATE_POLICY_EGRESS_NAMESPACE`] holding the serialized policy JSON.
pub const ATE_POLICY_JSON_KEY: &str = "policy_json";

const DNS1123_SUBDOMAIN_MAX_LEN: usize = 253;

fn is_dns1123_char(b: u8) -> bool {
  b.is_ascii_lowercase() || b.is_ascii_digit()
}

/// Validates a lowercase DNS-1123 subdomain whose last label is not all digits.
/// Matches `isHostname` in `internal/egresspolicy`.
fn is_hostname(name: &str) -> bool {
  if name.is_empty() || name.len() > DNS1123_SUBDOMAIN_MAX_LEN {
    return false;
  }
  for label in name.split('.') {
    let bytes = label.as_bytes();
    let Some(&first) = bytes.first() else {
      return false;
    };
    let Some(&last) = bytes.last() else {
      return false;
    };
    if !is_dns1123_char(first)
      || !is_dns1123_char(last)
      || !bytes.iter().all(|&b| is_dns1123_char(b) || b == b'-')
    {
      return false;
    }
  }
  let last_label = match name.rsplit_once('.') {
    Some((_, suffix)) => suffix,
    None => name,
  };
  !last_label.bytes().all(|b| b.is_ascii_digit())
}

/// ASCII-lowercases `raw`, strips at most one trailing dot, and validates it as a
/// DNS-1123 subdomain whose last label is not all digits. Matches `NormalizeHostname`
/// in `internal/egresspolicy`.
pub fn normalize_hostname(raw: &str) -> Option<String> {
  let stripped = raw.strip_suffix('.').unwrap_or(raw);
  let lower = stripped.to_ascii_lowercase();
  is_hostname(&lower).then_some(lower)
}

/// Parses the dialed port from an `IP:port`, `[IPv6]:port` or `name:port` CONNECT
/// authority (atunnel sends the name for a name it correlated), rejecting IPv6
/// zone IDs and port 0. Matches `NormalizeAuthority` in `internal/egresspolicy`.
pub fn parse_authority_port(authority: &[u8]) -> Option<u16> {
  let s = std::str::from_utf8(authority).ok()?;
  if s.contains('%') {
    return None;
  }
  let port = match s.parse::<SocketAddr>() {
    Ok(SocketAddr::V6(v6)) if v6.scope_id() != 0 => return None,
    Ok(addr) => addr.port(),
    Err(_) => {
      let (host, port) = s.rsplit_once(':')?;
      normalize_hostname(host)?;
      if port.is_empty() || !port.bytes().all(|b| b.is_ascii_digit()) {
        return None;
      }
      port.parse::<u16>().ok()?
    }
  };
  (port != 0).then_some(port)
}

/// Extracts and normalizes a DNS hostname from an HTTP `:authority` header,
/// rejecting invalid ports or non-DNS hosts (such as IP literals).
pub fn parse_request_authority_hostname(authority: &[u8]) -> Option<String> {
  let s = std::str::from_utf8(authority).ok()?;
  let host = match s.split_once(':') {
    Some((h, port_str)) => {
      if port_str.is_empty()
        || !port_str.bytes().all(|b| b.is_ascii_digit())
        || port_str.parse::<u16>().ok().is_none_or(|p| p == 0)
      {
        return None;
      }
      h
    }
    None => s,
  };
  normalize_hostname(host)
}

/// Traffic class matched by a [`PolicyRule`]. Values must match
/// `egresspolicy.Protocol` in Go.
#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum Protocol {
  Http,
  Https,
  TlsPassthrough,
}

/// A single compiled egress rule, ranked most specific first.
#[derive(Debug, Clone, Deserialize, PartialEq, Eq, Hash)]
pub struct PolicyRule {
  pub pattern: String,
  pub protocol: Protocol,
  #[serde(default)]
  pub ports: Vec<u16>,
  #[serde(default)]
  pub any_port: bool,
  // True when this rule injects headers or a client certificate, so requests must go through ext_proc.
  #[serde(default)]
  pub has_effects: bool,
}

impl PolicyRule {
  /// Reports whether this rule applies to `port`.
  pub fn matches_port(&self, port: u16) -> bool {
    self.any_port || self.ports.contains(&port)
  }

  /// Reports whether a normalized `hostname` matches `self.pattern`. Must agree with
  /// `HostnamePattern.Matches` in `internal/egresspolicy`.
  pub fn pattern_matches(&self, hostname: &str) -> bool {
    if hostname.is_empty() {
      return false;
    }
    if self.pattern == "*" {
      return true;
    }
    if let Some(suffix) = self.pattern.strip_prefix("*.") {
      return match hostname
        .strip_suffix(suffix)
        .and_then(|rest| rest.strip_suffix('.'))
      {
        Some(label) => !label.is_empty() && !label.contains('.'),
        None => false,
      };
    }
    self.pattern == hostname
  }
}

/// Full compiled egress policy for an actor.
#[derive(Debug, Default, Deserialize)]
pub struct EgressPolicy {
  // Most specific first; the first match wins for request and TLS checks.
  pub rules: Vec<PolicyRule>,
  // Normalized hostnames of the tcp rules, which `rules` leaves out because
  // the router decides them. Only DNS queries are checked against them.
  #[serde(default)]
  pub tcp_hostnames: Vec<String>,
  #[serde(skip)]
  pub hash: u64,
}

impl PartialEq for EgressPolicy {
  fn eq(&self, other: &Self) -> bool {
    self.rules == other.rules && self.tcp_hostnames == other.tcp_hostnames
  }
}

impl Eq for EgressPolicy {}

impl Hash for EgressPolicy {
  fn hash<H: Hasher>(&self, state: &mut H) {
    self.rules.hash(state);
    self.tcp_hostnames.hash(state);
  }
}

impl EgressPolicy {
  /// Computes the Rapidhash over `rules` and `tcp_hostnames`.
  pub fn compute_hash(rules: &[PolicyRule], tcp_hostnames: &[String]) -> u64 {
    let mut hasher = RapidHasher::default();
    rules.hash(&mut hasher);
    tcp_hostnames.hash(&mut hasher);
    hasher.finish()
  }

  /// Builds an [`EgressPolicy`] from `rules` with its content hash populated.
  #[cfg(test)]
  pub fn from_rules(rules: Vec<PolicyRule>) -> Self {
    Self::from_rules_and_tcp_hostnames(rules, Vec::new())
  }

  /// Builds an [`EgressPolicy`] with its content hash populated.
  #[cfg(test)]
  pub fn from_rules_and_tcp_hostnames(rules: Vec<PolicyRule>, tcp_hostnames: Vec<String>) -> Self {
    let hash = Self::compute_hash(&rules, &tcp_hostnames);
    Self {
      rules,
      tcp_hostnames,
      hash,
    }
  }

  /// Reads the egress policy JSON from dynamic metadata (`dev.ate.policy.egress:policy_json`)
  /// and parses it into an [`Rc<EgressPolicy>`].
  pub fn new_from_metadata<EHF: EnvoyHttpFilter>(envoy_filter: &mut EHF) -> Option<Rc<Self>> {
    let metadata = envoy_filter.get_metadata_string(
      envoy_dynamic_module_type_metadata_source::Dynamic,
      ATE_POLICY_EGRESS_NAMESPACE,
      ATE_POLICY_JSON_KEY,
    )?;
    let mut policy = serde_json::from_slice::<Self>(metadata.as_slice()).ok()?;
    // Clear metadata JSON once parsed so it does not linger in stream memory.
    envoy_filter.set_dynamic_metadata_string(ATE_POLICY_EGRESS_NAMESPACE, ATE_POLICY_JSON_KEY, "");
    policy.hash = Self::compute_hash(&policy.rules, &policy.tcp_hostnames);
    Some(Rc::new(policy))
  }

  /// Returns the first `https` or `tls_passthrough` rule matching `sni` and dialed `port`.
  pub fn match_tls_sni(&self, sni: &str, port: u16) -> Option<&PolicyRule> {
    let host = normalize_hostname(sni)?;
    self.rules.iter().find(|rule| {
      matches!(rule.protocol, Protocol::Https | Protocol::TlsPassthrough)
        && rule.matches_port(port)
        && rule.pattern_matches(&host)
    })
  }

  /// Reports whether a DNS query for `qname` may be resolved: some rule of any
  /// protocol names it, on any port. Must agree with `allowsHostname` in
  /// `internal/atunnel/dns`, which decides the same question when atunnel
  /// enforces DNS policy.
  pub fn allows_dns_name(&self, qname: &str) -> bool {
    let Some(host) = normalize_hostname(qname) else {
      return false;
    };
    self.rules.iter().any(|rule| rule.pattern_matches(&host)) || self.tcp_hostnames.contains(&host)
  }

  /// Reports whether a tcp rule names `qname`, so that atunnel answers the
  /// actor with a fake address for it. Must agree with `fakesHostname` in
  /// `internal/atunnel/dns`.
  pub fn correlates_dns_name(&self, qname: &str) -> bool {
    normalize_hostname(qname).is_some_and(|host| self.tcp_hostnames.contains(&host))
  }

  /// Returns the first `https` rule matching normalized `hostname` and dialed `port`.
  pub fn match_https(&self, hostname: &str, port: u16) -> Option<&PolicyRule> {
    self.rules.iter().find(|rule| {
      rule.protocol == Protocol::Https && rule.matches_port(port) && rule.pattern_matches(hostname)
    })
  }
}

// ==========================================
// Tests
// ==========================================

#[cfg(test)]
mod tests {
  use super::*;
  use envoy_proxy_dynamic_modules_rust_sdk::{EnvoyBuffer, MockEnvoyHttpFilter};

  fn rule(pattern: &str, protocol: Protocol, ports: &[u16], any_port: bool, has_effects: bool) -> PolicyRule {
    PolicyRule {
      pattern: pattern.to_string(),
      protocol,
      ports: ports.to_vec(),
      any_port,
      has_effects,
    }
  }

  #[test]
  fn test_normalize_hostname() {
    let valid: &[(&str, &str)] = &[
      ("example.com", "example.com"),
      ("example.com.", "example.com"),
      ("API.Example.COM.", "api.example.com"),
      ("xn--bcher-kva.example.", "xn--bcher-kva.example"),
      ("localhost", "localhost"),
      ("1.example.com", "1.example.com"),
      ("a-b.example.com", "a-b.example.com"),
    ];
    for (raw, want) in valid {
      assert_eq!(normalize_hostname(raw).as_deref(), Some(*want), "raw={raw:?}");
    }

    let invalid = [
      "",
      ".",
      "..",
      "example.com..",
      "192.0.2.1",
      "192.0.2.1.",
      "01.2.3.4",
      "example.123",
      "2001:db8::1",
      "_dmarc.example.com",
      "-a.example.com",
      "a-.example.com",
      "foo..example.com",
      "bücher.example",
      // U+212A KELVIN SIGN must not fold to ASCII 'k'.
      "\u{212A}.example.com",
      "example.com:443",
      "exa mple.com",
    ];
    for raw in invalid {
      assert_eq!(normalize_hostname(raw), None, "raw={raw:?}");
    }

    let max_len = format!("{}.{}.{}.{}", "a".repeat(63), "b".repeat(63), "c".repeat(63), "d".repeat(61));
    assert_eq!(max_len.len(), 253);
    assert!(normalize_hostname(&max_len).is_some());
    assert!(normalize_hostname(&format!("{max_len}x")).is_none());
  }

  #[test]
  fn test_parse_authority_port() {
    assert_eq!(parse_authority_port(b"93.184.216.34:443"), Some(443));
    assert_eq!(parse_authority_port(b"[2001:db8::1]:8443"), Some(8443));
    assert_eq!(parse_authority_port(b"[::ffff:192.0.2.1]:80"), Some(80));
    assert_eq!(parse_authority_port(b"db.example.com:5432"), Some(5432));
    assert_eq!(parse_authority_port(b"DB.Example.COM.:5432"), Some(5432));

    for bad in [
      &b""[..],
      b"93.184.216.34",
      b"93.184.216.34:0",
      b"93.184.216.34:+443",
      b"93.184.216.34:99999",
      b"example.com",
      b"example.com:",
      b"example.com:0",
      b"example.com:+443",
      b"example.com:99999",
      b"exa mple.com:443",
      b"1.2.3:443",
      b"[fe80::1%eth0]:443",
      b"[fe80::1%25eth0]:443",
      b"[fe80::1%1]:443",
      b"[192.0.2.1]:443",
      &[0xff, b':', b'4', b'4', b'3'],
    ] {
      assert_eq!(parse_authority_port(bad), None, "bad={bad:?}");
    }
  }

  #[test]
  fn test_parse_request_authority_hostname() {
    assert_eq!(
      parse_request_authority_hostname(b"API.Example.COM.:443").as_deref(),
      Some("api.example.com")
    );
    assert_eq!(
      parse_request_authority_hostname(b"example.com").as_deref(),
      Some("example.com")
    );

    for bad in [
      &b""[..],
      b"example.com:",
      b"example.com:0",
      b"example.com:+443",
      b"example.com:99999",
      b"example.com:notaport",
      b"a:b:c",
      b"192.0.2.1",
      b"192.0.2.1:443",
      b"[2001:db8::1]:443",
      b"2001:db8::1",
      b"_dmarc.example.com",
    ] {
      assert_eq!(parse_request_authority_hostname(bad), None, "bad={bad:?}");
    }
  }

  #[test]
  fn test_pattern_matches() {
    let cases: &[(&str, &str, bool)] = &[
      ("*", "anything.example.com", true),
      ("*", "localhost", true),
      ("*", "", false),
      ("*.example.com", "api.example.com", true),
      ("*.example.com", "example.com", false),
      ("*.example.com", "a.b.example.com", false),
      ("*.example.com", ".example.com", false),
      ("*.example.com", "xexample.com", false),
      ("*.example.com", "api.example.co", false),
      ("*.example.com", "api.example.com.evil", false),
      ("api.example.com", "api.example.com", true),
      ("api.example.com", "www.api.example.com", false),
      ("api.example.com", "api.example.co", false),
      ("example.com", "api.example.com", false),
      ("api.example.com", "API.example.com", false),
      ("api.example.com", "api.example.com.", false),
    ];
    for (pattern, hostname, want) in cases {
      let r = rule(pattern, Protocol::Https, &[443], false, false);
      assert_eq!(
        r.pattern_matches(hostname),
        *want,
        "PolicyRule({pattern:?}).pattern_matches({hostname:?})"
      );
    }
  }

  #[test]
  fn test_protocol_and_port_isolation() {
    // An exact HTTP rule on port 443 must never shadow a wildcard HTTPS rule on port 443,
    // and an HTTP "*" rule on all ports must never allow TLS or HTTPS.
    let policy = EgressPolicy::from_rules(vec![
      rule("api.example.com", Protocol::Http, &[443], false, false),
      rule("pinned.other.org", Protocol::TlsPassthrough, &[443], false, false),
      rule("*.example.com", Protocol::Https, &[443], false, false),
      rule("*", Protocol::Http, &[], true, false),
    ]);

    let sni_match = policy.match_tls_sni("API.Example.COM.", 443).unwrap();
    assert_eq!(sni_match.pattern, "*.example.com");
    assert_eq!(sni_match.protocol, Protocol::Https);

    let pt_match = policy.match_tls_sni("pinned.other.org", 443).unwrap();
    assert_eq!(pt_match.protocol, Protocol::TlsPassthrough);
    assert!(policy.match_tls_sni("pinned.other.org", 8443).is_none());

    // HTTP "*" does not match TLS SNI or MITM HTTPS.
    assert!(policy.match_tls_sni("other.org", 443).is_none());
    assert!(policy.match_https("other.org", 443).is_none());

    // tls_passthrough must not match MITM HTTP request evaluation.
    assert!(policy.match_https("pinned.other.org", 443).is_none());

    // Exact HTTP rule must not satisfy match_https; wildcard HTTPS wins.
    let https_match = policy.match_https("api.example.com", 443).unwrap();
    assert_eq!(https_match.pattern, "*.example.com");
    assert!(policy.match_https("api.example.com", 8443).is_none());
  }

  #[test]
  fn test_policy_json_shape() {
    let parsed: EgressPolicy = serde_json::from_str(
      r#"{"rules":[{"pattern":"api.example.com","protocol":"https","ports":[443,8443],"has_effects":true},{"pattern":"*","protocol":"tls_passthrough","any_port":true}]}"#,
    )
    .unwrap();
    assert_eq!(
      parsed.rules,
      vec![
        rule("api.example.com", Protocol::Https, &[443, 8443], false, true),
        rule("*", Protocol::TlsPassthrough, &[], true, false),
      ]
    );
    let empty: EgressPolicy = serde_json::from_str(r#"{"rules":[]}"#).unwrap();
    assert!(empty.rules.is_empty());

    assert!(serde_json::from_str::<EgressPolicy>(r#"{"rules":null}"#).is_err());
    assert!(serde_json::from_str::<EgressPolicy>(r#"{"rules":[{"pattern":"a","protocol":"unknown"}]}"#).is_err());
    assert!(serde_json::from_str::<EgressPolicy>(r#"{"allowed_snis":["api.example.com"]}"#).is_err());
  }

  #[test]
  fn test_new_from_metadata() {
    let mut mock_filter = MockEnvoyHttpFilter::default();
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
      .times(2);
    mock_filter
      .expect_set_dynamic_metadata_string()
      .withf(|namespace, key, value| {
        namespace == ATE_POLICY_EGRESS_NAMESPACE && key == ATE_POLICY_JSON_KEY && value.is_empty()
      })
      .return_const(())
      .times(2);

    let p1 = EgressPolicy::new_from_metadata(&mut mock_filter).unwrap();
    let p2 = EgressPolicy::new_from_metadata(&mut mock_filter).unwrap();
    assert_eq!(p1.rules, vec![rule("api.example.com", Protocol::Https, &[443], false, false)]);
    assert_ne!(p1.hash, 0);
    assert_eq!(p1.hash, p2.hash);
    assert_eq!(p1, p2);
    // Re-hashing a constructed EgressPolicy matches compute_hash(&rules).
    assert_eq!(p1.hash, EgressPolicy::from_rules(p1.rules.clone()).hash);
    // A policy the router sends without tcp rules has no tcp hostnames.
    assert!(p1.tcp_hostnames.is_empty());

    mock_filter
      .expect_get_metadata_string()
      .withf(|source, namespace, key| {
        *source == envoy_dynamic_module_type_metadata_source::Dynamic
          && namespace == ATE_POLICY_EGRESS_NAMESPACE
          && key == ATE_POLICY_JSON_KEY
      })
      .returning(|_, _, _| {
        Some(EnvoyBuffer::new(
          br#"{"rules":[{"pattern":"api.example.com","protocol":"tls_passthrough","ports":[443]}]}"#,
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

    let p3 = EgressPolicy::new_from_metadata(&mut mock_filter).unwrap();
    assert_ne!(p1.hash, p3.hash);
  }

  #[test]
  fn test_tcp_hostnames_are_for_dns_only() {
    let policy: EgressPolicy =
      serde_json::from_slice(br#"{"rules":[],"tcp_hostnames":["db.example.com"]}"#).unwrap();
    assert!(policy.allows_dns_name("DB.Example.COM."));
    assert!(policy.correlates_dns_name("db.example.com"));
    assert!(!policy.allows_dns_name("a.db.example.com"));
    assert!(policy.match_tls_sni("db.example.com", 443).is_none());
    assert!(policy.match_https("db.example.com", 443).is_none());

    let other: EgressPolicy = serde_json::from_slice(br#"{"rules":[]}"#).unwrap();
    assert_ne!(policy, other);
    assert_ne!(
      EgressPolicy::compute_hash(&policy.rules, &policy.tcp_hostnames),
      EgressPolicy::compute_hash(&other.rules, &other.tcp_hostnames)
    );
  }

  #[test]
  fn test_new_from_metadata_missing_or_invalid() {
    let mut mock_filter = MockEnvoyHttpFilter::default();
    mock_filter
      .expect_get_metadata_string()
      .returning(|_, _, _| None)
      .once();
    assert_eq!(EgressPolicy::new_from_metadata(&mut mock_filter), None);

    mock_filter
      .expect_get_metadata_string()
      .returning(|_, _, _| Some(EnvoyBuffer::new(b"not-json")))
      .once();
    assert_eq!(EgressPolicy::new_from_metadata(&mut mock_filter), None);
  }
}
