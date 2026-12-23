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

//! The egress DoH HTTP filter answers an actor's DNS queries.
//!
//! With `--doh-to-pep` atunnel sends the DNS queries of an actor, each as an
//! RFC 8484 `GET /dns-query?dns=...` on the actor's mTLS
//! connection to the gateway. This filter answers it from the actor's egress
//! policy in `GlobalEgressPolicyStore`: a name the policy allows is resolved
//! upstream, any other name gets NXDOMAIN.
//!
//! The filter is configured twice on the outer `egress` chain, around
//! `ext_proc` and the policy-store filter:
//!
//! - `stage: lookup`, before `ext_proc`. If the store holds a fresh policy
//!   for the actor (`cache_ttl`, as in the PEP filter), the filter answers
//!   here and `ext_proc` is not called. That includes an actor without a
//!   policy, which is stored as a policy with no rules. Otherwise the request
//!   continues to `ext_proc`, which returns the policy, and the policy-store
//!   filter stores it.
//! - `stage: answer`, after the policy-store filter. It answers from the
//!   policy that filter just pinned for the stream, found by its hash, so it
//!   does not depend on `cache_ttl` and works with the cache disabled.
//!
//! Requests other than `GET /dns-query` pass through both stages untouched.

use std::cell::RefCell;
use std::net::SocketAddr;
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use envoy_proxy_dynamic_modules_rust_sdk::{
  abi::envoy_dynamic_module_type_on_http_filter_request_headers_status, envoy_log_error,
  envoy_log_warn, EnvoyCounterId, EnvoyHistogramId, EnvoyHttpFilter, EnvoyHttpFilterConfig,
  EnvoyHttpFilterScheduler, HttpFilter, HttpFilterConfig,
};
use serde::Deserialize;

use crate::constants::{ATE_ACTOR_IDENTITY, ATE_POLICY_EGRESS_HASH_NOT_SHARED};
use crate::dns_resolver::{self, Outcome, Resolver, Settings, Ticket};
use crate::dns_wire::{self, Query, DOH_MEDIA_TYPE};
use crate::egress_policy::EgressPolicy;
use crate::egress_policy_store::GlobalEgressPolicyStore;
use crate::pep_config::{deserialize_duration, DEFAULT_CACHE_TTL};

/// Counter for DNS queries answered from a fresh store entry, without `ext_proc`.
pub const DNS_CACHE_HIT_COUNTER_NAME: &str = "ate_egress.dns_cache_hit";

/// Counter for DNS queries sent on to `ext_proc` for the actor's policy.
pub const DNS_CACHE_MISS_COUNTER_NAME: &str = "ate_egress.dns_cache_miss";

/// Counter for DNS queries whose name the policy allows.
pub const DNS_ALLOWED_COUNTER_NAME: &str = "ate_egress.dns_allowed";

/// Counter for DNS queries answered NXDOMAIN because of policy.
pub const DNS_BLOCKED_COUNTER_NAME: &str = "ate_egress.dns_blocked";

/// Counter for allowed DNS queries answered SERVFAIL because the upstream
/// lookup failed.
pub const DNS_SERVFAIL_COUNTER_NAME: &str = "ate_egress.dns_servfail";

/// Counter for `/dns-query` requests that are not a valid DoH query.
pub const DNS_BAD_REQUEST_COUNTER_NAME: &str = "ate_egress.dns_bad_request";

/// Histogram of upstream lookup time, in microseconds.
pub const DNS_UPSTREAM_HISTOGRAM_NAME: &str = "ate_egress.dns_upstream_us";

/// Where the pod's nameservers are read from when `upstream` is not set.
const RESOLV_CONF_PATH: &str = "/etc/resolv.conf";

const RESPONSE_HEADERS: &[(&str, &[u8])] = &[("content-type", DOH_MEDIA_TYPE)];

/// The headers of an answer for a name a tcp rule matches. The second one
/// must agree with `DoHCorrelateHeader` in `internal/atunnel/dns/protocol`.
const CORRELATE_RESPONSE_HEADERS: &[(&str, &[u8])] =
  &[("content-type", DOH_MEDIA_TYPE), ("ate-dns-correlate", b"true")];

/// Position of a filter instance relative to `ext_proc`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Stage {
  /// Before `ext_proc`: answer from a fresh store entry, else continue.
  Lookup,
  /// After the policy-store filter: answer from the policy it just stored.
  Answer,
}

/// Filter configuration, from the `filter_config` JSON.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
  pub stage: Stage,
  /// Lookup stage only. How long a store entry may skip `ext_proc`. Zero
  /// disables the cache: every query goes to `ext_proc`.
  #[serde(default = "default_cache_ttl", deserialize_with = "deserialize_duration")]
  pub cache_ttl: Duration,
  /// Nameservers as `ip` or `ip:port`, tried in order. Empty means the
  /// nameservers in /etc/resolv.conf.
  #[serde(default)]
  pub upstream: Vec<String>,
}

fn default_cache_ttl() -> Duration {
  DEFAULT_CACHE_TTL
}

impl Config {
  pub fn from_config(config: &[u8]) -> Result<Self, serde_json::Error> {
    serde_json::from_slice(config)
  }

  /// The configured nameservers, or `Err` naming the entry that is not an
  /// address.
  fn upstream_addrs(&self) -> Result<Vec<SocketAddr>, String> {
    self
      .upstream
      .iter()
      .map(|s| {
        s.parse::<SocketAddr>()
          .or_else(|_| s.parse().map(|ip| SocketAddr::new(ip, 53)))
          .map_err(|_| format!("invalid upstream {s:?}"))
      })
      .collect()
  }
}

/// What every stream of one filter configuration shares.
pub struct Shared {
  pub stage: Stage,
  pub cache_ttl: Duration,
  pub resolver: Arc<Resolver>,
  pub cache_hit: EnvoyCounterId,
  pub cache_miss: EnvoyCounterId,
  pub allowed: EnvoyCounterId,
  pub blocked: EnvoyCounterId,
  pub servfail: EnvoyCounterId,
  pub bad_request: EnvoyCounterId,
  pub upstream_us: EnvoyHistogramId,
}

/// Configuration object Envoy holds for one `filter_config`.
pub struct DohFilterConfig {
  shared: Arc<Shared>,
}

impl<EHF: EnvoyHttpFilter> HttpFilterConfig<EHF> for DohFilterConfig {
  fn new_http_filter(&self, _envoy: &mut EHF) -> Box<dyn HttpFilter<EHF>> {
    Box::new(DohFilter::new(Arc::clone(&self.shared)))
  }
}

/// A lookup the stream is waiting for.
struct InFlight {
  ticket: Ticket,
  /// Filled by a resolver thread, read in `on_scheduled`.
  outcome: Arc<Mutex<Option<Outcome>>>,
  started: Instant,
  /// The name matched a tcp rule.
  correlate: bool,
}

#[derive(Default)]
struct StreamState {
  /// The decoded query and its question, kept to build a SERVFAIL.
  request: Option<(Vec<u8>, Query)>,
  in_flight: Option<InFlight>,
}

/// Per-stream filter instance.
pub struct DohFilter {
  shared: Arc<Shared>,
  state: RefCell<StreamState>,
}

type HeadersStatus = envoy_dynamic_module_type_on_http_filter_request_headers_status;

/// Reports whether the request is `GET /dns-query`, and returns its path.
fn doh_request_path<EHF: EnvoyHttpFilter>(envoy_filter: &mut EHF) -> Option<Vec<u8>> {
  let is_get = envoy_filter
    .get_request_header_value(":method")
    .is_some_and(|m| m.as_slice() == b"GET");
  if !is_get {
    return None;
  }
  let path = envoy_filter.get_request_header_value(":path")?;
  dns_wire::is_doh_path(path.as_slice()).then(|| path.as_slice().to_vec())
}

impl DohFilter {
  pub fn new(shared: Arc<Shared>) -> Self {
    Self {
      shared,
      state: RefCell::new(StreamState::default()),
    }
  }

  /// The actor's policy if the store has a fresh entry for it.
  fn fresh_policy<EHF: EnvoyHttpFilter>(&self, envoy_filter: &mut EHF) -> Option<Rc<EgressPolicy>> {
    let actor = envoy_filter.get_filter_state_bytes(ATE_ACTOR_IDENTITY)?;
    let actor = std::str::from_utf8(actor.as_slice())
      .ok()
      .filter(|s| !s.is_empty())?;
    GlobalEgressPolicyStore::get_local_store_ref().lookup_by_actor(
      actor,
      Instant::now(),
      self.shared.cache_ttl,
    )
  }

  /// The policy the policy-store filter stored for this stream after
  /// `ext_proc` answered.
  fn stream_policy<EHF: EnvoyHttpFilter>(&self, envoy_filter: &mut EHF) -> Option<Rc<EgressPolicy>> {
    let hash = envoy_filter.get_filter_state_bytes(ATE_POLICY_EGRESS_HASH_NOT_SHARED)?;
    let hash: u64 = std::str::from_utf8(hash.as_slice()).ok()?.parse().ok()?;
    GlobalEgressPolicyStore::get_local_store_ref().lookup_by_hash(hash)
  }

  /// Answers the query under `policy`: NXDOMAIN now for a name it does not
  /// allow, otherwise an upstream lookup that `on_scheduled` finishes.
  fn answer<EHF: EnvoyHttpFilter>(
    &self,
    envoy_filter: &mut EHF,
    policy: &EgressPolicy,
    message: Vec<u8>,
    question: Query,
  ) {
    let allowed = question
      .name
      .as_deref()
      .is_some_and(|name| policy.allows_dns_name(name));
    if !allowed {
      let _ = envoy_filter.increment_counter(self.shared.blocked, 1);
      let body = dns_wire::nxdomain(&message, &question);
      envoy_filter.send_response(200, RESPONSE_HEADERS, Some(&body), Some("doh_blocked"));
      return;
    }
    let _ = envoy_filter.increment_counter(self.shared.allowed, 1);
    let correlate = question
      .name
      .as_deref()
      .is_some_and(|name| policy.correlates_dns_name(name));

    let outcome = Arc::new(Mutex::new(None));
    let scheduler = envoy_filter.new_scheduler();
    let slot = Arc::clone(&outcome);
    let done = Box::new(move |result: Outcome| {
      *slot.lock().unwrap_or_else(|e| e.into_inner()) = Some(result);
      scheduler.commit(0);
    });
    match self.shared.resolver.submit(&message, &question, done) {
      Ok(ticket) => {
        let mut state = self.state.borrow_mut();
        state.request = Some((message, question));
        state.in_flight = Some(InFlight {
          ticket,
          outcome,
          started: Instant::now(),
          correlate,
        });
      }
      Err(failure) => {
        envoy_log_warn!("egress doh: lookup not started: {:?}", failure);
        self.send_servfail(envoy_filter, &message, &question);
      }
    }
  }

  fn send_servfail<EHF: EnvoyHttpFilter>(&self, envoy_filter: &mut EHF, message: &[u8], question: &Query) {
    let _ = envoy_filter.increment_counter(self.shared.servfail, 1);
    let body = dns_wire::servfail(message, question);
    envoy_filter.send_response(200, RESPONSE_HEADERS, Some(&body), Some("doh_servfail"));
  }
}

impl<EHF: EnvoyHttpFilter> HttpFilter<EHF> for DohFilter {
  fn on_request_headers(&self, envoy_filter: &mut EHF, _end_of_stream: bool) -> HeadersStatus {
    let Some(path) = doh_request_path(envoy_filter) else {
      return HeadersStatus::Continue;
    };
    // Validate before any policy work, so a malformed query never costs an
    // ext_proc call.
    let parsed = dns_wire::message_from_path(&path)
      .and_then(|message| dns_wire::parse_query(&message).map(|question| (message, question)));
    let Some((message, question)) = parsed else {
      let _ = envoy_filter.increment_counter(self.shared.bad_request, 1);
      envoy_filter.send_response(400, &[], Some(b"invalid DNS query"), Some("doh_bad_request"));
      return HeadersStatus::StopIteration;
    };

    let policy = match self.shared.stage {
      Stage::Lookup => {
        if self.shared.cache_ttl.is_zero() {
          return HeadersStatus::Continue;
        }
        match self.fresh_policy(envoy_filter) {
          Some(policy) => {
            let _ = envoy_filter.increment_counter(self.shared.cache_hit, 1);
            policy
          }
          None => {
            let _ = envoy_filter.increment_counter(self.shared.cache_miss, 1);
            return HeadersStatus::Continue;
          }
        }
      }
      Stage::Answer => match self.stream_policy(envoy_filter) {
        Some(policy) => policy,
        None => {
          // ext_proc let the request through without a usable policy. Not
          // a DNS outcome: the actor gets SERVFAIL from atunnel.
          envoy_filter.send_response(
            503,
            &[],
            Some(b"egress unavailable: no DNS policy"),
            Some("doh_no_policy"),
          );
          return HeadersStatus::StopIteration;
        }
      },
    };
    // The store borrow ended above; `answer` calls back into Envoy.
    self.answer(envoy_filter, &policy, message, question);
    HeadersStatus::StopIteration
  }

  fn on_scheduled(&self, envoy_filter: &mut EHF, _event_id: u64) {
    let (in_flight, request) = {
      let mut state = self.state.borrow_mut();
      (state.in_flight.take(), state.request.take())
    };
    let (Some(in_flight), Some((message, question))) = (in_flight, request) else {
      return;
    };
    let outcome = in_flight
      .outcome
      .lock()
      .unwrap_or_else(|e| e.into_inner())
      .take();
    let micros = u64::try_from(in_flight.started.elapsed().as_micros()).unwrap_or(u64::MAX);
    let _ = envoy_filter.record_histogram_value(self.shared.upstream_us, micros);
    match outcome {
      Some(Outcome::Answer(body)) => {
        let headers = if in_flight.correlate {
          CORRELATE_RESPONSE_HEADERS
        } else {
          RESPONSE_HEADERS
        };
        envoy_filter.send_response(200, headers, Some(&body), Some("doh_answered"));
      }
      Some(Outcome::Failed(failure)) => {
        envoy_log_warn!("egress doh: upstream lookup failed: {:?}", failure);
        self.send_servfail(envoy_filter, &message, &question);
      }
      None => self.send_servfail(envoy_filter, &message, &question),
    }
  }

  fn on_stream_complete(&self, _envoy_filter: &mut EHF) {
    // The client went away before the answer: stop waiting for it.
    if let Some(in_flight) = self.state.borrow_mut().in_flight.take() {
      self.shared.resolver.cancel(in_flight.ticket);
    }
  }
}

/// Builds the resolver settings for `config`.
fn resolver_settings(config: &Config) -> Result<Settings, String> {
  let mut upstreams = config.upstream_addrs()?;
  if upstreams.is_empty() {
    let text = std::fs::read_to_string(RESOLV_CONF_PATH)
      .map_err(|e| format!("reading {RESOLV_CONF_PATH}: {e}"))?;
    upstreams = dns_resolver::nameservers_from_resolv_conf(&text);
  }
  Ok(Settings::new(upstreams))
}

/// Called when a new HTTP filter configuration is created.
pub fn new_http_filter_config_fn<EC: EnvoyHttpFilterConfig, EHF: EnvoyHttpFilter>(
  envoy_filter_config: &mut EC,
  _name: &str,
  config: &[u8],
) -> Option<Box<dyn HttpFilterConfig<EHF>>> {
  let config = match Config::from_config(config) {
    Ok(config) => config,
    Err(err) => {
      envoy_log_error!("egress doh: invalid filter config: {}", err);
      return None;
    }
  };
  let settings = match resolver_settings(&config) {
    Ok(settings) => settings,
    Err(err) => {
      envoy_log_error!("egress doh: {}", err);
      return None;
    }
  };
  if settings.upstreams.is_empty() {
    // Not fatal: blocked names still get NXDOMAIN, allowed ones SERVFAIL.
    envoy_log_error!("egress doh: no nameserver configured; allowed names will not resolve");
  }
  let resolver = match Resolver::shared(&settings) {
    Ok(resolver) => resolver,
    Err(err) => {
      envoy_log_error!("egress doh: starting the resolver: {}", err);
      return None;
    }
  };
  Some(Box::new(DohFilterConfig {
    shared: Arc::new(Shared {
      stage: config.stage,
      cache_ttl: config.cache_ttl,
      resolver,
      cache_hit: envoy_filter_config.define_counter(DNS_CACHE_HIT_COUNTER_NAME).ok()?,
      cache_miss: envoy_filter_config.define_counter(DNS_CACHE_MISS_COUNTER_NAME).ok()?,
      allowed: envoy_filter_config.define_counter(DNS_ALLOWED_COUNTER_NAME).ok()?,
      blocked: envoy_filter_config.define_counter(DNS_BLOCKED_COUNTER_NAME).ok()?,
      servfail: envoy_filter_config.define_counter(DNS_SERVFAIL_COUNTER_NAME).ok()?,
      bad_request: envoy_filter_config.define_counter(DNS_BAD_REQUEST_COUNTER_NAME).ok()?,
      upstream_us: envoy_filter_config.define_histogram(DNS_UPSTREAM_HISTOGRAM_NAME).ok()?,
    }),
  }))
}

// ==========================================
// Tests
// ==========================================

#[cfg(test)]
mod tests {
  use super::*;
  use crate::dns_resolver::testutil::{fast_settings, reply_to, FakeUpstream};
  use crate::dns_wire::testutil::{doh_path, query};
  use crate::egress_policy::{PolicyRule, Protocol};
  use crate::egress_policy_store::DEFAULT_MAX_CACHED_ACTORS;
  use envoy_proxy_dynamic_modules_rust_sdk::{EnvoyBuffer, MockEnvoyHttpFilter};
  use std::sync::mpsc::{channel, Receiver, Sender};

  const ACTOR: &str = "spiffe://substrate-actor.local/worker-for-actor/ns/a";

  const CACHE_HIT: EnvoyCounterId = EnvoyCounterId(1);
  const CACHE_MISS: EnvoyCounterId = EnvoyCounterId(2);
  const ALLOWED: EnvoyCounterId = EnvoyCounterId(3);
  const BLOCKED: EnvoyCounterId = EnvoyCounterId(4);
  const SERVFAIL: EnvoyCounterId = EnvoyCounterId(5);
  const BAD_REQUEST: EnvoyCounterId = EnvoyCounterId(6);

  fn shared(stage: Stage, upstreams: Vec<SocketAddr>) -> Arc<Shared> {
    Arc::new(Shared {
      stage,
      cache_ttl: Duration::from_secs(5),
      resolver: Arc::new(Resolver::start(fast_settings(upstreams)).unwrap()),
      cache_hit: CACHE_HIT,
      cache_miss: CACHE_MISS,
      allowed: ALLOWED,
      blocked: BLOCKED,
      servfail: SERVFAIL,
      bad_request: BAD_REQUEST,
      upstream_us: EnvoyHistogramId(7),
    })
  }

  fn filter(stage: Stage) -> DohFilter {
    DohFilter::new(shared(stage, Vec::new()))
  }

  fn rule(pattern: &str, protocol: Protocol) -> PolicyRule {
    PolicyRule {
      pattern: pattern.to_string(),
      protocol,
      ports: vec![443],
      any_port: false,
      has_effects: false,
    }
  }

  /// Stores `rules` as ACTOR's policy, last refreshed `age` ago. Returns its hash.
  fn store_policy(rules: Vec<PolicyRule>, age: Duration) -> u64 {
    store_policy_with_tcp(rules, &[], age)
  }

  /// Like `store_policy`, with the hostnames of the policy's tcp rules.
  fn store_policy_with_tcp(rules: Vec<PolicyRule>, tcp_hostnames: &[&str], age: Duration) -> u64 {
    let mut store = GlobalEgressPolicyStore::get_local_store();
    store.clear();
    let tcp_hostnames = tcp_hostnames.iter().map(|name| name.to_string()).collect();
    let policy = Rc::new(EgressPolicy::from_rules_and_tcp_hostnames(rules, tcp_hostnames));
    let hash = policy.hash;
    let (canonical, _) = store.intern(policy).unwrap();
    let at = Instant::now().checked_sub(age).expect("clock too young");
    store.upsert_actor(ACTOR.to_string(), canonical, at, DEFAULT_MAX_CACHED_ACTORS);
    hash
  }

  fn leak(bytes: Vec<u8>) -> &'static [u8] {
    Box::leak(bytes.into_boxed_slice())
  }

  fn expect_request(mock: &mut MockEnvoyHttpFilter, method: &'static [u8], path: String) {
    let path = leak(path.into_bytes());
    mock
      .expect_get_request_header_value()
      .withf(|key| key == ":method")
      .returning(move |_| Some(EnvoyBuffer::new(method)));
    mock
      .expect_get_request_header_value()
      .withf(|key| key == ":path")
      .returning(move |_| Some(EnvoyBuffer::new(path)));
  }

  fn expect_doh_get(mock: &mut MockEnvoyHttpFilter, message: &[u8]) {
    expect_request(mock, b"GET", doh_path(message));
  }

  fn expect_actor(mock: &mut MockEnvoyHttpFilter) {
    mock
      .expect_get_filter_state_bytes()
      .withf(|key| key == ATE_ACTOR_IDENTITY)
      .times(1)
      .returning(|_| Some(EnvoyBuffer::new(ACTOR.as_bytes())));
  }

  fn expect_stream_hash(mock: &mut MockEnvoyHttpFilter, hash: Option<u64>) {
    let value = hash.map(|h| leak(h.to_string().into_bytes()));
    mock
      .expect_get_filter_state_bytes()
      .withf(|key| key == ATE_POLICY_EGRESS_HASH_NOT_SHARED)
      .times(1)
      .returning(move |_| value.map(EnvoyBuffer::new));
  }

  fn expect_counters(mock: &mut MockEnvoyHttpFilter, want: &'static [EnvoyCounterId]) {
    for id in want {
      mock
        .expect_increment_counter()
        .withf(move |got, value| got == id && *value == 1)
        .times(1)
        .returning(|_, _| Ok(()));
    }
    if want.is_empty() {
      mock.expect_increment_counter().times(0);
    }
  }

  /// Expects one DNS response and returns a receiver for its body.
  fn expect_dns_response(mock: &mut MockEnvoyHttpFilter) -> Receiver<Vec<u8>> {
    expect_dns_response_with(mock, RESPONSE_HEADERS)
  }

  type Headers = &'static [(&'static str, &'static [u8])];

  /// Expects one DNS response with the headers `want` and returns a receiver
  /// for its body.
  fn expect_dns_response_with(mock: &mut MockEnvoyHttpFilter, want: Headers) -> Receiver<Vec<u8>> {
    let (tx, rx) = channel();
    mock
      .expect_send_response()
      .withf(move |status, headers, body, _| {
        if *status != 200 || headers != want {
          return false;
        }
        let _ = tx.send(body.map(<[u8]>::to_vec).unwrap_or_default());
        true
      })
      .times(1)
      .return_const(());
    rx
  }

  fn expect_http_error(mock: &mut MockEnvoyHttpFilter, want: u32) {
    mock
      .expect_send_response()
      .withf(move |status, headers, _, _| *status == want && headers.is_empty())
      .times(1)
      .return_const(());
  }

  struct ChannelScheduler(Sender<u64>);

  impl EnvoyHttpFilterScheduler for ChannelScheduler {
    fn commit(&self, event_id: u64) {
      let _ = self.0.send(event_id);
    }
  }

  /// Expects one scheduler and returns a receiver for its commits.
  fn expect_scheduler(mock: &mut MockEnvoyHttpFilter) -> Receiver<u64> {
    let (tx, rx) = channel();
    mock
      .expect_new_scheduler()
      .times(1)
      .returning(move || Box::new(ChannelScheduler(tx.clone())));
    rx
  }

  fn headers(filter: &DohFilter, mock: &mut MockEnvoyHttpFilter) -> HeadersStatus {
    filter.on_request_headers(mock, true)
  }

  #[test]
  fn test_other_requests_pass_through() {
    let message = query(0, "example.com", 1, false);
    let requests: Vec<(&'static [u8], String)> = vec![
      (b"CONNECT", "".to_string()),
      (b"GET", "/".to_string()),
      (b"GET", "/dns-queryx?dns=AAAA".to_string()),
      (b"POST", doh_path(&message)),
      (b"get", doh_path(&message)),
    ];
    for stage in [Stage::Lookup, Stage::Answer] {
      for (method, path) in &requests {
        let mut mock = MockEnvoyHttpFilter::new();
        expect_request(&mut mock, method, path.clone());
        mock.expect_send_response().times(0);
        mock.expect_get_filter_state_bytes().times(0);
        expect_counters(&mut mock, &[]);
        assert_eq!(headers(&filter(stage), &mut mock), HeadersStatus::Continue);
      }
    }
  }

  #[test]
  fn test_invalid_query_is_refused_before_any_policy_lookup() {
    let mut response = query(0, "example.com", 1, false);
    response[2] |= 0x80;
    let paths = [
      "/dns-query".to_string(),
      "/dns-query?dns=".to_string(),
      "/dns-query?dns=!!!".to_string(),
      "/dns-query?other=AAAA".to_string(),
      doh_path(&response),
    ];
    for stage in [Stage::Lookup, Stage::Answer] {
      for path in &paths {
        let mut mock = MockEnvoyHttpFilter::new();
        expect_request(&mut mock, b"GET", path.clone());
        mock.expect_get_filter_state_bytes().times(0);
        expect_counters(&mut mock, &[BAD_REQUEST]);
        expect_http_error(&mut mock, 400);
        assert_eq!(headers(&filter(stage), &mut mock), HeadersStatus::StopIteration, "{path}");
      }
    }
  }

  #[test]
  fn test_lookup_with_cache_disabled_continues_to_ext_proc() {
    store_policy(vec![rule("example.com", Protocol::Https)], Duration::ZERO);
    let mut shared = shared(Stage::Lookup, Vec::new());
    Arc::get_mut(&mut shared).unwrap().cache_ttl = Duration::ZERO;
    let filter = DohFilter::new(shared);

    let mut mock = MockEnvoyHttpFilter::new();
    expect_doh_get(&mut mock, &query(0, "example.com", 1, false));
    mock.expect_get_filter_state_bytes().times(0);
    mock.expect_send_response().times(0);
    expect_counters(&mut mock, &[]);
    assert_eq!(headers(&filter, &mut mock), HeadersStatus::Continue);
  }

  #[test]
  fn test_lookup_without_identity_continues_to_ext_proc() {
    store_policy(vec![rule("example.com", Protocol::Https)], Duration::ZERO);
    let mut mock = MockEnvoyHttpFilter::new();
    expect_doh_get(&mut mock, &query(0, "example.com", 1, false));
    mock
      .expect_get_filter_state_bytes()
      .withf(|key| key == ATE_ACTOR_IDENTITY)
      .times(1)
      .returning(|_| None);
    mock.expect_send_response().times(0);
    expect_counters(&mut mock, &[CACHE_MISS]);
    assert_eq!(headers(&filter(Stage::Lookup), &mut mock), HeadersStatus::Continue);
  }

  #[test]
  fn test_lookup_miss_continues_to_ext_proc() {
    GlobalEgressPolicyStore::get_local_store().clear();
    let mut mock = MockEnvoyHttpFilter::new();
    expect_doh_get(&mut mock, &query(0, "example.com", 1, false));
    expect_actor(&mut mock);
    mock.expect_send_response().times(0);
    expect_counters(&mut mock, &[CACHE_MISS]);
    assert_eq!(headers(&filter(Stage::Lookup), &mut mock), HeadersStatus::Continue);
  }

  #[test]
  fn test_lookup_expired_entry_continues_to_ext_proc() {
    store_policy(vec![rule("example.com", Protocol::Https)], Duration::from_secs(6));
    let mut mock = MockEnvoyHttpFilter::new();
    expect_doh_get(&mut mock, &query(0, "example.com", 1, false));
    expect_actor(&mut mock);
    mock.expect_send_response().times(0);
    expect_counters(&mut mock, &[CACHE_MISS]);
    assert_eq!(headers(&filter(Stage::Lookup), &mut mock), HeadersStatus::Continue);
  }

  #[test]
  fn test_lookup_hit_blocks_a_name_the_policy_does_not_allow() {
    store_policy(vec![rule("example.com", Protocol::Https)], Duration::from_secs(1));
    let message = query(0, "other.example", 1, true);
    let mut mock = MockEnvoyHttpFilter::new();
    expect_doh_get(&mut mock, &message);
    expect_actor(&mut mock);
    expect_counters(&mut mock, &[CACHE_HIT, BLOCKED]);
    mock.expect_new_scheduler().times(0);
    let body = expect_dns_response(&mut mock);

    assert_eq!(headers(&filter(Stage::Lookup), &mut mock), HeadersStatus::StopIteration);
    let question = dns_wire::parse_query(&message).unwrap();
    assert_eq!(body.try_recv().unwrap(), dns_wire::nxdomain(&message, &question));
  }

  #[test]
  fn test_lookup_hit_blocks_everything_for_an_actor_without_policy() {
    // ext_proc returns an empty rule list for an actor with no policy. The
    // entry is a hit like any other, so ext_proc is not asked again.
    store_policy(Vec::new(), Duration::from_secs(1));
    let message = query(0, "example.com", 1, false);
    let mut mock = MockEnvoyHttpFilter::new();
    expect_doh_get(&mut mock, &message);
    expect_actor(&mut mock);
    expect_counters(&mut mock, &[CACHE_HIT, BLOCKED]);
    let body = expect_dns_response(&mut mock);

    assert_eq!(headers(&filter(Stage::Lookup), &mut mock), HeadersStatus::StopIteration);
    assert_eq!(dns_wire::rcode(&body.try_recv().unwrap()), 3);
  }

  #[test]
  fn test_allow_rule_ignores_protocol_port_and_qtype() {
    store_policy(
      vec![
        rule("api.example.com", Protocol::Http),
        rule("*.wild.example", Protocol::TlsPassthrough),
      ],
      Duration::ZERO,
    );
    let upstream = FakeUpstream::start(|q| Some(reply_to(q, 0)));
    let cases: &[(&str, u16, bool)] = &[
      ("api.example.com", 1, true),
      ("API.Example.COM", 28, true),
      ("api.example.com", 16, true),
      ("a.wild.example", 65, true),
      ("wild.example", 1, false),
      ("a.b.wild.example", 1, false),
      ("example.com", 1, false),
      ("_sip._tcp.api.example.com", 33, false),
      ("", 2, false),
    ];
    for (name, qtype, allowed) in cases {
      let filter = DohFilter::new(shared(Stage::Lookup, vec![upstream.addr]));
      let mut mock = MockEnvoyHttpFilter::new();
      expect_doh_get(&mut mock, &query(0, name, *qtype, false));
      expect_actor(&mut mock);
      if *allowed {
        expect_counters(&mut mock, &[CACHE_HIT, ALLOWED]);
        let _commits = expect_scheduler(&mut mock);
        mock.expect_send_response().times(0);
        assert_eq!(headers(&filter, &mut mock), HeadersStatus::StopIteration, "{name}");
      } else {
        expect_counters(&mut mock, &[CACHE_HIT, BLOCKED]);
        mock.expect_new_scheduler().times(0);
        let _body = expect_dns_response(&mut mock);
        assert_eq!(headers(&filter, &mut mock), HeadersStatus::StopIteration, "{name}");
      }
    }
  }

  #[test]
  fn test_lookup_hit_resolves_an_allowed_name() {
    store_policy(vec![rule("*.example.com", Protocol::Https)], Duration::from_secs(1));
    let upstream = FakeUpstream::start(|q| Some(reply_to(q, 0)));
    let filter = DohFilter::new(shared(Stage::Lookup, vec![upstream.addr]));
    let message = query(0, "api.example.com", 1, false);

    let mut mock = MockEnvoyHttpFilter::new();
    expect_doh_get(&mut mock, &message);
    expect_actor(&mut mock);
    expect_counters(&mut mock, &[CACHE_HIT, ALLOWED]);
    let commits = expect_scheduler(&mut mock);
    mock.expect_send_response().times(0);
    assert_eq!(headers(&filter, &mut mock), HeadersStatus::StopIteration);
    assert_eq!(commits.recv_timeout(Duration::from_secs(5)).unwrap(), 0);

    let mut mock = MockEnvoyHttpFilter::new();
    mock
      .expect_record_histogram_value()
      .withf(|id, _| *id == EnvoyHistogramId(7))
      .times(1)
      .returning(|_, _| Ok(()));
    expect_counters(&mut mock, &[]);
    let body = expect_dns_response(&mut mock);
    filter.on_scheduled(&mut mock, 0);
    assert_eq!(body.try_recv().unwrap(), reply_to(&message, 0));

    // A second wake-up, or the end of the stream, does nothing more.
    let mut mock = MockEnvoyHttpFilter::new();
    mock.expect_send_response().times(0);
    filter.on_scheduled(&mut mock, 0);
    filter.on_stream_complete(&mut mock);
  }

  /// A name only a tcp rule names resolves, and its answer tells atunnel to
  /// give the actor a fake address. Other answers do not.
  #[test]
  fn test_tcp_rule_name_resolves_with_the_correlate_header() {
    store_policy_with_tcp(
      vec![rule("api.example.com", Protocol::Https)],
      &["db.example.com"],
      Duration::from_secs(1),
    );
    let upstream = FakeUpstream::start(|q| Some(reply_to(q, 0)));
    let cases: &[(&str, Headers)] = &[
      ("db.example.com", CORRELATE_RESPONSE_HEADERS),
      ("DB.Example.COM", CORRELATE_RESPONSE_HEADERS),
      ("api.example.com", RESPONSE_HEADERS),
    ];
    for (name, want_headers) in cases {
      let filter = DohFilter::new(shared(Stage::Lookup, vec![upstream.addr]));
      let message = query(0, name, 1, false);

      let mut mock = MockEnvoyHttpFilter::new();
      expect_doh_get(&mut mock, &message);
      expect_actor(&mut mock);
      expect_counters(&mut mock, &[CACHE_HIT, ALLOWED]);
      let commits = expect_scheduler(&mut mock);
      assert_eq!(headers(&filter, &mut mock), HeadersStatus::StopIteration, "{name}");
      commits.recv_timeout(Duration::from_secs(5)).unwrap();

      let mut mock = MockEnvoyHttpFilter::new();
      mock.expect_record_histogram_value().times(1).returning(|_, _| Ok(()));
      let body = expect_dns_response_with(&mut mock, want_headers);
      filter.on_scheduled(&mut mock, 0);
      assert_eq!(body.try_recv().unwrap(), reply_to(&message, 0), "{name}");
    }

    // A tcp rule takes exact names only.
    let filter = DohFilter::new(shared(Stage::Lookup, vec![upstream.addr]));
    let mut mock = MockEnvoyHttpFilter::new();
    expect_doh_get(&mut mock, &query(0, "a.db.example.com", 1, false));
    expect_actor(&mut mock);
    expect_counters(&mut mock, &[CACHE_HIT, BLOCKED]);
    let body = expect_dns_response(&mut mock);
    assert_eq!(headers(&filter, &mut mock), HeadersStatus::StopIteration);
    assert_eq!(dns_wire::rcode(&body.try_recv().unwrap()), 3);
  }

  #[test]
  fn test_failed_upstream_lookup_is_servfail() {
    store_policy(vec![rule("example.com", Protocol::Https)], Duration::ZERO);
    let upstream = FakeUpstream::start(|_| None);
    let filter = DohFilter::new(shared(Stage::Lookup, vec![upstream.addr]));
    let message = query(0, "example.com", 1, false);

    let mut mock = MockEnvoyHttpFilter::new();
    expect_doh_get(&mut mock, &message);
    expect_actor(&mut mock);
    expect_counters(&mut mock, &[CACHE_HIT, ALLOWED]);
    let commits = expect_scheduler(&mut mock);
    assert_eq!(headers(&filter, &mut mock), HeadersStatus::StopIteration);
    commits.recv_timeout(Duration::from_secs(5)).unwrap();

    let mut mock = MockEnvoyHttpFilter::new();
    mock
      .expect_record_histogram_value()
      .times(1)
      .returning(|_, _| Ok(()));
    expect_counters(&mut mock, &[SERVFAIL]);
    let body = expect_dns_response(&mut mock);
    filter.on_scheduled(&mut mock, 0);
    let question = dns_wire::parse_query(&message).unwrap();
    assert_eq!(body.try_recv().unwrap(), dns_wire::servfail(&message, &question));
  }

  #[test]
  fn test_no_nameserver_is_servfail_at_once() {
    store_policy(vec![rule("example.com", Protocol::Https)], Duration::ZERO);
    let message = query(0, "example.com", 1, false);
    let mut mock = MockEnvoyHttpFilter::new();
    expect_doh_get(&mut mock, &message);
    expect_actor(&mut mock);
    expect_counters(&mut mock, &[CACHE_HIT, ALLOWED, SERVFAIL]);
    let _commits = expect_scheduler(&mut mock);
    let body = expect_dns_response(&mut mock);

    assert_eq!(headers(&filter(Stage::Lookup), &mut mock), HeadersStatus::StopIteration);
    assert_eq!(dns_wire::rcode(&body.try_recv().unwrap()), 2);
  }

  #[test]
  fn test_stream_end_cancels_the_lookup() {
    store_policy(vec![rule("example.com", Protocol::Https)], Duration::ZERO);
    let upstream = FakeUpstream::start(|_| None);
    let shared = shared(Stage::Lookup, vec![upstream.addr]);
    let filter = DohFilter::new(Arc::clone(&shared));

    let mut mock = MockEnvoyHttpFilter::new();
    expect_doh_get(&mut mock, &query(0, "example.com", 1, false));
    expect_actor(&mut mock);
    expect_counters(&mut mock, &[CACHE_HIT, ALLOWED]);
    let commits = expect_scheduler(&mut mock);
    assert_eq!(headers(&filter, &mut mock), HeadersStatus::StopIteration);
    assert_eq!(shared.resolver.pending(), 1);

    filter.on_stream_complete(&mut mock);
    assert_eq!(shared.resolver.pending(), 0);
    assert!(commits.recv_timeout(Duration::from_millis(600)).is_err());
  }

  #[test]
  fn test_answer_stage_uses_the_policy_stored_for_the_stream() {
    // The entry is older than any TTL: the answer stage reads by hash, which
    // is what makes the filter work with the cache disabled.
    let hash = store_policy(vec![rule("example.com", Protocol::Https)], Duration::from_secs(60));
    let mut shared = shared(Stage::Answer, Vec::new());
    Arc::get_mut(&mut shared).unwrap().cache_ttl = Duration::ZERO;
    let filter = DohFilter::new(shared);

    let message = query(0, "blocked.example", 1, false);
    let mut mock = MockEnvoyHttpFilter::new();
    expect_doh_get(&mut mock, &message);
    expect_stream_hash(&mut mock, Some(hash));
    expect_counters(&mut mock, &[BLOCKED]);
    let body = expect_dns_response(&mut mock);
    assert_eq!(headers(&filter, &mut mock), HeadersStatus::StopIteration);
    assert_eq!(dns_wire::rcode(&body.try_recv().unwrap()), 3);

    let mut mock = MockEnvoyHttpFilter::new();
    expect_doh_get(&mut mock, &query(0, "example.com", 1, false));
    expect_stream_hash(&mut mock, Some(hash));
    expect_counters(&mut mock, &[ALLOWED, SERVFAIL]);
    let _commits = expect_scheduler(&mut mock);
    let _body = expect_dns_response(&mut mock);
    assert_eq!(headers(&filter, &mut mock), HeadersStatus::StopIteration);
  }

  #[test]
  fn test_answer_stage_without_a_stored_policy_is_503() {
    let hash = store_policy(vec![rule("example.com", Protocol::Https)], Duration::ZERO);
    for stream_hash in [None, Some(hash.wrapping_add(1))] {
      let mut mock = MockEnvoyHttpFilter::new();
      expect_doh_get(&mut mock, &query(0, "example.com", 1, false));
      expect_stream_hash(&mut mock, stream_hash);
      expect_counters(&mut mock, &[]);
      expect_http_error(&mut mock, 503);
      assert_eq!(headers(&filter(Stage::Answer), &mut mock), HeadersStatus::StopIteration);
    }
  }

  #[test]
  fn test_config() {
    let config = Config::from_config(br#"{"stage":"lookup"}"#).unwrap();
    assert_eq!(config.stage, Stage::Lookup);
    assert_eq!(config.cache_ttl, Duration::from_secs(5));
    assert!(config.upstream_addrs().unwrap().is_empty());

    let config = Config::from_config(
      br#"{"stage":"answer","cache_ttl":"0s","upstream":["10.0.0.10","[fd00::a]:5353"]}"#,
    )
    .unwrap();
    assert_eq!(config.stage, Stage::Answer);
    assert_eq!(config.cache_ttl, Duration::ZERO);
    assert_eq!(
      config.upstream_addrs().unwrap(),
      vec![
        "10.0.0.10:53".parse::<SocketAddr>().unwrap(),
        "[fd00::a]:5353".parse::<SocketAddr>().unwrap(),
      ]
    );

    assert!(Config::from_config(b"").is_err(), "stage is required");
    assert!(Config::from_config(b"{}").is_err(), "stage is required");
    assert!(Config::from_config(br#"{"stage":"both"}"#).is_err());
    assert!(Config::from_config(br#"{"stage":"lookup","cache_ttl":"5m"}"#).is_err());
    assert!(Config::from_config(br#"{"stage":"lookup","ttl":1}"#).is_err());
    let config = Config::from_config(br#"{"stage":"lookup","upstream":["dns.example"]}"#).unwrap();
    assert!(config.upstream_addrs().is_err());
  }
}
