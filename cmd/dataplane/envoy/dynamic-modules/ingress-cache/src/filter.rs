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

//! HTTP filter implementation for the ingress-cache dynamic module.

use std::cell::RefCell;
use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hasher};
use std::net::SocketAddr;
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};

use envoy_proxy_dynamic_modules_rust_sdk::{
  EnvoyCounterId, EnvoyHttpFilter, EnvoyHttpFilterConfig, HttpFilter, HttpFilterConfig,
  abi::{
    envoy_dynamic_module_type_attribute_id, envoy_dynamic_module_type_metadata_source,
    envoy_dynamic_module_type_on_http_filter_request_body_status,
    envoy_dynamic_module_type_on_http_filter_request_headers_status,
    envoy_dynamic_module_type_on_http_filter_request_trailers_status,
    envoy_dynamic_module_type_on_http_filter_response_headers_status,
    envoy_dynamic_module_type_on_http_filter_response_trailers_status,
  },
  envoy_log_error, envoy_log_trace,
};

use crate::cache::{self, AwaitingResponse, Entry, Lookup};
use crate::config::{Config, FilterConfig};
use crate::routing::{
  ActorRef, CACHE_HIT_METADATA_KEY, CACHE_HIT_METADATA_NAMESPACE, CACHE_HIT_METADATA_VALUE,
  GRPC_STATUS_HEADER, ORIGINAL_DST_ADDRESS_KEY, ORIGINAL_DST_NAMESPACE, REPLAY_GUARD_HEADER,
  STALE_ASSIGNMENT_HEADER, TARGET_ACTOR_HEADER, WORKER_SPIFFE_ID_KEY, is_grpc_unavailable,
  request_header_str, response_header_str, response_trailer_str,
};
use crate::timer::{BodyTimer, TimerHandle};

/// Counter incremented when an unexpired actor -> worker binding is served from cache.
pub const CACHE_HIT_COUNTER: &str = "ate_ingress_cache.hit";

/// Counter incremented when no valid cached binding exists for the target actor.
pub const CACHE_MISS_COUNTER: &str = "ate_ingress_cache.miss";

/// Counter incremented with [`CACHE_MISS_COUNTER`] when the binding expired or was
/// invalidated while the request body was buffered.
pub const CACHE_MISS_INVALIDATED_WHILE_BUFFERING_COUNTER: &str =
  "ate_ingress_cache.miss_invalidated_while_buffering";

/// Counter incremented when a request with a body, a `CONNECT` or an upgrade skips
/// the cache and is routed through `ext_proc`.
pub const CACHE_BYPASS_COUNTER: &str = "ate_ingress_cache.bypass";

/// Counter incremented with [`CACHE_BYPASS_COUNTER`] when a request body exceeds
/// `max_cached_body_bytes`.
pub const CACHE_BYPASS_BODY_TOO_LARGE_COUNTER: &str = "ate_ingress_cache.bypass_body_too_large";

/// Counter incremented with [`CACHE_BYPASS_COUNTER`] when a request body doesn't end
/// within `body_buffer_timeout_ms`.
pub const CACHE_BYPASS_BODY_TIMEOUT_COUNTER: &str = "ate_ingress_cache.bypass_body_timeout";

/// Counter incremented with [`CACHE_BYPASS_COUNTER`] when request trailers arrive while
/// the request body is buffered.
pub const CACHE_BYPASS_REQUEST_TRAILERS_COUNTER: &str = "ate_ingress_cache.bypass_request_trailers";

/// Counter incremented when an expired or stale cache entry is evicted.
pub const CACHE_EVICTION_COUNTER: &str = "ate_ingress_cache.eviction";

/// Counter incremented when a stale fast-path request is replayed via `recreate_stream`.
pub const CACHE_REPLAY_COUNTER: &str = "ate_ingress_cache.replay";

/// Scheduler event that ends request-body buffering after `body_buffer_timeout_ms`.
pub const BODY_TIMEOUT_EVENT_ID: u64 = 1;

/// Envoy core response flag: No healthy upstream (UH = 1 << 1).
pub const RESPONSE_FLAG_UH: i64 = 1 << 1;

/// Envoy core response flag: Upstream remote reset (UR = 1 << 4).
pub const RESPONSE_FLAG_UR: i64 = 1 << 4;

/// Envoy core response flag: Upstream connection failure (UF = 1 << 5).
pub const RESPONSE_FLAG_UF: i64 = 1 << 5;

/// Envoy core response flag: Upstream connection termination (UC = 1 << 6).
pub const RESPONSE_FLAG_UC: i64 = 1 << 6;

/// Mask of upstream flags that indicate a failure communicating with the upstream worker,
/// warranting cache eviction.
pub const UPSTREAM_FAILURE_RESPONSE_FLAGS: i64 =
  RESPONSE_FLAG_UF | RESPONSE_FLAG_UH | RESPONSE_FLAG_UC | RESPONSE_FLAG_UR;


/// Mask of response flags that guarantee zero bytes reached the actor,
/// making replay safe when the whole request can be resent.
pub const ZERO_BYTE_FAILURE_RESPONSE_FLAGS: i64 = RESPONSE_FLAG_UF | RESPONSE_FLAG_UH;

/// Prefix of the response code details Envoy's router sets when the upstream reset before
/// any response. After a 1xx it uses `upstream_reset_after_response_started`.
pub const EARLY_UPSTREAM_RESET_DETAILS: &str = "upstream_reset_before_response_started";

/// Returns a random value for [`REPLAY_GUARD_HEADER`], so a client can't mark its
/// own request as a replay.
fn generate_replay_token() -> Arc<str> {
  let random = || RandomState::new().build_hasher().finish();
  format!("{:016x}{:016x}", random(), random()).into()
}


/// Creates a new HTTP filter configuration for the `ingress-cache` dynamic module.
pub fn new_http_filter_config_fn<EC: EnvoyHttpFilterConfig, EHF: EnvoyHttpFilter>(
  envoy_filter_config: &mut EC,
  _filter_name: &str,
  filter_config: &[u8],
) -> Option<Box<dyn HttpFilterConfig<EHF>>> {
  let config = Config::from_config(filter_config)
    .map_err(|e| {
      envoy_log_error!("ingress_cache: invalid filter config: {}", e);
    })
    .ok()?;

  envoy_log_trace!("ingress_cache: ttl={}s", config.cache_ttl_seconds);

  Some(Box::new(FilterConfig {
    cache_hit: envoy_filter_config.define_counter(CACHE_HIT_COUNTER).ok(),
    cache_miss: envoy_filter_config.define_counter(CACHE_MISS_COUNTER).ok(),
    cache_miss_invalidated_while_buffering: envoy_filter_config
      .define_counter(CACHE_MISS_INVALIDATED_WHILE_BUFFERING_COUNTER)
      .ok(),
    cache_bypass: envoy_filter_config.define_counter(CACHE_BYPASS_COUNTER).ok(),
    cache_bypass_body_too_large: envoy_filter_config
      .define_counter(CACHE_BYPASS_BODY_TOO_LARGE_COUNTER)
      .ok(),
    cache_bypass_body_timeout: envoy_filter_config
      .define_counter(CACHE_BYPASS_BODY_TIMEOUT_COUNTER)
      .ok(),
    cache_bypass_request_trailers: envoy_filter_config
      .define_counter(CACHE_BYPASS_REQUEST_TRAILERS_COUNTER)
      .ok(),
    cache_eviction: envoy_filter_config
      .define_counter(CACHE_EVICTION_COUNTER)
      .ok(),
    cache_replay: envoy_filter_config
      .define_counter(CACHE_REPLAY_COUNTER)
      .ok(),
    replay_token: generate_replay_token(),
    body_timer: (config.max_cached_body_bytes > 0)
      .then(|| Arc::new(BodyTimer::new(Duration::from_millis(config.body_buffer_timeout_ms)))),
    settings: config,
  }))
}

/// Per-stream HTTP filter sitting ahead of `ext_proc` in the ingress filter chain.
///
/// * **On a hit**: publishes dynamic metadata for `ORIGINAL_DST` / `actor_connect`,
///   sets the [`CACHE_HIT_METADATA_NAMESPACE`] dynamic metadata to select the route
///   with `ext_proc` disabled, and clears the route cache.
/// * **On a miss**: lets `ext_proc` run normally, then learns the resolved worker IP
///   from dynamic metadata in `on_response_headers`.
/// * **On a request with a body**: skips the cache lookup and routes through `ext_proc`,
///   since a stale hit couldn't be replayed. Learns from the response like a miss.
///   With `max_cached_body_bytes` set, a hit instead holds the request until its body is
///   buffered and then routes it like a bodiless hit, so Envoy can replay the body. The
///   request still goes through `ext_proc` if the body is over the cap, doesn't end within
///   `body_buffer_timeout_ms` or has trailers, or if the request is a `CONNECT` or an
///   upgrade.
/// * **On upstream stale rejection (`421` or `503` on a cache hit)**: evicts the
///   stale cache entry and calls `recreate_stream` (if replay-safe). The recreated
///   stream starts without this stream's dynamic metadata and carries
///   [`REPLAY_GUARD_HEADER`], so it replays through `ext_proc`.
///   A `503` from a connection that ended before a response is replay-safe only if
///   the `tunnel_watcher` network filter marked the entry stale and not spoiled.
/// * **On gRPC UNAVAILABLE (`grpc-status: 14`)**: does not learn the binding, and removes
///   it if it was used or learned from this response's headers. With upstream failure
///   response flags it is Envoy's own `503`, sent to a gRPC client as a `200`, and is
///   handled like the `503`.

/// Per-stream mutable state of [`CacheFilter`], stored behind a [`RefCell`]
/// because Envoy 1.40's [`HttpFilter`] callbacks take `&self`.
#[derive(Default)]
pub struct CacheFilterState {
  /// The config's body timer. `on_request_headers`, the only hook that schedules a
  /// timeout, takes it, so the filter doesn't keep the timer thread alive after that.
  pub body_timer: Option<Arc<BodyTimer>>,
  pub learn_key: Option<String>,
  pub actor_key: Option<String>,
  pub was_cache_hit: bool,
  pub has_request_body: bool,
  /// Whether the whole request body was buffered before the request was routed from the
  /// cache, so a replay can resend it.
  pub body_buffered: bool,
  /// Set while a cache hit waits for its request body.
  pub buffering: Option<Buffering>,
  /// Counts this request on `entry` until its response headers arrive.
  pub awaiting_response: Option<AwaitingResponse>,
  /// The entry this request was routed from on a cache hit. Holding it keeps the
  /// entry, and the network filter's marks on it, alive until the request ends.
  pub entry: Option<Rc<Entry>>,
  /// The entry this request's response added to the cache, if any.
  pub learned: Option<Rc<Entry>>,
}

/// A cache hit held until its request body is buffered.
pub struct Buffering {
  actor: ActorRef,
  /// Cancels the body timeout when dropped.
  _timeout: Option<TimerHandle>,
}

/// Why a request skips the cache.
enum BypassReason {
  TooLarge,
  Timeout,
  Trailers,
  Other,
}

pub struct CacheFilter {
  pub config: Config,
  /// Counts requests served from an unexpired cache entry, skipping ext_proc.
  pub cache_hit: Option<EnvoyCounterId>,
  /// Counts requests with no unexpired cache entry, resolved through ext_proc.
  pub cache_miss: Option<EnvoyCounterId>,
  /// Counts misses whose entry expired or was invalidated while the body was buffered.
  pub cache_miss_invalidated_while_buffering: Option<EnvoyCounterId>,
  /// Counts requests that skip the cache and go through ext_proc: those with a body that
  /// isn't buffered, `CONNECT` and upgrades.
  pub cache_bypass: Option<EnvoyCounterId>,
  /// Counts bypasses of a body over `max_cached_body_bytes`.
  pub cache_bypass_body_too_large: Option<EnvoyCounterId>,
  /// Counts bypasses of a body that didn't end within `body_buffer_timeout_ms`.
  pub cache_bypass_body_timeout: Option<EnvoyCounterId>,
  /// Counts bypasses of a body followed by request trailers.
  pub cache_bypass_request_trailers: Option<EnvoyCounterId>,
  /// Counts cache entries removed because they expired or a cache hit found them stale.
  pub cache_eviction: Option<EnvoyCounterId>,
  /// Counts stale cache hits replayed through ext_proc with `recreate_stream`.
  pub cache_replay: Option<EnvoyCounterId>,
  /// The [`REPLAY_GUARD_HEADER`] value of a stream this filter recreated.
  pub replay_token: Arc<str>,
  /// No borrow of the state is held across a call into Envoy, which can call back into
  /// the filter.
  pub state: RefCell<CacheFilterState>,
}

impl CacheFilter {
  /// Evicts the binding this request used or learned, if it is still current, and if this
  /// stream was a cache hit, increments the eviction counter and clears the cache hit flag.
  fn handle_eviction<EHF: EnvoyHttpFilter>(&self, envoy_filter: &mut EHF) {
    let was_cache_hit = {
      let mut state = self.state.borrow_mut();
      if let (Some(key), Some(entry)) = (
        &state.actor_key,
        state.entry.as_ref().or(state.learned.as_ref()),
      ) {
        cache::remove_if_current(key, entry);
      }
      let hit = state.was_cache_hit;
      state.was_cache_hit = false;
      hit
    };
    if was_cache_hit {
      increment_counter(envoy_filter, self.cache_eviction);
    }
  }

  /// Routes the request to the worker `entry` binds, on the route that skips ext_proc.
  fn route_cache_hit<EHF: EnvoyHttpFilter>(
    &self,
    envoy_filter: &mut EHF,
    actor: &ActorRef,
    entry: Rc<Entry>,
    body_buffered: bool,
  ) {
    increment_counter(envoy_filter, self.cache_hit);
    self.config.route_to(
      envoy_filter,
      actor,
      &entry.worker_ip,
      entry.worker_spiffe_id.as_deref(),
    );
    envoy_filter.set_dynamic_metadata_string(
      CACHE_HIT_METADATA_NAMESPACE,
      CACHE_HIT_METADATA_KEY,
      CACHE_HIT_METADATA_VALUE,
    );
    envoy_filter.clear_route_cache();
    let mut state = self.state.borrow_mut();
    state.was_cache_hit = true;
    state.body_buffered = body_buffered;
    state.awaiting_response = Some(AwaitingResponse::new(&entry));
    state.entry = Some(entry);
  }

  /// Reports why a request can't use the cache, if it can't.
  fn bypass_reason<EHF: EnvoyHttpFilter>(
    &self,
    envoy_filter: &EHF,
    has_request_body: bool,
  ) -> Option<BypassReason> {
    // A tunnel or an upgrade carries data after its headers even if it declares no body.
    if request_header_str(envoy_filter, ":method").as_deref() == Some("CONNECT")
      || request_header_str(envoy_filter, "upgrade").is_some_and(|v| !v.trim().is_empty())
    {
      return Some(BypassReason::Other);
    }
    if !has_request_body {
      return None;
    }
    let max = self.config.max_cached_body_bytes;
    if max == 0 {
      return Some(BypassReason::Other);
    }
    // A body of unknown length is held until it ends or passes the cap.
    match request_header_str(envoy_filter, "content-length")?.trim().parse::<usize>() {
      Ok(len) if len <= max => None,
      Ok(_) => Some(BypassReason::TooLarge),
      Err(_) => Some(BypassReason::Other),
    }
  }

  fn record_bypass<EHF: EnvoyHttpFilter>(&self, envoy_filter: &EHF, reason: BypassReason) {
    increment_counter(envoy_filter, self.cache_bypass);
    let counter = match reason {
      BypassReason::TooLarge => self.cache_bypass_body_too_large,
      BypassReason::Timeout => self.cache_bypass_body_timeout,
      BypassReason::Trailers => self.cache_bypass_request_trailers,
      BypassReason::Other => None,
    };
    increment_counter(envoy_filter, counter);
  }

  fn is_buffering(&self) -> bool {
    self.state.borrow().buffering.is_some()
  }

  /// Stops holding the request for its body and leaves it to ext_proc, to be learned from
  /// like a miss. Dropping the `Buffering` cancels the body timeout.
  fn abort_buffering<EHF: EnvoyHttpFilter>(&self, envoy_filter: &EHF, reason: BypassReason) {
    self.record_bypass(envoy_filter, reason);
    let mut state = self.state.borrow_mut();
    state.buffering = None;
    state.learn_key = state.actor_key.clone();
  }

  #[cfg(test)]
  pub(crate) fn new_test_filter(config: Config) -> Self {
    Self {
      config,
      cache_hit: None,
      cache_miss: None,
      cache_miss_invalidated_while_buffering: None,
      cache_bypass: None,
      cache_bypass_body_too_large: None,
      cache_bypass_body_timeout: None,
      cache_bypass_request_trailers: None,
      cache_eviction: None,
      cache_replay: None,
      replay_token: Arc::from("test-replay-token"),
      state: RefCell::new(CacheFilterState::default()),
    }
  }
}

/// Increments an optional Envoy counter by 1.
fn increment_counter<EHF: EnvoyHttpFilter>(envoy_filter: &EHF, counter: Option<EnvoyCounterId>) {
  if let Some(id) = counter {
    let _ = envoy_filter.increment_counter(id, 1);
  }
}

/// Reports whether the upstream response indicates a stale actor assignment or upstream failure.
fn is_stale_rejection<EHF: EnvoyHttpFilter>(
  envoy_filter: &EHF,
  status: Option<&str>,
  response_flags: i64,
) -> bool {
  match status {
    Some("421") => response_header_str(envoy_filter, STALE_ASSIGNMENT_HEADER)
      .is_some_and(|val| val.eq_ignore_ascii_case("true")),
    // With --upstream-connect enabled, atunnel's 421 CONNECT rejection or
    // deactivated tunnel closure is surfaced by Envoy's internal tcp_proxy
    // as an HTTP 503 response with upstream response flags (UF, UH, UC, or UR).
    // An application 503 emitted directly by the actor has response_flags == 0.
    Some("503") => (response_flags & UPSTREAM_FAILURE_RESPONSE_FLAGS) != 0,
    // Envoy sends that 503 to a gRPC client as a 200 with grpc-status 14 and keeps the
    // response flags. The actor's own UNAVAILABLE has response_flags == 0.
    Some("200") => {
      (response_flags & UPSTREAM_FAILURE_RESPONSE_FLAGS) != 0
        && response_header_str(envoy_filter, GRPC_STATUS_HEADER)
          .as_deref()
          .is_some_and(is_grpc_unavailable)
    }
    _ => false,
  }
}

/// Reports whether a request that encountered a stale rejection can be safely replayed.
///
/// Replay is safe if:
/// 1. The request has no body, or its whole body was buffered before it was routed from
///    the cache, so Envoy can resend it. The caller checks this.
/// 2. For 503 errors, and the 200 with `grpc-status: 14` that Envoy sends a gRPC client in
///    their place, response flags guarantee zero bytes reached the upstream worker (`UF` or `UH`),
///    or the connection ended before any response (`UC`, with early-reset details) and the
///    entry the request was routed from is stale and not spoiled. Stale means a tunnel for the
///    binding was refused; not spoiled means no request on it was cut off after reaching the
///    actor. A 1xx counts as a response: the actor got the request.
/// 3. For 421 errors (with stale header), atunnel rejected the request before forwarding to
///    the actor.
fn is_replay_safe<EHF: EnvoyHttpFilter>(
  envoy_filter: &EHF,
  refused_and_unspoiled: bool,
  status: Option<&str>,
  response_flags: i64,
) -> bool {
  match status {
    Some("503") | Some("200") => {
      (response_flags & ZERO_BYTE_FAILURE_RESPONSE_FLAGS) != 0
        // On the CONNECT path a refused tunnel reaches the router as a connection
        // termination (`UC`), like a tunnel cut off mid-request. The network filter's
        // marks tell them apart.
        || ((response_flags & RESPONSE_FLAG_UC) != 0
          && refused_and_unspoiled
          && envoy_filter
            .get_attribute_string(envoy_dynamic_module_type_attribute_id::ResponseCodeDetails)
            .is_some_and(|d| d.as_slice().starts_with(EARLY_UPSTREAM_RESET_DETAILS.as_bytes())))
    }
    Some("421") => true,
    _ => false,
  }
}

/// Extracts the resolved worker IP and optional SPIFFE ID from the `ORIGINAL_DST`
/// dynamic metadata published by `ext_proc`.
fn read_learned_binding<EHF: EnvoyHttpFilter>(
  envoy_filter: &EHF,
) -> Option<(String, Option<String>)> {
  let buf = envoy_filter.get_metadata_string(
    envoy_dynamic_module_type_metadata_source::Dynamic,
    ORIGINAL_DST_NAMESPACE,
    ORIGINAL_DST_ADDRESS_KEY,
  )?;
  let addr = std::str::from_utf8(buf.as_slice()).ok()?;
  let ip = addr.parse::<SocketAddr>().ok()?.ip().to_string();

  let spiffe_id = envoy_filter
    .get_metadata_string(
      envoy_dynamic_module_type_metadata_source::Dynamic,
      ORIGINAL_DST_NAMESPACE,
      WORKER_SPIFFE_ID_KEY,
    )
    .and_then(|b| {
      let s = std::str::from_utf8(b.as_slice()).ok()?;
      (!s.is_empty()).then(|| s.to_string())
    });

  Some((ip, spiffe_id))
}

/// Reports whether the request may have a body, which a replay can only resend if it was
/// buffered. A request is bodiless only if it ends with its headers or has
/// `content-length: 0`, so chunked requests and WS upgrades still count as having a body.
fn request_has_body<EHF: EnvoyHttpFilter>(envoy_filter: &EHF, end_of_stream: bool) -> bool {
  if end_of_stream {
    return false;
  }
  request_header_str(envoy_filter, "content-length")
    .map_or(true, |len| len.trim().parse::<u64>() != Ok(0))
}

impl<EHF: EnvoyHttpFilter> HttpFilter<EHF> for CacheFilter {
  fn on_request_headers(
    &self,
    envoy_filter: &mut EHF,
    end_of_stream: bool,
  ) -> envoy_dynamic_module_type_on_http_filter_request_headers_status {
    let body_timer = self.state.borrow_mut().body_timer.take();

    // Only a stream this filter recreated carries the token. A client's header is dropped.
    let (has_guard, is_replay) = {
      let guards = envoy_filter.get_request_header_values(REPLAY_GUARD_HEADER);
      let token = self.replay_token.as_bytes();
      (!guards.is_empty(), guards.iter().any(|v| v.as_slice() == token))
    };
    if has_guard {
      envoy_filter.remove_request_header(REPLAY_GUARD_HEADER);
    }

    let has_request_body = request_has_body(envoy_filter, end_of_stream);
    self.state.borrow_mut().has_request_body = has_request_body;

    let Some(actor) = self.config.resolve_actor_ref(envoy_filter) else {
      return envoy_dynamic_module_type_on_http_filter_request_headers_status::Continue;
    };

    let key = actor.cache_key();
    self.state.borrow_mut().actor_key = Some(key.clone());

    // A stale hit can't be replayed for a request with a body that isn't buffered, so the
    // cache isn't worth the risk: route it through ext_proc. Its response still refreshes
    // the cache.
    if let Some(reason) = self.bypass_reason(envoy_filter, has_request_body) {
      self.record_bypass(envoy_filter, reason);
      let mut state = self.state.borrow_mut();
      state.was_cache_hit = false;
      state.learn_key = Some(key);
      return envoy_dynamic_module_type_on_http_filter_request_headers_status::Continue;
    }

    // A replay resolves through ext_proc even if another request learned the binding again.
    let lookup = if is_replay {
      Lookup::Miss
    } else {
      cache::lookup(&key, Instant::now())
    };
    match lookup {
      Lookup::Hit(entry) if !has_request_body => {
        self.route_cache_hit(envoy_filter, &actor, entry, false);
        return envoy_dynamic_module_type_on_http_filter_request_headers_status::Continue;
      }
      // Hold the request until `on_request_body` has the whole body.
      Lookup::Hit(_) => {
        let _timeout = body_timer.map(|timer| {
          timer.schedule(Box::new(envoy_filter.new_scheduler()), BODY_TIMEOUT_EVENT_ID)
        });
        self.state.borrow_mut().buffering = Some(Buffering { actor, _timeout });
        return envoy_dynamic_module_type_on_http_filter_request_headers_status::StopIteration;
      }
      Lookup::Expired => increment_counter(envoy_filter, self.cache_eviction),
      Lookup::Miss => {}
    }

    increment_counter(envoy_filter, self.cache_miss);
    let mut state = self.state.borrow_mut();
    state.was_cache_hit = false;
    state.learn_key = Some(key);
    envoy_dynamic_module_type_on_http_filter_request_headers_status::Continue
  }

  fn on_request_body(
    &self,
    envoy_filter: &mut EHF,
    end_of_stream: bool,
  ) -> envoy_dynamic_module_type_on_http_filter_request_body_status {
    if !self.is_buffering() {
      return envoy_dynamic_module_type_on_http_filter_request_body_status::Continue;
    }
    let size =
      envoy_filter.get_buffered_request_body_size() + envoy_filter.get_received_request_body_size();
    if size > self.config.max_cached_body_bytes {
      self.abort_buffering(envoy_filter, BypassReason::TooLarge);
      return envoy_dynamic_module_type_on_http_filter_request_body_status::Continue;
    }
    if !end_of_stream {
      // With a watermark, a chunk that crosses Envoy's buffer limit pauses the client.
      // Plain buffering would answer it with a 413.
      return
        envoy_dynamic_module_type_on_http_filter_request_body_status::StopIterationAndWatermark;
    }

    let Some(Buffering { actor, .. }) = self.state.borrow_mut().buffering.take() else {
      unreachable!("checked by is_buffering");
    };
    // The binding may have expired or been invalidated while the body arrived.
    let key = actor.cache_key();
    match cache::lookup(&key, Instant::now()) {
      Lookup::Hit(entry) => {
        self.route_cache_hit(envoy_filter, &actor, entry, true);
        return envoy_dynamic_module_type_on_http_filter_request_body_status::Continue;
      }
      Lookup::Expired => increment_counter(envoy_filter, self.cache_eviction),
      Lookup::Miss => {}
    }
    increment_counter(envoy_filter, self.cache_miss);
    increment_counter(envoy_filter, self.cache_miss_invalidated_while_buffering);
    self.state.borrow_mut().learn_key = Some(key);
    envoy_dynamic_module_type_on_http_filter_request_body_status::Continue
  }

  fn on_request_trailers(
    &self,
    envoy_filter: &mut EHF,
  ) -> envoy_dynamic_module_type_on_http_filter_request_trailers_status {
    // A replay doesn't resend trailers.
    if self.is_buffering() {
      self.abort_buffering(envoy_filter, BypassReason::Trailers);
    }
    envoy_dynamic_module_type_on_http_filter_request_trailers_status::Continue
  }

  fn on_scheduled(&self, envoy_filter: &mut EHF, event_id: u64) {
    if event_id == BODY_TIMEOUT_EVENT_ID && self.is_buffering() {
      self.abort_buffering(envoy_filter, BypassReason::Timeout);
      envoy_filter.continue_decoding();
    }
  }

  fn on_stream_complete(&self, _envoy_filter: &mut EHF) {
    // Cancels the body timeout, so a late wakeup doesn't resume a finished stream.
    let mut state = self.state.borrow_mut();
    state.buffering = None;
    state.awaiting_response = None;
  }

  fn on_response_headers(
    &self,
    envoy_filter: &mut EHF,
    _end_of_stream: bool,
  ) -> envoy_dynamic_module_type_on_http_filter_response_headers_status {
    self.state.borrow_mut().awaiting_response = None;
    let status_str = response_header_str(envoy_filter, ":status");
    let response_flags = envoy_filter
      .get_attribute_int(envoy_dynamic_module_type_attribute_id::ResponseFlags)
      .unwrap_or(0);
    let stale_rejection = is_stale_rejection(envoy_filter, status_str.as_deref(), response_flags);
    let grpc_unavailable = status_str.as_deref() == Some("200")
      && response_header_str(envoy_filter, GRPC_STATUS_HEADER)
        .as_deref()
        .is_some_and(is_grpc_unavailable);

    if stale_rejection || grpc_unavailable {
      let (replayable, refused_and_unspoiled) = {
        let state = self.state.borrow();
        (
          state.was_cache_hit && (!state.has_request_body || state.body_buffered),
          state.entry.as_ref().is_some_and(|e| e.refused_and_unspoiled()),
        )
      };
      let should_replay = replayable
        && stale_rejection
        && is_replay_safe(
          envoy_filter,
          refused_and_unspoiled,
          status_str.as_deref(),
          response_flags,
        );

      self.handle_eviction(envoy_filter);

      // Only the stale rejections that is_replay_safe allows are replayed; the actor's own
      // gRPC UNAVAILABLE is returned directly to the client since gRPC clients handle retries.
      if should_replay {
        let actor_key = self.state.borrow().actor_key.clone();
        if let Some(key) = actor_key {
          // Upstream route mutations strip TARGET_ACTOR_HEADER before forwarding to
          // the actor tunnel. Re-inject it so the recreated stream passes the valid
          // actor reference to ext_proc on replay.
          envoy_filter.set_request_header(TARGET_ACTOR_HEADER, key.as_bytes());
        }
        envoy_filter.set_request_header(REPLAY_GUARD_HEADER, self.replay_token.as_bytes());
        increment_counter(envoy_filter, self.cache_replay);
        if envoy_filter.recreate_stream(None) {
          return envoy_dynamic_module_type_on_http_filter_response_headers_status::StopIteration;
        }
      }
    }

    // On a cache miss that succeeded upstream, learn from the metadata ext_proc published.
    let learn_key = if !stale_rejection && !grpc_unavailable {
      self.state.borrow_mut().learn_key.take()
    } else {
      None
    };
    if let Some(key) = learn_key
      && let Some((worker_ip, worker_spiffe_id)) = read_learned_binding(envoy_filter)
    {
      self.state.borrow_mut().learned = Some(cache::insert(
        key,
        worker_ip,
        worker_spiffe_id,
        Duration::from_secs(self.config.cache_ttl_seconds),
        self.config.max_cached_actors,
      ));
    }

    envoy_dynamic_module_type_on_http_filter_response_headers_status::Continue
  }

  fn on_response_trailers(
    &self,
    envoy_filter: &mut EHF,
  ) -> envoy_dynamic_module_type_on_http_filter_response_trailers_status {
    if response_trailer_str(envoy_filter, GRPC_STATUS_HEADER)
      .as_deref()
      .is_some_and(is_grpc_unavailable)
    {
      self.handle_eviction(envoy_filter);
    }

    envoy_dynamic_module_type_on_http_filter_response_trailers_status::Continue
  }
}

// ==========================================
// Tests
// ==========================================

#[cfg(test)]
mod tests {
  use super::*;
  use crate::config::DEFAULT_MAX_CACHED_ACTORS;
  use crate::routing::{
    ActorRef, CONNECT_AUTHORITY_FILTER_STATE_KEY, ORIGINAL_DST_PORT_KEY,
    TARGET_ACTOR_FILTER_STATE_KEY, TARGET_ACTOR_HEADER,
  };
  use envoy_proxy_dynamic_modules_rust_sdk::{
    EnvoyBuffer, MockEnvoyHttpFilter, MockEnvoyHttpFilterScheduler,
  };

  /// Mocks a request that is neither a replay nor an upgrade.
  fn stub_plain_request(mock: &mut MockEnvoyHttpFilter) {
    mock
      .expect_get_request_header_values()
      .withf(|key| key == REPLAY_GUARD_HEADER)
      .returning(|_| vec![]);
    mock
      .expect_get_request_header_value()
      .withf(|key| key == "upgrade")
      .returning(|_| None);
  }

  /// Expects the filter to mark the stream it recreates as a replay.
  fn expect_replay_guard(mock: &mut MockEnvoyHttpFilter) {
    mock
      .expect_set_request_header()
      .withf(|key, val| key == REPLAY_GUARD_HEADER && val == b"test-replay-token")
      .times(1)
      .returning(|_, _| true);
  }

  #[test]
  fn test_cache_miss_and_learn_on_response() {
    let config = Config::default();
    let filter = CacheFilter::new_test_filter(config.clone());

    let target_actor = b"team-b/actor-2";
    let mut mock = MockEnvoyHttpFilter::default();
    stub_plain_request(&mut mock);
    mock
      .expect_get_filter_state_bytes()
      .withf(|key| key == TARGET_ACTOR_FILTER_STATE_KEY)
      .returning(move |_| Some(EnvoyBuffer::new(target_actor)));
    mock
      .expect_get_filter_state_bytes()
      .withf(|key| key == CONNECT_AUTHORITY_FILTER_STATE_KEY)
      .returning(|_| None);
    mock
      .expect_get_request_header_value()
      .withf(|key| key == ":method")
      .returning(|_| Some(EnvoyBuffer::new(b"GET")));
    mock
      .expect_get_request_header_value()
      .withf(|key| key == "content-length")
      .returning(|_| None);

    let status = filter.on_request_headers(&mut mock, false);
    assert_eq!(
      status,
      envoy_dynamic_module_type_on_http_filter_request_headers_status::Continue
    );
    assert_eq!(filter.state.borrow().learn_key.as_deref(), Some("team-b/actor-2"));
    assert!(!filter.state.borrow().was_cache_hit);

    // Response headers arrive: learning worker address from dynamic metadata
    let metadata_local = b"10.244.1.50:443";
    let metadata_spiffe = b"spiffe://cluster.local/ns/default/sa/worker-pool-1";
    mock
      .expect_get_response_header_value()
      .withf(|key| key == ":status")
      .returning(|_| Some(EnvoyBuffer::new(b"200")));
    mock
      .expect_get_response_header_value()
      .withf(|key| key == GRPC_STATUS_HEADER)
      .returning(|_| None);
    mock.expect_get_attribute_int().returning(|_| None);
    mock
      .expect_get_metadata_string()
      .withf(|src, ns, key| {
        *src == envoy_dynamic_module_type_metadata_source::Dynamic
          && ns == ORIGINAL_DST_NAMESPACE
          && key == ORIGINAL_DST_ADDRESS_KEY
      })
      .returning(move |_, _, _| Some(EnvoyBuffer::new(metadata_local)));
    mock
      .expect_get_metadata_string()
      .withf(|src, ns, key| {
        *src == envoy_dynamic_module_type_metadata_source::Dynamic
          && ns == ORIGINAL_DST_NAMESPACE
          && key == WORKER_SPIFFE_ID_KEY
      })
      .returning(move |_, _, _| Some(EnvoyBuffer::new(metadata_spiffe)));

    let resp_status = filter.on_response_headers(&mut mock, false);
    assert_eq!(
      resp_status,
      envoy_dynamic_module_type_on_http_filter_response_headers_status::Continue
    );

    // Verify entry is now in cache
    let entry = cache::current("team-b/actor-2").expect("should be in cache");
    assert_eq!(entry.worker_ip, "10.244.1.50");
    assert_eq!(
      entry.worker_spiffe_id.as_deref(),
      Some("spiffe://cluster.local/ns/default/sa/worker-pool-1")
    );
  }

  #[test]
  fn test_request_with_body_bypasses_cache_and_learns() {
    let key = "team-b/actor-body";
    let _entry = cache::insert(key.to_string(), "10.244.9.1".to_string(), None, Duration::from_secs(5), DEFAULT_MAX_CACHED_ACTORS);

    let mut filter = CacheFilter::new_test_filter(Config::default());
    let bypass_id = EnvoyCounterId(7);
    filter.cache_bypass = Some(bypass_id);

    // The mock panics on any unexpected call, so a cache hit (route_to setting metadata
    // and headers) would fail the test.
    let mut mock = MockEnvoyHttpFilter::default();
    stub_plain_request(&mut mock);
    mock
      .expect_get_filter_state_bytes()
      .withf(|k| k == TARGET_ACTOR_FILTER_STATE_KEY)
      .returning(move |_| Some(EnvoyBuffer::new(key.as_bytes())));
    mock
      .expect_get_filter_state_bytes()
      .withf(|k| k == CONNECT_AUTHORITY_FILTER_STATE_KEY)
      .returning(|_| None);
    mock
      .expect_get_request_header_value()
      .withf(|k| k == ":method")
      .returning(|_| Some(EnvoyBuffer::new(b"POST")));
    mock
      .expect_get_request_header_value()
      .withf(|k| k == "content-length")
      .returning(|_| Some(EnvoyBuffer::new(b"12")));
    mock
      .expect_increment_counter()
      .withf(move |id, val| *id == bypass_id && *val == 1)
      .times(1)
      .returning(|_, _| Ok(()));

    let status = filter.on_request_headers(&mut mock, false);
    assert_eq!(
      status,
      envoy_dynamic_module_type_on_http_filter_request_headers_status::Continue
    );
    assert!(filter.state.borrow().has_request_body);
    assert!(!filter.state.borrow().was_cache_hit);
    assert_eq!(filter.state.borrow().learn_key.as_deref(), Some(key));

    // ext_proc resolved a different worker: the response refreshes the cached binding.
    mock
      .expect_get_response_header_value()
      .withf(|k| k == ":status")
      .returning(|_| Some(EnvoyBuffer::new(b"200")));
    mock
      .expect_get_response_header_value()
      .withf(|k| k == GRPC_STATUS_HEADER)
      .returning(|_| None);
    mock.expect_get_attribute_int().returning(|_| None);
    mock
      .expect_get_metadata_string()
      .withf(|src, ns, k| {
        *src == envoy_dynamic_module_type_metadata_source::Dynamic
          && ns == ORIGINAL_DST_NAMESPACE
          && k == ORIGINAL_DST_ADDRESS_KEY
      })
      .returning(|_, _, _| Some(EnvoyBuffer::new(b"10.244.9.2:443")));
    mock
      .expect_get_metadata_string()
      .withf(|src, ns, k| {
        *src == envoy_dynamic_module_type_metadata_source::Dynamic
          && ns == ORIGINAL_DST_NAMESPACE
          && k == WORKER_SPIFFE_ID_KEY
      })
      .returning(|_, _, _| None);

    let resp_status = filter.on_response_headers(&mut mock, false);
    assert_eq!(
      resp_status,
      envoy_dynamic_module_type_on_http_filter_response_headers_status::Continue
    );
    assert_eq!(cache::current(key).expect("should be cached").worker_ip, "10.244.9.2");
  }

  #[test]
  fn test_cache_hit_populates_metadata_and_skips_extproc() {
    let config = Config::default();
    let _entry = cache::insert("team-c/actor-3".to_string(), "10.244.2.100".to_string(), Some("spiffe://cluster.local/ns/default/sa/worker-pool-2".to_string()), Duration::from_secs(5), DEFAULT_MAX_CACHED_ACTORS);

    let filter = CacheFilter::new_test_filter(config);

    let target_actor = b"team-c/actor-3";
    let mut mock = MockEnvoyHttpFilter::default();
    stub_plain_request(&mut mock);
    mock
      .expect_get_filter_state_bytes()
      .withf(|key| key == TARGET_ACTOR_FILTER_STATE_KEY)
      .returning(|_| None);
    mock
      .expect_get_filter_state_bytes()
      .withf(|key| key == CONNECT_AUTHORITY_FILTER_STATE_KEY)
      .returning(|_| None);
    mock
      .expect_get_request_header_values()
      .withf(|key| key == TARGET_ACTOR_HEADER)
      .returning(move |_| vec![EnvoyBuffer::new(target_actor)]);
    mock
      .expect_get_request_header_value()
      .withf(|key| key == ":method")
      .returning(|_| Some(EnvoyBuffer::new(b"GET")));
    mock
      .expect_get_request_header_value()
      .withf(|key| key == "content-length")
      .returning(|_| None);

    mock
      .expect_set_dynamic_metadata_string()
      .withf(|ns, key, val| {
        ns == ORIGINAL_DST_NAMESPACE && key == ORIGINAL_DST_ADDRESS_KEY && val == "10.244.2.100:443"
      })
      .returning(|_, _, _| ());
    mock
      .expect_set_dynamic_metadata_string()
      .withf(|ns, key, val| {
        ns == ORIGINAL_DST_NAMESPACE && key == ORIGINAL_DST_PORT_KEY && val == "80"
      })
      .returning(|_, _, _| ());
    mock
      .expect_set_dynamic_metadata_string()
      .withf(|ns, key, val| {
        ns == ORIGINAL_DST_NAMESPACE
          && key == WORKER_SPIFFE_ID_KEY
          && val == "spiffe://cluster.local/ns/default/sa/worker-pool-2"
      })
      .returning(|_, _, _| ());
    mock
      .expect_set_request_header()
      .withf(|key, val| key == "x-ate-target-port" && val == b"80")
      .returning(|_, _| true);
    mock
      .expect_set_request_header()
      .withf(|key, val| key == TARGET_ACTOR_HEADER && val == b"team-c/actor-3")
      .returning(|_, _| true);
    mock
      .expect_set_dynamic_metadata_string()
      .withf(|ns, key, val| {
        ns == CACHE_HIT_METADATA_NAMESPACE
          && key == CACHE_HIT_METADATA_KEY
          && val == CACHE_HIT_METADATA_VALUE
      })
      .times(1)
      .returning(|_, _, _| ());
    mock.expect_clear_route_cache().returning(|| ());

    let status = filter.on_request_headers(&mut mock, true);
    assert_eq!(
      status,
      envoy_dynamic_module_type_on_http_filter_request_headers_status::Continue
    );
    assert!(filter.state.borrow().was_cache_hit);
  }

  #[test]
  fn test_upstream_421_recreates_stream_on_cache_hit() {
    let config = Config::default();
    let entry = cache::insert("team-d/actor-4".to_string(), "10.244.3.40".to_string(), None, Duration::from_secs(5), DEFAULT_MAX_CACHED_ACTORS);

    let filter = CacheFilter::new_test_filter(config);
    filter.state.borrow_mut().actor_key = Some("team-d/actor-4".to_string());
    filter.state.borrow_mut().was_cache_hit = true;
    filter.state.borrow_mut().entry = Some(entry.clone());

    let mut mock = MockEnvoyHttpFilter::default();
    mock
      .expect_get_response_header_value()
      .withf(|key| key == ":status")
      .returning(|_| Some(EnvoyBuffer::new(b"421")));
    mock
      .expect_get_response_header_value()
      .withf(|key| key == STALE_ASSIGNMENT_HEADER)
      .returning(|_| Some(EnvoyBuffer::new(b"true")));
    mock.expect_get_attribute_int().returning(|_| None);
    mock
      .expect_set_request_header()
      .withf(|key, val| key == TARGET_ACTOR_HEADER && val == b"team-d/actor-4")
      .returning(|_, _| true);
    mock.expect_recreate_stream().returning(|_| true);
    expect_replay_guard(&mut mock);

    let resp_status = filter.on_response_headers(&mut mock, false);
    assert_eq!(
      resp_status,
      envoy_dynamic_module_type_on_http_filter_response_headers_status::StopIteration
    );

    assert!(cache::current("team-d/actor-4").is_none());
    assert!(!filter.state.borrow().was_cache_hit);
  }

  #[test]
  fn test_upstream_503_recreates_stream_on_cache_hit() {
    let config = Config::default();
    let entry = cache::insert("team-d/actor-4-503".to_string(), "10.244.3.41".to_string(), None, Duration::from_secs(5), DEFAULT_MAX_CACHED_ACTORS);

    let filter = CacheFilter::new_test_filter(config);
    filter.state.borrow_mut().actor_key = Some("team-d/actor-4-503".to_string());
    filter.state.borrow_mut().was_cache_hit = true;
    filter.state.borrow_mut().entry = Some(entry.clone());

    let mut mock = MockEnvoyHttpFilter::default();
    mock
      .expect_get_response_header_value()
      .withf(|key| key == ":status")
      .returning(|_| Some(EnvoyBuffer::new(b"503")));
    mock
      .expect_get_attribute_int()
      .returning(|_| Some(RESPONSE_FLAG_UF));
    mock
      .expect_set_request_header()
      .withf(|key, val| key == TARGET_ACTOR_HEADER && val == b"team-d/actor-4-503")
      .returning(|_, _| true);
    mock.expect_recreate_stream().returning(|_| true);
    expect_replay_guard(&mut mock);

    let resp_status = filter.on_response_headers(&mut mock, false);
    assert_eq!(
      resp_status,
      envoy_dynamic_module_type_on_http_filter_response_headers_status::StopIteration
    );

    assert!(cache::current("team-d/actor-4-503").is_none());
    assert!(!filter.state.borrow().was_cache_hit);
  }

  #[test]
  fn test_upstream_421_does_not_loop_on_cache_miss() {
    let config = Config::default();
    let filter = CacheFilter::new_test_filter(config);
    filter.state.borrow_mut().learn_key = Some("team-e/actor-5".to_string());
    filter.state.borrow_mut().actor_key = Some("team-e/actor-5".to_string());
    filter.state.borrow_mut().was_cache_hit = false;

    let mut mock = MockEnvoyHttpFilter::default();
    mock
      .expect_get_response_header_value()
      .withf(|key| key == ":status")
      .returning(|_| Some(EnvoyBuffer::new(b"421")));
    mock
      .expect_get_response_header_value()
      .withf(|key| key == STALE_ASSIGNMENT_HEADER)
      .returning(|_| Some(EnvoyBuffer::new(b"true")));
    mock.expect_get_attribute_int().returning(|_| None);

    // recreate_stream and metadata learning should NOT be called on a 421 cache miss!
    let resp_status = filter.on_response_headers(&mut mock, false);
    assert_eq!(
      resp_status,
      envoy_dynamic_module_type_on_http_filter_response_headers_status::Continue
    );
    assert!(cache::current("team-e/actor-5").is_none());
  }

  #[test]
  fn test_upstream_421_without_stale_header_is_not_treated_as_stale() {
    let config = Config::default();
    let entry = cache::insert("team-h/actor-8".to_string(), "10.244.5.10".to_string(), None, Duration::from_secs(5), DEFAULT_MAX_CACHED_ACTORS);

    let filter = CacheFilter::new_test_filter(config);
    filter.state.borrow_mut().actor_key = Some("team-h/actor-8".to_string());
    filter.state.borrow_mut().was_cache_hit = true;
    filter.state.borrow_mut().entry = Some(entry.clone());

    let mut mock = MockEnvoyHttpFilter::default();
    mock
      .expect_get_response_header_value()
      .withf(|key| key == ":status")
      .returning(|_| Some(EnvoyBuffer::new(b"421")));
    // No STALE_ASSIGNMENT_HEADER on the response (e.g. actor application returned 421).
    mock
      .expect_get_response_header_value()
      .withf(|key| key == STALE_ASSIGNMENT_HEADER)
      .returning(|_| None);
    mock.expect_get_attribute_int().returning(|_| None);

    // recreate_stream must NOT be called, and cache must NOT be evicted.
    let resp_status = filter.on_response_headers(&mut mock, false);
    assert_eq!(
      resp_status,
      envoy_dynamic_module_type_on_http_filter_response_headers_status::Continue
    );
    assert!(cache::current("team-h/actor-8").is_some());
    assert!(filter.state.borrow().was_cache_hit);
  }

  #[test]
  fn test_upstream_421_with_false_stale_header_is_not_treated_as_stale() {
    let config = Config::default();
    let entry = cache::insert("team-h/actor-9".to_string(), "10.244.5.11".to_string(), None, Duration::from_secs(5), DEFAULT_MAX_CACHED_ACTORS);

    let filter = CacheFilter::new_test_filter(config);
    filter.state.borrow_mut().actor_key = Some("team-h/actor-9".to_string());
    filter.state.borrow_mut().was_cache_hit = true;
    filter.state.borrow_mut().entry = Some(entry.clone());

    let mut mock = MockEnvoyHttpFilter::default();
    mock
      .expect_get_response_header_value()
      .withf(|key| key == ":status")
      .returning(|_| Some(EnvoyBuffer::new(b"421")));
    mock
      .expect_get_response_header_value()
      .withf(|key| key == STALE_ASSIGNMENT_HEADER)
      .returning(|_| Some(EnvoyBuffer::new(b"false")));
    mock.expect_get_attribute_int().returning(|_| None);

    // recreate_stream must NOT be called, and cache must NOT be evicted.
    let resp_status = filter.on_response_headers(&mut mock, false);
    assert_eq!(
      resp_status,
      envoy_dynamic_module_type_on_http_filter_response_headers_status::Continue
    );
    assert!(cache::current("team-h/actor-9").is_some());
    assert!(filter.state.borrow().was_cache_hit);
  }

  #[test]
  fn test_upstream_421_with_case_insensitive_true_stale_header() {
    let config = Config::default();
    let entry = cache::insert("team-h/actor-10".to_string(), "10.244.5.12".to_string(), None, Duration::from_secs(5), DEFAULT_MAX_CACHED_ACTORS);

    let filter = CacheFilter::new_test_filter(config);
    filter.state.borrow_mut().actor_key = Some("team-h/actor-10".to_string());
    filter.state.borrow_mut().was_cache_hit = true;
    filter.state.borrow_mut().entry = Some(entry.clone());

    let mut mock = MockEnvoyHttpFilter::default();
    mock
      .expect_get_response_header_value()
      .withf(|key| key == ":status")
      .returning(|_| Some(EnvoyBuffer::new(b"421")));
    mock
      .expect_get_response_header_value()
      .withf(|key| key == STALE_ASSIGNMENT_HEADER)
      .returning(|_| Some(EnvoyBuffer::new(b"TRUE")));
    mock.expect_get_attribute_int().returning(|_| None);
    mock
      .expect_set_request_header()
      .withf(|key, val| key == TARGET_ACTOR_HEADER && val == b"team-h/actor-10")
      .returning(|_, _| true);
    mock.expect_recreate_stream().returning(|_| true);
    expect_replay_guard(&mut mock);

    let resp_status = filter.on_response_headers(&mut mock, false);
    assert_eq!(
      resp_status,
      envoy_dynamic_module_type_on_http_filter_response_headers_status::StopIteration
    );
    assert!(cache::current("team-h/actor-10").is_none());
  }

  #[test]
  fn test_upstream_503_from_actor_is_not_treated_as_stale() {
    let config = Config::default();
    let entry = cache::insert("team-j/actor-11".to_string(), "10.244.6.1".to_string(), None, Duration::from_secs(5), DEFAULT_MAX_CACHED_ACTORS);

    let filter = CacheFilter::new_test_filter(config);
    filter.state.borrow_mut().actor_key = Some("team-j/actor-11".to_string());
    filter.state.borrow_mut().was_cache_hit = true;
    filter.state.borrow_mut().entry = Some(entry.clone());

    let mut mock = MockEnvoyHttpFilter::default();
    mock
      .expect_get_response_header_value()
      .withf(|key| key == ":status")
      .returning(|_| Some(EnvoyBuffer::new(b"503")));
    // Actor's own 503 has no upstream connection flags set (flags == 0).
    mock.expect_get_attribute_int().returning(|_| Some(0));

    let resp_status = filter.on_response_headers(&mut mock, false);
    assert_eq!(
      resp_status,
      envoy_dynamic_module_type_on_http_filter_response_headers_status::Continue
    );
    // Cache entry must remain intact, and hit status must not be cleared.
    assert!(cache::current("team-j/actor-11").is_some());
    assert!(filter.state.borrow().was_cache_hit);
  }

  #[test]
  fn test_upstream_503_with_uh_recreates_stream_for_bodiless_get() {
    let config = Config::default();
    let entry = cache::insert("team-j/actor-12".to_string(), "10.244.6.2".to_string(), None, Duration::from_secs(5), DEFAULT_MAX_CACHED_ACTORS);

    let filter = CacheFilter::new_test_filter(config);
    filter.state.borrow_mut().actor_key = Some("team-j/actor-12".to_string());
    filter.state.borrow_mut().was_cache_hit = true;
    filter.state.borrow_mut().entry = Some(entry.clone());
    filter.state.borrow_mut().has_request_body = false;

    let mut mock = MockEnvoyHttpFilter::default();
    mock
      .expect_get_response_header_value()
      .withf(|key| key == ":status")
      .returning(|_| Some(EnvoyBuffer::new(b"503")));
    // No healthy upstream (UH) flag set by Envoy. Zero bytes were sent.
    mock
      .expect_get_attribute_int()
      .returning(|_| Some(RESPONSE_FLAG_UH));
    mock
      .expect_set_request_header()
      .withf(|key, val| key == TARGET_ACTOR_HEADER && val == b"team-j/actor-12")
      .returning(|_, _| true);
    mock.expect_recreate_stream().returning(|_| true);
    expect_replay_guard(&mut mock);

    let resp_status = filter.on_response_headers(&mut mock, false);
    assert_eq!(
      resp_status,
      envoy_dynamic_module_type_on_http_filter_response_headers_status::StopIteration
    );
    assert!(cache::current("team-j/actor-12").is_none());
    assert!(!filter.state.borrow().was_cache_hit);
  }

  /// Sets up a bodiless cache hit on `key` -> `ip` and returns the filter and the entry it was
  /// routed from.
  fn hit_with_503(key: &str, ip: &str) -> (CacheFilter, Rc<Entry>) {
    let entry = cache::insert(key.to_string(), ip.to_string(), None, Duration::from_secs(5), DEFAULT_MAX_CACHED_ACTORS);
    let filter = CacheFilter::new_test_filter(Config::default());
    filter.state.borrow_mut().actor_key = Some(key.to_string());
    filter.state.borrow_mut().was_cache_hit = true;
    filter.state.borrow_mut().entry = Some(entry.clone());
    (filter, entry)
  }

  fn mock_503(flags: i64) -> MockEnvoyHttpFilter {
    let mut mock = MockEnvoyHttpFilter::default();
    mock
      .expect_get_response_header_value()
      .withf(|key| key == ":status")
      .returning(|_| Some(EnvoyBuffer::new(b"503")));
    mock.expect_get_attribute_int().returning(move |_| Some(flags));
    mock
  }

  fn expect_code_details(mock: &mut MockEnvoyHttpFilter, details: &'static [u8]) {
    mock
      .expect_get_attribute_string()
      .withf(|id| *id == envoy_dynamic_module_type_attribute_id::ResponseCodeDetails)
      .returning(move |_| Some(EnvoyBuffer::new(details)));
  }

  #[test]
  fn test_upstream_503_uc_replays_when_entry_is_stale_and_unspoiled() {
    let (filter, entry) = hit_with_503("team-k/actor-1", "10.244.7.1");
    // The network filter saw a tunnel for this binding refused.
    assert_eq!(cache::mark_stale("team-k/actor-1", "10.244.7.1"), 1);

    let mut mock = mock_503(RESPONSE_FLAG_UC);
    expect_code_details(
      &mut mock,
      b"upstream_reset_before_response_started{connection_termination}",
    );
    mock
      .expect_set_request_header()
      .withf(|key, val| key == TARGET_ACTOR_HEADER && val == b"team-k/actor-1")
      .returning(|_, _| true);
    mock.expect_recreate_stream().times(1).returning(|_| true);
    expect_replay_guard(&mut mock);

    let status = filter.on_response_headers(&mut mock, false);
    assert_eq!(
      status,
      envoy_dynamic_module_type_on_http_filter_response_headers_status::StopIteration
    );
    assert!(entry.is_stale());
    assert!(cache::current("team-k/actor-1").is_none());
  }

  #[test]
  fn test_upstream_503_uc_does_not_replay_after_a_1xx() {
    // The actor sent a 1xx, so it got the request, but its connection doesn't spoil the entry.
    let (filter, _entry) = hit_with_503("team-k/actor-6", "10.244.7.6");
    cache::mark_stale("team-k/actor-6", "10.244.7.6");

    let mut mock = mock_503(RESPONSE_FLAG_UC);
    expect_code_details(
      &mut mock,
      b"upstream_reset_after_response_started{connection_termination}",
    );
    let status = filter.on_response_headers(&mut mock, false);
    assert_eq!(
      status,
      envoy_dynamic_module_type_on_http_filter_response_headers_status::Continue
    );
  }

  #[test]
  fn test_upstream_503_ur_does_not_replay_even_when_entry_is_stale() {
    // UR can follow response bytes the network filter counted as an answer, so only UC
    // replays on the network filter's marks.
    let (filter, _entry) = hit_with_503("team-k/actor-2", "10.244.7.2");
    cache::mark_stale("team-k/actor-2", "10.244.7.2");

    let mut mock = mock_503(RESPONSE_FLAG_UR);
    let status = filter.on_response_headers(&mut mock, false);
    assert_eq!(
      status,
      envoy_dynamic_module_type_on_http_filter_response_headers_status::Continue
    );
  }

  #[test]
  fn test_upstream_503_uc_does_not_replay_when_entry_is_spoiled() {
    let (filter, _entry) = hit_with_503("team-k/actor-3", "10.244.7.3");
    // A refusal and a mid-flight drop on the same binding: some request may have run.
    cache::mark_stale("team-k/actor-3", "10.244.7.3");
    cache::mark_spoiled("team-k/actor-3", "10.244.7.3", true);

    // recreate_stream has no expectation, so calling it fails the test.
    let mut mock = mock_503(RESPONSE_FLAG_UC);
    let status = filter.on_response_headers(&mut mock, false);
    assert_eq!(
      status,
      envoy_dynamic_module_type_on_http_filter_response_headers_status::Continue
    );
  }

  #[test]
  fn test_upstream_503_uc_does_not_replay_when_entry_is_spoiled_but_not_stale() {
    let (filter, _entry) = hit_with_503("team-k/actor-4", "10.244.7.4");
    cache::mark_spoiled("team-k/actor-4", "10.244.7.4", true);

    let mut mock = mock_503(RESPONSE_FLAG_UC);
    let status = filter.on_response_headers(&mut mock, false);
    assert_eq!(
      status,
      envoy_dynamic_module_type_on_http_filter_response_headers_status::Continue
    );
    assert!(cache::current("team-k/actor-4").is_none());
  }

  #[test]
  fn test_eviction_leaves_binding_learned_by_another_request() {
    let (filter, _old) = hit_with_503("team-k/actor-5", "10.244.7.5");
    // Another request already learned the actor's new worker.
    let newer = cache::insert(
      "team-k/actor-5".to_string(),
      "10.244.7.50".to_string(),
      None,
      Duration::from_secs(5),
      DEFAULT_MAX_CACHED_ACTORS,
    );

    let mut mock = mock_503(RESPONSE_FLAG_UC);
    filter.on_response_headers(&mut mock, false);
    assert!(Rc::ptr_eq(&cache::current("team-k/actor-5").unwrap(), &newer));
  }

  #[test]
  fn test_upstream_503_with_uh_does_not_replay_when_request_has_body() {
    let config = Config::default();
    let entry = cache::insert("team-j/actor-12-body".to_string(), "10.244.6.22".to_string(), None, Duration::from_secs(5), DEFAULT_MAX_CACHED_ACTORS);

    let filter = CacheFilter::new_test_filter(config);
    filter.state.borrow_mut().actor_key = Some("team-j/actor-12-body".to_string());
    filter.state.borrow_mut().was_cache_hit = true;
    filter.state.borrow_mut().entry = Some(entry.clone());
    filter.state.borrow_mut().has_request_body = true;

    let mut mock = MockEnvoyHttpFilter::default();
    mock
      .expect_get_response_header_value()
      .withf(|key| key == ":status")
      .returning(|_| Some(EnvoyBuffer::new(b"503")));
    mock
      .expect_get_attribute_int()
      .returning(|_| Some(RESPONSE_FLAG_UH));

    let resp_status = filter.on_response_headers(&mut mock, false);
    assert_eq!(
      resp_status,
      envoy_dynamic_module_type_on_http_filter_response_headers_status::Continue
    );
    assert!(cache::current("team-j/actor-12-body").is_none());
    assert!(!filter.state.borrow().was_cache_hit);
  }

  #[test]
  fn test_upstream_503_with_uc_does_not_replay_when_request_has_body() {
    let config = Config::default();
    let entry = cache::insert("team-j/actor-13".to_string(), "10.244.6.3".to_string(), None, Duration::from_secs(5), DEFAULT_MAX_CACHED_ACTORS);

    let filter = CacheFilter::new_test_filter(config);
    filter.state.borrow_mut().actor_key = Some("team-j/actor-13".to_string());
    filter.state.borrow_mut().was_cache_hit = true;
    filter.state.borrow_mut().entry = Some(entry.clone());
    filter.state.borrow_mut().has_request_body = true;

    let mut mock = MockEnvoyHttpFilter::default();
    mock
      .expect_get_response_header_value()
      .withf(|key| key == ":status")
      .returning(|_| Some(EnvoyBuffer::new(b"503")));
    // UpstreamConnectionTermination (UC) flag set by Envoy.
    mock
      .expect_get_attribute_int()
      .returning(|_| Some(RESPONSE_FLAG_UC));
    mock
      .expect_get_buffered_request_body_size()
      .returning(|| 128);

    // Because the request has a body (and bodies are not buffered in memory), recreate_stream must NOT be called.
    // However, the dead worker binding must still be evicted!
    let resp_status = filter.on_response_headers(&mut mock, false);
    assert_eq!(
      resp_status,
      envoy_dynamic_module_type_on_http_filter_response_headers_status::Continue
    );
    assert!(cache::current("team-j/actor-13").is_none());
    assert!(!filter.state.borrow().was_cache_hit);
  }

  #[test]
  fn test_upstream_503_uc_does_not_replay_when_entry_is_not_marked() {
    let config = Config::default();
    let entry = cache::insert("team-j/actor-14".to_string(), "10.244.6.4".to_string(), None, Duration::from_secs(5), DEFAULT_MAX_CACHED_ACTORS);

    let filter = CacheFilter::new_test_filter(config);
    filter.state.borrow_mut().actor_key = Some("team-j/actor-14".to_string());
    filter.state.borrow_mut().was_cache_hit = true;
    filter.state.borrow_mut().entry = Some(entry.clone());
    filter.state.borrow_mut().has_request_body = false;

    let mut mock = MockEnvoyHttpFilter::default();
    mock
      .expect_get_response_header_value()
      .withf(|key| key == ":status")
      .returning(|_| Some(EnvoyBuffer::new(b"503")));
    // UpstreamConnectionTermination (UC) flag set by Envoy.
    mock
      .expect_get_attribute_int()
      .returning(|_| Some(RESPONSE_FLAG_UC));

    // No refusal marked the entry stale, so the UC may be a tunnel cut off after the actor
    // got the request. It is evicted, but not replayed.
    let resp_status = filter.on_response_headers(&mut mock, false);
    assert_eq!(
      resp_status,
      envoy_dynamic_module_type_on_http_filter_response_headers_status::Continue
    );
    assert!(cache::current("team-j/actor-14").is_none());
    assert!(!filter.state.borrow().was_cache_hit);
  }

  #[test]
  fn test_upstream_503_with_ur_does_not_replay() {
    let config = Config::default();
    let entry = cache::insert("team-j/actor-14-ur".to_string(), "10.244.6.41".to_string(), None, Duration::from_secs(5), DEFAULT_MAX_CACHED_ACTORS);

    let filter = CacheFilter::new_test_filter(config);
    filter.state.borrow_mut().actor_key = Some("team-j/actor-14-ur".to_string());
    filter.state.borrow_mut().was_cache_hit = true;
    filter.state.borrow_mut().entry = Some(entry.clone());
    filter.state.borrow_mut().has_request_body = false;

    let mut mock = MockEnvoyHttpFilter::default();
    mock
      .expect_get_response_header_value()
      .withf(|key| key == ":status")
      .returning(|_| Some(EnvoyBuffer::new(b"503")));
    // UpstreamRemoteReset (UR) flag set by Envoy.
    mock
      .expect_get_attribute_int()
      .returning(|_| Some(RESPONSE_FLAG_UR));

    // UR is evicted but not replayed.
    let resp_status = filter.on_response_headers(&mut mock, false);
    assert_eq!(
      resp_status,
      envoy_dynamic_module_type_on_http_filter_response_headers_status::Continue
    );
    assert!(cache::current("team-j/actor-14-ur").is_none());
    assert!(!filter.state.borrow().was_cache_hit);
  }

  #[test]
  fn test_stale_rejection_does_not_replay_when_request_has_body() {
    let config = Config::default();
    let entry = cache::insert("team-j/actor-15".to_string(), "10.244.6.5".to_string(), None, Duration::from_secs(5), DEFAULT_MAX_CACHED_ACTORS);

    let filter = CacheFilter::new_test_filter(config);
    filter.state.borrow_mut().actor_key = Some("team-j/actor-15".to_string());
    filter.state.borrow_mut().was_cache_hit = true;
    filter.state.borrow_mut().entry = Some(entry.clone());
    filter.state.borrow_mut().has_request_body = true; // Request had body (e.g. POST)

    let mut mock = MockEnvoyHttpFilter::default();
    mock
      .expect_get_response_header_value()
      .withf(|key| key == ":status")
      .returning(|_| Some(EnvoyBuffer::new(b"503")));
    mock
      .expect_get_attribute_int()
      .returning(|_| Some(RESPONSE_FLAG_UF));

    // Because request has body (and we do not buffer bodies), recreate_stream must NOT be called.
    // The dead worker binding must still be evicted.
    let resp_status = filter.on_response_headers(&mut mock, false);
    assert_eq!(
      resp_status,
      envoy_dynamic_module_type_on_http_filter_response_headers_status::Continue
    );
    assert!(cache::current("team-j/actor-15").is_none());
    assert!(!filter.state.borrow().was_cache_hit);
  }

  #[test]
  fn test_upstream_421_with_body_does_not_replay() {
    let config = Config::default();
    let entry = cache::insert("team-j/actor-16-421".to_string(), "10.244.6.7".to_string(), None, Duration::from_secs(5), DEFAULT_MAX_CACHED_ACTORS);

    let filter = CacheFilter::new_test_filter(config);
    filter.state.borrow_mut().actor_key = Some("team-j/actor-16-421".to_string());
    filter.state.borrow_mut().was_cache_hit = true;
    filter.state.borrow_mut().entry = Some(entry.clone());
    filter.state.borrow_mut().has_request_body = true; // Request has body

    let mut mock = MockEnvoyHttpFilter::default();
    mock
      .expect_get_response_header_value()
      .withf(|key| key == ":status")
      .returning(|_| Some(EnvoyBuffer::new(b"421")));
    mock
      .expect_get_response_header_value()
      .withf(|key| key == STALE_ASSIGNMENT_HEADER)
      .returning(|_| Some(EnvoyBuffer::new(b"true")));
    mock.expect_get_attribute_int().returning(|_| None);

    // 421 with body: evict cache, do not replay!
    let resp_status = filter.on_response_headers(&mut mock, false);
    assert_eq!(
      resp_status,
      envoy_dynamic_module_type_on_http_filter_response_headers_status::Continue
    );
    assert!(cache::current("team-j/actor-16-421").is_none());
    assert!(!filter.state.borrow().was_cache_hit);
  }

  #[test]
  fn test_on_request_headers_tracks_request_body() {
    let config = Config::default();

    // 1. Request with end_of_stream: true (no body)
    let filter = CacheFilter::new_test_filter(config.clone());
    let mut mock = MockEnvoyHttpFilter::default();
    mock.expect_get_filter_state_bytes().returning(|_| None);
    mock
      .expect_get_request_header_values()
      .returning(|_| vec![]);
    filter.on_request_headers(&mut mock, true);
    assert!(!filter.state.borrow().has_request_body);

    // 2. Request with end_of_stream: false, content-length: 100 (has body)
    let filter = CacheFilter::new_test_filter(config.clone());
    let mut mock = MockEnvoyHttpFilter::default();
    mock
      .expect_get_request_header_value()
      .withf(|key| key == "content-length")
      .returning(|_| Some(EnvoyBuffer::new(b"100")));
    mock.expect_get_filter_state_bytes().returning(|_| None);
    mock
      .expect_get_request_header_values()
      .returning(|_| vec![]);
    filter.on_request_headers(&mut mock, false);
    assert!(filter.state.borrow().has_request_body);

    // 3. Request with end_of_stream: false, content-length: 0 (empty body)
    let filter = CacheFilter::new_test_filter(config.clone());
    let mut mock = MockEnvoyHttpFilter::default();
    mock
      .expect_get_request_header_value()
      .withf(|key| key == "content-length")
      .returning(|_| Some(EnvoyBuffer::new(b"0")));
    mock.expect_get_filter_state_bytes().returning(|_| None);
    mock
      .expect_get_request_header_values()
      .returning(|_| vec![]);
    filter.on_request_headers(&mut mock, false);
    assert!(!filter.state.borrow().has_request_body);

    // 4. A GET or HEAD without end_of_stream or content-length may carry a body (a chunked
    // or HTTP/2 GET, or an upgrade), so it counts as having one.
    for method in [b"GET".as_slice(), b"HEAD".as_slice()] {
      let filter = CacheFilter::new_test_filter(config.clone());
      let mut mock = MockEnvoyHttpFilter::default();
      mock
        .expect_get_request_header_value()
        .withf(|key| key == "content-length")
        .returning(|_| None);
      mock
        .expect_get_request_header_value()
        .withf(|key| key == ":method")
        .returning(move |_| Some(EnvoyBuffer::new(method)));
      mock.expect_get_filter_state_bytes().returning(|_| None);
      mock
        .expect_get_request_header_values()
        .returning(|_| vec![]);
      filter.on_request_headers(&mut mock, false);
      assert!(filter.state.borrow().has_request_body);
    }

    // 5. An unparsable content-length counts as a body.
    let filter = CacheFilter::new_test_filter(config);
    let mut mock = MockEnvoyHttpFilter::default();
    mock
      .expect_get_request_header_value()
      .withf(|key| key == "content-length")
      .returning(|_| Some(EnvoyBuffer::new(b"abc")));
    mock.expect_get_filter_state_bytes().returning(|_| None);
    mock
      .expect_get_request_header_values()
      .returning(|_| vec![]);
    filter.on_request_headers(&mut mock, false);
    assert!(filter.state.borrow().has_request_body);
  }

  #[test]
  fn test_ipv6_learning_and_routing() {
    let config = Config::default();
    let filter = CacheFilter::new_test_filter(config.clone());
    filter.state.borrow_mut().learn_key = Some("team-f/actor-6".to_string());
    filter.state.borrow_mut().was_cache_hit = false;

    let mut mock = MockEnvoyHttpFilter::default();
    mock
      .expect_get_response_header_value()
      .returning(|_| Some(EnvoyBuffer::new(b"200")));
    mock.expect_get_attribute_int().returning(|_| None);
    mock
      .expect_get_metadata_string()
      .withf(|source, ns, key| {
        *source == envoy_dynamic_module_type_metadata_source::Dynamic
          && ns == ORIGINAL_DST_NAMESPACE
          && key == ORIGINAL_DST_ADDRESS_KEY
      })
      .returning(|_, _, _| Some(EnvoyBuffer::new(b"[2001:db8::1]:443")));
    mock
      .expect_get_metadata_string()
      .withf(|source, ns, key| {
        *source == envoy_dynamic_module_type_metadata_source::Dynamic
          && ns == ORIGINAL_DST_NAMESPACE
          && key == WORKER_SPIFFE_ID_KEY
      })
      .returning(|_, _, _| None);

    let resp_status = filter.on_response_headers(&mut mock, false);
    assert_eq!(
      resp_status,
      envoy_dynamic_module_type_on_http_filter_response_headers_status::Continue
    );

    let entry = cache::current("team-f/actor-6").expect("entry should be cached");
    assert_eq!(entry.worker_ip, "2001:db8::1");
    assert_eq!(entry.worker_spiffe_id, None);
    drop(entry);

    let actor = ActorRef {
      atespace: "team-f".to_string(),
      name: "actor-6".to_string(),
      target_port: 8080,
    };
    let mut route_mock = MockEnvoyHttpFilter::default();
    route_mock
      .expect_set_dynamic_metadata_string()
      .withf(|ns, key, val| {
        ns == ORIGINAL_DST_NAMESPACE
          && key == ORIGINAL_DST_ADDRESS_KEY
          && val == "[2001:db8::1]:443"
      })
      .returning(|_, _, _| ());
    route_mock
      .expect_set_dynamic_metadata_string()
      .withf(|ns, key, val| {
        ns == ORIGINAL_DST_NAMESPACE && key == ORIGINAL_DST_PORT_KEY && val == "8080"
      })
      .returning(|_, _, _| ());
    route_mock
      .expect_set_request_header()
      .withf(|key, val| key == "x-ate-target-port" && val == b"8080")
      .returning(|_, _| true);
    route_mock
      .expect_set_request_header()
      .withf(|key, val| key == TARGET_ACTOR_HEADER && val == b"team-f/actor-6")
      .returning(|_, _| true);

    config.route_to(&mut route_mock, &actor, "2001:db8::1", None);
  }

  #[test]
  fn test_grpc_status_14_on_cache_miss_in_headers_does_not_learn() {
    let config = Config::default();
    let filter = CacheFilter::new_test_filter(config);
    filter.state.borrow_mut().learn_key = Some("team-grpc/actor-miss-h".to_string());
    filter.state.borrow_mut().actor_key = Some("team-grpc/actor-miss-h".to_string());
    filter.state.borrow_mut().was_cache_hit = false;

    let mut mock = MockEnvoyHttpFilter::default();
    mock
      .expect_get_response_header_value()
      .withf(|key| key == ":status")
      .returning(|_| Some(EnvoyBuffer::new(b"200")));
    mock
      .expect_get_response_header_value()
      .withf(|key| key == GRPC_STATUS_HEADER)
      .returning(|_| Some(EnvoyBuffer::new(b"14")));
    mock.expect_get_attribute_int().returning(|_| None);

    let resp_status = filter.on_response_headers(&mut mock, false);
    assert_eq!(
      resp_status,
      envoy_dynamic_module_type_on_http_filter_response_headers_status::Continue
    );
    // Entry must NOT have been inserted into cache
    assert!(cache::current("team-grpc/actor-miss-h").is_none());
  }

  #[test]
  fn test_grpc_status_14_on_cache_miss_in_trailers_removes_learned_binding() {
    let config = Config::default();
    let filter = CacheFilter::new_test_filter(config);
    filter.state.borrow_mut().learn_key = Some("team-grpc/actor-miss-t".to_string());
    filter.state.borrow_mut().actor_key = Some("team-grpc/actor-miss-t".to_string());
    filter.state.borrow_mut().was_cache_hit = false;

    let metadata_local = b"10.244.6.7:443";
    let mut mock = MockEnvoyHttpFilter::default();
    mock
      .expect_get_response_header_value()
      .withf(|key| key == ":status")
      .returning(|_| Some(EnvoyBuffer::new(b"200")));
    mock
      .expect_get_response_header_value()
      .withf(|key| key == GRPC_STATUS_HEADER)
      .returning(|_| None);
    mock.expect_get_attribute_int().returning(|_| None);
    mock
      .expect_get_metadata_string()
      .withf(|src, ns, key| {
        *src == envoy_dynamic_module_type_metadata_source::Dynamic
          && ns == ORIGINAL_DST_NAMESPACE
          && key == ORIGINAL_DST_ADDRESS_KEY
      })
      .returning(move |_, _, _| Some(EnvoyBuffer::new(metadata_local)));
    mock
      .expect_get_metadata_string()
      .withf(|src, ns, key| {
        *src == envoy_dynamic_module_type_metadata_source::Dynamic
          && ns == ORIGINAL_DST_NAMESPACE
          && key == WORKER_SPIFFE_ID_KEY
      })
      .returning(|_, _, _| None);

    // On headers, learning succeeds
    let resp_status = filter.on_response_headers(&mut mock, false);
    assert_eq!(
      resp_status,
      envoy_dynamic_module_type_on_http_filter_response_headers_status::Continue
    );
    assert!(cache::current("team-grpc/actor-miss-t").is_some());

    // When trailers arrive with grpc-status: 14, the failed binding is removed
    mock
      .expect_get_response_trailer_value()
      .withf(|key| key == GRPC_STATUS_HEADER)
      .returning(|_| Some(EnvoyBuffer::new(b"14")));

    let trailer_status = filter.on_response_trailers(&mut mock);
    assert_eq!(
      trailer_status,
      envoy_dynamic_module_type_on_http_filter_response_trailers_status::Continue
    );
    assert!(cache::current("team-grpc/actor-miss-t").is_none());
  }

  // Body caching. These tests share a filter with body caching enabled and a mock
  // request that records the counters the filter increments.

  use envoy_dynamic_module_type_on_http_filter_request_body_status as BodyStatus;
  use envoy_dynamic_module_type_on_http_filter_request_headers_status as HeadersStatus;
  use envoy_dynamic_module_type_on_http_filter_response_headers_status as ResponseStatus;

  type Headers = &'static [(&'static str, &'static str)];

  const POST: Headers = &[(":method", "POST")];
  const UC_DETAILS: &[u8] = b"upstream_reset_before_response_started{connection_termination}";

  /// Counter names, indexed by the IDs `body_filter` gives the counters.
  const COUNTERS: [&str; 9] = [
    "hit",
    "miss",
    "miss_invalidated_while_buffering",
    "bypass",
    "bypass_body_too_large",
    "bypass_body_timeout",
    "bypass_request_trailers",
    "eviction",
    "replay",
  ];

  thread_local! {
    static COUNTED: RefCell<Vec<&'static str>> = RefCell::default();
  }

  /// Returns the counters incremented on this thread since the last call.
  fn counted() -> Vec<&'static str> {
    COUNTED.take()
  }

  /// Returns a filter that buffers bodies of up to 4096 bytes.
  fn body_filter() -> CacheFilter {
    let mut filter = CacheFilter::new_test_filter(Config {
      max_cached_body_bytes: 4096,
      ..Config::default()
    });
    let [hit, miss, invalidated, bypass, too_large, timeout, trailers, eviction, replay] =
      std::array::from_fn(|id| Some(EnvoyCounterId(id)));
    filter.cache_hit = hit;
    filter.cache_miss = miss;
    filter.cache_miss_invalidated_while_buffering = invalidated;
    filter.cache_bypass = bypass;
    filter.cache_bypass_body_too_large = too_large;
    filter.cache_bypass_body_timeout = timeout;
    filter.cache_bypass_request_trailers = trailers;
    filter.cache_eviction = eviction;
    filter.cache_replay = replay;
    // The timer never fires: tests call `on_scheduled` themselves.
    let timer = BodyTimer::new(Duration::from_secs(3600));
    filter.state.borrow_mut().body_timer = Some(Arc::new(timer));
    filter
  }

  fn bind(key: &str, ip: &str, ttl: Duration) -> Rc<Entry> {
    cache::insert(key.to_string(), ip.to_string(), None, ttl, DEFAULT_MAX_CACHED_ACTORS)
  }

  fn header(headers: Headers, name: &str) -> Option<EnvoyBuffer<'static>> {
    let (_, value) = headers.iter().find(|(n, _)| *n == name)?;
    Some(EnvoyBuffer::new(value.as_bytes()))
  }

  /// Mocks a request for the actor `key` with `headers`, and with the replay guard header
  /// `guard` if set, which the filter must remove.
  fn mock_request(
    key: &'static str,
    headers: Headers,
    guard: Option<&'static str>,
  ) -> MockEnvoyHttpFilter {
    let mut mock = MockEnvoyHttpFilter::default();
    mock
      .expect_get_filter_state_bytes()
      .withf(|k| k == TARGET_ACTOR_FILTER_STATE_KEY)
      .returning(move |_| Some(EnvoyBuffer::new(key.as_bytes())));
    mock
      .expect_get_filter_state_bytes()
      .returning(|_| None);
    mock
      .expect_get_request_header_values()
      .withf(|k| k == REPLAY_GUARD_HEADER)
      .returning(move |_| guard.iter().map(|g| EnvoyBuffer::new(g.as_bytes())).collect());
    mock
      .expect_remove_request_header()
      .withf(|k| k == REPLAY_GUARD_HEADER)
      .times(usize::from(guard.is_some()))
      .returning(|_| true);
    mock
      .expect_get_request_header_value()
      .returning(move |k| header(headers, k));
    mock.expect_increment_counter().returning(|id, _| {
      COUNTED.with_borrow_mut(|counted| counted.push(COUNTERS[id.0]));
      Ok(())
    });
    mock
  }

  fn mock_response(mock: &mut MockEnvoyHttpFilter, headers: Headers, flags: i64) {
    mock
      .expect_get_response_header_value()
      .returning(move |k| header(headers, k));
    mock.expect_get_attribute_int().returning(move |_| Some(flags));
  }

  /// Expects one cache hit for `key`, routed to `addr` on the cached route.
  fn expect_cache_hit(mock: &mut MockEnvoyHttpFilter, key: &'static str, addr: &'static str) {
    for metadata in [
      (ORIGINAL_DST_NAMESPACE, ORIGINAL_DST_ADDRESS_KEY, addr),
      (ORIGINAL_DST_NAMESPACE, ORIGINAL_DST_PORT_KEY, "80"),
      (CACHE_HIT_METADATA_NAMESPACE, CACHE_HIT_METADATA_KEY, CACHE_HIT_METADATA_VALUE),
    ] {
      mock
        .expect_set_dynamic_metadata_string()
        .withf(move |ns, k, v| (ns, k, v) == metadata)
        .times(1)
        .returning(|_, _, _| ());
    }
    for (name, value) in [("x-ate-target-port", "80"), (TARGET_ACTOR_HEADER, key)] {
      mock
        .expect_set_request_header()
        .withf(move |k, v| k == name && v == value.as_bytes())
        .times(1)
        .returning(|_, _| true);
    }
    mock.expect_clear_route_cache().times(1).returning(|| ());
  }

  /// Expects the filter to recreate the stream for the actor `key`.
  fn expect_replay(mock: &mut MockEnvoyHttpFilter, key: &'static str) {
    mock
      .expect_set_request_header()
      .withf(move |k, v| k == TARGET_ACTOR_HEADER && v == key.as_bytes())
      .times(1)
      .returning(|_, _| true);
    expect_replay_guard(mock);
    mock.expect_recreate_stream().times(1).returning(|_| true);
  }

  /// Sends the request headers and checks that the filter holds the request for its body,
  /// with the body timeout scheduled.
  fn start_buffering(filter: &CacheFilter, mock: &mut MockEnvoyHttpFilter) {
    mock
      .expect_new_scheduler()
      .times(1)
      .returning(|| Box::new(MockEnvoyHttpFilterScheduler::new()));
    assert_eq!(filter.on_request_headers(mock, false), HeadersStatus::StopIteration);
    let state = filter.state.borrow();
    assert!(state.buffering.is_some() && state.has_request_body && !state.was_cache_hit);
  }

  /// Sends a body chunk of `received` bytes after `buffered` bytes.
  fn send_body(
    filter: &CacheFilter,
    mock: &mut MockEnvoyHttpFilter,
    (buffered, received): (usize, usize),
    end_of_stream: bool,
  ) -> BodyStatus {
    mock
      .expect_get_buffered_request_body_size()
      .times(1)
      .returning(move || buffered);
    mock
      .expect_get_received_request_body_size()
      .times(1)
      .returning(move || received);
    filter.on_request_body(mock, end_of_stream)
  }

  /// Checks that the filter left the request to ext_proc and learns from its response.
  fn assert_left_to_ext_proc(filter: &CacheFilter, key: &str) {
    let state = filter.state.borrow();
    assert!(state.buffering.is_none() && !state.was_cache_hit && !state.body_buffered);
    assert_eq!(state.learn_key.as_deref(), Some(key));
  }

  #[test]
  fn test_buffered_body_hits_cache_and_replays_on_421() {
    const SPIFFE: &str = "spiffe://cluster.local/ns/default/sa/worker-1";
    let (key, filter) = ("team-g/actor-grpc", body_filter());
    cache::insert(
      key.to_string(),
      "10.244.4.10".to_string(),
      Some(SPIFFE.to_string()),
      Duration::from_secs(5),
      DEFAULT_MAX_CACHED_ACTORS,
    );
    let mut mock = mock_request(key, POST, None);
    start_buffering(&filter, &mut mock);
    assert!(filter.state.borrow().body_timer.is_none(), "the filter must release the timer");

    mock
      .expect_set_dynamic_metadata_string()
      .withf(|ns, k, v| (ns, k, v) == (ORIGINAL_DST_NAMESPACE, WORKER_SPIFFE_ID_KEY, SPIFFE))
      .times(1)
      .returning(|_, _, _| ());
    expect_cache_hit(&mut mock, key, "10.244.4.10:443");
    assert_eq!(send_body(&filter, &mut mock, (0, 128), true), BodyStatus::Continue);
    assert_eq!(counted(), ["hit"]);
    {
      let state = filter.state.borrow();
      assert!(state.was_cache_hit && state.body_buffered && state.buffering.is_none());
    }

    mock_response(&mut mock, &[(":status", "421"), (STALE_ASSIGNMENT_HEADER, "true")], 0);
    expect_replay(&mut mock, key);
    assert_eq!(filter.on_response_headers(&mut mock, false), ResponseStatus::StopIteration);
    assert_eq!(counted(), ["eviction", "replay"]);
    assert!(cache::current(key).is_none());
  }

  #[test]
  fn test_body_within_content_length_cap_buffers_chunks() {
    let (key, filter) = ("team-g/actor-cl-ok", body_filter());
    bind(key, "10.244.4.11", Duration::from_secs(5));
    let mut mock = mock_request(key, &[(":method", "POST"), ("content-length", "4096")], None);
    start_buffering(&filter, &mut mock);

    assert_eq!(
      send_body(&filter, &mut mock, (0, 2048), false),
      BodyStatus::StopIterationAndWatermark
    );
    // The last chunk brings the body to exactly the cap.
    expect_cache_hit(&mut mock, key, "10.244.4.11:443");
    assert_eq!(send_body(&filter, &mut mock, (2048, 2048), true), BodyStatus::Continue);
    assert!(filter.state.borrow().body_buffered);
    assert_eq!(counted(), ["hit"]);
  }

  #[test]
  fn test_unbufferable_request_bypasses_immediately() {
    let cases: [(Headers, &[&str]); 6] = [
      (
        &[(":method", "POST"), ("content-length", "4097")],
        &["bypass", "bypass_body_too_large"],
      ),
      (&[(":method", "POST"), ("content-length", "abc")], &["bypass"]),
      (&[(":method", "GET"), ("upgrade", "websocket")], &["bypass"]),
      (&[(":method", "CONNECT"), (":authority", "example.com:8080")], &["bypass"]),
      // Without a body too.
      (
        &[(":method", "GET"), ("upgrade", "websocket"), ("content-length", "0")],
        &["bypass"],
      ),
      (
        &[(":method", "CONNECT"), (":authority", "example.com:8080"), ("content-length", "0")],
        &["bypass"],
      ),
    ];
    let key = "team-g/actor-bypass";
    bind(key, "10.244.4.12", Duration::from_secs(5));
    for (headers, counters) in cases {
      let filter = body_filter();
      // The mock has no scheduler and no route setters: a hit would fail the test.
      let mut mock = mock_request(key, headers, None);
      assert_eq!(filter.on_request_headers(&mut mock, false), HeadersStatus::Continue);
      assert_left_to_ext_proc(&filter, key);
      assert_eq!(counted(), counters);
    }
  }

  #[test]
  fn test_body_caching_off_bypasses_every_body() {
    let key = "team-g/actor-off";
    bind(key, "10.244.4.22", Duration::from_secs(5));
    let cases: [Headers; 2] = [POST, &[(":method", "POST"), ("content-length", "12")]];
    for headers in cases {
      let mut filter = body_filter();
      filter.config.max_cached_body_bytes = 0;
      let mut mock = mock_request(key, headers, None);
      assert_eq!(filter.on_request_headers(&mut mock, false), HeadersStatus::Continue);
      assert_left_to_ext_proc(&filter, key);
      assert_eq!(counted(), ["bypass"]);
    }
  }

  #[test]
  fn test_miss_is_not_held() {
    const IP: &str = "10.244.4.21";
    // (binding has expired, request has no body, counters)
    let cases: [(bool, bool, &[&str]); 4] = [
      (false, true, &["miss"]),
      (false, false, &["miss"]),
      (true, true, &["eviction", "miss"]),
      (true, false, &["eviction", "miss"]),
    ];
    for (expired, end_of_stream, counters) in cases {
      let (key, filter) = ("team-g/actor-miss", body_filter());
      if expired {
        bind(key, IP, Duration::ZERO);
      }
      // The mock has no scheduler and no route setters: a hit would fail the test.
      let mut mock = mock_request(key, POST, None);
      assert_eq!(
        filter.on_request_headers(&mut mock, end_of_stream),
        HeadersStatus::Continue
      );
      assert_left_to_ext_proc(&filter, key);
      assert_eq!(counted(), counters);
      assert!(cache::current(key).is_none());
    }
  }

  #[test]
  fn test_body_over_cap_mid_stream_aborts_to_ext_proc() {
    let (key, filter) = ("team-g/actor-overflow", body_filter());
    bind(key, "10.244.4.13", Duration::from_secs(5));
    let mut mock = mock_request(key, POST, None);
    start_buffering(&filter, &mut mock);

    assert_eq!(
      send_body(&filter, &mut mock, (0, 3000), false),
      BodyStatus::StopIterationAndWatermark
    );
    assert_eq!(send_body(&filter, &mut mock, (3000, 2000), false), BodyStatus::Continue);
    assert_left_to_ext_proc(&filter, key);
    assert_eq!(counted(), ["bypass", "bypass_body_too_large"]);

    // Later chunks pass through without the filter reading their size.
    assert_eq!(filter.on_request_body(&mut mock, true), BodyStatus::Continue);
  }

  #[test]
  fn test_body_timeout_continues_to_ext_proc() {
    // The body is slow to end whether or not its length is known.
    let cases: [Headers; 2] = [POST, &[(":method", "POST"), ("content-length", "100")]];
    for headers in cases {
      let (key, filter) = ("team-g/actor-timeout", body_filter());
      bind(key, "10.244.4.14", Duration::from_secs(5));
      let mut mock = mock_request(key, headers, None);
      start_buffering(&filter, &mut mock);

      mock.expect_continue_decoding().times(1).returning(|| ());
      filter.on_scheduled(&mut mock, BODY_TIMEOUT_EVENT_ID);
      assert_left_to_ext_proc(&filter, key);
      assert_eq!(counted(), ["bypass", "bypass_body_timeout"]);

      // A second wakeup does nothing.
      filter.on_scheduled(&mut mock, BODY_TIMEOUT_EVENT_ID);
      assert!(counted().is_empty());
    }
  }

  #[test]
  fn test_stream_complete_while_buffering_ignores_late_timeout() {
    let (key, filter) = ("team-g/actor-reset", body_filter());
    bind(key, "10.244.4.20", Duration::from_secs(5));
    let mut mock = mock_request(key, POST, None);
    start_buffering(&filter, &mut mock);

    filter.on_stream_complete(&mut mock);
    // The mock doesn't expect continue_decoding.
    filter.on_scheduled(&mut mock, BODY_TIMEOUT_EVENT_ID);
    assert!(counted().is_empty());
  }

  #[test]
  fn test_request_trailers_abort_buffering_to_ext_proc() {
    let (key, filter) = ("team-g/actor-trailers", body_filter());
    bind(key, "10.244.4.15", Duration::from_secs(5));
    let mut mock = mock_request(key, POST, None);
    start_buffering(&filter, &mut mock);

    assert_eq!(
      filter.on_request_trailers(&mut mock),
      envoy_dynamic_module_type_on_http_filter_request_trailers_status::Continue
    );
    assert_left_to_ext_proc(&filter, key);
    assert_eq!(counted(), ["bypass", "bypass_request_trailers"]);
  }

  #[test]
  fn test_binding_lost_while_buffering_falls_back_to_miss() {
    const IP: &str = "10.244.4.16";
    let cases: [(fn(&str), &[&str]); 2] = [
      // tunnel_watcher invalidates the binding.
      (
        |key| assert_eq!(cache::mark_stale(key, IP), 1),
        &["miss", "miss_invalidated_while_buffering"],
      ),
      // The binding is replaced by one that has expired.
      (
        |key| drop(bind(key, IP, Duration::ZERO)),
        &["eviction", "miss", "miss_invalidated_while_buffering"],
      ),
    ];
    for (lose_binding, counters) in cases {
      let (key, filter) = ("team-g/actor-invalidated", body_filter());
      bind(key, IP, Duration::from_secs(5));
      let mut mock = mock_request(key, POST, None);
      start_buffering(&filter, &mut mock);

      lose_binding(key);
      assert_eq!(send_body(&filter, &mut mock, (0, 64), true), BodyStatus::Continue);
      assert_left_to_ext_proc(&filter, key);
      assert_eq!(counted(), counters);
    }
  }

  #[test]
  fn test_replayed_stream_skips_relearned_binding() {
    let key = "team-g/actor-replay-guard";
    bind(key, "10.244.4.18", Duration::from_secs(5));
    // With and without a body.
    for end_of_stream in [false, true] {
      let filter = body_filter();
      let mut mock = mock_request(key, POST, Some("test-replay-token"));
      assert_eq!(
        filter.on_request_headers(&mut mock, end_of_stream),
        HeadersStatus::Continue
      );
      assert_left_to_ext_proc(&filter, key);
      assert_eq!(counted(), ["miss"]);
    }
  }

  #[test]
  fn test_forged_replay_guard_is_removed_and_request_hits_cache() {
    let (key, filter) = ("team-g/actor-forged-guard", body_filter());
    bind(key, "10.244.4.19", Duration::from_secs(5));
    let mut mock = mock_request(key, &[(":method", "GET")], Some("forged-by-client"));
    expect_cache_hit(&mut mock, key, "10.244.4.19:443");
    assert_eq!(filter.on_request_headers(&mut mock, true), HeadersStatus::Continue);
    assert!(filter.state.borrow().was_cache_hit);
    assert!(!filter.state.borrow().body_buffered);
    assert_eq!(counted(), ["hit"]);
  }

  #[test]
  fn test_buffered_body_replays_only_if_request_did_not_reach_actor() {
    const HTTP_503: Headers = &[(":status", "503")];
    // Envoy sends its own 503 to a gRPC client as a 200 with grpc-status 14.
    const GRPC_503: Headers = &[(":status", "200"), (GRPC_STATUS_HEADER, "14")];
    let (key, ip) = ("team-k/actor-buffered", "10.244.7.11");
    // (response, response flags, entry is stale, entry is spoiled, replayed)
    let cases = [
      (HTTP_503, RESPONSE_FLAG_UC, true, false, true),
      (HTTP_503, RESPONSE_FLAG_UC, true, true, false),
      (GRPC_503, RESPONSE_FLAG_UF, false, false, true),
      (GRPC_503, RESPONSE_FLAG_UC, true, false, true),
      (GRPC_503, RESPONSE_FLAG_UC, true, true, false),
      // The actor's own gRPC UNAVAILABLE.
      (GRPC_503, 0, false, false, false),
    ];
    for (i, (response, flags, stale, spoiled, replayed)) in cases.into_iter().enumerate() {
      let (filter, _entry) = hit_with_503(key, ip);
      filter.state.borrow_mut().has_request_body = true;
      filter.state.borrow_mut().body_buffered = true;
      if stale {
        cache::mark_stale(key, ip);
      }
      if spoiled {
        cache::mark_spoiled(key, ip, true);
      }

      let mut mock = MockEnvoyHttpFilter::default();
      mock_response(&mut mock, response, flags);
      expect_code_details(&mut mock, UC_DETAILS);
      let want = if replayed {
        expect_replay(&mut mock, key);
        ResponseStatus::StopIteration
      } else {
        ResponseStatus::Continue
      };
      assert_eq!(filter.on_response_headers(&mut mock, false), want, "case {i}");
      assert!(cache::current(key).is_none(), "case {i}");
    }
  }

  #[test]
  fn test_cache_hit_awaits_response_until_headers_or_end_of_stream() {
    let key = "team-g/actor-awaiting";
    let entry = bind(key, "10.244.7.30", Duration::from_secs(5));
    let hit = || {
      let filter = body_filter();
      let mut mock = mock_request(key, &[(":method", "GET")], None);
      expect_cache_hit(&mut mock, key, "10.244.7.30:443");
      filter.on_request_headers(&mut mock, true);
      (filter, mock)
    };

    let (first, mut first_mock) = hit();
    let (second, mut second_mock) = hit();
    assert!(entry.has_awaiting_response());

    // The first request is still waiting after the others end without a response.
    second.on_stream_complete(&mut second_mock);
    drop(hit());
    assert!(entry.has_awaiting_response());

    mock_response(&mut first_mock, &[(":status", "200")], 0);
    first.on_response_headers(&mut first_mock, false);
    assert!(!entry.has_awaiting_response());
  }
}
