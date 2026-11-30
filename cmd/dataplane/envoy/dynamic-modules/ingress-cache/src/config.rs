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

//! Configuration types for the ingress-cache HTTP filter.

use std::cell::RefCell;
use std::sync::Arc;

use envoy_proxy_dynamic_modules_rust_sdk::{
  EnvoyCounterId, EnvoyHttpFilter, HttpFilter, HttpFilterConfig,
};
use serde::{Deserialize, de::Error as _};

use crate::filter::{CacheFilter, CacheFilterState};
use crate::timer::BodyTimer;

/// Default TTL in seconds for cached actor -> worker bindings.
pub const DEFAULT_CACHE_TTL_SECONDS: u64 = 5;

/// Default port `atunnel` listens on at the worker.
pub const DEFAULT_ATUNNEL_PORT: u16 = 443;

/// Default request header carrying the actor's target port to `atunnel`.
pub const DEFAULT_TARGET_PORT_HEADER: &str = "x-ate-target-port";

/// Default for the most actors each Envoy worker thread's cache binds.
pub const DEFAULT_MAX_CACHED_ACTORS: usize = 10_000;

/// The largest `max_cached_body_bytes`, Envoy's default
/// `per_connection_buffer_limit_bytes`. The body is buffered before the cached
/// route's `request_body_buffer_limit` applies, and Envoy stops reading a body
/// at that limit, so a larger one would never be buffered whole.
pub const MAX_CACHED_BODY_BYTES: usize = 1 << 20;

/// Default time in milliseconds a cache hit waits for its request body.
pub const DEFAULT_BODY_BUFFER_TIMEOUT_MS: u64 = 10;

/// Filter configuration supplied as JSON in the Envoy HTTP filter config.
#[derive(Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(default)]
pub struct Config {
  /// How long an actor -> worker binding may be served from cache.
  pub cache_ttl_seconds: u64,
  /// The port `atunnel` listens on at the worker.
  pub atunnel_port: u16,
  /// Header carrying the actor's target port to `atunnel`.
  pub target_port_header: String,
  /// The most actors cached per Envoy worker thread. Each thread has its own cache.
  pub max_cached_actors: usize,
  /// The largest request body buffered so that a stale cache hit can be
  /// replayed. With the default of 0, requests with a body skip the cache.
  pub max_cached_body_bytes: usize,
  /// How long a cache hit waits for its request body before it goes through
  /// `ext_proc` instead.
  pub body_buffer_timeout_ms: u64,
}

impl Default for Config {
  fn default() -> Self {
    Self {
      cache_ttl_seconds: DEFAULT_CACHE_TTL_SECONDS,
      atunnel_port: DEFAULT_ATUNNEL_PORT,
      target_port_header: DEFAULT_TARGET_PORT_HEADER.to_string(),
      max_cached_actors: DEFAULT_MAX_CACHED_ACTORS,
      max_cached_body_bytes: 0,
      body_buffer_timeout_ms: DEFAULT_BODY_BUFFER_TIMEOUT_MS,
    }
  }
}

impl Config {
  /// Parses and validates filter configuration from raw JSON bytes, returning
  /// defaults when the slice is empty or whitespace-only.
  pub fn from_config(filter_config: &[u8]) -> Result<Self, serde_json::Error> {
    let raw = std::str::from_utf8(filter_config).unwrap_or("");
    let json_str = if raw.trim().is_empty() { "{}" } else { raw };
    let config: Self = serde_json::from_str(json_str)?;
    if config.max_cached_body_bytes > MAX_CACHED_BODY_BYTES {
      return Err(serde_json::Error::custom(format!(
        "max_cached_body_bytes must be at most {MAX_CACHED_BODY_BYTES}, got {}",
        config.max_cached_body_bytes
      )));
    }
    if config.max_cached_body_bytes > 0 && config.body_buffer_timeout_ms == 0 {
      return Err(serde_json::Error::custom(
        "body_buffer_timeout_ms must be at least 1 when max_cached_body_bytes is set",
      ));
    }
    Ok(config)
  }
}

/// Per-filter-chain configuration pairing parsed [`Config`] settings with
/// Envoy counter IDs registered at config creation time.
pub struct FilterConfig {
  pub settings: Config,
  pub cache_hit: Option<EnvoyCounterId>,
  pub cache_miss: Option<EnvoyCounterId>,
  pub cache_miss_invalidated_while_buffering: Option<EnvoyCounterId>,
  pub cache_bypass: Option<EnvoyCounterId>,
  pub cache_bypass_body_too_large: Option<EnvoyCounterId>,
  pub cache_bypass_body_timeout: Option<EnvoyCounterId>,
  pub cache_bypass_request_trailers: Option<EnvoyCounterId>,
  pub cache_eviction: Option<EnvoyCounterId>,
  pub cache_replay: Option<EnvoyCounterId>,
  pub replay_token: Arc<str>,
  /// Set when body caching is enabled.
  pub body_timer: Option<Arc<BodyTimer>>,
}

impl<EHF: EnvoyHttpFilter> HttpFilterConfig<EHF> for FilterConfig {
  fn new_http_filter(&self, _envoy: &mut EHF) -> Box<dyn HttpFilter<EHF>> {
    Box::new(CacheFilter {
      config: self.settings.clone(),
      cache_hit: self.cache_hit,
      cache_miss: self.cache_miss,
      cache_miss_invalidated_while_buffering: self.cache_miss_invalidated_while_buffering,
      cache_bypass: self.cache_bypass,
      cache_bypass_body_too_large: self.cache_bypass_body_too_large,
      cache_bypass_body_timeout: self.cache_bypass_body_timeout,
      cache_bypass_request_trailers: self.cache_bypass_request_trailers,
      cache_eviction: self.cache_eviction,
      cache_replay: self.cache_replay,
      replay_token: Arc::clone(&self.replay_token),
      state: RefCell::new(CacheFilterState {
        body_timer: self.body_timer.clone(),
        ..CacheFilterState::default()
      }),
    })
  }
}

// ==========================================
// Tests
// ==========================================

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn test_config_defaults_and_overrides() {
    assert_eq!(Config::from_config(b"").unwrap(), Config::default());
    assert_eq!(Config::from_config(b"  ").unwrap(), Config::default());
    assert_eq!(Config::from_config(b"{}").unwrap(), Config::default());

    let custom = Config::from_config(
      br#"{"cache_ttl_seconds": 10, "atunnel_port": 8443, "target_port_header": "x-custom-port", "max_cached_actors": 500, "max_cached_body_bytes": 16384, "body_buffer_timeout_ms": 25}"#,
    )
    .unwrap();
    assert_eq!(
      custom,
      Config {
        cache_ttl_seconds: 10,
        atunnel_port: 8443,
        target_port_header: "x-custom-port".to_string(),
        max_cached_actors: 500,
        max_cached_body_bytes: 16384,
        body_buffer_timeout_ms: 25,
      }
    );

    assert!(Config::from_config(b"not-json").is_err());
    let at_limit = Config::from_config(br#"{"max_cached_body_bytes": 1048576}"#).unwrap();
    assert_eq!(at_limit.body_buffer_timeout_ms, DEFAULT_BODY_BUFFER_TIMEOUT_MS);
    assert!(Config::from_config(br#"{"max_cached_body_bytes": 1048577}"#).is_err());
    assert!(
      Config::from_config(br#"{"max_cached_body_bytes": 1, "body_buffer_timeout_ms": 0}"#).is_err()
    );
    assert!(Config::from_config(br#"{"body_buffer_timeout_ms": 0}"#).is_ok());
  }
}
