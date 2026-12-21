# Envoy Substrate Egress Policy Implementation

This Envoy dynamic module stores and evaluates compiled Substrate egress policies across Envoy filters to reduce memory use and avoid unnecessary `ext_proc` callouts.

Policies are content-deduplicated by 64-bit [Rapidhash](https://docs.rs/rapidhash/latest/rapidhash/) in a worker-thread-local store (`GLOBAL_EGRESS_POLICY_STORE`) and indexed by authenticated actor identity (`dev.ate.actor.identity`). Each policy entry stores all compiled rules across `http`, `https`, and `tls_passthrough` (ranked most specific first, with ports and `has_effects`).

At present, `envoy_substrate_egress_pep` enforces effect-free `https` rules locally on `egress_tls_mitm` when the actor's cached policy is within `cache_ttl`, configured in `filter_config` in `manifests/ate-install/atenet-egress.yaml` (default `5s`, patched by `ate-setup --egress-pep-cache-ttl`). When a cached policy expires or misses, or when a request falls through for `has_effects`, `Upgrade`, or SNI/`:authority` mismatch, the request invokes `ext_proc` and `envoy_substrate_egress_policy_store` refreshes `by_actor[actor_id]`. Because `ext_proc` caches actor policies in Go (default `10s`, `--egress-policy-cache-ttl`), staleness on `egress_tls_mitm` is bounded by `go_ttl + cache_ttl`.

## Details

### Outer CONNECT filter chain

1. `set_filter_state` records `dev.ate.actor.identity` and `dev.ate.connect.authority` (`IP:port`, or `name:port` for a name atunnel correlated).
2. `ext_proc` authenticates the actor and emits full policy JSON in `dev.ate.policy.egress:policy_json` and dialed port in `dev.ate.egress:dialed_port`.
3. `envoy_substrate_egress_policy_store` parses the policy JSON, computes its Rapidhash, interns the `Rc<EgressPolicy>` in `policies`, upserts `by_actor[actor_id]` with `Instant::now()`, holds a stream `Rc<EgressPolicy>` for the CONNECT lifetime, and writes the hash to `dev.ate.policy.egress.hash.not_shared`.
4. `set_filter_state` shares `envoy.upstream.dynamic_port` and `dev.ate.policy.egress.hash` with `mitm_listener`.

### Inner listener filter (`mitm_listener`)

1. Reads `dev.ate.policy.egress.hash` and the dialed port from `dev.ate.connect.authority`.
2. Looks up the pinned `Rc<EgressPolicy>` by hash in `GLOBAL_EGRESS_POLICY_STORE`.
3. Matches TLS SNI and dialed port against `https` and `tls_passthrough` rules and selects `mitm`, `passthrough`, `cleartext`, or `denied`.

### Inner HTTP MITM filter chain (`egress_tls_mitm`)

1. `envoy_substrate_egress_pep` looks up the actor's latest policy via `dev.ate.actor.identity` in `GLOBAL_EGRESS_POLICY_STORE` and checks `age <= cache_ttl`.
2. If fresh:
   - Nested `CONNECT` requests return `403`.
   - `Upgrade` requests, SNI/`:authority` mismatches, missing dialed port, unmatched rules, and rules with `has_effects` defer to `ext_proc`.
   - Effect-free matching `https` rules set `dev.ate.policy.egress.skip_callout = true`, populate `dev.ate.egress:{dial, host}`, clear the route cache, and increment `ate_egress.allowed`.
3. Every allowed `ext_proc` callout on `egress_tls_mitm` (whether caused by a cache miss or by a deferred fresh hit) runs the composite `envoy_substrate_egress_policy_store` filter, which refreshes `by_actor[actor_id]` (or removes it on parse error or hash collision).

## Policy Lifetime and Bounds

* `policies` holds unique `Rc<EgressPolicy>` instances keyed by Rapidhash. An entry stays alive while any CONNECT stream or `by_actor` entry holds an `Rc` and is reclaimed via `remove_if_unused` when `Rc::strong_count == 1` (adjusted on `upsert_actor` replacement/eviction, `remove_actor`, and `on_stream_complete`).
* `by_actor` is bounded per worker thread by `DEFAULT_MAX_CACHED_ACTORS` (10,000) using FIFO eviction with monotonic sequence numbers.

## Envoy stats

The HTTP filter (`envoy_substrate_egress_policy_store`) defines the following
metrics:

| Metric | Type | Description |
|---|---|---|
| `ate_egress.policy_store_size` | Gauge | Current number of unique `EgressPolicy` entries stored in the worker thread's local store (summed across workers by Envoy). |
| `ate_egress.parse_errors` | Counter | Number of times `EgressPolicy::new_from_metadata` returned `None` due to missing or malformed policy metadata. |
| `ate_egress.policy_shared` | Counter | Number of times a policy intern call reused an `EgressPolicy` already present in the worker thread's local store. |
| `ate_egress.policy_updated` | Counter | Number of times an actor's cached policy was replaced with a different policy hash. |

The policy enforcement HTTP filter (`envoy_substrate_egress_pep`) defines the following
metrics:

| Metric | Type | Description |
|---|---|---|
| `ate_egress.cache_hit` | Counter | Number of requests that found a fresh cached policy. |
| `ate_egress.cache_miss` | Counter | Number of requests whose cached policy was missing or stale. |
| `ate_egress.allowed` | Counter | Number of requests allowed locally by Envoy (skipping `ext_proc`). |
| `ate_egress.rejected` | Counter | Number of requests rejected locally by Envoy (nested `CONNECT`). |
| `ate_egress.has_effects` | Counter | Number of requests matching a rule with effects, deferred to `ext_proc`. |
