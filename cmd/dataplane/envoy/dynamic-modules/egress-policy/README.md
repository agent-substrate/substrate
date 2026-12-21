# Envoy Substrate Egress Policy Implementation

This Envoy dynamic module stores and evaluates compiled Substrate egress policies across Envoy filters to reduce memory use and avoid unnecessary `ext_proc` callouts.

Policies are content-deduplicated by 64-bit [Rapidhash](https://docs.rs/rapidhash/latest/rapidhash/) in a worker-thread-local store (`GLOBAL_EGRESS_POLICY_STORE`) and indexed by authenticated actor identity (`dev.ate.actor.identity`). Each policy entry stores all compiled rules across `http`, `https`, and `tls_passthrough` (ranked most specific first, with ports and `has_effects`).

At present, `envoy_substrate_egress_pep` enforces effect-free `https` rules locally on `egress_tls_mitm` when the actor's cached policy is within `cache_ttl`, configured in `filter_config` in `manifests/ate-install/atenet-egress.yaml` (default `5s`, patched by `ate-setup --egress-pep-cache-ttl`). When a cached policy expires or misses, or when a request falls through for `has_effects`, `Upgrade`, or SNI/`:authority` mismatch, the request invokes `ext_proc` and `envoy_substrate_egress_policy_store` refreshes `by_actor[actor_id]`. Because `ext_proc` caches actor policies in Go (default `10s`, `--egress-policy-cache-ttl`), staleness on `egress_tls_mitm` is bounded by `go_ttl + cache_ttl`.

With `--doh-to-pep`, `envoy_substrate_egress_doh` also answers actor DNS queries from the same store. See [Actor DNS](#actor-dns-envoy_substrate_egress_doh).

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

### Actor DNS (`envoy_substrate_egress_doh`)

With `--doh-to-pep` atunnel sends actor DNS queries, each as `GET /dns-query?dns=<base64url>` (RFC 8484) on the actor's mTLS connection to the outer chain. The filter is configured there twice. Both instances ignore every request that is not `GET /dns-query`.

1. `{"stage":"lookup"}`, before `ext_proc`:
   - A query that is not one valid question of class `IN` is answered `400` without calling `ext_proc`.
   - It looks up the actor (`dev.ate.actor.identity`) in `GLOBAL_EGRESS_POLICY_STORE` and checks `age <= cache_ttl`. A fresh entry decides the query here and `ext_proc` is not called. The stage shares `cache_ttl` with `envoy_substrate_egress_pep`; `ate-setup --egress-pep-cache-ttl` patches both.
   - Otherwise, and always when `cache_ttl` is `0s`, the request continues.
2. `ext_proc` authenticates the actor and returns its policy in `dev.ate.policy.egress:policy_json`. An actor with no policy gets `{"rules":[]}`, not the `403` a CONNECT gets, so the store holds an entry for it too.
3. `envoy_substrate_egress_policy_store` stores the policy as it does for a CONNECT.
4. `{"stage":"answer"}`, after the store filter: reads `dev.ate.policy.egress.hash.not_shared`, gets that policy by hash and decides the query. This lookup has no TTL, so it also works with the cache disabled (`cache_ttl` of `0s`). With no policy on the stream it answers `503`.

The filter decides every query, whether or not atunnel has already filtered it (`--dns-egress-policy=enforce-in-atunnel`). The decision is the one atunnel's DNS relay makes: the normalized `QNAME` must match a hostname pattern of any `http`, `https`, or `tls_passthrough` rule, or a hostname of a `tcp` rule. Ports and the query type play no part.

The policy JSON lists the `tcp` hostnames in `tcp_hostnames`, beside `rules`, and only this filter reads them: `ext_proc` decides a `tcp` rule's CONNECT. An answer for one of these names carries the response header `ate-dns-correlate: true`, which tells atunnel to give the actor a fake address for the name (see [DNS Correlation](../../../../../docs/guides/dns-correlation.md)).

| Case | Response |
|---|---|
| Name allowed and resolved | `200`, `application/dns-message`, the upstream answer with the query's ID. `ate-dns-correlate: true` when a `tcp` rule names it |
| Name not allowed, or the actor has no policy | `200`, `NXDOMAIN` with a root `SOA` of TTL 0, and extended error 15 (Blocked) when the query carries `OPT`. Nothing is sent upstream |
| Allowed, but the upstream lookup failed or took longer than 4 s | `200`, `SERVFAIL` |
| Not a valid DoH query | `400` |
| No policy available for the actor | `503` |

Allowed queries are resolved by a resolver inside the module (`dns_resolver.rs`), shared by all worker threads:

* Nameservers come from the pod's `/etc/resolv.conf`, or from `upstream` (`["ip", "ip:port"]`) in the lookup or answer stage's `filter_config`. Each has one connected UDP socket.
* The worker thread sends the query itself under a fresh random transaction ID and pauses the stream. A receive thread per socket matches the answer on ID and question and wakes the stream through an Envoy scheduler.
* A nameserver that does not answer in 1 s, or answers `SERVFAIL`, `NOTIMP`, or `REFUSED`, is followed by the next one. A lookup fails after 4 s in total, below the 5 s atunnel waits.
* A truncated answer is retried over TCP on two threads with a queue of 64.
* At most 16,384 lookups are in flight. More fail at once with `SERVFAIL`.
* A stream that ends first cancels its lookup.

Known limits:

* Answers are not cached: each allowed query is one upstream lookup.
* When an entry expires, every query that arrives before `ext_proc` answers the first one also calls `ext_proc`.
* Search domains and `ndots` in `/etc/resolv.conf` are not applied. The actor's resolver has already expanded the name.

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

The DNS filter (`envoy_substrate_egress_doh`) defines the following metrics:

| Metric | Type | Description |
|---|---|---|
| `ate_egress.dns_cache_hit` | Counter | Number of DNS queries decided from a fresh cached policy, without `ext_proc`. |
| `ate_egress.dns_cache_miss` | Counter | Number of DNS queries whose cached policy was missing or stale, sent on to `ext_proc`. Not counted when `cache_ttl` is `0s`. |
| `ate_egress.dns_allowed` | Counter | Number of DNS queries whose name the policy allows. |
| `ate_egress.dns_blocked` | Counter | Number of DNS queries answered `NXDOMAIN` because of policy. |
| `ate_egress.dns_servfail` | Counter | Number of allowed DNS queries answered `SERVFAIL` because the upstream lookup failed. |
| `ate_egress.dns_bad_request` | Counter | Number of `/dns-query` requests that are not a valid DoH query. |
| `ate_egress.dns_upstream_us` | Histogram | Time of an upstream lookup, in microseconds. |
