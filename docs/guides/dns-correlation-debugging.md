---
title: "DNS Correlation: What to Expect and How to Debug"
linkTitle: "DNS Correlation Debugging"
weight: 7
status: preview
status_note: >
  DNS correlation is disabled by default behind the `EgressTCPHostnameRules`
  preview gate, and its behavior may change.
description: >
  Symptoms of DNS correlation, what causes them, and how to tell them apart.
---

# DNS Correlation: What to Expect and How to Debug

How DNS correlation works and what it guarantees is in
[DNS Correlation](dns-correlation.md). This page is for when a connection does
not reach the gateway by name.

## Where to look

* **What the actor resolved.** Look the name up from inside the actor. An
  address in `198.18.0.0/15` or `2001:2::/48` is a fake address. Anything else
  is the real answer, which the relay passed through.
* **What the gateway received.** The egress gateway logs the CONNECT
  authority: `authority` on the Envoy `[egress]` line (along with `cluster` and
  `upstream`; `cluster=egress_forward_proxy_tcp` means a `tcp` rule won and
  relayed the connection, while `cluster=mitm_internal` means it went to
  SNI/Host inspection), and `substrate.connect.authority` on agentgateway.
  * A name means the connection was tunneled by name.
  * A `198.18.x.y` or `2001:2:...` address means the actor dialed a fake
    address the table has no name for.
  * Any other address means the actor dialed a real address.
* **What the worker did.** The actor's worker pod logs these. All but the
  "failed to open" warning carry the actor's `ate.actor.uid` (see
  [Actor-Attributed Component Logs](observability.md#actor-attributed-component-logs)),
  which carries only the `destination` and the error.

  | Level | Message | Meaning |
  |---|---|---|
  | WARN | `The actor has used up its fake DNS addresses; ...` | Lookups that need a new address in this family now get the real answer. |
  | ERROR | `Could not save the actor's fake addresses` | The snapshot has no table. The next activation starts a new one. |
  | WARN | `atunnel failed to open egress tunnel` | The CONNECT failed. `destination` shows what was sent. |
  | INFO | `atunnel has no name for a fake address the actor connected to; ...` | The actor kept an address whose name the table no longer has. `destination` shows the address. |

* **Which names the policy refused.** `ate.dns.queries` counts lookups by
  `ate.dns.decision`, `allowed` or `denied`.
* **How the relay assigned fake addresses.** `ate.dns.correlation.lookups`
  counts each eligible DNS answer by `ate.dns.address_family` (`ipv4` for `A`,
  `ipv6` for `AAAA`) and `ate.dns.lookup.outcome`:
  * `existing`: the name already had an address in this family.
  * `allocated`: the relay assigned a new address without evicting a name.
  * `evicted`: the relay assigned a new address and dropped another name.
  * `exhausted`: the relay returned the real answer because the pool ran out.
    A connection to that real address won't count as a `miss`.
* **Which connections lost their name.** `ate.dns.correlation.connections`
  counts connections to fake addresses by `ate.dns.correlation`, `hit` or
  `miss`.

## Symptoms

| Symptom | Likely cause | How to tell |
|---|---|---|
| A name resolves to its real address | No `tcp` rule in the actor's egress policy matches the name. | Check the actor's policy (`kubectl ate get egress-policy <actor> -a <atespace> -o yaml`); only names matched by a `tcp` rule get fake addresses. |
| | The gate is off on this worker. | The worker pod's `--preview` flag does not list `EgressTCPHostnameRules`. |
| | The actor used up its addresses. | Check `ate.dns.correlation.lookups` for `exhausted` and the worker's "used up" warning for the actor. |
| | The name resolves to a loopback, link-local, or unspecified address. | This is by design: those connections never leave the sandbox. |
| | The address came from an `HTTPS` record hint, DoH/DoT, or `/etc/hosts`. | The relay rewrites only `A` and `AAAA` answers it sees. |
| A restore fails with `loading the actor's fake addresses: ...` | The table in the snapshot is corrupt, has an unknown format version, or a bug in `Save` wrote it. | The restore error. Turning the gate off doesn't help, because every worker loads the table. The fix is to recreate the actor, which loses its memory and rootfs, or to repair the snapshot in object storage by hand. |
| A lookup returns `NXDOMAIN` | The policy does not allow the name. | `ate.dns.queries` with `denied`. |
| | The name does not exist upstream. | The same lookup fails from the worker pod. |
| | It is an `SRV` name, such as `_mongodb._tcp.example.com`. | Underscore labels fail the policy check today, with or without DNS correlation. |
| The gateway logs `CONNECT <real IP>:port` | No `tcp` rule matches the name, or a `tcp` rule was added after the client cached the real address. | Expected for HTTP/HTTPS-only names. After adding a `tcp` rule, the client has to look the name up again. |
| | The actor got the IP without a lookup through the relay: a hardcoded IP, `/etc/hosts`, DoH/DoT, or an `HTTPS` record. | The app's configuration and how it resolves names. |
| | The server handed out IPs, like Redis Cluster `MOVED` replies, MongoDB replica-set members configured by IP, Kafka advertised listeners, or FTP passive mode. | The first connection went by name and the follow-up ones by IP. |
| The gateway logs `CONNECT 198.18.x.y:port` or `CONNECT [2001:2:...]:port` | The actor kept an address whose name the table no longer has. | `ate.dns.correlation.connections` with `miss`, and the worker's "no name for a fake address" log. See [Kept addresses](#kept-addresses). |
| | The gate is off on this worker. | As above. |
| Connections to fake addresses fail right after the gate is turned on | `atenet` is older than this release and refuses a name in the CONNECT. | The "failed to open egress tunnel" warning shows a 403. Upgrade `atenet` first. |
| A `tcp` rule name resolves to its real address and the gateway refuses the connection | The gate is off on this worker while the actor's policy has a `tcp` rule. | The worker pod's `--preview` flag does not list `EgressTCPHostnameRules`; the DNS relay still allows the name, so lookups return the real address and the gateway refuses `CONNECT <real IP>:port`. |
| The gateway logs `CONNECT name:port` but the `tcp` connection fails | The egress gateway uses the `agentgateway` dataplane, which does not apply `tcp` rules yet. | Check `--atenet-dataplane`; `tcp` rule relay is Envoy-only today. |
| | The dialed port is not covered by the `tcp` rule, or another rule ranked higher. | The Envoy `[egress]` line shows `cluster=mitm_internal` instead of `cluster=egress_forward_proxy_tcp`. |
| | The name resolved at the gateway to a blocked loopback, link-local, unspecified, or metadata address. | The Envoy `[egress]` line shows `code=403` and `cluster=egress_forward_proxy_tcp`. |
| The client refuses the address or the answer | An SSRF guard that blocks private ranges, a client that validates DNSSEC, or a browser following the Local Network Access spec (which lists `198.18.0.0/15` as loopback). | The client's own error. Python's `ipaddress` counts `198.18.0.0/15` and `2001:2::/48` as private. Chrome (tested on 158) currently treats `198.18.0.0/15` as public; `--ip-address-space-overrides=198.18.0.0/15=public,[2001:2::]/48=public` only matters for a browser that follows the spec. |
| Lookups hang for about 5 seconds | More than 64 queries from one actor were in flight, and the relay dropped the rest. | Debug log `dns relay dropped query; too many in flight`. |

HTTP and TLS reach the right host in every case above, because the gateway
decides on the SNI or Host, not on the CONNECT authority. Plain TCP to an
address the table has no name for has no name to decide on, so no `tcp` rule
allows it.

## Kept addresses

An actor can hold a fake address in memory or in a file after its table stops
knowing it. Its connections to that address go out as `CONNECT 198.18.x.y:port`.

* **Eviction.** A table holds the 4096 names used most recently. A client that
  cached an address, did not use it while the actor used 4096 other names,
  and then reconnects, gets this. Every lookup and connection counts as use,
  so an address in steady use is not evicted.
* **A failed save.** The snapshot has no table, so the next activation starts
  a new one.
* **A crash.** The restore uses the last snapshot, so addresses given out
  since then are unknown. Only an external volume can still hold one.
* **A rollback to a release without DNS correlation, then an upgrade.** That
  release does not keep the table in snapshots.

After a failed save, a crash, or a rollback, the new or rewound table can
later give a kept address to another name the actor resolved. The connection
then goes out as `CONNECT that-name:port`.

## Running out of addresses

Each actor has 131,070 fake IPv4 addresses across suspends and resumes.
Both `allocated` and `evicted` consume an address. Looking up an evicted name
again consumes another one. Once the pool runs out, existing mappings still
work, but every `A` lookup that needs a new address gets the real answer and
counts as `exhausted`. The IPv6 pool is independent. Deleting and recreating
the actor starts a new map.
