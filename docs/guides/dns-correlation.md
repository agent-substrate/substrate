---
title: "DNS Correlation"
linkTitle: "DNS Correlation"
weight: 6
status: preview
status_note: >
  DNS correlation is disabled by default behind the `EgressTCPHostnameRules` preview
  gate, and its behavior may change.
description: >
  Tunnel an actor's connections to the egress gateway by name.
---

# DNS Correlation

An actor connects to addresses, and the egress gateway decides on names. For
HTTP and TLS the gateway reads the name from the request. For anything else,
such as SSH or a database, the name exists only in the actor's DNS lookup.

DNS correlation carries the name from the lookup to the gateway for names
matched by a `tcp` egress rule:

1. The sandbox's DNS relay answers an actor's `A` or `AAAA` query for a name
   matched by a `tcp` rule with a fake address from `198.18.0.0/15` (IPv4) or
   `2001:2::/48` (IPv6), and remembers which name got which addresses. Every
   other allowed name gets its real answer.
2. The actor connects to the fake address.
3. `atunnel` finds the name the address was given to and opens the tunnel with
   `CONNECT name:port` instead of `CONNECT IP:port`.
4. When a `tcp` rule wins for that name and port, the egress gateway resolves
   the name with its own resolver (applying the same loopback, link-local,
   unspecified, and metadata address blocks) and relays the bytes as-is without
   waiting for the client to speak first, so server-first protocols such as SSH,
   MySQL, and SMTP work. Otherwise the gateway sniffs the tunnel and decides on
   SNI or `Host` as usual. A `CONNECT IP:port` never matches a `tcp` rule.

`tcp` rule relay is implemented on the Envoy egress dataplane only. The
`agentgateway` dataplane accepts `CONNECT name:port` but does not apply `tcp`
rules yet.

With `--doh-to-pep` the egress gateway resolves the name in step 1, in place
of the worker pod's resolvers, and the relay replaces the gateway's answer.
With `--dns-egress-policy=enforce-in-pep` the gateway also tells the relay
which names a `tcp` rule matches, see
[DNS to the Egress PEP](dns-to-egress-pep.md#with-dns-correlation). A `tcp` rule added while the
actor runs then reaches its lookups within the gateway's policy caches, about
15 seconds with the defaults. Until then the name keeps its real answer.

## Enabling

Run Substrate with `--preview=EgressTCPHostnameRules` (ate-setup's `preview`
setting). Creating or updating an `EgressPolicy` with a `tcp` rule also
requires client opt-in (`kubectl ate --preview` or the
`Ate-Preview-Allowed: true` gRPC metadata header). Together they enable `tcp`
rules on `EgressPolicy` and turn on fake addresses in workers for names matched
by a `tcp` rule. Nothing changes for an actor until its policy has a `tcp` rule.

The egress gateway has to accept a name in the CONNECT, which `atenet` does
from the release that added this preview. An older gateway refuses one, and
the actor's connections to fake addresses fail. So turn the gate on only after
`atenet` is upgraded, and turn it off before rolling `atenet` back.

## What the actor sees

* A name matched by a `tcp` rule that resolves gets one `A` record (from
  `198.18.0.0/15`) and/or one `AAAA` record (from `2001:2::/48`) with its fake
  address and a TTL of 30 seconds. Other query types for it, such as `TXT` or
  `MX`, are forwarded and get the real answer. Both families share one map
  slot per name, and a name keeps its addresses, see [Limits](#limits).
* DNS has no port, so once a name has a `tcp` rule, connections to it on
  every port arrive by name. With a `tcp` rule for `github.com` on port 22 and
  an `https` rule for `github.com` on port 443, port 22 is relayed under the
  `tcp` rule, and port 443 is intercepted under the `https` rule as usual.
* Any allowed name with no matching `tcp` rule resolves to its real addresses
  and is tunneled as `CONNECT IP:port`, untouched by DNS correlation.
* Adding a `tcp` rule for a name that already had an `http` or `https` rule
  switches its next lookup from real to fake; a client holding the real
  address keeps reaching the host over HTTP/HTTPS until it looks the name up
  again. Removing a `tcp` rule switches the next lookup back to real.
* Everything else is unchanged: a name outside the policy is still `NXDOMAIN`,
  and a name that does not exist upstream still fails.
* The resolver's search list works as before. A name with a search domain
  appended that does not exist gets `NXDOMAIN`, and the resolver tries the
  next one.
* A name that resolves to a loopback or link-local address keeps its real
  answer. Connections to those addresses never leave the sandbox.
* For a name matched by a `tcp` rule, an `A` or `AAAA` answer no longer holds
  the name's real addresses or the `CNAME` records that led to them. Other
  answers still can, such as the address hints in `HTTPS` records.

## Guarantees

* **Per actor.** Each actor has its own table in the worker. No actor can read
  or change another actor's addresses.
* **An address means one name.** An address is never given to a second name,
  so a client that keeps an address for hours, or resolves once at startup,
  cannot end up at a different name. The exceptions are a crash, a failed
  save, and a rollback, see [Limits](#limits).
* **Suspend and resume.** The table is saved in every snapshot and loaded
  before the actor's network serves again, on any worker. A worker without
  DNS correlation does not use the table, but keeps it in the actor's
  snapshots.
* **Never worse than without it.** A connection to an address `atunnel` has no
  name for is tunneled as that address, exactly as without DNS correlation.

## Limits

For symptoms and how to tell them apart, see
[What to Expect and How to Debug](dns-correlation-debugging.md).

* `198.18.0.0/15` and `2001:2::/48` must not hold real destinations of the
  actors. A connection to an address in either range that a name was given is
  tunneled to that name.
* A table holds the 4096 names an actor used most recently. Only names matched
  by a `tcp` rule take slots, and `tcp` rules accept exact hostnames only, so
  the table stays bounded by the policy. A name pushed out gets a new address
  on its next lookup. A client still holding the old address sends a bare IP,
  so no `tcp` rule matches it; HTTP and TLS still work because the gateway
  decides those on the request.
* An actor can be given 131,070 fake IPv4 addresses in its life (the IPv6
  `2001:2::/48` pool does not run out in practice). After the IPv4 pool runs
  out, any lookup that needs a new IPv4 address gets the real answer, even
  for an evicted name. The worker logs a warning and counts each fallback as
  `exhausted` on `ate.dns.correlation.lookups`.
* For names matched by a `tcp` rule (on any port), clients that refuse
  non-public addresses (such as SSRF guards), validate DNSSEC themselves, or
  rely on `CNAME` chains (such as Kerberos canonicalization) will reject or
  misinterpret the fake answer.
* Real and fake addresses can mix in one app. A page loaded from a real
  address that calls a host with a `tcp` rule can be blocked by a browser's
  Local Network Access check because the spec lists `198.18.0.0/15` as
  loopback; Chrome (tested on 158) currently treats `198.18.0.0/15` as public,
  so `--ip-address-space-overrides=198.18.0.0/15=public,[2001:2::]/48=public`
  only matters for a browser that follows the spec.
* `SRV` lookups fail the policy check, with or without DNS correlation,
  because their names, such as `_mongodb._tcp.example.com`, are not hostnames.
  Clients that find their servers through `SRV`, such as `mongodb+srv://`
  connection strings, need the server names configured directly.
* After the gate is turned off, the fake addresses an actor kept are tunneled
  as addresses.
* If the actor's worker crashes, the actor resumes from its last snapshot, so
  the addresses it was given since then are lost with the rest of its state.
  Only an external volume can still hold one, and that address can later be
  given to another name.
* A table that cannot be saved is missing from that snapshot, so the actor's
  next activation starts a new table. That table can give an address the
  actor kept to another name.
* A table that cannot be loaded fails the restore, so a kept address cannot
  end up at another name. Only a corrupt file, an unknown format version, or
  a bug causes it.
* A worker of a release without DNS correlation does not keep the table in the
  actor's snapshots. After a rollback to such a release and a later upgrade,
  an address an actor kept can be given to another name.
* Only `A` answers with an `A` record and `AAAA` answers with an `AAAA` record
  are rewritten. An `AAAA`-only host does not get a fake IPv4 address on an
  IPv4-only actor, and address hints in `HTTPS`/`SVCB` records are not
  rewritten.
* The answer the relay builds carries no EDNS `OPT` record, like the
  `NXDOMAIN` it builds for a name outside the policy.
