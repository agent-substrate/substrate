---
title: "DNS to the Egress PEP"
linkTitle: "DNS to the Egress PEP"
weight: 8
description: >
  Send actor DNS queries to the egress policy enforcement point, and the contract a PEP follows to answer them.
---

# DNS to the egress PEP

An actor's DNS queries can be sent to the egress policy enforcement point (PEP)
instead of the worker pod's resolvers. `atunnel` sends each query as DNS over
HTTPS ([RFC 8484](https://www.rfc-editor.org/rfc/rfc8484)) on the mTLS
connection it already uses for the actor's CONNECT requests, and the PEP
answers it. The feature is off by default. Tracking issue:
[#4653](https://github.com/agent-substrate/substrate/issues/4653).

This page describes the feature, states the contract between `atunnel` and any
PEP, and says what the bundled `atenet-egress` gateway does. For the rest of
the PEP contract see [Egress Traffic](egress-traffic.md#egress-pep-contract).

## Why

- A bring-your-own PEP can govern DNS. Without this feature DNS never reaches
  the PEP: the DNS relay in `atunnel` resolves only the names the actor's
  Substrate `EgressPolicy` allows, so a PEP with its own policy model has no
  say.
- Actor traffic leaves the worker by one path. Without this feature TCP leaves
  through the PEP and DNS leaves through the worker pod's resolvers.

The cost is one more hop for each lookup, and DNS load on the PEP. The
[gateway DNS capacity benchmark](../../benchmarking/doh/README.md) measures
that load for `atenet-egress`.

## How an actor's DNS leaves the worker

Each actor runs in its own network namespace. Its only way out is the gateway
address `169.254.17.1`, which `atunnel` owns. By default there are two paths:

```mermaid
flowchart LR
    actor["Actor"]
    subgraph worker["worker pod: atunnel at 169.254.17.1"]
        proxy["egress proxy"]
        relay["DNS relay"]
    end
    pep["Egress PEP"]
    dns["Worker pod's resolvers"]
    dest["Destinations"]

    actor -->|"TCP, any destination"| proxy
    proxy -->|"mTLS, CONNECT"| pep
    pep --> dest
    actor -->|"DNS, port 53"| relay
    relay -->|"DNS"| dns
```

With `--doh-to-pep` the DNS relay sends the queries to the PEP, on the same
connection as the CONNECT requests:

```mermaid
flowchart LR
    actor["Actor"]
    subgraph worker["worker pod: atunnel at 169.254.17.1"]
        proxy["egress proxy"]
        relay["DNS relay"]
    end
    pep["Egress PEP"]
    dns["PEP's resolvers"]
    dest["Destinations"]

    actor -->|"TCP, any destination"| proxy
    actor -->|"DNS, port 53"| relay
    relay -->|"query"| proxy
    proxy -->|"mTLS: CONNECT and GET /dns-query"| pep
    pep -->|"DNS"| dns
    pep --> dest
```

DNS inside the actor does not change. The actor sends UDP or TCP DNS queries to
the relay and gets DNS responses.

## Settings

Two controller flags, passed on to the workers, choose who resolves a name and
who decides whether it may be resolved. `ate-setup` has the same two flags.

- `--doh-to-pep` sends the queries that leave the worker to the PEP. Without it
  they go to the worker pod's resolvers.
- `--dns-egress-policy` says where the policy is enforced: `enforce-in-atunnel`
  (default) in the DNS relay, or `enforce-in-pep` in the PEP.

| `--dns-egress-policy` | `--doh-to-pep` | Who decides | Who resolves an allowed name |
| --- | --- | --- | --- |
| `enforce-in-atunnel` | off | the DNS relay, from the actor's `EgressPolicy` (default) | the worker pod's resolvers |
| `enforce-in-atunnel` | on | the DNS relay, then the PEP on what the relay let through | the PEP |
| `enforce-in-pep` | on | the PEP. The relay holds no policy | the PEP |
| `enforce-in-pep` | off | rejected: the PEP would never receive a query | |

A PEP that filters DNS with its own policy uses `enforce-in-pep`. A PEP can
also run with `enforce-in-atunnel` and leave DNS filtering to Substrate's
`EgressPolicy`.

The queries go to the PEP address the actor's CONNECT requests go to
(`--default-egress-gateway-address` on `ate-api-server`). `atunnel` verifies
the PEP's certificate against Substrate's service-DNS trust bundle, for DNS as
for CONNECT. That bundle cannot be changed yet
([#4288](https://github.com/agent-substrate/substrate/issues/4288)), so a
bring-your-own PEP needs a serving certificate signed by that CA.

With `--doh-to-pep` the relay never falls back to the worker pod's resolvers.
While the PEP is unreachable the actor gets `SERVFAIL` for every query the
relay would have sent.

## Contract

The key words MUST, SHOULD and MAY apply to a PEP that runs with
`--doh-to-pep`.

### Connection

`atunnel` sends a DNS query on the actor's pooled mTLS connection to the PEP.
It presents the actor's client certificate, and the PEP MUST identify the actor
from it, as for CONNECT. The rules in
[Server-side TLS](egress-traffic.md#server-side-tls) apply unchanged.

The PEP SHOULD offer HTTP/2, so that the queries of one actor share a
connection. HTTP/1.1 works and is slower.

### Request

Each query is one request:

```
GET /dns-query?dns=<base64url of the DNS message, without padding>
Accept: application/dns-message
```

The DNS message has one question and ID 0
([RFC 8484 section 4.1](https://www.rfc-editor.org/rfc/rfc8484#section-4.1)).
HTTP pairs each response with its request, so the ID is not needed. `atunnel`
puts the actor's own ID back before it answers the actor.

`atunnel` sends only `GET`. This contract does not require the PEP to answer
`POST`.

### Response

The outcome of a query is expressed in DNS, inside an HTTP `200`. An HTTP error
status means the request itself failed, not that the name was refused.

A response is valid when all of these hold:

- The status is `200`.
- `Content-Type` is `application/dns-message`.
- The body is a DNS response to the question that was asked, with ID 0.
- It arrives within 5 seconds.

| Case | What the PEP sends | What the actor gets |
| --- | --- | --- |
| The name is allowed and resolved | `200` with the answer | The answer. With DNS correlation, see [below](#with-dns-correlation) |
| The PEP's policy does not allow the name | `200` with an `NXDOMAIN` response (RECOMMENDED) | `NXDOMAIN` |
| The name is allowed but could not be resolved | `200` with another DNS error, such as `SERVFAIL` | The same error |
| The PEP cannot process the request | Any other status | `SERVFAIL`, from `atunnel` |
| No valid response in 5 seconds | | `SERVFAIL`, from `atunnel` |

Whether and how the PEP filters names is its own choice. This contract does not
require a policy, and does not require Substrate's `EgressPolicy`.

For a name its policy does not allow, the PEP SHOULD answer `NXDOMAIN` and
SHOULD NOT send the query upstream. The response SHOULD carry an SOA record
with TTL 0, so that the actor's resolver does not cache the denial, and MAY
carry Extended DNS Error 15, Blocked
([RFC 8914](https://www.rfc-editor.org/rfc/rfc8914#section-4.16)).

`atunnel` does not look at which error status it got. Statuses a PEP would
typically use are `400` for a request that is not a valid DNS query, `403` when
the certificate does not identify an actor the PEP serves, and `5xx` when the
PEP itself fails.

A refused name and a failure look different to the actor on purpose.
`NXDOMAIN` tells its resolver that the answer is final. `SERVFAIL` tells it
that something went wrong and that a retry may help.

`atunnel` relays a valid response to the actor with the actor's ID. It
truncates a response that does not fit the actor's UDP payload size, and the
actor retries over TCP.

## With DNS correlation

[DNS correlation](dns-correlation.md) (preview gate `EgressTCPHostnameRules`)
gives the actor a fake address for a name matched by a `tcp` rule, so that
`atunnel` can send the name to the PEP when the actor connects. Both features
can be on together. The work is split as follows:

- The PEP resolves every name it allows and returns the real answer. It never
  sees or produces a fake address.
- `atunnel` owns the fake addresses. For a name matched by a `tcp` rule it
  replaces the `A` or `AAAA` records in the PEP's answer with the name's fake
  address. It replaces only a successful answer that holds records of the type
  asked for, so `NXDOMAIN`, an empty answer and an error reach the actor as
  the PEP sent them. An answer with a loopback, link-local or unspecified
  address is also left alone.
- When the actor connects to a fake address, `atunnel` sends
  `CONNECT name:port`. The PEP resolves the name again and decides the
  connection.

```mermaid
sequenceDiagram
    participant A as Actor
    participant T as atunnel
    participant P as Egress PEP
    participant U as PEP's resolvers

    A->>T: DNS query for db.example
    Note over T: enforce-in-atunnel only: check the actor's EgressPolicy
    T->>P: GET /dns-query?dns=... (actor's mTLS connection)
    Note over P: identify the actor, apply the policy
    P->>U: DNS query
    U-->>P: real answer
    P-->>T: 200, real answer, Ate-Dns-Correlate: true
    Note over T: db.example has a tcp rule: replace the address with a fake one
    T-->>A: db.example is 198.18.0.5
    A->>T: TCP to 198.18.0.5:5432
    T->>P: CONNECT db.example:5432
    Note over P: check the rules, resolve db.example, dial
    P-->>T: 200
    Note over A,P: bytes relayed both ways
```

### Which names get a fake address

`atunnel` has to know that a name is matched by a `tcp` rule. Where it learns
that depends on the policy mode:

| `--dns-egress-policy` | Who says that a name has a `tcp` rule |
| --- | --- |
| `enforce-in-atunnel` | `atunnel`, from its own copy of the actor's `EgressPolicy`. It ignores the header |
| `enforce-in-pep` | The PEP, with the response header `Ate-Dns-Correlate: true` |

With `enforce-in-pep`, a PEP that supports `tcp` rules MUST set
`Ate-Dns-Correlate: true` on the `200` response for a name that a `tcp` rule
matches, and MUST NOT set it on any other response. The value is the literal
`true`.

A PEP that never sends the header gets no fake addresses. Its actors get the
real answer and connect by address, the PEP receives `CONNECT IP:port`, and no
`tcp` rule matches the connection. That is the behavior without DNS
correlation.

The header selects which address the actor is handed and grants nothing. The
PEP decides the connection when it receives the CONNECT.

### Connections by name

A PEP that sends the header MUST accept a hostname in the CONNECT request
target, and MUST follow the [trust boundary](egress-traffic.md#trust-boundary)
rules for it: authorize the name, resolve it itself, and check the resolved
address.

### Policy changes

With `enforce-in-pep`, a `tcp` rule added while the actor runs reaches its
lookups when the PEP's view of the policy is fresh. Until then the name keeps
its real answer.

## What `atenet-egress` does

The bundled Envoy gateway answers DNS in its egress-policy module (filter
`envoy_substrate_egress_doh`), from the policy store its CONNECT filters use.
It answers `GET /dns-query` whatever the workers' flags are.

- It allows a name that matches a hostname pattern of any rule in the actor's
  `EgressPolicy`, `tcp` rules included. A rule's ports and protocol and the
  query type do not affect the decision.
- A name that matches no rule, and any name for an actor without a policy,
  gets `NXDOMAIN` with an SOA record of TTL 0 and, for a query that carries
  EDNS, Extended DNS Error 15. The gateway does not send the query upstream.
- It resolves an allowed name with the gateway pod's nameservers and caches no
  answers. A lookup that fails is answered `SERVFAIL`.
- It sets `Ate-Dns-Correlate: true` on the answer for a name that a `tcp` rule
  names.
- It answers `400` to a request that is not a valid DNS query, `403` when the
  certificate does not identify a running actor, and `503` when it cannot get
  the actor's policy.
- A policy change reaches DNS in about 15 seconds with the default cache
  settings, against about 5 seconds when the relay enforces the policy.
- It writes an access log line for a DNS request only when the request fails.
  The `ate_egress.dns_*` counters count the rest, see the
  [module README](../../cmd/dataplane/envoy/dynamic-modules/egress-policy/README.md).

With `enforce-in-atunnel` and `--doh-to-pep`, the relay and the gateway both
check the name against the same `EgressPolicy`, and a query is answered only if
both allow it.

The `agentgateway` dataplane does not answer DNS. `ate-setup` refuses
`--doh-to-pep` with it.
