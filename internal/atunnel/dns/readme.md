# Actor DNS

Actor DNS relays DNS requests from the actor to the external world.

## Code structure

### Relay

- `Relay` -- one per Ateworker, holds upstream resolvers, and is used to create the per-Actor `Server`.
- `Relay.Serve()` -- creates a per-Actor `Server` that manages DNS requests for the Actor, checked against the Actor's egress policy (see [Egress policy](#egress-policy)). Returns a `*Server`.

### Server

`Server` is the per-Actor state for the DNS traffic, including per-Actor concurrency limits (`maxInFlightDNS` and `maxDNSConnections`).

- `Server.pendingRequests` map (UDP only):
  - Allocates a rewritten `upstreamID` (`uint16`) per in-flight UDP query to avoid transaction ID collisions across actor source ports and prevent predictable upstream IDs.
  - Maps `upstreamID` -> pending request entry:
    - `clientRequestID` (`uint16`) and `clientAddr` (`net.Addr`) to restore the original ID and route the response back.
    - `conn` (`net.PacketConn`) leased from `udpConnPool` so responses are accepted only on the ephemeral socket that sent the query.
    - Question metadata (`QNAME`, `QTYPE`, `QCLASS`) to validate that the response matches the query (RFC 5452).
    - `upstreamIdx` and `deferredResp` to track multi-upstream failover (`SERVFAIL`, `NOTIMP`, `REFUSED`, or timeout) and return the last failure response if all upstreams fail.
    - `expiry` timestamp for timing out stale entries and triggering failover via a periodic sweep ticker.
- `Server.Stop()` -- cancels in-flight work, closes sockets, and stops serving DNS requests.

### Implementation details

#### UDP handling

- `udphandler.go`: `struct udpHandler`, `udpconnpool.go`: `struct udpConnPool`
- `udpConnPool` leases worker-namespace `net.PacketConn` sockets bound to ephemeral ports (`:0`), returning a random idle socket when one is available and discarding each socket after `defaultMaxUDPConnUses` queries.
- Goroutines per `Server` (plus a sweep ticker for timeouts/failover):
  - **Ingress reader**: reads datagrams from the actor-facing gateway `net.PacketConn`, runs `onUDPRequest()` (which validates the query, leases a socket from `udpConnPool`, rewrites the transaction ID to `upstreamID`, and records the entry in `pendingRequests`), and sends the query on the leased socket.
  - **Egress readers** (one per open socket in `udpConnPool`): reads datagrams from the worker-namespace `net.PacketConn`, verifies the response arrived on the socket recorded for `upstreamID`, runs `onUDPResponse()` to match and validate against `pendingRequests`, and either fails over to the next upstream or restores `clientRequestID` and writes the answer back to `clientAddr`.

#### TCP handling

- `tcphandler.go`: `struct tcpHandler`
- Framing: each DNS message on a TCP stream is prefixed with a 2-byte big-endian length (`uint16`, RFC 1035 §4.2.2).
- Dedicated upstream stream per connection (with pipelining and out-of-order response support per RFC 7766 §6.2.1.1):
  - Two goroutines per accepted TCP connection sharing a per-connection downstream write mutex:
    - **Downstream reader**: loops reading length-prefixed frames from the actor connection and calls `onTCPRequest()`.
      - If forwarded: writes the validated query frame to the dedicated upstream TCP connection.
      - If rejected with a synthesized reply (`FORMERR`, `NOTIMP`, `NXDOMAIN`): writes the framed error response directly to the actor connection under the write mutex without contacting upstream.
      - On client `EOF`: half-closes the upstream write side (`CloseWrite()`) so in-flight pipelined responses can finish draining.
    - **Upstream reader**: loops reading length-prefixed frames from the upstream TCP connection, validates each frame via `onTCPResponse()`, and writes valid responses back to the actor connection under the write mutex.

#### DNS protocol layer

`dnshandler.go`: `struct dnsHandler`

UDP and TCP call up to the DNS protocol layer (`golang.org/x/net/dns/dnsmessage`), which inspects packets and returns transport-agnostic decisions:

- Shared request validation (`onRequestCommon`):
  - **Drop**: packet `< 12` bytes or `QR == 1` (response bit set on a query).
  - **Reply** (synthesized response without upstream round-trip):
    - `FORMERR` (`RCode = 1`): malformed header or question, `QDCOUNT != 1`, compressed QNAME, non-empty answer or authority sections, additional records other than a single root EDNS0 `OPT` record, or trailing bytes.
    - `NOTIMP` (`RCode = 4`): `OpCode != 0` (non-standard query) or zone transfer `QTYPE` (`AXFR`, `IXFR`).
    - `NXDOMAIN` (`RCode = 3`): disallowed by the Actor's egress policy (see [Egress policy](#egress-policy)). `NXDOMAIN` rather than `REFUSED` so stub resolvers continue to the next `resolv.conf` search suffix; glibc and musl abort the lookup on `REFUSED`. The authority section carries a root `SOA` record with `TTL` and `MINIMUM` of 0, so resolvers do not cache the denial past a policy change (RFC 2308 §5).
  - **Forward**: `protocol.ParseQuery` rejects compressed QNAMEs and trailing bytes so transaction ID rewrites on bytes `0..1` cannot alter the question. `Query.Wire` returns queries with clean header flags directly without copying, and copies queries carrying non-query header flags (`AA`, `TC`, `RA`, `Z`, `RCode`) to clear those bits.
- `onUDPRequest(raw []byte, clientAddr net.Addr, upstreams []string)` -> `action`:
  - Acquires an `inFlight` slot, runs `onRequestCommon()`, and on `actionForward` records the validated query in `pendingRequests` with a rewritten `upstreamID` and leased socket from `udpConnPool`.
- `onUDPResponse(raw []byte, from net.Addr, conn net.PacketConn)` -> `action`:
  - Validates `QR == 1`, parses header + question, and matches against `pendingRequests` (verifying `upstreamID`, leased `conn`, expected upstream source, and matching `QNAME`/`QTYPE`/`QCLASS`).
  - Returns **Drop**, **Failover** (on `SERVFAIL`, `NOTIMP`, or `REFUSED` when fallback upstreams remain), or **Deliver** (restoring `clientRequestID` and returning `clientAddr`).
- `onTCPRequest(raw []byte)` -> `action`:
  - Runs `onRequestCommon()` and returns **Drop**, **Reply**, or **Forward** (validated frame).
- `onTCPResponse(raw []byte)` -> `action`:
  - Validates `QR == 1` and parses header + question, returning **Drop** or **Deliver**.

#### Egress policy

`policy.go` and `evaluator.go`: DNS bypasses the egress gateway, so the relay enforces the Actor's egress policy itself.

- `PolicySource` supplies the Actor's `EgressPolicy`. The ateworker passes atunnel's per-Actor source, which caches the policy for a few seconds so a policy created, updated, or deleted while the Actor runs takes effect without a restart, and keeps serving the stale cached entry if `atelet` is temporarily unreachable.
- `evaluator` (`evaluator.go`) compiles the hostname and wildcard patterns from an `EgressPolicy`'s `http`, `https`, `tls_passthrough`, and `tcp` rules (`tcp` via `egresspolicy.ParseHostnamePattern` with `egresspolicy.WithoutWildcards()`), evaluating normalized `QNAME`s via `allowsHostname(qname)` and `fakesHostname(qname)`.
- `egressPolicyCheck` adapts the source to the `dnsHandler`'s `allow` and `useFake` hooks, caching the compiled `*evaluator` for the current `*ateletpb.EgressPolicy` pointer and consulting it for every query. Fetching uses the `Server`'s context, so `Stop()` cancels a fetch in progress.
- `allowQuery` evaluates a single `dnsmessage.Question` against a policy using `evaluator`.
- `metrics` (`metrics.go`) counts each decision on `ate.dns.queries`, by `ate.dns.decision`.

#### Fake addresses

`correlation.go`: with the `EgressTCPHostnameRules` preview, the relay gives each name matched by a `tcp` rule its own fake address, so that atunnel can tunnel a connection to that address by name (see `internal/atunnel/fakeip` and `internal/atunnel/egress/correlation.go`). Every other allowed name keeps its real upstream answer.

- The query is still checked against the egress policy and forwarded upstream. Only a `NOERROR` response to an `A` or `AAAA` query for a `tcp`-matched name that holds a matching address record is replaced: the Actor gets one `A` or `AAAA` record with the name's fake address and a short TTL, so it connects to an address atunnel can map back to the name. Every other response reaches the Actor as it is, so a denied name is still `NXDOMAIN`, a name that does not exist still fails, and the `resolv.conf` search list keeps working.
- A response with a loopback, link-local or unspecified address is not replaced either: the Actor's connections to those never leave the sandbox, so a tunnel would not reach what the name points at.
- The fake address comes from the Actor's `fakeip.Map`, owned inside `atunnel` and persisted through `Tunnel.Checkpoint` and `Tunnel.Restore`, whether or not the gate is on. The map never gives an address to a second name.
- When the map has no address left for a new name, the upstream response is delivered as it is, as without DNS correlation: connections to the real addresses are tunneled by address, and the gateway decides on the SNI or Host. Reusing an address instead would send a client that kept it to another name. The map logs a warning the first time a pool runs out.

The above is the default: `--dns-egress-policy=enforce-in-atunnel` without `--doh-to-pep`.

#### Answers from the egress PEP

`dohhandler.go`: with `--doh-to-pep` the relay contacts no resolver. `Relay.ServeDoH()` creates a `Server` whose handler sends queries to the egress PEP and relays the answers.

- With `--dns-egress-policy=enforce-in-atunnel` the handler first checks each query against the Actor's egress policy, as above, and answers `NXDOMAIN` itself for a name the policy does not allow. With `enforce-in-pep` it holds no policy and sends every valid query to the PEP. `enforce-in-pep` without `--doh-to-pep` is rejected at startup.

- `Exchanger` sends one DNS message and returns the answer. The ateworker passes `Tunnel.ActorDNSExchanger`, which calls `egress.Proxy.ExchangeDNS`: a `GET /dns-query?dns=<base64url>` (RFC 8484) with `Accept: application/dns-message` on the Actor's pooled mTLS connection to the egress gateway. The gateway identifies the Actor by that certificate.
- The handler keeps `onRequestCommon()`'s validation and the UDP in-flight and TCP connection limits. It sends the query with ID 0, as RFC 8484 advises, and restores the Actor's ID on the answer.
- Only a `200` with `application/dns-message`, of at most 65,535 bytes, that answers the question asked is relayed. Anything else, an error, or no answer within 5 s becomes `SERVFAIL`. The PEP reports a blocked name as `NXDOMAIN` in a `200`, which the relay passes on.
- An `A` or `AAAA` answer for a name matched by a `tcp` rule gets a fake address, under the conditions in "Fake addresses". With `enforce-in-atunnel` the relay's policy says which names matched. With `enforce-in-pep` the PEP sets the response header `Ate-Dns-Correlate: true` on the answers for those names; without the header the answer is relayed as it is.
- An answer too large for the UDP client's advertised size is truncated to the question with `TC` set, and the client retries over TCP.

The decision and upstream resolution are in the egress gateway's Envoy module: `cmd/dataplane/envoy/dynamic-modules/egress-policy/README.md`.

#### Measuring the gateway's capacity

`benchmarking/doh` measures how many of these requests the gateway answers. See its README.
