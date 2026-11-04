---
title: "Pluggable Egress Networking"
linkTitle: "Pluggable Egress Networking"
weight: 6
estimated_time: "10 mins"
card_icon: "fa-solid fa-shield-halved"
description: >
  Tunnel and authenticate outbound actor traffic over mTLS using Envoy or agentgateway.
---

# Egress Demo — Pluggable Egress Networking

This demo shows an Actor's outbound traffic being **transparently tunneled through an
egress gateway** and **authenticated by actor identity**, end to end. The same demo runs
with either Envoy or [agentgateway](https://agentgateway.dev/).

The Actor is a tiny service that accepts `{"url":"..."}`, performs an HTTP `GET`, and returns
the upstream response. The Actor believes it is dialing plain HTTP directly — but its egress is
intercepted and carried over mTLS to a gateway that verifies who is making the request.

## What it demonstrates

```text
  ┌─────────────────── worker pod ────────────────────┐
  │  Actor (gVisor)                                     │
  │  GET http://<dst-ip>:80/   (plain HTTP)             │
  │        │                                            │
  │        ▼  nftables REDIRECT                         │
  │  atunnel egress  ──(mTLS with the actor's own       │
  │        │            certificate + bare CONNECT)     │
  └────────┼────────────────────────────────────────────┘
           ▼
  ┌──────────── atenet-egress pod ───────────────────┐
  │  Egress Gateway                            │
  │    • downstream mTLS, trusted by actor-id CA      │
  │    • terminates HTTP CONNECT                      │
  │    • verifies Actor identity with the ATE API     │
  │    • forwards to the CONNECT authority            │
  │           │                                       │
  └───────────┼───────────────────────────────────────┘
              ▼
     real destination (the CONNECT authority, an IP:port)
```

1. **Guide 1 - gateway accepts CONNECT + mTLS.** `atenet-egress` terminates the actor's mTLS `CONNECT` and
  tunnels to the requested destination.
2. **Guide 2 — transparent interception.** `nftables` REDIRECTs actor TCP egress into `atunnel`,
   which wraps it in mTLS + `CONNECT`.
3. **Guide 3 — HTTP-only actors, identity carried by the certificate.** The Actor only dials plain
   HTTP. atunnel presents the actor's own certificate — minted per actor by ateapi off the
   actor-identity CA, carrying a `WorkerForActorIdentity` X.509 extension — and sends a bare `CONNECT`
  with no actor routing header at all.
4. **Identity authentication.** The gateway requires a client certificate signed by the
  actor-identity CA, so a non-actor client is refused at the handshake. It authorizes the
  certificate against the ATE API and rejects it unless the certified **UID** matches a real,
  `RUNNING` actor.
5. **Policy authorization.** What goes through the tunnel is checked against the Actor's
  `EgressPolicy`. Rules form an unordered set matched by hostname and dialed port specificity
  (never list position or dialed IP): exact hostnames beat suffix wildcards (`*.example.com`),
  which beat `"*"`, and an explicit port list beats `ports.all`. A request the gateway can read
  (cleartext HTTP, or TLS it terminates under an `https` rule) is checked per request against its
  `Host` header and dialed port (on `https`, the TLS SNI and dialed port must also match an `https`
  rule), and the request is sent to that checked host. TLS to a name no `https` rule covers is
  allowed only by a matching `tls_passthrough` rule. An Actor with no policy gets no tunnel at all.

## Choose a dataplane

The dataplane is selected when installing `ate-system`, not when installing this demo. Install as
in the [Quickstart](../../docs/get-started/quickstart.md),
[GKE Quickstart](../../README.md#gke-quickstart), or
[Operator Install Guide](../../docs/guides/operator-install.md); for agentgateway, add
`--atenet-dataplane=agentgateway` to `deploy ate-system`. The Actor, ActorTemplate, worker pool,
test, and manual walkthrough are otherwise the same.

| | Envoy | agentgateway |
| --- | --- | --- |
| Select with | `--atenet-dataplane=envoy` (default) | `--atenet-dataplane=agentgateway` |
| Egress routing | Dynamic forward proxy | Dynamic backend from CONNECT authority |
| Actor authentication | Co-located atenet `ext_proc` | Built-in `substrateEgress` policy |
| Configuration | Envoy bootstrap in `atenet-egress.yaml` | Static agentgateway ConfigMap overlay |
| Access log | Text beginning with `[egress]`, including actor SAN | Structured log including `substrate.connect.authority` |
| WebSocket egress | Carried over HTTP/1.1 | Carried over HTTP/1.1 |

The experimental additional egress `ext_proc` service currently requires Envoy; the installer
rejects that option with agentgateway rather than silently omitting it.

## Components

- **Egress app (`main.go`)**: the Actor. `POST /` fetches an HTTP(S) URL and returns the status,
  body, and observed protocol. `POST /websocket` probes a `ws` or `wss` origin; `POST /grpc` makes
  unary and streaming gRPC calls, described below; `POST /connect` sends a forward proxy an HTTP
  CONNECT, in the clear or over TLS, and returns its answer. `atenet-egress` denies inner HTTP
  `CONNECT` (`403 CONNECT egress is not supported`) on cleartext `http` and terminated `https`
  chains, so `/connect` only reaches an upstream through a `tls_passthrough` tunnel.
- **Egress gateway**: the `atenet-egress` Deployment. Envoy uses a co-located atenet `ext_proc`
  container started with `--mode=egress`; agentgateway uses its built-in `substrateEgress` policy
  and does not need that sidecar. The installer renders the matching configuration and container.
- **Egress opt-in**: `ate-api-server --default-egress-gateway-address=atenet-egress.ate-system.svc:443`
  (the default of `ate-setup --default-egress-gateway-address`). ateapi stamps the address onto every
  atelet `Run`/`Restore`, which turns on tunneled egress cluster-wide.
- **Egress policy**: the gateway denies by default, so the demo Actor needs an `EgressPolicy`
  before its fetches succeed. `kubectl ate create egress-policy` creates one from a manifest
  (step 3 below) and `kubectl ate get egress-policy` reads it back; the e2e suites create theirs
  with `e2e.EnsureEgressPolicy`. Wildcard `http` and `https` rules (`hostnames: ["*"]`) allow
  cleartext HTTP and intercepted HTTPS to any hostname.
- **Actor-identity trust**: the gateway mounts the `actor-id-ca-certs` Secret, a cert-only copy of
  the actor-identity CA root that `ate-setup` derives from `actor-id-ca-pool` (which also
  holds the CA signing key and is deliberately *not* mounted here).

## Prerequisites

- A Kubernetes cluster with Agent Substrate installed as in the
  [Quickstart](../../docs/get-started/quickstart.md) (with `ATE_INSTALL_KIND=true`
  exported in your shell on [kind](https://kind.sigs.k8s.io/)),
  [GKE Quickstart](../../README.md#gke-quickstart), or
  [Operator Install Guide](../../docs/guides/operator-install.md), with the
  dataplane [chosen above](#choose-a-dataplane). Egress is enabled by the ateapi
  flag above.
- `atenet-router` configured with
  `--ingress-allowed-spiffe-ids=spiffe://cluster.local/ns/ate-system/sa/atenet-client`
  (`ATE_INGRESS_ALLOWED_SPIFFE_IDS`, see
  [Ingress to actors](../../docs/guides/operator-install.md#ingress-to-actors))
  so `kubectl ate proxy actor` and the automated test can reach the demo actor.
- `kubectl` and `kubectl-ate` (`go install ./cmd/kubectl-ate`).

## Deploy the demo fixture

```bash
go run ./cmd/ate-setup deploy demo egress
```

For the microVM runtime, deploy `egress-microvm` instead
(`go run ./cmd/ate-setup deploy demo egress-microvm`).

The install applies the worker pool, creates the `ate-demo-egress` atespace and
the `egress` ActorTemplate (a substrate resource, not a CRD) through the ate
API, and blocks until the template's golden snapshot is built:

```bash
kubectl ate get actor-template egress -a ate-demo-egress
```

## Run the automated test (easiest)

```bash
./demos/egress/test-egress.sh
```

It detects the deployed dataplane, deploys an in-cluster HTTP target, creates and resumes an Actor,
then asserts:

- **positive** — a real Actor's egress reaches the target (`HTTP 200`) *through the gateway*
  (the target sees the gateway's IP as its client), and the gateway logs the CONNECT. Envoy's log
  includes the actor certificate SAN; agentgateway's structured log includes the authority;
- **negative** — a pod holding a valid *pod* identity but no actor certificate cannot open a
  tunnel at all: the gateway trusts the actor-identity CA, so the mTLS handshake is
  refused before any CONNECT is answered.

The script cleans up its test resources on exit unless `KEEP=1` is set in the
environment. Pass `--cleanup` to remove resources left behind by a `KEEP=1` run.

### HTTPS and WebSocket E2E tests

Both supported egress dataplanes intercept HTTPS policy traffic. The Actor
trusts the gateway through its projected CA bundle; the gateway verifies each
local test origin against the service-DNS CA. The [egress protocol test
runbook](../../docs/dev/mitm-egress-test-runbook.md) sets up this trust on Kind
and runs the HTTP, HTTPS, WebSocket, and delayed-restore tests.

## Manual walkthrough

```bash
# 1. An in-cluster target the Actor will fetch (any HTTP server works).
kubectl create namespace egress-target
kubectl -n egress-target create deployment whoami --image=traefik/whoami@sha256:c4717a8d1f0134a7444e24f881160e033991f23027c6c5a9a3f8fd22e70d1d44
kubectl -n egress-target expose deployment whoami --port=80
TARGET_IP=$(kubectl -n egress-target get svc whoami -o jsonpath='{.spec.clusterIP}')

# 2. Create and resume an Actor in the demo's atespace: --template
#    resolves the template by name within the actor's own atespace.
kubectl ate create actor egress-demo -a ate-demo-egress --template egress
kubectl ate resume actor egress-demo -a ate-demo-egress   # wait for ACTOR_STATE_RUNNING

# 3. Allow the Actor's egress; without a policy the gateway denies everything.
#    Wildcard hostnames allow cleartext HTTP on any port and HTTPS on 443
#    (intercepted by the gateway).
kubectl ate create egress-policy egress-demo -a ate-demo-egress -f - <<'EOF'
rules:
- http: {hostnames: ["*"], ports: {all: {}}}
- https: {hostnames: ["*"]}
EOF

# 4. Drive the Actor's egress through the ingress gateway. The gateway caches a
#    missing policy as deny for 10s (--egress-policy-cache-ttl), so a fetch tried
#    before step 3 keeps failing for up to that long after the policy appears.
kubectl ate proxy actor egress-demo 8000:80 -a ate-demo-egress &
PROXY_PID=$!
curl -s -X POST http://localhost:8000/ \
  -H 'Content-Type: application/json' \
  -d "{\"url\":\"http://${TARGET_IP}:80/\"}"
```

The URL in the JSON body selects the Actor's egress destination.

### What to observe

With Envoy:

```bash
# The egress gateway logs each tunneled CONNECT against the verified peer certificate:
kubectl -n ate-system logs deploy/atenet-egress -c envoy | grep '\[egress\]'
#   [egress] authority=<TARGET_IP>:80 peer_san=spiffe://substrate-actor.local/worker-for-actor/ate-demo-egress/egress-demo … code=200 …

# The co-located ext_proc sidecar logs the tunnel decision and per-request HTTP inspection:
kubectl -n ate-system logs deploy/atenet-egress -c ext-proc | grep -i 'egress tunnel opened\|egress denied'
#   egress tunnel opened: requests inside it are decided one by one  leg=egress actor=ate-demo-egress/egress-demo destination=<TARGET_IP>:80 sniRules=0
```

With agentgateway:

```bash
# The structured access log includes the CONNECT authority:
kubectl -n ate-system logs deploy/atenet-egress -c agentgateway \
  | grep 'substrate.connect.authority'
```

The `whoami` body shows `RemoteAddr: <atenet-egress pod IP>` — proof the request egressed
*through* the gateway rather than directly.

## gRPC over the same tunnel

`POST /grpc` with `{"target":"<ip>:<port>","message":"hello","streamCount":2,"bidiCount":2}` makes
the Actor dial that address as a cleartext-HTTP/2 gRPC server and return what came back:

```json
{
  "message": "hello",
  "stream": [{"message":"hello","index":0},{"message":"hello","index":1}],
  "bidi":   [{"message":"hello-0","index":0},{"message":"hello-1","index":1}],
  "code":   "OK"
}
```

Add `"tls":true` to dial the target over TLS. The server is verified against the Actor's roots.

One RPC per streaming shape, because each fails differently over a network path:

- **unary `Echo`** — always run. Its status arrives in trailers, *after* the response body, which
  is what `code` reports and what a path that dropped trailers or downgraded to HTTP/1.1 could not
  produce.
- **server-streaming `EchoStream`** — when `streamCount` is positive. Many frames over one
  held-open connection.
- **bidirectional `EchoBidi`** — when `bidiCount` is positive. The Actor sends each message only
  after reading the response to the previous one, then half-closes the request direction while the
  response direction is still open. A path that serialized the two directions hangs here rather
  than answering short.

The gateway terminates the `CONNECT` and relays opaque TCP, so all of this crosses it untouched. A
failed RPC answers `502` and still carries its gRPC code in the same field.

`internal/e2e/suites/networking` drives this endpoint against the `testserver` fixture's `grpc`
subcommand (`internal/e2e/fixtures/testserver`, deployed by `e2e.DeployServerPod` from the shared
server-pod manifest) in `TestActorEgressGRPC`, and over TLS under an `https` rule in
`TestActorEgressGRPCOverTLS`; the same fixture, or any h2c gRPC server reachable from the cluster,
works for a manual run.

## Notes / limitations

- The gateway **authenticates** identity (is this a real, running actor?) and **authorizes**
  destinations against the Actor's `EgressPolicy`. The same `ext_proc` can also replace a
  placeholder request header with an upstream credential on HTTPS an `https` rule allows — see
  [docs/guides/egress-credential-injection.md](../../docs/guides/egress-credential-injection.md).
- Identity comes entirely from the actor certificate: the atespace, actor name, and UID are read
  out of the `WorkerForActorIdentity` extension and the UID is matched against the live actor, so a
  certificate cannot survive its actor being deleted and recreated under the same name. Nothing
  the actor can write into the CONNECT contributes to the decision.

## Cleanup

```bash
kill "$PROXY_PID" 2>/dev/null || true
kubectl delete namespace egress-target --ignore-not-found
./demos/egress/test-egress.sh --cleanup
go run ./cmd/ate-setup delete demo egress
```
