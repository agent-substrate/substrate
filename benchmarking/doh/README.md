# DNS capacity benchmark for the egress gateway

With `--doh-to-pep`, atunnel sends actor DNS queries to the egress gateway as `GET /dns-query` requests, and the gateway's Envoy module answers them. See [DNS to the Egress PEP](../../docs/guides/dns-to-egress-pep.md).

This benchmark measures how many of those requests one gateway pod answers per second, and the CPU each one costs. A load pod sends them straight to the gateway over mTLS HTTP/2, as atunnel does. No actor, DNS relay or atunnel is in the path, so the result says nothing about the latency an actor sees.

## What it needs

- A cluster with Substrate installed from source and the egress demo deployed (`go run ./cmd/ate-setup deploy demo egress`). The gateway answers the requests whatever `--doh-to-pep` is set to.
- `KUBECONFIG` and `KUBECTL_CONTEXT` naming the cluster, and `KO_DOCKER_REPO` naming a registry it pulls from.
- A node for the load pod other than the gateway's, with CPU to spare. If the load pod runs out of CPU first, the result is the client's limit. To set a node aside, give it a label and a taint with the key `ate.dev/dohbench`, and pass the label in `DOHBENCH_NODE_SELECTOR`.

## Running it

```sh
benchmarking/doh/run.sh setup
DOHBENCH_NODE_SELECTOR='{"ate.dev/dohbench":"true"}' benchmarking/doh/run.sh all -o /tmp/doh-capacity
```

`setup` creates one actor that stays running, with an EgressPolicy that allows `kubernetes.default.svc.cluster.local`. It signs a client credential for that actor with the cluster's actor-identity CA, valid for 12 hours. The gateway refuses a credential for an actor that is not running.

`all` runs every case three times for 30 s each, then prints the median of each case as a table. `run.sh load` runs one case, and `run.sh table DIR` prints the table again.

## Cases

The load pod opens a number of HTTP/2 connections and keeps a fixed number of requests in flight on each: it sends the next request when an answer arrives. atunnel lets one actor have at most 64 UDP queries in flight, so one connection with 64 in flight is the most one actor produces. More connections stand for more actors.

Each case is a name, a load and a policy cache setting:

- Name. The policy does not allow `blocked.example.`, so the gateway answers `NXDOMAIN` without a lookup. It allows `kubernetes.default.svc.cluster.local.`, so the gateway looks that name up in the cluster's DNS.
- Load, as connections x in flight: 1 x 1, 1 x 64, 16 x 64, 32 x 64 and 64 x 64. Set `DOHBENCH_LOADS` to change it.
- Policy cache. On is the install default of 5 s, where Envoy answers from the actor's stored policy. Off is `0s`, where every request calls the ext_proc sidecar.

`all` edits the `atenet-egress` ConfigMap and restarts the gateway to switch the policy cache, and puts the cache back when it exits. `ate-setup`'s `--egress-pep-cache-ttl` sets the same value.

## Reading the table

- `lookups/s` counts requests answered `200`, which is every request that got a DNS answer. `not 200` counts the other answers, and `errors` the requests with no HTTP response.
- The CPU columns are averages over a run, in cores, from the kubelet's container metrics: the gateway's `envoy` and `ext-proc` containers, and the `kube-dns` pods.
- `Envoy µs/lookup` is Envoy's CPU time divided by the lookups it answered.
- `client CPU` is the load pod's own use, next to the number of CPUs it had. A row where the client is near its limit does not show the gateway's.

The gateway's ceiling is the load where `lookups/s` stops rising while Envoy's CPU is close to the number of worker threads it runs and the client's is not. For an allowed name the cluster's DNS can run out first; its column shows that.

## Results

Measured on GKE on 2026-12-22: one gateway pod on a `c3-standard-4` node (4 vCPU, Envoy with 4 worker threads), the load pod alone on a `c3-standard-8` node, `kube-dns` with two replicas. Each figure is the median of three 30 s runs. The cluster ran with the `EgressTCPHostnameRules` preview gate.

The `tcp` rows are an extra case that `all` does not run: an allowed name that only a `tcp` rule of the actor's policy names (`kube-dns.kube-system.svc.cluster.local.`, added to the policy by hand and run with `run.sh load`). The gateway resolves it like any allowed name and sets the `Ate-Dns-Correlate` header on the answer.

| Policy cache | Name | Connections x in flight | Lookups/s | p50 ms | p99 ms | Envoy CPU (cores) | Sidecar CPU (cores) | Cluster DNS CPU (cores) | Client CPU (cores of 8) | Not 200 |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| on | blocked | 1 x 1 | 4,700 | 0.20 | 0.37 | 0.34 | 0.00 | 0.01 | 0.29 | 0 |
| on | blocked | 1 x 64 | 34,100 | 1.9 | 3.0 | 0.96 | 0.01 | 0.01 | 1.7 | 0 |
| on | blocked | 16 x 64 | 62,400 | 14 | 39 | 3.2 | 0.09 | 0.01 | 3.3 | 0 |
| on | blocked | 32 x 64 | 53,500 | 34 | 114 | 3.1 | 0.11 | 0.01 | 3.0 | 0.2% |
| on | blocked | 64 x 64 | 47,000 | 51 | 413 | 2.9 | 0.13 | 0.01 | 2.7 | 0.7% |
| on | allowed | 1 x 1 | 2,800 | 0.34 | 0.58 | 0.30 | 0.00 | 0.19 | 0.18 | 0 |
| on | allowed | 1 x 64 | 23,700 | 2.6 | 4.2 | 1.1 | 0.01 | 1.2 | 1.2 | 0 |
| on | allowed | 16 x 64 | 42,700 | 18 | 80 | 3.1 | 0.10 | 1.8 | 2.4 | 0 |
| on | allowed | 32 x 64 | 35,400 | 43 | 302 | 3.0 | 0.13 | 1.5 | 2.1 | 0.4% |
| on | allowed | 64 x 64 | 31,500 | 69 | 1,070 | 2.8 | 0.16 | 1.4 | 1.9 | 1.1% |
| on | tcp | 1 x 1 | 2,800 | 0.34 | 0.58 | 0.30 | 0.00 | 0.19 | 0.19 | 0 |
| on | tcp | 1 x 64 | 23,400 | 2.7 | 4.2 | 1.1 | 0.01 | 1.2 | 1.2 | 0 |
| on | tcp | 16 x 64 | 43,600 | 12 | 80 | 3.2 | 0.09 | 1.8 | 2.4 | 0 |
| on | tcp | 32 x 64 | 37,600 | 34 | 275 | 3.0 | 0.13 | 1.6 | 2.2 | 0.3% |
| on | tcp | 64 x 64 | 32,600 | 92 | 880 | 2.8 | 0.17 | 1.4 | 1.9 | 1.0% |
| off | blocked | 1 x 1 | 380 | 2.5 | 5.3 | 0.17 | 0.35 | 0.01 | 0.03 | 0 |
| off | blocked | 1 x 64 | 1,800 | 32 | 101 | 0.48 | 1.01 | 0.01 | 0.11 | 0 |
| off | blocked | 16 x 64 | 1,600 | 350 | 1,400 | 0.61 | 0.98 | 0.01 | 0.12 | 0 |
| off | blocked | 32 x 64 | 660 | 63 | 2,930 | 1.3 | 0.44 | 0.01 | 0.49 | 92% |

With the cache off, the allowed and `tcp` rows are within about 10% of the blocked rows.

What limits each case:

- Blocked names, cache on. One connection uses one Envoy worker thread and gets about 34,100 lookups/s from it. The pod peaks at about 62,400 lookups/s with Envoy at 3.2 of the node's 4 vCPUs. The load pod is under half of its CPU.
- Allowed names, cache on. The pod peaks at about 42,700 lookups/s with Envoy at 3.1 vCPUs and `kube-dns` at 1.8. `kube-dns` varies between runs: on 2026-12-20 it ran out first, at about 31,500 lookups/s with Envoy at 2.1 vCPUs.
- A name with only a `tcp` rule costs the same as an allowed name at every load.
- Cache off. The sidecar handles every request on about one core, which gives about 1,800 lookups/s.
- More than 1,024 requests in flight. Envoy allows 1,024 concurrent calls to the sidecar. When the actor's cached policy expires, every request waiting at that moment calls the sidecar, and the calls above the limit fail with `500`. With the cache off almost every request above the limit fails. The benchmark sends all its requests as one actor; atunnel caps a real actor at 64 queries in flight.
