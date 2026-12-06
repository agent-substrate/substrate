# Actor Networking: Ingress, Egress, and the Per-Actor Namespace

How a request reaches a running actor, how an actor's own outbound traffic
leaves the cluster, and the fixed addressing scheme that makes both work the
same way regardless of which sandbox runtime is actually hosting the actor.

![Actor networking diagram](assets/actor-networking.svg)

## The shared contract: one address, every actor, every runtime

`internal/ateworker/actornet/net.go` defines a fixed point-to-point `/30`
that every actor's network namespace uses, no matter which worker created
it:

| Name | Value | Role |
|---|---|---|
| `HostVethAddr` | `169.254.17.1/30` | The gateway side, inside the actor's own netns |
| `ActorVethAddr` / `ActorVethIP` | `169.254.17.2/30` | The actor side, inside the same netns |
| `ActorHTTPUpstream` | `http://169.254.17.2:80` | What `atunnel` proxies ingress requests to |

This is the entire contract between `atunnel` (generic, identical across
every worker) and whatever actually hosts the actor: be reachable at
`169.254.17.2:80` inside the actor's own network namespace. Nothing above
this line cares how that's arranged underneath.

## The two ways the gateway side gets realized

Both existing workers put a device on the gateway address
(`169.254.17.1`) inside the actor's netns, but a different kind of device,
because what's on the other end is different:

- **gVisor** (`ateworker-gvisor`): a **veth pair**. The sandboxed actor
  process is a real process the kernel can route to directly, so a plain
  virtual ethernet pair between the worker's side and the actor's netns is
  enough. A random MAC is fine here — there's no VM state that could freeze
  it.
- **microVM / Cloud Hypervisor** (`cmd/ateworker-microvm/net.go`,
  `setupActorTap`): a **tap device**, not a veth. The tap is created inside
  the actor's netns and takes the gateway address itself; its raw file
  descriptors are then handed to the VMM as the backing for the guest's own
  virtual NIC. The guest OS configures its interface with the actor-side
  address and a **fixed, deterministic MAC** — fixed specifically because a
  Cloud Hypervisor snapshot freezes guest state including the MAC, and
  restoring against a tap with a fresh random one would break it.

Either way, once the device is up, a packet sent to `169.254.17.2:80` from
outside the namespace lands on whatever's bound to that address inside it —
the mechanism is interchangeable as long as the fixed addressing contract
holds.

## `atunnel`: what it actually runs

One `atunnel.Start(ctx, cfg, actornet.ActorHTTPUpstream, meter)` call, made
identically by every worker (`internal/atunnel/tunnel.go`), builds four
pieces:

1. **Ingress** (`ingress.Server`) — two listeners, `:443` (HTTPS) and
   `:8443` (mTLS CONNECT), both authenticated against a configured SPIFFE
   client identity (the router, by default). A request that passes
   authentication gets proxied to `ActorHTTPUpstream`.
2. **Egress** (`egress.Proxy`) — a **transparent intercept**: the node's own
   iptables/nftables rules redirect an actor's outbound TCP to a local
   listener (`:15001` by default), and `linuxsys.TCPOriginalDestination`
   recovers what the actor was actually trying to reach. The proxy then
   re-opens that connection outbound through a remote egress gateway,
   presenting a short-lived **per-actor certificate** fetched from atelet.
3. **DNS relay** — answers the actor's DNS queries from inside its own
   netns, which is where DNS egress policy (allow/deny specific domains) is
   enforced, before egress ever attempts the connection.
4. **The atelet TLS client** — a separate mTLS connection, in the opposite
   direction from `worker.sock`: this is the *worker calling atelet*, to
   fetch and renew actor certificates and egress policy, not atelet calling
   the worker.

## Two independent channels to atelet — easy to conflate

- `worker.sock` (unix-socket gRPC, see the worker-communication notes) —
  **atelet calls the worker**, to manage an actor's lifecycle (`Run`,
  `Stop`, etc).
- `atunnel`'s `ateletTLS` connection — **the worker calls atelet**, as a
  credential and policy source for the tunnel.

Same two parties, opposite initiators, unrelated purposes.

## Where the code lives

| Concern | File |
|---|---|
| Fixed addressing constants | `internal/ateworker/actornet/net.go` |
| `atunnel` wiring (ingress, egress, DNS relay, atelet TLS) | `internal/atunnel/tunnel.go` |
| Ingress server | `internal/atunnel/ingress/` |
| Egress proxy | `internal/atunnel/egress/` |
| DNS relay | `internal/atunnel/dns/` |
| gVisor's veth setup | `cmd/ateworker-gvisor/` (networking file) |
| microVM's tap setup | `cmd/ateworker-microvm/net.go` (`setupActorTap`) |
| Worker call site (identical across workers) | each `cmd/ateworker-*/main.go`, the `atunnel.Start(...)` call |
