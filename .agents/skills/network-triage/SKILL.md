---
name: network-triage
description: Finds which Agent Substrate networking component a network problem comes from. Use after the troubleshoot skill picks the networking area, or directly when requests to an actor fail with an error or timeout, an actor's outbound calls or DNS fail, networking pods aren't running, or an actor crashes on resume with a network error. Sorts the issue into setup, ingress, or egress, walks that path hop by hop, and names the component and root cause with evidence. Read-only.
---

# Network triage

Follow the rules, fact collection, known-issue search, and report format in
the [troubleshoot](../troubleshoot/SKILL.md) skill. This skill names the
networking component the problem comes from and its root cause.

Networking adds two rules:

1. **Read-only** also allows the scripts in `scripts/` and GETs on admin
   ports. Ask before an Envoy admin POST, such as `/logging` or
   `/runtime_modify`.
2. **Rule out hops in order.** If the evidence doesn't single out one component,
   list the hops you cleared and the data that would decide between the rest.

This skill covers the default Envoy dataplane. The agentgateway dataplane
(`ate-setup --atenet-dataplane=agentgateway`, `manifests/ate-install/components/agentgateway`)
runs one `agentgateway` container in both atenet-router and atenet-egress. It
replaces `envoy` and `atenet-router` in the router, and `envoy`, `ext-proc`, and
`sdsmint` in the egress gateway, so the Envoy and ext_proc steps don't apply.

## Components and root causes

The **component** is the networking piece where the request failed: Ingress
router, atunnel, DNS relay, Egress gateway, Credential provider, or Sandbox
network. It is the piece that returned the error or dropped the connection,
even when the cause is elsewhere: a 503 the ingress router returns because the
actor is `CRASHED` is component Ingress router, root cause ate-api-server. Each
reference file describes the components on its path. The component is none
only when no networking piece is involved, such as a worker that never
registers.

The **root cause** is why it failed: the component itself, or a cause outside
networking listed in [references/shared-causes.md](references/shared-causes.md).

## 1. Collect networking facts

On top of the facts in
[troubleshoot](../troubleshoot/SKILL.md#1-collect-facts) step 1, ask the user
for:

- Who was calling whom: a caller reaching an actor, or the actor reaching out,
  including DNS.
- The exact status code and body, or the client error text (curl output, TLS
  error, `Could not resolve host`).
- The sandbox class (`gvisor` or `microvm`).
- Networking changes just before it started, such as a new NetworkPolicy, a
  CNI change, or an egress policy edit.

The scripts in `scripts/` collect the evidence for each step. They only read,
print each command before its output, and keep going when one command fails.
`SINCE` sets how far back logs go (default `1h`), and `MAX_LINES` caps each log
section (default 200).

These scripts call `kubectl ate`: `cluster.sh` for workers, `ingress.sh` and
`egress.sh` for the actor, its logs, and its egress policy, and `setup.sh` and
`shared-causes.sh` when given an actor. When a `kubectl ate` call fails, the
script says so, skips the rest of its `kubectl ate` calls, and still collects
what `kubectl` can read. The actor's worker logs need `kubectl ate` to find
the worker. For the full evidence, ask someone with `kubectl ate` access to
run the script and send its output.

`cluster.sh` runs the cluster checks of troubleshoot step 1 and adds each
node's machine type, architecture, and zone. On GKE, pass the cluster name and
location to add the control plane version, the datapath, and the node pools:

```bash
scripts/cluster.sh [<gke-cluster> <gke-location>]
```

Networking depends on two of these facts:

- Kubernetes version of the control plane and of each node pool. Pod
  certificates need GKE 1.37, or 1.36 with the beta APIs enabled. On 1.36,
  nodes created before the APIs were enabled fail pod certificate mounts with
  `MountVolume.SetUp failed: unimplemented` until they are replaced.
- Platform and CNI. On GKE, `ADVANCED_DATAPATH` is Dataplane V2, which
  enforces NetworkPolicy. On the legacy datapath, NetworkPolicy is enforced
  only if `networkPolicy.enabled` is true. Elsewhere, find the CNI pods in
  `kube-system`.

## 2. Check setup

A component that isn't up looks like a request failure further down the path.
Check that first:

```bash
scripts/setup.sh [<atespace> <actor>]
```

Ready doesn't mean working: the router stays Ready when it can't reach
ate-api-server. If a pod isn't Running and Ready, the router logs health check
failures, or the actor is `CRASHED` with a network error in
`status.crash.message`, read [references/setup.md](references/setup.md). The
category is **setup**. A `CRASHED` actor without a network error isn't a setup
problem: triage the failing requests in step 3. For why it crashed, follow
[actor-lifecycle-triage](../actor-lifecycle-triage/SKILL.md).

## 3. Pick the direction

Each piece on the path writes its errors in its own form, so the first error
the user saw tells you where to start.

| First signal | Category | Start at |
|---|---|---|
| No HTTP response from the router: connection refused, or a TLS failure | ingress | ingress.md § Ingress router |
| A short `text/plain` body naming the actor, such as `actor … unavailable`, `error resuming actor …`, or `invalid actor reference` | ingress | ingress.md § Ingress router |
| An empty 500 or 504, or `upstream request timeout` after about 5 minutes | ingress | ingress.md § Ingress router |
| Envoy's `upstream connect error …` body, or a 503 after the router logged `Route ok` | ingress | ingress.md § atunnel (ingress) |
| The actor's DNS fails: `bad address`, `Could not resolve host`, NXDOMAIN, SERVFAIL | egress | egress.md § DNS relay |
| ping, UDP other than DNS, or the metadata server fails | egress | egress.md § Sandbox network |
| The actor's TCP connection opens, then closes with no data | egress | egress.md § atunnel (egress) |
| The actor gets an HTTP error from the gateway, such as 403 `egress denied`, or its TLS handshake fails | egress | egress.md § Egress gateway |
| Errors only on requests that inject a credential | egress | egress.md § Egress gateway, then § Credential provider |
| The actor's own error, and nothing fails on either path | none | Actor app |

[references/ingress.md](references/ingress.md) covers the ingress router and
atunnel (ingress). [references/egress.md](references/egress.md) covers the
sandbox network, the DNS relay, atunnel (egress), the egress gateway, and the
credential provider. Run the script at the top of the file first.

**When the request reaches the actor.** A caller's request can fail because of
the actor's own outbound call: an agent that can't reach its model API returns
an error to its caller. The ingress hop worked: the router logged `Route ok`,
and the actor's logs show the request arriving and its outbound call failing.
Both scripts print the actor's logs. Triage the outbound call: the category is
egress, and the caller's error is only evidence.

In that file, start at the row that matches what the caller saw. Confirm with the log line
before you name the component. Follow the hand-offs at the end of each section.
NetworkPolicy and pod certificates break hops in both directions; they are in
[references/shared-causes.md](references/shared-causes.md).

## 4. Check known issues

Follow [troubleshoot](../troubleshoot/SKILL.md#3-check-known-issues) step 3.
Search with the exact error text or log message, then the component and
symptom in plain words. `known-issues.sh` runs that step's searches for each
phrase: issues labeled `area/network`, then all issues, because not every
issue has a label, then merged PRs. `--view` prints one issue or PR with its
comments, and the merge commit of a merged PR.

```bash
scripts/known-issues.sh '<error text>' '<log message>' '<symptom in plain words>'
scripts/known-issues.sh --view <number>
```

The script uses `gh` when it is installed and logged in. Otherwise it calls the
GitHub API with `curl`, which allows 10 searches a minute, about three phrases.
Set `GITHUB_TOKEN` to raise that.

## 5. Known gaps

- atunnel has no metrics. Use logs. The DNS relay counts the actor's queries
  in `ate.dns.queries` by `ate.dns.decision` (`allowed` or `denied`), but not
  in v1.0.1 or earlier. A lookup of an allowed name also counts denials, for
  the search domains tried first, so compare the `denied` rate with its usual
  level.
- The egress gateway's ext_proc denials count in
  `atenet.router.route.duration` with `ate.router.outcome=denied`. A TLS
  connection refused at the ClientHello shows only in the `leg: clienthello`
  access log.
- The DNS relay logs neither a name the policy denies nor an upstream that
  doesn't answer. Compare the name with the egress policy.
- The worker logs at info. atunnel's stale-assignment reject and "egress not
  active" lines are debug only.
- The egress gateway's per-request logs (`leg: mitm`, `leg: cleartext`) keep
  only status 400 and above, response flags, non-OK gRPC, and a 1% sample.
  `POST /runtime_modify?access_log.min_status=0` on the `envoy` admin port
  (15000, loopback only, so port-forward to the pod) logs every request on
  that replica until the pod restarts. It changes state, so ask first. In
  v1.0.1 and earlier it answers 503 `No admin layer specified`. The CONNECT
  log (`[egress] authority=...`) and `leg: passthrough` record every tunnel.
  `leg: clienthello` records only connections that matched no filter chain
  (`NR`).
- The worker image has no shell, so `kubectl exec` into it doesn't work.

## 6. Report

Use the report format in [troubleshoot](../troubleshoot/SKILL.md#4-report),
with these lines added or filled in. Category and Component follow Area, and
Owner comes last:

```
Area:        networking
Category:    setup | ingress | egress
Component:   Ingress router | atunnel (ingress) | atunnel (egress) | DNS relay | Egress gateway | Credential provider | Sandbox network | none
Root cause:  the component itself, or a root cause from shared-causes.md
Cluster:     include the CNI, or the datapath on GKE
Owner:       area/network for any component, or the root cause's owner in shared-causes.md
```
