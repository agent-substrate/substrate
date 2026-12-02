---
name: manage-actors
description: Day-to-day Agent Substrate actor workflows: create atespaces and templates, create/resume/suspend/revert/delete actors, proxy requests, and manage snapshot tags. Use when operating actors on a working install. For stuck or CRASHED actors, use actor-lifecycle-triage instead.
---

# Manage actors

Actors, actor templates, tags, and atespaces live in the Substrate control plane
(PostgreSQL), not etcd. Use `kubectl ate`, not plain `kubectl get actor`.
WorkerPools are Kubernetes CRDs (`kubectl get workerpool` works).

Glossary: [docs/reference/glossary.md](../../../docs/reference/glossary.md).
CLI detail: [kubectl-ate](../kubectl-ate/SKILL.md) and
[docs/reference/kubectl-ate.md](../../../docs/reference/kubectl-ate.md).

## Core model

| Term | Meaning |
|---|---|
| Atespace | Isolation boundary; actors are `(atespace, name)` |
| ActorTemplate | Image + snapshot config; treat as immutable; golden snapshot by default |
| Actor | One instance; states include SUSPENDED, RESUMING, RUNNING, SUSPENDING, CRASHED |
| Tag | Durable snapshot copy of a suspended actor (or a golden snapshot) |
| WorkerPool | Warm worker pods (CRD); many actors multiplex onto fewer workers |

New actors start **SUSPENDED**. Resume (or inbound traffic through
`atenet-router`) moves them to RUNNING. The only exit from CRASHED is
`kubectl ate revert actor` (back to SUSPENDED at the last uploaded snapshot).

## Happy path (counter demo)

```bash
# atespace + template usually come from the demo install
kubectl ate create actor my-counter-1 -a ate-demo-counter --template counter
kubectl ate resume actor my-counter-1 -a ate-demo-counter
kubectl ate proxy actor my-counter-1 -a ate-demo-counter
curl -X POST -i http://localhost:8000/

kubectl ate suspend actor my-counter-1 -a ate-demo-counter
# optional: wait for snapshot upload
kubectl ate suspend actor my-counter-1 -a ate-demo-counter --mode=sync
```

## Create and update

```bash
kubectl ate create atespace <atespace>
kubectl ate create actor-template -f template.yaml
kubectl ate create actor <name> -a <atespace> --template <template>
kubectl ate create actor <name> -a <atespace> --template <template> --tag <tag>

kubectl ate update actor <name> -a <atespace> --template <new-template>
kubectl ate update actor <name> -a <atespace> --worker-selector=tier=paid,env=prod
kubectl ate update actor <name> -a <atespace> --worker-selector=""
```

Template shape and WorkerPool config:
[API configuration guide](../../../docs/reference/api-guide.md).

## Snapshots (tags)

```bash
kubectl ate create tag <tag> -a <atespace> --actor <actor> [--scope published]
kubectl ate update tag <tag> -a <atespace> --scope published   # or atespace
kubectl ate get tags -a <atespace>
kubectl ate delete tag <tag> -a <atespace>
```

Actor must be suspended before tagging from it.

## Inspect

```bash
kubectl ate get actors -a <atespace>
kubectl ate get actor <name> -a <atespace> -o yaml
kubectl ate get workers
kubectl ate top workers
kubectl ate logs actor <name> -a <atespace>
```

## Delete and revert

```bash
kubectl ate revert actor <name> -a <atespace>    # leave CRASHED
kubectl ate delete actor <name> -a <atespace>
kubectl ate delete actor-template <name> -a <atespace>
kubectl ate delete atespace <atespace>          # only when empty
```

## When something looks wrong

Do not guess. Use [troubleshoot](../troubleshoot/SKILL.md), then
[actor-lifecycle-triage](../actor-lifecycle-triage/SKILL.md) for one actor.
Stay read-only on the cluster until the user approves lifecycle changes.
