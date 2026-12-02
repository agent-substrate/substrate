---
name: kubectl-ate
description: Uses the kubectl-ate CLI and the ate-api-server gRPC control plane. Use when installing the CLI, listing or mutating Substrate resources, proxying an actor, authenticating, or wiring a client to the API. Substrate has no first-party agent SDK; clients use this CLI or the public gRPC/CRD APIs.
---

# kubectl-ate and the control-plane API

## Install the CLI

```bash
go install ./cmd/kubectl-ate
# or during development:
go run ./cmd/kubectl-ate <command>
```

Kubernetes recognizes the `kubectl-ate` binary as `kubectl ate …`.

Full reference: [docs/reference/kubectl-ate.md](../../../docs/reference/kubectl-ate.md).

## How it connects

By default the CLI reads kubeconfig, finds `ate-api-server` pods, and
port-forwards a temporary tunnel. Pass `--endpoint` to skip the tunnel (for
example from a pod in a namespace labeled `ate.dev/api-access=true`).

Auth: `--token-file` for a bearer token, or `-` for stdin. Default is a token
for the shared `ate-client` ServiceAccount. People/CI/OIDC setup:
[Authentication](../../../docs/guides/authentication.md). Access roles:
[Authorization](../../../docs/guides/authorization.md).

Global flags worth knowing: `--output`/`-o` (`table|json|yaml`), `--preview`,
`--trace`, `-v`, `--context`, `--kubeconfig`, `--version`.

## Commands

| Area | Examples |
|---|---|
| Get | `kubectl ate get actors -a <atespace>`, `get actor <n> -a <a> -o yaml`, `get workers`, `get atespaces`, `get actor-templates -a <a>`, `get tags -a <a>` |
| Create | `create atespace`, `create actor-template -f …`, `create actor … --template …`, `create tag … --actor …` |
| Lifecycle | `resume actor`, `suspend actor [--mode=sync]`, `revert actor`, `delete actor` |
| Proxy | `proxy actor <n> -a <a>` (default local `:8000`), or `proxy actor <n> 8000:80 -a <a>` |
| Logs / top | `logs actor …`, `top workers` |
| Update | `update actor --template …`, `update actor --worker-selector=…`, `update tag --scope …` |
| Admin | `kubectl ate admin …` (debugging; see `--help`) |

Actors, workers, and actor templates are **not** Kubernetes CRDs. Plain
`kubectl get actor` returns nothing. WorkerPools and SandboxConfigs are CRDs.

## gRPC and CRD APIs

There is no Substrate agent SDK. Integrations call:

1. **ate-api-server gRPC** — public API under `api/ateapi/v1` (`ateapi.proto`).
   Doc comments there feed the site API reference.
2. **Kubernetes CRDs** — WorkerPool, SandboxConfig, and related types under
   `api/infra/k8s/ate/v1`.

Human-oriented guides:

- [API configuration](../../../docs/reference/api-guide.md) (templates, pools, volumes, secrets)
- [API reference](../../../docs/reference/api.md) (generated from protos/CRDs)
- [API style](../../../docs/api-style-guide.md) / [validation](../../../docs/api-validation.md) before changing APIs

When writing a client, prefer the same resource names and field meanings the
CLI uses. Do not invent parallel resource models.

## Tracing

Kind installs ship Jaeger in `otel-system`:

```bash
kubectl port-forward -n otel-system svc/jaeger 16686:16686 &
kubectl ate get actor my-counter-1 -a ate-demo-counter --trace
```

## Related skills

- Install a cluster: [install-substrate](../install-substrate/SKILL.md)
- Day-to-day actor flows: [manage-actors](../manage-actors/SKILL.md)
- Stuck actors / failed installs: [troubleshoot](../troubleshoot/SKILL.md)
