---
name: install-substrate
description: Installs or tears down Agent Substrate on a local kind cluster or points at the GKE installer. Use when setting up a dev cluster, deploying ate-system, installing a demo, or deleting an install.
---

# Install Agent Substrate

Prefer the repo's own installers. Do not invent manifests or helm charts.

Docs: [README quickstart](../../../README.md), [Operator install](../../../docs/guides/operator-install.md), [GKE guide](https://docs.cloud.google.com/kubernetes-engine/ai-ml/install-overview-substrate), [Upgrade](../../../docs/guides/upgrade.md).

## Prerequisites

- Go, `kubectl`, and Docker on the machine.
- For kind: a Linux host that will run many sandboxes should raise neighbor
  table thresholds (`net.ipv4.neigh.default.gc_thresh1/2/3` =
  `4096/16384/32768`); `hack/create-kind-cluster.sh` warns when they are still
  at the default of 1024.

## Local kind (development)

```bash
hack/create-kind-cluster.sh

# Required in every shell that runs ate-setup against this kind cluster
export ATE_INSTALL_KIND=true

go run ./cmd/ate-setup deploy ate-system --credential-provider='{"name":"k8s.io"}' \
  --ingress-allowed-spiffe-ids=spiffe://cluster.local/ns/ate-system/sa/atenet-client

go run ./cmd/ate-setup deploy demo counter
go install ./cmd/kubectl-ate
```

`{"name":"k8s.io"}` deploys the bundled credential provider with a default-deny
namespace policy. Grant an atespace access to Secret namespaces before
credential injection works; see
[egress credential injection](../../../docs/guides/egress-credential-injection.md#enable-it).

Smoke the counter demo:

```bash
kubectl ate create actor my-counter-1 -a ate-demo-counter --template counter
kubectl ate proxy actor my-counter-1 -a ate-demo-counter
# other terminal:
curl -X POST -i http://localhost:8000/
```

## Operator config document

Settings can come from a flag, an env var, or a `SubstrateInstall` document.
Operators own the document:

```bash
go run ./cmd/ate-setup deploy ate-system --config substrate-install.yaml
# or
ATE_CONFIG=substrate-install.yaml go run ./cmd/ate-setup deploy ate-system
```

Example: [docs/examples/substrate-install.yaml](../../../docs/examples/substrate-install.yaml).
Unrecognized keys are rejected. Full key list:
[Operator install](../../../docs/guides/operator-install.md).

## Partial redeploy and teardown

```bash
go run ./cmd/ate-setup deploy apiserver   # one component
go run ./cmd/ate-setup delete all         # core + demos
./hack/delete-kind-cluster.sh            # kind cluster + registry
```

List targets with `go run ./cmd/ate-setup` (no args).

## GKE

Follow the
[GKE Installation Guide](https://docs.cloud.google.com/kubernetes-engine/ai-ml/install-overview-substrate).
Installer source and options live in
[substrate-gke](https://github.com/ai-on-gke/substrate-gke). Do not reimplement
that installer in this repo.

## After install

- Day-to-day actor commands: [manage-actors](../manage-actors/SKILL.md) and
  [kubectl-ate](../kubectl-ate/SKILL.md).
- Problems with the install or a stuck actor: [troubleshoot](../troubleshoot/SKILL.md).
