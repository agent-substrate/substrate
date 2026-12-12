---
title: "Quickstart & Installation"
linkTitle: "Quickstart"
weight: 2
aliases:
  - "/docs/getting-started/"
description: >
  Install kubectl-ate to connect to an existing cluster, or deploy Agent Substrate on a local kind cluster and invoke your first stateful actor.
---

# Quickstart & Installation

Connect the `kubectl-ate` CLI to an existing Agent Substrate cluster, or deploy the control plane and the stateful **Counter** sample application on a local [kind](https://kind.sigs.k8s.io/) cluster.

> [!NOTE]
> **Prerequisites:**
>
> - **Existing cluster (client only):** [`kubectl`](https://kubernetes.io/docs/tasks/tools/) configured against a Kubernetes 1.37+ cluster (or 1.36 with `PodCertificateRequest` and `ClusterTrustBundle` enabled; see [Cluster requirements](../guides/operator-install.md#cluster-requirements) and check with `kubectl config current-context`). Building `kubectl-ate` from source also requires [Go](https://go.dev/doc/install) with `$(go env GOBIN)` (or `$(go env GOPATH)/bin` when `GOBIN` is unset) on `$PATH`.
> - **Local `kind` cluster:** [Go](https://go.dev/doc/install), [`kubectl`](https://kubernetes.io/docs/tasks/tools/), and [Docker](https://www.docker.com/) ([`kind`](https://kind.sigs.k8s.io/) is managed automatically via Go). A Linux host that will run more than about a thousand sandboxes also needs a larger kernel neighbor table (`net.ipv4.neigh.default.gc_thresh1/2/3` = 4096/16384/32768); `hack/create-kind-cluster.sh` warns when the host is at the default of 1024.

## Connect to an existing cluster

If Agent Substrate is already installed on your cluster, you only need the `kubectl-ate` CLI plugin.

### 1. Install `kubectl-ate`

Download a prebuilt static binary from [GitHub Releases](https://github.com/agent-substrate/substrate/releases), verify its checksum, and install it into `~/.local/bin`:

<div class="code-tabs">
<div class="code-tab" data-tab="Linux" data-persist="linux">

```bash
ARCH=$(uname -m | sed 's/x86_64/amd64/;s/aarch64/arm64/')
BIN="kubectl-ate-linux-${ARCH}"
BASE="https://github.com/agent-substrate/substrate/releases/latest/download"
curl -fsSLO "${BASE}/${BIN}" &&
curl -fsSLO "${BASE}/${BIN}.sha256" &&
sha256sum -c "${BIN}.sha256" &&
mkdir -p ~/.local/bin &&
install -m 0755 "${BIN}" ~/.local/bin/kubectl-ate &&
rm -f "${BIN}" "${BIN}.sha256"
```

</div>
<div class="code-tab" data-tab="macOS" data-persist="macos">

```bash
ARCH=$(uname -m | sed 's/x86_64/amd64/;s/aarch64/arm64/')
BIN="kubectl-ate-darwin-${ARCH}"
BASE="https://github.com/agent-substrate/substrate/releases/latest/download"
curl -fsSLO "${BASE}/${BIN}" &&
curl -fsSLO "${BASE}/${BIN}.sha256" &&
shasum -a 256 -c "${BIN}.sha256" &&
mkdir -p ~/.local/bin &&
install -m 0755 "${BIN}" ~/.local/bin/kubectl-ate &&
rm -f "${BIN}" "${BIN}.sha256"
```

</div>
</div>

Make sure `~/.local/bin` is on your `PATH` (for example, `export PATH="$HOME/.local/bin:$PATH"`). To build from source instead, see [Running the CLI](../reference/kubectl-ate.md#running-the-cli).

### 2. Verify cluster connectivity

Check the CLI install, confirm your active kubeconfig context points at the Substrate cluster, and list atespaces:

```bash
kubectl ate --version
kubectl config current-context
kubectl ate get atespaces
```

`kubectl ate` discovers `ate-api-server` from your active kubeconfig context and opens a temporary port-forward tunnel automatically. For non-admin RBAC or authenticating with `--token-file`, see [People running `kubectl ate`](../guides/authentication.md#people-running-kubectl-ate).

## Deploy a local `kind` cluster

### 1. Clone the repository

Clone the repository (if you haven't yet) and `cd` to it:

```bash
git clone https://github.com/agent-substrate/substrate.git
cd substrate
```

### 2. Deploy Agent Substrate & Create an Actor

Run the following commands from the repository root to provision a local `kind` cluster, install Agent Substrate, and create a `counter` actor:

```bash
# 1. Create a local kind cluster and image registry (IPv4; IP_FAMILY=dual|ipv6 overrides)
hack/create-kind-cluster.sh

# 2. Target the local kind cluster in every shell that runs ate-setup
export ATE_INSTALL_KIND=true
# IPv6-only clusters require IPv6 actor networking.
# export ATE_PREVIEW=ActorIPv6

# 3. Install Agent Substrate, PostgreSQL, and snapshot storage (rustfs)
go run ./cmd/ate-setup deploy ate-system --credential-provider='{"name":"k8s.io"}' \
  --ingress-allowed-spiffe-ids=spiffe://cluster.local/ns/ate-system/sa/atenet-client

# 4. Deploy the Counter sample application
go run ./cmd/ate-setup deploy demo counter

# 5. Build kubectl-ate from this checkout (skip if installed from a release above)
go install ./cmd/kubectl-ate

# 6. Create a stateful actor and serve a local proxy on port 8000
kubectl ate create actor my-counter-1 -a ate-demo-counter --template counter
kubectl ate proxy actor my-counter-1 -a ate-demo-counter
```

> [!IMPORTANT]
> `{"name":"k8s.io"}` deploys the bundled credential provider with an empty, default-deny namespace policy. Before an actor can have a credential injected, grant its atespace the namespaces whose Secrets it may read; see [Egress Credential Injection](../guides/egress-credential-injection.md#enable-it).

> [!IMPORTANT]
> An IPv6-only kind cluster needs working DNS and outbound HTTPS from its worker Pods to every sandbox asset URL. The default gVisor configuration uses `storage.googleapis.com`. Kind configures IPv6 Pod and Service addresses but does not provide public IPv6 routing or NAT64. Configure native IPv6 egress, NAT64, or an HTTP proxy before installing Substrate.

**Teardown:** When finished, remove the local cluster and registry with:

```bash
./hack/delete-kind-cluster.sh
```

### 3. Snapshot & Telemetry Configuration

In `kind`, snapshots are stored in the in-cluster S3-compatible `rustfs` service (`BUCKET_NAME=ate-snapshots`), and telemetry exports to the local OpenTelemetry Collector (`manifests/ate-install/kind/ate-otel-config.yaml`):

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: ate-otel-config
  namespace: ate-system
data:
  OTEL_EXPORTER_OTLP_ENDPOINT: http://opentelemetry-collector.otel-system.svc:4317
  OTEL_METRIC_EXPORT_INTERVAL: "10000"
  OTEL_METRIC_EXPORT_TIMEOUT: "10000"
  OTEL_LOGS_EXPORTER: otlp
---
# ActorTemplate snapshotConfig from the counter demo
snapshotConfig:
  preferredFidelity: SNAPSHOT_FIDELITY_MEMORY
```

The template sets no `storageLocation`, so its snapshots go under ate-api-server's `--snapshot-location`. The kind profile points that at the local `rustfs` bucket, `gs://ate-snapshots/`.

### 4. Verify Your Running Actor

With `kubectl ate proxy actor` running in your first terminal, open a **second terminal** and send an HTTP `POST` request to wake and increment your actor:

```bash
curl -X POST -i http://localhost:8000/
```

Run the `curl` command several times—each request routes to `my-counter-1` and increments its stateful in-memory counter. When the actor becomes idle, Substrate checkpoints its memory and filesystem state to storage and releases the worker Pod; the next `curl` request automatically resumes the actor in under 500ms with its counter state intact.

> [!TIP]
> **Running on Google Kubernetes Engine (GKE)?** Follow the official [GKE Installation Guide](https://docs.cloud.google.com/kubernetes-engine/ai-ml/install-overview-substrate).
