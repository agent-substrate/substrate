# E2E testing

```shell
$ source .ate-dev-env.sh
$ go test -v ./internal/e2e/suites/... -args --e2e
```

## Principles

* Keep it simple -- use go test for the harness.
* e2e tests live under `internal/e2e/suites/<suite>`. Suites that should not
  run on the default blocking PR path live directly under `internal/e2e/`
  instead:
  * `internal/e2e/upgrade` upgrades the cluster it runs on
    (`.github/workflows/upgrade-e2e.yaml` runs it).
  * `internal/e2e/demowalkthrough` exercises the bundled demo READMEs under
    `demos/` (`hack/run-e2e-kind.sh ./internal/e2e/demowalkthrough` on Kind, or
    `hack/run-e2e.sh ./internal/e2e/demowalkthrough` against another cluster).
  * `internal/e2e/byoingress` needs an install without `atenet-router` that
    gives the suite's router the role `ingress_router` and names it as the
    ingress client of the workers.
    `.github/workflows/byo-ingress-e2e.yaml` runs it.
* Each suite should implement TestMain using e2e.RunTestMain()
  * e2e tests will be skipped for ordinary unit tests unless the `--e2e` flag
    is set e.g. `go test ./internal/e2e/suites/... -args --e2e`
* Helper libraries live under `internal/e2e`
* Setup and Teardown are on a per-component basis and the component's
  author's responsibility.

## Preconditions

The e2e tests assume you have a cluster set up with Agent Substrate installed
with the `--e2e-tuning` component, for example via
`go run ./cmd/ate-setup deploy ate-system --e2e-tuning --credential-provider='{"name":"k8s.io"}'`
(add `--kind` for a local Kind cluster).
The egress credential injection suite needs that bundled provider, which is
what CI installs on the envoy lane; see `internal/e2e/suites/egresscredinject`.

## Sandbox classes

The suites are runtime-agnostic: the same tests run against gVisor and against
the microVM (kata + cloud-hypervisor) sandbox class. `E2E_SANDBOX_CLASS`
selects which, by repointing every fixture at its variant --- see
`e2e.CounterFixture`, `e2e.EgressFixture` and `e2e.RenderFixtureManifest` in
[sandbox.go](sandbox.go). Unset means gVisor.

```shell
# gVisor (the default), against the counter and egress demos
$ hack/run-e2e-kind.sh -v -args --no-color

# microVM, against the counter-microvm and egress-microvm demos
$ E2E_SANDBOX_CLASS=microvm hack/run-e2e-kind.sh -v -args --no-color
```

The microVM lane needs its fixtures installed first, which also needs a node
with `/dev/kvm` (`hack/create-kind-cluster.sh` detects one and labels the node):

```shell
$ go run ./cmd/ate-setup --kind deploy demo counter-microvm # counter-microvm
$ go run ./cmd/ate-setup --kind deploy demo egress-microvm  # egress-microvm
```

A handful of knobs override the class defaults, mostly for a cluster that
installs the fixtures elsewhere: `E2E_SUBSTRATE_TEMPLATE_ATESPACE` /
`E2E_SUBSTRATE_TEMPLATE_NAME` / `E2E_SUBSTRATE_POOL_NAMESPACE` /
`E2E_SUBSTRATE_POOL_NAME` point the counter fixture somewhere else, and
`E2E_TEMPLATE_READY_TIMEOUT` replaces the golden-snapshot budget (90s on
gVisor, 10m on microVM, where the golden is a cloud-hypervisor cold boot plus
a checkpoint). The upgrade suite runs `ate-setup` with `--config
$E2E_ATE_SETUP_CONFIG` when it is set, and otherwise with `--kind`, which
`E2E_ATE_SETUP_FLAGS` replaces. With a record of pre-built images, it rolls the
pool to the worker image for its sandbox class at the record's tag.

## Settings

The installer reads these settings in addition to those in
[docs/guides/operator-install.md](../../docs/guides/operator-install.md#settings), through the same
flag, environment variable, and configuration document channels:

* `e2e.tuning` layers `manifests/ate-install/components/e2e` over control
  plane and data plane applies, configuring short atelet snapshot delays for
  end-to-end test runs.
* `e2e.envoyConcurrency` sets the worker thread count (`--concurrency`) of the
  Envoy container in `atenet-egress`; `0` leaves the manifest unchanged. The
  [nighthawk egress benchmark](../../benchmarking/nighthawk-egress/README.md)
  sets it to `1` to measure single-CPU Envoy performance.

| Key                    | Environment variable        | Flag                      | Default | Applies to |
|------------------------|-----------------------------|---------------------------|---------|------------|
| `e2e.envoyConcurrency` | `E2E_ATE_ENVOY_CONCURRENCY` | `--e2e-envoy-concurrency` | `0`     | (global)   |
| `e2e.tuning`           | `ATE_INSTALL_E2E_TUNING`    | `--e2e-tuning`            | `false` | (global)   |

## Preview features

Tests of a preview feature start with `e2e.RequirePreview(t, preview.Gate...)`,
which skips them unless the `--preview` flag names that gate. It takes the same
syntax as `ATE_PREVIEW` and should match what the cluster was installed with:

```shell
$ hack/run-e2e-kind.sh -v -args --no-color --preview=ALL
```

Unset or empty means no gates. CI must pass it, even if only as empty, so a
lane that forgets cannot silently skip every preview test; see
[preview.go](preview.go).

## GCS-only suites

`internal/e2e/suites/snapshotcredentials` runs only against an install that
stores snapshots in GCS, which it reads from the objectstore-plugin sidecar on
ate-api-server, and skips on any other backend, such as the kind lane's
S3-compatible service. A lane that is meant to be GCS sets
`E2E_REQUIRE_GCS=true`, which turns that skip into a failure, so a lane
misconfigured as S3 cannot pass by running nothing.

## Multi-node tests

Tests that move an actor between nodes start with `e2e.RequireMultiNode`, which
skips unless at least two Ready, schedulable nodes run a Ready `atelet` pod. It
assumes any cluster with two or more such nodes has at least two
same-architecture nodes eligible to run workers for the sandbox class under
test. A multi-node lane sets `E2E_REQUIRE_MULTI_NODE=true`, turning that skip
into a failure so a single-node misconfiguration cannot pass by skipping them;
see [nodes.go](nodes.go).

## After a failure

A suite deletes the namespaces it created only when it passed. A failed run
keeps them, because the failure is usually explained inside a worker pod (the
worker logs, and for a microVM worker the guest's console tail), and deleting
the namespace takes those pods with it:

```shell
$ kubectl logs -n <kept-namespace> <worker-pod>
```

Nothing reclaims them afterwards, and each namespace holds a WorkerPool's worth
of running pods, so clean up once you are done reading:

```shell
$ hack/cleanup-e2e.sh   # deletes every namespace labeled ate.dev/e2e
```

## Creating a new test suite

Copy `testmain_test.go` from `internal/e2e/suites/example` into your new suite. It will
look like this:

```go
func run(m *testing.M) int {
	Setup()
	defer Teardown()
	// return allows the deferred Teardown to run.
	return e2e.RunTestMain(m)
}

func TestMain(m *testing.M) { os.Exit(run(m)) }
```

This will handle the standard flags and checks for running an e2e test suite.
