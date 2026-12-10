# Helm charts

**Preview:** these charts support new installs only. Upgrades across minor releases are not supported yet, and the split into charts can change in 1.2.

The Helm charts install Agent Substrate, as an alternative to `ate-setup`. There are three charts. Install them in this order:

| Chart | Contents | Namespace |
|---|---|---|
| [`substrate-base`](substrate-base/README.md) | The CRDs and the pod certificate controller. One release serves the cluster. | Its own, such as `podcertificate-controller-system` |
| [`substrate-apiserver`](substrate-apiserver/README.md) | ate-api-server and ate-idp-server, with their RBAC and NetworkPolicies, and the NetworkPolicy of the bundled PostgreSQL | The namespace of the `substrate-runtime` release, such as `ate-system` |
| [`substrate-runtime`](substrate-runtime/README.md) | ate-controller, atelet, the atenet router, the atenet egress gateway, the credential provider, the SandboxConfigs, the RBAC and the other NetworkPolicies, including the default deny. `atenetDataPlane` selects `envoy` or `agentgateway`. The router and the egress gateway are optional. | Its own, such as `ate-system` |

Each chart README has the install steps and the values.

## Chart layout

Each chart has:

- `Chart.yaml` and `values.yaml`.
- `templates/`: the Kubernetes objects. `_helpers.tpl` holds the shared names, labels and image references.
- `tests/`: [helm-unittest](https://github.com/helm-unittest/helm-unittest) suites, with snapshots in `tests/__snapshot__`.
- `files/` (in `substrate-runtime`): configs that the templates render with `tpl` or `.Files.Get`.

## Generated files

`hack/update/chart-files.sh` copies these files from `manifests/ate-install`. Do not edit them by hand:

- The CRDs in `substrate-base/templates/ate.dev_*.yaml`.
- The controller Role in `substrate-runtime/templates/role.yaml`.
- The Envoy configs in `substrate-runtime/files/atenet-*-envoy-config.yaml`.
- The microVM SandboxConfig template in `substrate-runtime/files/sandboxconfig-microvm.yaml.tmpl`.

The agentgateway configs in `substrate-runtime/files/atenet-*-agw-config.yaml` are maintained by hand.

When a change to `manifests/ate-install` touches these files, run `hack/update/chart-files.sh`. `hack/update/codegen.sh` also runs it. `hack/verify/chart-files.sh` fails when the copies are out of date.

Other changes to `manifests/ate-install` or `ate-setup`, such as new flags, RBAC or volumes, must be made in the chart templates by hand. Nothing checks for this drift at this point. The plan is to reverse the direction and generate the `ate-setup` manifests from the charts, which removes the copies and the drift.

## Tests

- `hack/verify/helm.sh` runs `helm lint` and the helm-unittest suites with the versions in `hack/tools`. `hack/verify-all.sh` runs it, locally and on every PR.
- `hack/install-charts-kind.sh envoy|agentgateway` installs the charts on a kind cluster from `hack/create-kind-cluster.sh`. It uses the values in `hack/kind-chart-values`. With `VALUES_OVERLAY=hack/e2e-chart-values`, it also uses the values that the e2e suites need.
- `helm-e2e` installs the charts on kind and runs the e2e suites after merge, on the weekly schedule, and on PRs to release branches.
