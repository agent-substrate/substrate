# Helm charts

**Preview:** the chart supports new installs only. An upgrade from 1.1 to 1.2 is not supported.

The [`substrate`](substrate/README.md) chart installs Agent Substrate in one release, as an alternative to `ate-setup`. It has the CRDs, the pod certificate controller, ate-api-server, ate-idp-server, ate-controller, atelet, the atenet router and egress gateway, the credential provider, the RBAC, the NetworkPolicies and a bootstrap Job. podcertificate-controller runs in its own namespace, `podcertificate-controller-system` by default. Everything else runs in the release namespace, such as `ate-system`.

The chart README has the install steps and the values. [`examples/substrate-dev`](../examples/substrate-dev/README.md) is a wrapper chart for development, with PostgreSQL and RustFS. It is not published.

## Chart layout

The chart has:

- `Chart.yaml` and `values.yaml`.
- `README.md.gotmpl`: the template of `README.md`. Edit it, not `README.md`.
- `values-example.yaml`: an example values file that Helm does not load. `tests/values_example_test.yaml` renders the chart with it.
- `CHANGELOG.md`: the user-visible changes to the chart.
- `templates/`: the Kubernetes objects. `_helpers.tpl` holds the shared names, labels and image references.
- `tests/`: [helm-unittest](https://github.com/helm-unittest/helm-unittest) suites, with snapshots in `tests/__snapshot__`.
- `files/`: configs that the templates render with `tpl` or `.Files.Get`.

## Changelog

Add each user-visible chart change to `substrate/CHANGELOG.md`, under `Unreleased`, in the same PR. A user-visible change is a new, renamed or removed value, a changed default, a change to the rendered objects, or a new upgrade step. At a release, rename `Unreleased` to the release version.

## Generated files

`hack/update/chart-files.sh` copies these files from `manifests/ate-install`. Do not edit them by hand:

- The CRDs in `substrate/templates/ate.dev_*.yaml`.
- The controller Role in `substrate/templates/role.yaml`.
- The Envoy configs in `substrate/files/atenet-*-envoy-config.yaml`.
- The gVisor SandboxConfig in `substrate/files/sandboxconfig-gvisor.yaml`.
- The microVM SandboxConfig template in `substrate/files/sandboxconfig-microvm.yaml.tmpl`.

It also copies `pkg/postgressetup/setup.sql` to `../examples/substrate-dev/files/postgres-setup.sql`.

The agentgateway configs in `substrate/files/atenet-*-agw-config.yaml.tpl` are maintained by hand.

When a change to `manifests/ate-install` touches these files, run `hack/update/chart-files.sh`. `hack/update/codegen.sh` also runs it. `hack/verify/chart-files.sh` fails when the copies are out of date.

Other changes to `manifests/ate-install` or `ate-setup`, such as new flags, RBAC or volumes, must be made in the chart templates by hand. Nothing checks for this drift at this point. The plan is to reverse the direction and generate the `ate-setup` manifests from the charts, which removes the copies and the drift.

`hack/update/helm-docs.sh` generates `substrate/README.md` with [helm-docs](https://github.com/norwoodj/helm-docs), from `substrate/README.md.gotmpl` and the values table. A comment that starts with `# --` in `values.yaml` describes the value below it. A comment on a map, such as `resources`, describes the whole map. The script fails when a value has no description. After you change `values.yaml` or the template, run it. `hack/verify/helm-docs.sh` fails when `README.md` is out of date.

## Tests

- `hack/verify/helm.sh` runs `helm lint` and the helm-unittest suites of the chart and of `examples/substrate-dev`, with the versions in `hack/tools`. `hack/verify-all.sh` runs it, locally and on every PR.
- `hack/install-charts-kind.sh envoy|agentgateway` installs `examples/substrate-dev` on a kind cluster from `hack/create-kind-cluster.sh`. It uses the values in `hack/kind-chart-values`. With `VALUES_OVERLAY=hack/e2e-chart-values`, it also uses the values that the e2e suites need.
- `helm-e2e` installs the chart on kind and runs the e2e suites after merge, on the weekly schedule, and on PRs to release branches.
- `byo-ingress-e2e-chart` installs the chart on kind without the router and runs ingress tests through a router in another namespace, on PRs that change its paths.
