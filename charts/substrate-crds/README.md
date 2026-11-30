# substrate-crds

Helm chart for installing the Agent Substrate CRDs.

Install this chart before the `substrate` and `substrate-atelet` charts:

```bash
helm upgrade --install substrate-crds ./charts/substrate-crds
```

Then install the other charts as described in the
[substrate chart README](../substrate/README.md).

The CRD YAMLs in `templates/` mirror `manifests/ate-install/generated/`.
`hack/update/chart-files.sh` writes them, and `hack/verify/chart-files.sh`
checks them.
