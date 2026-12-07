# Filestore agent volumes

This sets up [Filestore agent volumes](https://docs.cloud.google.com/filestore/docs/agent-substrate)
as the storage backend: a volume pool, the Filestore CSI driver and the
ExternalVolumeClass that the scenarios use.

## Prerequisites

Volume pools are a preview, so ask the Filestore team to allowlist your
project before you create a pool. In a project that is not set up, a pool
reports `READY` but never gets volumes, and every first resume fails with
`429 no available volumes in the pool`.

You also need permission to create service accounts and IAM bindings for the
driver's Workload Identity, and the variables from
[Configure the environment](../../../README.md#configure-the-environment).

## 1. Turn on the Filestore API and Private Service Connect

```bash
gcloud services enable file.googleapis.com --project "${PROJECT_ID}"
gcloud network-connectivity service-connection-policies create filestore-agent-psc-policy \
  --project "${PROJECT_ID}" --region "${REGION}" --network "projects/${PROJECT_ID}/global/networks/default" \
  --subnets default --service-class google-cloud-filestore
```

## 2. Create a volume pool

Set `defaultVolumeQuotaMib` to the volume size the scenarios use, 1024 for the
1 GiB volumes:

```bash
curl -s -X POST \
  -H "Authorization: Bearer $(gcloud auth print-access-token)" \
  -H "x-goog-user-project: ${PROJECT_ID}" \
  -H "Content-Type: application/json" \
  -d "{\"network\": \"projects/${PROJECT_ID}/global/networks/default\", \"defaultVolumeQuotaMib\": 1024}" \
  "https://file.googleapis.com/v1beta1/projects/${PROJECT_ID}/locations/${REGION}/volumePools?volumePoolId=${POOL}"
```

The reference results used a pool of up to 15 regional 1 TiB instances, each
with up to 1,000 volumes, and 15,000 spare volumes kept ready. The request
above does not set that layout. Ask the Filestore team for it to match the
reference first resume times.

Wait until the pool is `READY`:

```bash
curl -s -H "Authorization: Bearer $(gcloud auth print-access-token)" -H "x-goog-user-project: ${PROJECT_ID}" \
  "https://file.googleapis.com/v1beta1/projects/${PROJECT_ID}/locations/${REGION}/volumePools/${POOL}" | jq -r .state
```

The density scenario uses one volume per actor, so the pool needs at least as
many free volumes as the most actors you run.

## 3. Install the Filestore CSI driver

Substrate needs its own copy of the driver. Turn off the GKE Filestore add-on,
then install the driver's Substrate overlay. Turning off the add-on removes the
managed Filestore driver for the whole cluster, so use a cluster made for these
benchmarks.

The overlay still registers the driver with a `CSIDriverConfig`, which
Substrate no longer has, so remove that file from the overlay before you deploy
it. Step 4 registers the driver with a `CsiDriver` instead.

```bash
gcloud container clusters update "${CLUSTER}" --location "${ZONE}" --project "${PROJECT_ID}" \
  --update-addons GcpFilestoreCsiDriver=DISABLED --quiet
git clone https://github.com/kubernetes-sigs/gcp-filestore-csi-driver.git /tmp/gcp-filestore-csi-driver
sed -i.bak '/csi_driver_config.yaml/d' /tmp/gcp-filestore-csi-driver/deploy/kubernetes/overlays/substrate/kustomization.yaml
/tmp/gcp-filestore-csi-driver/deploy/kubernetes/overlays/substrate/deploy.sh --project-id "${PROJECT_ID}"
kubectl get pods -n gcp-filestore-csi-driver
git -C /tmp/gcp-filestore-csi-driver rev-parse HEAD
kubectl get deployment gcp-filestore-csi-controller -n gcp-filestore-csi-driver \
  -o jsonpath='{.spec.template.spec.containers[?(@.name=="gcp-filestore-driver")].image}'
```

All pods should be `Running`. Save the commit and the driver image with your
results, so a change in the numbers can be traced to a driver update. The
reference results used driver image
`gcr.io/gke-release/gcp-filestore-csi-driver@sha256:e9d0230db57ed958cd0c4d79d68ce195debbd7ec39bef93f5d20fa6341803874`.
The overlay's
[README](https://github.com/kubernetes-sigs/gcp-filestore-csi-driver/tree/master/deploy/kubernetes/overlays/substrate)
explains the service account it creates.

## 4. Register the driver, create the ExternalVolumeClass and set the read ahead

The `CsiDriver` tells Substrate where the driver's controller is. The
ExternalVolumeClass points at your pool and sets the recommended NFSv3 mount
options in the driver's `mount-options` parameter: `nconnect=8`,
`rsize=524288`, `wsize=524288` and `actimeo=60`. Read ahead is a node setting.
Every resume makes a new mount with the kernel default of 128 KiB, so a
DaemonSet raises it to 16 MiB on every worker node:

```bash
kubectl ate --preview create csi-driver -f benchmarking/storage/manifests/backends/filestore/csi_driver.yaml
envsubst < benchmarking/storage/manifests/backends/filestore/external_volume_class.yaml \
  | kubectl ate --preview create external-volume-class -f -
kubectl create configmap nfs-readahead-tuner -n kube-system \
  --from-file=tune_readahead.sh=benchmarking/storage/manifests/backends/filestore/tune_readahead.sh \
  --dry-run=client -o yaml | kubectl apply -f -
kubectl apply -f benchmarking/storage/manifests/backends/filestore/readahead_daemonset.yaml
```

## Cleanup

Delete the read ahead DaemonSet, the ExternalVolumeClass, the `CsiDriver` and
the volume pool once no actor uses them:

```bash
kubectl delete -f benchmarking/storage/manifests/backends/filestore/readahead_daemonset.yaml
kubectl delete configmap nfs-readahead-tuner -n kube-system
curl -s -X DELETE -H "Authorization: Bearer $(gcloud auth print-access-token)" -H "x-goog-user-project: ${PROJECT_ID}" \
  "https://file.googleapis.com/v1beta1/projects/${PROJECT_ID}/locations/${REGION}/volumePools/${POOL}"
kubectl ate delete external-volume-class "${EXTERNAL_VOLUME_CLASS}"
kubectl ate delete csi-driver filestore
```
