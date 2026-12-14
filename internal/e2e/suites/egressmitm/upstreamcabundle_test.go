// Copyright 2026 The Agent Substrate Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package egressmitm

import (
	"context"
	"maps"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/e2e"
	"go.ate.dev/substrate/internal/localca"
	"go.ate.dev/substrate/internal/testcert"
)

// upstreamCABundleEnv names the ConfigMap the egress gateway under test was
// installed with through ate-setup's --egress-upstream-ca-bundle-configmap.
const upstreamCABundleEnv = "E2E_EGRESS_UPSTREAM_CA_BUNDLE_CONFIGMAP"

// upstreamCABundleKey is the ConfigMap key the setting reads by default.
const upstreamCABundleKey = "ca.crt"

// bundleReloadWindow bounds the wait for the gateway to load an edited bundle.
// Kubelet updates a ConfigMap mount on its own schedule, which can take over a
// minute.
const bundleReloadWindow = 5 * time.Minute

// TestEgressUpstreamCABundle proves the egress gateway verifies an https
// origin against the ConfigMap of --egress-upstream-ca-bundle-configmap, and
// loads an edit of that ConfigMap without a restart. The origin's certificate
// comes from a CA made for this run, so the gateway refuses the origin until
// the test adds that CA to the ConfigMap. The test changes nothing else in the
// bundle, so other suites can use the gateway while it runs.
//
// It needs a gateway installed with the setting, and skips unless
// E2E_EGRESS_UPSTREAM_CA_BUNDLE_CONFIGMAP names the ConfigMap. CI installs one
// lane of each dataplane that way (see pr-workflow.yaml). Locally, run the
// script with the install's settings in the environment, as its header says:
//
//	hack/setup-e2e-egress-ca-bundle-kind.sh
//	E2E_EGRESS_UPSTREAM_CA_BUNDLE_CONFIGMAP=e2e-egress-roots hack/run-e2e-kind.sh ./internal/e2e/suites/egressmitm -run TestEgressUpstreamCABundle -v -args --no-color
func TestEgressUpstreamCABundle(t *testing.T) {
	configMap := os.Getenv(upstreamCABundleEnv)
	if configMap == "" {
		t.Skipf("%s is not set: it names the ConfigMap of a gateway installed with --egress-upstream-ca-bundle-configmap (hack/setup-e2e-egress-ca-bundle-kind.sh uses e2e-egress-roots)", upstreamCABundleEnv)
	}
	if _, err := e2e.CheckEnv("KO_DOCKER_REPO"); err != nil {
		t.Fatalf("CheckEnv failed: %v", err)
	}
	ctx := context.Background()
	clients := e2e.GetClients()

	origin, ca := deployPrivateCAOrigin(t, ctx, clients)
	probeNamespace, _ = e2e.DeployProbe(t, "egressmitm-upstreamca", e2e.WithTrustBundle())

	// The actor's resolver finds the Service through the search path, so the
	// policy has to allow the cluster.local name too.
	const id = "probe-upstream-ca"
	createAndResumeActor(t, ctx, clients, id,
		e2e.EgressAllowHTTP(origin.SvcName(), origin.SvcName()+".cluster.local"),
		e2e.EgressAllowHTTPS(origin.SvcName()),
	)
	waitForActorState(t, ctx, clients, probeNamespace, id, ateapi.ActorState_ACTOR_STATE_RUNNING)

	rc, err := e2e.NewRouterClient(t, ctx)
	if err != nil {
		t.Fatalf("NewRouterClient: %v", err)
	}
	defer rc.Close()

	// The cleartext fetch shows the gateway reaches the origin, so the 503
	// after it is the gateway refusing the origin's certificate.
	cleartext := "http://" + origin.SvcName() + "/healthz"
	if res := fetchUntilReached(t, ctx, rc, id, cleartext, "bundle", reachWindow); res.Error != "" || res.Status != "200" {
		t.Fatalf("fetch %s: status %q, error %q, want 200", cleartext, res.Status, res.Error)
	}
	encrypted := "https://" + origin.SvcName() + "/healthz"
	if res := probeFetch(t, ctx, rc, id, encrypted, "bundle"); res.Error != "" || res.Status != "503" {
		t.Fatalf("fetch %s before its CA is in the bundle: status %q, error %q, want 503 from the gateway", encrypted, res.Status, res.Error)
	}

	before := gatewayPodsRestartCount(t, ctx, clients)
	editUpstreamCABundle(t, ctx, clients, configMap, func(bundle string) string {
		return strings.TrimRight(bundle, "\n") + "\n" + ca
	})
	t.Cleanup(func() {
		editUpstreamCABundle(t, ctx, clients, configMap, func(bundle string) string {
			return strings.Replace(bundle, ca, "", 1)
		})
	})

	// The gateway answers 503 until it loads the edited bundle.
	edited := time.Now()
	res := fetchUntilReached(t, ctx, rc, id, encrypted, "bundle", bundleReloadWindow)
	elapsed := time.Since(edited).Round(time.Second)
	if res.Error != "" || res.Status != "200" {
		t.Fatalf("fetch %s %v after its CA was added to configmap %s: status %q, error %q, want 200; is the gateway installed with --egress-upstream-ca-bundle-configmap=%s?", encrypted, elapsed, configMap, res.Status, res.Error, configMap)
	}
	t.Logf("the gateway accepted %s %v after its CA was added to the bundle", encrypted, elapsed)
	if after := gatewayPodsRestartCount(t, ctx, clients); !maps.Equal(before, after) {
		t.Errorf("the gateway restarted while it loaded the edited bundle: container restarts by pod UID were %v, now %v", before, after)
	}
}

// deployPrivateCAOrigin deploys an origin that answers /healthz over http and
// https, with a certificate from a CA made for this call. It returns the
// origin and that CA as PEM.
func deployPrivateCAOrigin(t *testing.T, ctx context.Context, clients *e2e.Clients) (e2e.Server, string) {
	t.Helper()
	const (
		secretName = "origin-tls"
		tlsDir     = "/run/origin-tls"
	)
	spec := e2e.ServerPod{
		Name:       "private-ca-origin",
		Namespace:  e2e.CreateNamespace(t).Name,
		ImportPath: "go.ate.dev/substrate/internal/e2e/fixtures/testserver",
		Args:       []string{"http", "--tls-cert=" + tlsDir + "/" + corev1.TLSCertKey, "--tls-key=" + tlsDir + "/" + corev1.TLSPrivateKeyKey},
		Port:       80,
		TargetPort: 8080,
		TLSPort:    443,
		Volumes: []corev1.Volume{{
			Name:         "tls",
			VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: secretName}},
		}},
		VolumeMounts: []corev1.VolumeMount{{Name: "tls", MountPath: tlsDir, ReadOnly: true}},
	}
	// ServerTLSWithCA issues for the Service's address, so the Service comes
	// first.
	reserved := e2e.CreateServerService(t, ctx, spec)
	ca, err := localca.GenerateCA("e2e-private-ca", localca.KeyTypeECDSAP256, time.Hour)
	if err != nil {
		t.Fatalf("generating the origin's CA: %v", err)
	}
	material := testcert.ServerTLSWithCA(t, ca, net.ParseIP(reserved.ClusterIP), reserved.SvcName())
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: secretName, Namespace: spec.Namespace},
		Type:       corev1.SecretTypeTLS,
		Data:       map[string][]byte{corev1.TLSCertKey: material.Certificate, corev1.TLSPrivateKeyKey: material.PrivateKey},
	}
	if _, err := clients.K8s.CoreV1().Secrets(spec.Namespace).Create(ctx, secret, metav1.CreateOptions{}); err != nil {
		t.Fatalf("creating the origin's certificate Secret: %v", err)
	}
	return e2e.DeployServerPod(t, ctx, spec), string(material.RootCA)
}

// editUpstreamCABundle rewrites the bundle in the gateway's ConfigMap.
func editUpstreamCABundle(t *testing.T, ctx context.Context, clients *e2e.Clients, name string, edit func(bundle string) string) {
	t.Helper()
	configMaps := clients.K8s.CoreV1().ConfigMaps(e2e.SystemNamespace())
	configMap, err := configMaps.Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("reading the gateway's CA bundle: %v", err)
	}
	bundle, ok := configMap.Data[upstreamCABundleKey]
	if !ok {
		t.Fatalf("configmap %s/%s has no key %s in data", configMap.Namespace, name, upstreamCABundleKey)
	}
	configMap.Data[upstreamCABundleKey] = edit(bundle)
	if _, err := configMaps.Update(ctx, configMap, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("updating the gateway's CA bundle: %v", err)
	}
}

// gatewayPodsRestartCount returns the container restart count of each egress gateway pod
// that is not terminating, by pod UID.
func gatewayPodsRestartCount(t *testing.T, ctx context.Context, clients *e2e.Clients) map[types.UID]int32 {
	t.Helper()
	pods, err := clients.K8s.CoreV1().Pods(e2e.SystemNamespace()).List(ctx, metav1.ListOptions{LabelSelector: "app=atenet-egress"})
	if err != nil {
		t.Fatalf("listing atenet-egress pods: %v", err)
	}
	restarts := map[types.UID]int32{}
	for _, pod := range pods.Items {
		if pod.DeletionTimestamp != nil {
			continue
		}
		restarts[pod.UID] = 0
		for _, status := range pod.Status.ContainerStatuses {
			restarts[pod.UID] += status.RestartCount
		}
	}
	if len(restarts) == 0 {
		t.Fatalf("no atenet-egress pods in %s", e2e.SystemNamespace())
	}
	return restarts
}
