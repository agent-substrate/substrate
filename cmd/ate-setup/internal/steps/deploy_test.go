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

package steps

import (
	"errors"
	"io/fs"
	"path/filepath"
	"slices"
	"testing"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"go.ate.dev/substrate/cmd/ate-setup/internal/config"
	"go.ate.dev/substrate/cmd/ate-setup/internal/kube"
)

// podcertObjects loads the podcertificate-controller manifest as
// DeployPodCertificateController renders it, before image resolution.
func podcertObjects(t *testing.T, clusterSize string) []*unstructured.Unstructured {
	t.Helper()
	e := &Env{Cfg: &config.Config{Root: repoRoot(t), ClusterSize: clusterSize}}
	path := e.Cfg.Manifest("pod-certificate-controller.yaml")
	if e.Cfg.Size10() {
		path = e.Cfg.Manifest("podcert-size10")
	}
	manifest, err := e.render(path)
	if err != nil {
		t.Fatalf("render(%s): %v", path, err)
	}
	objs, err := kube.DecodeManifestBytes(manifest)
	if err != nil {
		t.Fatalf("decoding the podcertificate-controller manifest: %v", err)
	}
	return objs
}

// workersPerSigner returns every WORKERS_PER_SIGNER value on the controller
// container, so a duplicated entry shows up as more than one.
func workersPerSigner(t *testing.T, objs []*unstructured.Unstructured) []any {
	t.Helper()
	dep := findObject(objs, "Deployment", "podcertificate-controller")
	if dep == nil {
		t.Fatal("manifest has no deployment/podcertificate-controller")
	}
	containers, _, _ := unstructured.NestedSlice(dep.Object, "spec", "template", "spec", "containers")
	env, _, _ := unstructured.NestedSlice(containers[0].(map[string]any), "env")
	var values []any
	for _, v := range env {
		if envVar := v.(map[string]any); envVar["name"] == "WORKERS_PER_SIGNER" {
			values = append(values, envVar["value"])
		}
	}
	return values
}

// Runs over the real manifests, so a renamed variable or Deployment fails here
// rather than on an install that silently keeps one worker.
func TestSetPodcertWorkersPerSigner(t *testing.T) {
	for _, size := range []string{config.ClusterSizeSize0, config.ClusterSizeSize10} {
		t.Run(size, func(t *testing.T) {
			objs := podcertObjects(t, size)
			if got := workersPerSigner(t, objs); len(got) != 1 {
				t.Fatalf("base manifest WORKERS_PER_SIGNER = %v, want exactly one entry", got)
			}
			if err := setPodcertWorkersPerSigner(objs, 8); err != nil {
				t.Fatalf("setPodcertWorkersPerSigner: %v", err)
			}
			if got := workersPerSigner(t, objs); len(got) != 1 || got[0] != "8" {
				t.Errorf("WORKERS_PER_SIGNER = %v, want [8]", got)
			}
		})
	}
}

func TestSetPodcertWorkersPerSignerAppendsWhenAbsent(t *testing.T) {
	dep := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "apps/v1",
		"kind":       "Deployment",
		"metadata":   map[string]any{"namespace": NamespacePodCert, "name": "podcertificate-controller"},
		"spec": map[string]any{"template": map[string]any{"spec": map[string]any{
			"containers": []any{map[string]any{"name": "controller"}},
		}}},
	}}
	objs := []*unstructured.Unstructured{dep}
	if err := setPodcertWorkersPerSigner(objs, 3); err != nil {
		t.Fatalf("setPodcertWorkersPerSigner: %v", err)
	}
	if got := workersPerSigner(t, objs); len(got) != 1 || got[0] != "3" {
		t.Errorf("WORKERS_PER_SIGNER = %v, want [3]", got)
	}
}

func TestSetPodcertWorkersPerSignerRejectsMissingDeployment(t *testing.T) {
	var withoutDeployment []*unstructured.Unstructured
	for _, obj := range podcertObjects(t, config.ClusterSizeSize0) {
		if obj.GetKind() != "Deployment" {
			withoutDeployment = append(withoutDeployment, obj)
		}
	}
	if err := setPodcertWorkersPerSigner(withoutDeployment, 2); err == nil {
		t.Error("setPodcertWorkersPerSigner succeeded without a Deployment, want an error")
	}
}

// Upgrading from a release that predates a signer pool: deploying the
// controller alone has to create the missing pool before the new pod needs it.
// The manifest root is empty, so the deploy stops at rendering, after the pools.
func TestDeployPodCertificateControllerCreatesMissingCAs(t *testing.T) {
	e := &Env{
		Cfg:  &config.Config{Root: t.TempDir()},
		Kube: fakeKube(t, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: NamespacePodCert}}),
	}
	if err := e.CreatePodCertificateControllerCAs(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := e.Kube.Typed.CoreV1().Secrets(NamespacePodCert).Delete(t.Context(), SecretPostgresCA, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := e.DeployPodCertificateController(t.Context()); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("DeployPodCertificateController = %v, want the render error for the missing manifest", err)
	}
	if _, err := e.Kube.Typed.CoreV1().Secrets(NamespacePodCert).Get(t.Context(), SecretPostgresCA, metav1.GetOptions{}); err != nil {
		t.Errorf("%s/%s after DeployPodCertificateController: %v", NamespacePodCert, SecretPostgresCA, err)
	}
}

// Runs over the real generated manifests: EnsureCRDs and DeployCRDs act on what
// generatedCRDs returns, so it has to hold every CRD file and no RBAC.
func TestGeneratedCRDsLeavesOutRBAC(t *testing.T) {
	e := &Env{Cfg: &config.Config{Root: repoRoot(t)}}
	crds, err := e.generatedCRDs()
	if err != nil {
		t.Fatalf("loading the generated CRDs: %v", err)
	}
	for _, crd := range crds {
		if crd.GetKind() != "CustomResourceDefinition" {
			t.Errorf("generatedCRDs returned %s/%s", crd.GetKind(), crd.GetName())
		}
	}
	files, err := filepath.Glob(filepath.Join(e.Cfg.Manifest("generated"), "ate.dev_*.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if len(crds) != len(files) {
		t.Errorf("generatedCRDs returned %d CRDs, want one per CRD file: %v", len(crds), files)
	}
}

// A component redeploy creates only the CRDs the cluster lacks. One that is
// already there, even at an older schema, is left to DeployCRDs.
func TestMissingCRDsLeavesPresentOnesAlone(t *testing.T) {
	crd := func(name string) *unstructured.Unstructured {
		obj := &unstructured.Unstructured{}
		obj.SetGroupVersionKind(crdGVK)
		obj.SetName(name)
		return obj
	}
	crds := []*unstructured.Unstructured{crd("workerpools.ate.dev"), crd("sandboxconfigs.ate.dev"), crd("csidriverconfigs.ate.dev")}
	present := map[string]bool{"workerpools.ate.dev": true, "sandboxconfigs.ate.dev": true}
	missing, err := missingCRDs(crds, func(name string) (bool, error) { return present[name], nil })
	if err != nil {
		t.Fatal(err)
	}
	if len(missing) != 1 || missing[0].GetName() != "csidriverconfigs.ate.dev" {
		var names []string
		for _, m := range missing {
			names = append(names, m.GetName())
		}
		t.Errorf("missingCRDs = %v, want only csidriverconfigs.ate.dev", names)
	}
}

// A single-component redeploy has to apply what deploy ate-system does. On
// kind the bundle points the object-store plugins at rustfs, and a redeploy
// from a base file would fall back to GCS and never start.
func TestComponentManifestsMatchSystemBundle(t *testing.T) {
	for _, tc := range []struct {
		router string
		kind   bool
	}{
		{config.RouterEnvoy, false},
		{config.RouterEnvoy, true},
		{config.RouterAgentgateway, false},
		{config.RouterAgentgateway, true},
	} {
		e := &Env{Cfg: &config.Config{Root: repoRoot(t), Router: tc.router, Kind: tc.kind}}
		render := func(path string) []*unstructured.Unstructured {
			manifest, err := e.render(path)
			if err != nil {
				t.Fatalf("render(%s): %v", path, err)
			}
			objs, err := kube.DecodeManifestBytes(manifest)
			if err != nil {
				t.Fatalf("decoding %s: %v", path, err)
			}
			return objs
		}
		bundle := render(e.Cfg.Path(SystemOverlay(e.Cfg)))
		for _, component := range []struct {
			kind, name, path string
		}{
			{"Deployment", "ate-api-server", e.apiServerManifestPath()},
			{"Deployment", "ate-idp-server", e.idpServerManifestPath()},
			{"DaemonSet", "atelet", e.ateletManifestPath()},
		} {
			want := findObject(bundle, component.kind, component.name)
			got := findObject(render(component.path), component.kind, component.name)
			if want == nil || got == nil {
				t.Fatalf("router=%s kind=%v: %s/%s missing from the system bundle or %s", tc.router, tc.kind, component.kind, component.name, component.path)
			}
			if diff := cmp.Diff(want.Object, got.Object); diff != "" {
				t.Errorf("router=%s kind=%v: %s renders a different %s/%s than the system bundle (-bundle +standalone):\n%s", tc.router, tc.kind, component.path, component.kind, component.name, diff)
			}
		}
	}
}

// A deploy drops every object of a skipped gateway from what it applies, and
// nothing else. With agentgateway, the manifest of each gateway carries the
// ConfigMaps of both.
func TestWithoutSkippedGateways(t *testing.T) {
	const (
		egressPolicy   = "NetworkPolicy/atenet-egress"
		routerAGConfig = "ConfigMap/atenet-router-agentgateway-config"
		egressAGConfig = "ConfigMap/atenet-egress-agentgateway-substrate-config"
	)
	routerObjects := []string{
		"Deployment/atenet-router", "NetworkPolicy/atenet-router", "Role/atenet-router-endpointslices",
		"RoleBinding/atenet-router-endpointslices", "Service/atenet-router", "ServiceAccount/atenet-router",
	}
	system := func(e *Env) string { return e.Cfg.Path(SystemOverlay(e.Cfg)) }
	file := func(name string) func(*Env) string {
		return func(e *Env) string { return e.Cfg.Manifest(name) }
	}
	dir := func(name string) func(*Env) string {
		return func(e *Env) string { return e.Cfg.Path(installDir + "/" + name) }
	}
	kindNames := func(objs []*unstructured.Unstructured) []string {
		var out []string
		for _, obj := range objs {
			out = append(out, obj.GetKind()+"/"+obj.GetName())
		}
		slices.Sort(out)
		return out
	}
	for _, tc := range []struct {
		name               string
		dataplane          string
		kind               bool
		path               func(*Env) string
		noRouter, noEgress bool
		wantDropped        []string
		// wantNoneKept is for a gateway's own manifest: a new object in it has
		// to carry the gateway's name too.
		wantNoneKept bool
	}{
		{name: "system bundle, both gateways", dataplane: config.RouterEnvoy, path: system},
		{
			name: "system bundle, no router", dataplane: config.RouterEnvoy, path: system, noRouter: true,
			wantDropped: append(slices.Clone(routerObjects), "ConfigMap/atenet-router-envoy-config", "PodMonitoring/atenet-router-envoy"),
		},
		{
			name: "system bundle, no egress", dataplane: config.RouterEnvoy, path: system, noEgress: true,
			wantDropped: []string{egressPolicy},
		},
		{
			name: "agentgateway system bundle on kind, neither gateway", dataplane: config.RouterAgentgateway, kind: true, path: system,
			noRouter: true, noEgress: true,
			wantDropped: append(slices.Clone(routerObjects), egressPolicy, routerAGConfig, egressAGConfig),
		},
		{
			name: "agentgateway egress manifest, no router", dataplane: config.RouterAgentgateway, path: dir("agentgateway-egress"),
			noRouter: true, wantDropped: []string{routerAGConfig},
		},
		{
			name: "agentgateway router manifest, no egress", dataplane: config.RouterAgentgateway, path: dir("agentgateway-router"),
			noEgress: true, wantDropped: []string{egressAGConfig},
		},
		{name: "envoy router manifest, no router", dataplane: config.RouterEnvoy, path: file("atenet-router.yaml"), noRouter: true, wantNoneKept: true},
		{name: "router monitoring, no router", dataplane: config.RouterEnvoy, path: file("atenet-router-monitoring.yaml"), noRouter: true, wantNoneKept: true},
		{name: "envoy egress manifest, no egress", dataplane: config.RouterEnvoy, path: file("atenet-egress.yaml"), noEgress: true, wantNoneKept: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := &Env{Cfg: &config.Config{
				Root: repoRoot(t), Router: tc.dataplane, Kind: tc.kind,
				NoAtenetRouter: tc.noRouter, NoAtenetEgress: tc.noEgress,
			}}
			manifest, err := e.render(tc.path(e))
			if err != nil {
				t.Fatalf("render: %v", err)
			}
			objs, err := kube.DecodeManifestBytes(manifest)
			if err != nil {
				t.Fatalf("DecodeManifestBytes() error = %v", err)
			}
			stripped, err := e.withoutSkippedGateways(manifest)
			if err != nil {
				t.Fatalf("withoutSkippedGateways() error = %v", err)
			}
			keptObjs, err := kube.DecodeManifestBytes(stripped)
			if err != nil {
				t.Fatalf("DecodeManifestBytes() error = %v", err)
			}
			all := kindNames(objs)
			kept := kindNames(keptObjs)
			if tc.wantNoneKept {
				if len(all) == 0 || len(kept) != 0 {
					t.Errorf("kept %v of %d objects, want none of at least one", kept, len(all))
				}
				return
			}
			var dropped []string
			for _, obj := range all {
				if !slices.Contains(kept, obj) {
					dropped = append(dropped, obj)
				}
			}
			slices.Sort(tc.wantDropped)
			if diff := cmp.Diff(tc.wantDropped, dropped); diff != "" {
				t.Errorf("dropped objects (-want +got):\n%s", diff)
			}
		})
	}
}

// Only atenet-egress calls a credential provider, so an install without it
// needs no provider selection and uses none.
func TestCredentialProvidersWithoutEgress(t *testing.T) {
	const bundled = `{"name":"k8s.io"}`
	for _, tc := range []struct {
		name     string
		selected string
		noEgress bool
		want     int
		wantErr  bool
	}{
		{name: "atenet-egress requires a selection", wantErr: true},
		{name: "atenet-egress uses the selection", selected: bundled, want: 1},
		{name: "no atenet-egress requires no selection", noEgress: true},
		{name: "no atenet-egress uses no provider", selected: bundled, noEgress: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := &Env{Cfg: &config.Config{CredentialProviderJSON: tc.selected, NoAtenetEgress: tc.noEgress}}
			providers, err := e.credentialProviders()
			if (err != nil) != tc.wantErr || len(providers) != tc.want {
				t.Errorf("credentialProviders() = %v, %v, want %d providers and wantErr %v", providers, err, tc.want, tc.wantErr)
			}
		})
	}
}

// A deploy waits only for the gateways it installs.
func TestGatewayDeployments(t *testing.T) {
	bundled, err := (&config.Config{CredentialProviderJSON: `{"name":"k8s.io"}`}).CredentialProviders()
	if err != nil {
		t.Fatalf("CredentialProviders() error = %v", err)
	}
	for _, tc := range []struct {
		name               string
		noRouter, noEgress bool
		providers          []config.CredentialProvider
		want               []string
	}{
		{name: "both gateways", want: []string{"atenet-router", "atenet-egress"}},
		{
			name: "both gateways and the bundled provider", providers: bundled,
			want: []string{"atenet-router", "atenet-egress", k8sCredentialProviderDeployment},
		},
		{name: "no router", noRouter: true, want: []string{"atenet-egress"}},
		{name: "no egress", noEgress: true, want: []string{"atenet-router"}},
		{name: "no egress and the bundled provider", noEgress: true, providers: bundled, want: []string{"atenet-router"}},
		{name: "neither gateway", noRouter: true, noEgress: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := &Env{Cfg: &config.Config{NoAtenetRouter: tc.noRouter, NoAtenetEgress: tc.noEgress}}
			if diff := cmp.Diff(tc.want, e.gatewayDeployments(tc.providers)); diff != "" {
				t.Errorf("gatewayDeployments() (-want +got):\n%s", diff)
			}
		})
	}
}
