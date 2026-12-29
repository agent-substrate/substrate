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
	"context"
	"errors"
	"io/fs"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"

	"go.ate.dev/substrate/cmd/ate-setup/internal/config"
	"go.ate.dev/substrate/cmd/ate-setup/internal/images"
	"go.ate.dev/substrate/cmd/ate-setup/internal/kube"
	"go.ate.dev/substrate/internal/installdefaults"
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
	crds := []*unstructured.Unstructured{crd("workerpools.ate.dev"), crd("sandboxconfigs.ate.dev")}
	present := map[string]bool{"workerpools.ate.dev": true}
	missing, err := missingCRDs(crds, func(name string) (bool, error) { return present[name], nil })
	if err != nil {
		t.Fatal(err)
	}
	if len(missing) != 1 || missing[0].GetName() != "sandboxconfigs.ate.dev" {
		var names []string
		for _, m := range missing {
			names = append(names, m.GetName())
		}
		t.Errorf("missingCRDs = %v, want only sandboxconfigs.ate.dev", names)
	}
}

// A single-component redeploy has to apply what deploy ate-system does: the
// same workloads, with the kind patches on kind, and the same storage settings
// from storageConfigPath. Applying the base storage settings on kind would
// point the object-store plugins at GCS.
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
		storage, err := kube.LoadPath(e.storageConfigPath())
		if err != nil {
			t.Fatalf("LoadPath(%s): %v", e.storageConfigPath(), err)
		}
		if len(storage) == 0 {
			t.Fatalf("%s holds no objects", e.storageConfigPath())
		}
		for _, got := range storage {
			want := findObject(bundle, got.GetKind(), got.GetName())
			if want == nil {
				t.Errorf("router=%s kind=%v: the system bundle has no %s", tc.router, tc.kind, kube.Describe(got))
			} else if diff := cmp.Diff(want.Object, got.Object); diff != "" {
				t.Errorf("router=%s kind=%v: %s holds a different %s than the system bundle (-bundle +standalone):\n%s", tc.router, tc.kind, e.storageConfigPath(), kube.Describe(got), diff)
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
			// An existing installation keeps a dropped object unless
			// removeSkippedGateways deletes it. Only a NetworkPolicy and a
			// PodMonitoring stay on purpose.
			var deleted []string
			for _, gateway := range e.skippedGateways() {
				objs, err := e.gatewayObjects(gateway)
				if err != nil {
					t.Fatalf("gatewayObjects(%s) error = %v", gateway, err)
				}
				deleted = append(deleted, kindNames(objs)...)
			}
			for _, obj := range all {
				stays := strings.HasPrefix(obj, "NetworkPolicy/") || strings.HasPrefix(obj, "PodMonitoring/")
				if !slices.Contains(kept, obj) && !slices.Contains(deleted, obj) && !stays {
					t.Errorf("a deploy drops %s from the apply, but does not delete it from an existing installation", obj)
				}
			}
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

// appliedBy returns objs as the API server holds them after manager applied
// each one.
func appliedBy(t *testing.T, manager string, objs []*unstructured.Unstructured) []*unstructured.Unstructured {
	t.Helper()
	tracker := fake.NewClientset().Tracker()
	force := true
	var out []*unstructured.Unstructured
	for _, obj := range objs {
		gvr, _ := meta.UnsafeGuessKindToResource(obj.GroupVersionKind())
		opts := metav1.PatchOptions{FieldManager: manager, Force: &force}
		if err := tracker.Apply(gvr, obj.DeepCopy(), obj.GetNamespace(), opts); err != nil {
			t.Fatalf("apply of %s by %s: %v", kube.Describe(obj), manager, err)
		}
		live, err := tracker.Get(gvr, obj.GetNamespace(), obj.GetName())
		if err != nil {
			t.Fatalf("get of %s: %v", kube.Describe(obj), err)
		}
		accessor, err := meta.Accessor(live)
		if err != nil {
			t.Fatalf("accessor of %s: %v", kube.Describe(obj), err)
		}
		obj = obj.DeepCopy()
		obj.SetManagedFields(accessor.GetManagedFields())
		out = append(out, obj)
	}
	return out
}

// A deploy with a skip setting deletes what ate-setup applied for the skipped
// gateways, and nothing else.
func TestRemoveSkippedGateways(t *testing.T) {
	router := []string{
		"ConfigMap/atenet-router-agentgateway-config", "ConfigMap/atenet-router-envoy-config",
		"Deployment/atenet-router", "Role/atenet-router-endpointslices",
		"RoleBinding/atenet-router-endpointslices", "Service/atenet-router", "ServiceAccount/atenet-router",
	}
	egress := []string{
		"ConfigMap/atenet-egress", "ConfigMap/atenet-egress-agentgateway-substrate-config",
		"Deployment/atenet-egress", "Service/atenet-egress", "ServiceAccount/atenet-egress",
	}
	bundledProvider := []string{
		"ClusterRole/k8s-credential-provider-secret-reader", "ClusterRoleBinding/k8s-credential-provider-secret-reader",
		"Deployment/k8s-credential-provider", "NetworkPolicy/k8s-credential-provider",
		"Service/k8s-credential-provider", "ServiceAccount/k8s-credential-provider",
	}

	// What an install with both gateways and the bundled provider holds.
	cfg := &config.Config{Root: repoRoot(t)}
	provider := (&Env{Cfg: cfg}).k8sCredentialProviderPath
	var installed []*unstructured.Unstructured
	for _, path := range []string{
		cfg.Manifest("atenet-router.yaml"),
		cfg.Manifest("atenet-egress.yaml"),
		cfg.Manifest("components", "agentgateway", "configmap.yaml"),
		cfg.Manifest("ate-system-networkpolicies.yaml"),
		provider(k8sCredentialProviderManifest),
		provider(k8sCredentialProviderPolicyManifest),
	} {
		objs, err := kube.LoadPath(path)
		if err != nil {
			t.Fatalf("LoadPath(%s) error = %v", path, err)
		}
		installed = append(installed, objs...)
	}
	pool := &unstructured.Unstructured{}
	pool.SetAPIVersion("v1")
	pool.SetKind("Secret")
	pool.SetNamespace(NamespaceAteSystem)
	pool.SetName(SecretEgressMITMCAPool)
	installed = append(installed, pool)

	ours := appliedBy(t, kube.FieldManager, installed)
	theirs := appliedBy(t, "kubectl", installed)
	// The router of ate-setup, beside an egress gateway and a provider of
	// another tool.
	var onlyRouterOurs []*unstructured.Unstructured
	for i, obj := range installed {
		if ofGateway(obj.GetName(), "atenet-router") {
			onlyRouterOurs = append(onlyRouterOurs, ours[i])
		} else {
			onlyRouterOurs = append(onlyRouterOurs, theirs[i])
		}
	}

	for _, tc := range []struct {
		name               string
		noRouter, noEgress bool
		cluster            []*unstructured.Unstructured
		want               []string
	}{
		{name: "both gateways", cluster: ours},
		{name: "no router", noRouter: true, cluster: ours, want: router},
		{name: "no egress", noEgress: true, cluster: ours, want: slices.Concat(egress, bundledProvider)},
		{
			name: "neither gateway", noRouter: true, noEgress: true, cluster: ours,
			want: slices.Concat(router, egress, bundledProvider),
		},
		{name: "neither gateway, installed by another tool", noRouter: true, noEgress: true, cluster: theirs},
		{
			name: "neither gateway, only the router installed by ate-setup", noRouter: true, noEgress: true,
			cluster: onlyRouterOurs, want: router,
		},
		{name: "neither gateway, nothing installed", noRouter: true, noEgress: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var dyn []runtime.Object
			for _, obj := range tc.cluster {
				dyn = append(dyn, obj.DeepCopy())
			}
			k, dc := fakeDeleteKube(t, nil, dyn)
			e := &Env{
				Cfg:  &config.Config{Root: cfg.Root, NoAtenetRouter: tc.noRouter, NoAtenetEgress: tc.noEgress},
				Kube: k,
			}
			if err := e.removeSkippedGateways(context.Background()); err != nil {
				t.Fatalf("removeSkippedGateways() error = %v", err)
			}
			var gone []string
			for _, obj := range tc.cluster {
				exists, err := k.Exists(context.Background(), obj.GroupVersionKind(), obj.GetNamespace(), obj.GetName())
				if err != nil {
					t.Fatalf("Exists(%s) error = %v", kube.Describe(obj), err)
				}
				if !exists {
					gone = append(gone, obj.GetKind()+"/"+obj.GetName())
				}
			}
			slices.Sort(gone)
			if diff := cmp.Diff(slices.Sorted(slices.Values(tc.want)), gone); diff != "" {
				t.Errorf("objects gone after removeSkippedGateways() (-want +got):\n%s", diff)
			}

			gatewayGone := false
			for _, action := range dc.Actions() {
				del, ok := action.(ktesting.DeleteActionImpl)
				if !ok {
					continue
				}
				if !strings.HasPrefix(del.Name, "k8s-credential-provider") {
					gatewayGone = true
				} else if gatewayGone {
					t.Errorf("provider object %s deleted after a gateway object, want the provider first", del.Name)
				}
			}
		})
	}
}

// deploy atenet with both gateways skipped deletes the gateways that ate-setup
// applied.
func TestDeployAtenetRemovesSkippedGateways(t *testing.T) {
	cfg := &config.Config{Root: repoRoot(t), NoAtenetRouter: true, NoAtenetEgress: true}
	e := &Env{Cfg: cfg}
	var gateways []*unstructured.Unstructured
	for _, file := range []string{"atenet-router.yaml", "atenet-egress.yaml"} {
		objs, err := kube.LoadPath(cfg.Manifest(file))
		if err != nil {
			t.Fatalf("LoadPath(%s) error = %v", file, err)
		}
		gateways = append(gateways, objs...)
	}
	gateways = appliedBy(t, kube.FieldManager, gateways)
	// EnsureCRDs applies a CRD that the cluster lacks, and waits for it.
	crds, err := e.generatedCRDs()
	if err != nil {
		t.Fatalf("generatedCRDs() error = %v", err)
	}
	var dyn []runtime.Object
	for _, obj := range slices.Concat(crds, gateways) {
		dyn = append(dyn, obj.DeepCopy())
	}
	namespace := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{Name: NamespaceAteSystem},
		Status:     corev1.NamespaceStatus{Phase: corev1.NamespaceActive},
	}
	k, dc := fakeDeleteKube(t, []runtime.Object{namespace}, dyn)
	// The fake dynamic client cannot apply, so accept each apply of the steps
	// before the delete.
	dc.PrependReactor("patch", "*", func(ktesting.Action) (bool, runtime.Object, error) { return true, nil, nil })
	e.Kube = k

	if err := e.DeployAtenet(t.Context()); err != nil {
		t.Fatalf("DeployAtenet() error = %v", err)
	}
	for _, obj := range gateways {
		exists, err := k.Exists(t.Context(), obj.GroupVersionKind(), obj.GetNamespace(), obj.GetName())
		if err != nil {
			t.Fatalf("Exists(%s) error = %v", kube.Describe(obj), err)
		}
		if exists {
			t.Errorf("%s exists after DeployAtenet(), want it deleted", kube.Describe(obj))
		}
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

// A missing bundle stops a deploy before it writes anything. The egress
// gateway is applied after the router and the credential provider, which would
// otherwise already have rolled.
func TestDeployChecksEgressUpstreamCABundleFirst(t *testing.T) {
	for _, tc := range []struct {
		name   string
		deploy func(*Env) error
	}{
		{"deploy atenet", func(e *Env) error { return e.DeployAtenet(t.Context()) }},
		{"deploy ate-system", func(e *Env) error { return e.DeployAteSystem(t.Context(), DeployOptions{SetupCSI: "none"}) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			typed := fake.NewSimpleClientset()
			e := &Env{
				Cfg: &config.Config{
					Root:                   repoRoot(t),
					Kind:                   true,
					SnapshotLocation:       "gs://bucket/",
					CredentialProviderJSON: `{"enabled":false}`,
					EgressUpstreamCABundle: config.EgressUpstreamCABundle{ConfigMap: "egress-roots", Key: "ca.crt"},
				},
				Kube: &kube.Client{Typed: typed},
			}
			err := tc.deploy(e)
			if err == nil || !strings.Contains(err.Error(), "configmap ate-system/egress-roots not found") {
				t.Fatalf("error = %v, want the missing bundle", err)
			}
			for _, a := range typed.Actions() {
				if a.GetVerb() != "get" {
					t.Errorf("%s %s ran before the bundle check", a.GetVerb(), a.GetResource().Resource)
				}
			}
		})
	}
}

// DeployAteAPIServer and DeployAtelet apply ate-storage-config (and
// ate-storage-credentials on kind) before applyOtelEndpointOverride restarts
// workloads, so restarted pods see the storage settings.
func TestDeployAppliesStorageConfigBeforeOtelOverride(t *testing.T) {
	const endpoint = "http://collector.benchmark.svc:4317"
	stop := errors.New("stop at rollout restart")
	root := repoRoot(t)
	crds, err := (&Env{Cfg: &config.Config{Root: root}}).generatedCRDs()
	if err != nil {
		t.Fatalf("generatedCRDs() error = %v", err)
	}
	for _, tc := range []struct {
		name   string
		deploy func(context.Context, *Env) error
	}{
		{"deploy apiserver", func(ctx context.Context, e *Env) error { return e.DeployAteAPIServer(ctx) }},
		{"deploy atelet", func(ctx context.Context, e *Env) error { return e.DeployAtelet(ctx) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &config.Config{
				Root:                  root,
				Kind:                  true,
				SnapshotLocation:      "gs://bucket/",
				ActorJWTAlgorithm:     "ES256",
				PostgresReadWriteRole: config.DefaultPostgresReadWriteRole,
				PostgresOwnerRole:     config.DefaultPostgresOwnerRole,
				OtlpEndpoint:          endpoint,
			}
			var dyn []runtime.Object
			for _, obj := range crds {
				dyn = append(dyn, obj.DeepCopy())
			}
			namespace := &corev1.Namespace{
				ObjectMeta: metav1.ObjectMeta{Name: NamespaceAteSystem},
				Status:     corev1.NamespaceStatus{Phase: corev1.NamespaceActive},
			}
			k, dc := fakeDeleteKube(t, []runtime.Object{
				namespace,
				otelConfig("http://default:4317"),
				apiServerDeployment(),
			}, dyn)

			var applied []string
			dc.PrependReactor("patch", "*", func(a ktesting.Action) (bool, runtime.Object, error) {
				if p, ok := a.(ktesting.PatchAction); ok {
					applied = append(applied, p.GetResource().Resource+"/"+p.GetName())
				}
				return true, nil, nil
			})
			k.Typed.(*fake.Clientset).PrependReactor("patch", "deployments", func(ktesting.Action) (bool, runtime.Object, error) {
				return true, nil, stop
			})
			e := &Env{Cfg: cfg, Kube: k}

			if err := tc.deploy(t.Context(), e); !errors.Is(err, stop) {
				t.Fatalf("error = %v, want %v", err, stop)
			}
			cm, err := e.Kube.GetConfigMap(t.Context(), NamespaceAteSystem, otelConfigMap)
			if err != nil || cm == nil || cm.Data[otelEndpointKey] != endpoint {
				t.Fatalf("%s = %v (%v), want %s=%q", otelConfigMap, cm, err, otelEndpointKey, endpoint)
			}
			for _, want := range []string{"configmaps/ate-storage-config", "secrets/ate-storage-credentials"} {
				if !slices.Contains(applied, want) {
					t.Errorf("%s was not applied before the OTLP rollout restart (applied: %v)", want, applied)
				}
			}
		})
	}
}

// deploy ate-controller passes ate-controller the clients that workers admit
// on actor ingress, as deploy ate-system does.
func TestDeployAteControllerSetsAtunnelClientID(t *testing.T) {
	const flag = "--worker-ingress-allowed-spiffe-ids="
	const id = "spiffe://cluster.local/ns/a/sa/a"
	router := installdefaults.RouterSPIFFEID(NamespaceAteSystem)
	stop := errors.New("stop at the ate-controller Deployment")
	src := images.Source{Repo: "example.com/substrate", Tag: "v1.2.3"}
	e := &Env{Cfg: &config.Config{Root: repoRoot(t), Kind: true, Images: src, WorkerIngressRouterSPIFFEIDs: []string{router, id}}}
	e.resolver = images.NewPrebuilt(src, func(context.Context, string) (string, error) {
		return "sha256:2222222222222222222222222222222222222222222222222222222222222222", nil
	})
	crds, err := e.generatedCRDs()
	if err != nil {
		t.Fatalf("generatedCRDs() error = %v", err)
	}
	// DeployCRDs waits for each CRD to be served.
	var dyn []runtime.Object
	for _, crd := range crds {
		established := []any{map[string]any{"type": "Established", "status": "True"}}
		if err := unstructured.SetNestedSlice(crd.Object, established, "status", "conditions"); err != nil {
			t.Fatal(err)
		}
		dyn = append(dyn, crd)
	}
	k, dc := fakeDeleteKube(t, []runtime.Object{&corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{Name: NamespaceAteSystem},
		Status:     corev1.NamespaceStatus{Phase: corev1.NamespaceActive},
	}}, dyn)
	e.Kube = k
	// The fake dynamic client has no server-side apply, so read the
	// arguments off the apply request.
	var args []string
	dc.PrependReactor("patch", "*", func(action ktesting.Action) (bool, runtime.Object, error) {
		p := action.(ktesting.PatchAction)
		if p.GetResource().Resource != "deployments" || p.GetName() != "ate-controller" {
			return true, nil, nil
		}
		dep := &unstructured.Unstructured{}
		if err := dep.UnmarshalJSON(p.GetPatch()); err != nil {
			return true, nil, err
		}
		containers, _, _ := unstructured.NestedSlice(dep.Object, "spec", "template", "spec", "containers")
		args, _, _ = unstructured.NestedStringSlice(containers[0].(map[string]any), "args")
		return true, nil, stop
	})
	if err := e.DeployAteController(t.Context()); !errors.Is(err, stop) {
		t.Fatalf("DeployAteController() error = %v, want %v", err, stop)
	}
	var got []string
	for _, arg := range args {
		if strings.HasPrefix(arg, flag) {
			got = append(got, arg)
		}
	}
	if want := []string{flag + router + "," + id}; !slices.Equal(got, want) {
		t.Errorf("ate-controller client identity args = %q, want %q", got, want)
	}
}
