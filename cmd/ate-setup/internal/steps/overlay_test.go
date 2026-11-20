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
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"maps"
	"math/big"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/fake"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	k8stesting "k8s.io/client-go/testing"
	kyaml "sigs.k8s.io/kustomize/kyaml/yaml"
	"sigs.k8s.io/yaml"

	"go.ate.dev/substrate/cmd/ate-setup/internal/config"
	"go.ate.dev/substrate/cmd/ate-setup/internal/images"
	"go.ate.dev/substrate/cmd/ate-setup/internal/kube"
)

// Splicing the provider selection into the real egress manifest replaces the
// marker: with the provider flags for a selected provider, with nothing when
// injection is off. CI deploys the bundled provider on envoy, but only this
// pins the spliced flags themselves and the off shape.
func TestPatchAtenetEgressInject(t *testing.T) {
	root, err := config.RepoRoot()
	if err != nil {
		t.Fatalf("resolving repo root: %v", err)
	}
	env := &Env{Cfg: &config.Config{Root: root}}
	raw, err := os.ReadFile(env.atenetEgressManifestPath())
	if err != nil {
		t.Fatalf("reading egress manifest: %v", err)
	}

	k8s := config.CredentialProvider{Name: config.K8sCredentialProviderName, Address: config.K8sCredentialProviderAddress}
	vault := config.CredentialProvider{Name: "vault.example.com", Address: "vault.ate-system.svc:8200"}
	for _, tc := range []struct {
		name      string
		providers []config.CredentialProvider
		want      []string
	}{
		{
			name:      "kubernetes",
			providers: []config.CredentialProvider{k8s},
			want: []string{
				"--credential-provider-name=k8s.io",
				"--credential-provider-address=k8s-credential-provider.ate-system.svc:50051",
				"--credential-provider-server-name=k8s-credential-provider.ate-system.svc",
				"--credential-provider-ca-file=",
				"--credential-provider-client-cert=",
			},
		},
		{
			name:      "another provider",
			providers: []config.CredentialProvider{vault},
			want: []string{
				"--credential-provider-name=vault.example.com",
				"--credential-provider-address=vault.ate-system.svc:8200",
				"--credential-provider-server-name=vault.ate-system.svc",
			},
		},
		{
			name:      "several providers",
			providers: []config.CredentialProvider{k8s, vault},
			want: []string{
				"--credential-provider-name=k8s.io",
				"--credential-provider-address=k8s-credential-provider.ate-system.svc:50051",
				"--credential-provider-server-name=k8s-credential-provider.ate-system.svc",
				"--credential-provider-name=vault.example.com",
				"--credential-provider-address=vault.ate-system.svc:8200",
				"--credential-provider-server-name=vault.ate-system.svc",
				"--credential-provider-ca-file=",
			},
		},
		{name: "off"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			patched, err := env.patchAtenetEgressInject(raw, tc.providers)
			if err != nil {
				t.Fatalf("patchAtenetEgressInject failed: %v", err)
			}
			for _, line := range strings.Split(string(patched), "\n") {
				if strings.HasPrefix(strings.TrimSpace(line), "#ATE_EGRESS_INJECT_FLAGS") {
					t.Errorf("patched manifest still contains an unreplaced marker: %q", line)
				}
			}
			// The gateway pairs the repeated flags up by position.
			rest := string(patched)
			for _, want := range tc.want {
				i := strings.Index(rest, want)
				if i < 0 {
					t.Fatalf("patched manifest is missing spliced flag %q, or has it out of order", want)
				}
				rest = rest[i+len(want):]
			}
			if len(tc.providers) == 0 && strings.Contains(string(patched), "- --credential-provider-") {
				t.Error("patched manifest carries provider flags with injection off")
			}
			assertEgressManifestParses(t, patched)
		})
	}

	// The marker is what the splice keys on; a manifest without it is a
	// broken install, not a silent no-op.
	if _, err := env.patchAtenetEgressInject([]byte("kind: ConfigMap\n"), nil); err == nil {
		t.Error("patchAtenetEgressInject accepted a manifest without the marker")
	}
}

// assertEgressManifestParses checks that every document is still YAML and
// that the atenet-egress ConfigMap's envoy.yaml re-parses.
func assertEgressManifestParses(t *testing.T, manifest []byte) {
	t.Helper()
	for _, doc := range strings.Split(string(manifest), "\n---\n") {
		var obj struct {
			Kind string            `json:"kind"`
			Data map[string]string `json:"data"`
		}
		if err := yaml.Unmarshal([]byte(doc), &obj); err != nil {
			t.Fatalf("patched manifest document is not valid YAML: %v", err)
		}
		if obj.Kind == "ConfigMap" {
			var parsed map[string]any
			if err := yaml.Unmarshal([]byte(obj.Data["envoy.yaml"]), &parsed); err != nil {
				t.Errorf("patched envoy.yaml is not valid YAML: %v", err)
			}
			return
		}
	}
}

// The emitted cluster must reference its TLS material through SDS: an inline
// tls_certificates entry never picks up kubelet's certificate rotation.
func TestEmitAdditionalEgressExtprocCluster(t *testing.T) {
	out := emitAdditionalEgressExtprocCluster("foo.ate-system.svc.cluster.local", "50051", "foo.ate-system.svc")

	var clusters []map[string]any
	if err := yaml.Unmarshal([]byte(out), &clusters); err != nil {
		t.Fatalf("emitted cluster block is not valid YAML: %v\n%s", err, out)
	}
	if len(clusters) != 1 {
		t.Fatalf("expected 1 cluster, got %d", len(clusters))
	}
	if got := clusters[0]["name"]; got != additionalEgressExtprocCluster {
		t.Errorf("cluster name = %v, want %s", got, additionalEgressExtprocCluster)
	}

	for _, want := range []string{
		"tls_certificate_sds_secret_configs",
		"path: /etc/envoy/sds-podidentity-cert.yaml",
		"combined_validation_context",
		"path: /etc/envoy/sds-servicedns-validation.yaml",
		"exact: foo.ate-system.svc",
		"port_value: 50051",
		"address: foo.ate-system.svc.cluster.local",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("emitted cluster block is missing %q", want)
		}
	}
	if strings.Contains(out, "tls_certificates:") {
		t.Error("emitted cluster block still carries an inline tls_certificates entry")
	}
	// watched_directory belongs in the SDS resource files, not here: on an
	// inline entry Envoy silently ignores it.
	if strings.Contains(out, "watched_directory") {
		t.Error("emitted cluster block contains watched_directory")
	}
}

// Splices the real egress manifest and re-parses the result. CI never deploys
// with the extproc flag, so this is the only automated check on the injected
// cluster.
func TestPatchAtenetEgressManifest(t *testing.T) {
	root, err := config.RepoRoot()
	if err != nil {
		t.Fatalf("resolving repo root: %v", err)
	}
	env := &Env{Cfg: &config.Config{
		Root:                           root,
		AdditionalEgressExtprocService: "ate-system/foo:50051",
	}}

	patched, err := env.patchAtenetEgressManifest()
	if err != nil {
		t.Fatalf("patchAtenetEgressManifest failed: %v", err)
	}
	// Prose that merely mentions a marker survives on purpose; only lines
	// that start with one are splice targets.
	for _, line := range strings.Split(string(patched), "\n") {
		if strings.HasPrefix(strings.TrimSpace(line), "#ATE_MITM_EXTPROC") {
			t.Errorf("patched manifest still contains an unreplaced marker line: %q", line)
		}
	}

	// Find the atenet-egress ConfigMap among the manifest's documents.
	var data map[string]string
	for _, doc := range strings.Split(string(patched), "\n---\n") {
		var obj struct {
			Kind string            `json:"kind"`
			Data map[string]string `json:"data"`
		}
		if err := yaml.Unmarshal([]byte(doc), &obj); err != nil {
			t.Fatalf("patched manifest document is not valid YAML: %v", err)
		}
		if obj.Kind == "ConfigMap" {
			data = obj.Data
			break
		}
	}
	if data == nil {
		t.Fatal("no ConfigMap found in the patched manifest")
	}

	// Every file Envoy will read from /etc/envoy must be present and parse.
	for _, key := range []string{
		"envoy.yaml",
		"sds-servicedns-cert.yaml",
		"sds-podidentity-cert.yaml",
		"sds-servicedns-validation.yaml",
		"sds-actor-identity-validation.yaml",
	} {
		content, ok := data[key]
		if !ok {
			t.Errorf("ConfigMap is missing key %q", key)
			continue
		}
		var parsed map[string]any
		if err := yaml.Unmarshal([]byte(content), &parsed); err != nil {
			t.Errorf("ConfigMap key %q is not valid YAML: %v", key, err)
		}
	}

	// The spliced cluster must reference the SDS files the ConfigMap ships.
	envoyYaml := data["envoy.yaml"]
	for _, want := range []string{
		"path: /etc/envoy/sds-podidentity-cert.yaml",
		"path: /etc/envoy/sds-servicedns-validation.yaml",
		"cluster_name: " + additionalEgressExtprocCluster,
	} {
		if !strings.Contains(envoyYaml, want) {
			t.Errorf("patched envoy.yaml is missing %q", want)
		}
	}
	// watched_directory must live only in the SDS resource files; on an
	// inline entry in the bootstrap Envoy silently ignores it. Comment
	// lines may mention it.
	for _, line := range strings.Split(envoyYaml, "\n") {
		if !strings.HasPrefix(strings.TrimSpace(line), "#") && strings.Contains(line, "watched_directory") {
			t.Errorf("patched envoy.yaml contains watched_directory outside the SDS resource files: %q", line)
		}
	}
	for _, key := range []string{"sds-servicedns-cert.yaml", "sds-podidentity-cert.yaml", "sds-servicedns-validation.yaml", "sds-actor-identity-validation.yaml"} {
		if !strings.Contains(data[key], "watched_directory") {
			t.Errorf("SDS resource %q is missing watched_directory; rotation would be silently broken", key)
		}
	}

	// The additional processor is spliced in below the policy ext_proc on
	// both HTTP chains, so it sees only requests the policy allowed.
	spliced := 0
	for _, filters := range httpFilterChains(t, envoyYaml) {
		policyAt, additionalAt := -1, -1
		for i, f := range filters {
			switch extProcCluster(f) {
			case "ext_proc_server":
				policyAt = i
			case additionalEgressExtprocCluster:
				additionalAt = i
			}
		}
		if additionalAt < 0 {
			continue
		}
		spliced++
		if policyAt < 0 || policyAt > additionalAt {
			t.Errorf("additional ext_proc at http_filters[%d] runs before the policy ext_proc at [%d]", additionalAt, policyAt)
		}
	}
	if spliced != 2 {
		t.Errorf("additional ext_proc spliced into %d HTTP chains, want 2", spliced)
	}
}

// httpFilterChains returns the http_filters of every HTTP connection manager
// in the bootstrap's static listeners.
func httpFilterChains(t *testing.T, envoyYaml string) [][]map[string]any {
	t.Helper()
	var bootstrap struct {
		StaticResources struct {
			Listeners []struct {
				FilterChains []struct {
					Filters []struct {
						Name        string `json:"name"`
						TypedConfig struct {
							HTTPFilters []map[string]any `json:"http_filters"`
						} `json:"typed_config"`
					} `json:"filters"`
				} `json:"filter_chains"`
			} `json:"listeners"`
		} `json:"static_resources"`
	}
	if err := yaml.Unmarshal([]byte(envoyYaml), &bootstrap); err != nil {
		t.Fatalf("patched envoy.yaml does not parse as a bootstrap: %v", err)
	}
	var chains [][]map[string]any
	for _, l := range bootstrap.StaticResources.Listeners {
		for _, fc := range l.FilterChains {
			for _, f := range fc.Filters {
				if f.Name == "envoy.filters.network.http_connection_manager" {
					chains = append(chains, f.TypedConfig.HTTPFilters)
				}
			}
		}
	}
	return chains
}

// extProcCluster returns the cluster an ext_proc filter dials, or "" for any
// other filter.
func extProcCluster(filter map[string]any) string {
	if filter["name"] == "envoy.filters.http.composite" {
		typedConfig, _ := filter["typed_config"].(map[string]any)
		matcher, _ := typedConfig["matcher"].(map[string]any)
		matcherList, _ := matcher["matcher_list"].(map[string]any)
		matchers, _ := matcherList["matchers"].([]any)
		if len(matchers) > 0 {
			m, _ := matchers[0].(map[string]any)
			onMatch, _ := m["on_match"].(map[string]any)
			action, _ := onMatch["action"].(map[string]any)
			actionConfig, _ := action["typed_config"].(map[string]any)
			inner, _ := actionConfig["typed_config"].(map[string]any)
			filter = inner
		}
	}
	if filter["name"] != "envoy.filters.http.ext_proc" {
		return ""
	}
	typedConfig, _ := filter["typed_config"].(map[string]any)
	grpcService, _ := typedConfig["grpc_service"].(map[string]any)
	envoyGRPC, _ := grpcService["envoy_grpc"].(map[string]any)
	name, _ := envoyGRPC["cluster_name"].(string)
	return name
}

// The plain GKE install renders the base kustomization, not the raw
// directory: the directory would re-apply pod-certificate-controller.yaml and
// undo the size10 flags and the WORKERS_PER_SIGNER value.
func TestSystemOverlayDefaultIsBase(t *testing.T) {
	if got := SystemOverlay(&config.Config{Router: config.RouterEnvoy}); got != installDir+"/base" {
		t.Errorf("SystemOverlay(envoy, GKE) = %q, want %s/base", got, installDir)
	}
}

// pinnedWorkloads returns the Deployment and StatefulSet names in a rendered
// manifest that carry the cordon-system-infra-components node pinning, mapped
// to the pool each one selects, and every workload name seen. Only the shared
// pool spreads its replicas, and no pool requires anti-affinity: that would
// need a node per pod.
func pinnedWorkloads(t *testing.T, manifest []byte) (pinned map[string]string, all []string) {
	t.Helper()
	pinned = map[string]string{}
	for _, doc := range strings.Split(string(manifest), "\n---\n") {
		var obj struct {
			Kind     string `json:"kind"`
			Metadata struct {
				Name string `json:"name"`
			} `json:"metadata"`
			Spec struct {
				Template struct {
					Metadata struct {
						Labels map[string]string `json:"labels"`
					} `json:"metadata"`
					Spec struct {
						NodeSelector              map[string]string `json:"nodeSelector"`
						Tolerations               []map[string]any  `json:"tolerations"`
						Affinity                  map[string]any    `json:"affinity"`
						TopologySpreadConstraints []map[string]any  `json:"topologySpreadConstraints"`
					} `json:"spec"`
				} `json:"template"`
			} `json:"spec"`
		}
		if err := yaml.Unmarshal([]byte(doc), &obj); err != nil {
			t.Fatalf("rendered document is not valid YAML: %v", err)
		}
		if obj.Kind != "Deployment" && obj.Kind != "StatefulSet" {
			continue
		}
		all = append(all, obj.Metadata.Name)
		podSpec := obj.Spec.Template.Spec
		pool := podSpec.NodeSelector["ate.dev/workloadType"]
		if pool == "" {
			continue
		}
		if !slices.ContainsFunc(podSpec.Tolerations, func(tol map[string]any) bool {
			return tol["key"] == "ate.dev/workloadType" && tol["value"] == pool
		}) {
			t.Errorf("workload %s selects pool %s but does not tolerate its taint", obj.Metadata.Name, pool)
		}
		if podSpec.Affinity["podAntiAffinity"] != nil {
			t.Errorf("workload %s has pod anti-affinity", obj.Metadata.Name)
		}
		if spread := len(podSpec.TopologySpreadConstraints) > 0; spread != (pool == "ate-system-infra") {
			t.Errorf("workload %s in pool %s: topology spread = %v", obj.Metadata.Name, pool, spread)
		}
		// The spread narrows on the app label; without it the workload would
		// spread against the whole pool instead of its own replicas.
		if pool == "ate-system-infra" && obj.Spec.Template.Metadata.Labels["app"] == "" {
			t.Errorf("workload %s has no app label to spread its replicas by", obj.Metadata.Name)
		}
		pinned[obj.Metadata.Name] = pool
	}
	return pinned, all
}

// Under --cordon-system-infra-components every system infra apply path has
// to carry the pinning, since each workload reaches the cluster through a
// different one: the system bundle, the lone redeploy files, the podcert
// overlay, the postgres file, the egress variants, and the bundled credential
// provider. postgres gets a pool of its own; every other system infra
// workload shares one.
func TestRenderCordonSystemInfraComponents(t *testing.T) {
	root := repoRoot(t)
	for _, tc := range []struct {
		name string
		cfg  config.Config
		path func(e *Env) string
		want []string
	}{
		{
			name: "base bundle",
			cfg:  config.Config{Router: config.RouterEnvoy},
			path: func(e *Env) string { return e.Cfg.Path(SystemOverlay(e.Cfg)) },
			want: []string{"ate-api-server", "ate-idp-server", "ate-controller", "atenet-router"},
		},
		{
			name: "kind bundle",
			cfg:  config.Config{Router: config.RouterEnvoy, Kind: true},
			path: func(e *Env) string { return e.Cfg.Path(SystemOverlay(e.Cfg)) },
			want: []string{"ate-api-server", "ate-idp-server", "ate-controller", "atenet-router"},
		},
		{
			name: "agentgateway bundle",
			cfg:  config.Config{Router: config.RouterAgentgateway},
			path: func(e *Env) string { return e.Cfg.Path(SystemOverlay(e.Cfg)) },
			want: []string{"ate-api-server", "ate-idp-server", "ate-controller", "atenet-router"},
		},
		{
			name: "api server file",
			path: func(e *Env) string { return e.Cfg.Manifest("ate-api-server.yaml") },
			want: []string{"ate-api-server"},
		},
		{
			name: "kind api server overlay",
			cfg:  config.Config{Kind: true},
			path: func(e *Env) string { return e.apiServerManifestPath() },
			want: []string{"ate-api-server"},
		},
		{
			name: "idp server file",
			path: func(e *Env) string { return e.idpServerManifestPath() },
			want: []string{"ate-idp-server"},
		},
		{
			name: "podcert file",
			path: func(e *Env) string { return e.Cfg.Manifest("pod-certificate-controller.yaml") },
			want: []string{"podcertificate-controller"},
		},
		{
			name: "podcert size10 overlay",
			cfg:  config.Config{ClusterSize: config.ClusterSizeSize10},
			path: func(e *Env) string { return e.Cfg.Manifest("podcert-size10") },
			want: []string{"podcertificate-controller"},
		},
		{
			name: "postgres file",
			path: func(e *Env) string { return e.postgresManifestPath() },
			want: []string{"postgres"},
		},
		{
			name: "egress file",
			path: func(e *Env) string { return e.atenetEgressManifestPath() },
			want: []string{"atenet-egress"},
		},
		{
			name: "agentgateway egress overlay",
			cfg:  config.Config{Router: config.RouterAgentgateway},
			path: func(e *Env) string { return e.Cfg.Path(installDir + "/agentgateway-egress") },
			want: []string{"atenet-egress"},
		},
		{
			name: "credential provider file",
			path: func(e *Env) string { return e.k8sCredentialProviderPath(k8sCredentialProviderManifest) },
			want: []string{k8sCredentialProviderDeployment},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := tc.cfg
			cfg.Root = root
			cfg.CordonSystemInfraComponents = true
			e := &Env{Cfg: &cfg}

			rendered, err := e.render(tc.path(e))
			if err != nil {
				t.Fatalf("render: %v", err)
			}
			pinned, all := pinnedWorkloads(t, rendered)
			for _, name := range tc.want {
				if !slices.Contains(all, name) {
					t.Errorf("rendered manifest has no workload %s (found %v)", name, all)
				}
				want := "ate-system-infra"
				if name == "postgres" {
					want = "ate-postgres"
				}
				if got := pinned[name]; got != want {
					t.Errorf("workload %s pinned to pool %q, want %q", name, got, want)
				}
			}
			// The DaemonSet-shaped and demo workloads stay off the pools; only
			// the named system infra workloads are pinned.
			for name := range pinned {
				if !slices.Contains(tc.want, name) {
					t.Errorf("workload %s is pinned but is not a system infra workload", name)
				}
			}
		})
	}
}

// The extproc-patched egress manifest arrives as bytes, and the pinning has to
// reach it too.
func TestRenderBytesCordonSystemInfraComponents(t *testing.T) {
	e := &Env{Cfg: &config.Config{
		Root:                           repoRoot(t),
		CordonSystemInfraComponents:    true,
		AdditionalEgressExtprocService: "ate-system/foo:50051",
	}}
	patched, err := e.patchAtenetEgressManifest()
	if err != nil {
		t.Fatalf("patchAtenetEgressManifest: %v", err)
	}
	rendered, err := e.renderBytes(patched)
	if err != nil {
		t.Fatalf("renderBytes: %v", err)
	}
	pinned, _ := pinnedWorkloads(t, rendered)
	if pinned["atenet-egress"] != "ate-system-infra" {
		t.Errorf("atenet-egress is not pinned in the composed extproc manifest (pinned: %v)", pinned)
	}
	if !strings.Contains(string(rendered), additionalEgressExtprocCluster) {
		t.Error("composition dropped the spliced extproc cluster")
	}
}

// Without the flag, render is a plain read or build and adds nothing.
func TestRenderWithoutCordonLeavesManifestsAlone(t *testing.T) {
	e := &Env{Cfg: &config.Config{Root: repoRoot(t)}}
	rendered, err := e.render(e.Cfg.Manifest("ate-api-server.yaml"))
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	if pinned, _ := pinnedWorkloads(t, rendered); len(pinned) != 0 {
		t.Errorf("render without --cordon-system-infra-components pinned %v", pinned)
	}
	raw, err := os.ReadFile(e.Cfg.Manifest("ate-api-server.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if string(rendered) != string(raw) {
		t.Error("render of a plain file without --cordon-system-infra-components is not the file's bytes")
	}
}

// dataPlaneWorkloads returns the DaemonSets and Deployments in a rendered
// manifest, by name.
func dataPlaneWorkloads(t *testing.T, manifest []byte) (daemonSets map[string]appsv1.DaemonSet, deployments map[string]appsv1.Deployment) {
	t.Helper()
	daemonSets, deployments = map[string]appsv1.DaemonSet{}, map[string]appsv1.Deployment{}
	for _, doc := range strings.Split(string(manifest), "\n---\n") {
		var meta metav1.TypeMeta
		if err := yaml.Unmarshal([]byte(doc), &meta); err != nil {
			t.Fatalf("rendered document is not valid YAML: %v", err)
		}
		switch meta.Kind {
		case "DaemonSet":
			var ds appsv1.DaemonSet
			if err := yaml.Unmarshal([]byte(doc), &ds); err != nil {
				t.Fatalf("decoding DaemonSet: %v", err)
			}
			daemonSets[ds.Name] = ds
		case "Deployment":
			var d appsv1.Deployment
			if err := yaml.Unmarshal([]byte(doc), &d); err != nil {
				t.Fatalf("decoding Deployment: %v", err)
			}
			deployments[d.Name] = d
		}
	}
	return daemonSets, deployments
}

// Under --fake-data-plane every path that applies atelet or ate-controller
// carries the fake data plane: fake-atelet in atelet's DaemonSet, with the
// storage settings of atelet's objectstore-plugin, whose writes it takes
// over, ate-controller at zero replicas, and fake-workersync beside them.
func TestRenderFakeDataPlane(t *testing.T) {
	root := repoRoot(t)
	const ateletDS = "atelet"
	for _, tc := range []struct {
		name           string
		cfg            config.Config
		path           func(e *Env) string
		wantAtelet     bool
		wantController bool
		// wantStorage is the ATE_STORAGE_BACKEND atelet's
		// objectstore-plugin reads.
		wantStorage string
	}{
		{
			name:       "base bundle",
			cfg:        config.Config{Router: config.RouterEnvoy},
			path:       func(e *Env) string { return e.Cfg.Path(SystemOverlay(e.Cfg)) },
			wantAtelet: true, wantController: true, wantStorage: "gcs",
		},
		{
			name:       "kind bundle",
			cfg:        config.Config{Router: config.RouterEnvoy, Kind: true},
			path:       func(e *Env) string { return e.Cfg.Path(SystemOverlay(e.Cfg)) },
			wantAtelet: true, wantController: true, wantStorage: "s3",
		},
		{
			name:       "agentgateway bundle",
			cfg:        config.Config{Router: config.RouterAgentgateway},
			path:       func(e *Env) string { return e.Cfg.Path(SystemOverlay(e.Cfg)) },
			wantAtelet: true, wantController: true, wantStorage: "gcs",
		},
		{
			name:       "kind agentgateway bundle",
			cfg:        config.Config{Router: config.RouterAgentgateway, Kind: true},
			path:       func(e *Env) string { return e.Cfg.Path(SystemOverlay(e.Cfg)) },
			wantAtelet: true, wantController: true, wantStorage: "s3",
		},
		{
			name:       "atelet file",
			path:       func(e *Env) string { return e.Cfg.Manifest("atelet.yaml") },
			wantAtelet: true, wantStorage: "gcs",
		},
		{
			name:       "kind atelet overlay",
			cfg:        config.Config{Kind: true},
			path:       func(e *Env) string { return e.ateletManifestPath() },
			wantAtelet: true, wantStorage: "s3",
		},
		{
			name:           "controller file",
			path:           func(e *Env) string { return e.Cfg.Manifest("ate-controller.yaml") },
			wantController: true,
		},
		{
			name:           "controller file under cordon",
			cfg:            config.Config{CordonSystemInfraComponents: true},
			path:           func(e *Env) string { return e.Cfg.Manifest("ate-controller.yaml") },
			wantController: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := tc.cfg
			cfg.Root = root
			cfg.FakeDataPlane = true
			e := &Env{Cfg: &cfg}

			rendered, err := e.render(tc.path(e))
			if err != nil {
				t.Fatalf("renderDataPlane: %v", err)
			}
			daemonSets, deployments := dataPlaneWorkloads(t, rendered)

			if d, ok := deployments[fakeWorkersyncDeployment]; !ok {
				t.Errorf("rendered manifest has no Deployment %s", fakeWorkersyncDeployment)
			} else if d.Spec.Strategy.Type != appsv1.RecreateDeploymentStrategyType {
				// A rolling update would run two at once.
				t.Errorf("%s strategy = %q, want %s", fakeWorkersyncDeployment, d.Spec.Strategy.Type, appsv1.RecreateDeploymentStrategyType)
			}

			if ds, ok := daemonSets[ateletDS]; ok != tc.wantAtelet {
				t.Errorf("DaemonSet %s present = %v, want %v", ateletDS, ok, tc.wantAtelet)
			} else if ok {
				pod := ds.Spec.Template
				if pod.Labels["ate.dev/fake-atelet"] != "true" {
					t.Errorf("fake-atelet pods carry labels %v, want ate.dev/fake-atelet=true", pod.Labels)
				}
				if len(pod.Spec.InitContainers) != 0 {
					t.Errorf("fake-atelet pods keep atelet's init containers %v", pod.Spec.InitContainers)
				}
				for _, v := range pod.Spec.Volumes {
					if v.HostPath != nil {
						t.Errorf("fake-atelet pods keep atelet's hostPath volume %s", v.Name)
					}
				}
				if _, ok := pod.Annotations["prometheus.io/scrape"]; ok {
					t.Error("fake-atelet pods keep atelet's scrape annotation, but fake-atelet serves no metrics")
				}
				if pod.Spec.ServiceAccountName != "atelet" {
					t.Errorf("fake-atelet runs as %q, want atelet's service account", pod.Spec.ServiceAccountName)
				}
				c := pod.Spec.Containers[0]
				if want := images.KoReference("cmd/benchmarking/isolate/fake-atelet"); c.Image != want {
					t.Errorf("atelet container image = %q, want %q", c.Image, want)
				}
				// fake-atelet runs with its defaults, tuned only through the
				// ConfigMap a benchmark writes, beside the sidecar's envFrom.
				if len(c.Args) != 0 {
					t.Errorf("fake-atelet args = %v, want none", c.Args)
				}
				var tuning *corev1.ConfigMapEnvSource
				for _, src := range c.EnvFrom {
					if src.ConfigMapRef != nil && src.ConfigMapRef.Name == "fake-atelet-tuning" {
						tuning = src.ConfigMapRef
					}
				}
				if tuning == nil || tuning.Optional == nil || !*tuning.Optional {
					t.Errorf("fake-atelet envFrom = %+v, want the optional fake-atelet-tuning ConfigMap", c.EnvFrom)
				}
				if !slices.ContainsFunc(c.EnvFrom, func(src corev1.EnvFromSource) bool {
					return src.ConfigMapRef != nil && src.ConfigMapRef.Name == otelConfigMap
				}) {
					t.Errorf("fake-atelet envFrom = %+v, lost %s", c.EnvFrom, otelConfigMap)
				}
				for _, p := range c.Ports {
					if p.HostPort != 0 {
						t.Errorf("fake-atelet port %s keeps hostPort %d", p.Name, p.HostPort)
					}
				}
				// The probes are atelet's, kept by name; the ports
				// replacement must still declare the ones they target.
				for _, probe := range []*corev1.Probe{c.ReadinessProbe, c.LivenessProbe} {
					if probe == nil || probe.HTTPGet == nil || probe.HTTPGet.Port.StrVal == "" {
						continue
					}
					if !slices.ContainsFunc(c.Ports, func(p corev1.ContainerPort) bool { return p.Name == probe.HTTPGet.Port.StrVal }) {
						t.Errorf("fake-atelet probe %s targets port %q, which the container does not declare", probe.HTTPGet.Path, probe.HTTPGet.Port.StrVal)
					}
				}
				env := storageEnv(storageSettings(t, e), c)
				if env["ATE_STORAGE_BACKEND"] != tc.wantStorage {
					t.Errorf("fake-atelet ATE_STORAGE_BACKEND = %q, want objectstore-plugin's %q", env["ATE_STORAGE_BACKEND"], tc.wantStorage)
				}
				if tc.wantStorage == "s3" && env["AWS_ENDPOINT_URL"] == "" {
					t.Error("fake-atelet lacks objectstore-plugin's AWS_ENDPOINT_URL")
				}
			}

			if d, ok := deployments["ate-controller"]; ok != tc.wantController {
				t.Errorf("Deployment ate-controller present = %v, want %v", ok, tc.wantController)
			} else if ok && (d.Spec.Replicas == nil || *d.Spec.Replicas != 0) {
				t.Errorf("ate-controller replicas = %v, want 0", d.Spec.Replicas)
			}

			// Both components compose: the cordon pinning survives the fake
			// one, and reaches fake-workersync, which stands in for
			// ate-controller.
			if cfg.CordonSystemInfraComponents {
				pinned, _ := pinnedWorkloads(t, rendered)
				for _, name := range []string{"ate-controller", fakeWorkersyncDeployment} {
					if pinned[name] != "ate-system-infra" {
						t.Errorf("under --cordon-system-infra-components %s is pinned to %q, want ate-system-infra", name, pinned[name])
					}
				}
			}
		})
	}
}

// Under --e2e-tuning every path that applies atelet appends the e2e tuning
// flags without dropping the overlay's own args, and a non-e2e kind render
// keeps atelet on its default snapshot delays.
func TestRenderE2ETuning(t *testing.T) {
	root := repoRoot(t)
	const ateletDS = "atelet"
	for _, tc := range []struct {
		name       string
		cfg        config.Config
		path       func(e *Env) string
		wantAtelet bool
		wantArgs   []string
	}{
		{
			name:       "base bundle",
			cfg:        config.Config{Router: config.RouterEnvoy},
			path:       func(e *Env) string { return e.Cfg.Path(SystemOverlay(e.Cfg)) },
			wantAtelet: true,
			wantArgs:   []string{"--grpc-server-cred-bundle=/run/podidentity.podcert.ate.dev/credential-bundle.pem", "--snapshot-upload-delay=2s", "--snapshot-detach-delay=30s"},
		},
		{
			name:       "kind bundle",
			cfg:        config.Config{Router: config.RouterEnvoy, Kind: true},
			path:       func(e *Env) string { return e.Cfg.Path(SystemOverlay(e.Cfg)) },
			wantAtelet: true,
			wantArgs:   []string{"--localhost-registry-replacement=kind-registry:5000", "--log-level=debug", "--snapshot-upload-delay=2s", "--snapshot-detach-delay=30s"},
		},
		{
			name:       "agentgateway bundle",
			cfg:        config.Config{Router: config.RouterAgentgateway},
			path:       func(e *Env) string { return e.Cfg.Path(SystemOverlay(e.Cfg)) },
			wantAtelet: true,
			wantArgs:   []string{"--grpc-server-cred-bundle=/run/podidentity.podcert.ate.dev/credential-bundle.pem", "--snapshot-upload-delay=2s", "--snapshot-detach-delay=30s"},
		},
		{
			name:       "kind agentgateway bundle",
			cfg:        config.Config{Router: config.RouterAgentgateway, Kind: true},
			path:       func(e *Env) string { return e.Cfg.Path(SystemOverlay(e.Cfg)) },
			wantAtelet: true,
			wantArgs:   []string{"--localhost-registry-replacement=kind-registry:5000", "--log-level=debug", "--snapshot-upload-delay=2s", "--snapshot-detach-delay=30s"},
		},
		{
			name:       "atelet file",
			path:       func(e *Env) string { return e.Cfg.Manifest("atelet.yaml") },
			wantAtelet: true,
			wantArgs:   []string{"--grpc-server-cred-bundle=/run/podidentity.podcert.ate.dev/credential-bundle.pem", "--snapshot-upload-delay=2s", "--snapshot-detach-delay=30s"},
		},
		{
			name:       "kind atelet overlay",
			cfg:        config.Config{Kind: true},
			path:       func(e *Env) string { return e.ateletManifestPath() },
			wantAtelet: true,
			wantArgs:   []string{"--localhost-registry-replacement=kind-registry:5000", "--log-level=debug", "--snapshot-upload-delay=2s", "--snapshot-detach-delay=30s"},
		},
		{
			name: "api server file without atelet",
			path: func(e *Env) string { return e.Cfg.Manifest("ate-api-server.yaml") },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := tc.cfg
			cfg.Root = root
			cfg.E2ETuning = true
			e := &Env{Cfg: &cfg}

			rendered, err := e.render(tc.path(e))
			if err != nil {
				t.Fatalf("render: %v", err)
			}
			daemonSets, _ := dataPlaneWorkloads(t, rendered)
			ds, ok := daemonSets[ateletDS]
			if ok != tc.wantAtelet {
				t.Fatalf("DaemonSet %s present = %v, want %v", ateletDS, ok, tc.wantAtelet)
			}
			if !ok {
				return
			}
			args := ds.Spec.Template.Spec.Containers[0].Args
			for _, want := range tc.wantArgs {
				if !slices.Contains(args, want) {
					t.Errorf("atelet args = %v, missing %q", args, want)
				}
			}
		})
	}

	t.Run("kind without e2e-tuning omits snapshot delays", func(t *testing.T) {
		e := &Env{Cfg: &config.Config{Root: root, Kind: true}}
		rendered, err := e.render(e.ateletManifestPath())
		if err != nil {
			t.Fatalf("render: %v", err)
		}
		daemonSets, _ := dataPlaneWorkloads(t, rendered)
		args := daemonSets[ateletDS].Spec.Template.Spec.Containers[0].Args
		if !slices.Contains(args, "--log-level=debug") {
			t.Errorf("kind atelet args = %v, missing --log-level=debug", args)
		}
		for _, arg := range args {
			if strings.HasPrefix(arg, "--snapshot-upload-delay") || strings.HasPrefix(arg, "--snapshot-detach-delay") {
				t.Errorf("kind atelet without --e2e-tuning carries %q in args %v", arg, args)
			}
		}
	})

	t.Run("composes with fake-data-plane", func(t *testing.T) {
		e := &Env{Cfg: &config.Config{Root: root, E2ETuning: true, FakeDataPlane: true}}
		rendered, err := e.render(e.ateletManifestPath())
		if err != nil {
			t.Fatalf("render: %v", err)
		}
		daemonSets, _ := dataPlaneWorkloads(t, rendered)
		if args := daemonSets[ateletDS].Spec.Template.Spec.Containers[0].Args; len(args) != 0 {
			t.Errorf("fake-atelet args = %v, want none", args)
		}
	})
}

// Operator components compose after ours, in the order given, so they patch
// the result of the installer's own components.
func TestRenderOperatorComponentsAfterOurs(t *testing.T) {
	// Each replaces atelet's args; the last one composed wins.
	component := func(arg string) string {
		dir := t.TempDir()
		body := `apiVersion: kustomize.config.k8s.io/v1alpha1
kind: Component
patches:
  - target:
      kind: DaemonSet
      name: atelet
    patch: |-
      - op: replace
        path: /spec/template/spec/containers/0/args
        value: [` + arg + `]
`
		if err := os.WriteFile(filepath.Join(dir, "kustomization.yaml"), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
		return dir
	}
	first, second := component("--first"), component("--second")
	e := &Env{Cfg: &config.Config{Root: repoRoot(t), E2ETuning: true, Components: []string{first, second}}}

	rendered, err := e.render(e.Cfg.Manifest("atelet.yaml"))
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	daemonSets, _ := dataPlaneWorkloads(t, rendered)
	if args, want := daemonSets["atelet"].Spec.Template.Spec.Containers[0].Args, []string{"--second"}; !slices.Equal(args, want) {
		t.Errorf("atelet args = %v, want %v", args, want)
	}
}

// objectStorePluginSidecars returns the objectstore-plugin init container of
// atelet and of ate-api-server, failing unless each has exactly one.
func objectStorePluginSidecars(t *testing.T, manifest []byte) (node, control corev1.Container) {
	t.Helper()
	daemonSets, deployments := dataPlaneWorkloads(t, manifest)
	find := func(workload string, spec corev1.PodSpec) corev1.Container {
		var found []corev1.Container
		for _, c := range spec.InitContainers {
			if c.Name == "objectstore-plugin" {
				found = append(found, c)
			}
		}
		if len(found) != 1 {
			t.Fatalf("%s has %d objectstore-plugin init containers, want 1", workload, len(found))
		}
		return found[0]
	}
	return find("atelet", daemonSets["atelet"].Spec.Template.Spec),
		find("ate-api-server", deployments["ate-api-server"].Spec.Template.Spec)
}

// providerImageComponent writes a component that sets the objectstore-plugin
// image of each workload in targets, given as kind and name.
func providerImageComponent(t *testing.T, targets ...[2]string) string {
	t.Helper()
	body := "apiVersion: kustomize.config.k8s.io/v1alpha1\nkind: Component\npatches:\n"
	for _, target := range targets {
		body += fmt.Sprintf(`  - target:
      kind: %s
      name: %s
    patch: |-
      apiVersion: apps/v1
      kind: %s
      metadata:
        name: %s
      spec:
        template:
          spec:
            initContainers:
              - name: objectstore-plugin
                image: example.invalid/objectstore-plugin:v1
`, target[0], target[1], target[0], target[1])
	}
	return writeComponent(t, body)
}

// writeComponent writes body as the kustomization of a new component directory.
func writeComponent(t *testing.T, body string) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "kustomization.yaml"), []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	return dir
}

// Under the external backend, rendering fails when a component leaves either
// objectstore-plugin sidecar on the in-tree image, naming the workload and the
// component.
func TestRenderExternalStorageRequiresProviderImages(t *testing.T) {
	root := repoRoot(t)
	node := [2]string{"DaemonSet", "atelet"}
	control := [2]string{"Deployment", "ate-api-server"}
	for _, tc := range []struct {
		name    string
		path    string
		targets [][2]string
		wantErr string // empty for success
	}{
		{name: "both patched", path: SystemOverlay(&config.Config{}), targets: [][2]string{node, control}},
		{name: "atelet alone patched", path: installDir + "/atelet.yaml", targets: [][2]string{node}},
		{name: "no target matches", path: SystemOverlay(&config.Config{}), targets: [][2]string{{"DaemonSet", "atelet-node"}, {"Deployment", "api-server"}}, wantErr: "container objectstore-plugin in"},
		{name: "atelet not patched", path: SystemOverlay(&config.Config{}), targets: [][2]string{control}, wantErr: "container objectstore-plugin in DaemonSet atelet"},
		{name: "ate-api-server not patched", path: SystemOverlay(&config.Config{}), targets: [][2]string{node}, wantErr: "container objectstore-plugin in Deployment ate-api-server"},
		{name: "ate-api-server alone not patched", path: installDir + "/ate-api-server.yaml", targets: [][2]string{node}, wantErr: "container objectstore-plugin in Deployment ate-api-server"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			component := providerImageComponent(t, tc.targets...)
			e := &Env{Cfg: &config.Config{
				Root:           root,
				Router:         config.RouterEnvoy,
				StorageBackend: config.StorageBackendExternal,
				Components:     []string{component},
			}}
			_, err := e.render(e.Cfg.Path(tc.path))
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("render: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatal("render = nil error, want an error")
			}
			for _, want := range []string{tc.wantErr, images.KoReference("cmd/objectstore-plugin"), "--component " + component} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("render error %q does not contain %q", err, want)
				}
			}
		})
	}
}

// Every --component patch must select a resource in some manifest that deploy
// ate-system renders. The errors name the component, the patch and its target.
func TestCheckComponentTargets(t *testing.T) {
	root := repoRoot(t)
	example := filepath.Join(root, "docs", "examples", "object-store-provider-component")
	for _, tc := range []struct {
		name       string
		cfg        config.Config
		components func(t *testing.T) []string
		// wantErr returns the substrings the error must contain, given the
		// component directories; nil for success.
		wantErr func(dirs []string) []string
	}{
		{
			name:       "no components renders nothing",
			cfg:        config.Config{Root: t.TempDir()},
			components: func(*testing.T) []string { return nil },
		},
		{
			name:       "example component",
			cfg:        config.Config{Router: config.RouterEnvoy, StorageBackend: config.StorageBackendExternal},
			components: func(*testing.T) []string { return []string{example} },
		},
		{
			name:       "example component kind agentgateway",
			cfg:        config.Config{Router: config.RouterAgentgateway, Kind: true, StorageBackend: config.StorageBackendExternal},
			components: func(*testing.T) []string { return []string{example} },
		},
		{
			name: "targets outside the system overlay",
			cfg:  config.Config{Router: config.RouterEnvoy},
			components: func(t *testing.T) []string {
				return []string{providerImageComponent(t, [2]string{"Deployment", "atenet-egress"}, [2]string{"Deployment", "podcertificate-controller"}, [2]string{"StatefulSet", "postgres"})}
			},
		},
		{
			name: "agentgateway egress",
			cfg:  config.Config{Router: config.RouterAgentgateway},
			components: func(t *testing.T) []string {
				return []string{providerImageComponent(t, [2]string{"Deployment", "atenet-egress"})}
			},
		},
		{
			name: "skipped atenet-egress",
			cfg:  config.Config{Router: config.RouterEnvoy, NoAtenetEgress: true},
			components: func(t *testing.T) []string {
				return []string{providerImageComponent(t, [2]string{"Deployment", "atenet-egress"})}
			},
			wantErr: func(dirs []string) []string {
				return []string{"--component " + dirs[0] + `: patch patches[0] targets {kind="Deployment" name="atenet-egress"}`}
			},
		},
		{
			name: "skipped agentgateway egress",
			cfg:  config.Config{Router: config.RouterAgentgateway, NoAtenetEgress: true},
			components: func(t *testing.T) []string {
				return []string{providerImageComponent(t, [2]string{"Deployment", "atenet-egress"})}
			},
			wantErr: func(dirs []string) []string {
				return []string{"--component " + dirs[0] + `: patch patches[0] targets {kind="Deployment" name="atenet-egress"}`}
			},
		},
		{
			name: "skipped atenet-router",
			cfg:  config.Config{Router: config.RouterEnvoy, NoAtenetRouter: true},
			components: func(t *testing.T) []string {
				return []string{providerImageComponent(t, [2]string{"DaemonSet", "atelet"}, [2]string{"Deployment", "atenet-router"})}
			},
			wantErr: func(dirs []string) []string {
				return []string{"--component " + dirs[0] + `: patch patches[1] targets {kind="Deployment" name="atenet-router"}`}
			},
		},
		{
			name: "patch that deletes its target",
			cfg:  config.Config{Router: config.RouterEnvoy},
			components: func(t *testing.T) []string {
				return []string{writeComponent(t, `apiVersion: kustomize.config.k8s.io/v1alpha1
kind: Component
patches:
  - target:
      kind: PodMonitoring
      name: atenet-router-envoy
    patch: |-
      apiVersion: monitoring.googleapis.com/v1
      kind: PodMonitoring
      metadata:
        name: atenet-router-envoy
      $patch: delete
`)}
			},
		},
		{
			name: "patch that renames its target",
			cfg:  config.Config{Router: config.RouterEnvoy},
			components: func(t *testing.T) []string {
				return []string{writeComponent(t, `apiVersion: kustomize.config.k8s.io/v1alpha1
kind: Component
patches:
  - target:
      kind: Deployment
      name: ate-idp-server
    options:
      allowNameChange: true
    patch: |-
      - op: replace
        path: /metadata/name
        value: my-idp
`)}
			},
		},
		{
			name: "misspelled target",
			cfg:  config.Config{Router: config.RouterEnvoy},
			components: func(t *testing.T) []string {
				return []string{example, providerImageComponent(t, [2]string{"DaemonSet", "atelet"}, [2]string{"Deployment", "ate-api-srever"})}
			},
			wantErr: func(dirs []string) []string {
				return []string{"--component " + dirs[1] + `: patch patches[1] targets {kind="Deployment" name="ate-api-srever"}, which matches no control plane resource`}
			},
		},
		{
			name: "every unmatched patch",
			cfg:  config.Config{Router: config.RouterEnvoy},
			components: func(t *testing.T) []string {
				return []string{
					providerImageComponent(t, [2]string{"DaemonSet", "atelet-node"}),
					providerImageComponent(t, [2]string{"Deployment", "api-server"}),
				}
			},
			wantErr: func(dirs []string) []string {
				return []string{
					"--component " + dirs[0] + `: patch patches[0] targets {kind="DaemonSet" name="atelet-node"}`,
					"--component " + dirs[1] + `: patch patches[0] targets {kind="Deployment" name="api-server"}`,
				}
			},
		},
		{
			name: "external backend with the in-tree image",
			cfg:  config.Config{Router: config.RouterEnvoy, StorageBackend: config.StorageBackendExternal},
			components: func(t *testing.T) []string {
				return []string{providerImageComponent(t, [2]string{"DaemonSet", "atelet"})}
			},
			wantErr: func([]string) []string {
				return []string{"container objectstore-plugin in Deployment ate-api-server still runs the in-tree image"}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := tc.cfg
			if cfg.Root == "" {
				cfg.Root = root
			}
			cfg.Components = tc.components(t)
			err := (&Env{Cfg: &cfg}).checkComponentTargets(nil)
			if tc.wantErr == nil {
				if err != nil {
					t.Fatalf("checkComponentTargets: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatal("checkComponentTargets = nil error, want an error")
			}
			for _, want := range tc.wantErr(cfg.Components) {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("checkComponentTargets error %q does not contain %q", err, want)
				}
			}
		})
	}
}

// The in-tree backends keep their storage settings and probe on both sidecars.
// Under the external backend no in-tree object store setting reaches either
// sidecar, on any overlay, and every other env source stays.
func TestRenderStorageBackend(t *testing.T) {
	root := repoRoot(t)
	sidecars := func(t *testing.T, cfg config.Config) (node, control corev1.Container) {
		t.Helper()
		cfg.Root = root
		e := &Env{Cfg: &cfg}
		rendered, err := e.render(e.Cfg.Path(SystemOverlay(e.Cfg)))
		if err != nil {
			t.Fatalf("render: %v", err)
		}
		return objectStorePluginSidecars(t, rendered)
	}
	for _, tc := range []struct {
		name string
		cfg  config.Config
	}{
		{name: "gcs", cfg: config.Config{Router: config.RouterEnvoy, StorageBackend: config.StorageBackendGCS}},
		{name: "s3 kind", cfg: config.Config{Router: config.RouterEnvoy, Kind: true, StorageBackend: config.StorageBackendS3}},
		{name: "external", cfg: config.Config{Router: config.RouterEnvoy, StorageBackend: config.StorageBackendExternal}},
		{name: "external kind", cfg: config.Config{Router: config.RouterEnvoy, Kind: true, StorageBackend: config.StorageBackendExternal}},
		{name: "external agentgateway", cfg: config.Config{Router: config.RouterAgentgateway, StorageBackend: config.StorageBackendExternal}},
		{name: "external kind agentgateway", cfg: config.Config{Router: config.RouterAgentgateway, Kind: true, StorageBackend: config.StorageBackendExternal}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			external := tc.cfg.StorageBackend == config.StorageBackendExternal
			inTree := tc.cfg
			if external {
				inTree.StorageBackend = config.StorageBackendGCS
				if inTree.Kind {
					inTree.StorageBackend = config.StorageBackendS3
				}
				tc.cfg.Components = []string{providerImageComponent(t, [2]string{"DaemonSet", "atelet"}, [2]string{"Deployment", "ate-api-server"})}
			}
			node, control := sidecars(t, tc.cfg)
			inTreeNode, inTreeControl := node, control
			if external {
				inTreeNode, inTreeControl = sidecars(t, inTree)
			}
			for _, side := range []struct{ got, inTree corev1.Container }{{node, inTreeNode}, {control, inTreeControl}} {
				c := side.got
				var want []corev1.EnvFromSource
				for _, src := range side.inTree.EnvFrom {
					if !external || !isStorageEnvSource(src) {
						want = append(want, src)
					}
				}
				if !external && !slices.ContainsFunc(want, isStorageEnvSource) {
					t.Errorf("objectstore-plugin envFrom = %+v, want the in-tree storage settings", want)
				}
				if !reflect.DeepEqual(c.EnvFrom, want) {
					t.Errorf("objectstore-plugin envFrom = %+v, want %+v", c.EnvFrom, want)
				}
				for _, v := range c.Env {
					if v.Name == "ATE_STORAGE_BACKEND" || strings.HasPrefix(v.Name, "AWS_") {
						t.Errorf("objectstore-plugin env sets %s inline", v.Name)
					}
				}
				if !slices.ContainsFunc(c.Env, func(v corev1.EnvVar) bool { return v.Name == "POD_NAMESPACE" }) {
					t.Errorf("objectstore-plugin env = %+v, missing POD_NAMESPACE", c.Env)
				}
				if p := c.StartupProbe; p == nil || p.Exec == nil || !slices.Contains(p.Exec.Command, "healthcheck") {
					t.Errorf("objectstore-plugin startupProbe = %+v, want the in-tree healthcheck", p)
				}
			}
		})
	}
}

// isStorageEnvSource reports whether src is one of the in-tree object store
// settings: the ate-storage-config ConfigMap or the ate-storage-credentials
// Secret.
func isStorageEnvSource(src corev1.EnvFromSource) bool {
	return (src.ConfigMapRef != nil && src.ConfigMapRef.Name == "ate-storage-config") ||
		(src.SecretRef != nil && src.SecretRef.Name == "ate-storage-credentials")
}

// The example provider component replaces both objectstore-plugin sidecars
// while everything docs/reference/object-store-plugin-sidecar.md promises
// stays: the container name, the sockets, the mounts, and the exchange port
// with its Service port and network policy. Resolving images leaves the
// provider's image and args as written.
func TestRenderObjectStoreProviderComponent(t *testing.T) {
	const (
		image     = "example.invalid/objectstore-plugin:v0.1.0@sha256:0000000000000000000000000000000000000000000000000000000000000000"
		socketDir = "/run/objectstore-plugin"
		certDir   = "/run/servicedns.podcert.ate.dev"
	)
	root := repoRoot(t)
	src := images.Source{Repo: "example.com/substrate", Tag: "v1.2.3"}
	resolver := images.NewPrebuilt(src, func(context.Context, string) (string, error) {
		return "sha256:2222222222222222222222222222222222222222222222222222222222222222", nil
	})
	for _, kind := range []bool{false, true} {
		t.Run(fmt.Sprintf("kind=%t", kind), func(t *testing.T) {
			cfg := config.Config{
				Root:           root,
				Kind:           kind,
				Router:         config.RouterEnvoy,
				Images:         src,
				StorageBackend: config.StorageBackendExternal,
				Components:     []string{filepath.Join(root, "docs", "examples", "object-store-provider-component")},
			}
			rendered, err := (&Env{Cfg: &cfg, resolver: resolver}).renderSystemManifests(t.Context())
			if err != nil {
				t.Fatalf("render: %v", err)
			}
			daemonSets, deployments := dataPlaneWorkloads(t, rendered)
			node, control := objectStorePluginSidecars(t, rendered)
			for _, side := range []struct {
				workload, main, socket string
				pod                    corev1.PodSpec
				sidecar                corev1.Container
				mounts                 map[string]string
			}{
				{
					workload: "atelet", main: "atelet", socket: "node.sock",
					pod: daemonSets["atelet"].Spec.Template.Spec, sidecar: node,
					mounts: map[string]string{"objectstore-plugin": socketDir, "ate-base": "/var/lib/ate", "servicedns-ca": certDir},
				},
				{
					workload: "ate-api-server", main: "ate-api-server", socket: "control.sock",
					pod: deployments["ate-api-server"].Spec.Template.Spec, sidecar: control,
					mounts: map[string]string{"objectstore-plugin": socketDir, "servicedns": certDir, "podidentity": "/run/podidentity.podcert.ate.dev"},
				},
			} {
				c := side.sidecar
				if c.Image != image {
					t.Errorf("%s sidecar image = %q, want %q", side.workload, c.Image, image)
				}
				if c.RestartPolicy == nil || *c.RestartPolicy != corev1.ContainerRestartPolicyAlways {
					t.Errorf("%s sidecar restartPolicy = %v, want Always", side.workload, c.RestartPolicy)
				}
				if want := "--socket=" + socketDir + "/" + side.socket; !slices.Contains(c.Args, want) {
					t.Errorf("%s sidecar args = %q, want %s", side.workload, c.Args, want)
				}
				for _, arg := range c.Args {
					if strings.HasPrefix(arg, "--preview") {
						t.Errorf("%s sidecar args = %q, want no --preview on a provider image", side.workload, c.Args)
					}
				}
				if p := c.StartupProbe; p == nil || p.Exec == nil || p.GRPC != nil || p.HTTPGet != nil || p.TCPSocket != nil ||
					len(p.Exec.Command) == 0 || p.Exec.Command[0] != "/objectstore-plugin" {
					t.Errorf("%s sidecar startupProbe = %+v, want only the component's exec", side.workload, p)
				}
				for _, env := range c.Env {
					if env.Name == "ATE_STORAGE_BACKEND" || strings.HasPrefix(env.Name, "AWS_") {
						t.Errorf("%s sidecar env %s survives the external backend", side.workload, env.Name)
					}
				}
				if i := slices.IndexFunc(c.EnvFrom, isStorageEnvSource); i >= 0 {
					t.Errorf("%s sidecar envFrom %+v survives the external backend", side.workload, c.EnvFrom[i])
				}
				volumes := map[string]bool{}
				for _, v := range side.pod.Volumes {
					volumes[v.Name] = true
				}
				for name, path := range side.mounts {
					if !slices.ContainsFunc(c.VolumeMounts, func(m corev1.VolumeMount) bool { return m.Name == name && m.MountPath == path }) || !volumes[name] {
						t.Errorf("%s sidecar mounts = %+v, want volume %s at %s", side.workload, c.VolumeMounts, name, path)
					}
				}
				i := slices.IndexFunc(side.pod.Containers, func(m corev1.Container) bool { return m.Name == side.main })
				if i < 0 {
					t.Fatalf("%s has no %s container", side.workload, side.main)
				}
				main := side.pod.Containers[i]
				// Without the flag the binary's default names the same socket.
				for _, arg := range main.Args {
					if want := "--objectstore-plugin-socket=" + socketDir + "/" + side.socket; strings.HasPrefix(arg, "--objectstore-plugin-socket=") && arg != want {
						t.Errorf("%s arg %s, want %s", side.main, arg, want)
					}
				}
				if !slices.ContainsFunc(main.VolumeMounts, func(m corev1.VolumeMount) bool { return m.Name == "objectstore-plugin" && m.MountPath == socketDir }) {
					t.Errorf("%s does not share the objectstore-plugin volume at %s", side.main, socketDir)
				}
			}
			if i := slices.IndexFunc(node.VolumeMounts, func(m corev1.VolumeMount) bool { return m.Name == "ate-base" }); i < 0 ||
				node.VolumeMounts[i].MountPropagation == nil || *node.VolumeMounts[i].MountPropagation != corev1.MountPropagationHostToContainer {
				t.Errorf("atelet sidecar mounts = %+v, want ate-base with HostToContainer propagation", node.VolumeMounts)
			}
			if !slices.ContainsFunc(control.Ports, func(p corev1.ContainerPort) bool { return p.Name == "exchange" && p.ContainerPort == 8445 }) {
				t.Errorf("ate-api-server sidecar ports = %+v, want exchange 8445", control.Ports)
			}
			assertExchangeReachableFromAtelet(t, rendered)
		})
	}
}

// assertExchangeReachableFromAtelet checks that the api Service forwards port
// 8445 to the ate-api-server pods and that their network policy admits it only
// from atelet.
func assertExchangeReachableFromAtelet(t *testing.T, manifest []byte) {
	t.Helper()
	var service *corev1.Service
	var policy *networkingv1.NetworkPolicy
	for _, doc := range strings.Split(string(manifest), "\n---\n") {
		var meta metav1.PartialObjectMetadata
		if err := yaml.Unmarshal([]byte(doc), &meta); err != nil {
			t.Fatalf("rendered document is not valid YAML: %v", err)
		}
		switch {
		case meta.Kind == "Service" && meta.Name == "api":
			service = &corev1.Service{}
			if err := yaml.Unmarshal([]byte(doc), service); err != nil {
				t.Fatalf("decoding Service: %v", err)
			}
		case meta.Kind == "NetworkPolicy" && meta.Name == "ate-api-server":
			policy = &networkingv1.NetworkPolicy{}
			if err := yaml.Unmarshal([]byte(doc), policy); err != nil {
				t.Fatalf("decoding NetworkPolicy: %v", err)
			}
		}
	}
	if service == nil || !slices.ContainsFunc(service.Spec.Ports, func(p corev1.ServicePort) bool {
		return p.Name == "exchange" && p.Port == 8445 && p.TargetPort.IntValue() == 8445
	}) {
		t.Errorf("Service api = %+v, want port exchange 8445 to 8445", service)
	}
	if service != nil && service.Spec.Selector["app"] != "ate-api-server" {
		t.Errorf("Service api selector = %v, want app: ate-api-server", service.Spec.Selector)
	}
	if policy == nil {
		t.Fatal("no NetworkPolicy ate-api-server rendered")
	}
	var from []map[string]string
	for _, rule := range policy.Spec.Ingress {
		if slices.ContainsFunc(rule.Ports, func(p networkingv1.NetworkPolicyPort) bool { return p.Port != nil && p.Port.IntValue() == 8445 }) {
			for _, peer := range rule.From {
				if peer.PodSelector == nil {
					from = append(from, nil)
					continue
				}
				from = append(from, peer.PodSelector.MatchLabels)
			}
		}
	}
	if want := []map[string]string{{"app": "atelet"}}; !reflect.DeepEqual(from, want) {
		t.Errorf("NetworkPolicy ate-api-server admits 8445 from %v, want %v", from, want)
	}
}

// Both paths that deliver the Envoy router pass it the install's allowlist,
// whatever the overlay, and pass none when the install sets none.
func TestRenderRouterAllowedSPIFFEIDs(t *testing.T) {
	const a, b = "spiffe://cluster.local/ns/a/sa/a", "spiffe://cluster.local/ns/b/sa/b"
	src := images.Source{Repo: "example.com/substrate", Tag: "v1.2.3"}
	resolver := images.NewPrebuilt(src, func(context.Context, string) (string, error) {
		return "sha256:2222222222222222222222222222222222222222222222222222222222222222", nil
	})
	for _, tc := range []struct {
		name   string
		cfg    config.Config
		render func(e *Env) ([]byte, error)
	}{
		{
			name:   "base bundle",
			cfg:    config.Config{},
			render: func(e *Env) ([]byte, error) { return e.renderSystemManifests(t.Context()) },
		},
		{
			name:   "kind bundle",
			cfg:    config.Config{Kind: true},
			render: func(e *Env) ([]byte, error) { return e.renderSystemManifests(t.Context()) },
		},
		{
			name:   "router file",
			cfg:    config.Config{},
			render: func(e *Env) ([]byte, error) { return e.renderAtenetRouterManifest(t.Context()) },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := tc.cfg
			cfg.Root = repoRoot(t)
			cfg.Router = config.RouterEnvoy
			cfg.Images = src
			cfg.IngressAllowedSPIFFEIDs = []string{a, b}
			rendered, err := tc.render(&Env{Cfg: &cfg, resolver: resolver})
			if err != nil {
				t.Fatalf("render: %v", err)
			}
			var got []string
			for _, arg := range routerArgs(t, rendered) {
				if strings.HasPrefix(arg, "--ingress-allowed-spiffe-ids") {
					got = append(got, arg)
				}
			}
			if want := []string{"--ingress-allowed-spiffe-ids=" + a + "," + b}; !slices.Equal(got, want) {
				t.Errorf("atenet-router allowlist args = %q, want %q", got, want)
			}

			t.Run("without IDs", func(t *testing.T) {
				cfg := cfg
				cfg.IngressAllowedSPIFFEIDs = nil
				rendered, err := tc.render(&Env{Cfg: &cfg, resolver: resolver})
				if err != nil {
					t.Fatalf("render: %v", err)
				}
				for _, arg := range routerArgs(t, rendered) {
					if strings.HasPrefix(arg, "--ingress-allowed-spiffe-ids") {
						t.Errorf("atenet-router args include %q, want no allowlist", arg)
					}
				}
			})
		})
	}
}

func TestRenderAgentgatewayStaticMTLS(t *testing.T) {
	const (
		idA = "spiffe://cluster.local/ns/a/sa/a"
		idB = "spiffe://cluster.local/ns/b/sa/b"
	)
	src := images.Source{Repo: "example.com/substrate", Tag: "v1.2.3"}
	resolver := images.NewPrebuilt(src, func(context.Context, string) (string, error) {
		return "sha256:" + strings.Repeat("2", 64), nil
	})
	for _, tc := range []struct {
		name   string
		render func(*Env) ([]byte, error)
	}{
		{
			name: "system bundle",
			render: func(e *Env) ([]byte, error) {
				return e.renderSystemManifests(t.Context())
			},
		},
		{
			name: "router redeploy",
			render: func(e *Env) ([]byte, error) {
				return e.renderAtenetRouterManifest(t.Context())
			},
		},
		{
			name: "kind system bundle",
			render: func(e *Env) ([]byte, error) {
				e.Cfg.Kind = true
				return e.renderSystemManifests(t.Context())
			},
		},
		{
			name: "egress redeploy",
			render: func(e *Env) ([]byte, error) {
				return e.renderAtenetEgressManifest(t.Context(), nil)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &config.Config{
				Root:                    repoRoot(t),
				Router:                  config.RouterAgentgateway,
				IngressAllowedSPIFFEIDs: []string{idA, idB},
				Images:                  src,
			}
			e := &Env{Cfg: cfg, resolver: resolver}
			manifest, err := tc.render(e)
			if err != nil {
				t.Fatalf("rendering static-mtls AgentGateway manifests: %v", err)
			}
			cm := agentgatewayRouterConfig(t, manifest)
			var gateway map[string]interface{}
			if err := yaml.Unmarshal([]byte(cm.Data["config.yaml"]), &gateway); err != nil {
				t.Fatalf("parsing rendered AgentGateway config: %v", err)
			}
			gateways, ok := gateway["gateways"].(map[string]interface{})
			if !ok {
				t.Fatal("rendered AgentGateway config has no gateways mapping")
			}
			if _, exists := gateways["http"]; exists {
				t.Error("static-mtls config still has a plaintext HTTP gateway")
			}
			https, ok := gateways["https"].(map[string]interface{})
			if !ok {
				t.Fatal("static-mtls config has no HTTPS gateway")
			}
			assertAgentgatewayClientRoot(t, https)
			policies := gateway["frontendPolicies"].(map[string]interface{})
			authorization := policies["networkAuthorization"].(map[string]interface{})
			wantRules := []interface{}{
				map[string]interface{}{"allow": fmt.Sprintf("source.spiffeId in [%q,%q]", idA, idB)},
			}
			if got := authorization["rules"]; !reflect.DeepEqual(got, wantRules) {
				t.Errorf("network authorization rules = %v, want %v", got, wantRules)
			}

			binds, ok := gateway["binds"].([]interface{})
			if !ok {
				t.Fatal("rendered AgentGateway config has no binds list")
			}
			var connectTLSListener map[string]interface{}
			for _, item := range binds {
				bind, ok := item.(map[string]interface{})
				if !ok {
					t.Fatalf("invalid bind in rendered AgentGateway config: %T", item)
				}
				port, ok := bind["port"].(float64)
				if !ok {
					if _, exists := bind["port"]; exists {
						t.Fatalf("invalid bind port in rendered AgentGateway config: %v", bind["port"])
					}
					continue
				}
				if port == 8081 {
					t.Error("static-mtls config still has a plaintext CONNECT bind")
				}
				if port != 8444 {
					continue
				}
				listeners, ok := bind["listeners"].([]interface{})
				if !ok {
					t.Fatal("TLS CONNECT bind has no listeners")
				}
				for _, listenerValue := range listeners {
					listener, ok := listenerValue.(map[string]interface{})
					if ok && listener["protocol"] == "HTTPS" {
						connectTLSListener = listener
					}
				}
			}
			if connectTLSListener == nil {
				t.Fatal("static-mtls config has no TLS CONNECT listener")
			}
			assertAgentgatewayClientRoot(t, connectTLSListener)

			t.Run("without IDs", func(t *testing.T) {
				cfg.IngressAllowedSPIFFEIDs = nil
				manifest, err := tc.render(e)
				if err != nil {
					t.Fatalf("rendering static-mtls AgentGateway manifests: %v", err)
				}
				var gateway map[string]interface{}
				if err := yaml.Unmarshal([]byte(agentgatewayRouterConfig(t, manifest).Data["config.yaml"]), &gateway); err != nil {
					t.Fatalf("parsing rendered AgentGateway config: %v", err)
				}
				authorization := gateway["frontendPolicies"].(map[string]interface{})["networkAuthorization"].(map[string]interface{})
				wantRules := []interface{}{map[string]interface{}{"allow": "source.spiffeId in []"}}
				if got := authorization["rules"]; !reflect.DeepEqual(got, wantRules) {
					t.Errorf("network authorization rules = %v, want %v", got, wantRules)
				}
			})
		})
	}
}

func agentgatewayRouterConfig(t *testing.T, manifest []byte) *corev1.ConfigMap {
	t.Helper()
	for _, doc := range strings.Split(string(manifest), "\n---\n") {
		var cm corev1.ConfigMap
		if err := yaml.Unmarshal([]byte(doc), &cm); err != nil {
			t.Fatalf("rendered document is not valid YAML: %v", err)
		}
		if cm.Kind == "ConfigMap" && cm.Name == "atenet-router-agentgateway-config" {
			if cm.Data["config.yaml"] == "" {
				t.Fatal("AgentGateway router ConfigMap has no config.yaml")
			}
			return &cm
		}
	}
	t.Fatal("rendered manifest has no AgentGateway router ConfigMap")
	return nil
}

func assertAgentgatewayClientRoot(t *testing.T, config map[string]interface{}) {
	t.Helper()
	tls, ok := config["tls"].(map[string]interface{})
	if !ok {
		t.Fatal("TLS listener has no TLS config")
	}
	if got := tls["root"]; got != "/run/podidentity.podcert.ate.dev/trust-bundle.pem" {
		t.Errorf("TLS client CA = %v, want podidentity trust bundle", got)
	}
	if _, exists := tls["allowedClientSpiffeIds"]; exists {
		t.Error("allowlist must use the existing network authorization policy")
	}
}

// routerArgs returns the atenet-router container's args from a rendered
// manifest.
func routerArgs(t *testing.T, manifest []byte) []string {
	t.Helper()
	for _, doc := range strings.Split(string(manifest), "\n---\n") {
		var deployment appsv1.Deployment
		if err := yaml.Unmarshal([]byte(doc), &deployment); err != nil {
			t.Fatalf("rendered document is not valid YAML: %v", err)
		}
		if deployment.Kind != "Deployment" || deployment.Name != "atenet-router" {
			continue
		}
		for _, c := range deployment.Spec.Template.Spec.Containers {
			if c.Name == "atenet-router" {
				return c.Args
			}
		}
	}
	t.Fatal("rendered manifest has no atenet-router container")
	return nil
}

// Without --fake-data-plane the data plane renders as it always has.
func TestRenderDataPlaneWithoutFakeIsRender(t *testing.T) {
	e := &Env{Cfg: &config.Config{Root: repoRoot(t), Router: config.RouterEnvoy, Kind: true}}
	path := e.Cfg.Path(SystemOverlay(e.Cfg))
	got, err := e.render(path)
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	want, err := e.render(path)
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	if string(got) != string(want) {
		t.Error("render without --fake-data-plane differs from render")
	}
	if _, deployments := dataPlaneWorkloads(t, got); deployments[fakeWorkersyncDeployment].Name != "" {
		t.Errorf("render without --fake-data-plane has a %s Deployment", fakeWorkersyncDeployment)
	}
}

// The agentgateway egress overlay mounts the CA pool Secret
// EnsureEgressMITMCAPoolSecret generates; without it atenet-egress waits on a
// Secret nobody creates.
func TestAgentgatewayEgressOverlay(t *testing.T) {
	cfg := &config.Config{
		Root:   repoRoot(t),
		Router: config.RouterAgentgateway,
	}
	e := &Env{Cfg: cfg, Kube: fakeKube(t)}

	built, err := e.Kustomize(installDir + "/agentgateway-egress")
	if err != nil {
		t.Fatalf("Kustomize(agentgateway-egress) = %v", err)
	}
	if !strings.Contains(string(built), SecretEgressMITMCAPool) {
		t.Errorf("the MITM overlay does not mount the %s Secret", SecretEgressMITMCAPool)
	}
	foundConfig := false
	for _, doc := range strings.Split(string(built), "\n---\n") {
		var cm corev1.ConfigMap
		if err := yaml.Unmarshal([]byte(doc), &cm); err != nil || cm.Name != "atenet-egress-agentgateway-substrate-config" {
			continue
		}
		foundConfig = true
		var gateway struct {
			Binds []struct {
				Mode      string `json:"mode"`
				Protocol  string `json:"protocol"`
				Listeners []struct {
					Protocol string `json:"protocol"`
				} `json:"listeners"`
			} `json:"binds"`
		}
		if err := yaml.Unmarshal([]byte(cm.Data["config.yaml"]), &gateway); err != nil {
			t.Fatalf("parsing agentgateway config: %v", err)
		}
		var protocols []string
		for _, bind := range gateway.Binds {
			if bind.Mode != "internal" {
				continue
			}
			if bind.Protocol != "AUTO" {
				t.Errorf("internal bind protocol = %q, want AUTO", bind.Protocol)
			}
			for _, listener := range bind.Listeners {
				protocols = append(protocols, listener.Protocol)
			}
		}
		slices.Sort(protocols)
		if !slices.Equal(protocols, []string{"HTTP", "HTTPS", "TLS"}) {
			t.Errorf("egress listeners = %v, want HTTP, HTTPS interception, and TLS passthrough", protocols)
		}
	}
	if !foundConfig {
		t.Fatal("agentgateway egress ConfigMap is missing")
	}

	if err := e.EnsureEgressMITMCAPoolSecret(t.Context()); err != nil {
		t.Fatalf("EnsureEgressMITMCAPoolSecret() error = %v", err)
	}
	exists, err := e.Kube.SecretExists(t.Context(), NamespaceAteSystem, SecretEgressMITMCAPool)
	if err != nil {
		t.Fatalf("SecretExists() error = %v", err)
	}
	if !exists {
		t.Errorf("no %s Secret was generated for the agentgateway dataplane", SecretEgressMITMCAPool)
	}
}

func TestRenderAgentgatewayCredentialProvider(t *testing.T) {
	k8s := config.CredentialProvider{Name: config.K8sCredentialProviderName, Address: config.K8sCredentialProviderAddress}
	vault := config.CredentialProvider{Name: "vault.example.com", Address: "vault.ate-system.svc:8200"}
	for _, tc := range []struct {
		name      string
		providers []config.CredentialProvider
	}{
		{name: "disabled"},
		{name: "kubernetes", providers: []config.CredentialProvider{k8s}},
		{name: "custom", providers: []config.CredentialProvider{vault}},
		{name: "several providers", providers: []config.CredentialProvider{k8s, vault}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src := images.Source{Repo: "example.com/substrate", Tag: "v1.2.3"}
			e := &Env{
				Cfg: &config.Config{
					Root:                    repoRoot(t),
					Router:                  config.RouterAgentgateway,
					Images:                  src,
					IngressAllowedSPIFFEIDs: []string{"spiffe://cluster.local/ns/client/sa/client"},
				},
				resolver: images.NewPrebuilt(src, func(context.Context, string) (string, error) {
					return "sha256:" + strings.Repeat("2", 64), nil
				}),
			}
			built, err := e.renderAtenetEgressManifest(t.Context(), tc.providers)
			if err != nil {
				t.Fatal(err)
			}
			if strings.Contains(string(built), "#ATE_AGENTGATEWAY_CREDENTIAL_PROVIDERS") {
				t.Fatal("unresolved credential provider marker")
			}
			found := false
			for _, doc := range strings.Split(string(built), "\n---\n") {
				var cm corev1.ConfigMap
				if err := yaml.Unmarshal([]byte(doc), &cm); err != nil || cm.Name != "atenet-egress-agentgateway-substrate-config" {
					continue
				}
				found = true
				resolved, err := yaml.YAMLToJSON([]byte(cm.Data["config.yaml"]))
				if err != nil {
					t.Fatal(err)
				}
				gateway, err := kyaml.Parse(string(resolved))
				if err != nil {
					t.Fatal(err)
				}
				for _, protocol := range []string{"HTTP", "HTTPS"} {
					routes, err := gateway.Pipe(kyaml.Lookup("binds", "[mode=internal]", "listeners", "[protocol="+protocol+"]", "routes"))
					if err != nil || routes == nil {
						t.Fatalf("%s routes missing: %v", protocol, err)
					}
					var policy *kyaml.RNode
					for _, route := range routes.YNode().Content {
						candidate, err := kyaml.NewRNode(route).Pipe(kyaml.Lookup("policies", "substrateEgress"))
						if err == nil && candidate != nil {
							policy = candidate
							break
						}
					}
					if policy == nil {
						t.Fatalf("%s egress policy missing", protocol)
					}
					var got struct {
						Providers []map[string]any `yaml:"credentialProviders"`
					}
					if err := policy.YNode().Decode(&got); err != nil {
						t.Fatal(err)
					}
					if len(tc.providers) == 0 {
						if len(got.Providers) != 0 {
							t.Errorf("%s unexpectedly has credential providers: %v", protocol, got.Providers)
						}
						continue
					}
					var want []map[string]any
					for _, p := range tc.providers {
						want = append(want, map[string]any{
							"uriAuthority": p.Name,
							"target": map[string]any{
								"host": p.Address,
								"policies": map[string]any{"backendTLS": map[string]any{
									"hostname": p.ServerName(),
									"cert":     "/run/podidentity.podcert.ate.dev/credential-bundle.pem",
									"key":      "/run/podidentity.podcert.ate.dev/credential-bundle.pem",
									"root":     "/run/servicedns-ca/trust-bundle.pem",
								}},
							},
						})
					}
					if !reflect.DeepEqual(got.Providers, want) {
						t.Errorf("credential providers = %v, want %v", got.Providers, want)
					}
				}
			}
			if !found {
				t.Fatal("agentgateway egress ConfigMap is missing")
			}
		})
	}
}

func TestPatchAgentgatewayCredentialProviderRequiresOneMarker(t *testing.T) {
	for _, raw := range []string{"", "#ATE_AGENTGATEWAY_CREDENTIAL_PROVIDERS\n#ATE_AGENTGATEWAY_CREDENTIAL_PROVIDERS\n"} {
		if _, err := patchAgentgatewayEgressInject([]byte(raw), nil); err == nil {
			t.Errorf("accepted a manifest without exactly one marker: %q", raw)
		}
	}
}

// otelConfig seeds the ConfigMap every component reads its collector address
// from.
func otelConfig(endpoint string) *corev1.ConfigMap {
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: NamespaceAteSystem, Name: otelConfigMap},
		Data:       map[string]string{otelEndpointKey: endpoint},
	}
}

// restartedAt reports whether a workload's pod template carries the restart
// annotation.
func restartedAt(t *testing.T, e *Env, kind, name string) bool {
	t.Helper()
	var annotations map[string]string
	switch kind {
	case "deployment":
		dep, err := e.Kube.GetDeployment(t.Context(), NamespaceAteSystem, name)
		if err != nil || dep == nil {
			t.Fatalf("GetDeployment(%s) = %v, %v", name, dep, err)
		}
		annotations = dep.Spec.Template.Annotations
	case "daemonset":
		ds, err := e.Kube.Typed.AppsV1().DaemonSets(NamespaceAteSystem).Get(t.Context(), name, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("getting daemonset %s: %v", name, err)
		}
		annotations = ds.Spec.Template.Annotations
	}
	_, ok := annotations["kubectl.kubernetes.io/restartedAt"]
	return ok
}

func TestApplyOtelEndpointOverride(t *testing.T) {
	const endpoint = "http://collector.benchmark.svc:4317"

	t.Run("no endpoint configured is a no-op", func(t *testing.T) {
		e := &Env{Cfg: &config.Config{}, Kube: fakeKube(t, otelConfig("http://default:4317"))}
		if err := e.applyOtelEndpointOverride(t.Context()); err != nil {
			t.Fatalf("applyOtelEndpointOverride() error = %v", err)
		}
		cm, _ := e.Kube.GetConfigMap(t.Context(), NamespaceAteSystem, otelConfigMap)
		if cm.Data[otelEndpointKey] != "http://default:4317" {
			t.Errorf("%s = %q, want the cluster default untouched", otelEndpointKey, cm.Data[otelEndpointKey])
		}
	})

	// Restarting when nothing changed makes the restart race the rollout the
	// caller is about to wait on, and `rollout status` then times out.
	t.Run("already correct restarts nothing", func(t *testing.T) {
		e := &Env{
			Cfg:  &config.Config{OtlpEndpoint: endpoint},
			Kube: fakeKube(t, otelConfig(endpoint), apiServerDeployment()),
		}
		if err := e.applyOtelEndpointOverride(t.Context()); err != nil {
			t.Fatalf("applyOtelEndpointOverride() error = %v", err)
		}
		if restartedAt(t, e, "deployment", "ate-api-server") {
			t.Error("ate-api-server was restarted even though the endpoint was unchanged")
		}
	})

	t.Run("patches and restarts the consumers", func(t *testing.T) {
		atelet := &appsv1.DaemonSet{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: NamespaceAteSystem,
				Name:      "atelet",
			},
		}
		egress := &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: NamespaceAteSystem,
				Name:      "atenet-egress",
			},
		}
		provider := &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: NamespaceAteSystem,
				Name:      k8sCredentialProviderDeployment,
			},
		}
		e := &Env{
			Cfg:  &config.Config{OtlpEndpoint: endpoint},
			Kube: fakeKube(t, otelConfig("http://default:4317"), apiServerDeployment(), egress, atelet, provider),
		}

		if err := e.applyOtelEndpointOverride(t.Context()); err != nil {
			t.Fatalf("applyOtelEndpointOverride() error = %v", err)
		}

		cm, _ := e.Kube.GetConfigMap(t.Context(), NamespaceAteSystem, otelConfigMap)
		if cm.Data[otelEndpointKey] != endpoint {
			t.Errorf("%s = %q, want %q", otelEndpointKey, cm.Data[otelEndpointKey], endpoint)
		}
		// ate-controller and atenet-router are absent here: a deploy of one
		// component has only that component, which is not an error.
		if !restartedAt(t, e, "deployment", "ate-api-server") {
			t.Error("ate-api-server was not restarted")
		}
		if !restartedAt(t, e, "deployment", "atenet-egress") {
			t.Error("atenet-egress was not restarted")
		}
		if !restartedAt(t, e, "deployment", k8sCredentialProviderDeployment) {
			t.Errorf("%s was not restarted", k8sCredentialProviderDeployment)
		}
		if !restartedAt(t, e, "daemonset", "atelet") {
			t.Error("the atelet DaemonSet was not restarted")
		}
	})
}

// A pre-built install renders the envoy router, egress, and system manifests
// without building anything: envoy-dataplane is pinned from the image
// repository like every ko image, so neither docker nor KO_DOCKER_REPO is
// needed.
func TestRenderAtenetEgressManifestPrebuilt(t *testing.T) {
	const digest = "sha256:2222222222222222222222222222222222222222222222222222222222222222"
	src := images.Source{Repo: "example.com/substrate", Tag: "v1.2.3"}
	var looked []string
	e := &Env{
		Cfg: &config.Config{Root: repoRoot(t), Router: config.RouterEnvoy, Images: src,
			IngressAllowedSPIFFEIDs: []string{"spiffe://cluster.local/ns/a/sa/a"}},
		resolver: images.NewPrebuilt(src, func(_ context.Context, ref string) (string, error) {
			looked = append(looked, ref)
			return digest, nil
		}),
	}

	want := "example.com/substrate/envoy-dataplane:v1.2.3@" + digest
	for _, tc := range []struct {
		name   string
		render func() ([]byte, error)
	}{
		{
			name:   "egress",
			render: func() ([]byte, error) { return e.renderAtenetEgressManifest(t.Context(), nil) },
		},
		{
			name:   "router",
			render: func() ([]byte, error) { return e.renderAtenetRouterManifest(t.Context()) },
		},
		{
			name:   "system",
			render: func() ([]byte, error) { return e.renderSystemManifests(t.Context()) },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out, err := tc.render()
			if err != nil {
				t.Fatalf("render() error = %v", err)
			}
			if !strings.Contains(string(out), "image: "+want) {
				t.Errorf("rendered manifest does not install %s:\n%s", want, out)
			}
			for _, leftover := range []string{"${ENVOY_DATAPLANE_IMAGE}", "ko://"} {
				if strings.Contains(string(out), leftover) {
					t.Errorf("rendered manifest still contains %q", leftover)
				}
			}
		})
	}
	if !slices.Contains(looked, "example.com/substrate/envoy-dataplane:v1.2.3") {
		t.Errorf("registry lookups = %v, want one for envoy-dataplane", looked)
	}
}

// Each render drops a skipped gateway itself, before it resolves images, so
// the deploy applies no object of that gateway and asks for no image of it.
func TestRenderSkippedGateways(t *testing.T) {
	src := images.Source{Repo: "example.com/substrate", Tag: "v1.2.3"}
	system := func(e *Env) ([]byte, error) { return e.renderSystemManifests(t.Context()) }
	for _, tc := range []struct {
		name         string
		dataplane    string
		noRouter     bool
		noEgress     bool
		bundle       config.EgressUpstreamCABundle
		render       func(*Env) ([]byte, error)
		wantNoLookup []string
	}{
		{
			name:         "envoy system bundle, no router",
			dataplane:    config.RouterEnvoy,
			noRouter:     true,
			render:       system,
			wantNoLookup: []string{"envoy-dataplane", "atenet"},
		},
		{
			name:      "agentgateway system bundle, no router",
			dataplane: config.RouterAgentgateway,
			noRouter:  true,
			render:    system,
		},
		{
			name:      "agentgateway egress manifest, no router",
			dataplane: config.RouterAgentgateway,
			noRouter:  true,
			render:    func(e *Env) ([]byte, error) { return e.renderAtenetEgressManifest(t.Context(), nil) },
		},
		{
			name:      "agentgateway router manifest, no egress",
			dataplane: config.RouterAgentgateway,
			noEgress:  true,
			render:    func(e *Env) ([]byte, error) { return e.renderAtenetRouterManifest(t.Context()) },
		},
		{
			name:      "agentgateway egress manifest with CA bundle, no egress",
			dataplane: config.RouterAgentgateway,
			noEgress:  true,
			bundle:    config.EgressUpstreamCABundle{ConfigMap: "egress-roots", Key: "roots.crt"},
			render:    func(e *Env) ([]byte, error) { return e.renderAtenetEgressManifest(t.Context(), nil) },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var looked []string
			e := &Env{
				Cfg: &config.Config{
					Root: repoRoot(t), Router: tc.dataplane, Images: src,
					NoAtenetRouter: tc.noRouter, NoAtenetEgress: tc.noEgress, EgressUpstreamCABundle: tc.bundle,
				},
				resolver: images.NewPrebuilt(src, func(_ context.Context, ref string) (string, error) {
					looked = append(looked, ref)
					return "sha256:" + strings.Repeat("2", 64), nil
				}),
			}
			out, err := tc.render(e)
			if err != nil {
				t.Fatalf("render() error = %v", err)
			}
			objs, err := kube.DecodeManifestBytes(out)
			if err != nil {
				t.Fatalf("DecodeManifestBytes() error = %v", err)
			}
			for _, obj := range objs {
				name := obj.GetName()
				if tc.noRouter && strings.HasPrefix(name, "atenet-router") || tc.noEgress && strings.HasPrefix(name, "atenet-egress") {
					t.Errorf("render holds %s/%s of a skipped gateway", obj.GetKind(), name)
				}
			}
			for _, image := range tc.wantNoLookup {
				if ref := src.Repo + "/" + image + ":" + src.Tag; slices.Contains(looked, ref) {
					t.Errorf("registry lookups = %v, want none for %s", looked, image)
				}
			}
		})
	}
}

// An install from an image repository without a readable envoy-dataplane fails
// with a message saying how to proceed, rather than a bare registry error.
func TestDockerfileImagePrebuiltNotPublished(t *testing.T) {
	src := images.Source{Repo: "example.com/substrate", Tag: "v1.2.3"}
	e := &Env{
		Cfg: &config.Config{Images: src},
		resolver: images.NewPrebuilt(src, func(_ context.Context, ref string) (string, error) {
			return "", fmt.Errorf("resolving %s to a digest: MANIFEST_UNKNOWN", ref)
		}),
	}

	_, err := e.dockerfileImage(t.Context(), images.EnvoyDataplane)
	if err == nil {
		t.Fatal("dockerfileImage() error = nil, want one")
	}
	for _, want := range []string{
		"envoy-dataplane is built from a Dockerfile, and the image repository has no readable copy",
		"--atenet-dataplane=agentgateway",
		"resolving example.com/substrate/envoy-dataplane:v1.2.3 to a digest: MANIFEST_UNKNOWN",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error is missing %q:\n%v", want, err)
		}
	}
}

func TestPatchAtenetEgressPEPCacheTTL(t *testing.T) {
	base, err := os.ReadFile((&config.Config{Root: repoRoot(t)}).Manifest("atenet-egress.yaml"))
	if err != nil {
		t.Fatalf("reading atenet-egress.yaml: %v", err)
	}
	for _, tc := range []struct {
		name      string
		ttl       time.Duration
		wantValue string
	}{
		{name: "default 5s", ttl: config.DefaultEgressPEPCacheTTL, wantValue: `{"cache_ttl":"5s"}`},
		{name: "zero disables cache", ttl: 0, wantValue: `{"cache_ttl":"0s"}`},
		{name: "custom 15s", ttl: 15 * time.Second, wantValue: `{"cache_ttl":"15s"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			patched, err := patchAtenetEgressPEPCacheTTL(base, tc.ttl)
			if err != nil {
				t.Fatalf("patchAtenetEgressPEPCacheTTL(%v) error = %v", tc.ttl, err)
			}
			wantLine := fmt.Sprintf(`value: '%s'`, tc.wantValue)
			if !strings.Contains(string(patched), wantLine) {
				t.Errorf("patched manifest missing %q", wantLine)
			}
		})
	}
}

func TestApplyAtenetEgressRestartsOnPEPCacheTTL(t *testing.T) {
	const digest = "sha256:2222222222222222222222222222222222222222222222222222222222222222"
	src := images.Source{Repo: "example.com/substrate", Tag: "v1.2.3"}
	for _, tc := range []struct {
		name        string
		ttlSet      bool
		wantRestart bool
	}{
		{name: "restarts when PEP cache TTL set", ttlSet: true, wantRestart: true},
		{name: "no restart when unset", ttlSet: false, wantRestart: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			egress := &appsv1.Deployment{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: NamespaceAteSystem,
					Name:      "atenet-egress",
				},
			}
			cs := fake.NewClientset(egress)
			cs.Fake.Resources = []*metav1.APIResourceList{
				{
					GroupVersion: "v1",
					APIResources: []metav1.APIResource{
						{Name: "serviceaccounts", Kind: "ServiceAccount", Namespaced: true},
						{Name: "configmaps", Kind: "ConfigMap", Namespaced: true},
						{Name: "services", Kind: "Service", Namespaced: true},
					},
				},
				{
					GroupVersion: "apps/v1",
					APIResources: []metav1.APIResource{
						{Name: "deployments", Kind: "Deployment", Namespaced: true},
					},
				},
			}
			dc := dynamicfake.NewSimpleDynamicClient(clientgoscheme.Scheme)
			dc.PrependReactor("patch", "*", func(k8stesting.Action) (bool, runtime.Object, error) {
				return true, nil, nil
			})
			e := &Env{
				Cfg: &config.Config{
					Root:                 repoRoot(t),
					Router:               config.RouterEnvoy,
					Images:               src,
					EgressPEPCacheTTL:    0,
					EgressPEPCacheTTLSet: tc.ttlSet,
				},
				Kube: kube.NewFromClients(nil, cs, dc, cs.Discovery()),
				resolver: images.NewPrebuilt(src, func(context.Context, string) (string, error) {
					return digest, nil
				}),
			}
			if err := e.applyAtenetEgress(t.Context(), nil); err != nil {
				t.Fatalf("applyAtenetEgress() error = %v", err)
			}
			if got := restartedAt(t, e, "deployment", "atenet-egress"); got != tc.wantRestart {
				t.Errorf("restartedAt(atenet-egress) = %v, want %v", got, tc.wantRestart)
			}
		})
	}
}

func TestPatchEnvoyDataplaneImage(t *testing.T) {
	e := &Env{}
	raw := []byte("containers:\n- name: envoy\n  image: ${ENVOY_DATAPLANE_IMAGE}\n")
	want := "containers:\n- name: envoy\n  image: gcr.io/example/envoy-dataplane@sha256:abc123\n"
	got := string(e.patchEnvoyDataplaneImage(raw, "gcr.io/example/envoy-dataplane@sha256:abc123"))
	if got != want {
		t.Errorf("patchEnvoyDataplaneImage() = %q, want %q", got, want)
	}
}

func TestRenderAtenetEgressManifestEnvoyConcurrency(t *testing.T) {
	const digest = "sha256:2222222222222222222222222222222222222222222222222222222222222222"
	src := images.Source{Repo: "example.com/substrate", Tag: "v1.2.3"}

	envoyArgs := func(t *testing.T, manifest []byte) []string {
		t.Helper()
		for _, doc := range strings.Split(string(manifest), "\n---\n") {
			var dep appsv1.Deployment
			if err := yaml.Unmarshal([]byte(doc), &dep); err != nil || dep.Kind != "Deployment" || dep.Name != "atenet-egress" {
				continue
			}
			for _, c := range dep.Spec.Template.Spec.Containers {
				if c.Name == "envoy" {
					return c.Args
				}
			}
			t.Fatal("atenet-egress Deployment has no envoy container")
		}
		t.Fatal("rendered manifest has no atenet-egress Deployment")
		return nil
	}

	t.Run("unset leaves envoy args unchanged", func(t *testing.T) {
		e := &Env{
			Cfg: &config.Config{Root: repoRoot(t), Router: config.RouterEnvoy, Images: src},
			resolver: images.NewPrebuilt(src, func(context.Context, string) (string, error) {
				return digest, nil
			}),
		}
		out, err := e.renderAtenetEgressManifest(t.Context(), nil)
		if err != nil {
			t.Fatalf("renderAtenetEgressManifest() error = %v", err)
		}
		args := envoyArgs(t, out)
		if slices.Contains(args, "--concurrency") {
			t.Errorf("envoy args unexpectedly contain --concurrency: %v", args)
		}
	})

	t.Run("specified appends --concurrency to envoy container via kustomize", func(t *testing.T) {
		e := &Env{
			Cfg: &config.Config{
				Root:             repoRoot(t),
				Router:           config.RouterEnvoy,
				Images:           src,
				EnvoyConcurrency: 4,
			},
			resolver: images.NewPrebuilt(src, func(context.Context, string) (string, error) {
				return digest, nil
			}),
		}
		out, err := e.renderAtenetEgressManifest(t.Context(), nil)
		if err != nil {
			t.Fatalf("renderAtenetEgressManifest() error = %v", err)
		}
		args := envoyArgs(t, out)
		want := []string{
			"-c",
			"/etc/envoy/envoy.yaml",
			"--service-node",
			"atenet-egress",
			"--service-cluster",
			"atenet-egress",
			"--concurrency",
			"4",
		}
		if !slices.Equal(args, want) {
			t.Errorf("envoy args = %v, want %v", args, want)
		}
	})
}

// The forward proxy clusters read their roots through one SDS resource. The
// bundle setting has to move that resource and mount the ConfigMap key behind
// it as a directory: Envoy reloads on kubelet's swap of the directory, which a
// subPath mount never sees.
func TestRenderAtenetEgressManifestUpstreamCABundle(t *testing.T) {
	const digest = "sha256:3333333333333333333333333333333333333333333333333333333333333333"
	src := images.Source{Repo: "example.com/substrate", Tag: "v1.2.3"}

	type validation struct {
		TrustedCA        struct{ Filename string } `json:"trusted_ca"`
		WatchedDirectory struct{ Path string }     `json:"watched_directory"`
	}
	for _, tc := range []struct {
		name       string
		bundle     config.EgressUpstreamCABundle
		wantRoots  string
		wantWatch  string
		wantVolume *corev1.ConfigMapVolumeSource
	}{
		{
			name:      "unset trusts the image roots",
			wantRoots: "/etc/ssl/certs/ca-certificates.crt",
		},
		{
			name:      "set mounts the key as ca-bundle.pem",
			bundle:    config.EgressUpstreamCABundle{ConfigMap: "egress-roots", Key: "roots.crt"},
			wantRoots: "/run/egress-upstream-ca/ca-bundle.pem",
			wantWatch: "/run/egress-upstream-ca",
			wantVolume: &corev1.ConfigMapVolumeSource{
				LocalObjectReference: corev1.LocalObjectReference{Name: "egress-roots"},
				Items:                []corev1.KeyToPath{{Key: "roots.crt", Path: "ca-bundle.pem"}},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := &Env{
				Cfg: &config.Config{Root: repoRoot(t), Router: config.RouterEnvoy, Images: src, EgressUpstreamCABundle: tc.bundle},
				resolver: images.NewPrebuilt(src, func(context.Context, string) (string, error) {
					return digest, nil
				}),
			}
			out, err := e.renderAtenetEgressManifest(t.Context(), nil)
			if err != nil {
				t.Fatalf("renderAtenetEgressManifest() error = %v", err)
			}

			var sds string
			var dep appsv1.Deployment
			for _, doc := range strings.Split(string(out), "\n---\n") {
				var cm corev1.ConfigMap
				if err := yaml.Unmarshal([]byte(doc), &cm); err == nil && cm.Kind == "ConfigMap" && cm.Name == "atenet-egress" {
					sds = cm.Data["sds-egress-upstream-validation.yaml"]
				}
				var d appsv1.Deployment
				if err := yaml.Unmarshal([]byte(doc), &d); err == nil && d.Kind == "Deployment" && d.Name == "atenet-egress" {
					dep = d
				}
			}

			var resource struct {
				Resources []struct {
					Name              string     `json:"name"`
					ValidationContext validation `json:"validation_context"`
				} `json:"resources"`
			}
			if err := yaml.Unmarshal([]byte(sds), &resource); err != nil || len(resource.Resources) != 1 {
				t.Fatalf("sds-egress-upstream-validation.yaml does not hold one resource (err %v):\n%s", err, sds)
			}
			got := resource.Resources[0]
			if got.Name != "egress_upstream_validation_context" {
				t.Errorf("SDS resource name = %q, want the one the forward proxy clusters reference", got.Name)
			}
			if got.ValidationContext.TrustedCA.Filename != tc.wantRoots {
				t.Errorf("trusted_ca = %q, want %q", got.ValidationContext.TrustedCA.Filename, tc.wantRoots)
			}
			if got.ValidationContext.WatchedDirectory.Path != tc.wantWatch {
				t.Errorf("watched_directory = %q, want %q", got.ValidationContext.WatchedDirectory.Path, tc.wantWatch)
			}

			var volume *corev1.ConfigMapVolumeSource
			for _, v := range dep.Spec.Template.Spec.Volumes {
				if v.Name == "egress-upstream-ca" {
					volume = v.ConfigMap
				}
			}
			if !reflect.DeepEqual(volume, tc.wantVolume) {
				t.Errorf("egress-upstream-ca volume = %+v, want %+v", volume, tc.wantVolume)
			}
			var mounts []corev1.VolumeMount
			for _, c := range dep.Spec.Template.Spec.Containers {
				for _, m := range c.VolumeMounts {
					if m.Name == "egress-upstream-ca" {
						if c.Name != "envoy" {
							t.Errorf("container %q mounts the bundle, want only envoy", c.Name)
						}
						mounts = append(mounts, m)
					}
				}
			}
			var wantMounts []corev1.VolumeMount
			if tc.wantVolume != nil {
				wantMounts = []corev1.VolumeMount{{Name: "egress-upstream-ca", MountPath: tc.wantWatch, ReadOnly: true}}
			}
			if !reflect.DeepEqual(mounts, wantMounts) {
				t.Errorf("bundle mounts = %+v, want %+v", mounts, wantMounts)
			}
		})
	}
}

func TestRenderAgentgatewayEgressManifestUpstreamCABundle(t *testing.T) {
	const digest = "sha256:3333333333333333333333333333333333333333333333333333333333333333"
	src := images.Source{Repo: "example.com/substrate", Tag: "v1.2.3"}
	for _, tc := range []struct {
		name       string
		bundle     config.EgressUpstreamCABundle
		wantRoot   string
		wantVolume *corev1.ConfigMapVolumeSource
	}{
		{name: "unset trusts the image roots", wantRoot: "/etc/ssl/certs/ca-certificates.crt"},
		{
			name:     "set mounts the key as ca-bundle.pem",
			bundle:   config.EgressUpstreamCABundle{ConfigMap: "egress-roots", Key: "roots.crt"},
			wantRoot: "/run/egress-upstream-ca/ca-bundle.pem",
			wantVolume: &corev1.ConfigMapVolumeSource{
				LocalObjectReference: corev1.LocalObjectReference{Name: "egress-roots"},
				Items:                []corev1.KeyToPath{{Key: "roots.crt", Path: "ca-bundle.pem"}},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := &Env{
				Cfg: &config.Config{Root: repoRoot(t), Router: config.RouterAgentgateway, Images: src, EgressUpstreamCABundle: tc.bundle},
				resolver: images.NewPrebuilt(src, func(context.Context, string) (string, error) {
					return digest, nil
				}),
			}
			out, err := e.renderAtenetEgressManifest(t.Context(), nil)
			if err != nil {
				t.Fatalf("renderAtenetEgressManifest() error = %v", err)
			}

			var gatewayConfig string
			var dep appsv1.Deployment
			for _, doc := range strings.Split(string(out), "\n---\n") {
				var cm corev1.ConfigMap
				if err := yaml.Unmarshal([]byte(doc), &cm); err == nil && cm.Kind == "ConfigMap" && cm.Name == "atenet-egress-agentgateway-substrate-config" {
					gatewayConfig = cm.Data["config.yaml"]
				}
				var d appsv1.Deployment
				if err := yaml.Unmarshal([]byte(doc), &d); err == nil && d.Kind == "Deployment" && d.Name == "atenet-egress" {
					dep = d
				}
			}
			if !strings.Contains(gatewayConfig, "root: "+tc.wantRoot) {
				t.Errorf("AgentGateway config does not use root %q:\n%s", tc.wantRoot, gatewayConfig)
			}

			var volume *corev1.ConfigMapVolumeSource
			for _, v := range dep.Spec.Template.Spec.Volumes {
				if v.Name == "egress-upstream-ca" {
					volume = v.ConfigMap
				}
			}
			if !reflect.DeepEqual(volume, tc.wantVolume) {
				t.Errorf("egress-upstream-ca volume = %+v, want %+v", volume, tc.wantVolume)
			}
			var mounts []corev1.VolumeMount
			for _, c := range dep.Spec.Template.Spec.Containers {
				for _, m := range c.VolumeMounts {
					if m.Name == "egress-upstream-ca" {
						if c.Name != "agentgateway" {
							t.Errorf("container %q mounts the bundle, want only agentgateway", c.Name)
						}
						mounts = append(mounts, m)
					}
				}
			}
			var wantMounts []corev1.VolumeMount
			if tc.wantVolume != nil {
				wantMounts = []corev1.VolumeMount{{Name: "egress-upstream-ca", MountPath: egressUpstreamCABundleDir, ReadOnly: true}}
			}
			if !reflect.DeepEqual(mounts, wantMounts) {
				t.Errorf("bundle mounts = %+v, want %+v", mounts, wantMounts)
			}
		})
	}
}

func TestCheckEgressUpstreamCABundle(t *testing.T) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{SerialNumber: big.NewInt(1), NotAfter: time.Now().Add(time.Hour)}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert := string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	privateKey := string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}))
	notACert := string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: []byte("not DER")}))
	withHeader := string(pem.EncodeToMemory(&pem.Block{
		Type:    "CERTIFICATE",
		Headers: map[string]string{"Comment": "private CA"},
		Bytes:   der,
	}))

	setting := config.EgressUpstreamCABundle{ConfigMap: "egress-roots", Key: "ca.crt"}
	bundle := func(data map[string]string) []runtime.Object {
		return []runtime.Object{&corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: NamespaceAteSystem, Name: "egress-roots"},
			Data:       data,
		}}
	}
	for _, tc := range []struct {
		name    string
		setting config.EgressUpstreamCABundle
		objects []runtime.Object
		wantErr string
	}{
		{name: "unset checks nothing"},
		{name: "configmap missing", setting: setting, wantErr: "configmap ate-system/egress-roots not found"},
		{name: "key missing", setting: setting, objects: bundle(map[string]string{"other.crt": cert}), wantErr: "has no key ca.crt"},
		{name: "empty", setting: setting, objects: bundle(map[string]string{"ca.crt": ""}), wantErr: "holds no PEM certificate"},
		{name: "not PEM", setting: setting, objects: bundle(map[string]string{"ca.crt": "not a certificate"}), wantErr: "holds no PEM certificate"},
		{name: "private key", setting: setting, objects: bundle(map[string]string{"ca.crt": cert + privateKey}), wantErr: "PEM block 2 is a PRIVATE KEY"},
		{name: "not X.509", setting: setting, objects: bundle(map[string]string{"ca.crt": cert + notACert}), wantErr: "PEM block 2 is not an X.509 certificate"},
		{name: "PEM header", setting: setting, objects: bundle(map[string]string{"ca.crt": cert + withHeader}), wantErr: "PEM block 2 has headers"},
		{
			// cat of two files where the first has no final newline.
			name:    "certificates joined without a newline",
			setting: setting,
			objects: bundle(map[string]string{"ca.crt": strings.TrimSuffix(cert, "\n") + cert}),
			wantErr: "of 2 PEM blocks are malformed",
		},
		{name: "one certificate", setting: setting, objects: bundle(map[string]string{"ca.crt": cert})},
		{name: "two certificates", setting: setting, objects: bundle(map[string]string{"ca.crt": cert + cert})},
		{
			name:    "another key",
			setting: config.EgressUpstreamCABundle{ConfigMap: "egress-roots", Key: "roots.pem"},
			objects: bundle(map[string]string{"roots.pem": cert}),
		},
		{
			// kubectl stores a file that is not valid UTF-8 under binaryData.
			name:    "key under binaryData",
			setting: setting,
			objects: []runtime.Object{&corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Namespace: NamespaceAteSystem, Name: "egress-roots"},
				BinaryData: map[string][]byte{"ca.crt": []byte("# caf\xe9\n" + cert)},
			}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := &Env{Cfg: &config.Config{EgressUpstreamCABundle: tc.setting}, Kube: fakeKube(t, tc.objects...)}
			err := e.checkEgressUpstreamCABundle(t.Context())
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("checkEgressUpstreamCABundle() error = %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("checkEgressUpstreamCABundle() error = %v, want it to contain %q", err, tc.wantErr)
			}
		})
	}
}

// Without --fake-data-plane there is no fake-workersync rollout to wait for.
func TestWaitFakeWorkersyncWithoutTheFlagIsANoOp(t *testing.T) {
	e := &Env{Cfg: &config.Config{Root: repoRoot(t)}, Kube: fakeKube(t)}
	if err := e.waitFakeWorkersync(context.Background()); err != nil {
		t.Errorf("waitFakeWorkersync() without --fake-data-plane = %v, want nil", err)
	}
}

// Switching to the real data plane stops fake-workersync, so it is gone
// before ate-controller starts; with none running there is nothing to stop.
func TestStopFakeWorkersync(t *testing.T) {
	fakeWorkersync := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Namespace: NamespaceAteSystem, Name: fakeWorkersyncDeployment}}
	for _, tc := range []struct {
		name    string
		objects []runtime.Object
	}{
		{name: "running", objects: []runtime.Object{fakeWorkersync}},
		{name: "absent"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := &Env{Cfg: &config.Config{Root: repoRoot(t), RolloutTimeout: time.Second}, Kube: fakeKube(t, tc.objects...)}
			if err := e.stopFakeWorkersync(context.Background()); err != nil {
				t.Fatalf("stopFakeWorkersync() = %v, want nil", err)
			}
			if running, err := e.Kube.DeploymentExists(context.Background(), NamespaceAteSystem, fakeWorkersyncDeployment); err != nil || running {
				t.Errorf("after stopFakeWorkersync, DeploymentExists() = %v, %v, want false, nil", running, err)
			}
		})
	}
}

// The fake data plane does not go in beside real worker pods, running or
// terminating, which would keep their Workers registered with no real atelet
// left to serve them. A pool scaled to zero has no pods and is no obstacle.
func TestRequireNoWorkerPods(t *testing.T) {
	workerPod := func(name string, terminating bool) *corev1.Pod {
		p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
			Namespace: "benchmark-workloads", Name: name,
			Labels: map[string]string{workerPoolLabel: "benchmark-worker"},
		}, Status: corev1.PodStatus{Phase: corev1.PodRunning}}
		if terminating {
			now := metav1.Now()
			p.DeletionTimestamp = &now
			p.Finalizers = []string{"test"}
		}
		return p
	}
	scaledToZero := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{
		Namespace: "benchmark-workloads", Name: "idle",
		Labels: map[string]string{workerPoolLabel: "idle"},
	}}
	evicted := workerPod("w-evicted", false)
	evicted.Status = corev1.PodStatus{Phase: corev1.PodFailed, Reason: "Evicted"}
	other := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: NamespaceAteSystem, Name: "ate-api-server-0", Labels: map[string]string{"app": "ate-api-server"}}}
	for _, tc := range []struct {
		name    string
		fake    bool
		objects []runtime.Object
		wantErr bool
	}{
		{name: "real install with worker pods", objects: []runtime.Object{workerPod("w-0", false), other}},
		{name: "fake install without worker pods", fake: true, objects: []runtime.Object{other}},
		{name: "fake install beside a pool scaled to zero", fake: true, objects: []runtime.Object{scaledToZero, other}},
		{name: "fake install beside evicted worker pods", fake: true, objects: []runtime.Object{evicted, other}},
		{name: "fake install with worker pods", fake: true, objects: []runtime.Object{workerPod("w-0", false), workerPod("w-1", false), other}, wantErr: true},
		{name: "fake install with terminating worker pods", fake: true, objects: []runtime.Object{workerPod("w-0", true), other}, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := &Env{Cfg: &config.Config{Root: repoRoot(t), FakeDataPlane: tc.fake}, Kube: fakeKube(t, tc.objects...)}
			err := e.requireNoWorkerPods(context.Background())
			if (err != nil) != tc.wantErr {
				t.Fatalf("requireNoWorkerPods() = %v, want error %v", err, tc.wantErr)
			}
			if err != nil && strings.Count(err.Error(), "benchmark-workloads/benchmark-worker") != 1 {
				t.Errorf("error %q does not name the WorkerPool exactly once", err)
			}
		})
	}
}

// What a real install removes and delete ate-system deletes is the component's
// own fake-workersync manifest, cluster-scoped RBAC included.
func TestFakeWorkersyncPathIsTheComponentsManifest(t *testing.T) {
	e := &Env{Cfg: &config.Config{Root: repoRoot(t)}}
	objs, err := kube.LoadPath(e.fakeWorkersyncPath())
	if err != nil {
		t.Fatalf("LoadPath(%s): %v", e.fakeWorkersyncPath(), err)
	}
	var kinds []string
	for _, obj := range objs {
		kinds = append(kinds, obj.GetKind()+"/"+obj.GetName())
	}
	for _, want := range []string{"Deployment/" + fakeWorkersyncDeployment, "ClusterRole/fake-workersync", "ClusterRoleBinding/fake-workersync"} {
		if !slices.Contains(kinds, want) {
			t.Errorf("%s has no %s (found %v)", e.fakeWorkersyncPath(), want, kinds)
		}
	}
	component, err := os.ReadFile(e.Cfg.Path(fakeDataPlaneComponent, "kustomization.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(component), "- fake-workersync.yaml") {
		t.Errorf("the fake-data-plane component does not list fake-workersync.yaml as a resource")
	}
}

// A lone atelet or controller redeploy keeps the installed data plane: it
// cannot switch half of it.
func TestRequireInstalledDataPlane(t *testing.T) {
	fakeWorkersync := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Namespace: NamespaceAteSystem, Name: fakeWorkersyncDeployment}}
	for _, tc := range []struct {
		name      string
		fake      bool
		installed bool
		wantErr   bool
	}{
		{name: "real on real"},
		{name: "fake on fake", fake: true, installed: true},
		{name: "fake on real", fake: true, wantErr: true},
		{name: "real on fake", installed: true, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var objects []runtime.Object
			if tc.installed {
				objects = append(objects, fakeWorkersync)
			}
			e := &Env{Cfg: &config.Config{Root: repoRoot(t), FakeDataPlane: tc.fake}, Kube: fakeKube(t, objects...)}
			err := e.requireInstalledDataPlane(context.Background(), "deploy atelet")
			if (err != nil) != tc.wantErr {
				t.Errorf("requireInstalledDataPlane() = %v, want error %v", err, tc.wantErr)
			}
		})
	}
}

// fakeDeleteKube is fakeKube with a dynamic client and discovery for the
// built-in kinds in fake-workersync's manifest, so DeletePath runs. typed
// seeds the typed client, which the Deployment checks read; dyn seeds the
// dynamic client, which DeletePath deletes through.
func fakeDeleteKube(t *testing.T, typed []runtime.Object, dyn []runtime.Object) (*kube.Client, *dynamicfake.FakeDynamicClient) {
	t.Helper()
	cs := fake.NewClientset(typed...)
	cs.Fake.Resources = []*metav1.APIResourceList{
		{GroupVersion: "v1", APIResources: []metav1.APIResource{
			{Name: "namespaces", Kind: "Namespace"},
			{Name: "serviceaccounts", Kind: "ServiceAccount", Namespaced: true},
			{Name: "configmaps", Kind: "ConfigMap", Namespaced: true},
			{Name: "services", Kind: "Service", Namespaced: true},
			{Name: "secrets", Kind: "Secret", Namespaced: true},
		}},
		{GroupVersion: "apps/v1", APIResources: []metav1.APIResource{{Name: "deployments", Kind: "Deployment", Namespaced: true}}},
		{GroupVersion: "apiextensions.k8s.io/v1", APIResources: []metav1.APIResource{{Name: "customresourcedefinitions", Kind: "CustomResourceDefinition"}}},
		{GroupVersion: "networking.k8s.io/v1", APIResources: []metav1.APIResource{{Name: "networkpolicies", Kind: "NetworkPolicy", Namespaced: true}}},
		{GroupVersion: "rbac.authorization.k8s.io/v1", APIResources: []metav1.APIResource{
			{Name: "clusterroles", Kind: "ClusterRole"},
			{Name: "clusterrolebindings", Kind: "ClusterRoleBinding"},
			{Name: "roles", Kind: "Role", Namespaced: true},
			{Name: "rolebindings", Kind: "RoleBinding", Namespaced: true},
		}},
	}
	dc := dynamicfake.NewSimpleDynamicClient(clientgoscheme.Scheme, dyn...)
	return kube.NewFromClients(nil, cs, dc, cs.Discovery()), dc
}

// A real install deletes fake-workersync's whole manifest, whatever an
// earlier run left of it, after stopping it; a fake install leaves its own
// fake-workersync alone.
func TestRemoveFakeWorkersync(t *testing.T) {
	clusterRoles := schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "clusterroles"}
	clusterRoleBindings := schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "clusterrolebindings"}
	deployment := func() *appsv1.Deployment {
		return &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Namespace: NamespaceAteSystem, Name: fakeWorkersyncDeployment}}
	}
	rbac := func() []runtime.Object {
		return []runtime.Object{
			&rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: fakeWorkersyncDeployment}},
			&rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: fakeWorkersyncDeployment}},
		}
	}
	for _, tc := range []struct {
		name string
		fake bool
		// running seeds fake-workersync's Deployment; left seeds its RBAC.
		running, left bool
		wantGone      bool
	}{
		{name: "real install over a fake one", running: true, left: true, wantGone: true},
		{name: "real install over RBAC a failed run left", left: true, wantGone: true},
		{name: "real install with nothing left"},
		{name: "fake install keeps its own", fake: true, running: true, left: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var typed, dyn []runtime.Object
			if tc.running {
				typed = append(typed, deployment())
			}
			if tc.left {
				dyn = rbac()
			}
			k, dc := fakeDeleteKube(t, typed, dyn)
			e := &Env{Cfg: &config.Config{Root: repoRoot(t), FakeDataPlane: tc.fake, RolloutTimeout: time.Second}, Kube: k}
			if err := e.removeFakeWorkersync(context.Background()); err != nil {
				t.Fatalf("removeFakeWorkersync() = %v", err)
			}
			running, err := k.DeploymentExists(context.Background(), NamespaceAteSystem, fakeWorkersyncDeployment)
			if err != nil {
				t.Fatal(err)
			}
			if running != (tc.running && !tc.wantGone) {
				t.Errorf("fake-workersync's Deployment exists = %v after removeFakeWorkersync", running)
			}
			for _, gvr := range []schema.GroupVersionResource{clusterRoles, clusterRoleBindings} {
				_, err := dc.Resource(gvr).Get(context.Background(), fakeWorkersyncDeployment, metav1.GetOptions{})
				gone := apierrors.IsNotFound(err)
				if tc.left && gone != tc.wantGone {
					t.Errorf("%s/%s gone = %v, want %v (err %v)", gvr.Resource, fakeWorkersyncDeployment, gone, tc.wantGone, err)
				}
			}
		})
	}
}

// storageSettings returns the keys of each ConfigMap and Secret in e's
// storage settings, by kind and name.
func storageSettings(t *testing.T, e *Env) map[string]map[string]string {
	t.Helper()
	objs, err := kube.LoadPath(e.storageConfigPath())
	if err != nil {
		t.Fatalf("LoadPath(%s): %v", e.storageConfigPath(), err)
	}
	settings := map[string]map[string]string{}
	for _, obj := range objs {
		field := "data"
		if obj.GetKind() == "Secret" {
			field = "stringData"
		}
		data, _, err := unstructured.NestedStringMap(obj.Object, field)
		if err != nil {
			t.Fatalf("%s: %v", kube.Describe(obj), err)
		}
		settings[obj.GetKind()+"/"+obj.GetName()] = data
	}
	return settings
}

// storageEnv returns the storage settings c runs with: its envFrom sources
// resolved from settings, then its env, which overrides them.
func storageEnv(settings map[string]map[string]string, c corev1.Container) map[string]string {
	env := map[string]string{}
	for _, src := range c.EnvFrom {
		switch {
		case src.ConfigMapRef != nil:
			maps.Copy(env, settings["ConfigMap/"+src.ConfigMapRef.Name])
		case src.SecretRef != nil:
			maps.Copy(env, settings["Secret/"+src.SecretRef.Name])
		}
	}
	for _, v := range c.Env {
		env[v.Name] = v.Value
	}
	maps.DeleteFunc(env, func(k, _ string) bool { return !isStorageEnv(k) })
	return env
}

func isStorageEnv(name string) bool {
	return name == "ATE_STORAGE_BACKEND" || strings.HasPrefix(name, "AWS_")
}

// The objectstore-plugin sidecars read their storage settings from
// ate-storage-config, which an inline copy would override. ATE_STORAGE_BACKEND
// must not reach the main containers: ate-api-server and atelet exit if it is
// set.
func TestObjectstorePluginsReadStorageConfig(t *testing.T) {
	for _, tc := range []struct {
		kind        bool
		wantBackend string
	}{
		{false, "gcs"},
		{true, "s3"},
	} {
		e := &Env{Cfg: &config.Config{Root: repoRoot(t), Kind: tc.kind}}
		manifest, err := e.render(e.Cfg.Path(SystemOverlay(e.Cfg)))
		if err != nil {
			t.Fatalf("kind=%v: render: %v", tc.kind, err)
		}
		settings := storageSettings(t, e)
		daemonSets, deployments := dataPlaneWorkloads(t, manifest)
		for name, pod := range map[string]corev1.PodSpec{
			"ate-api-server": deployments["ate-api-server"].Spec.Template.Spec,
			"atelet":         daemonSets["atelet"].Spec.Template.Spec,
		} {
			if len(pod.InitContainers) == 0 || pod.InitContainers[0].Name != "objectstore-plugin" {
				t.Fatalf("kind=%v: %s has no objectstore-plugin sidecar", tc.kind, name)
			}
			sidecar := pod.InitContainers[0]
			for _, v := range sidecar.Env {
				if isStorageEnv(v.Name) {
					t.Errorf("kind=%v: %s objectstore-plugin sets %s inline", tc.kind, name, v.Name)
				}
			}
			// Only kind ships the Secret.
			if !slices.ContainsFunc(sidecar.EnvFrom, func(src corev1.EnvFromSource) bool {
				ref := src.SecretRef
				return ref != nil && ref.Name == "ate-storage-credentials" && ref.Optional != nil && *ref.Optional
			}) {
				t.Errorf("kind=%v: %s objectstore-plugin envFrom = %+v, want the optional ate-storage-credentials Secret", tc.kind, name, sidecar.EnvFrom)
			}
			if got := storageEnv(settings, sidecar)["ATE_STORAGE_BACKEND"]; got != tc.wantBackend {
				t.Errorf("kind=%v: %s objectstore-plugin ATE_STORAGE_BACKEND = %q, want %q", tc.kind, name, got, tc.wantBackend)
			}
			for _, c := range pod.Containers {
				if _, ok := storageEnv(settings, c)["ATE_STORAGE_BACKEND"]; ok {
					t.Errorf("kind=%v: %s container %s gets ATE_STORAGE_BACKEND", tc.kind, name, c.Name)
				}
			}
		}
	}
}

// kind's rustfs and its bucket-init Job set the same keys inline, so they have
// to match what the sidecars read.
func TestRustfsMatchesKindStorageConfig(t *testing.T) {
	e := &Env{Cfg: &config.Config{Root: repoRoot(t), Kind: true}}
	settings := storageSettings(t, e)
	want := map[string]string{}
	maps.Copy(want, settings["ConfigMap/ate-storage-config"])
	maps.Copy(want, settings["Secret/ate-storage-credentials"])

	objs, err := kube.LoadPath(e.Cfg.Manifest("kind", "rustfs.yaml"))
	if err != nil {
		t.Fatalf("LoadPath: %v", err)
	}
	env := func(kind, name string) map[string]string {
		obj := findObject(objs, kind, name)
		if obj == nil {
			t.Fatalf("rustfs.yaml has no %s/%s", kind, name)
		}
		var workload struct {
			Spec struct {
				Template corev1.PodTemplateSpec `json:"template"`
			} `json:"spec"`
		}
		if err := runtime.DefaultUnstructuredConverter.FromUnstructured(obj.Object, &workload); err != nil {
			t.Fatalf("%s: %v", kube.Describe(obj), err)
		}
		got := map[string]string{}
		for _, c := range workload.Spec.Template.Spec.Containers {
			for _, v := range c.Env {
				got[v.Name] = v.Value
			}
		}
		return got
	}

	job := env("Job", "rustfs-bucket-init")
	for _, k := range []string{"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_REGION", "AWS_ENDPOINT_URL"} {
		if job[k] != want[k] {
			t.Errorf("rustfs-bucket-init %s = %q, want %q", k, job[k], want[k])
		}
	}
	server := env("Deployment", "rustfs")
	if server["RUSTFS_ACCESS_KEY"] != want["AWS_ACCESS_KEY_ID"] || server["RUSTFS_SECRET_KEY"] != want["AWS_SECRET_ACCESS_KEY"] {
		t.Errorf("rustfs keys = %q/%q, want the ate-storage-credentials keys", server["RUSTFS_ACCESS_KEY"], server["RUSTFS_SECRET_KEY"])
	}
}
