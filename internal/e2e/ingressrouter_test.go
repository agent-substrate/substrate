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

package e2e

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	kubefake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/yaml"
)

// TestRenderIngressRouter renders the copy from the product manifest of the
// checkout, so a change of that manifest that the helper cannot follow fails here.
func TestRenderIngressRouter(t *testing.T) {
	t.Parallel()
	root, err := FindRepoRoot()
	if err != nil {
		t.Fatalf("FindRepoRoot: %v", err)
	}
	raw, err := os.ReadFile(filepath.Join(root, ingressRouterManifest))
	if err != nil {
		t.Fatalf("reading the router manifest %s: %v", ingressRouterManifest, err)
	}
	manifest := string(raw)

	const allowedID = "spiffe://cluster.local/ns/client/sa/client"
	const secondID = "spiffe://cluster.local/ns/ate-system/sa/atenet-client"
	replace := func(old, replacement string) func(string) string {
		return func(manifest string) string { return strings.ReplaceAll(manifest, old, replacement) }
	}
	tests := []struct {
		name string
		// change returns the manifest of the row. Nil keeps the product manifest.
		change func(manifest string) string
		// wantErr is a part of the error. Empty wants the copy.
		wantErr string
	}{
		{name: "the copy has its own names"},
		{
			name:    "a missing argument is refused",
			change:  replace("--ateapi-address=k8s:///", "--api="),
			wantErr: `no argument with the prefix "--ateapi-address=k8s:///"`,
		},
		{
			name: "a second Deployment is refused",
			change: func(manifest string) string {
				for doc := range strings.SplitSeq(manifest, "\n---\n") {
					if strings.Contains(doc, "\nkind: Deployment\n") {
						return manifest + "---\n" + doc + "\n"
					}
				}
				return manifest
			},
			wantErr: "2 objects of the kind Deployment",
		},
		{
			name:    "a missing container is refused",
			change:  replace("\n      - name: envoy\n", "\n      - name: proxy\n"),
			wantErr: `no container "envoy"`,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			manifest := manifest
			if tc.change != nil {
				manifest = tc.change(manifest)
			}
			copied, err := renderIngressRouter([]byte(manifest), IngressRouter{Namespace: "ns", Name: "byo-router", ServiceAccount: "sa"}, "router:1", "envoy:1", allowedID, secondID)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("renderIngressRouter error = %v, want an error that holds %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("renderIngressRouter: %v", err)
			}

			deployment, pod := copied.Deployment, copied.Deployment.Spec.Template
			images, args := map[string]string{}, []string{}
			for _, container := range pod.Spec.Containers {
				images[container.Name] = container.Image
				if container.Name == "atenet-router" {
					args = container.Args
				}
			}
			got := map[string]string{
				"ServiceAccount":                copied.ServiceAccount.Namespace + "/" + copied.ServiceAccount.Name,
				"ServiceAccount label":          copied.ServiceAccount.Labels["app"],
				"ConfigMap":                     copied.EnvoyConfig.Namespace + "/" + copied.EnvoyConfig.Name,
				"Deployment":                    deployment.Namespace + "/" + deployment.Name,
				"Service":                       copied.Service.Namespace + "/" + copied.Service.Name,
				"metadata.labels":               deployment.Labels["app"],
				"spec.selector.matchLabels":     deployment.Spec.Selector.MatchLabels["app"],
				"spec.template.metadata.labels": pod.Labels["app"],
				"Service selector":              copied.Service.Spec.Selector["app"],
				"serviceAccountName":            pod.Spec.ServiceAccountName,
				"image of atenet-router":        images["atenet-router"],
				"image of envoy":                images["envoy"],
			}
			want := map[string]string{
				"ServiceAccount":                "ns/sa",
				"ServiceAccount label":          "byo-router",
				"ConfigMap":                     "ns/atenet-router-envoy-config",
				"Deployment":                    "ns/byo-router",
				"Service":                       "ns/byo-router",
				"metadata.labels":               "byo-router",
				"spec.selector.matchLabels":     "byo-router",
				"spec.template.metadata.labels": "byo-router",
				"Service selector":              "byo-router",
				"serviceAccountName":            "sa",
				"image of atenet-router":        "router:1",
				"image of envoy":                "envoy:1",
			}
			if diff := cmp.Diff(want, got); diff != "" {
				t.Errorf("the copy differs (-want +got):\n%s", diff)
			}
			for _, want := range []string{"--namespace=ns", "--ateapi-address=dns:///api.ate-system.svc:443", "--ingress-allowed-spiffe-ids=" + allowedID + "," + secondID} {
				if !slices.Contains(args, want) {
					t.Errorf("the arguments of atenet-router = %q, want them to hold %q", args, want)
				}
			}

			// The copy differs from the manifest in these fields and in no other.
			differs := []string{
				"ServiceAccount.ObjectMeta.Name",
				"ServiceAccount.ObjectMeta.Namespace",
				"ServiceAccount.ObjectMeta.Labels",
				"EnvoyConfig.ObjectMeta.Namespace",
				"Deployment.ObjectMeta.Name",
				"Deployment.ObjectMeta.Namespace",
				"Deployment.ObjectMeta.Labels",
				"Deployment.Spec.Selector.MatchLabels",
				"Deployment.Spec.Template.ObjectMeta.Labels",
				"Deployment.Spec.Template.Spec.ServiceAccountName",
				"Deployment.Spec.Template.Spec.Containers.Image",
				"Deployment.Spec.Template.Spec.Containers.Args",
				"Service.ObjectMeta.Name",
				"Service.ObjectMeta.Namespace",
				"Service.Spec.Selector",
			}
			original := &ingressRouterObjects{ServiceAccount: &corev1.ServiceAccount{}, EnvoyConfig: &corev1.ConfigMap{}, Deployment: &appsv1.Deployment{}, Service: &corev1.Service{}}
			for doc := range strings.SplitSeq(manifest, "\n---\n") {
				for kind, into := range map[string]any{"ServiceAccount": original.ServiceAccount, "ConfigMap": original.EnvoyConfig, "Deployment": original.Deployment, "Service": original.Service} {
					if !strings.Contains(doc, "\nkind: "+kind+"\n") {
						continue
					}
					if err := yaml.Unmarshal([]byte(doc), into); err != nil {
						t.Fatalf("decoding the %s of the manifest: %v", kind, err)
					}
				}
			}
			listed := cmp.FilterPath(func(path cmp.Path) bool { return slices.Contains(differs, path.String()) }, cmp.Ignore())
			if diff := cmp.Diff(original, copied, listed); diff != "" {
				t.Errorf("the copy differs from the manifest in a field outside the list (-manifest +copy):\n%s", diff)
			}
		})
	}
}

func TestIngressRouterSettings(t *testing.T) {
	tests := []struct {
		name               string
		namespace, service string
		wantNamespace      string
		wantService        string
	}{
		{name: "empty variables give the router of the install", wantNamespace: "ate-system", wantService: "atenet-router"},
		{
			name:      "set variables give the router copy",
			namespace: "ate-e2e-byo-router", service: "byo-router",
			wantNamespace: "ate-e2e-byo-router", wantService: "byo-router",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(SystemNamespaceEnv, "")
			t.Setenv(ResourcePrefixEnv, "")
			t.Setenv(IngressRouterNamespaceEnv, tc.namespace)
			t.Setenv(IngressRouterServiceEnv, tc.service)
			if got := ingressRouterNamespace(); got != tc.wantNamespace {
				t.Errorf("ingressRouterNamespace() = %q, want %q", got, tc.wantNamespace)
			}
			if got := ingressRouterService(); got != tc.wantService {
				t.Errorf("ingressRouterService() = %q, want %q", got, tc.wantService)
			}
		})
	}
}

func TestAdmitIngressRouter(t *testing.T) {
	port := func(number int32) networkingv1.NetworkPolicyPort {
		return networkingv1.NetworkPolicyPort{Protocol: ptr.To(corev1.ProtocolTCP), Port: ptr.To(intstr.FromInt32(number))}
	}
	want := &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "e2e-ingress-router", Namespace: "pool"},
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{Key: "ate.dev/worker-pool", Operator: metav1.LabelSelectorOpExists}}},
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress},
			Ingress: []networkingv1.NetworkPolicyIngressRule{{
				From:  []networkingv1.NetworkPolicyPeer{{NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"kubernetes.io/metadata.name": "router"}}}},
				Ports: []networkingv1.NetworkPolicyPort{port(443), port(8443)},
			}},
		},
	}
	tests := []struct {
		name            string
		routerNamespace string
		existing        bool
		wantPolicy      bool
	}{
		{name: "the router of the install gets no policy"},
		{name: "a router of another namespace gets the policy", routerNamespace: "router", wantPolicy: true},
		{name: "an existing policy stays", routerNamespace: "router", existing: true, wantPolicy: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(SystemNamespaceEnv, "")
			t.Setenv(IngressRouterNamespaceEnv, tc.routerNamespace)
			cs := kubefake.NewSimpleClientset()
			policies := cs.NetworkingV1().NetworkPolicies("pool")
			if tc.existing {
				if _, err := policies.Create(t.Context(), want.DeepCopy(), metav1.CreateOptions{}); err != nil {
					t.Fatalf("creating the existing policy: %v", err)
				}
			}
			AdmitIngressRouter(t, t.Context(), cs, "pool")
			got, err := policies.Get(t.Context(), "e2e-ingress-router", metav1.GetOptions{})
			if !tc.wantPolicy {
				if !apierrors.IsNotFound(err) {
					t.Fatalf("Get of the policy: error = %v, want NotFound", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("Get of the policy: %v", err)
			}
			if diff := cmp.Diff(want.Spec, got.Spec); diff != "" {
				t.Errorf("the policy spec differs (-want +got):\n%s", diff)
			}
		})
	}
}
