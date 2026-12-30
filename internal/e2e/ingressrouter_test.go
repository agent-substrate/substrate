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
