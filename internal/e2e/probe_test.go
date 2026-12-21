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
	"slices"
	"strings"
	"testing"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/preview"
)

// TestProbeTemplate_ActivationUID checks that the probe template projects the
// activation UID exactly when the install enabled its preview gate.
func TestProbeTemplate_ActivationUID(t *testing.T) {
	t.Setenv(sandboxClassEnv, "")
	for _, tc := range []struct {
		gates []string
		want  bool
	}{
		{nil, false},
		{[]string{string(preview.GateActorActivationUIDMetadata)}, true},
	} {
		t.Run(strings.Join(tc.gates, ","), func(t *testing.T) {
			inline, blocks := substrateTemplateSubstitutions("render", nil, preview.NewForTest(t, tc.gates...))
			rendered, err := os.ReadFile(renderManifest(t, probeManifests.Template, inline, blocks))
			if err != nil {
				t.Fatalf("reading rendered manifest: %v", err)
			}
			templates := decodeSubstrateTemplates(t, rendered)
			if len(templates) != 1 {
				t.Fatalf("probe template manifest yields %d documents, want 1", len(templates))
			}
			var got bool
			for _, vol := range templates[0].GetVolumes() {
				for _, ds := range vol.GetSystemInfo().GetDataSources() {
					for _, item := range ds.GetActorMetadata().GetItems() {
						if item.GetField() == ateapi.ActorMetadataField_ACTOR_METADATA_FIELD_ACTIVATION_UID {
							got = item.GetPath() == "activation-uid"
						}
					}
				}
			}
			if got != tc.want {
				t.Errorf("projects activation-uid = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestProbeTemplate_TrustBundle checks that the probe template projects
// exactly the trust bundles a suite asks for, into one file.
func TestProbeTemplate_TrustBundle(t *testing.T) {
	t.Setenv(sandboxClassEnv, "")
	for _, tc := range []struct {
		name string
		opts []ProbeOption
		want []string
	}{
		{"default", nil, nil},
		{"WithTrustBundle", []ProbeOption{WithTrustBundle()}, []string{"egress-mitm.ate.dev"}},
		{"WithSystemRoots", []ProbeOption{WithSystemRoots()}, []string{"system-roots.ate.dev"}},
		{"both", []ProbeOption{WithTrustBundle(), WithSystemRoots()}, []string{"egress-mitm.ate.dev", "system-roots.ate.dev"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var cfg probeConfig
			for _, opt := range tc.opts {
				opt(&cfg)
			}
			// Strict decoding is what proves the fragment landed at the right
			// depth: misindented, it would fail the protojson decode or parse
			// as some other field.
			inline, blocks := substrateTemplateSubstitutions("render", cfg.trustBundles, preview.NewForTest(t))
			rendered, err := os.ReadFile(renderManifest(t, probeManifests.Template, inline, blocks))
			if err != nil {
				t.Fatalf("reading rendered manifest: %v", err)
			}
			templates := decodeSubstrateTemplates(t, rendered)
			if len(templates) != 1 {
				t.Fatalf("probe template manifest yields %d documents, want 1", len(templates))
			}

			var sources []*ateapi.TrustBundleDataSource
			for _, vol := range templates[0].GetVolumes() {
				for _, ds := range vol.GetSystemInfo().GetDataSources() {
					if ds.GetTrustBundle() != nil {
						sources = append(sources, ds.GetTrustBundle())
					}
				}
			}
			if tc.want == nil {
				if len(sources) != 0 {
					t.Fatalf("trustBundle data sources = %v, want none", sources)
				}
				return
			}
			if len(sources) != 1 {
				t.Fatalf("got %d trustBundle data sources, want one projecting every name into one file", len(sources))
			}
			if got := sources[0].GetNames(); !slices.Equal(got, tc.want) {
				t.Errorf("trustBundle names = %q, want %q", got, tc.want)
			}
			if sources[0].GetPath() == "" {
				t.Error("trustBundle projection has no path")
			}
		})
	}
	// The egress name must select the bundle atecontroller publishes, or
	// actors fail closed on a name atelet rejects.
	if !strings.HasPrefix(EgressTrustBundleObjectName, EgressTrustBundleName+":") {
		t.Errorf("egress trust bundle name %q does not select %q", EgressTrustBundleName, EgressTrustBundleObjectName)
	}
}
