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

package printer

import (
	"bytes"
	"strings"
	"testing"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/resources"
)

func TestPrintReferencePolicyTo(t *testing.T) {
	t.Parallel()
	vol := resources.ExternalVolumeRef{Atespace: "team-a", Name: "shared"}
	listed := &ateapi.ReferencePolicy{
		Metadata: &ateapi.ResourceMetadata{Atespace: "team-a", Name: "default", Uid: "u-1", Version: 2},
		Atespaces: []*ateapi.ObjectRef{
			{Name: "team-b"},
			{Name: "team-c"},
		},
	}
	all := &ateapi.ReferencePolicy{
		Metadata:     &ateapi.ResourceMetadata{Atespace: "team-a", Name: "default"},
		AllAtespaces: true,
	}
	empty := &ateapi.ReferencePolicy{
		Metadata: &ateapi.ResourceMetadata{Atespace: "team-a", Name: "default"},
	}

	tests := []struct {
		name    string
		policy  *ateapi.ReferencePolicy
		format  string
		want    []string
		wantErr bool
	}{
		{
			name:   "table listed",
			policy: listed,
			format: "table",
			want:   []string{"ATESPACE", "EXTERNAL VOLUME", "ALL ATESPACES", "ATESPACES", "team-a", "shared", "false", "team-b,team-c"},
		},
		{
			name:   "table all atespaces",
			policy: all,
			format: "table",
			want:   []string{"team-a", "shared", "true", "<none>"},
		},
		{
			name:   "table empty",
			policy: empty,
			format: "table",
			want:   []string{"team-a", "shared", "false", "<none>"},
		},
		{
			name:   "yaml round-trip shape",
			policy: listed,
			format: "yaml",
			want:   []string{"atespace: team-a", "uid: u-1", "name: team-b", "name: team-c"},
		},
		{
			name:   "json",
			policy: all,
			format: "json",
			want:   []string{`"allAtespaces": true`},
		},
		{
			name:    "unsupported format",
			policy:  listed,
			format:  "xml",
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var out bytes.Buffer
			err := PrintReferencePolicyTo(&out, vol, tc.policy, tc.format)
			if tc.wantErr {
				if err == nil {
					t.Fatal("PrintReferencePolicyTo() succeeded, want an error")
				}
				return
			}
			if err != nil {
				t.Fatalf("PrintReferencePolicyTo() error = %v", err)
			}
			for _, sub := range tc.want {
				if !strings.Contains(out.String(), sub) {
					t.Errorf("output missing %q:\n%s", sub, out.String())
				}
			}
		})
	}
}

func TestPrintUsableExternalVolumesTo(t *testing.T) {
	t.Parallel()
	volumes := []*ateapi.ListUsableExternalVolumesResponse_ExternalVolume{
		{ExternalVolume: &ateapi.ObjectRef{Atespace: "team-a", Name: "shared"}},
		{ExternalVolume: &ateapi.ObjectRef{Atespace: "team-b", Name: "owned"}},
	}

	tests := []struct {
		name    string
		format  string
		want    []string
		wantErr bool
	}{
		{
			name:   "table",
			format: "table",
			want:   []string{"ATESPACE", "NAME", "team-a", "shared", "team-b", "owned"},
		},
		{
			name:   "yaml",
			format: "yaml",
			want:   []string{"externalVolumes:", "atespace: team-a", "name: shared", "atespace: team-b", "name: owned"},
		},
		{
			name:   "json",
			format: "json",
			want:   []string{`"externalVolumes"`, `"atespace": "team-a"`, `"name": "shared"`},
		},
		{
			name:    "unsupported",
			format:  "xml",
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var out bytes.Buffer
			err := PrintUsableExternalVolumesTo(&out, volumes, tc.format)
			if tc.wantErr {
				if err == nil {
					t.Fatal("PrintUsableExternalVolumesTo() succeeded, want an error")
				}
				return
			}
			if err != nil {
				t.Fatalf("PrintUsableExternalVolumesTo() error = %v", err)
			}
			for _, sub := range tc.want {
				if !strings.Contains(out.String(), sub) {
					t.Errorf("output missing %q:\n%s", sub, out.String())
				}
			}
		})
	}
}
