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
	"slices"
	"strings"
	"testing"

	"k8s.io/utils/ptr"

	"go.ate.dev/substrate/internal/preview"
)

func TestSnapshotLocation(t *testing.T) {
	t.Setenv("BUCKET_NAME", "test-bucket")
	for _, tc := range []struct {
		name  string
		gates []string
		want  string
	}{
		{name: "gate off"},
		{name: "gate on", gates: []string{string(preview.GatePerTemplateSnapshotLocation)}, want: "gs://test-bucket/ate-e2e-probe/"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := snapshotLocation(t, preview.NewForTest(t, tc.gates...), "ate-e2e-probe"); got != tc.want {
				t.Errorf("SnapshotLocation() = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestPreviewGates(t *testing.T) {
	for _, tc := range []struct {
		name    string
		ci      string
		value   *string
		want    []string
		wantErr bool
	}{
		{name: "unset locally"},
		{name: "unset in CI", ci: "true", wantErr: true},
		{name: "empty in CI", ci: "true", value: ptr.To("")},
		{name: "ALL", ci: "true", value: ptr.To("ALL"), want: []string{"ALL"}},
		{name: "list", value: ptr.To("A, B C"), want: []string{"A", "B", "C"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("CI", tc.ci)

			got, err := previewGates(ptr.Deref(tc.value, ""), tc.value != nil)
			if gotErr := err != nil; gotErr != tc.wantErr {
				t.Fatalf("previewGates() error = %v, wantErr %v", err, tc.wantErr)
			}
			if !tc.wantErr && !slices.Equal(got, tc.want) {
				t.Errorf("previewGates() = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestPreviewEnabled_UninitializedPanics(t *testing.T) {
	prev := installGates
	installGates = nil
	t.Cleanup(func() { installGates = prev })

	defer func() {
		r := recover()
		if r == nil {
			t.Fatal("PreviewEnabled() did not panic when installGates is nil")
		}
		if msg, _ := r.(string); !strings.Contains(msg, "RunTestMain") {
			t.Fatalf("panic = %v, want one naming RunTestMain", r)
		}
	}()
	PreviewEnabled(preview.GateExternalVolumes)
}
