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
	"testing"
)

func TestFixturePoolDeleteArgs(t *testing.T) {
	tests := []struct {
		name        string
		kubeContext string
		manifest    string
		want        []string
	}{
		{
			name:     "without context",
			manifest: "/tmp/pool.yaml",
			want:     []string{"delete", "--ignore-not-found", "--timeout=60s", "-f", "/tmp/pool.yaml"},
		},
		{
			name:        "with context",
			kubeContext: "kind-kind",
			manifest:    "/tmp/pool.yaml",
			want:        []string{"--context=kind-kind", "delete", "--ignore-not-found", "--timeout=60s", "-f", "/tmp/pool.yaml"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := fixturePoolDeleteArgs(tc.kubeContext, tc.manifest)
			if !slices.Equal(got, tc.want) {
				t.Errorf("fixturePoolDeleteArgs(%q, %q) = %v, want %v", tc.kubeContext, tc.manifest, got, tc.want)
			}
		})
	}
}
