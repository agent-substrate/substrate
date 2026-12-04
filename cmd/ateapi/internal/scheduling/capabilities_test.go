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

package scheduling

import (
	"testing"

	"go.ate.dev/substrate/api/ateapi/v1"
)

func TestCapabilityRequirement(t *testing.T) {
	t.Run("empty and normalization", func(t *testing.T) {
		var zero CapabilityRequirement
		if !zero.Empty() {
			t.Errorf("zero.Empty() = false, want true")
		}

		empty := NewCapabilityRequirement([]string{})
		if !empty.Empty() {
			t.Errorf("empty.Empty() = false, want true")
		}

		req := NewCapabilityRequirement([]string{"erofs-v2", "erofs-v1", "erofs-v2"})
		if req.Empty() {
			t.Errorf("req.Empty() = true, want false")
		}
		if !req.SatisfiedBy([]string{"erofs-v1", "erofs-v2"}) {
			t.Errorf("duplicate required tokens should deduplicate before length check")
		}
	})

	tests := []struct {
		name      string
		required  []string
		supported []string
		want      bool
	}{
		{
			name:      "empty requirement matches nil supported",
			required:  nil,
			supported: nil,
			want:      true,
		},
		{
			name:      "empty requirement matches non-empty supported",
			required:  nil,
			supported: []string{"erofs-v1"},
			want:      true,
		},
		{
			name:      "exact match",
			required:  []string{"erofs-v1"},
			supported: []string{"erofs-v1"},
			want:      true,
		},
		{
			name:      "subset match with multi-subversion tokens",
			required:  []string{"erofs-v1", "csi-v2"},
			supported: []string{"csi-v1", "csi-v2", "csi-v3", "erofs-v1", "erofs-v2"},
			want:      true,
		},
		{
			name:      "unsorted supported still matches",
			required:  []string{"cap-a-v1", "cap-b-v1"},
			supported: []string{"cap-b-v1", "cap-c-v1", "cap-a-v1"},
			want:      true,
		},
		{
			name:      "missing capability",
			required:  []string{"erofs-v1", "block-v1"},
			supported: []string{"erofs-v1"},
			want:      false,
		},
		{
			name:      "wrong subversion",
			required:  []string{"erofs-v2"},
			supported: []string{"erofs-v1"},
			want:      false,
		},
		{
			name:      "nil supported fails non-empty requirement",
			required:  []string{"erofs-v1"},
			supported: nil,
			want:      false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := NewCapabilityRequirement(tt.required)
			if got := req.SatisfiedBy(tt.supported); got != tt.want {
				t.Errorf("SatisfiedBy(%v) = %v, want %v", tt.supported, got, tt.want)
			}

			var caps *ateapi.WorkerCapabilities
			if tt.supported != nil {
				caps = &ateapi.WorkerCapabilities{Supported: tt.supported}
			}
			status := &ateapi.WorkerStatus{
				SandboxClasses: []*ateapi.WorkerSandboxClass{{
					SandboxClass:         "gvisor",
					DeclaredCapabilities: caps,
				}},
			}
			if got := req.WorkerMatches(status, "gvisor"); got != tt.want {
				t.Errorf("WorkerMatches() = %v, want %v", got, tt.want)
			}
		})
	}

	t.Run("worker without sandbox classes", func(t *testing.T) {
		req := NewCapabilityRequirement([]string{"erofs-v1"})
		if req.WorkerMatches(nil, "gvisor") {
			t.Errorf("WorkerMatches(nil) = true, want false")
		}
		if req.WorkerMatches(&ateapi.WorkerStatus{}, "gvisor") {
			t.Errorf("WorkerMatches(empty) = true, want false")
		}
		var empty CapabilityRequirement
		if !empty.WorkerMatches(nil, "gvisor") {
			t.Errorf("empty.WorkerMatches(nil) = false, want true")
		}
	})

	t.Run("matches capabilities on the requested sandbox class", func(t *testing.T) {
		req := NewCapabilityRequirement([]string{"erofs-v1"})
		status := &ateapi.WorkerStatus{
			SandboxClasses: []*ateapi.WorkerSandboxClass{
				{
					SandboxClass:         "gvisor",
					DeclaredCapabilities: &ateapi.WorkerCapabilities{Supported: []string{"other-v1"}},
				},
				{
					SandboxClass:         "microvm",
					DeclaredCapabilities: &ateapi.WorkerCapabilities{Supported: []string{"erofs-v1"}},
				},
			},
		}
		if !req.WorkerMatches(status, "microvm") {
			t.Errorf("WorkerMatches(microvm) = false, want true")
		}
		if req.WorkerMatches(status, "gvisor") {
			t.Errorf("WorkerMatches(gvisor) = true, want false")
		}
		if req.WorkerMatches(status, "unknown") {
			t.Errorf("WorkerMatches(unknown) = true, want false")
		}
	})
}

func TestCapabilityRequirement_ZeroAllocs(t *testing.T) {
	req := NewCapabilityRequirement([]string{"cap-a-v1", "cap-b-v2"})
	status := &ateapi.WorkerStatus{
		SandboxClasses: []*ateapi.WorkerSandboxClass{{
			SandboxClass: "gvisor",
			DeclaredCapabilities: &ateapi.WorkerCapabilities{
				Supported: []string{"cap-a-v1", "cap-b-v1", "cap-b-v2", "cap-c-v1"},
			},
		}},
	}
	allocs := testing.AllocsPerRun(100, func() {
		if !req.WorkerMatches(status, "gvisor") {
			t.Fatal("expected match")
		}
	})
	if allocs != 0 {
		t.Errorf("WorkerMatches allocated %.1f times per call, want 0", allocs)
	}
}
