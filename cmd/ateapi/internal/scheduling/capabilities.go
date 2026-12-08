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
	"slices"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/capabilities"
)

// CapabilityRequirement is the set of snapshot capabilities a worker's sandbox
// class must advertise to restore a snapshot. Prepared once per Schedule so
// Applies does no allocation on the hot path. The zero value requires nothing.
type CapabilityRequirement struct {
	required []string
}

// NewCapabilityRequirement normalizes tokens into a CapabilityRequirement.
// An empty slice produces an empty requirement that every worker satisfies.
func NewCapabilityRequirement(tokens []string) CapabilityRequirement {
	return CapabilityRequirement{required: capabilities.Normalize(tokens)}
}

// Empty reports whether no capabilities are required.
func (r CapabilityRequirement) Empty() bool {
	return len(r.required) == 0
}

// SatisfiedBy reports whether every required capability is present in
// supported. Both sets are bounded by API validation (at most 64 entries), so
// the scan allocates nothing.
func (r CapabilityRequirement) SatisfiedBy(supported []string) bool {
	if len(r.required) == 0 {
		return true
	}
	if len(supported) < len(r.required) {
		return false
	}
	for _, req := range r.required {
		if !slices.Contains(supported, req) {
			return false
		}
	}
	return true
}

// WorkerMatches reports whether status advertises every required capability on
// its sandboxClass entry. An empty requirement matches every worker.
func (r CapabilityRequirement) WorkerMatches(status *ateapi.WorkerStatus, sandboxClass string) bool {
	if r.Empty() {
		return true
	}
	for _, c := range status.GetSandboxClasses() {
		if c.GetSandboxClass() == sandboxClass {
			return r.SatisfiedBy(c.GetDeclaredCapabilities().GetSupported())
		}
	}
	return false
}
