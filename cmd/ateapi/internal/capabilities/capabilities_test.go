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

package capabilities

import (
	"slices"
	"testing"
)

func TestNormalize(t *testing.T) {
	tests := []struct {
		name  string
		input []string
		want  []string
	}{
		{
			name:  "nil slice",
			input: nil,
			want:  nil,
		},
		{
			name:  "empty slice collapses to nil",
			input: []string{},
			want:  nil,
		},
		{
			name:  "single token",
			input: []string{"erofs-v1"},
			want:  []string{"erofs-v1"},
		},
		{
			name:  "already sorted and unique",
			input: []string{"cap-a-v1", "cap-b-v1"},
			want:  []string{"cap-a-v1", "cap-b-v1"},
		},
		{
			name:  "unsorted with duplicates",
			input: []string{"cap-b-v1", "cap-a-v1", "cap-b-v1", "cap-a-v2", "cap-a-v1"},
			want:  []string{"cap-a-v1", "cap-a-v2", "cap-b-v1"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			orig := slices.Clone(tt.input)
			got := Normalize(tt.input)
			if !slices.Equal(got, tt.want) {
				t.Errorf("Normalize(%v) = %v, want %v", tt.input, got, tt.want)
			}
			if tt.want == nil && got != nil {
				t.Errorf("Normalize(%v) = %#v, want nil", tt.input, got)
			}
			if !slices.Equal(tt.input, orig) {
				t.Errorf("Normalize mutated input: got %v, want %v", tt.input, orig)
			}
		})
	}
}
