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

// Package capabilities normalizes opaque snapshot and worker capability tokens.
package capabilities

import "slices"

// Normalize returns a sorted, deduplicated copy of tokens, or nil when tokens
// is empty. It does not mutate the input slice.
func Normalize(tokens []string) []string {
	if len(tokens) == 0 {
		return nil
	}
	out := slices.Clone(tokens)
	slices.Sort(out)
	out = slices.Compact(out)
	return out
}
