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

package workercache

import (
	"testing"
	"time"
)

func TestNextRelistDelay_JitteredWithinBounds(t *testing.T) {
	const base = 5 * time.Minute
	maxDelay := base + time.Duration(float64(base)*relistJitterFactor)
	c := New(nil, base)

	seen := make(map[time.Duration]struct{})
	for range 200 {
		d := c.nextRelistDelay()
		if d < base || d > maxDelay {
			t.Fatalf("nextRelistDelay() = %v, want in [%v, %v]", d, base, maxDelay)
		}
		seen[d] = struct{}{}
	}
	if len(seen) < 2 {
		t.Fatalf("expected jittered delays to vary across samples, got only %d distinct value(s)", len(seen))
	}
}
