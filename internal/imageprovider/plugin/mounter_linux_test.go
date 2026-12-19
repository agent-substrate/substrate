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

package plugin

import (
	"fmt"
	"os"
	"testing"
)

// The overlay options for an image with many layers do not fit in one page,
// so each layer gets its own "lowerdir+" setting.
func TestOverlayConfig(t *testing.T) {
	const layers = 128
	lower := make([]string, layers)
	total := 0
	for i := range lower {
		lower[i] = fmt.Sprintf("/var/lib/snapshotter/snapshots/%064d/fs", i)
		total += len(lower[i]) + 1
	}
	if total <= os.Getpagesize() {
		t.Fatalf("test paths take %d bytes, want more than a page", total)
	}
	cfg := overlayConfig(lower)
	if len(cfg) != layers {
		t.Fatalf("got %d settings, want %d", len(cfg), layers)
	}
	for i, kv := range cfg {
		if kv != [2]string{"lowerdir+", lower[i]} {
			t.Errorf("setting %d = %q, want lowerdir+=%q", i, kv, lower[i])
		}
	}
}
