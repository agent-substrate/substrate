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

package main

import (
	"maps"
	"strings"
	"sync"
)

// fakeMounter records the driver's overlay and bind mounts instead of
// making them.
type fakeMounter struct {
	mu sync.Mutex
	// mounts maps each mount point to its source: the bind source, or
	// "overlay:" and the lower dirs joined with ":".
	mounts map[string]string
}

func newFakeMounter() *fakeMounter {
	return &fakeMounter{mounts: make(map[string]string)}
}

func (m *fakeMounter) MountOverlay(lowerDirs []string, target string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.mounts[target] = "overlay:" + strings.Join(lowerDirs, ":")
	return nil
}

func (m *fakeMounter) BindReadOnly(source, target string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.mounts[target] = source
	return nil
}

func (m *fakeMounter) Unmount(target string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.mounts, target)
	return nil
}

// snapshot returns a copy of the mounts.
func (m *fakeMounter) snapshot() map[string]string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return maps.Clone(m.mounts)
}
