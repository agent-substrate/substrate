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
	"maps"
	"slices"
	"strings"
	"sync"
)

// fakeMounter records mounts instead of making them. It fails to mount on a
// mount point, which the kernel would stack instead.
type fakeMounter struct {
	mu sync.Mutex
	// mounts maps each mount point to its source: the bind source, or the
	// overlay's lower dirs joined with ":".
	mounts map[string]string
	// overlays counts MountOverlay calls.
	overlays   int
	bindErr    error
	unmountErr error
	// unmountErrAt, if set, is the only target Unmount fails on.
	unmountErrAt string
	// unmountHook, if set, runs at the start of each Unmount, without mu.
	unmountHook func(target string)
}

func newFakeMounter() *fakeMounter {
	return &fakeMounter{mounts: make(map[string]string)}
}

func (m *fakeMounter) MountOverlay(lowerDirs []string, target string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.mounts[target]; ok {
		return fmt.Errorf("%s is already a mount point", target)
	}
	m.overlays++
	m.mounts[target] = "overlay:" + strings.Join(lowerDirs, ":")
	return nil
}

func (m *fakeMounter) BindReadOnly(source, target string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.bindErr != nil {
		return m.bindErr
	}
	if _, ok := m.mounts[target]; ok {
		return fmt.Errorf("%s is already a mount point", target)
	}
	m.mounts[target] = source
	return nil
}

func (m *fakeMounter) Unmount(target string) error {
	if m.unmountHook != nil {
		m.unmountHook(target)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.unmountErr != nil && (m.unmountErrAt == "" || m.unmountErrAt == target) {
		return m.unmountErr
	}
	delete(m.mounts, target)
	return nil
}

// source returns the source of the mount at target, or "".
func (m *fakeMounter) source(target string) string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.mounts[target]
}

// mountPoints returns the mount points, sorted.
func (m *fakeMounter) mountPoints() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Sorted(maps.Keys(m.mounts))
}

func (m *fakeMounter) overlayCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.overlays
}
