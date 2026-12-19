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
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"

	"go.ate.dev/substrate/internal/imageprovider/client"
)

// fakeProvider is a containerd-free test provider for Driver tests.
type fakeProvider struct {
	mu          sync.Mutex
	mountDirs   map[string]string
	declinePrep bool
	mountCalls  int
	viewCount   int
	cleaned     []string
	closeCount  int
}

func newFakeProvider(t *testing.T, diffIDs []string) *fakeProvider {
	t.Helper()
	f := &fakeProvider{
		mountDirs: make(map[string]string),
	}
	for _, c := range ComputeChainIDs(diffIDs) {
		dir := filepath.Join(t.TempDir(), SanitizePathKey(c.ChainID))
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "hello.txt"), []byte("streamed"), 0o644); err != nil {
			t.Fatal(err)
		}
		f.mountDirs[c.ChainID] = dir
	}
	return f
}

func (f *fakeProvider) options() []Option {
	return []Option{
		WithLayerMounter(f.mountLayers),
		WithCleanupHook(f.cleanup),
		WithCloseHook(f.close),
	}
}

func (f *fakeProvider) mountLayers(_ context.Context, env *MountEnv) (*MountedLayers, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.mountCalls++
	if f.declinePrep {
		return nil, fmt.Errorf("declined by provider: %w", client.ErrNotSupported)
	}
	call := f.mountCalls
	dirs := make([]string, len(env.ChainInfos))
	keys := make([]string, len(env.ChainInfos))
	for i, c := range env.ChainInfos {
		dir := f.mountDirs[c.ChainID]
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, err
		}
		dirs[i] = dir
		keys[i] = fmt.Sprintf("view-%d-%d", call, i)
		f.viewCount++
	}
	state, err := json.Marshal(keys)
	if err != nil {
		return nil, err
	}
	return &MountedLayers{
		MountDirs:     dirs,
		ProviderState: state,
	}, nil
}

func (f *fakeProvider) cleanup(_ context.Context, state json.RawMessage) {
	var keys []string
	if err := json.Unmarshal(state, &keys); err != nil {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cleaned = append(f.cleaned, keys...)
}

func (f *fakeProvider) close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closeCount++
	return nil
}

func (f *fakeProvider) removed() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.cleaned)
}

func (f *fakeProvider) views() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.viewCount
}

func (f *fakeProvider) calls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.mountCalls
}
