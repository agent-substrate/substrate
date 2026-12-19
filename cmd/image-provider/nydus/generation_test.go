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
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func writeGenFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

func tickUntil[T any](tick chan<- time.Time, done <-chan T) T {
	for {
		select {
		case tick <- time.Time{}:
		case r := <-done:
			return r
		}
	}
}

func TestWaitGeneration(t *testing.T) {
	path := filepath.Join(t.TempDir(), "generation")
	tick := make(chan time.Time)
	type result struct {
		gen string
		err error
	}
	done := make(chan result)
	go func() {
		gen, err := waitGeneration(t.Context(), path, tick)
		done <- result{gen, err}
	}()

	tick <- time.Time{}
	writeGenFile(t, path, "")
	tick <- time.Time{}
	writeGenFile(t, path, "gen-1\n")
	if r := tickUntil(tick, done); r.err != nil || r.gen != "gen-1" {
		t.Errorf("waitGeneration = (%q, %v), want (gen-1, nil)", r.gen, r.err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := waitGeneration(ctx, filepath.Join(t.TempDir(), "missing"), nil); !errors.Is(err, context.Canceled) {
		t.Errorf("waitGeneration after cancel = %v, want context.Canceled", err)
	}
}

func TestWatchGeneration(t *testing.T) {
	for _, tc := range []struct {
		name   string
		update func(t *testing.T, path string)
	}{
		{name: "new_generation", update: func(t *testing.T, path string) { writeGenFile(t, path, "gen-2\n") }},
		{name: "file_removed", update: func(t *testing.T, path string) {
			if err := os.Remove(path); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "generation")
			writeGenFile(t, path, "gen-1\n")
			tick := make(chan time.Time)
			done := make(chan error)
			go func() { done <- watchGeneration(t.Context(), path, "gen-1", tick) }()

			tick <- time.Time{}
			tc.update(t, path)
			if err := tickUntil(tick, done); err == nil {
				t.Error("watchGeneration returned nil after the generation changed")
			}
		})
	}

	t.Run("context_canceled", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "generation")
		writeGenFile(t, path, "gen-1\n")
		ctx, cancel := context.WithCancel(t.Context())
		tick := make(chan time.Time)
		done := make(chan error)
		go func() { done <- watchGeneration(ctx, path, "gen-1", tick) }()

		tick <- time.Time{}
		cancel()
		if err := <-done; err != nil {
			t.Errorf("watchGeneration after cancel = %v, want nil", err)
		}
	})
}
