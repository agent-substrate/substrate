//go:build linux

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
	"os"
	"path/filepath"
	"testing"

	"go.ate.dev/substrate/internal/proto/ateworkerpb"
)

func TestRuntimeGoldenMarkerRoundTrip(t *testing.T) {
	dir := t.TempDir()

	got, err := readRuntimeGolden(dir)
	if err != nil {
		t.Fatalf("readRuntimeGolden(absent) error = %v", err)
	}
	if got {
		t.Fatal("readRuntimeGolden(absent) = true, want false")
	}

	if err := writeRuntimeGolden(dir); err != nil {
		t.Fatalf("writeRuntimeGolden error = %v", err)
	}
	got, err = readRuntimeGolden(dir)
	if err != nil {
		t.Fatalf("readRuntimeGolden(present) error = %v", err)
	}
	if !got {
		t.Fatal("readRuntimeGolden(present) = false, want true")
	}

	if err := os.WriteFile(filepath.Join(dir, runtimeGoldenFile), []byte("corrupt\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := readRuntimeGolden(dir); err == nil {
		t.Fatal("readRuntimeGolden(corrupt) error = nil, want error")
	}
}

func TestRestoreApplicationMemory(t *testing.T) {
	tests := []struct {
		name          string
		fidelity      ateworkerpb.SnapshotFidelity
		runtimeGolden bool
		want          bool
		wantErr       bool
	}{
		{
			name:          "normal memory snapshot restores application memory",
			fidelity:      ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY,
			runtimeGolden: false,
			want:          true,
		},
		{
			name:          "runtime golden memory snapshot starts application fresh",
			fidelity:      ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY,
			runtimeGolden: true,
			want:          false,
		},
		{
			name:          "runtime golden rejects non-memory fidelity",
			fidelity:      ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS,
			runtimeGolden: true,
			wantErr:       true,
		},
		{
			name:          "normal rootfs snapshot starts application fresh",
			fidelity:      ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS,
			runtimeGolden: false,
			want:          false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := restoreApplicationMemory(tt.fidelity, tt.runtimeGolden)
			if (err != nil) != tt.wantErr {
				t.Fatalf("restoreApplicationMemory() err = %v, wantErr %v", err, tt.wantErr)
			}
			if !tt.wantErr && got != tt.want {
				t.Errorf("restoreApplicationMemory() = %v, want %v", got, tt.want)
			}
		})
	}
}
