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

//go:build linux

package ch

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// A cloud-hypervisor that exits before serving its api-socket, such as a build
// without the node's hypervisor backend, fails LaunchVMM with its exit status
// and still matches ErrNotReady.
func TestLaunchVMMReportsEarlyExit(t *testing.T) {
	dir := t.TempDir()
	bin := filepath.Join(dir, "cloud-hypervisor")
	if err := os.WriteFile(bin, []byte("#!/bin/sh\nexit 3\n"), 0o755); err != nil {
		t.Fatalf("setup: %v", err)
	}
	_, _, err := LaunchVMM(context.Background(), LaunchVMMOptions{
		Binary:    bin,
		APISocket: filepath.Join(dir, "api.sock"),
	})
	if err == nil {
		t.Fatal("LaunchVMM() = nil, want an error")
	}
	if !strings.Contains(err.Error(), "exit status 3") {
		t.Errorf("LaunchVMM() error = %v, want the exit status", err)
	}
	if !errors.Is(err, ErrNotReady) {
		t.Errorf("LaunchVMM() error = %v, want it to match ErrNotReady", err)
	}
}
