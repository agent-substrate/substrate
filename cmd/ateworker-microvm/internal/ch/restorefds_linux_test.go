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

// TestMain runs the test binary as a cloud-hypervisor that exits with status 3
// before serving its api-socket when LaunchVMM starts it.
func TestMain(m *testing.M) {
	if len(os.Args) > 1 && os.Args[1] == "--api-socket" {
		os.Exit(3)
	}
	os.Exit(m.Run())
}

// A cloud-hypervisor that exits before serving its api-socket, such as a build
// without the node's hypervisor backend, fails LaunchVMM with its exit status
// and still matches ErrNotReady.
func TestLaunchVMMReportsEarlyExit(t *testing.T) {
	bin, err := os.Executable()
	if err != nil {
		t.Fatalf("setup: %v", err)
	}
	_, _, err = LaunchVMM(context.Background(), LaunchVMMOptions{
		Binary:    bin,
		APISocket: filepath.Join(t.TempDir(), "api.sock"),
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
