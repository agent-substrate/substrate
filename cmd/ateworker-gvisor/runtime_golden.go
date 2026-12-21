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
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/proto/ateworkerpb"
)

const (
	runtimeGoldenFile   = "runtime-golden"
	runtimeGoldenMarker = "gvisor-sandbox-only-v1\n"
)

func writeRuntimeGolden(dir string) error {
	return os.WriteFile(filepath.Join(dir, runtimeGoldenFile), []byte(runtimeGoldenMarker), 0o600)
}

func readRuntimeGolden(dir string) (bool, error) {
	b, err := os.ReadFile(filepath.Join(dir, runtimeGoldenFile))
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("reading %s: %w", runtimeGoldenFile, err)
	}
	if string(b) != runtimeGoldenMarker {
		return false, fmt.Errorf("unexpected %s marker %q", runtimeGoldenFile, string(b))
	}
	return true, nil
}

// restoreApplicationMemory reports whether application containers should be
// restored from checkpointed memory (true) or started fresh (false).
func restoreApplicationMemory(fidelity ateworkerpb.SnapshotFidelity, runtimeGolden bool) (bool, error) {
	if runtimeGolden && fidelity != ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY {
		return false, apierror.FailedPrecondition("runtime golden snapshot requires MEMORY fidelity")
	}
	return fidelity == ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY && !runtimeGolden, nil
}
