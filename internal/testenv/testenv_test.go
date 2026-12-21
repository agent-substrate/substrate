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

package testenv

import (
	"path/filepath"
	"testing"
)

func TestStartControlPlaneFailureCleansUpWorkDir(t *testing.T) {
	tmp := t.TempDir()
	t.Setenv("TMPDIR", tmp)

	// empty binDir fails starting etcd and must remove substrate-testenv-*
	_, _, err := startControlPlane(t.Context(), t.TempDir())
	if err == nil {
		t.Fatal("startControlPlane succeeded with empty binDir")
	}
	matches, err := filepath.Glob(filepath.Join(tmp, "substrate-testenv-*"))
	if err != nil {
		t.Fatalf("glob workDir: %v", err)
	}
	if len(matches) != 0 {
		t.Fatalf("workDir leaked after failed start: %v", matches)
	}
}
