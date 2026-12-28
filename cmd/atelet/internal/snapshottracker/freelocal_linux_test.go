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

package snapshottracker

import (
	"crypto/rand"
	"os"
	"path/filepath"
	"testing"

	"go.ate.dev/substrate/cmd/atelet/internal/ateletpath"
	"go.ate.dev/substrate/internal/nodepath"
)

// With local snapshots on their own filesystem, the actor's files under
// ActorsDir don't count, since deleting them frees nothing there.
func TestLocalActorBytesSkipsAnotherFilesystem(t *testing.T) {
	useTempNodeDirs(t)
	shm, err := os.MkdirTemp("/dev/shm", "ate-snapshots-")
	if err != nil {
		t.Skipf("no /dev/shm to put local snapshots on another filesystem: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(shm) })
	nodepath.SnapshotsDir = filepath.Join(shm, "snapshots")
	for _, dir := range []string{ateletpath.ActorPath("a"), ateletpath.ActorSnapshotPath("a")} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		data := make([]byte, snapshotSize)
		_, _ = rand.Read(data)
		if err := os.WriteFile(filepath.Join(dir, "data"), data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	gotBytes, err := localActorBytes(mustSnapshotsDirDevice(t), "a")
	if err != nil {
		t.Fatal(err)
	}
	// Only the snapshot file counts, with its directories.
	if gotBytes < snapshotSize || gotBytes >= 2*snapshotSize {
		t.Errorf("localActorBytes = %d, want the snapshot file's %d bytes only", gotBytes, snapshotSize)
	}
}
