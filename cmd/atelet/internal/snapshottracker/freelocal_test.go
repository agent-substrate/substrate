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
	"slices"
	"testing"
	"time"

	clocktesting "k8s.io/utils/clock/testing"

	"go.ate.dev/substrate/cmd/atelet/internal/ateletpath"
)

const snapshotSize = 1 << 20

// localActor is a suspended actor for FreeLocal tests.
type localActor struct {
	uid     string
	age     time.Duration // how long before now its checkpoint committed
	durable bool          // its local snapshot is already in object storage
	started bool          // a Run or Restore began after the checkpoint
	// linkedFromCache links the snapshot file from outside the actor, as a
	// snapshot cache hit does, so deleting the actor frees nothing.
	linkedFromCache bool
}

// addLocalActor gives the actor a directory and a local snapshot of
// snapshotSize bytes, commits it as the actor's latest local snapshot, and,
// for a durable one, as its latest durable snapshot too, as an immediate
// checkpoint does.
func addLocalActor(t *testing.T, tr *Tracker, actor localActor) {
	t.Helper()
	snapshotUUID := actor.uid + "-s1"
	snapshotDir := filepath.Join(ateletpath.ActorSnapshotPath(actor.uid), snapshotUUID)
	if err := os.MkdirAll(ateletpath.ActorPath(actor.uid), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(snapshotDir, 0o700); err != nil {
		t.Fatal(err)
	}
	// Random bytes, so a compressing filesystem still allocates them.
	data := make([]byte, snapshotSize)
	_, _ = rand.Read(data)
	if err := os.WriteFile(filepath.Join(snapshotDir, "data"), data, 0o600); err != nil {
		t.Fatal(err)
	}
	if actor.linkedFromCache {
		linkInto(t, filepath.Join(snapshotDir, "data"), filepath.Join(t.TempDir(), "cache-entry"))
	}
	snapshot := testRef(snapshotUUID, 1, tr.clock.Now().Add(-actor.age))
	if actor.durable {
		tr.CommitDurable(actor.uid, snapshot)
	}
	tr.CommitLocal(actor.uid, snapshot)
	if actor.started {
		end, err := tr.BeginStart(t.Context(), actor.uid)
		if err != nil {
			t.Fatal(err)
		}
		end()
	}
}

// detachesDueNow returns, sorted, the actors whose detach is due now.
func detachesDueNow(tr *Tracker, actors []localActor) []string {
	var actorUIDs []string
	for _, actor := range actors {
		if detachDueOf(tr, actor.uid).Equal(tr.clock.Now()) {
			actorUIDs = append(actorUIDs, actor.uid)
		}
	}
	slices.Sort(actorUIDs)
	return actorUIDs
}

func TestFreeLocal(t *testing.T) {
	tests := []struct {
		name       string
		actors     []localActor
		target     int64
		wantDetach []string // the actors whose detach FreeLocal makes due now
	}{
		{
			name: "oldest checkpoint first, stopping once the target is covered",
			actors: []localActor{
				{uid: "b", age: 20 * time.Minute, durable: true},
				{uid: "a", age: 30 * time.Minute, durable: true},
				{uid: "c", age: 10 * time.Minute, durable: true},
			},
			target:     snapshotSize + snapshotSize/2,
			wantDetach: []string{"a", "b"},
		},
		{
			name: "durable snapshots go first, though older undurable ones wait",
			actors: []localActor{
				{uid: "a", age: 30 * time.Minute},
				{uid: "b", age: 20 * time.Minute, durable: true},
			},
			target:     snapshotSize / 2,
			wantDetach: []string{"b"},
		},
		{
			name: "an undurable snapshot is detached early too, since the detach uploads it first",
			actors: []localActor{
				{uid: "a", age: 30 * time.Minute},
				{uid: "b", age: 20 * time.Minute, durable: true},
			},
			target:     snapshotSize + snapshotSize/2,
			wantDetach: []string{"a", "b"},
		},
		{
			name:   "a snapshot younger than the minimum age is left out",
			actors: []localActor{{uid: "a", age: freeLocalMaxMinAge - time.Second, durable: true}},
			target: snapshotSize,
		},
		{
			name:   "an actor whose files are links the snapshot cache holds is left out",
			actors: []localActor{{uid: "a", age: 30 * time.Minute, durable: true, linkedFromCache: true}},
			target: snapshotSize,
		},
		{
			name:   "an actor started since its checkpoint is left out",
			actors: []localActor{{uid: "a", age: 30 * time.Minute, durable: true, started: true}},
			target: 10 * snapshotSize,
		},
		{
			name:   "no target frees nothing",
			actors: []localActor{{uid: "a", age: 30 * time.Minute, durable: true}},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			tr := newIdleTestTracker(t, newFakeSnapshotStore())
			for _, actor := range tc.actors {
				addLocalActor(t, tr, actor)
			}
			result, err := tr.FreeLocal(t.Context(), tc.target)
			if err != nil {
				t.Fatalf("FreeLocal: %v", err)
			}
			if dueNow := detachesDueNow(tr, tc.actors); !slices.Equal(dueNow, tc.wantDetach) {
				t.Errorf("detaches due now = %v, want %v", dueNow, tc.wantDetach)
			}
			if minStartedBytes := int64(len(tc.wantDetach)) * snapshotSize; result.StartedBytes < minStartedBytes || result.DetachingBytes < minStartedBytes {
				t.Errorf("FreeLocal result = %+v, want at least %d bytes started and detaching", result, minStartedBytes)
			}
		})
	}
}

// Detaches FreeLocal already made due count toward the target, so repeated
// calls before a detach worker runs don't detach more actors.
func TestFreeLocalCountsDueDetaches(t *testing.T) {
	tr := newIdleTestTracker(t, newFakeSnapshotStore())
	actors := []localActor{
		{uid: "a", age: 30 * time.Minute, durable: true},
		{uid: "b", age: 20 * time.Minute, durable: true},
		{uid: "c", age: 10 * time.Minute, durable: true},
	}
	for _, actor := range actors {
		addLocalActor(t, tr, actor)
	}
	var result FreeLocalResult
	for range 3 {
		var err error
		if result, err = tr.FreeLocal(t.Context(), snapshotSize); err != nil {
			t.Fatalf("FreeLocal: %v", err)
		}
	}
	if dueNow, want := detachesDueNow(tr, actors), []string{"a"}; !slices.Equal(dueNow, want) {
		t.Errorf("detaches due now after three calls = %v, want %v", dueNow, want)
	}
	if result.StartedBytes != 0 || result.DetachingBytes < snapshotSize {
		t.Errorf("last call's result = %+v, want a's detach counted and nothing started", result)
	}
}

// An early detach of an undurable snapshot uploads it before deleting it.
func TestFreeLocalUndurableDetachUploadsFirst(t *testing.T) {
	store := newFakeSnapshotStore()
	tr := newIdleTestTracker(t, store)
	addLocalActor(t, tr, localActor{uid: "a", age: 30 * time.Minute})
	if _, err := tr.FreeLocal(t.Context(), snapshotSize); err != nil {
		t.Fatalf("FreeLocal: %v", err)
	}
	processNext(t, tr, opDetach)
	if got, want := store.uploads(), []string{"a-s1"}; !slices.Equal(got, want) {
		t.Errorf("uploads = %v, want %v", got, want)
	}
	if got := tr.State("a").GetLatestLocal(); got != nil {
		t.Errorf("latest_local after the detach = %v, want unset", got)
	}
}

// FreeLocal saves the earlier detach, so an atelet restart keeps it, and a
// detach worker then deletes the snapshot.
func TestFreeLocalDetachSurvivesRestartAndRuns(t *testing.T) {
	tr := newIdleTestTracker(t, newFakeSnapshotStore())
	addLocalActor(t, tr, localActor{uid: "a", age: 30 * time.Minute, durable: true})
	if _, err := tr.FreeLocal(t.Context(), snapshotSize); err != nil {
		t.Fatalf("FreeLocal: %v", err)
	}
	if due := detachDueOf(newTracker(t), "a"); !due.Equal(tr.clock.Now()) {
		t.Errorf("detachDue read back from the state file = %v, want now", due)
	}
	processNext(t, tr, opDetach)
	if got := tr.State("a").GetLatestLocal(); got != nil {
		t.Errorf("latest_local after the detach worker ran = %v, want unset", got)
	}
}

// A Run or Restore that begins after FreeLocal cancels the early detach, as it
// does a timed one.
func TestFreeLocalDetachCanceledByStart(t *testing.T) {
	tr := newIdleTestTracker(t, newFakeSnapshotStore())
	addLocalActor(t, tr, localActor{uid: "a", age: 30 * time.Minute, durable: true})
	if _, err := tr.FreeLocal(t.Context(), snapshotSize); err != nil {
		t.Fatalf("FreeLocal: %v", err)
	}
	end, err := tr.BeginStart(t.Context(), "a")
	if err != nil {
		t.Fatal(err)
	}
	end()
	if due := detachDueOf(tr, "a"); !due.IsZero() {
		t.Errorf("detachDue after a start = %v, want none", due)
	}
}

// An early detach stands even when the actor's state file can't be written.
func TestFreeLocalDetachSurvivesFailedSave(t *testing.T) {
	tr := newIdleTestTracker(t, newFakeSnapshotStore())
	addLocalActor(t, tr, localActor{uid: "a", age: 30 * time.Minute, durable: true})
	if os.Geteuid() == 0 {
		t.Skip("root writes into a read-only directory")
	}
	// A read-only actor directory makes saving the state file fail, while it
	// can still be read.
	actorDir := ateletpath.ActorPath("a")
	if err := os.Chmod(actorDir, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(actorDir, 0o700) })
	if _, err := tr.FreeLocal(t.Context(), snapshotSize); err != nil {
		t.Fatalf("FreeLocal: %v", err)
	}
	if due := detachDueOf(tr, "a"); !due.Equal(tr.clock.Now()) {
		t.Errorf("detach due after a failed save = %v, want now", due)
	}
}

func TestLocalActorBytes(t *testing.T) {
	tests := []struct {
		name      string
		link      func(t *testing.T, snapshotFile string) // links snapshotFile from somewhere
		wantBytes func(fileBytes int64) (least, most int64)
	}{
		{
			name: "a file linked only within the actor counts once",
			link: func(t *testing.T, snapshotFile string) {
				linkInto(t, snapshotFile, filepath.Join(ateletpath.ActorPath("a"), "checkpoint-state", "data"))
			},
			wantBytes: func(fileBytes int64) (int64, int64) { return fileBytes, 2*fileBytes - 1 },
		},
		{
			name: "a file also linked from outside the actor doesn't count",
			link: func(t *testing.T, snapshotFile string) {
				linkInto(t, snapshotFile, filepath.Join(t.TempDir(), "cache-entry"))
			},
			wantBytes: func(fileBytes int64) (int64, int64) { return 0, fileBytes - 1 },
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			tr := newIdleTestTracker(t, newFakeSnapshotStore())
			addLocalActor(t, tr, localActor{uid: "a", age: 30 * time.Minute, durable: true})
			snapshotFile := filepath.Join(ateletpath.ActorSnapshotPath("a"), "a-s1", "data")
			fileBytes, err := localActorBytes("a")
			if err != nil {
				t.Fatal(err)
			}
			tc.link(t, snapshotFile)
			gotBytes, err := localActorBytes("a")
			if err != nil {
				t.Fatal(err)
			}
			least, most := tc.wantBytes(fileBytes)
			if gotBytes < least || gotBytes > most {
				t.Errorf("localActorBytes = %d, want %d to %d", gotBytes, least, most)
			}
		})
	}
}

// linkInto hard-links target at path, creating path's parent.
func linkInto(t *testing.T, target, path string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(target, path); err != nil {
		t.Fatal(err)
	}
}

// An actor whose detach can't run, here one with nowhere to upload its
// snapshot, doesn't count as detaching, so other actors are still freed.
func TestFreeLocalSkipsDetachesThatCantRun(t *testing.T) {
	tr := newIdleTestTracker(t, newFakeSnapshotStore())
	stuck := testRef("stuck-s1", 1, tr.clock.Now())
	stuck.Snapshot.Object = nil
	stuckSnapshotDir := filepath.Join(ateletpath.ActorSnapshotPath("stuck"), "stuck-s1")
	for _, dir := range []string{ateletpath.ActorPath("stuck"), stuckSnapshotDir} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	// Big enough to cover the target if it wrongly counted as detaching.
	data := make([]byte, snapshotSize)
	_, _ = rand.Read(data)
	if err := os.WriteFile(filepath.Join(stuckSnapshotDir, "data"), data, 0o600); err != nil {
		t.Fatal(err)
	}
	tr.CommitLocal("stuck", stuck)
	// Past its detach delay, so its detach is due.
	tr.clock.(*clocktesting.FakeClock).Step(testDetachDelay + time.Hour)
	addLocalActor(t, tr, localActor{uid: "free", age: 30 * time.Minute, durable: true})
	result, err := tr.FreeLocal(t.Context(), snapshotSize)
	if err != nil {
		t.Fatalf("FreeLocal: %v", err)
	}
	if due := detachDueOf(tr, "free"); !due.Equal(tr.clock.Now()) {
		t.Errorf("free's detach due = %v, want now", due)
	}
	if result.StartedBytes < snapshotSize {
		t.Errorf("FreeLocal result = %+v, want free's detach started", result)
	}
}

// A due detach counts toward the target while an upload of the actor runs,
// since the detach follows once the upload ends.
func TestFreeLocalCountsDueDetachWhileUploading(t *testing.T) {
	tr := newIdleTestTracker(t, newFakeSnapshotStore())
	actors := []localActor{
		{uid: "a", age: 30 * time.Minute},
		{uid: "b", age: 20 * time.Minute},
	}
	for _, actor := range actors {
		addLocalActor(t, tr, actor)
	}
	if _, err := tr.FreeLocal(t.Context(), snapshotSize); err != nil {
		t.Fatalf("FreeLocal: %v", err)
	}
	// Start a's upload as an upload worker would.
	tr.lock("a")
	actor := tr.findLocked("a")
	tr.beginOpLocked(t.Context(), actor, opUpload, *actor.nextUploadTarget())
	tr.unlock("a")
	result, err := tr.FreeLocal(t.Context(), snapshotSize)
	if err != nil {
		t.Fatalf("FreeLocal: %v", err)
	}
	if result.StartedBytes != 0 || detachDueOf(tr, "b").Equal(tr.clock.Now()) {
		t.Errorf("second call result = %+v, b due now = %v, want a's due detach to cover the target", result, detachDueOf(tr, "b").Equal(tr.clock.Now()))
	}
}

// FreeLocal finds an actor whose state is held only in memory, because its
// state file couldn't be saved.
func TestFreeLocalSeesActorsOnlyInMemory(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root writes into a read-only directory")
	}
	tr := newIdleTestTracker(t, newFakeSnapshotStore())
	snapshotDir := filepath.Join(ateletpath.ActorSnapshotPath("a"), "a-s1")
	if err := os.MkdirAll(snapshotDir, 0o700); err != nil {
		t.Fatal(err)
	}
	data := make([]byte, snapshotSize)
	_, _ = rand.Read(data)
	if err := os.WriteFile(filepath.Join(snapshotDir, "data"), data, 0o600); err != nil {
		t.Fatal(err)
	}
	actorDir := ateletpath.ActorPath("a")
	if err := os.MkdirAll(actorDir, 0o700); err != nil {
		t.Fatal(err)
	}
	// A read-only actor directory makes every save of its state file fail.
	if err := os.Chmod(actorDir, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(actorDir, 0o700) })
	snapshot := testRef("a-s1", 1, tr.clock.Now().Add(-30*time.Minute))
	tr.CommitDurable("a", snapshot)
	tr.CommitLocal("a", snapshot)
	if _, err := os.Stat(ateletpath.ActorSnapshotStateFile("a")); !os.IsNotExist(err) {
		t.Fatalf("state file stat = %v, want it missing", err)
	}
	if _, err := tr.FreeLocal(t.Context(), snapshotSize); err != nil {
		t.Fatalf("FreeLocal: %v", err)
	}
	if due := detachDueOf(tr, "a"); !due.Equal(tr.clock.Now()) {
		t.Errorf("detach due = %v, want now", due)
	}
}
