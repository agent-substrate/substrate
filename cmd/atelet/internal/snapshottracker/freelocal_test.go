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

// localActor is a suspended actor for FreeDurableLocal tests.
type localActor struct {
	uid     string
	age     time.Duration // how long before now its checkpoint committed
	durable bool          // its local snapshot is already in object storage
	started bool          // a Run or Restore began after the checkpoint
	// linkedFromCache links the snapshot file from outside the actor, as
	// atelet's caches do, so deleting the actor frees nothing.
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

func TestFreeDurableLocal(t *testing.T) {
	tests := []struct {
		name        string
		uploadDelay time.Duration // testUploadDelay when zero
		actors      []localActor
		target      int64
		wantDetach  []string // the actors whose detach FreeDurableLocal makes due now
	}{
		{
			// The UIDs sort in a different order than the checkpoints.
			name: "oldest checkpoint first, stopping once the target is covered",
			actors: []localActor{
				{uid: "a", age: 20 * time.Minute, durable: true},
				{uid: "b", age: 10 * time.Minute, durable: true},
				{uid: "c", age: 30 * time.Minute, durable: true},
			},
			target:     snapshotSize + snapshotSize/2,
			wantDetach: []string{"a", "c"},
		},
		{
			name: "an undurable snapshot is left alone, even when the target isn't covered",
			actors: []localActor{
				{uid: "a", age: 30 * time.Minute},
				{uid: "b", age: 20 * time.Minute, durable: true},
			},
			target:     snapshotSize + snapshotSize/2,
			wantDetach: []string{"b"},
		},
		{
			// testUploadDelay is an hour, so the minimum age doesn't follow it.
			name: "a snapshot younger than the minimum age is left out",
			actors: []localActor{
				{uid: "a", age: earlyDetachMinAge + time.Second, durable: true},
				{uid: "b", age: earlyDetachMinAge - time.Second, durable: true},
			},
			target:     10 * snapshotSize,
			wantDetach: []string{"a"},
		},
		{
			name:        "a very short upload delay, as e2e sets, still keeps the minimum age",
			uploadDelay: 2 * time.Second,
			actors: []localActor{
				{uid: "a", age: earlyDetachMinAge + time.Second, durable: true},
				{uid: "b", age: 30 * time.Second, durable: true},
			},
			target:     10 * snapshotSize,
			wantDetach: []string{"a"},
		},
		{
			name:   "an actor whose files are links a cache holds is left out",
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
			if tc.uploadDelay != 0 {
				tr.uploadDelay = tc.uploadDelay
			}
			for _, actor := range tc.actors {
				addLocalActor(t, tr, actor)
			}
			detachingBytes, err := tr.FreeDurableLocal(t.Context(), tc.target)
			if err != nil {
				t.Fatalf("FreeDurableLocal: %v", err)
			}
			if dueNow := detachesDueNow(tr, tc.actors); !slices.Equal(dueNow, tc.wantDetach) {
				t.Errorf("detaches due now = %v, want %v", dueNow, tc.wantDetach)
			}
			// Each actor holds a snapshotSize file, plus its directories.
			detaching := int64(len(tc.wantDetach))
			if detachingBytes < detaching*snapshotSize || detachingBytes >= (detaching+1)*snapshotSize {
				t.Errorf("FreeDurableLocal = %d bytes, want the size of %d actors", detachingBytes, detaching)
			}
		})
	}
}

// Detaches FreeDurableLocal already made due count toward the target, so
// repeated calls before a detach worker runs don't detach more actors.
func TestFreeDurableLocalCountsDueDetaches(t *testing.T) {
	tr := newIdleTestTracker(t, newFakeSnapshotStore())
	actors := []localActor{
		{uid: "a", age: 30 * time.Minute, durable: true},
		{uid: "b", age: 20 * time.Minute, durable: true},
		{uid: "c", age: 10 * time.Minute, durable: true},
	}
	for _, actor := range actors {
		addLocalActor(t, tr, actor)
	}
	var detachingBytes int64
	for range 3 {
		var err error
		if detachingBytes, err = tr.FreeDurableLocal(t.Context(), snapshotSize); err != nil {
			t.Fatalf("FreeDurableLocal: %v", err)
		}
	}
	if dueNow, want := detachesDueNow(tr, actors), []string{"a"}; !slices.Equal(dueNow, want) {
		t.Errorf("detaches due now after three calls = %v, want %v", dueNow, want)
	}
	if detachingBytes < snapshotSize {
		t.Errorf("last call = %d bytes, want a's detach counted", detachingBytes)
	}
}

// An actor whose detach came due after durableLocalActors looked at it counts
// as detaching, so FreeDurableLocal doesn't detach another actor in its place.
func TestDetachEarlyCountsADetachThatCameDue(t *testing.T) {
	tr := newIdleTestTracker(t, newFakeSnapshotStore())
	addLocalActor(t, tr, localActor{uid: "a", age: 30 * time.Minute, durable: true})
	// Its detach delay passes, as between the scan and detachEarly.
	tr.clock.(*clocktesting.FakeClock).Step(testDetachDelay)
	detaching, started, err := tr.detachEarly(t.Context(), "a")
	if err != nil {
		t.Fatal(err)
	}
	if !detaching || started {
		t.Errorf("detachEarly = detaching %v, started %v, want detaching but not started", detaching, started)
	}
}

// FreeDurableLocal saves the earlier detach, so an atelet restart keeps it,
// and a detach worker then deletes the snapshot without uploading it.
func TestFreeDurableLocalDetachSurvivesRestartAndRuns(t *testing.T) {
	store := newFakeSnapshotStore()
	tr := newIdleTestTracker(t, store)
	addLocalActor(t, tr, localActor{uid: "a", age: 30 * time.Minute, durable: true})
	if _, err := tr.FreeDurableLocal(t.Context(), snapshotSize); err != nil {
		t.Fatalf("FreeDurableLocal: %v", err)
	}
	if due := detachDueOf(newTracker(t), "a"); !due.Equal(tr.clock.Now()) {
		t.Errorf("detachDue read back from the state file = %v, want now", due)
	}
	processNext(t, tr, opDetach)
	if got := tr.State("a").GetLatestLocal(); got != nil {
		t.Errorf("latest_local after the detach worker ran = %v, want unset", got)
	}
	if got := store.uploads(); len(got) != 0 {
		t.Errorf("uploads = %v, want none", got)
	}
}

// A Run or Restore that begins after FreeDurableLocal cancels the early
// detach, as it does a timed one.
func TestFreeDurableLocalDetachCanceledByStart(t *testing.T) {
	tr := newIdleTestTracker(t, newFakeSnapshotStore())
	addLocalActor(t, tr, localActor{uid: "a", age: 30 * time.Minute, durable: true})
	if _, err := tr.FreeDurableLocal(t.Context(), snapshotSize); err != nil {
		t.Fatalf("FreeDurableLocal: %v", err)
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
func TestFreeDurableLocalDetachSurvivesFailedSave(t *testing.T) {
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
	if _, err := tr.FreeDurableLocal(t.Context(), snapshotSize); err != nil {
		t.Fatalf("FreeDurableLocal: %v", err)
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
			fileBytes, err := localActorBytes(mustSnapshotsDirDevice(t), "a")
			if err != nil {
				t.Fatal(err)
			}
			tc.link(t, snapshotFile)
			gotBytes, err := localActorBytes(mustSnapshotsDirDevice(t), "a")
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

// Files under the actor's volume mount points don't count, since a detach
// never deletes them, even when the volume is on the snapshots filesystem.
func TestLocalActorBytesSkipsVolumes(t *testing.T) {
	tr := newIdleTestTracker(t, newFakeSnapshotStore())
	addLocalActor(t, tr, localActor{uid: "a", age: 30 * time.Minute, durable: true})
	beforeBytes, err := localActorBytes(mustSnapshotsDirDevice(t), "a")
	if err != nil {
		t.Fatal(err)
	}
	volumeDir := filepath.Join(ateletpath.ExternalVolumeMountsDir("a"), "data-volume")
	if err := os.MkdirAll(volumeDir, 0o700); err != nil {
		t.Fatal(err)
	}
	data := make([]byte, snapshotSize)
	_, _ = rand.Read(data)
	if err := os.WriteFile(filepath.Join(volumeDir, "data"), data, 0o600); err != nil {
		t.Fatal(err)
	}
	afterBytes, err := localActorBytes(mustSnapshotsDirDevice(t), "a")
	if err != nil {
		t.Fatal(err)
	}
	if afterBytes != beforeBytes {
		t.Errorf("localActorBytes with a file in a volume = %d, want %d as without it", afterBytes, beforeBytes)
	}
}

// mustSnapshotsDirDevice returns the snapshots filesystem's device.
func mustSnapshotsDirDevice(t *testing.T) uint64 {
	t.Helper()
	device, err := snapshotsDirDevice()
	if err != nil {
		t.Fatal(err)
	}
	return device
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

// An undurable actor's due detach doesn't count toward the target, since it
// waits on an upload, so durable actors are still freed.
func TestFreeDurableLocalSkipsUndurableDueDetach(t *testing.T) {
	tr := newIdleTestTracker(t, newFakeSnapshotStore())
	addLocalActor(t, tr, localActor{uid: "undurable", age: 30 * time.Minute})
	// Past its detach delay, so its detach is due.
	tr.clock.(*clocktesting.FakeClock).Step(testDetachDelay + time.Hour)
	addLocalActor(t, tr, localActor{uid: "durable", age: 30 * time.Minute, durable: true})
	if _, err := tr.FreeDurableLocal(t.Context(), snapshotSize); err != nil {
		t.Fatalf("FreeDurableLocal: %v", err)
	}
	if due := detachDueOf(tr, "durable"); !due.Equal(tr.clock.Now()) {
		t.Errorf("durable's detach due = %v, want now", due)
	}
}

// A detach held back by a failure doesn't count toward the target until its
// retry, so other actors are still freed.
func TestFreeDurableLocalSkipsBackedOffDetach(t *testing.T) {
	tr := newIdleTestTracker(t, newFakeSnapshotStore())
	actors := []localActor{
		{uid: "a", age: 30 * time.Minute, durable: true},
		{uid: "b", age: 20 * time.Minute, durable: true},
	}
	for _, actor := range actors {
		addLocalActor(t, tr, actor)
	}
	if _, err := tr.FreeDurableLocal(t.Context(), snapshotSize); err != nil {
		t.Fatalf("FreeDurableLocal: %v", err)
	}
	// Hold a's detach back, as a detach worker does when deleting its files
	// fails.
	tr.lock("a")
	actor := tr.findLocked("a")
	tr.addLocked(actor)
	actor.DetachAt = later(actor.DetachAt, tr.backOffLocked(actor))
	tr.saveLocked(actor)
	tr.requeueLocked(actor)
	tr.unlock("a")
	if _, err := tr.FreeDurableLocal(t.Context(), snapshotSize); err != nil {
		t.Fatalf("FreeDurableLocal: %v", err)
	}
	if due := detachDueOf(tr, "b"); !due.Equal(tr.clock.Now()) {
		t.Errorf("b's detach due = %v, want now", due)
	}
}

// A detach that's running, such as one a DetachActor call started, counts
// toward the target though its DetachAt is still in the future, so
// FreeDurableLocal doesn't detach another actor in its place.
func TestFreeDurableLocalCountsRunningDetach(t *testing.T) {
	tr := newIdleTestTracker(t, newFakeSnapshotStore())
	for _, actor := range []localActor{
		{uid: "a", age: 30 * time.Minute, durable: true},
		{uid: "b", age: 20 * time.Minute, durable: true},
	} {
		addLocalActor(t, tr, actor)
	}
	tr.lock("a")
	actor := tr.findLocked("a")
	target, _, err := actor.detachTarget()
	if err != nil {
		t.Fatal(err)
	}
	_, op := tr.beginOpLocked(t.Context(), actor, opDetach, target)
	tr.unlock("a")
	t.Cleanup(func() {
		tr.lock("a")
		tr.endOpLocked("a", op)
		tr.unlock("a")
		close(op.done)
	})
	detachingBytes, err := tr.FreeDurableLocal(t.Context(), snapshotSize)
	if err != nil {
		t.Fatalf("FreeDurableLocal: %v", err)
	}
	if detachingBytes < snapshotSize {
		t.Errorf("FreeDurableLocal = %d bytes, want a's running detach counted", detachingBytes)
	}
	if due := detachDueOf(tr, "b"); due.Equal(tr.clock.Now()) {
		t.Errorf("b's detach due now, want it left for its timer")
	}
}

// An actor that a Checkpoint or PromoteSnapshot holds is left alone.
func TestFreeDurableLocalSkipsHeldActor(t *testing.T) {
	tr := newIdleTestTracker(t, newFakeSnapshotStore())
	actors := []localActor{
		{uid: "a", age: 30 * time.Minute, durable: true},
		{uid: "b", age: 20 * time.Minute, durable: true},
	}
	for _, actor := range actors {
		addLocalActor(t, tr, actor)
	}
	tr.lock("a")
	endHold := tr.holdLocked("a", tr.findLocked("a"), holdCheckpoint)
	tr.unlock("a")
	t.Cleanup(endHold)
	if _, err := tr.FreeDurableLocal(t.Context(), 10*snapshotSize); err != nil {
		t.Fatalf("FreeDurableLocal: %v", err)
	}
	if dueNow, want := detachesDueNow(tr, actors), []string{"b"}; !slices.Equal(dueNow, want) {
		t.Errorf("detaches due now = %v, want %v", dueNow, want)
	}
}

// FreeDurableLocal finds an actor whose state is held only in memory, because
// its state file couldn't be saved.
func TestFreeDurableLocalSeesActorsOnlyInMemory(t *testing.T) {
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
	if _, err := tr.FreeDurableLocal(t.Context(), snapshotSize); err != nil {
		t.Fatalf("FreeDurableLocal: %v", err)
	}
	if due := detachDueOf(tr, "a"); !due.Equal(tr.clock.Now()) {
		t.Errorf("detach due = %v, want now", due)
	}
}
