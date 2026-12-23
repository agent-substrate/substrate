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
	"context"
	"errors"
	"io/fs"
	"log/slog"
	"maps"
	"path/filepath"
	"slices"
	"syscall"
	"time"

	"go.ate.dev/substrate/cmd/atelet/internal/ateletpath"
	"go.ate.dev/substrate/cmd/atelet/internal/sparsefile"
	"go.ate.dev/substrate/internal/nodepath"
)

const (
	// A durable snapshot is kept from an early detach for the upload delay
	// after its checkpoint, so a quick suspend and resume stays local. The
	// floor keeps that true with a very short upload delay. The cap keeps a
	// long one from holding snapshots back.
	earlyDetachMinAgeFloor = time.Minute
	earlyDetachMinAgeCap   = 5 * time.Minute

	// freeLocalMinBytes is the least an early detach must free. Detaching an
	// actor whose files are nearly all links into the snapshot cache would
	// cost its local resume and free almost nothing.
	freeLocalMinBytes = 1 << 20
)

// FreeDurableLocal frees up to targetBytes of durable local snapshots. It
// brings forward the detach of suspended actors whose latest snapshot is
// already in object storage, oldest checkpoint first.
//
// It returns the size of the durable local snapshots on their way out. That
// includes the detaches it made due and the durable ones already due or
// running. Those count first, so repeated calls don't detach more than the
// target needs. It stops counting once the target is covered.
//
// A snapshot that isn't durable yet is left to its upload and the detach
// delay. An early detach never waits on an upload, so neither does a resume
// behind it. A snapshot younger than its minimum age (see
// minAgeForEarlyDetach) is left alone too. The detach workers run each detach
// as they do once the detach delay passes. A tracker without a store frees
// nothing.
func (t *Tracker) FreeDurableLocal(ctx context.Context, targetBytes int64) (int64, error) {
	if t.store == nil || targetBytes <= 0 {
		return 0, nil
	}
	detachingActorUIDs, candidateActorUIDs, err := t.durableLocalActors(ctx)
	if err != nil {
		return 0, err
	}
	var detachingBytes int64
	for _, actorUID := range detachingActorUIDs {
		if detachingBytes >= targetBytes {
			return detachingBytes, nil
		}
		detachingBytes += t.actorLocalBytes(ctx, actorUID)
	}
	for _, actorUID := range candidateActorUIDs {
		if detachingBytes >= targetBytes {
			break
		}
		// Sized outside the actor's lock, since it walks the actor's files.
		localBytes := t.actorLocalBytes(ctx, actorUID)
		if localBytes < freeLocalMinBytes {
			continue
		}
		detaching, started, err := t.detachEarly(ctx, actorUID)
		if err != nil {
			return detachingBytes, err
		}
		if started {
			slog.InfoContext(ctx, "Detaching a durable local snapshot early to free disk",
				slog.String("actorUID", actorUID), slog.Int64("bytes", localBytes))
		}
		if detaching {
			detachingBytes += localBytes
		}
	}
	return detachingBytes, nil
}

// durableLocalActors returns the actors whose durable local snapshot's detach
// is running or due, and, oldest checkpoint first, the suspended actors whose
// detach FreeDurableLocal can bring forward.
func (t *Tracker) durableLocalActors(ctx context.Context) (detachingActorUIDs, candidateActorUIDs []string, err error) {
	actorUIDs, err := t.actorsWithState()
	if err != nil {
		return nil, nil, err
	}
	type candidate struct {
		actorUID  string
		committed time.Time
	}
	var candidates []candidate
	for _, actorUID := range actorUIDs {
		state, committed, err := t.durableLocalState(ctx, actorUID)
		if err != nil {
			return nil, nil, err
		}
		switch state {
		case durableLocalDetaching:
			detachingActorUIDs = append(detachingActorUIDs, actorUID)
		case durableLocalCandidate:
			candidates = append(candidates, candidate{actorUID: actorUID, committed: committed})
		}
	}
	slices.SortFunc(candidates, func(left, right candidate) int {
		return left.committed.Compare(right.committed)
	})
	for _, entry := range candidates {
		candidateActorUIDs = append(candidateActorUIDs, entry.actorUID)
	}
	return detachingActorUIDs, candidateActorUIDs, nil
}

// durableLocalStateKind is where an actor stands for FreeDurableLocal.
type durableLocalStateKind int

const (
	durableLocalNone durableLocalStateKind = iota
	durableLocalDetaching
	durableLocalCandidate
)

// durableLocalState returns where the actor stands for FreeDurableLocal, and
// its latest local snapshot's commit time when it's a candidate. It holds the
// actor's lock only inside, so a panic can't leave the actor locked.
func (t *Tracker) durableLocalState(ctx context.Context, actorUID string) (durableLocalStateKind, time.Time, error) {
	if !t.locks.Lock(ctx, actorUID) {
		return durableLocalNone, time.Time{}, ctx.Err()
	}
	defer t.unlock(actorUID)
	actor := t.findLocked(actorUID)
	switch {
	case actor == nil:
		return durableLocalNone, time.Time{}, nil
	case t.detachingLocked(actor):
		return durableLocalDetaching, time.Time{}, nil
	case t.earlyDetachableLocked(actor):
		return durableLocalCandidate, actor.LatestLocal.CommitTime, nil
	}
	return durableLocalNone, time.Time{}, nil
}

// actorsWithState returns the actors with a snapshot state file, and those
// held only in memory, such as one whose state file failed to save on a full
// disk.
func (t *Tracker) actorsWithState() ([]string, error) {
	savedUIDs, err := savedActorUIDs()
	if err != nil {
		return nil, err
	}
	t.mu.Lock()
	inMemoryUIDs := slices.Collect(maps.Keys(t.actors))
	t.mu.Unlock()
	actorUIDs := append(savedUIDs, inMemoryUIDs...)
	slices.Sort(actorUIDs)
	return slices.Compact(actorUIDs), nil
}

// detachEarly makes the actor's detach due now, if FreeDurableLocal can still
// bring it forward. It reports whether the actor's durable local snapshot is
// now on its way out, and whether this call is what made its detach due. The
// actor's state can change after durableLocalActors looked at it. Its timer
// may have passed or a worker may have started its detach, and then it counts
// without being started again.
func (t *Tracker) detachEarly(ctx context.Context, actorUID string) (detaching, started bool, err error) {
	if !t.locks.Lock(ctx, actorUID) {
		return false, false, ctx.Err()
	}
	defer t.unlock(actorUID)
	actor := t.findLocked(actorUID)
	if actor == nil {
		return false, false, nil
	}
	if t.detachingLocked(actor) {
		return true, false, nil
	}
	if !t.earlyDetachableLocked(actor) {
		return false, false, nil
	}
	// Keep the entry in memory, so the earlier detach stands even if saving
	// it fails.
	t.addLocked(actor)
	actor.DetachAt = t.clock.Now()
	t.saveLocked(actor)
	t.requeueLocked(actor)
	return true, true, nil
}

// minAgeForEarlyDetach is how old a snapshot must be before FreeDurableLocal
// brings its detach forward. That's the upload delay, kept between
// earlyDetachMinAgeFloor and earlyDetachMinAgeCap.
func (t *Tracker) minAgeForEarlyDetach() time.Duration {
	return min(max(t.uploadDelay, earlyDetachMinAgeFloor), earlyDetachMinAgeCap)
}

// earlyDetachableLocked reports whether FreeDurableLocal can bring the actor's
// detach forward. The actor is suspended with a detach scheduled for later,
// its snapshot is durable and past minAgeForEarlyDetach, and nothing runs on
// it or holds its background work back.
func (t *Tracker) earlyDetachableLocked(actor *actorSnapshots) bool {
	now := t.clock.Now()
	if !actor.detachScheduled() || !actor.DetachAt.After(now) {
		return false
	}
	if actor.op != nil || actor.hold != holdNone || actor.retryAt.After(now) {
		return false
	}
	if now.Sub(actor.LatestLocal.CommitTime) < t.minAgeForEarlyDetach() {
		return false
	}
	return isDurable(actor)
}

// detachingLocked reports whether the actor's durable local snapshot is on its
// way out, because its detach is running or due. It counts a due detach
// whatever else runs on the actor, since the detach follows once that ends. A
// detach held back by a failure isn't due until its retry.
func (t *Tracker) detachingLocked(actor *actorSnapshots) bool {
	due, ok := actor.detachDue()
	if !ok || !isDurable(actor) {
		return false
	}
	if actor.op != nil && actor.op.kind == opDetach {
		return true
	}
	return !due.After(t.clock.Now())
}

// isDurable reports whether the actor's latest local snapshot is already in
// object storage, so detaching it only deletes local files.
func isDurable(actor *actorSnapshots) bool {
	_, alreadyDurable, err := actor.detachTarget()
	return err == nil && alreadyDurable
}

// actorLocalBytes returns what deleting the actor's files on this node would
// free on the snapshots filesystem, as localActorBytes counts it. It logs a
// warning, and returns what it counted, if part of the files can't be read.
func (t *Tracker) actorLocalBytes(ctx context.Context, actorUID string) int64 {
	localBytes, err := localActorBytes(actorUID)
	if err != nil {
		slog.WarnContext(ctx, "Failed to size some of an actor's local files",
			slog.String("actorUID", actorUID), slog.Any("err", err))
	}
	return localBytes
}

// localActorBytes returns the bytes deleting the actor's directory and its
// local snapshots would free on the snapshots filesystem, the one
// FreeDurableLocal's target is measured on.
//
// It counts allocated blocks of files on that filesystem only. It doesn't walk
// into another filesystem mounted inside the actor's directories, nor into
// the actor's volume mount points, whose contents a detach never deletes. A
// file with several links counts once all of its links are inside those trees. A
// file also linked from elsewhere, such as a restored file linked from the
// snapshot cache, doesn't count, since deleting the actor's links frees
// nothing. Files that vanish during the walk count as nothing. Other errors
// are returned with what was counted.
func localActorBytes(actorUID string) (int64, error) {
	var snapshotsDirStat syscall.Stat_t
	if err := syscall.Stat(nodepath.SnapshotsDir, &snapshotsDirStat); err != nil {
		return 0, err
	}
	snapshotsDevice := uint64(snapshotsDirStat.Dev) //nolint:unconvert // Dev is int32 on darwin
	type inodeKey struct {
		device, inode uint64
	}
	linksSeen := map[inodeKey]uint64{}
	volumesDir := ateletpath.ExternalVolumeMountsDir(actorUID)
	var totalBytes int64
	var errs []error
	for _, root := range []string{ateletpath.ActorPath(actorUID), ateletpath.ActorSnapshotPath(actorUID)} {
		_ = filepath.WalkDir(root, func(path string, entry fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				if !errors.Is(walkErr, fs.ErrNotExist) {
					errs = append(errs, walkErr)
				}
				return nil
			}
			if path == volumesDir {
				// A volume still mounted after a failed unmount, even one
				// from this filesystem. The detach leaves its contents.
				return fs.SkipDir
			}
			info, err := entry.Info()
			if err != nil {
				if !errors.Is(err, fs.ErrNotExist) {
					errs = append(errs, err)
				}
				return nil
			}
			fileStat, ok := info.Sys().(*syscall.Stat_t)
			if !ok {
				return nil
			}
			device := uint64(fileStat.Dev) //nolint:unconvert // Dev is int32 on darwin
			if device != snapshotsDevice {
				// Another filesystem, such as a volume left mounted in the
				// actor's directory. Deleting the actor frees nothing there.
				if entry.IsDir() {
					return fs.SkipDir
				}
				return nil
			}
			fileBytes := sparsefile.AllocatedBytes(info)
			linkCount := uint64(fileStat.Nlink) //nolint:unconvert // Nlink is uint16 on darwin
			if entry.IsDir() || linkCount <= 1 {
				totalBytes += fileBytes
				return nil
			}
			key := inodeKey{device: device, inode: fileStat.Ino}
			linksSeen[key]++
			if linksSeen[key] == linkCount {
				totalBytes += fileBytes
			}
			return nil
		})
	}
	return totalBytes, errors.Join(errs...)
}
