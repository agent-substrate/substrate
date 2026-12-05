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
	// freeLocalMaxMinAge caps how long a snapshot is kept from an early detach
	// after its checkpoint. A snapshot younger than the upload delay is kept,
	// so a quick suspend and resume stays local, but never for longer than
	// this, so a high upload delay can't stop FreeLocal from freeing the disk.
	freeLocalMaxMinAge = 5 * time.Minute

	// freeLocalMinBytes is the least an early detach must free. Detaching an
	// actor whose files are nearly all links into the snapshot cache would
	// cost its local resume and free almost nothing.
	freeLocalMinBytes = 1 << 20
)

// FreeLocalResult is what FreeLocal counted toward its target.
type FreeLocalResult struct {
	// DetachingBytes is the size of the local snapshots on their way out.
	// That's the detaches this call made due, and the ones that were due or
	// running already.
	DetachingBytes int64
	// StartedBytes is the part of DetachingBytes this call made due. It is
	// zero when every actor it could detach was detaching already.
	StartedBytes int64
}

// FreeLocal frees up to targetBytes of local snapshots by bringing forward the
// detach of suspended actors, and returns what it counted toward the target.
// Detaches already due or running count first, so repeated calls don't detach
// more than the target needs.
//
// It picks actors whose snapshot is durable already first, since their detach
// frees the disk at once, then the others, oldest checkpoint first within
// each. A snapshot younger than its minimum age (see minAgeForEarlyDetach) is
// left alone.
//
// The detach workers then run each detach as they do once the detach delay
// passes. A detach of a snapshot that isn't durable yet uploads it first, so
// nothing is lost. A tracker without a store frees nothing.
func (t *Tracker) FreeLocal(ctx context.Context, targetBytes int64) (FreeLocalResult, error) {
	var result FreeLocalResult
	if t.store == nil || targetBytes <= 0 {
		return result, nil
	}
	detachingActorUIDs, candidateActorUIDs, err := t.suspendedActors(ctx)
	if err != nil {
		return result, err
	}
	for _, actorUID := range detachingActorUIDs {
		result.DetachingBytes += t.actorLocalBytes(ctx, actorUID)
	}
	for _, actorUID := range candidateActorUIDs {
		if result.DetachingBytes >= targetBytes {
			break
		}
		// Sized outside the actor's lock, since it walks the actor's files.
		localBytes := t.actorLocalBytes(ctx, actorUID)
		if localBytes < freeLocalMinBytes {
			continue
		}
		detached, err := t.detachEarly(ctx, actorUID)
		if err != nil {
			return result, err
		}
		if detached {
			slog.InfoContext(ctx, "Detaching a local snapshot early to free disk",
				slog.String("actorUID", actorUID), slog.Int64("bytes", localBytes))
			result.DetachingBytes += localBytes
			result.StartedBytes += localBytes
		}
	}
	return result, nil
}

// suspendedActors returns the actors whose detach is running or due, and the
// suspended actors whose detach FreeLocal can bring forward, durable snapshots
// first and oldest checkpoint first within each.
func (t *Tracker) suspendedActors(ctx context.Context) (detachingActorUIDs, candidateActorUIDs []string, err error) {
	actorUIDs, err := t.actorsWithState()
	if err != nil {
		return nil, nil, err
	}
	type candidate struct {
		actorUID  string
		isDurable bool
		committed time.Time
	}
	var candidates []candidate
	for _, actorUID := range actorUIDs {
		if !t.locks.Lock(ctx, actorUID) {
			return nil, nil, ctx.Err()
		}
		actor := t.findLocked(actorUID)
		switch {
		case actor == nil:
		case t.detachingLocked(actor):
			detachingActorUIDs = append(detachingActorUIDs, actorUID)
		case t.earlyDetachableLocked(actor):
			_, isDurable, _ := actor.detachTarget()
			candidates = append(candidates, candidate{actorUID: actorUID, isDurable: isDurable, committed: actor.LatestLocal.CommitTime})
		}
		t.unlock(actorUID)
	}
	slices.SortFunc(candidates, func(left, right candidate) int {
		if left.isDurable != right.isDurable {
			if left.isDurable {
				return -1
			}
			return 1
		}
		return left.committed.Compare(right.committed)
	})
	for _, entry := range candidates {
		candidateActorUIDs = append(candidateActorUIDs, entry.actorUID)
	}
	return detachingActorUIDs, candidateActorUIDs, nil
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

// detachEarly makes the actor's detach due now, if FreeLocal can still bring
// it forward, and reports whether it did.
func (t *Tracker) detachEarly(ctx context.Context, actorUID string) (bool, error) {
	if !t.locks.Lock(ctx, actorUID) {
		return false, ctx.Err()
	}
	defer t.unlock(actorUID)
	actor := t.findLocked(actorUID)
	if actor == nil || !t.earlyDetachableLocked(actor) {
		return false, nil
	}
	// Keep the entry in memory, so the earlier detach stands even if saving
	// it fails.
	t.addLocked(actor)
	actor.DetachAt = t.clock.Now()
	t.saveLocked(actor)
	t.requeueLocked(actor)
	return true, nil
}

// minAgeForEarlyDetach is how old a snapshot must be before FreeLocal brings
// its detach forward. That's the upload delay, capped at freeLocalMaxMinAge.
func (t *Tracker) minAgeForEarlyDetach() time.Duration {
	return min(t.uploadDelay, freeLocalMaxMinAge)
}

// earlyDetachableLocked reports whether FreeLocal can bring the actor's detach
// forward. The actor is suspended with a detach scheduled for later that can
// run, nothing runs on it, and its snapshot is past minAgeForEarlyDetach.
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
	return canDetach(actor)
}

// detachingLocked reports whether the actor's local snapshot is on its way
// out, because its detach is running or due. It counts a due detach whatever
// else runs on the actor, since the detach follows once that ends.
func (t *Tracker) detachingLocked(actor *actorSnapshots) bool {
	if !actor.detachScheduled() || !canDetach(actor) {
		return false
	}
	if actor.op != nil && actor.op.kind == opDetach {
		return true
	}
	return !actor.DetachAt.After(t.clock.Now())
}

// canDetach reports whether a detach of the actor could run. It can't when
// its snapshot can't be made durable, as detachDue checks.
func canDetach(actor *actorSnapshots) bool {
	_, _, err := actor.detachTarget()
	return err == nil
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
// local snapshots would free on the snapshots filesystem, the one FreeLocal's
// target is measured on.
//
// It counts allocated blocks of files on that filesystem only, and doesn't
// walk into another filesystem mounted inside the actor's directories. A file
// with several links counts once all of its links are inside those trees. A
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
