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
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"syscall"

	"go.ate.dev/substrate/cmd/atelet/internal/actordirs"
	"go.ate.dev/substrate/cmd/atelet/internal/ateletpath"
	"go.ate.dev/substrate/internal/atomicfile"
	"go.ate.dev/substrate/internal/nodepath"
	"go.ate.dev/substrate/internal/safefs"
)

// maxStateFileBytes caps what atelet reads of a snapshot state file. The file
// sits where workers can write it, and holds a few snapshot references.
const maxStateFileBytes = 1 << 20

// stateFileName is the snapshot state file's name in the actor's directory,
// and in its snapshot directory where a future release keeps it.
var stateFileName = filepath.Base(ateletpath.ActorSnapshotStateFile(""))

// saveLocked writes what atelet tracks of the actor to its snapshot state
// file. An actor whose directory is gone was terminated on this node, so it is
// not written, and requeueLocked drops its entry as it does once the file is
// written. Best-effort: if writing fails, the entry stays in memory and atelet
// carries on from it, and a restart loses what changed.
func (t *Tracker) saveLocked(a *actorSnapshots) {
	if err := t.writeStateLocked(a); err != nil {
		slog.Warn("Failed to save the actor's snapshot state", slog.String("actorUID", a.actorUID), slog.Any("err", err))
	}
}

// writeStateLocked writes the actor's snapshot state file as saveLocked does,
// and returns the error if writing fails.
func (t *Tracker) writeStateLocked(a *actorSnapshots) error {
	actorDir, err := actordirs.OpenActorDir(a.actorUID)
	if errors.Is(err, os.ErrNotExist) {
		slog.Warn("Dropping the snapshot state of an actor whose directory is gone", slog.String("actorUID", a.actorUID))
		a.unsaved = false
		t.undurableActorsTally.forget(a.actorUID)
		return nil
	}
	// The tally follows the entry, which atelet carries on from even if the
	// write fails.
	t.undurableActorsTally.observe(a)
	if err == nil {
		defer actorDir.Close()
		var data []byte
		data, err = json.Marshal(a.actorSnapshotsRecord)
		if err == nil {
			err = atomicfile.Write(actorDir, stateFileName, data, 0o600)
		}
	}
	a.unsaved = err != nil
	return err
}

// readSnapshotState reads what atelet tracked of the actor from its snapshot
// state file, or returns nil when the file does not exist or cannot be read.
func readSnapshotState(actorUID string) *actorSnapshots {
	actorDir, err := actordirs.OpenActorDir(actorUID)
	var data []byte
	if err == nil {
		data, err = safefs.ReadRegularFile(actorDir, stateFileName, maxStateFileBytes)
		actorDir.Close()
	}
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	var rec actorSnapshotsRecord
	if err == nil {
		err = json.Unmarshal(data, &rec)
	}
	if err != nil {
		slog.Warn("Skipping an unreadable snapshot state file", slog.String("actorUID", actorUID), slog.Any("err", err))
		return nil
	}
	return &actorSnapshots{actorUID: actorUID, actorSnapshotsRecord: rec}
}

// removeSnapshotState deletes the actor's snapshot state file. A missing file
// is not an error.
func removeSnapshotState(actorUID string) error {
	actorDir, err := actordirs.OpenActorDir(actorUID)
	if err == nil {
		err = actorDir.Remove(stateFileName)
		actorDir.Close()
	}
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("while deleting the actor's snapshot state: %w", err)
	}
	return nil
}

// removeDetachedActorState deletes a detached actor's snapshot state file and
// its now-empty directory once its detach report is no longer due.
func removeDetachedActorState(actorUID string) {
	if err := removeSnapshotState(actorUID); err != nil {
		slog.Warn("Failed to remove the detached actor's snapshot state", slog.String("actorUID", actorUID), slog.Any("err", err))
		return
	}
	actors, err := safefs.OpenPath(nodepath.ActorsDir)
	if err == nil {
		err = actors.Remove(actorUID)
		actors.Close()
	}
	if err != nil && !errors.Is(err, os.ErrNotExist) && !errors.Is(err, syscall.ENOTEMPTY) && !errors.Is(err, syscall.EEXIST) {
		slog.Warn("Failed to remove the detached actor's directory", slog.String("actorUID", actorUID), slog.Any("err", err))
	}
}

// savedActorUIDs returns the UIDs of the actors with a snapshot state file on
// this node. A node with no actor directories yet has none. An actor whose
// file cannot be checked is included, so reading the file reports why.
func savedActorUIDs() ([]string, error) {
	actors, err := safefs.OpenPath(nodepath.ActorsDir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("while opening actor directories: %w", err)
	}
	defer actors.Close()
	entries, err := fs.ReadDir(actors.FS(), ".")
	if err != nil {
		return nil, fmt.Errorf("while listing actor directories: %w", err)
	}
	var actorUIDs []string
	for _, entry := range entries {
		if !entry.IsDir() || ateletpath.IsInternalDir(entry.Name()) {
			continue
		}
		if _, err := actors.Lstat(filepath.Join(entry.Name(), stateFileName)); errors.Is(err, os.ErrNotExist) {
			continue
		}
		actorUIDs = append(actorUIDs, entry.Name())
	}
	return actorUIDs, nil
}

// MigrateSnapshotStateFiles moves each actor's snapshot state file from
// ateletpath.NextSnapshotStateFile, where a future release keeps it, to
// ateletpath.ActorSnapshotStateFile. atelet calls it once at startup, before
// it creates the tracker: only one atelet runs on a node, so a file there was
// written before this atelet started, and from then on only
// ActorSnapshotStateFile is used. It syncs each moved file before removing the
// original, so a crash in between leaves two identical copies, which the next
// startup moves again. A file whose actor directory is gone is removed, as
// saveLocked keeps no state for such an actor. The actor's snapshot directory
// is then removed too if that left it empty, since nothing else removes it once
// the actor has detached or is gone.
//
// Workers can write both directories. A symlink or other wrong file type
// where a directory or state file belongs is removed with a warning, and an
// actor whose directory is one is skipped, so a planted entry cannot stop
// atelet from starting.
func MigrateSnapshotStateFiles() error {
	snapshots, err := safefs.OpenPath(nodepath.SnapshotsDir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if errors.Is(err, safefs.ErrRefused) {
		slog.Warn("Removing a snapshots directory that is not a directory", slog.String("path", nodepath.SnapshotsDir), slog.Any("err", err))
		return safefs.RemovePath(nodepath.SnapshotsDir)
	}
	if err != nil {
		return fmt.Errorf("while opening %s: %w", nodepath.SnapshotsDir, err)
	}
	defer snapshots.Close()
	entries, err := fs.ReadDir(snapshots.FS(), ".")
	if err != nil {
		return fmt.Errorf("while listing %s: %w", nodepath.SnapshotsDir, err)
	}
	for _, entry := range entries {
		if !entry.IsDir() || ateletpath.IsInternalDir(entry.Name()) {
			continue
		}
		if err := migrateSnapshotStateFile(snapshots, entry.Name()); err != nil {
			return err
		}
	}
	return nil
}

func migrateSnapshotStateFile(snapshots *os.Root, actorUID string) error {
	from := ateletpath.NextSnapshotStateFile(actorUID)
	snapshotDir, err := safefs.OpenDir(snapshots, actorUID)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if errors.Is(err, safefs.ErrRefused) {
		slog.Warn("Skipping a snapshot directory that is not a directory", slog.String("actorUID", actorUID), slog.Any("err", err))
		return nil
	}
	if err != nil {
		return fmt.Errorf("while opening %s: %w", filepath.Dir(from), err)
	}
	defer snapshotDir.Close()
	data, err := safefs.ReadRegularFile(snapshotDir, stateFileName, maxStateFileBytes)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if errors.Is(err, safefs.ErrRefused) {
		slog.Warn("Removing a snapshot state file that is not a regular file", slog.String("actorUID", actorUID), slog.String("path", from), slog.Any("err", err))
		if err := snapshotDir.RemoveAll(stateFileName); err != nil {
			return fmt.Errorf("while removing %s: %w", from, err)
		}
		return nil
	}
	if err != nil {
		return fmt.Errorf("while reading %s: %w", from, err)
	}
	if actorDir, err := actordirs.OpenActorDir(actorUID); errors.Is(err, os.ErrNotExist) {
		slog.Warn("Removing the snapshot state file of an actor whose directory is gone", slog.String("actorUID", actorUID), slog.String("path", from))
	} else if errors.Is(err, safefs.ErrRefused) {
		slog.Warn("Skipping the snapshot state file of an actor whose directory is not a directory", slog.String("actorUID", actorUID), slog.Any("err", err))
		return nil
	} else if err != nil {
		return fmt.Errorf("while opening the actor directory: %w", err)
	} else {
		to := ateletpath.ActorSnapshotStateFile(actorUID)
		// The rename cannot replace a directory, which only a worker puts
		// there.
		if fi, err := actorDir.Lstat(stateFileName); err == nil && fi.IsDir() {
			slog.Warn("Removing a directory where the actor's snapshot state file belongs", slog.String("actorUID", actorUID), slog.String("path", to))
			if err := actorDir.RemoveAll(stateFileName); err != nil {
				actorDir.Close()
				return fmt.Errorf("while removing %s: %w", to, err)
			}
		}
		err := atomicfile.WriteSync(actorDir, stateFileName, data, 0o600)
		actorDir.Close()
		if err != nil {
			return fmt.Errorf("while writing %s: %w", to, err)
		}
		slog.Info("Moved the actor's snapshot state file", slog.String("actorUID", actorUID), slog.String("from", from), slog.String("to", to))
	}
	if err := snapshotDir.Remove(stateFileName); err != nil {
		return fmt.Errorf("while removing %s: %w", from, err)
	}
	if err := snapshots.Remove(actorUID); err != nil && !errors.Is(err, os.ErrNotExist) && !errors.Is(err, syscall.ENOTEMPTY) && !errors.Is(err, syscall.EEXIST) {
		slog.Warn("Failed to remove the actor's empty snapshot directory", slog.String("actorUID", actorUID), slog.Any("err", err))
	}
	return nil
}
