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
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"slices"

	"go.ate.dev/substrate/cmd/atelet/internal/ateletpath"
	"go.ate.dev/substrate/cmd/atelet/internal/sparsefile"
	"go.ate.dev/substrate/cmd/atelet/internal/trash"
)

// PruneLocalCheckpoints retires every local snapshot of the actor except those
// named in keep through the tracker's trash reaper (or synchronously when none
// is configured). A missing directory is not an error, so retries are safe.
func (t *Tracker) PruneLocalCheckpoints(ctx context.Context, actorUID string, keep ...string) error {
	var r *trash.Reaper
	if t != nil {
		r = t.trash
	}
	return pruneLocalCheckpointDir(ctx, r, actorUID, ateletpath.LocalCheckpointsDir(actorUID), keep...)
}

func pruneLocalCheckpointDir(ctx context.Context, r *trash.Reaper, actorUID, dir string, keep ...string) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("while listing local checkpoints in %s: %w", dir, err)
	}
	// Every entry is attempted: one undeletable snapshot must not strand the
	// others on disk.
	var errs []error
	kept := false
	snapshotsTrash := ateletpath.SnapshotsTrashDir()
	for _, entry := range entries {
		if slices.Contains(keep, entry.Name()) {
			kept = true
			continue
		}
		path := filepath.Join(dir, entry.Name())
		var rmErr error
		if r != nil {
			// A local snapshot directory holds only ~3-6 files (manifest,
			// memory image, tarballs), so measuring allocated bytes here is
			// a few stat calls.
			size, _ := localSnapshotDirSize(path)
			rmErr = r.Retire(ctx, snapshotsTrash, path, trash.RetireOptions{
				ActorUID:       actorUID,
				Category:       trash.CategoryLocalSnapshot,
				EstimatedBytes: size,
			})
		} else {
			rmErr = os.RemoveAll(path)
		}
		if rmErr != nil {
			errs = append(errs, fmt.Errorf("while pruning local checkpoint %s: %w", path, rmErr))
			continue
		}
		slog.InfoContext(ctx, "pruned local checkpoint", slog.String("path", path))
	}
	if len(errs) > 0 {
		return errors.Join(errs...)
	}
	if !kept {
		if err := os.Remove(dir); err != nil && !os.IsNotExist(err) {
			return fmt.Errorf("while removing local checkpoints dir %s: %w", dir, err)
		}
	}
	return nil
}

// removeLocalCheckpoint removes one local snapshot of the actor. A missing
// snapshot is not an error.
func removeLocalCheckpoint(ctx context.Context, r *trash.Reaper, actorUID, name string, nonBlocking bool) error {
	path := ateletpath.LocalSnapshotDir(actorUID, name)
	var err error
	if r != nil {
		size, _ := localSnapshotDirSize(path)
		err = r.Retire(ctx, ateletpath.SnapshotsTrashDir(), path, trash.RetireOptions{
			ActorUID:       actorUID,
			Category:       trash.CategoryLocalSnapshot,
			EstimatedBytes: size,
			NonBlocking:    nonBlocking,
		})
	} else {
		err = os.RemoveAll(path)
	}
	if err != nil {
		return fmt.Errorf("while removing local checkpoint %s: %w", path, err)
	}
	slog.InfoContext(ctx, "removed local checkpoint", slog.String("path", path))
	return nil
}

// localSnapshotSize returns the disk space allocated to the files of one local
// snapshot of the actor, nested ones included. Allocated blocks track the data
// an upload of the snapshot sends, where apparent sizes would count a sparse
// memory image up to the guest RAM ceiling. A missing snapshot, or a file that
// vanishes during the walk, counts nothing. On error it returns what it
// measured so far.
func localSnapshotSize(actorUID, name string) (int64, error) {
	return localSnapshotDirSize(ateletpath.LocalSnapshotDir(actorUID, name))
}

func localSnapshotDirSize(dir string) (int64, error) {
	var size int64
	err := filepath.WalkDir(dir, func(_ string, d fs.DirEntry, err error) error {
		if err == nil && d.Type().IsRegular() {
			var info fs.FileInfo
			if info, err = d.Info(); err == nil {
				size += sparsefile.AllocatedBytes(info)
			}
		}
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		return err
	})
	return size, err
}
