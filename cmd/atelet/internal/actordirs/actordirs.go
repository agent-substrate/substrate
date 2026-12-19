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

// Package actordirs manages each actor's on-node directory tree.
package actordirs

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"

	"go.ate.dev/substrate/cmd/atelet/internal/ateletpath"
	"go.ate.dev/substrate/cmd/atelet/internal/sparsefile"
	"go.ate.dev/substrate/cmd/atelet/internal/trash"
	"go.ate.dev/substrate/internal/imagecache"
	"go.ate.dev/substrate/internal/nodepath"
	"go.ate.dev/substrate/internal/safefs"
)

// OpenActorDir opens the actor's directory under nodepath.ActorsDir. Workers
// can write there, so it fails if that directory or the actor's is a symlink.
func OpenActorDir(actorUID string) (*os.Root, error) {
	return safefs.OpenPath(nodepath.ActorsDir, actorUID)
}

// CreateActorDir is OpenActorDir, creating the actor's directory as 0o700
// first if it is missing.
func CreateActorDir(actorUID string) (*os.Root, error) {
	return safefs.CreatePath(nodepath.ActorsDir, 0o700, actorUID)
}

// Manager resets and removes per-actor directories, retiring them through
// trash when configured or removing them synchronously when nil. A nil Manager
// is safe to use and removes directories synchronously.
type Manager struct {
	trash *trash.Reaper
}

// New returns a Manager that retires directories through r, or removes them
// synchronously when r is nil.
func New(r *trash.Reaper) *Manager {
	return &Manager{trash: r}
}

// ResetDir empties dir with remove and recreates it with mode. what names the
// directory in errors.
func ResetDir(what, dir string, remove func(string) error, mode os.FileMode) error {
	if err := remove(dir); err != nil {
		return fmt.Errorf("while deleting %s: %w", what, err)
	}
	if err := os.MkdirAll(dir, mode); err != nil {
		return fmt.Errorf("while creating %s: %w", what, err)
	}
	return nil
}

func (m *Manager) resetDir(ctx context.Context, actorUID, what, trashDir, dir string, mode os.FileMode) error {
	var r *trash.Reaper
	if m != nil {
		r = m.trash
	}
	return ResetDir(what, dir, func(p string) error {
		return r.Retire(ctx, trashDir, p, trash.RetireOptions{
			ActorUID: actorUID,
			Category: trash.CategoryActorDir,
		})
	}, mode)
}

// removeEmptyVolumeDirs removes each empty mountpoint directory under the
// actor's external volumes directory, refusing to delete through a populated
// directory in case an unmount failed.
func removeEmptyVolumeDirs(actorUID string) error {
	volumesDir := ateletpath.ExternalVolumeMountsDir(actorUID)
	entries, err := os.ReadDir(volumesDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("while reading volumes dir: %w", err)
	}
	for _, entry := range entries {
		volPath := filepath.Join(volumesDir, entry.Name())
		if err := os.Remove(volPath); err != nil && !os.IsNotExist(err) {
			return fmt.Errorf("while removing volume dir: %w", err)
		}
	}
	return nil
}

// ResetActorDirs empties the actor's directories and leaves them in place for
// its next activation. Use RemoveActorDirs when the actor will not come back.
func (m *Manager) ResetActorDirs(ctx context.Context, actorUID string) error {
	if err := m.ResetActorDirsKeepingVolumes(ctx, actorUID); err != nil {
		return err
	}
	// Do not call RemoveAll on volume directories in case the unmount failed.
	// We do not want to delete mount content.
	return removeEmptyVolumeDirs(actorUID)
}

// ResetActorDirsKeepingVolumes is ResetActorDirs for Run and Restore, which
// leave the external volume mount points alone: a failed earlier attempt can
// leave a volume published there, and publishing it again is a no-op.
func (m *Manager) ResetActorDirsKeepingVolumes(ctx context.Context, actorUID string) error {
	// Explicitly leave runsc logs dir untouched.
	actorsTrash := ateletpath.ActorsTrashDir()
	snapshotsTrash := ateletpath.SnapshotsTrashDir()

	if err := m.resetDir(ctx, actorUID, "bundle dir", actorsTrash, ateletpath.OCIBundleDir(actorUID), 0o700); err != nil {
		return err
	}
	if err := m.resetDir(ctx, actorUID, "checkpoint-state dir", snapshotsTrash, ateletpath.CheckpointStateDir(actorUID), 0o700); err != nil {
		return err
	}
	if err := m.resetDir(ctx, actorUID, "restore-state dir", snapshotsTrash, ateletpath.RestoreStateDir(actorUID), 0o700); err != nil {
		return err
	}
	if err := m.resetDir(ctx, actorUID, "durable-dir volumes mount dir", actorsTrash, ateletpath.DurableDirVolumeMountsDir(actorUID), 0o755); err != nil {
		return err
	}
	// World-readable (0o755): bind-mounted read-only into the actor, whose
	// workload reads it through the gofer.
	if err := m.resetDir(ctx, actorUID, "system-info volume roots dir", actorsTrash, ateletpath.SystemInfoVolumeRootsDir(actorUID), 0o755); err != nil {
		return err
	}
	if err := os.MkdirAll(ateletpath.ExternalVolumeMountsDir(actorUID), 0o755); err != nil {
		return fmt.Errorf("while creating volumes dir: %w", err)
	}
	return nil
}

// RemoveActorFilesExceptState removes the actor's snapshot directory tree and
// all files and subdirectories under the actor's directory except
// snapshot-state.json, refusing to proceed while an external volume mount
// directory is still populated.
func (m *Manager) RemoveActorFilesExceptState(ctx context.Context, actorUID string) error {
	if err := removeEmptyVolumeDirs(actorUID); err != nil {
		return err
	}
	volumesDir := ateletpath.ExternalVolumeMountsDir(actorUID)
	if err := os.Remove(volumesDir); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("while removing volumes dir: %w", err)
	}
	var r *trash.Reaper
	if m != nil {
		r = m.trash
	}
	snapshotPath := ateletpath.ActorSnapshotPath(actorUID)
	if r != nil {
		if err := r.Retire(ctx, ateletpath.SnapshotsTrashDir(), snapshotPath, trash.RetireOptions{
			ActorUID:       actorUID,
			Category:       trash.CategoryLocalSnapshot,
			EstimatedBytes: dirAllocatedBytes(snapshotPath),
		}); err != nil {
			return fmt.Errorf("while deleting actor snapshot dir: %w", err)
		}
	} else if err := os.RemoveAll(snapshotPath); err != nil {
		return fmt.Errorf("while deleting actor snapshot dir: %w", err)
	}
	actorDir := ateletpath.ActorPath(actorUID)
	stateFile := filepath.Base(ateletpath.ActorSnapshotStateFile(actorUID))
	sandboxAssetsDir := filepath.Base(ateletpath.SandboxAssetsDir(actorUID))
	entries, err := os.ReadDir(actorDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("while reading actor dir: %w", err)
	}
	actorsTrash := ateletpath.ActorsTrashDir()
	for _, entry := range entries {
		if entry.Name() == stateFile {
			continue
		}
		entryPath := filepath.Join(actorDir, entry.Name())
		if !entry.IsDir() {
			if err := os.Remove(entryPath); err != nil && !errors.Is(err, os.ErrNotExist) {
				return fmt.Errorf("while deleting actor dir: %w", err)
			}
			continue
		}
		// Remove sandbox-assets synchronously: it holds only a handful of
		// hard-linked binaries, and renaming it into .trash would rewrite
		// /proc/<pid>/exe for any orphaned microVM process so isSandboxProcess
		// no longer matches ActorSandboxAssetsDir(id).
		if r != nil && entry.Name() != sandboxAssetsDir {
			if err := r.Retire(ctx, actorsTrash, entryPath, trash.RetireOptions{
				ActorUID: actorUID,
				Category: trash.CategoryActorDir,
			}); err != nil {
				return fmt.Errorf("while deleting actor dir: %w", err)
			}
			continue
		}
		if err := imagecache.RemoveAllWritable(entryPath); err != nil {
			return fmt.Errorf("while deleting actor dir: %w", err)
		}
	}
	return nil
}

// RemoveActorDirs reclaims both of the actor's directory trees, roots
// included: nothing else on the node deletes them, and no later activation
// will look there.
//
// It refuses to proceed while a volume directory is still populated, so a
// failed unmount cannot become a deletion of the mount's contents, and removes
// a bundle upper dir carrying an image's read-only modes without recreating
// directories. Terminate calls Forget first, which has already deleted
// snapshot-state.json; after a crash here, Start finds no state file, so only a
// retried Terminate finishes the cleanup.
func (m *Manager) RemoveActorDirs(ctx context.Context, actorUID string) error {
	if err := m.RemoveActorFilesExceptState(ctx, actorUID); err != nil {
		return err
	}
	if err := os.Remove(ateletpath.ActorSnapshotStateFile(actorUID)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("while deleting the actor's snapshot state: %w", err)
	}
	if err := os.Remove(ateletpath.ActorPath(actorUID)); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("while deleting actor dir: %w", err)
	}
	return nil
}

// dirAllocatedBytes sums allocated bytes of regular files under dir. Local
// snapshot trees hold only a handful of files per snapshot, so this walk is a
// few stat calls. Missing files are skipped.
func dirAllocatedBytes(dir string) int64 {
	var size int64
	_ = filepath.WalkDir(dir, func(_ string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if d.Type().IsRegular() {
			if info, infoErr := d.Info(); infoErr == nil {
				size += sparsefile.AllocatedBytes(info)
			}
		}
		return nil
	})
	return size
}
