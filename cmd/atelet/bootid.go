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
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strings"

	"go.ate.dev/substrate/cmd/atelet/internal/ateletpath"
	"go.ate.dev/substrate/internal/atomicfile"
	"go.ate.dev/substrate/internal/imagecache"
	"go.ate.dev/substrate/internal/safefs"
)

// localSnapshotBootCheck returns the snapshot tracker's check of whether an
// actor's local snapshot was written on the boot bootID: whether the
// snapshot's manifest records bootID. A manifest that is missing or does not
// parse records none.
func localSnapshotBootCheck(bootID string) func(actorUID, snapshotUUID string) bool {
	return func(actorUID, snapshotUUID string) bool {
		manifest, err := readSnapshotManifest(ateletpath.LocalSnapshotDir(actorUID, snapshotUUID))
		if err != nil {
			return false
		}
		rec, err := unmarshalSandboxRecord(manifest)
		return err == nil && rec.BootID == bootID
	}
}

// clearCachesAfterReboot empties each of cacheDirs, and removes every actor's
// OCI bundle dir and every worker pod's default-runtime dir, when the node
// has rebooted since atelet last started. Then it records bootID at
// markerPath, and at legacyMarkerPath for rollbacks. It reports whether it
// cleared anything.
//
// Cache writes aren't synced, so an unclean reboot can leave cache entries
// and bundle specs empty or truncated. The bundle and default-runtime dirs
// hold specs naming cached layers and hard links to cached assets, which
// atelet reuses instead of linking again. No sandbox survives a reboot, so
// nothing still uses any of them. Run recreates an actor's bundle dir, and the
// worker sandbox syncer recreates a worker's default-runtime dir.
//
// Either marker matching bootID skips clearing: legacyMarkerPath is the only
// marker on the first start after an upgrade, and the newer one after a
// rollback. Missing both markers only records bootID, so a first run does not
// clear caches live actors use.
func clearCachesAfterReboot(bootID, markerPath, legacyMarkerPath, actorsDir, workersDir string, cacheDirs ...string) (bool, error) {
	recorded, found, err := readCacheBootID(markerPath)
	if err != nil {
		return false, err
	}
	legacy, legacyFound := readLegacyCacheBootID(legacyMarkerPath)

	cleared := (found || legacyFound) && recorded != bootID && legacy != bootID
	if cleared {
		if err := clearNodeCaches(actorsDir, workersDir, cacheDirs); err != nil {
			return false, err
		}
	}
	if recorded != bootID {
		if err := writeCacheBootID(markerPath, bootID); err != nil {
			return cleared, err
		}
	}
	if legacy != bootID {
		writeLegacyCacheBootID(legacyMarkerPath, bootID)
	}
	return cleared, nil
}

// readCacheBootID returns the boot ID recorded at path and whether the file
// exists. A missing file reports no boot ID and no error.
func readCacheBootID(path string) (string, bool, error) {
	b, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("while reading the cache boot ID: %w", err)
	}
	return strings.TrimSpace(string(b)), true, nil
}

// clearNodeCaches empties cacheDirs and removes every actor's bundle dir and
// every worker's default-runtime dir.
func clearNodeCaches(actorsDir, workersDir string, cacheDirs []string) error {
	for _, dir := range cacheDirs {
		if err := removeChildren(dir, ""); err != nil {
			return err
		}
	}
	if err := removeChildren(actorsDir, "bundles"); err != nil {
		return err
	}
	return removeChildren(workersDir, defaultRuntimeDirsName)
}

// writeLegacyCacheBootID updates the legacy marker for earlier releases,
// logging failures so a worker cannot block startup.
func writeLegacyCacheBootID(path, bootID string) {
	if err := writeCacheBootID(path, bootID); err != nil {
		slog.Warn("Failed to record the cache boot ID for earlier releases", slog.String("path", path), slog.Any("err", err))
	}
}

// maxCacheBootIDBytes bounds the legacy cache boot ID file: a boot ID is a
// UUID.
const maxCacheBootIDBytes = 64

// readLegacyCacheBootID reads the worker-writable legacy marker, logging and
// removing invalid entries. The rename that rewrites the marker cannot
// replace a directory, and an earlier release fails to start on one.
func readLegacyCacheBootID(path string) (string, bool) {
	root, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		slog.Warn("Failed to open the directory of the legacy cache boot ID", slog.String("path", path), slog.Any("err", err))
		return "", false
	}
	defer root.Close()
	name := filepath.Base(path)
	b, err := safefs.ReadRegularFile(root, name, maxCacheBootIDBytes)
	if errors.Is(err, fs.ErrNotExist) {
		return "", false
	}
	if err != nil {
		slog.Warn("Removing an invalid legacy cache boot ID", slog.String("path", path), slog.Any("err", err))
		if err := root.RemoveAll(name); err != nil {
			slog.Warn("Failed to remove the invalid legacy cache boot ID", slog.String("path", path), slog.Any("err", err))
		}
		return "", false
	}
	return strings.TrimSpace(string(b)), true
}

// removeChildren removes the named entry in each child directory of dir, or
// each child itself when name is empty. A missing dir has nothing to remove.
func removeChildren(dir, name string) error {
	if dir == "" {
		return nil
	}
	children, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("while listing %s: %w", dir, err)
	}
	for _, child := range children {
		if name != "" && (!child.IsDir() || ateletpath.IsInternalDir(child.Name())) {
			continue
		}
		path := filepath.Join(dir, child.Name(), name)
		// RemoveAllWritable, not os.RemoveAll: unpacked image layers keep
		// the image's directory modes, which can be read-only.
		if err := imagecache.RemoveAllWritable(path); err != nil {
			return fmt.Errorf("while removing %s: %w", path, err)
		}
	}
	return nil
}

func writeCacheBootID(path, bootID string) error {
	root, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		return fmt.Errorf("while recording the cache boot ID: %w", err)
	}
	defer root.Close()
	if err := atomicfile.WriteSync(root, filepath.Base(path), []byte(bootID+"\n"), 0o600); err != nil {
		return fmt.Errorf("while recording the cache boot ID: %w", err)
	}
	return nil
}
