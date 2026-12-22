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
	"archive/tar"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"

	"github.com/containerd/containerd/api/types"
)

// extractActiveMountDir returns the writable directory of an active snapshot
// from Snapshots.Prepare: the overlay upperdir, or a writable bind source.
func extractActiveMountDir(mounts []*types.Mount) string {
	for _, m := range mounts {
		if m == nil {
			continue
		}
		for _, opt := range m.Options {
			if dir, ok := strings.CutPrefix(opt, "upperdir="); ok && dir != "" {
				return dir
			}
		}
	}
	for _, m := range mounts {
		if m == nil || m.Source == "" {
			continue
		}
		if (m.Type == "bind" || m.Type == "rbind") && !slices.Contains(m.Options, "ro") {
			return m.Source
		}
	}
	return ""
}

const (
	tarWhiteoutPrefix   = ".wh."
	tarOpaqueMarkerName = ".wh..wh..opq"

	// maxUnpackTotalBytes bounds the total uncompressed bytes extracted from
	// a bootstrap layer tar.
	maxUnpackTotalBytes int64 = 512 << 20

	// maxUnpackEntries bounds the number of tar entries processed from one
	// bootstrap layer.
	maxUnpackEntries = 10000
)

// validateLayerTarPath cleans a tar entry path. It reports skip for the
// archive root and an error for paths containing parent traversals or leaving
// the unpack root.
func validateLayerTarPath(p string) (cleaned string, skip bool, err error) {
	if slices.Contains(strings.Split(filepath.ToSlash(p), "/"), "..") {
		return "", false, fmt.Errorf("non-local tar entry path %q", p)
	}
	cleaned = strings.TrimPrefix(filepath.Clean(p), "/")
	if p == "" || cleaned == "" || cleaned == "." {
		return "", true, nil
	}
	if !filepath.IsLocal(cleaned) {
		return "", false, fmt.Errorf("non-local tar entry path %q", p)
	}
	return cleaned, false, nil
}

// pruneDirModes drops target and any descendants under target from dirModes.
func pruneDirModes(dirModes map[string]os.FileMode, target string) {
	prefix := target + "/"
	for d := range dirModes {
		if d == target || strings.HasPrefix(d, prefix) {
			delete(dirModes, d)
		}
	}
}

// unpackLayerTarToDir extracts an uncompressed Nydus RAFS v6 bootstrap tar
// stream into targetDir. It opens targetDir with os.OpenRoot and accepts only
// regular files, directories, and whiteouts: symlinks, hardlinks, and special
// device/FIFO entries are rejected so privileged nydusd cannot follow crafted
// links outside the snapshot directory.
func unpackLayerTarToDir(ctx context.Context, r io.Reader, targetDir string) error {
	root, err := os.OpenRoot(targetDir)
	if err != nil {
		return fmt.Errorf("opening root %q: %w", targetDir, err)
	}
	defer func() { _ = root.Close() }()

	dirModes := make(map[string]os.FileMode)
	var totalBytes int64
	entries := 0
	tr := tar.NewReader(r)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return fmt.Errorf("reading tar header: %w", err)
		}
		entries++
		if entries > maxUnpackEntries {
			return fmt.Errorf("tar archive exceeds %d entries", maxUnpackEntries)
		}

		entryName, skip, err := validateLayerTarPath(hdr.Name)
		if err != nil {
			return err
		}
		if skip {
			continue
		}

		base := filepath.Base(entryName)
		if base == tarOpaqueMarkerName || strings.HasPrefix(base, tarWhiteoutPrefix+tarWhiteoutPrefix) {
			continue
		}
		if deleted, ok := strings.CutPrefix(base, tarWhiteoutPrefix); ok {
			if deleted == "" || deleted == "." || deleted == ".." || strings.ContainsRune(deleted, '/') {
				return fmt.Errorf("invalid whiteout entry %q", entryName)
			}
			target := filepath.Join(filepath.Dir(entryName), deleted)
			if !filepath.IsLocal(target) || target == "." {
				return fmt.Errorf("invalid whiteout target %q from %q", target, entryName)
			}
			if err := root.RemoveAll(target); err != nil {
				return fmt.Errorf("applying whiteout %q: %w", entryName, err)
			}
			pruneDirModes(dirModes, target)
			continue
		}

		if parent := filepath.Dir(entryName); parent != "." {
			if err := root.MkdirAll(parent, 0o755); err != nil {
				return fmt.Errorf("creating parent directory %q: %w", parent, err)
			}
		}

		mode := hdr.FileInfo().Mode().Perm()
		switch hdr.Typeflag {
		case tar.TypeReg:
			if err := removeExisting(root, entryName, dirModes); err != nil {
				return err
			}
			f, err := root.OpenFile(entryName, os.O_CREATE|os.O_RDWR|os.O_TRUNC, mode)
			if err != nil {
				return fmt.Errorf("creating file %q: %w", entryName, err)
			}
			remaining := maxUnpackTotalBytes - totalBytes
			n, copyErr := io.Copy(f, io.LimitReader(tr, remaining+1))
			closeErr := f.Close()
			if copyErr != nil {
				return fmt.Errorf("writing file %q: %w", entryName, copyErr)
			}
			if closeErr != nil {
				return fmt.Errorf("closing file %q: %w", entryName, closeErr)
			}
			totalBytes += n
			if totalBytes > maxUnpackTotalBytes {
				return fmt.Errorf("tar archive exceeds %d bytes", maxUnpackTotalBytes)
			}

		case tar.TypeDir:
			if err := root.Mkdir(entryName, mode|0o700); err != nil {
				if !errors.Is(err, os.ErrExist) {
					return fmt.Errorf("creating directory %q: %w", entryName, err)
				}
				info, statErr := root.Lstat(entryName)
				if statErr != nil {
					return fmt.Errorf("stating existing path %q: %w", entryName, statErr)
				}
				if !info.IsDir() {
					if err := removeExisting(root, entryName, dirModes); err != nil {
						return err
					}
					if err := root.Mkdir(entryName, mode|0o700); err != nil {
						return fmt.Errorf("creating directory %q: %w", entryName, err)
					}
				}
			}
			dirModes[entryName] = mode

		default:
			return fmt.Errorf("disallowed tar entry type %q for %q", hdr.Typeflag, entryName)
		}
	}

	// Restore directory modes last, deepest first, so read-only directories
	// do not block writing their entries.
	dirs := make([]string, 0, len(dirModes))
	for d := range dirModes {
		dirs = append(dirs, d)
	}
	sort.Slice(dirs, func(i, j int) bool { return len(dirs[i]) > len(dirs[j]) })
	for _, d := range dirs {
		if err := root.Chmod(d, dirModes[d]); err != nil {
			return fmt.Errorf("restoring mode on directory %q: %w", d, err)
		}
	}
	return nil
}

// removeExisting removes whatever is at entryName, so a later layer entry
// replaces it.
func removeExisting(root *os.Root, entryName string, dirModes map[string]os.FileMode) error {
	if _, err := root.Lstat(entryName); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("stating existing path %q: %w", entryName, err)
	}
	if err := root.RemoveAll(entryName); err != nil {
		return fmt.Errorf("removing existing path %q: %w", entryName, err)
	}
	pruneDirModes(dirModes, entryName)
	return nil
}
