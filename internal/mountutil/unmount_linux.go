//go:build linux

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

// Package mountutil discovers and lazily detaches mounts under a directory
// using statx STATX_ATTR_MOUNT_ROOT.
//
// STATX_ATTR_MOUNT_ROOT requires Linux 5.8.
package mountutil

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"

	"golang.org/x/sys/unix"
)

// maxUnmountPasses bounds how many rounds of detaches UnmountAllUnder and
// Unmount make. Each round after the first finds mounts that an earlier detach
// uncovered, such as a lower mount stacked under the one statx reported.
const maxUnmountPasses = 8

// MountPoint is a path reported by a mount discovery pass.
type MountPoint struct {
	Path string
	// StatErr is set when statx failed on Path. Path may still be a mount whose
	// root cannot be stat'ed, such as a FUSE mount whose server is gone.
	StatErr error
}

// UnmountAllUnder lazily detaches every mount at or below dir in the calling
// process's mount namespace. Missing mounts are not an error.
//
// dir must be an absolute path. UnmountAllUnder walks dir again after each
// round of detaches. It returns an error if mounts remain after
// maxUnmountPasses rounds or if any entry could not be checked, so callers
// must not remove dir when it returns an error.
func UnmountAllUnder(dir string) error {
	return unmount(dir, unix.Unmount, func(d string) ([]MountPoint, error) {
		return mountPointsUnder(d, Statx)
	})
}

// Unmount lazily detaches the mounts under dir that find lists, deepest first,
// in the calling process's mount namespace.
//
// dir must be an absolute path. Unmount calls find again after each round of
// detaches. It returns an error if mounts remain after maxUnmountPasses rounds
// or if any entry could not be checked, so callers must not remove dir when it
// returns an error.
func Unmount(dir string, find func(dir string) ([]MountPoint, error)) error {
	return unmount(dir, unix.Unmount, find)
}

// Statx queries file type and mount-root attribute metadata for path relative
// to dirfd without following symlinks, triggering automounts, or forcing a
// remote filesystem sync.
func Statx(dirfd int, path string) (unix.Statx_t, error) {
	var sx unix.Statx_t
	err := unix.Statx(dirfd, path, unix.AT_SYMLINK_NOFOLLOW|unix.AT_NO_AUTOMOUNT|unix.AT_STATX_DONT_SYNC, unix.STATX_TYPE, &sx)
	return sx, err
}

// unmount detaches the mounts under dir that find lists, deepest first, until
// find lists none or maxUnmountPasses rounds complete.
func unmount(dir string, unmountFn func(target string, flags int) error, find func(dir string) ([]MountPoint, error)) error {
	if !filepath.IsAbs(dir) {
		return fmt.Errorf("refusing to unmount under %q: not an absolute path", dir)
	}
	dir = filepath.Clean(dir)
	for pass := 0; ; pass++ {
		points, err := find(dir)
		if len(points) == 0 {
			return err
		}
		errs := []error{err}
		if pass == maxUnmountPasses {
			for _, p := range points {
				if p.StatErr != nil {
					errs = append(errs, fmt.Errorf("while checking %q: %w", p.Path, p.StatErr))
				}
			}
			errs = append(errs, fmt.Errorf("mounts remain under %q after %d passes: %q", dir, maxUnmountPasses, mountPaths(points)))
			return errors.Join(errs...)
		}
		progress := false
		// Deepest first, so nested mounts unmount before their parents.
		sort.Slice(points, func(i, j int) bool { return len(points[i].Path) > len(points[j].Path) })
		for _, p := range points {
			uerr := unmountFn(p.Path, unix.MNT_DETACH|unix.UMOUNT_NOFOLLOW)
			notMounted := errors.Is(uerr, unix.EINVAL) || errors.Is(uerr, os.ErrNotExist)
			// A mount that was detached since the walk, or cannot be
			// detached, also returns EINVAL. The next walk tells which.
			if uerr == nil || (notMounted && p.StatErr == nil) {
				progress = true
				continue
			}
			if p.StatErr != nil {
				errs = append(errs, fmt.Errorf("while checking %q: %w", p.Path, p.StatErr))
			}
			if !notMounted {
				errs = append(errs, fmt.Errorf("while unmounting %q: %w", p.Path, uerr))
			}
		}
		if !progress {
			return errors.Join(errs...)
		}
	}
}

// mountPaths returns the sorted paths of points.
func mountPaths(points []MountPoint) []string {
	paths := make([]string, len(points))
	for i, p := range points {
		paths[i] = p.Path
	}
	slices.Sort(paths)
	return paths
}

// mountPointsUnder lists the mount points at or below dir using
// STATX_ATTR_MOUNT_ROOT.
//
// An entry that fails statx is listed with StatErr set. Errors reading a dir
// do not stop the walk: mountPointsUnder returns the points it found together
// with the joined errors.
func mountPointsUnder(dir string, statx func(dirfd int, path string) (unix.Statx_t, error)) ([]MountPoint, error) {
	sx, err := statx(unix.AT_FDCWD, dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return []MountPoint{{Path: dir, StatErr: err}}, nil
	}
	var points []MountPoint
	if sx.Attributes&unix.STATX_ATTR_MOUNT_ROOT != 0 {
		points = append(points, MountPoint{Path: dir})
	}
	var errs []error
	if sx.Mode&unix.S_IFMT == unix.S_IFDIR {
		walkMounts(dir, "", statx, &points, &errs)
	}
	return points, errors.Join(errs...)
}

// walkMounts appends the mount points below root/rel to points and the errors
// for dirs it could not read to errs. It does not follow symlinks or descend
// into mount points. It closes each dir before recursing, so it holds one open
// file at a time.
func walkMounts(root, rel string, statx func(dirfd int, path string) (unix.Statx_t, error), points *[]MountPoint, errs *[]error) {
	curDir := filepath.Join(root, rel)
	f, err := os.OpenFile(curDir, os.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW, 0)
	if errors.Is(err, os.ErrNotExist) {
		return
	}
	if err != nil {
		*errs = append(*errs, err)
		return
	}
	names, err := f.Readdirnames(-1)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		*errs = append(*errs, fmt.Errorf("while reading %q: %w", curDir, err))
	}

	dirfd := int(f.Fd())
	var subdirs []string
	for _, name := range names {
		path := filepath.Join(curDir, name)
		sx, err := statx(dirfd, name)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			*points = append(*points, MountPoint{Path: path, StatErr: err})
			continue
		}
		if sx.Mode&unix.S_IFMT == unix.S_IFLNK {
			continue
		}
		if sx.Attributes&unix.STATX_ATTR_MOUNT_ROOT != 0 {
			*points = append(*points, MountPoint{Path: path})
			continue
		}
		if sx.Mode&unix.S_IFMT == unix.S_IFDIR {
			subdirs = append(subdirs, filepath.Join(rel, name))
		}
	}
	_ = f.Close()

	for _, sub := range subdirs {
		walkMounts(root, sub, statx, points, errs)
	}
}
