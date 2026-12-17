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

package mountutil

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"golang.org/x/sys/unix"

	"go.ate.dev/substrate/internal/roottest"
)

// fakeMounts fakes mounts on a real directory tree, keyed by absolute path.
type fakeMounts struct {
	// mounted counts the mounts stacked at each path.
	mounted map[string]int
	// statErr is returned by statx for each path until its last mount is
	// detached.
	statErr map[string]error
}

// statx runs the real Statx and then overlays f's fake mount state.
func (f *fakeMounts) statx(t *testing.T) func(int, string) (unix.Statx_t, error) {
	return func(dirfd int, path string) (unix.Statx_t, error) {
		if dirfd != unix.AT_FDCWD {
			dir, err := os.Readlink(fmt.Sprintf("/proc/self/fd/%d", dirfd))
			if err != nil {
				t.Fatal(err)
			}
			path = filepath.Join(dir, path)
		}
		if err := f.statErr[path]; err != nil {
			return unix.Statx_t{}, err
		}
		sx, err := Statx(unix.AT_FDCWD, path)
		if f.mounted[path] > 0 {
			sx.Attributes |= unix.STATX_ATTR_MOUNT_ROOT
		}
		return sx, err
	}
}

// unmount removes one fake stacked mount from target and verifies unmount flags.
func (f *fakeMounts) unmount(t *testing.T) func(string, int) error {
	return func(target string, flags int) error {
		if flags != unix.MNT_DETACH|unix.UMOUNT_NOFOLLOW {
			t.Errorf("unmount(%q) flags = %#x, want MNT_DETACH|UMOUNT_NOFOLLOW", target, flags)
		}
		if f.mounted[target] == 0 {
			return unix.EINVAL
		}
		if f.mounted[target]--; f.mounted[target] == 0 {
			delete(f.statErr, target)
		}
		return nil
	}
}

func TestUnmountAllUnder_DirArgument(t *testing.T) {
	for _, dir := range []string{"", ".", "bundles"} {
		if err := UnmountAllUnder(dir); err == nil {
			t.Errorf("UnmountAllUnder(%q) = nil, want error for a relative dir", dir)
		}
	}
	if err := UnmountAllUnder(filepath.Join(t.TempDir(), "missing")); err != nil {
		t.Errorf("UnmountAllUnder(missing dir) = %v, want nil", err)
	}
}

func TestUnmount_FakeMounts(t *testing.T) {
	for _, tc := range []struct {
		name    string
		mounted map[string]int   // relative path -> stacked mounts
		statErr map[string]error // relative path -> statx error
		// left are the mounts that must remain; all others must be detached.
		left    map[string]int
		wantErr []error
		wantMsg string
	}{{
		name:    "bad entry",
		mounted: map[string]int{"a/rootfs": 1, "b/rootfs": 1},
		statErr: map[string]error{"a/volumes/bad": unix.EACCES},
		wantErr: []error{unix.EACCES},
	}, {
		// The dead mount is detached. other/rootfs is not a mount, so its
		// statx error is returned.
		name:    "dead mount",
		mounted: map[string]int{"main/volumes/fuse": 1},
		statErr: map[string]error{"main/volumes/fuse": unix.ENOTCONN, "other/rootfs": unix.EIO},
		wantErr: []error{unix.EIO},
	}, {
		name:    "gives up after max passes",
		mounted: map[string]int{"main/rootfs": maxUnmountPasses + 1},
		left:    map[string]int{"main/rootfs": 1},
		wantMsg: "mounts remain",
	}, {
		// Symlinks are not followed during the walk.
		name:    "skips symlink",
		mounted: map[string]int{"main/rootfs": 1, "link/rootfs": 1},
		left:    map[string]int{"link/rootfs": 1},
	}} {
		t.Run(tc.name, func(t *testing.T) {
			root, err := filepath.EvalSymlinks(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			if err := os.Mkdir(filepath.Join(root, "main"), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink("main", filepath.Join(root, "link")); err != nil {
				t.Fatal(err)
			}
			f := &fakeMounts{mounted: map[string]int{}, statErr: map[string]error{}}
			for rel, n := range tc.mounted {
				f.mounted[filepath.Join(root, rel)] = n
			}
			for rel, e := range tc.statErr {
				f.statErr[filepath.Join(root, rel)] = e
			}
			for _, m := range []map[string]int{tc.mounted, tc.left} {
				for rel := range m {
					if err := os.MkdirAll(filepath.Join(root, rel), 0o755); err != nil {
						t.Fatal(err)
					}
				}
			}
			for rel := range tc.statErr {
				if err := os.MkdirAll(filepath.Join(root, rel), 0o755); err != nil {
					t.Fatal(err)
				}
			}

			statx := f.statx(t)
			err = unmount(root, f.unmount(t), func(d string) ([]MountPoint, error) {
				return mountPointsUnder(d, statx)
			})
			for _, want := range tc.wantErr {
				if !errors.Is(err, want) {
					t.Errorf("unmount = %v, want %v", err, want)
				}
			}
			if tc.wantMsg != "" && (err == nil || !strings.Contains(err.Error(), tc.wantMsg)) {
				t.Errorf("unmount = %v, want %q", err, tc.wantMsg)
			}
			if tc.wantErr == nil && tc.wantMsg == "" && err != nil {
				t.Errorf("unmount = %v, want nil", err)
			}
			for rel, e := range tc.statErr {
				if tc.mounted[rel] > 0 && tc.left[rel] == 0 && errors.Is(err, e) {
					t.Errorf("unmount = %v, want no error for detached %s", err, rel)
				}
			}
			for rel := range tc.mounted {
				if got := f.mounted[filepath.Join(root, rel)]; got != tc.left[rel] {
					t.Errorf("%s: %d mounts left, want %d", rel, got, tc.left[rel])
				}
			}
		})
	}
}

func TestUnmountAllUnder_RealMounts(t *testing.T) {
	roottest.Require(t, "mount/unmount")
	// mount attaches a tmpfs at dir/rel, or binds dir/src there if src is set.
	mount := func(t *testing.T, dir, rel, src string) {
		target := filepath.Join(dir, rel)
		var err error
		if src == "" {
			if err := os.MkdirAll(target, 0o755); err != nil {
				t.Fatal(err)
			}
			err = unix.Mount("tmpfs", target, "tmpfs", 0, "")
		} else {
			for _, f := range []string{filepath.Join(dir, src), target} {
				if err := os.WriteFile(f, nil, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			err = unix.Mount(filepath.Join(dir, src), target, "", unix.MS_BIND, "")
		}
		if err != nil {
			t.Fatalf("mount at %q: %v", target, err)
		}
		t.Cleanup(func() { _ = unix.Unmount(target, unix.MNT_DETACH) })
	}
	for _, tc := range []struct {
		name  string
		setup func(t *testing.T, dir string)
		// found are the mounts the first walk lists, relative to dir.
		found []string
	}{{
		name: "stacked",
		setup: func(t *testing.T, dir string) {
			for range 3 {
				mount(t, dir, "main/rootfs", "")
			}
		},
		found: []string{"main/rootfs"},
	}, {
		// The mount over a hides the mount at a/b from the first walk.
		name: "shadowed",
		setup: func(t *testing.T, dir string) {
			mount(t, dir, "a/b", "")
			mount(t, dir, "a", "")
		},
		found: []string{"a"},
	}, {
		// runsc leaves a bind-mounted file in its state dir.
		name:  "file bind mount",
		setup: func(t *testing.T, dir string) { mount(t, dir, "null-netns", "netns") },
		found: []string{"null-netns"},
	}} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			tc.setup(t, dir)
			points, err := mountPointsUnder(dir, Statx)
			var want []string
			for _, rel := range tc.found {
				want = append(want, filepath.Join(dir, rel))
			}
			if got := mountPaths(points); err != nil || !slices.Equal(got, want) {
				t.Fatalf("mountPointsUnder = %q, %v; want %q", got, err, want)
			}
			if err := UnmountAllUnder(dir); err != nil {
				t.Fatalf("UnmountAllUnder: %v", err)
			}
			if points, err := mountPointsUnder(dir, Statx); err != nil || len(points) != 0 {
				t.Errorf("after UnmountAllUnder: mounts %q, err %v; want none", mountPaths(points), err)
			}
		})
	}
}
