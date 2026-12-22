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

package kata

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"

	"go.ate.dev/substrate/internal/imagecache"
	"go.ate.dev/substrate/internal/roottest"
	"golang.org/x/sys/unix"
)

// The container rootfs is untrusted (the image below, the guest's own snapshot
// upper above): a symlink planted at proc/sys/dev must not send the mountpoint
// mkdir somewhere else on the worker pod.
func TestEnsureOCIMountpoints(t *testing.T) {
	dir := t.TempDir()
	outside := filepath.Join(dir, "outside")
	rootfs := filepath.Join(dir, "rootfs")
	if err := os.MkdirAll(filepath.Join(rootfs, "realsys"), 0o755); err != nil {
		t.Fatal(err)
	}
	// proc escapes, sys is an in-rootfs symlink to an existing dir, dev is absent.
	if err := os.Symlink(filepath.Join(outside, "proc"), filepath.Join(rootfs, "proc")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("realsys", filepath.Join(rootfs, "sys")); err != nil {
		t.Fatal(err)
	}

	if err := ensureOCIMountpoints(rootfs); err != nil {
		t.Fatalf("ensureOCIMountpoints(%q) = %v", rootfs, err)
	}

	if _, err := os.Lstat(outside); !os.IsNotExist(err) {
		t.Errorf("Lstat(%q) = %v, want it never created: the symlink was followed out of the rootfs", outside, err)
	}
	if fi, err := os.Stat(filepath.Join(rootfs, "dev")); err != nil || !fi.IsDir() {
		t.Errorf("dev: Stat = %v, %v; want a directory", fi, err)
	}
	if got, err := os.Readlink(filepath.Join(rootfs, "sys")); err != nil || got != "realsys" {
		t.Errorf("sys: Readlink = %q, %v; want the in-rootfs symlink left alone", got, err)
	}
}

// The kernel requires overlay upperdir and workdir on the same filesystem and
// rejects a workdir nested inside (or equal to) upperdir — so they must be
// SIBLINGS under the container's subdirectory of the actor's upper base.
func TestUpperWorkDirsAreSiblings(t *testing.T) {
	const base = "/var/lib/ateworker-gvisor/actors/uid/rootfs-upper"
	upper, work := UpperWorkDirs(base, "app")
	cidDir := filepath.Join(base, "app")
	if filepath.Dir(upper) != cidDir || filepath.Dir(work) != cidDir {
		t.Errorf("UpperWorkDirs = %q, %q; want both directly under %q", upper, work, cidDir)
	}
	if upper == work {
		t.Errorf("UpperWorkDirs: upper and work are the same directory %q", upper)
	}
	if strings.HasPrefix(work+"/", upper+"/") {
		t.Errorf("UpperWorkDirs: work %q is nested inside upper %q", work, upper)
	}
}

func TestVirtiofsdArgs(t *testing.T) {
	args := virtiofsdArgs(VirtiofsdOptions{
		SocketPath: "/run/vm/virtiofsd.sock",
		SharedDir:  "/run/kata-containers/shared/sandboxes/uid/shared",
	})
	if !slices.Contains(args, "--cache=auto") {
		t.Errorf("args %v do not contain --cache=auto", args)
	}
	for _, required := range []string{"--sandbox=namespace", "--seccomp=kill", "--inode-file-handles=never", "--modcaps=-mknod"} {
		if !slices.Contains(args, required) {
			t.Errorf("args %v do not contain %s", args, required)
		}
	}
	// The host kernel owns the overlay; the guest needs no xattr passthrough, so
	// the flag must never be emitted.
	if slices.Contains(args, "--xattr") {
		t.Errorf("args %v contain --xattr; the guest has no overlay to feed it to", args)
	}
	// With the default (abort), a guest holding a reference to an unlinked
	// inode, such as a live-rotated trust bundle, could never be restored.
	if i := slices.Index(args, "--migration-on-error"); i < 0 || i+1 >= len(args) || args[i+1] != "guest-error" {
		t.Errorf("args %v do not set --migration-on-error guest-error", args)
	}
	// The worker's capability set includes virtiofsd's child set without
	// DAC_READ_SEARCH (--inode-file-handles=never) or MKNOD (--modcaps=-mknod),
	// so the arguments must never add a capability back (--modcaps=+...).
	for _, arg := range args {
		if value, ok := strings.CutPrefix(arg, "--modcaps="); ok {
			for _, entry := range strings.Split(value, ":") {
				if strings.HasPrefix(entry, "+") {
					t.Errorf("args %v add a capability back to virtiofsd", args)
				}
			}
		}
	}
}

func TestUnmount_NonExistent(t *testing.T) {
	dst := filepath.Join(t.TempDir(), "nonexistent")
	// Unmount must handle non-existent destinations cleanly without panicking.
	Unmount(dst)
}

// Image volumes are rbound into the share, so submounts must go read-only too
// without losing their other flags, and later mounts under the source must not
// propagate in.
func TestRemountReadOnlyAndUnmount(t *testing.T) {
	roottest.Require(t, "bind mounts")
	dir := t.TempDir()
	src := filepath.Join(dir, "src")
	dst := filepath.Join(dir, "dst")
	sub := filepath.Join(src, "sub")
	later := filepath.Join(src, "later")
	for _, d := range []string{src, dst, sub, later} {
		if err := os.Mkdir(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	// a shared source, so mounts under it propagate to binds of it
	if err := unix.Mount(src, src, "", unix.MS_BIND, ""); err != nil {
		t.Fatalf("self-binding %q: %v", src, err)
	}
	t.Cleanup(func() { _ = unix.Unmount(src, unix.MNT_DETACH) })
	if err := unix.Mount("", src, "", unix.MS_SHARED, ""); err != nil {
		t.Fatalf("making %q shared: %v", src, err)
	}
	if err := unix.Mount("tmpfs", sub, "tmpfs", 0, ""); err != nil {
		t.Fatalf("mounting nested tmpfs: %v", err)
	}
	if err := unix.Mount(src, dst, "", unix.MS_BIND|unix.MS_REC, ""); err != nil {
		t.Fatalf("Mount(%q, %q, BIND|REC) = %v", src, dst, err)
	}
	defer Unmount(dst)
	// as StageImageVolume gets from BindIntoShare
	if err := setNosuidNodev(dst); err != nil {
		t.Fatalf("setNosuidNodev: %v", err)
	}

	testFiles := []string{filepath.Join(dst, "test.txt"), filepath.Join(dst, "sub", "test.txt")}
	for _, f := range testFiles {
		if err := os.WriteFile(f, []byte("write test"), 0o644); err != nil {
			t.Fatalf("WriteFile before remount = %v", err)
		}
	}

	if err := RemountReadOnly(dst); err != nil {
		t.Fatalf("RemountReadOnly(%q) = %v", dst, err)
	}
	if err := unix.Mount("tmpfs", later, "tmpfs", 0, ""); err != nil {
		t.Fatalf("mounting tmpfs after remount: %v", err)
	}

	for _, f := range append(testFiles, filepath.Join(dst, "later", "test.txt")) {
		if err := os.WriteFile(f, []byte("should fail"), 0o644); !errors.Is(err, syscall.EROFS) {
			t.Errorf("WriteFile(%q) after remount = %v, want EROFS", f, err)
		}
	}
	for _, path := range []string{dst, filepath.Join(dst, "sub")} {
		var st unix.Statfs_t
		if err := unix.Statfs(path, &st); err != nil {
			t.Fatalf("statfs %q: %v", path, err)
		}
		if st.Flags&unix.ST_NOSUID == 0 || st.Flags&unix.ST_NODEV == 0 {
			t.Errorf("%q: flags %#x, want nosuid and nodev kept", path, st.Flags)
		}
	}

	Unmount(dst)
}

// setNosuidNodev must add both flags to the bind and the mounts beneath it
// without clearing read-only.
func TestSetNosuidNodev(t *testing.T) {
	roottest.Require(t, "mounting requires root")

	src, dst := t.TempDir(), t.TempDir()
	if err := os.Mkdir(filepath.Join(src, "sub"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := unix.Mount("tmpfs", filepath.Join(src, "sub"), "tmpfs", 0, ""); err != nil {
		t.Fatalf("mounting nested tmpfs: %v", err)
	}
	t.Cleanup(func() { _ = unix.Unmount(filepath.Join(src, "sub"), unix.MNT_DETACH) })
	if err := unix.Mount(src, dst, "", unix.MS_BIND|unix.MS_REC, ""); err != nil {
		t.Fatalf("bind-mounting: %v", err)
	}
	t.Cleanup(func() { _ = unix.Unmount(dst, unix.MNT_DETACH) })
	if err := unix.MountSetattr(unix.AT_FDCWD, dst, 0, &unix.MountAttr{Attr_set: unix.MOUNT_ATTR_RDONLY}); err != nil {
		t.Fatalf("making bind read-only: %v", err)
	}

	if err := setNosuidNodev(dst); err != nil {
		t.Fatalf("setNosuidNodev: %v", err)
	}

	for path, wantRO := range map[string]bool{dst: true, filepath.Join(dst, "sub"): false} {
		var st unix.Statfs_t
		if err := unix.Statfs(path, &st); err != nil {
			t.Fatalf("statfs %q: %v", path, err)
		}
		if st.Flags&unix.ST_NOSUID == 0 || st.Flags&unix.ST_NODEV == 0 {
			t.Errorf("%q: flags %#x, want nosuid and nodev", path, st.Flags)
		}
		if gotRO := st.Flags&unix.ST_RDONLY != 0; gotRO != wantRO {
			t.Errorf("%q: read-only = %v, want %v", path, gotRO, wantRO)
		}
	}
}

// StageMergedRootfs must stack only one host overlay on top of spec.LowerDirs
// so a plugin-supplied Rootfs.dir that is itself an overlayfs (depth 1) stays
// within Linux's FILESYSTEM_MAX_STACK_DEPTH (2).
func TestStageMergedRootfs_OverlayBackedLower(t *testing.T) {
	roottest.Require(t, "mounting overlayfs requires root")

	layer1 := t.TempDir()
	layer2 := t.TempDir()
	if err := os.WriteFile(filepath.Join(layer1, "base.txt"), []byte("base"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(layer2, "top.txt"), []byte("top"), 0o644); err != nil {
		t.Fatal(err)
	}

	// Simulate a multi-layer plugin Rootfs.dir backed by a read-only overlayfs (depth 1).
	pluginRootfs := t.TempDir()
	opts := "lowerdir=" + layer2 + ":" + layer1
	if err := unix.Mount("overlay", pluginRootfs, "overlay", unix.MS_RDONLY, opts); err != nil {
		t.Fatalf("mounting plugin lower overlay: %v", err)
	}
	t.Cleanup(func() { _ = unix.Unmount(pluginRootfs, unix.MNT_DETACH) })

	restoreID := "test-overlay-depth-" + filepath.Base(t.TempDir())
	t.Cleanup(func() { CleanupSandboxState(t.Context(), restoreID) })
	upperBase := t.TempDir()
	etcPatch := t.TempDir()
	if err := os.Mkdir(filepath.Join(etcPatch, "etc"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(etcPatch, "etc", "resolv.conf"), []byte("nameserver 169.254.17.1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	spec := &imagecache.OverlaySpec{
		LowerDirs: []string{pluginRootfs},
		ExtraDirs: []string{"/workspace"},
	}

	if err := StageMergedRootfs(t.Context(), "", spec, etcPatch, upperBase, "app", restoreID, "c_app", false); err != nil {
		t.Fatalf("StageMergedRootfs over overlay-backed lower: %v", err)
	}

	merged := SharedRootfsDir(restoreID, "c_app")
	for _, want := range []string{"base.txt", "top.txt", "workspace", "etc/resolv.conf", "proc", "sys", "dev"} {
		if _, err := os.Stat(filepath.Join(merged, want)); err != nil {
			t.Errorf("stat %q in merged rootfs: %v", want, err)
		}
	}
	upper, _ := UpperWorkDirs(upperBase, "app")
	if _, err := os.Lstat(filepath.Join(upper, "etc", "resolv.conf")); !os.IsNotExist(err) {
		t.Errorf("etc/resolv.conf should come from etcPatch, not upper (err=%v)", err)
	}
}
