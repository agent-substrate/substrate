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

	"go.ate.dev/substrate/internal/ocispec"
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
	for _, required := range []string{"--sandbox=namespace", "--seccomp=kill", "--inode-file-handles=never"} {
		if !slices.Contains(args, required) {
			t.Errorf("args %v do not contain %s", args, required)
		}
	}
	// The host kernel owns the overlay; the guest needs no xattr passthrough, so
	// the flag is emitted only when Xattr is set.
	if slices.Contains(args, "--xattr") {
		t.Errorf("args %v contain --xattr; the guest has no overlay to feed it to", args)
	}
	if args := virtiofsdArgs(VirtiofsdOptions{Xattr: true}); !slices.Contains(args, "--xattr") {
		t.Errorf("args %v lack --xattr with Xattr set", args)
	}
	// With the default (abort), a guest holding a reference to an unlinked
	// inode, such as a live-rotated trust bundle, could never be restored.
	if i := slices.Index(args, "--migration-on-error"); i < 0 || i+1 >= len(args) || args[i+1] != "guest-error" {
		t.Errorf("args %v do not set --migration-on-error guest-error", args)
	}
	// The worker's capability set is sized to virtiofsd's default child set,
	// which --inode-file-handles=never keeps free of DAC_READ_SEARCH, so the
	// arguments must never add a capability back (--modcaps=+...).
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

// The share comes first, since the per-container rootfs binds live under it.
// Each pmem mount follows with the virtio-fs driver and its device,
// filesystem, and options as given.
func TestSandboxStoragesPMEM(t *testing.T) {
	got := sandboxStorages(CreateSandboxOpts{
		SandboxID: "sb",
		Pmem: []PmemMount{{
			Device: "/dev/pmem1", Fstype: "erofs", Options: []string{"ro", "dax"}, MountPoint: "/run/kata-containers/shared-image",
		}},
	})
	if len(got) != 2 {
		t.Fatalf("sandboxStorages returned %d storages, want 2", len(got))
	}
	if got[0].Source != FsTag || got[0].MountPoint != guestSharedDir {
		t.Errorf("first storage = %v, want the %s share at %s", got[0], FsTag, guestSharedDir)
	}
	pm := got[1]
	if pm.Driver != virtioFSDriver || pm.Source != "/dev/pmem1" || pm.Fstype != "erofs" ||
		!slices.Equal(pm.Options, []string{"ro", "dax"}) || pm.MountPoint != "/run/kata-containers/shared-image" {
		t.Errorf("pmem storage = %v, want /dev/pmem1 mounted as erofs ro,dax through the %s handler", pm, virtioFSDriver)
	}
	if got := sandboxStorages(CreateSandboxOpts{SandboxID: "sb"}); len(got) != 1 {
		t.Errorf("sandboxStorages without pmem returned %d storages, want only the share", len(got))
	}
}

// The guest overlay is the container's own agent storage, mounted at the
// rootfs path setup_bundle uses, with lowers top-first and upper and work
// under the container's rw bind.
func TestGuestOverlayStorage(t *testing.T) {
	ovl := NewGuestOverlay("web", []string{EROFSLayerMountPoint(2), EROFSLayerMountPoint(0)})
	st := ovl.storage("web")
	if st.Driver != overlayfsDriver || st.Fstype != "overlay" || st.Source != "overlay" {
		t.Errorf("storage = %v, want an overlay through the %s driver", st, overlayfsDriver)
	}
	if st.MountPoint != "/run/kata-containers/web/rootfs" || st.MountPoint != GuestContainerRootfs("web") {
		t.Errorf("mount point = %q, want the agent's container rootfs path", st.MountPoint)
	}
	want := []string{
		"lowerdir=/run/e/2:/run/e/0",
		"upperdir=/run/kata-containers/shared/containers/web/rw/fs",
		"workdir=/run/kata-containers/shared/containers/web/rw/work",
		"metacopy=off", "index=off", "volatile", "userxattr",
	}
	if !slices.Equal(st.Options, want) {
		t.Errorf("options = %v, want %v", st.Options, want)
	}
	// The guest's upperdir and workdir are the host's UpperWorkDirs, seen
	// through the <cid>/rw bind of their common parent.
	upper, work := UpperWorkDirs("/base", "web")
	if filepath.Base(upper) != filepath.Base(ovl.UpperDir) || filepath.Base(work) != filepath.Base(ovl.WorkDir) {
		t.Errorf("guest upper/work %q %q do not mirror host %q %q", ovl.UpperDir, ovl.WorkDir, upper, work)
	}
	if filepath.Dir(ovl.UpperDir) != filepath.Dir(ovl.WorkDir) {
		t.Errorf("upperdir %q and workdir %q must be siblings", ovl.UpperDir, ovl.WorkDir)
	}
}

// A layer mount names the pmem slot its image occupies in the VM config, not
// the layer's own index: the guest numbers /dev/pmem* by slot.
func TestEROFSLayerMount(t *testing.T) {
	m := EROFSLayerMount(3, 4)
	if m.Device != "/dev/pmem4" || m.Fstype != "erofs" || !slices.Equal(m.Options, []string{"ro", "dax"}) ||
		m.MountPoint != "/run/e/3" {
		t.Errorf("EROFSLayerMount(3, 4) = %+v", m)
	}
}

// mount(2) copies at most a page of options, so a max-depth Docker image
// (127 layers) even at the top end of the VM-wide layer budget (1,302) with
// the longest container ID fits in one page.
func TestGuestOverlayMountOptionsFitInAPage(t *testing.T) {
	const (
		vmBudget      = 1302 // ateworker-microvm's maxEROFSLayers
		imageLayerCap = 127
		pageSize      = 4096
	)
	lowers := make([]string, imageLayerCap)
	for i := range lowers {
		lowers[i] = EROFSLayerMountPoint(vmBudget - 1 - i)
	}
	cid := ocispec.GuestContainerID(strings.Repeat("c", 63))
	if n := NewGuestOverlay(cid, lowers).MountOptionsLen(); n > pageSize {
		t.Errorf("mount options at %d lowers with a %d-character id are %d bytes, want under %d", imageLayerCap, len(cid), n, pageSize)
	}
}
