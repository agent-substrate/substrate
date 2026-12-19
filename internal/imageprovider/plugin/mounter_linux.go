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

package plugin

import (
	"errors"
	"fmt"
	"strings"

	"golang.org/x/sys/unix"
)

// systemMounter is the default Mounter.
type systemMounter struct{}

// overlayConfig returns the fsconfig(2) string settings for a read-only
// overlay of lowerDirs, top layer first. It adds one "lowerdir+" per layer,
// since mount(2) takes all options in one page, which layer paths fill at a
// few dozen layers.
func overlayConfig(lowerDirs []string) [][2]string {
	cfg := make([][2]string, len(lowerDirs))
	for i, dir := range lowerDirs {
		cfg[i] = [2]string{"lowerdir+", dir}
	}
	return cfg
}

// MountOverlay mounts the overlay with the new mount API. "lowerdir+" needs
// Linux 6.7, or 6.6.23 where it was backported.
func (systemMounter) MountOverlay(lowerDirs []string, target string) error {
	fsfd, err := unix.Fsopen("overlay", unix.FSOPEN_CLOEXEC)
	if err != nil {
		return fmt.Errorf("opening an overlay fs context: %w", err)
	}
	defer unix.Close(fsfd)
	for _, kv := range overlayConfig(lowerDirs) {
		if err := unix.FsconfigSetString(fsfd, kv[0], kv[1]); err != nil {
			return fmt.Errorf("setting overlay %s=%q: %w%s", kv[0], kv[1], err, fsContextLog(fsfd))
		}
	}
	if err := unix.FsconfigCreate(fsfd); err != nil {
		return fmt.Errorf("creating overlay superblock: %w%s", err, fsContextLog(fsfd))
	}
	mfd, err := unix.Fsmount(fsfd, unix.FSMOUNT_CLOEXEC, unix.MOUNT_ATTR_RDONLY)
	if err != nil {
		return fmt.Errorf("creating overlay mount: %w%s", err, fsContextLog(fsfd))
	}
	defer unix.Close(mfd)
	if err := unix.MoveMount(mfd, "", unix.AT_FDCWD, target, unix.MOVE_MOUNT_F_EMPTY_PATH); err != nil {
		return fmt.Errorf("attaching overlay at %s: %w", target, err)
	}
	return nil
}

// fsContextLog reads the messages the kernel queued on an fs context, which
// say which option it rejected and why, for appending to an error.
func fsContextLog(fsfd int) string {
	var msgs []string
	buf := make([]byte, 1024)
	for range 8 {
		n, err := unix.Read(fsfd, buf)
		if err != nil || n <= 0 {
			break
		}
		msgs = append(msgs, strings.TrimSpace(string(buf[:n])))
	}
	if len(msgs) == 0 {
		return ""
	}
	return " (kernel: " + strings.Join(msgs, "; ") + ")"
}

func (systemMounter) BindReadOnly(source, target string) error {
	// Open a detached bind clone, mark it read-only before attaching, and
	// attach atomically so shared mount roots never observe a writable window
	// and existing VFS mount attributes (nosuid, nodev, noexec) are preserved.
	mfd, err := unix.OpenTree(unix.AT_FDCWD, source, unix.OPEN_TREE_CLONE|unix.OPEN_TREE_CLOEXEC)
	if err != nil {
		return fmt.Errorf("opening bind mount tree for %s: %w", source, err)
	}
	defer unix.Close(mfd)
	if err := unix.MountSetattr(mfd, "", unix.AT_EMPTY_PATH, &unix.MountAttr{Attr_set: unix.MOUNT_ATTR_RDONLY}); err != nil {
		return fmt.Errorf("making bind mount %s read-only: %w", source, err)
	}
	if err := unix.MoveMount(mfd, "", unix.AT_FDCWD, target, unix.MOVE_MOUNT_F_EMPTY_PATH); err != nil {
		return fmt.Errorf("attaching bind mount at %s: %w", target, err)
	}
	return nil
}

func (systemMounter) Unmount(target string) error {
	err := unix.Unmount(target, unix.MNT_DETACH)
	if err == nil || errors.Is(err, unix.EINVAL) || errors.Is(err, unix.ENOENT) {
		return nil
	}
	return fmt.Errorf("unmounting %s: %w", target, err)
}
