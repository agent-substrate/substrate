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
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"

	"go.ate.dev/substrate/internal/mountutil"
	"go.ate.dev/substrate/internal/nodepath"
)

// CleanupSandboxState removes leftover host-side state for a sandbox id (the
// virtio-fs shared sandbox dir and the per-VM runtime dir), lazily unmounting
// anything still mounted underneath them first, and kills orphaned per-sandbox
// processes. ateworker owns the cloud-hypervisor boot directly (no kata shim, no
// containerd), so a failed Create does not fully self-clean; the deterministic
// sandbox id (= actor name) then collides on the next attempt: "listen unix
// .../virtiofsd.sock: bind: address already in use", "Could not bind mount
// .../shared/sandboxes/<id>/mounts", "directory not empty". Calling this
// before each run gives a clean slate.
//
// Removal is gated on the unmounting: the shared tree holds bind mounts whose
// SOURCES belong to someone else (the durable-dir and CSI volume dirs are
// atelet's — see BindIntoShare), and a RemoveAll that walks into a live bind
// deletes the actor's data through it. So a dir is removed only once every
// mount beneath it is known detached; otherwise it is left in place for the
// next sweep (the stagers tolerate a leftover dir — they unmount stale binds
// and reuse mountpoints).
//
// cgroupKilled may be true only when cgroup.KillActorLeaf succeeded for this
// actor. cloud-hypervisor and virtiofsd start in the actor's cgroup leaf, so
// the /proc scan for orphans is skipped when cgroupKilled is true. When
// cgroupKilled is false, the /proc scan runs even if neither sandbox dir
// exists.
func CleanupSandboxState(ctx context.Context, id string, cgroupKilled bool) {
	dirs := []string{
		filepath.Join("/run/kata-containers/shared/sandboxes", id),
		filepath.Join(vcVMDir, id),
	}
	cleanupSandboxDirs(ctx, id, dirs, cgroupKilled, "/proc", mountutil.UnmountAllUnder)
}

// cleanupSandboxDirs unmounts and removes the existing dirs and, unless
// cgroupKilled is true, kills orphaned processes for id under procRoot.
func cleanupSandboxDirs(ctx context.Context, id string, dirs []string, cgroupKilled bool, procRoot string, unmountFn func(string) error) {
	var existing []string
	for _, d := range dirs {
		if _, err := os.Lstat(d); !errors.Is(err, os.ErrNotExist) {
			existing = append(existing, d)
		}
	}
	if len(existing) > 0 {
		unmountAndRemove(ctx, existing, unmountFn)
	}
	if !cgroupKilled {
		killOrphanedSandboxProcesses(ctx, id, procRoot)
	}
}

// unmountAndRemove lazily detaches every mount at or beneath each dir using
// unmountFn and removes the dir only when unmounting returns nil.
func unmountAndRemove(ctx context.Context, dirs []string, unmountFn func(string) error) {
	for _, d := range dirs {
		if err := unmountFn(d); err != nil {
			slog.WarnContext(ctx, "Leaving sandbox dir in place: mounts under it were not all detached",
				slog.String("dir", d), slog.Any("err", err))
			continue
		}
		if err := os.RemoveAll(d); err != nil {
			slog.WarnContext(ctx, "Failed to remove leftover sandbox dir",
				slog.String("dir", d), slog.Any("err", err))
		}
	}
}

// killOrphanedSandboxProcesses scans procRoot and kills the per-sandbox
// processes (cloud-hypervisor / virtiofsd) left by a prior killed attempt: a
// canceled Create leaves the CH it spawned running (reparented to the init)
// holding guest RAM and stale sockets. Matched strictly by the sandbox id (an
// actor UUID) appearing in the cmdline, so nothing unrelated can match.
func killOrphanedSandboxProcesses(ctx context.Context, id, procRoot string) {
	entries, err := os.ReadDir(procRoot)
	if err != nil {
		return
	}
	for _, e := range entries {
		pid, perr := strconv.Atoi(e.Name())
		if perr != nil || pid == os.Getpid() {
			continue
		}
		cmdline, rerr := os.ReadFile(filepath.Join(procRoot, e.Name(), "cmdline"))
		if rerr != nil {
			continue
		}
		exe, _ := os.Readlink(filepath.Join(procRoot, e.Name(), "exe"))
		if isSandboxProcess(id, string(cmdline), exe) {
			if err := unix.Kill(pid, unix.SIGKILL); err != nil {
				slog.WarnContext(ctx, "Failed to kill orphaned sandbox process",
					slog.Int("pid", pid), slog.String("exe", exe), slog.Any("err", err))
			}
		}
	}
}

// isSandboxProcess reports whether a process is a VMM or virtiofsd serving the
// sandbox id. Both carry id in their socket paths. atelet stages their binaries
// under the actor's own directory, and the sandbox id is the actor UID, so an
// executable under an actor's directory settles it: this sandbox's if it is
// id's directory, another sandbox's otherwise, whatever the command line
// says. Only a binary from elsewhere is judged by its name.
func isSandboxProcess(id, cmdline, exe string) bool {
	if !strings.Contains(cmdline, id) {
		return false
	}
	if strings.HasPrefix(exe, nodepath.ActorsDir+"/") {
		return strings.HasPrefix(exe, nodepath.ActorSandboxAssetsDir(id)+"/")
	}
	argv0 := strings.SplitN(cmdline, "\x00", 2)[0]
	return strings.Contains(argv0, "cloud-hypervisor") || strings.Contains(argv0, "virtiofsd")
}
