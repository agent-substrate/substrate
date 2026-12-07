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
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"

	"golang.org/x/sys/unix"

	"go.ate.dev/substrate/internal/mountutil"
	"go.ate.dev/substrate/internal/nodepath"
	"go.ate.dev/substrate/internal/roottest"
)

func TestIsSandboxProcess(t *testing.T) {
	const id = "0e16c0fa-5c06-4b48-8742-4068635c08c1"
	// atelet stages each actor's VMM under that actor's own directory.
	staged := nodepath.ActorsDir + "/" + id + "/sandbox-assets/cloud-hypervisor"
	const other = "7d3b1a9c-2e4f-4a6b-9c8d-0f1e2d3c4b5a"
	otherStaged := nodepath.ActorsDir + "/" + other + "/sandbox-assets/cloud-hypervisor"
	argv := func(args ...string) string { return strings.Join(args, "\x00") + "\x00" }
	for _, tc := range []struct {
		name    string
		cmdline string
		exe     string
		want    bool
	}{
		{"staged VMM", argv(staged, "--api-socket", "/run/vc/vm/"+id+"/clh-api.sock"), staged, true},
		{"staged virtiofsd", argv(staged, "--socket-path=/run/vc/vm/"+id+"/virtiofsd.sock"), staged, true},
		{"VMM by name", argv("cloud-hypervisor", "--api-socket", "/run/vc/vm/"+id+"/clh-api.sock"), "/usr/bin/cloud-hypervisor", true},
		{"another sandbox", argv(otherStaged, "--api-socket", "/run/vc/vm/"+other+"/clh-api.sock"), otherStaged, false},
		{"another sandbox's VMM naming the id", argv(otherStaged, "--api-socket", "/run/vc/vm/"+other+"/clh-api.sock", "--log", "/tmp/"+id), otherStaged, false},
		{"unrelated process naming the id", argv("/bin/sh", "-c", "echo "+id), "/bin/busybox", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := isSandboxProcess(id, tc.cmdline, tc.exe); got != tc.want {
				t.Errorf("isSandboxProcess() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestCleanupSandboxDirs_AbsentSkipsUnmount(t *testing.T) {
	tmp := t.TempDir()
	const id = "actor-absent"
	dirs := []string{
		filepath.Join(tmp, "shared-sandboxes", id),
		filepath.Join(tmp, "vc-vm", id),
	}
	unmountFn := func(d string) error {
		t.Fatalf("unexpected unmount call for absent dir %q", d)
		return nil
	}
	cleanupSandboxDirs(context.Background(), id, dirs, true, filepath.Join(tmp, "proc"), unmountFn)
}

func TestCleanupSandboxDirs_RemovesPresentUnmountedDirs(t *testing.T) {
	tmp := t.TempDir()
	const id = "actor-clean"
	sharedDir := filepath.Join(tmp, "shared-sandboxes", id)
	vmDir := filepath.Join(tmp, "vc-vm", id)
	dirs := []string{sharedDir, vmDir}

	for _, sub := range []string{
		filepath.Join(sharedDir, "shared", "c_main", "rootfs", "etc"),
		filepath.Join(sharedDir, "shared", "c_main", "volumes", "agent", "bin"),
		filepath.Join(sharedDir, "shared", "durable", "vol0"),
		filepath.Join(sharedDir, "shared", "csi", "vol1"),
		filepath.Join(sharedDir, "shared", "system-info", "info"),
		vmDir,
	} {
		if err := os.MkdirAll(sub, 0o755); err != nil {
			t.Fatalf("MkdirAll(%q): %v", sub, err)
		}
	}
	if err := os.WriteFile(filepath.Join(vmDir, "virtiofsd.sock"), []byte("s"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	cleanupSandboxDirs(context.Background(), id, dirs, true, filepath.Join(tmp, "proc"), mountutil.UnmountAllUnder)
	for _, d := range dirs {
		if _, err := os.Stat(d); !os.IsNotExist(err) {
			t.Errorf("expected %q to be removed, stat err = %v", d, err)
		}
	}
}

func TestCleanupSandboxDirs_KeepsDirOnUnmountError(t *testing.T) {
	tmp := t.TempDir()
	const id = "actor-unmount-err"
	sharedDir := filepath.Join(tmp, "shared-sandboxes", id)
	vmDir := filepath.Join(tmp, "vc-vm", id)
	keepFile := filepath.Join(sharedDir, "shared", "keep.txt")
	if err := os.MkdirAll(filepath.Dir(keepFile), 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(keepFile, []byte("keep"), 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if err := os.MkdirAll(vmDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}

	unmountFn := func(d string) error {
		if d == sharedDir {
			return unix.EACCES
		}
		return nil
	}
	cleanupSandboxDirs(context.Background(), id, []string{sharedDir, vmDir}, true, filepath.Join(tmp, "proc"), unmountFn)

	if got, err := os.ReadFile(keepFile); err != nil || string(got) != "keep" {
		t.Errorf("ReadFile(%q) = %q (%v), want %q kept in place", keepFile, got, err, "keep")
	}
	if _, err := os.Stat(vmDir); !os.IsNotExist(err) {
		t.Errorf("expected %q to be removed, stat err = %v", vmDir, err)
	}
}

func TestCleanupSandboxDirs_ProcScan(t *testing.T) {
	const id = "actor-proc-scan"
	for _, tc := range []struct {
		name         string
		cgroupKilled bool
		wantKilled   bool
	}{
		{name: "cgroupKilled skips scan", cgroupKilled: true, wantKilled: false},
		{name: "absent dirs still scan when cgroup not killed", cgroupKilled: false, wantKilled: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tmp := t.TempDir()
			absentDirs := []string{
				filepath.Join(tmp, "shared-sandboxes", id),
				filepath.Join(tmp, "vc-vm", id),
			}
			cmd := exec.Command("cat")
			stdin, err := cmd.StdinPipe()
			if err != nil {
				t.Fatalf("StdinPipe: %v", err)
			}
			if err := cmd.Start(); err != nil {
				t.Fatalf("Start: %v", err)
			}
			waited := false
			t.Cleanup(func() {
				_ = stdin.Close()
				if !waited {
					_ = cmd.Process.Kill()
					_ = cmd.Wait()
				}
			})

			procRoot := filepath.Join(tmp, "proc")
			pidDir := filepath.Join(procRoot, strconv.Itoa(cmd.Process.Pid))
			if err := os.MkdirAll(pidDir, 0o755); err != nil {
				t.Fatalf("MkdirAll: %v", err)
			}
			cmdline := "cloud-hypervisor\x00--api-socket\x00/run/vc/vm/" + id + "/clh-api.sock\x00"
			if err := os.WriteFile(filepath.Join(pidDir, "cmdline"), []byte(cmdline), 0o644); err != nil {
				t.Fatalf("WriteFile: %v", err)
			}
			if err := os.Symlink("/usr/bin/cloud-hypervisor", filepath.Join(pidDir, "exe")); err != nil {
				t.Fatalf("Symlink: %v", err)
			}

			unmountFn := func(d string) error {
				t.Fatalf("unexpected unmount call for absent dir %q", d)
				return nil
			}
			cleanupSandboxDirs(context.Background(), id, absentDirs, tc.cgroupKilled, procRoot, unmountFn)

			if tc.wantKilled {
				err := cmd.Wait()
				waited = true
				var exitErr *exec.ExitError
				if !errors.As(err, &exitErr) {
					t.Fatalf("Wait() = %v, want ExitError from SIGKILL", err)
				}
				ws, ok := exitErr.Sys().(syscall.WaitStatus)
				if !ok || !ws.Signaled() || ws.Signal() != unix.SIGKILL {
					t.Fatalf("child wait status = %v, want SIGKILL", exitErr.Sys())
				}
				return
			}
			if err := stdin.Close(); err != nil {
				t.Fatalf("stdin.Close: %v", err)
			}
			err = cmd.Wait()
			waited = true
			if err != nil {
				t.Fatalf("Wait() = %v, want clean exit (process should not have been killed)", err)
			}
		})
	}
}

func TestCleanupSandboxDirs_DetachesMountsBeforeRemove(t *testing.T) {
	roottest.Require(t, "mount/unmount")

	tmp := t.TempDir()
	const id = "actor-mounted"
	sharedDir := filepath.Join(tmp, "shared-sandboxes", id)
	vmDir := filepath.Join(tmp, "vc-vm", id)
	dirs := []string{sharedDir, vmDir}

	// Simulate atelet's durable-dir volume source on the host, bind-mounted
	// twice (stacked) into the sandbox's shared tree, plus container rootfs and
	// image volume bind mounts.
	durableSrc := filepath.Join(tmp, "atelet-durable")
	rootfsSrc := filepath.Join(tmp, "bundle-rootfs")
	volumeSrc := filepath.Join(tmp, "image-volume")
	for _, d := range []string{durableSrc, rootfsSrc, volumeSrc} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatalf("MkdirAll(%q): %v", d, err)
		}
	}
	durableFile := filepath.Join(durableSrc, "actor-data.txt")
	if err := os.WriteFile(durableFile, []byte("precious"), 0o644); err != nil {
		t.Fatalf("WriteFile(durableFile): %v", err)
	}

	durableMount := filepath.Join(sharedDir, "shared", "durable")
	rootfsMount := filepath.Join(sharedDir, "shared", "c_main", "rootfs")
	volumeMount := filepath.Join(sharedDir, "shared", "c_main", "volumes", "agent")
	for _, d := range []string{durableMount, rootfsMount, volumeMount, vmDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatalf("MkdirAll(%q): %v", d, err)
		}
	}
	for _, m := range []struct{ src, dst string }{
		{durableSrc, durableMount},
		{durableSrc, durableMount},
		{rootfsSrc, rootfsMount},
		{volumeSrc, volumeMount},
	} {
		if err := unix.Mount(m.src, m.dst, "", unix.MS_BIND, ""); err != nil {
			t.Fatalf("bind mount %q: %v", m.dst, err)
		}
		t.Cleanup(func() { _ = unix.Unmount(m.dst, unix.MNT_DETACH) })
	}

	// One sweep detaches stacked binds and removes both sandbox dirs.
	cleanupSandboxDirs(context.Background(), id, dirs, true, filepath.Join(tmp, "proc"), mountutil.UnmountAllUnder)

	for _, d := range dirs {
		if _, err := os.Stat(d); !os.IsNotExist(err) {
			t.Errorf("expected %q to be removed, stat err = %v", d, err)
		}
	}
	// The bind-mounted durable source data must remain untouched.
	if got, err := os.ReadFile(durableFile); err != nil || string(got) != "precious" {
		t.Errorf("durable source file after cleanupSandboxDirs = %q (%v), want \"precious\"", got, err)
	}
}
