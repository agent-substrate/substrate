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

package selfseccomp

import (
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"sync"
	"testing"

	"golang.org/x/sys/unix"
)

const kernelTestEnv = "ATE_SELFSECCOMP_KERNEL_TEST"

// TestInstallKernel installs the filter in a subprocess so the permanent
// kernel filter does not affect the parent test runner. It verifies that
// allowed/denied syscalls (including socket domain filtering) behave as
// expected on the real kernel and that TSYNC propagates the filter to OS
// threads that already existed before Install ran.
func TestInstallKernel(t *testing.T) {
	cmd := exec.Command(os.Args[0], "-test.run=^TestInstallKernelHelper$")
	cmd.Env = append(os.Environ(), kernelTestEnv+"=1")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("subprocess failed: %v\n%s", err, out)
	}
}

func TestInstallKernelHelper(t *testing.T) {
	if os.Getenv(kernelTestEnv) != "1" {
		t.Skip("helper subprocess for TestInstallKernel")
	}

	const numThreads = 8
	var (
		ready   sync.WaitGroup
		done    sync.WaitGroup
		recheck = make(chan struct{})
		errCh   = make(chan error, numThreads)
	)
	ready.Add(numThreads)
	done.Add(numThreads)

	// Start threads before Install to exercise SECCOMP_FILTER_FLAG_TSYNC;
	// threads started after Install inherit the filter automatically via clone.
	for i := range numThreads {
		go func(id int) {
			runtime.LockOSThread()
			defer runtime.UnlockOSThread()
			defer done.Done()

			ready.Done()
			<-recheck

			if err := checkFiltered(); err != nil {
				errCh <- fmt.Errorf("thread %d: %w", id, err)
			}
		}(i)
	}
	ready.Wait()

	_, _, ioUringSetupErrno = unix.Syscall(unix.SYS_IO_URING_SETUP, 0, 0, 0)
	_, _, bpfObjInfoErrno = unix.Syscall(unix.SYS_BPF, unix.BPF_OBJ_GET_INFO_BY_FD, 0, 0)
	if err := Install(); err != nil {
		t.Fatalf("Install: %v", err)
	}
	if err := checkFiltered(); err != nil {
		t.Fatalf("calling thread: %v", err)
	}

	close(recheck)
	done.Wait()
	close(errCh)
	for err := range errCh {
		t.Error(err)
	}
}

// ioUringSetupErrno is what io_uring_setup(0, NULL) returned before Install.
var ioUringSetupErrno unix.Errno

// bpfObjInfoErrno is what bpf(BPF_OBJ_GET_INFO_BY_FD, NULL, 0) returned before
// Install.
var bpfObjInfoErrno unix.Errno

func checkFiltered() error {
	if _, _, errno := unix.Syscall(unix.SYS_GETPID, 0, 0, 0); errno != 0 {
		return fmt.Errorf("getpid returned %v, want 0", errno)
	}
	if _, _, errno := unix.Syscall(unix.SYS_BPF, unix.BPF_MAP_CREATE, 0, 0); errno != unix.EPERM {
		return fmt.Errorf("bpf(BPF_MAP_CREATE) returned %v, want EPERM", errno)
	}
	// An allowed bpf command reaches the kernel, so it fails as it did before
	// Install.
	if _, _, errno := unix.Syscall(unix.SYS_BPF, unix.BPF_OBJ_GET_INFO_BY_FD, 0, 0); errno != bpfObjInfoErrno {
		return fmt.Errorf("bpf(BPF_OBJ_GET_INFO_BY_FD) returned %v, want %v as before Install", errno, bpfObjInfoErrno)
	}
	// io_uring_setup reaches the kernel, so it fails as it did before Install
	// (EINVAL for zero entries, or EPERM if kernel.io_uring_disabled is set).
	// io_uring_enter is denied.
	if _, _, errno := unix.Syscall(unix.SYS_IO_URING_SETUP, 0, 0, 0); errno != ioUringSetupErrno {
		return fmt.Errorf("io_uring_setup returned %v, want %v as before Install", errno, ioUringSetupErrno)
	}
	if _, _, errno := unix.Syscall6(unix.SYS_IO_URING_ENTER, ^uintptr(0), 0, 0, 0, 0, 0); errno != unix.EPERM {
		return fmt.Errorf("io_uring_enter returned %v, want EPERM", errno)
	}
	// A syscall number above the highest known one gets ENOSYS.
	if _, _, errno := unix.Syscall(uintptr(maxKnownSyscallByArch[runtime.GOARCH]+1), 0, 0, 0); errno != unix.ENOSYS {
		return fmt.Errorf("syscall %d returned %v, want ENOSYS", maxKnownSyscallByArch[runtime.GOARCH]+1, errno)
	}
	fd, err := unix.Socket(unix.AF_INET, unix.SOCK_STREAM, 0)
	if err != nil {
		return fmt.Errorf("socket(AF_INET) returned %v, want success", err)
	}
	_ = unix.Close(fd)

	if fd, err := unix.Socket(unix.AF_VSOCK, unix.SOCK_STREAM, 0); err != unix.EPERM {
		if err == nil {
			_ = unix.Close(fd)
		}
		return fmt.Errorf("socket(AF_VSOCK) returned %v, want EPERM", err)
	}
	return nil
}

func TestPlan(t *testing.T) {
	for _, tt := range []struct {
		name                     string
		isPID1, marked, filtered bool
		install, keepMarker      bool
	}{
		{"PID 1 at start", true, false, false, true, true},
		{"PID 1 after its GOMAXPROCS re-exec", true, true, true, false, true},
		{"worker started by PID 1", false, true, true, false, false},
		{"marker set without a filter", false, true, false, true, false},
		{"PID 1 with a marker but no filter", true, true, false, true, true},
		{"process outside a worker", false, false, false, true, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			install, keep := plan(tt.isPID1, tt.marked, tt.filtered)
			if install != tt.install || keep != tt.keepMarker {
				t.Errorf("plan(%v, %v, %v) = %v, %v, want %v, %v", tt.isPID1, tt.marked, tt.filtered, install, keep, tt.install, tt.keepMarker)
			}
		})
	}
}

func TestSeccompResult(t *testing.T) {
	if err := seccompResult(0, 0); err != nil {
		t.Errorf("seccompResult(0, 0) = %v, want nil", err)
	}
	if err := seccompResult(1234, 0); err == nil {
		t.Error("seccompResult(1234, 0) = nil, want an error for the thread TSYNC could not sync")
	}
	if err := seccompResult(0, unix.EINVAL); err == nil {
		t.Error("seccompResult(0, EINVAL) = nil, want an error")
	}
}
