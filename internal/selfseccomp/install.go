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
	"bufio"
	"bytes"
	"fmt"
	"os"
	"runtime"
	"unsafe"

	"golang.org/x/sys/unix"
)

const installedEnv = "_ATE_SELFSECCOMP_INSTALLED"

// InstallOnce installs the worker seccomp filter once per worker container.
//
// PID 1 installs the filter and sets installedEnv, which pid1.RunIfPID1 passes
// to the child it starts from the same binary. That child, and PID 1 itself
// if it re-executes to cap GOMAXPROCS, inherit the filter, so they find the
// marker and skip installing a second one. The child then unsets the marker,
// so the runtimes it starts never see it. Any other process installs the
// filter. The marker is only trusted when the kernel reports the process is
// already in seccomp filter mode, so setting it in the environment alone
// cannot skip the filter. The kernel does not say whose filter it is: this
// relies on worker pods running Unconfined, so that the only filter a worker
// can inherit is its own.
func InstallOnce() error {
	marked := os.Getenv(installedEnv) == "1"
	filtered := false
	if marked {
		var err error
		if filtered, err = inFilterMode(); err != nil {
			return err
		}
	}
	install, keepMarker := plan(os.Getpid() == 1, marked, filtered)
	if install {
		if err := Install(); err != nil {
			return err
		}
	}
	if keepMarker {
		return os.Setenv(installedEnv, "1")
	}
	return os.Unsetenv(installedEnv)
}

// plan decides whether InstallOnce installs the filter and whether it leaves
// installedEnv set: only PID 1 keeps the marker, for the child it starts.
func plan(isPID1, marked, filtered bool) (install, keepMarker bool) {
	return !(marked && filtered), isPID1
}

// inFilterMode reports whether /proc/self/status shows seccomp filter mode.
func inFilterMode() (bool, error) {
	status, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return false, fmt.Errorf("reading /proc/self/status: %w", err)
	}
	sc := bufio.NewScanner(bytes.NewReader(status))
	for sc.Scan() {
		if v, ok := bytes.CutPrefix(sc.Bytes(), []byte("Seccomp:")); ok {
			return string(bytes.TrimSpace(v)) == "2", nil
		}
	}
	return false, fmt.Errorf("/proc/self/status has no Seccomp field")
}

// Install compiles and installs the seccomp-bpf filter for runtime.GOARCH
// across all existing OS threads using SECCOMP_FILTER_FLAG_TSYNC. It sets
// PR_SET_NO_NEW_PRIVS first so unprivileged callers can install the filter too.
func Install() error {
	filter, err := compile(runtime.GOARCH)
	if err != nil {
		return fmt.Errorf("compiling seccomp filter for %s: %w", runtime.GOARCH, err)
	}
	if len(filter) > unix.BPF_MAXINSNS {
		return fmt.Errorf("seccomp filter has %d instructions, limit is %d", len(filter), unix.BPF_MAXINSNS)
	}
	// PR_SET_NO_NEW_PRIVS is per thread and seccomp(2) checks it on the
	// calling thread, so both calls must run on the same OS thread.
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	if err := unix.Prctl(unix.PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0); err != nil {
		return fmt.Errorf("prctl(PR_SET_NO_NEW_PRIVS): %w", err)
	}
	prog := unix.SockFprog{
		Len:    uint16(len(filter)),
		Filter: &filter[0],
	}
	r1, _, errno := unix.Syscall(unix.SYS_SECCOMP,
		unix.SECCOMP_SET_MODE_FILTER,
		unix.SECCOMP_FILTER_FLAG_TSYNC,
		uintptr(unsafe.Pointer(&prog)))
	runtime.KeepAlive(filter)
	runtime.KeepAlive(prog)
	return seccompResult(r1, errno)
}

// seccompResult turns the result of seccomp(SECCOMP_SET_MODE_FILTER, TSYNC)
// into an error. When TSYNC cannot sync a thread, the kernel attaches
// no filter, sets no errno and returns that thread's ID, so a nonzero r1 is a
// failure too.
func seccompResult(r1 uintptr, errno unix.Errno) error {
	if errno != 0 {
		return fmt.Errorf("seccomp(SECCOMP_SET_MODE_FILTER, TSYNC): %w", errno)
	}
	if r1 != 0 {
		return fmt.Errorf("seccomp(SECCOMP_SET_MODE_FILTER, TSYNC): thread %d could not be synced, no filter installed", r1)
	}
	return nil
}
