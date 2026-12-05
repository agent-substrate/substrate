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

// Package pid1 runs a minimal init as PID 1 so worker doesn't have to.
//
// PID 1 inherits every orphan (e.g. the runsc sandbox once `runsc create`
// exits) and must reap them with wait4(-1), which races os/exec for the exit
// status of worker's own subprocesses. The init re-executes the binary as its
// only child, reaps everything, and exits with the child's status.
package pid1

import (
	"fmt"
	"os"
	"os/signal"
	"runtime"
	"slices"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"
)

// forwarded are the signals passed through to worker.
var forwarded = []os.Signal{
	unix.SIGTERM, unix.SIGINT, unix.SIGHUP, unix.SIGQUIT, unix.SIGUSR1, unix.SIGUSR2,
}

// hostProcsEnv holds the Go runtime's initial (default) GOMAXPROCS.
// When re-executing with GOMAXPROCS=1, we preserve the Go runtime's prior
// default using this env variable.
const hostProcsEnv = "ATE_HOST_GOMAXPROCS"

// HostProcs returns GOMAXPROCS as the Go runtime would have set it without
// the cap. Returns 0 if uncapped.
func HostProcs() int {
	n, err := strconv.Atoi(os.Getenv(hostProcsEnv))
	if err != nil {
		return 0 // GOMAXPROCS wasn't capped
	}
	return n
}

// Options configures RunIfPID1.
type Options struct {
	// MaxProcs caps GOMAXPROCS on a host where the Go runtime would start
	// with more than MaxProcs otherwise. Zero means no cap.
	MaxProcs int
}

// RunIfPID1 runs the init and exits if the process is PID 1, and otherwise
// returns. Call it early in main, before starting any work: the worker mains
// only parse flags and install their seccomp filter (internal/selfseccomp)
// first, so PID 1 and the child it starts run under that filter.
func RunIfPID1(opts Options) {
	if os.Getpid() != 1 {
		return
	}
	exe, err := os.Executable()
	if err != nil {
		fmt.Fprintf(os.Stderr, "pid1: finding the executable: %v\n", err)
		os.Exit(1)
	}
	os.Exit(run(exe, os.Args, opts))
}

// run is the init. It returns the exit code of the child it starts from path.
func run(path string, argv []string, opts Options) int {
	env := os.Environ()
	if opts.MaxProcs > 0 {
		if os.Getenv(hostProcsEnv) != "" {
			env = append(withoutEnv(env, "GOMAXPROCS"), fmt.Sprintf("GOMAXPROCS=%d", opts.MaxProcs))
		} else if n := runtime.GOMAXPROCS(0); n > opts.MaxProcs {
			// Only exec drops the threads this runtime has already started.
			env = append(withoutEnv(env, "GOMAXPROCS"), "GOMAXPROCS=1", fmt.Sprintf("%s=%d", hostProcsEnv, n))
			err := unix.Exec(path, argv, env)
			fmt.Fprintf(os.Stderr, "pid1: re-executing %s: %v\n", path, err)
			return 1
		}
	}
	return supervise(path, argv, env)
}

// withoutEnv returns env without the variables named.
func withoutEnv(env []string, names ...string) []string {
	return slices.DeleteFunc(env, func(e string) bool {
		name, _, _ := strings.Cut(e, "=")
		return slices.Contains(names, name)
	})
}

// supervise starts path as a child with env, reaps until it exits, and returns
// its exit code.
func supervise(path string, argv, env []string) int {
	// A no-op as PID 1, but it lets tests run this as an ordinary process.
	if err := unix.Prctl(unix.PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0); err != nil {
		fmt.Fprintf(os.Stderr, "pid1: setting child subreaper: %v\n", err)
		return 1
	}

	// Subscribe before starting the child so no exit goes unnoticed.
	sigs := make(chan os.Signal, 32)
	signal.Notify(sigs, append([]os.Signal{unix.SIGCHLD}, forwarded...)...)
	defer signal.Stop(sigs)

	child, err := os.StartProcess(path, argv, &os.ProcAttr{
		Env:   env,
		Files: []*os.File{os.Stdin, os.Stdout, os.Stderr},
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "pid1: starting %s: %v\n", path, err)
		return 1
	}

	for sig := range sigs {
		if sig != unix.SIGCHLD {
			_ = child.Signal(sig)
		}
		// Reap after every signal: os/signal drops signals when sigs is full,
		// so the SIGCHLD for the child's exit may never arrive.
		if status, exited := reap(child.Pid); exited {
			return exitCode(status)
		}
	}
	panic("unreachable")
}

// reap collects every exited child and reports whether pid was among them.
// SIGCHLD coalesces, so one signal may stand for several exits.
func reap(pid int) (unix.WaitStatus, bool) {
	var childStatus unix.WaitStatus
	childExited := false
	for {
		var status unix.WaitStatus
		got, err := unix.Wait4(-1, &status, unix.WNOHANG, nil)
		if err == unix.EINTR {
			continue
		}
		if err != nil || got <= 0 {
			return childStatus, childExited
		}
		if got == pid {
			childStatus, childExited = status, true
		}
	}
}

// exitCode maps a wait status to a shell-style exit code.
func exitCode(status unix.WaitStatus) int {
	if status.Signaled() {
		return 128 + int(status.Signal())
	}
	return status.ExitStatus()
}
