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

package pid1

import (
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"runtime"
	"strconv"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

// With helperMaxProcsEnv set, the test binary stands in for a worker binary.
const (
	helperMaxProcsEnv = "PID1_TEST_MAX_PROCS"
	helperInitPIDEnv  = "PID1_TEST_INIT_PID"
)

func TestMain(m *testing.M) {
	maxProcs, ok := os.LookupEnv(helperMaxProcsEnv)
	if !ok {
		os.Exit(m.Run())
	}
	pid := strconv.Itoa(os.Getpid())
	if _, ok := os.LookupEnv(helperInitPIDEnv); !ok {
		os.Setenv(helperInitPIDEnv, pid)
	}
	if os.Getenv(helperInitPIDEnv) != pid {
		fmt.Printf("child=%d host=%d", runtime.GOMAXPROCS(0), HostProcs())
		return
	}
	fmt.Printf("init=%d ", runtime.GOMAXPROCS(0))
	n, err := strconv.Atoi(maxProcs)
	if err != nil {
		panic(err)
	}
	exe, err := os.Executable()
	if err != nil {
		panic(err)
	}
	os.Exit(run(exe, os.Args, Options{MaxProcs: n}))
}

func TestRunMaxProcs(t *testing.T) {
	tests := []struct {
		name       string
		gomaxprocs string // of the init when it starts
		maxProcs   string
		want       string
	}{
		{name: "more than the cap", gomaxprocs: "16", maxProcs: "8", want: "init=16 init=1 child=8 host=16"},
		{name: "equal to the cap", gomaxprocs: "8", maxProcs: "8", want: "init=8 child=8 host=0"},
		{name: "less than the cap", gomaxprocs: "2", maxProcs: "8", want: "init=2 child=2 host=0"},
		{name: "no cap", gomaxprocs: "16", maxProcs: "0", want: "init=16 child=16 host=0"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cmd := exec.Command(os.Args[0])
			cmd.Env = append(os.Environ(), "GOMAXPROCS="+tc.gomaxprocs, helperMaxProcsEnv+"="+tc.maxProcs,
				// Under -race, every process otherwise sleeps a second as it exits.
				"GORACE=atexit_sleep_ms=0")
			out, err := cmd.Output()
			if err != nil {
				t.Fatalf("running the init: %v", err)
			}
			if got := string(out); got != tc.want {
				t.Errorf("GOMAXPROCS: got %q, want %q", got, tc.want)
			}
		})
	}
}

func TestSuperviseReturnsExitCode(t *testing.T) {
	if got := supervise("/bin/sh", []string{"sh", "-c", "exit 3"}, os.Environ()); got != 3 {
		t.Fatalf("supervise = %d, want 3", got)
	}
}

func TestSuperviseReturnsSignalExitCode(t *testing.T) {
	if got := supervise("/bin/sh", []string{"sh", "-c", "kill -KILL $$"}, os.Environ()); got != 128+9 {
		t.Fatalf("supervise = %d, want %d", got, 128+9)
	}
}

func TestSuperviseReapsOrphans(t *testing.T) {
	// The inner sh is orphaned to us and exits while the child still runs.
	if got := supervise("/bin/sh", []string{"sh", "-c", "(sh -c 'exit 0' &); sleep 0.5"}, os.Environ()); got != 0 {
		t.Fatalf("supervise = %d, want 0", got)
	}
	var status unix.WaitStatus
	if pid, err := unix.Wait4(-1, &status, unix.WNOHANG, nil); err != unix.ECHILD {
		t.Fatalf("Wait4 = (%d, %v), want ECHILD: a child was left unreaped", pid, err)
	}
}

func TestSuperviseForwardsSignals(t *testing.T) {
	// Keep SIGTERM from killing the test before supervise subscribes.
	ignore := make(chan os.Signal, 1)
	signal.Notify(ignore, unix.SIGTERM)
	defer signal.Stop(ignore)

	done := make(chan int)
	go func() { done <- supervise("/bin/sh", []string{"sh", "-c", "exec sleep 30"}, os.Environ()) }()
	// Repeated, since the first may land before supervise subscribes.
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	timeout := time.After(10 * time.Second)
	for {
		select {
		case got := <-done:
			if got != 128+int(unix.SIGTERM) {
				t.Fatalf("supervise = %d, want %d", got, 128+int(unix.SIGTERM))
			}
			return
		case <-tick.C:
			_ = unix.Kill(unix.Getpid(), unix.SIGTERM)
		case <-timeout:
			t.Fatal("SIGTERM was not forwarded to the child")
		}
	}
}
