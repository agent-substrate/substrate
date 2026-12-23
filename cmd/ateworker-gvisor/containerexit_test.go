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

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"go.ate.dev/substrate/internal/actorlock"
	"go.ate.dev/substrate/internal/actorlog"
	"go.ate.dev/substrate/internal/ateattr"
	"go.ate.dev/substrate/internal/ocispec"
	"go.ate.dev/substrate/internal/proto/ateworkerpb"
)

type fakeExitReader struct {
	status   string
	stateErr error
	code     int32
	waitErr  error
	// hold, if set, blocks cmdState until it is closed. running counts the
	// calls that wait on it.
	hold    chan struct{}
	running atomic.Int32
}

func (f *fakeExitReader) cmdState(context.Context, string) (string, error) {
	if f.hold != nil {
		f.running.Add(1)
		<-f.hold
		f.running.Add(-1)
	}
	return f.status, f.stateErr
}

func (f *fakeExitReader) cmdExitCode(context.Context, string) (int32, error) {
	return f.code, f.waitErr
}

// exitService hosts testActor on a service that logs to w.
func exitService(w io.Writer) (*AteWorkerService, *hostedActor) {
	hosted := &hostedActor{attribution: testActor}
	s := &AteWorkerService{
		locks:       actorlock.New(),
		actors:      map[string]*hostedActor{testActor.UID: hosted},
		actorLogger: actorlog.NewActorLogger(w, false),
		exitChecks:  make(chan struct{}, containerExitChecks),
	}
	return s, hosted
}

// liveSandbox pins a process that runs until the test ends as the actor's
// sandbox.
func liveSandbox(t *testing.T, h *hostedActor) {
	t.Helper()
	cmd := exec.Command("sleep", "600")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})
	actorDirs := &ateworkerpb.ActorDirs{RootDir: t.TempDir()}
	if err := os.MkdirAll(pidFileDir(actorDirs), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(pidFilePath(actorDirs, ocispec.SandboxID), []byte(strconv.Itoa(cmd.Process.Pid)), 0o600); err != nil {
		t.Fatal(err)
	}
	sandbox, err := openSandboxProcess(actorDirs)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(sandbox.Close)
	h.sandbox = sandbox
}

// deadSandbox pins a process that has exited as the actor's sandbox.
func deadSandbox(t *testing.T, h *hostedActor) {
	t.Helper()
	sandbox, err := openSandboxProcess(exitingSandbox(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(sandbox.Close)
	if err := sandbox.waitExited(context.Background(), sandboxExitTimeout); err != nil {
		t.Fatal(err)
	}
	h.sandbox = sandbox
}

func TestContainerOutputEndedLogsExit(t *testing.T) {
	for _, tc := range []struct {
		name     string
		rcmd     *fakeExitReader
		wantCode any // nil means the key is absent
	}{
		{"exit code", &fakeExitReader{status: containerStopped, code: 137}, float64(137)},
		{"clean exit", &fakeExitReader{status: containerStopped}, float64(0)},
		{"no exit code", &fakeExitReader{status: containerStopped, waitErr: errors.New("wait failed")}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			s, hosted := exitService(&buf)
			liveSandbox(t, hosted)
			s.containerOutputEnded(hosted, tc.rcmd, "app")
			var record map[string]any
			if err := json.Unmarshal(buf.Bytes(), &record); err != nil {
				t.Fatalf("log = %q, want one exit record: %v", buf.String(), err)
			}
			if got := record["message"]; got != actorlog.ContainerExitedMessage {
				t.Errorf("message = %v, want %q", got, actorlog.ContainerExitedMessage)
			}
			if got := record[string(ateattr.ActorExitedContainerNameKey)]; got != "app" {
				t.Errorf("container = %v, want app", got)
			}
			if got := record[string(ateattr.ProcessExitCodeKey)]; got != tc.wantCode {
				t.Errorf("exit code = %v, want %v", got, tc.wantCode)
			}
		})
	}
}

func TestContainerOutputEndedIgnores(t *testing.T) {
	stopped := &fakeExitReader{status: containerStopped}
	for _, tc := range []struct {
		name  string
		rcmd  *fakeExitReader
		setup func(*testing.T, *AteWorkerService, *hostedActor)
	}{
		{"container closed its output and still runs", &fakeExitReader{status: "running"}, nil},
		{"state unknown", &fakeExitReader{status: containerStopped, stateErr: errors.New("no state")}, nil},
		{"stopped by ateworker", stopped, func(_ *testing.T, _ *AteWorkerService, h *hostedActor) { h.stopping.Store(true) }},
		{"worker shutting down", stopped, func(_ *testing.T, s *AteWorkerService, _ *hostedActor) { s.shuttingDown.Store(true) }},
		{"actor no longer hosted", stopped, func(_ *testing.T, s *AteWorkerService, _ *hostedActor) { delete(s.actors, testActor.UID) }},
		{"actor hosted again", stopped, func(_ *testing.T, s *AteWorkerService, _ *hostedActor) {
			s.actors[testActor.UID] = &hostedActor{attribution: testActor}
		}},
		{"sandbox died", stopped, func(t *testing.T, _ *AteWorkerService, h *hostedActor) { deadSandbox(t, h) }},
		{"wait failed and the sandbox is not pinned", &fakeExitReader{status: containerStopped, waitErr: errors.New("wait failed")}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			s, hosted := exitService(&buf)
			if tc.setup != nil {
				tc.setup(t, s, hosted)
			}
			s.containerOutputEnded(hosted, tc.rcmd, "app")
			if buf.Len() != 0 {
				t.Errorf("log = %q, want no record", buf.String())
			}
		})
	}
}

// recordWriter sends each record the logger writes on a channel.
type recordWriter chan map[string]any

func (w recordWriter) Write(p []byte) (int, error) {
	var record map[string]any
	if err := json.Unmarshal(p, &record); err != nil {
		return 0, err
	}
	w <- record
	return len(p), nil
}

// TestStartContainerLogsOrder pins that the exit record comes after the
// container's last line, including a line with no newline.
func TestStartContainerLogsOrder(t *testing.T) {
	records := make(recordWriter, 2)
	s, hosted := exitService(records)
	pw, err := s.startContainerLogs(hosted, &fakeExitReader{status: containerStopped, code: 1}, "app", nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pw.WriteString("fatal: out of cheese"); err != nil {
		t.Fatal(err)
	}
	pw.Close()
	for _, want := range []string{"fatal: out of cheese", actorlog.ContainerExitedMessage} {
		select {
		case record := <-records:
			if got := record["message"]; got != want {
				t.Errorf("record = %v, want %q", got, want)
			}
		case <-time.After(30 * time.Second):
			t.Fatalf("no %q record", want)
		}
	}
}

// TestContainerExitChecksAreCapped pins that the worker runs no more than
// containerExitChecks checks at once when the containers of many actors exit
// together.
func TestContainerExitChecksAreCapped(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, _ := exitService(io.Discard)
		rcmd := &fakeExitReader{status: "running", hold: make(chan struct{})}
		// Each actor is hosted before a check starts: the checks read s.actors.
		var hosted []*hostedActor
		for i := range 3 * containerExitChecks {
			attribution := testActor
			attribution.UID = "actor-" + strconv.Itoa(i)
			h := &hostedActor{attribution: attribution}
			s.actors[attribution.UID] = h
			hosted = append(hosted, h)
		}
		for _, h := range hosted {
			go s.containerOutputEnded(h, rcmd, "app")
		}
		synctest.Wait()
		if got := rcmd.running.Load(); got != containerExitChecks {
			t.Errorf("checks that run at once = %d, want %d", got, containerExitChecks)
		}
		close(rcmd.hold)
		synctest.Wait()
		if got := len(s.exitChecks); got != 0 {
			t.Errorf("slots held after the checks = %d, want 0", got)
		}
	})
}

// TestContainerExitNotBlockedBySuspends pins that the pipes that a suspend
// closes do not hold the exit-check slots. A checkpoint holds the actor's lock
// and sets stopping before it stops the sandbox, so each of its containers'
// output ends while the lock is held.
func TestContainerExitNotBlockedBySuspends(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var buf bytes.Buffer
		s, crashed := exitService(&buf)
		stopped := &fakeExitReader{status: containerStopped, code: 1}
		ctx := context.Background()

		// containerExitChecks actors are in a checkpoint. Each is hosted
		// before a check starts: the checks read s.actors.
		var suspending []*hostedActor
		for i := range containerExitChecks {
			attribution := testActor
			attribution.UID = "suspending-" + strconv.Itoa(i)
			hosted := &hostedActor{attribution: attribution}
			s.actors[attribution.UID] = hosted
			if !s.locks.Lock(ctx, attribution.UID) {
				t.Fatal("cannot take the actor's lock")
			}
			hosted.stopping.Store(true)
			suspending = append(suspending, hosted)
		}
		// The output of each one's container ends.
		for _, hosted := range suspending {
			go s.containerOutputEnded(hosted, stopped, "app")
		}
		synctest.Wait()

		// A container of another actor exits. Nothing holds its lock.
		go s.containerOutputEnded(crashed, stopped, "app")
		synctest.Wait()
		if buf.Len() == 0 {
			t.Errorf("no exit record while %d other actors are in a checkpoint; exit-check slots held = %d", containerExitChecks, len(s.exitChecks))
		}

		for _, hosted := range suspending {
			s.locks.Unlock(hosted.attribution.UID)
		}
		synctest.Wait()
	})
}

// TestContainerExitChecksAgainUnderLock pins that a stop that starts while the
// check waits for the actor's lock gets no exit record.
func TestContainerExitChecksAgainUnderLock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var buf bytes.Buffer
		s, hosted := exitService(&buf)
		if !s.locks.Lock(context.Background(), testActor.UID) {
			t.Fatal("cannot take the actor's lock")
		}
		go s.containerOutputEnded(hosted, &fakeExitReader{status: containerStopped}, "app")
		synctest.Wait()
		hosted.stopping.Store(true)
		s.locks.Unlock(testActor.UID)
		synctest.Wait()
		if buf.Len() != 0 {
			t.Errorf("log = %q, want no record", buf.String())
		}
	})
}

// scriptRunsc is a runsc that prints output and exits with code.
func scriptRunsc(t *testing.T, output string, code int) *runsc {
	t.Helper()
	path := filepath.Join(t.TempDir(), "runsc")
	script := "#!/bin/sh\ncat <<'EOF'\n" + output + "\nEOF\nexit " + strconv.Itoa(code) + "\n"
	if err := os.WriteFile(path, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	return &runsc{path: path, actorDirs: testActorDirs, flags: mustFlagStore(t)}
}

func TestCmdState(t *testing.T) {
	got, err := scriptRunsc(t, `{"ociVersion":"1.2.1","id":"app","status":"stopped","pid":0}`, 0).cmdState(context.Background(), "app")
	if err != nil || got != containerStopped {
		t.Errorf("cmdState = %q, %v, want %q", got, err, containerStopped)
	}
	if _, err := scriptRunsc(t, "not json", 0).cmdState(context.Background(), "app"); err == nil {
		t.Error("cmdState took output that is not JSON")
	}
	if _, err := scriptRunsc(t, "", 1).cmdState(context.Background(), "app"); err == nil {
		t.Error("cmdState took a failed command")
	}
}

func TestCmdExitCode(t *testing.T) {
	got, err := scriptRunsc(t, `{"id":"app","exitStatus":137}`, 0).cmdExitCode(context.Background(), "app")
	if err != nil || got != 137 {
		t.Errorf("cmdExitCode = %d, %v, want 137", got, err)
	}
	got, err = scriptRunsc(t, `{"id":"app","exitStatus":0}`, 0).cmdExitCode(context.Background(), "app")
	if err != nil || got != 0 {
		t.Errorf("cmdExitCode = %d, %v, want 0", got, err)
	}
	for name, r := range map[string]*runsc{
		"no exit status": scriptRunsc(t, `{"id":"app"}`, 0),
		"failed command": scriptRunsc(t, "", 1),
	} {
		if _, err := r.cmdExitCode(context.Background(), "app"); err == nil {
			t.Errorf("cmdExitCode took %s", name)
		}
	}
}

func TestWatchContainerExit(t *testing.T) {
	tests := []struct {
		name      string
		code      int32
		waitErr   error
		logLine   string
		cancelCtx bool
		wantErr   string
	}{
		{
			name:    "non-zero exit with logs",
			code:    2,
			logLine: "flag provided but not defined: -invalid-flag-exit-immediately\n",
			wantErr: "exit status 2: flag provided but not defined: -invalid-flag-exit-immediately",
		},
		{
			name:    "non-zero exit without logs",
			code:    137,
			wantErr: "exit status 137",
		},
		{
			name:    "zero exit before wakeup probe",
			code:    0,
			wantErr: "exit status 0 before wakeup probe succeeded",
		},
		{
			name:    "zero exit with logs",
			code:    0,
			logLine: "exiting cleanly\n",
			wantErr: "exit status 0 before wakeup probe succeeded: exiting cleanly",
		},
		{
			name:    "wait error with active context",
			waitErr: errors.New("wait failed"),
			wantErr: "wait failed",
		},
		{
			name:    "wait error with logs",
			waitErr: errors.New("wait failed"),
			logLine: "out of memory\n",
			wantErr: "wait failed: out of memory",
		},
		{
			name:      "wait error when context canceled",
			waitErr:   errors.New("signal: killed"),
			cancelCtx: true,
			wantErr:   "",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			logger := actorlog.NewActorLogger(io.Discard, false)
			tail := actorlog.NewLogTail()
			logger.WrapContainerLogsWithTail(strings.NewReader(tc.logLine), testActor, "counter", "", tail)

			rcmd := &fakeExitReader{code: tc.code, waitErr: tc.waitErr}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if tc.cancelCtx {
				cancel()
			}

			err := watchContainerExit(ctx, rcmd, "counter", tail)
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("watchContainerExit = %v, want nil", err)
				}
				return
			}
			if err == nil || err.Error() != tc.wantErr {
				t.Errorf("watchContainerExit = %v, want %q", err, tc.wantErr)
			}
		})
	}
}

// TestContainerOutputEndedWaitsForBoot verifies that containers closing stdout
// during RunWorkload or RestoreWorkload do not hold exitChecks slots while the
// actor's lock is held, and emit no WARN record when a failed boot unhosts the
// actor.
func TestContainerOutputEndedWaitsForBoot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var buf bytes.Buffer
		s, running := exitService(&buf)
		stopped := &fakeExitReader{status: containerStopped, code: 1}
		ctx := context.Background()

		var booting []*hostedActor
		for i := range containerExitChecks {
			attribution := testActor
			attribution.UID = "booting-" + strconv.Itoa(i)
			h := &hostedActor{
				attribution: attribution,
				bootDone:    make(chan struct{}),
			}
			s.actors[attribution.UID] = h
			if !s.locks.Lock(ctx, attribution.UID) {
				t.Fatal("cannot take the actor's lock")
			}
			booting = append(booting, h)
		}
		for _, h := range booting {
			go s.containerOutputEnded(h, stopped, "app")
		}
		synctest.Wait()

		if got := len(s.exitChecks); got != 0 {
			t.Errorf("exit-check slots held during boot = %d, want 0", got)
		}

		// An already-running actor's container exits and must not be blocked.
		go s.containerOutputEnded(running, stopped, "app")
		synctest.Wait()
		if buf.Len() == 0 {
			t.Error("no exit record for running actor while other actors are booting")
		}
		buf.Reset()

		// Failed boot cleanup marks stopping, unhosts, closes bootDone, and unlocks.
		for _, h := range booting {
			h.stopping.Store(true)
			s.actorsMu.Lock()
			delete(s.actors, h.attribution.UID)
			s.actorsMu.Unlock()
			close(h.bootDone)
			s.locks.Unlock(h.attribution.UID)
		}
		synctest.Wait()
		if buf.Len() != 0 {
			t.Errorf("log after failed boot cleanup = %q, want no record", buf.String())
		}

		// When a boot succeeds, an exit that happened during boot is logged once
		// bootDone closes and the actor lock is released.
		succeeded := &hostedActor{
			attribution: testActor,
			bootDone:    make(chan struct{}),
		}
		succeeded.attribution.UID = "boot-succeeded"
		s.actorsMu.Lock()
		s.actors[succeeded.attribution.UID] = succeeded
		s.actorsMu.Unlock()
		if !s.locks.Lock(ctx, succeeded.attribution.UID) {
			t.Fatal("cannot take the actor's lock")
		}
		go s.containerOutputEnded(succeeded, stopped, "sidecar")
		synctest.Wait()
		if buf.Len() != 0 {
			t.Errorf("log before boot finished = %q, want empty", buf.String())
		}
		close(succeeded.bootDone)
		s.locks.Unlock(succeeded.attribution.UID)
		synctest.Wait()
		if !strings.Contains(buf.String(), actorlog.ContainerExitedMessage) {
			t.Errorf("log after succeeded boot = %q, want %q", buf.String(), actorlog.ContainerExitedMessage)
		}
	})
}

// TestWatchContainerExit_WithStartContainerLogs verifies that a container exit
// during boot drains its log pipe (including a trailing line without a newline)
// into the wakeup-probe error and forwards the container log record.
func TestWatchContainerExit_WithStartContainerLogs(t *testing.T) {
	records := make(recordWriter, 4)
	s, hosted := exitService(records)
	ctx := context.Background()
	hosted.ctx, hosted.cancel = context.WithCancel(ctx)
	defer hosted.cancel()
	hosted.bootDone = make(chan struct{})
	if !s.locks.Lock(ctx, testActor.UID) {
		t.Fatal("cannot take actor lock")
	}

	rcmd := &fakeExitReader{status: containerStopped, code: 2}
	tail := actorlog.NewLogTail()
	pw, err := s.startContainerLogs(hosted, rcmd, "app", tail)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pw.WriteString("fatal: missing config"); err != nil {
		t.Fatal(err)
	}
	// Closing pw mimics both the worker dropping its write end after start and
	// the container exiting.
	pw.Close()

	gotErr := watchContainerExit(ctx, rcmd, "app", tail)
	wantErr := "exit status 2: fatal: missing config"
	if gotErr == nil || gotErr.Error() != wantErr {
		t.Fatalf("watchContainerExit = %v, want %q", gotErr, wantErr)
	}

	// Failed RunWorkload cleanup stops the tail, marks stopping, unhosts, closes
	// bootDone, and unlocks.
	tail.Stop()
	hosted.stopping.Store(true)
	if err := s.unhostActor(ctx, testActor.UID); err != nil {
		t.Fatalf("unhostActor: %v", err)
	}
	close(hosted.bootDone)
	s.locks.Unlock(testActor.UID)

	select {
	case rec := <-records:
		if got := rec["message"]; got != "fatal: missing config" {
			t.Errorf("first record = %v, want container log line", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for container log record")
	}
}
