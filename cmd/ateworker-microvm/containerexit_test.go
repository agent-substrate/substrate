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
	"fmt"
	"io"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/containerd/ttrpc"
	specs "github.com/opencontainers/runtime-spec/specs-go"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.ate.dev/substrate/cmd/ateworker-microvm/internal/third_party/kata/agentpb"
	"go.ate.dev/substrate/internal/actorlog"
	"go.ate.dev/substrate/internal/ateattr"
	"go.ate.dev/substrate/internal/ateworker/actornet"
)

// fakeWaiter is a guest process that exited with code, or a wait that fails
// with err. It counts the waits and keeps the ids of the last one.
type fakeWaiter struct {
	code int32
	err  error

	waits               atomic.Int32
	containerID, execID string
}

func (f *fakeWaiter) WaitProcess(_ context.Context, containerID, execID string) (int32, error) {
	f.containerID, f.execID = containerID, execID
	f.waits.Add(1)
	return f.code, f.err
}

// lockedBuffer is the actor log of a test. The two forwarders and the exit
// record write to it from different goroutines.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// captureWarnings routes the default logger to a buffer for the test.
func captureWarnings(t *testing.T) *lockedBuffer {
	t.Helper()
	buf := &lockedBuffer{}
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(buf, &slog.HandlerOptions{Level: slog.LevelWarn})))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return buf
}

// exitService is a service whose actor log is the returned buffer.
func exitService() (*AteWorkerService, *lockedBuffer) {
	buf := &lockedBuffer{}
	return &AteWorkerService{actorLogger: actorlog.NewActorLogger(buf, false)}, buf
}

func TestLogContainerExit(t *testing.T) {
	for _, code := range []int32{0, 1, 137} {
		t.Run(strconv.Itoa(int(code)), func(t *testing.T) {
			s, log := exitService()
			agent := &fakeWaiter{code: code}
			s.logContainerExit(agent, testActor, "ctr-id", "app")
			// The agent keys a container's first process by the container id.
			if agent.containerID != "ctr-id" || agent.execID != "ctr-id" {
				t.Errorf("waited on container %q exec %q, want both ctr-id", agent.containerID, agent.execID)
			}
			var record map[string]any
			if err := json.Unmarshal([]byte(log.String()), &record); err != nil {
				t.Fatalf("log = %q, want one exit record: %v", log.String(), err)
			}
			if got := record["message"]; got != actorlog.ContainerExitedMessage {
				t.Errorf("message = %v, want %q", got, actorlog.ContainerExitedMessage)
			}
			if got := record[string(ateattr.ActorExitedContainerNameKey)]; got != "app" {
				t.Errorf("container = %v, want app", got)
			}
			if got := record[string(ateattr.ProcessExitCodeKey)]; got != float64(code) {
				t.Errorf("exit code = %v, want %d", got, code)
			}
		})
	}
}

// TestLogContainerExitIgnores pins the waits that give no exit record, and
// that only an unexpected error gives a warning.
func TestLogContainerExitIgnores(t *testing.T) {
	// The errors are wrapped as the agent client wraps them.
	wrapped := func(err error) error { return fmt.Errorf("agent WaitProcess: %w", err) }
	for _, tc := range []struct {
		name         string
		err          error
		shuttingDown bool
		wantWarning  bool
	}{
		{name: "connection closed", err: wrapped(ttrpc.ErrClosed)},
		{name: "exit collected by an earlier wait", err: wrapped(status.Error(codes.NotFound, "InvalidExecId"))},
		{name: "wait failed", err: wrapped(status.Error(codes.Internal, "Failed to receive exit code")), wantWarning: true},
		{name: "worker shutting down", shuttingDown: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			warnings := captureWarnings(t)
			s, log := exitService()
			s.shuttingDown.Store(tc.shuttingDown)
			s.logContainerExit(&fakeWaiter{code: 1, err: tc.err}, testActor, "ctr-id", "app")
			if got := log.String(); got != "" {
				t.Errorf("actor log = %q, want no record", got)
			}
			if got := strings.Contains(warnings.String(), "Cannot tell if the container exited"); got != tc.wantWarning {
				t.Errorf("worker warning = %t, want %t: %q", got, tc.wantWarning, warnings.String())
			}
		})
	}
}

// TestWatchStreams pins that both streams are forwarded, that the wait starts
// only after both end, and that the exit record comes after the container's
// last lines. A wait that is in progress at the exit makes the guest agent
// drop the output that is still in the pipes.
func TestWatchStreams(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, log := exitService()
		agent := &fakeWaiter{code: 3}
		stdout, stdoutW := io.Pipe()
		stderr, stderrW := io.Pipe()
		var wg sync.WaitGroup
		s.watchStreams(&wg, stdout, stderr, agent, testActor, "ctr-id", "app")

		go func() {
			_, _ = io.WriteString(stdoutW, "last stdout line")
			stdoutW.Close()
		}()
		synctest.Wait()
		if got := agent.waits.Load(); got != 0 {
			t.Errorf("waits = %d while stderr is open, want 0", got)
		}
		go func() {
			_, _ = io.WriteString(stderrW, "last stderr line")
			stderrW.Close()
		}()
		synctest.Wait()

		lines := strings.Split(strings.TrimSpace(log.String()), "\n")
		if len(lines) != 3 {
			t.Fatalf("actor log has %d lines, want two output lines and the exit record: %q", len(lines), log.String())
		}
		for i, want := range []string{"last stdout line", "last stderr line", actorlog.ContainerExitedMessage} {
			var record map[string]any
			if err := json.Unmarshal([]byte(lines[i]), &record); err != nil {
				t.Fatal(err)
			}
			if got := record["message"]; got != want {
				t.Errorf("line %d message = %v, want %q", i, got, want)
			}
		}
		if got := agent.waits.Load(); got != 1 {
			t.Errorf("waits = %d, want 1", got)
		}
	})
}

// blockingWaiter is a wait that returns code when release is closed.
type blockingWaiter struct {
	release chan struct{}
	code    int32
}

func (b *blockingWaiter) WaitProcess(context.Context, string, string) (int32, error) {
	<-b.release
	return b.code, nil
}

// TestLogContainerExitShutdownDuringWait pins that the shutdown is checked
// after the wait returns. A container that closed its own output is in the
// wait when the drain signals it.
func TestLogContainerExitShutdownDuringWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, log := exitService()
		agent := &blockingWaiter{release: make(chan struct{}), code: 143}
		go s.logContainerExit(agent, testActor, "ctr-id", "app")
		synctest.Wait()
		s.shuttingDown.Store(true)
		close(agent.release)
		synctest.Wait()
		if got := log.String(); got != "" {
			t.Errorf("actor log = %q, want no record for an exit after the shutdown started", got)
		}
	})
}

// TestCloseEndsAWaitInProgress pins that agentConn.Close returns while the
// exit watch has a wait in progress, for a container that closed its own
// output and still runs. teardownActor calls Close under the actor's lock.
func TestCloseEndsAWaitInProgress(t *testing.T) {
	warnings := captureWarnings(t)
	waitEntered := make(chan struct{})
	ended := func(_ context.Context, unmarshal func(interface{}) error) (interface{}, error) {
		if err := unmarshal(&agentpb.ReadStreamRequest{}); err != nil {
			return nil, err
		}
		return &agentpb.ReadStreamResponse{}, nil
	}
	ac, vsockPath := startFakeKataAgent(t, map[string]ttrpc.Method{
		"ReadStdout": ended,
		"ReadStderr": ended,
		"WaitProcess": func(ctx context.Context, unmarshal func(interface{}) error) (interface{}, error) {
			if err := unmarshal(&agentpb.WaitProcessRequest{}); err != nil {
				return nil, err
			}
			close(waitEntered)
			<-ctx.Done()
			return nil, ctx.Err()
		},
	})
	log := &lockedBuffer{}
	svc := NewService("pod-1", "cloud-hypervisor", false, 10, defaultSnapshotWriteSlots, nil, actorlog.NewActorLogger(log, false), "boot-1", actornet.IPv4)
	ctr := actorContainer{name: "app", id: "c_app", spec: &specs.Spec{Hostname: "actor"}}
	if err := svc.startRootfsContainer(t.Context(), ac, testActor, vsockPath, ctr); err != nil {
		t.Fatal(err)
	}
	<-waitEntered
	closed := make(chan error, 1)
	go func() { closed <- ac.Close() }()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatalf("Close: %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("Close did not return while a wait was in progress")
	}
	if got := log.String(); got != "" {
		t.Errorf("actor log = %q, want no record", got)
	}
	if got := warnings.String(); strings.Contains(got, "Cannot tell if the container exited") {
		t.Errorf("worker warning = %q, want none", got)
	}
}
