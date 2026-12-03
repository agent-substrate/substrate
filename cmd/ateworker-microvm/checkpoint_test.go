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
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/grpc/codes"

	"go.ate.dev/substrate/cmd/ateworker-microvm/internal/ch"
	"go.ate.dev/substrate/cmd/ateworker-microvm/internal/child"
	"go.ate.dev/substrate/internal/actorlock"
	"go.ate.dev/substrate/internal/actorlog"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/atunnel"
	"go.ate.dev/substrate/internal/atunnel/egress"
	"go.ate.dev/substrate/internal/atunnel/ingress"
	"go.ate.dev/substrate/internal/proto/ateworkerpb"
	"go.ate.dev/substrate/internal/workerstats"
)

func TestCheckpointPreSnapshotError(t *testing.T) {
	cause := fmt.Errorf("cloud-hypervisor api socket not ready: %w", context.DeadlineExceeded)

	t.Run("live VM and active caller context reports Unavailable", func(t *testing.T) {
		proc, err := child.Start(exec.Command("sleep", "30"))
		if err != nil {
			t.Fatalf("child.Start: %v", err)
		}
		t.Cleanup(proc.Stop)

		err = checkpointPreSnapshotError(t.Context(), &runningActor{chProc: proc}, "waiting for CH api-socket", cause)
		if got := apierror.Code(err); got != codes.Unavailable {
			t.Errorf("apierror.Code(err) = %v, want %v (err: %v)", got, codes.Unavailable, err)
		}
		if !errors.Is(err, cause) {
			t.Errorf("err = %v, want it to wrap %v", err, cause)
		}
	})

	t.Run("live VM with HTTP status error from CH reports Internal", func(t *testing.T) {
		proc, err := child.Start(exec.Command("sleep", "30"))
		if err != nil {
			t.Fatalf("child.Start: %v", err)
		}
		t.Cleanup(proc.Stop)

		statusErr := &ch.StatusError{Method: http.MethodPut, Path: "/api/v1/vm.pause", StatusCode: http.StatusInternalServerError, Body: "cannot pause"}
		err = checkpointPreSnapshotError(t.Context(), &runningActor{chProc: proc}, "pausing guest", statusErr)
		if got := apierror.Code(err); got != codes.Internal {
			t.Errorf("apierror.Code(err) = %v, want %v (err: %v)", got, codes.Internal, err)
		}
		if !errors.Is(err, statusErr) {
			t.Errorf("err = %v, want it to wrap %v", err, statusErr)
		}
	})

	t.Run("no tracked VM reports Internal", func(t *testing.T) {
		err := checkpointPreSnapshotError(t.Context(), nil, "waiting for CH api-socket", cause)
		if got := apierror.Code(err); got != codes.Internal {
			t.Errorf("apierror.Code(err) = %v, want %v (err: %v)", got, codes.Internal, err)
		}
		if !errors.Is(err, cause) {
			t.Errorf("err = %v, want it to wrap %v", err, cause)
		}
	})

	t.Run("tracked VM without chProc reports Internal", func(t *testing.T) {
		err := checkpointPreSnapshotError(t.Context(), &runningActor{}, "waiting for CH api-socket", cause)
		if got := apierror.Code(err); got != codes.Internal {
			t.Errorf("apierror.Code(err) = %v, want %v (err: %v)", got, codes.Internal, err)
		}
		if !errors.Is(err, cause) {
			t.Errorf("err = %v, want it to wrap %v", err, cause)
		}
	})

	t.Run("exited CH process reports Internal", func(t *testing.T) {
		proc, err := child.Start(exec.Command("sh", "-c", "exit 1"))
		if err != nil {
			t.Fatalf("child.Start: %v", err)
		}
		<-proc.Done()

		err = checkpointPreSnapshotError(t.Context(), &runningActor{chProc: proc}, "pausing guest", cause)
		if got := apierror.Code(err); got != codes.Internal {
			t.Errorf("apierror.Code(err) = %v, want %v (err: %v)", got, codes.Internal, err)
		}
		if !errors.Is(err, cause) {
			t.Errorf("err = %v, want it to wrap %v", err, cause)
		}
	})

	t.Run("canceled caller context reports Canceled without child DeadlineExceeded shadowing it", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		err := checkpointPreSnapshotError(ctx, &runningActor{}, "waiting for CH api-socket", cause)
		if got := apierror.Code(err); got != codes.Canceled {
			t.Errorf("apierror.Code(err) = %v, want %v (err: %v)", got, codes.Canceled, err)
		}
		if !errors.Is(err, context.Canceled) {
			t.Errorf("err = %v, want it to wrap context.Canceled", err)
		}
	})

	t.Run("expired caller context reports DeadlineExceeded", func(t *testing.T) {
		ctx, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
		defer cancel()

		err := checkpointPreSnapshotError(ctx, &runningActor{}, "waiting for CH api-socket", errors.New("socket stall"))
		if got := apierror.Code(err); got != codes.DeadlineExceeded {
			t.Errorf("apierror.Code(err) = %v, want %v (err: %v)", got, codes.DeadlineExceeded, err)
		}
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("err = %v, want it to wrap context.DeadlineExceeded", err)
		}
	})
}

func validMicroVMCheckpointReq(t *testing.T, fidelity ateworkerpb.SnapshotFidelity) *ateworkerpb.CheckpointWorkloadRequest {
	t.Helper()
	dirs := testDirs()
	dirs.CheckpointDir = filepath.Join(t.TempDir(), "checkpoint-state")
	return &ateworkerpb.CheckpointWorkloadRequest{
		Atespace:  testActor.Ref.Atespace,
		ActorName: testActor.Ref.Name,
		ActorUid:  testActor.UID,
		Spec:      testSpec(),
		ActorDirs: dirs,
		Fidelity:  fidelity,
	}
}

func TestCheckpointPreFlightErrorsDoNotDeactivateTunnel(t *testing.T) {
	t.Run("VOLUMES without durable or CSI volumes returns FailedPrecondition before tunnel deactivate", func(t *testing.T) {
		// Nil tunnel panics if Deactivate is called.
		s := &AteWorkerService{
			locks:              actorlock.New(),
			inFlight:           actorlock.NewInFlight(),
			chWaitReadyTimeout: 30 * time.Millisecond,
		}
		_, err := s.CheckpointWorkload(t.Context(), validMicroVMCheckpointReq(t, ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_VOLUMES))
		if got := apierror.Code(err); got != codes.FailedPrecondition {
			t.Errorf("apierror.Code(err) = %v, want %v (err: %v)", got, codes.FailedPrecondition, err)
		}
	})

	t.Run("WaitReady timeout with live CH returns Unavailable before tunnel deactivate", func(t *testing.T) {
		proc, err := child.Start(exec.Command("sleep", "30"))
		if err != nil {
			t.Fatalf("child.Start: %v", err)
		}
		t.Cleanup(proc.Stop)

		// Nil tunnel panics if Deactivate is called.
		s := &AteWorkerService{
			locks:              actorlock.New(),
			inFlight:           actorlock.NewInFlight(),
			chWaitReadyTimeout: 30 * time.Millisecond,
			actors: map[string]*hostedActor{
				testActor.UID: {
					vm: &runningActor{
						chProc:    proc,
						apiSocket: filepath.Join(t.TempDir(), "missing.sock"),
					},
				},
			},
		}
		_, err = s.CheckpointWorkload(t.Context(), validMicroVMCheckpointReq(t, ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY))
		if got := apierror.Code(err); got != codes.Unavailable {
			t.Errorf("apierror.Code(err) = %v, want %v (err: %v)", got, codes.Unavailable, err)
		}
	})

	t.Run("WaitReady timeout with exited CH returns Internal before tunnel deactivate", func(t *testing.T) {
		proc, err := child.Start(exec.Command("sh", "-c", "exit 1"))
		if err != nil {
			t.Fatalf("child.Start: %v", err)
		}
		<-proc.Done()

		// Nil tunnel panics if Deactivate is called.
		s := &AteWorkerService{
			locks:              actorlock.New(),
			inFlight:           actorlock.NewInFlight(),
			chWaitReadyTimeout: 30 * time.Millisecond,
			actors: map[string]*hostedActor{
				testActor.UID: {
					vm: &runningActor{
						chProc:    proc,
						apiSocket: filepath.Join(t.TempDir(), "missing.sock"),
					},
				},
			},
		}
		_, err = s.CheckpointWorkload(t.Context(), validMicroVMCheckpointReq(t, ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY))
		if got := apierror.Code(err); got != codes.Internal {
			t.Errorf("apierror.Code(err) = %v, want %v (err: %v)", got, codes.Internal, err)
		}
	})

	t.Run("WaitReady timeout with no tracked VM returns Internal before tunnel deactivate", func(t *testing.T) {
		// Nil tunnel panics if Deactivate is called.
		s := &AteWorkerService{
			locks:              actorlock.New(),
			inFlight:           actorlock.NewInFlight(),
			chWaitReadyTimeout: 30 * time.Millisecond,
		}
		_, err := s.CheckpointWorkload(t.Context(), validMicroVMCheckpointReq(t, ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY))
		if got := apierror.Code(err); got != codes.Internal {
			t.Errorf("apierror.Code(err) = %v, want %v (err: %v)", got, codes.Internal, err)
		}
	})
}

func startFakeCHServer(t *testing.T, pauseHandler http.HandlerFunc) string {
	t.Helper()
	sock := filepath.Join(t.TempDir(), "ch.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/vmm.ping", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"version":"test"}`))
	})
	mux.HandleFunc("/api/v1/vm.info", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"state":"Running"}`))
	})
	mux.HandleFunc("/api/v1/vm.pause", pauseHandler)
	srv := &http.Server{Handler: mux}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() {
		_ = srv.Close()
		_ = ln.Close()
	})
	return sock
}

func TestCheckpointPauseErrors(t *testing.T) {
	newService := func(t *testing.T, sock string, proc *child.Process) *AteWorkerService {
		t.Helper()
		return &AteWorkerService{
			locks:       actorlock.New(),
			inFlight:    actorlock.NewInFlight(),
			tunnel:      &atunnel.Tunnel{Ingress: &ingress.Server{}, Egress: &egress.Proxy{}},
			actorLogger: actorlog.NewActorLogger(io.Discard, false),
			actors: map[string]*hostedActor{
				testActor.UID: {
					usage: workerstats.NewActivation(time.Now(), false),
					vm: &runningActor{
						chProc:    proc,
						apiSocket: sock,
					},
				},
			},
		}
	}

	t.Run("HTTP 500 on Pause with live CH returns Internal", func(t *testing.T) {
		proc, err := child.Start(exec.Command("sleep", "30"))
		if err != nil {
			t.Fatalf("child.Start: %v", err)
		}
		t.Cleanup(proc.Stop)

		sock := startFakeCHServer(t, func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "vm in invalid state", http.StatusInternalServerError)
		})
		s := newService(t, sock, proc)
		_, err = s.CheckpointWorkload(t.Context(), validMicroVMCheckpointReq(t, ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY))
		if got := apierror.Code(err); got != codes.Internal {
			t.Errorf("apierror.Code(err) = %v, want %v (err: %v)", got, codes.Internal, err)
		}
	})

	t.Run("transport error on Pause with live CH returns Unavailable", func(t *testing.T) {
		proc, err := child.Start(exec.Command("sleep", "30"))
		if err != nil {
			t.Fatalf("child.Start: %v", err)
		}
		t.Cleanup(proc.Stop)

		sock := startFakeCHServer(t, func(w http.ResponseWriter, r *http.Request) {
			hj, ok := w.(http.Hijacker)
			if !ok {
				t.Error("ResponseWriter does not support Hijacker")
				return
			}
			conn, _, err := hj.Hijack()
			if err == nil {
				_ = conn.Close()
			}
		})
		s := newService(t, sock, proc)
		_, err = s.CheckpointWorkload(t.Context(), validMicroVMCheckpointReq(t, ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY))
		if got := apierror.Code(err); got != codes.Unavailable {
			t.Errorf("apierror.Code(err) = %v, want %v (err: %v)", got, codes.Unavailable, err)
		}
	})
}
