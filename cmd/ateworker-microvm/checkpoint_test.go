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
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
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
	"go.ate.dev/substrate/internal/linuxsys"
	"go.ate.dev/substrate/internal/localca"
	"go.ate.dev/substrate/internal/proto/ateworkerpb"
)

// shortSocketPath returns a unix socket path short enough for sun_path.
func shortSocketPath(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "ch-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	return filepath.Join(dir, "api.sock")
}

// notReadyErr is a real WaitReady deadline error from a socket nobody serves.
func notReadyErr(t *testing.T) error {
	t.Helper()
	_, err := ch.NewClient(shortSocketPath(t)).WaitReady(t.Context(), 20*time.Millisecond)
	if !errors.Is(err, ch.ErrNotReady) {
		t.Fatalf("WaitReady on a dead socket = %v, want ch.ErrNotReady", err)
	}
	return err
}

// liveVM is a running actor whose VMM runs until the test ends.
func liveVM(t *testing.T) *runningActor {
	t.Helper()
	chProc, err := child.Start(exec.Command("sleep", "30"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(chProc.Stop)
	return &runningActor{chProc: chProc}
}

func TestCheckpointWaitReadyError(t *testing.T) {
	notReady := notReadyErr(t)
	expired, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer cancel()
	exitedVM := func(t *testing.T) *runningActor {
		ra := fakeVM(t)
		<-ra.chProc.Done()
		return ra
	}
	for _, tc := range []struct {
		name string
		ctx  context.Context
		ra   func(*testing.T) *runningActor
		err  error
		want codes.Code
	}{
		{"live VMM not answering", t.Context(), liveVM, notReady, codes.Unavailable},
		{"VMM exited", t.Context(), exitedVM, notReady, codes.Internal},
		{"no tracked VMM", t.Context(), func(*testing.T) *runningActor { return nil }, notReady, codes.Internal},
		{"checkpoint deadline passed", expired, liveVM, context.DeadlineExceeded, codes.DeadlineExceeded},
		{"other error", t.Context(), liveVM, errors.New("permission denied"), codes.Internal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := checkpointWaitReadyError(tc.ctx, tc.ra(t), tc.err)
			if got := apierror.Code(err); got != tc.want {
				t.Errorf("apierror.Code(err) = %v, want %v (err: %v)", got, tc.want, err)
			}
			if !errors.Is(err, tc.err) {
				t.Errorf("err = %v, want it to wrap %v", err, tc.err)
			}
		})
	}
}

func TestCheckpointFreezeError(t *testing.T) {
	unchanged := fmt.Errorf("%w: while freezing guest container %q: %w", errFreezeUnchanged, "a", errors.New("injected"))
	expired, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer cancel()
	exitedVM := func(t *testing.T) *runningActor {
		ra := fakeVM(t)
		<-ra.chProc.Done()
		return ra
	}
	for _, tc := range []struct {
		name string
		ctx  context.Context
		ra   func(*testing.T) *runningActor
		err  error
		want codes.Code
	}{
		{"containers left running on a live VMM", t.Context(), liveVM, unchanged, codes.Unavailable},
		{"VMM exited", t.Context(), exitedVM, unchanged, codes.Internal},
		{"no tracked VMM", t.Context(), func(*testing.T) *runningActor { return nil }, unchanged, codes.Internal},
		{"checkpoint deadline passed", expired, liveVM, fmt.Errorf("%w: %w", errFreezeUnchanged, context.DeadlineExceeded), codes.DeadlineExceeded},
		{"a container may still be frozen", t.Context(), liveVM, fmt.Errorf("while freezing: %w", errThawFailed), codes.Internal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := checkpointFreezeError(tc.ctx, tc.ra(t), tc.err)
			if got := apierror.Code(err); got != tc.want {
				t.Errorf("apierror.Code(err) = %v, want %v (err: %v)", got, tc.want, err)
			}
			if !errors.Is(err, tc.err) {
				t.Errorf("err = %v, want it to wrap %v", err, tc.err)
			}
		})
	}

	// A live VMM whose freeze keeps failing gives up on the third, then
	// starts counting again.
	ra := liveVM(t)
	for i, want := range []codes.Code{codes.Unavailable, codes.Unavailable, codes.Internal, codes.Unavailable} {
		if got := apierror.Code(checkpointFreezeError(t.Context(), ra, unchanged)); got != want {
			t.Errorf("failure %d: code = %v, want %v", i+1, got, want)
		}
	}
}

// serveVMMPing serves a VMM api-socket that answers vmm.ping.
func serveVMMPing(t *testing.T) string {
	t.Helper()
	sock := shortSocketPath(t)
	lis, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/vmm.ping" {
			http.NotFound(w, r)
			return
		}
		_, _ = io.WriteString(w, `{"version":"53.0.0"}`)
	})}
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(func() { srv.Close() })
	return sock
}

// testTunnel is an unstarted tunnel that tracks actor activations.
func testTunnel(t *testing.T) *atunnel.Tunnel {
	t.Helper()
	ca, err := localca.GenerateCA("test", localca.KeyTypeECDSAP256, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	certPEM, err := ca.TLSCertificateChainPEM()
	if err != nil {
		t.Fatal(err)
	}
	keyPEM, err := ca.TLSPrivateKeyPEM()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	bundle := filepath.Join(dir, "bundle.pem")
	trust := filepath.Join(dir, "trust.pem")
	if err := os.WriteFile(bundle, append(certPEM, keyPEM...), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(trust, certPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	in, err := ingress.NewServer(ingress.Config{
		CredentialBundlePath: bundle,
		TrustBundlePath:      trust,
		AllowedClientID:      "spiffe://cluster.local/ns/ate-system/sa/atenet-router",
		Upstream:             &url.URL{Scheme: "http", Host: "127.0.0.1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	eg, err := egress.New(linuxsys.TCPOriginalDestination)
	if err != nil {
		t.Fatal(err)
	}
	return &atunnel.Tunnel{Ingress: in, Egress: eg}
}

// A checkpoint that can't reach the VMM fails before it deactivates the
// actor's networking, so the actor keeps serving. Activating the actor's
// ingress again succeeds only if the checkpoint deactivated it.
func TestCheckpointReachesVMMBeforeDeactivating(t *testing.T) {
	for _, tc := range []struct {
		name            string
		socket          func(*testing.T) string
		fakeTime        bool
		wantDeactivated bool
	}{
		// Fake time runs the full WaitReady deadline instantly.
		{"VMM not answering", shortSocketPath, true, false},
		{"VMM answering", serveVMMPing, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Started outside the bubble: child.Start's wait goroutine blocks
			// in a syscall.
			ra := liveVM(t)
			ra.apiSocket = tc.socket(t)
			run := func(t *testing.T) {
				tun := testTunnel(t)
				s := &AteWorkerService{
					locks:       actorlock.New(),
					inFlight:    actorlock.NewInFlight(),
					actors:      map[string]*hostedActor{testActor.UID: {attribution: testActor, usage: testActivation()}},
					tunnel:      tun,
					actorLogger: actorlog.NewActorLogger(io.Discard, false),
				}
				s.setRunningVM(testActor.UID, ra)
				req := &ateworkerpb.CheckpointWorkloadRequest{
					Atespace:  testActor.Ref.Atespace,
					ActorName: testActor.Ref.Name,
					ActorUid:  testActor.UID,
					Spec:      testSpec(),
					ActorDirs: testDirs(),
					Fidelity:  ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY,
				}

				dial := func(context.Context, string, string) (net.Conn, error) {
					return nil, errors.New("no sandbox")
				}
				if err := tun.ActivateIngress(testActor, dial); err != nil {
					t.Fatal(err)
				}

				_, err := s.CheckpointWorkload(t.Context(), req)
				reactivateErr := tun.ActivateIngress(testActor, dial)
				if reactivateErr != nil && !strings.Contains(reactivateErr.Error(), "already active") {
					t.Fatalf("ActivateIngress after the checkpoint = %v, want nil or already active", reactivateErr)
				}
				if deactivated := reactivateErr == nil; deactivated != tc.wantDeactivated {
					t.Fatalf("deactivated = %v, want %v (err: %v)", deactivated, tc.wantDeactivated, err)
				}
				if tc.wantDeactivated {
					if err == nil || !strings.Contains(err.Error(), "while pausing guest") {
						t.Errorf("CheckpointWorkload = %v, want the pause to fail", err)
					}
				} else {
					if got := apierror.Code(err); got != codes.Unavailable {
						t.Errorf("apierror.Code(err) = %v, want %v (err: %v)", got, codes.Unavailable, err)
					}
					if err == nil || !strings.Contains(err.Error(), "while waiting for CH api-socket") {
						t.Errorf("CheckpointWorkload = %v, want the api-socket wait to fail", err)
					}
				}
				if s.runningVM(testActor.UID) == nil {
					t.Error("the failed checkpoint unhosted the actor")
				}
			}
			if tc.fakeTime {
				synctest.Test(t, run)
			} else {
				run(t)
			}
		})
	}
}

func TestCheckpointWaitReadyCap(t *testing.T) {
	exitedVM := func(t *testing.T) *runningActor {
		t.Helper()
		ra := fakeVM(t)
		<-ra.chProc.Done()
		return ra
	}
	newService := func(t *testing.T, ra *runningActor) (*AteWorkerService, *ateworkerpb.CheckpointWorkloadRequest) {
		t.Helper()
		s := &AteWorkerService{
			locks:       actorlock.New(),
			inFlight:    actorlock.NewInFlight(),
			actors:      map[string]*hostedActor{testActor.UID: {attribution: testActor, usage: testActivation()}},
			tunnel:      testTunnel(t),
			actorLogger: actorlog.NewActorLogger(io.Discard, false),
		}
		s.setRunningVM(testActor.UID, ra)
		req := &ateworkerpb.CheckpointWorkloadRequest{
			Atespace:  testActor.Ref.Atespace,
			ActorName: testActor.Ref.Name,
			ActorUid:  testActor.UID,
			Spec:      testSpec(),
			ActorDirs: testDirs(),
			Fidelity:  ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY,
		}
		return s, req
	}

	type step struct {
		answering bool
		wantCode  codes.Code
		wantMsg   string
	}
	for _, tc := range []struct {
		name  string
		vm    func(*testing.T) *runningActor
		steps []step
	}{
		{
			name: "gives up on third unanswered wait",
			vm:   liveVM,
			steps: []step{
				{wantCode: codes.Unavailable, wantMsg: "while waiting for CH api-socket"},
				{wantCode: codes.Unavailable, wantMsg: "while waiting for CH api-socket"},
				{wantCode: codes.Internal, wantMsg: "3 times in a row"},
				// Giving up resets the count.
				{wantCode: codes.Unavailable, wantMsg: "while waiting for CH api-socket"},
			},
		},
		{
			name: "answering VMM resets count",
			vm:   liveVM,
			steps: []step{
				{wantCode: codes.Unavailable, wantMsg: "while waiting for CH api-socket"},
				{wantCode: codes.Unavailable, wantMsg: "while waiting for CH api-socket"},
				// WaitReady succeeds and resets the count; Pause fails on the ping-only server.
				{answering: true, wantCode: codes.Internal, wantMsg: "while pausing guest"},
				{wantCode: codes.Unavailable, wantMsg: "while waiting for CH api-socket"},
				{wantCode: codes.Unavailable, wantMsg: "while waiting for CH api-socket"},
				{wantCode: codes.Internal, wantMsg: "3 times in a row"},
			},
		},
		{
			name: "exited VMM fails immediately",
			vm:   exitedVM,
			steps: []step{
				{wantCode: codes.Internal, wantMsg: "while waiting for CH api-socket"},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			deadSock := shortSocketPath(t)
			liveSock := serveVMMPing(t)
			ra := tc.vm(t)

			synctest.Test(t, func(t *testing.T) {
				s, req := newService(t, ra)
				for i, st := range tc.steps {
					if st.answering {
						ra.apiSocket = liveSock
					} else {
						ra.apiSocket = deadSock
					}
					_, err := s.CheckpointWorkload(t.Context(), req)
					if got := apierror.Code(err); got != st.wantCode {
						t.Fatalf("attempt %d: code = %v, want %v (err: %v)", i+1, got, st.wantCode, err)
					}
					if err == nil || !strings.Contains(err.Error(), st.wantMsg) {
						t.Fatalf("attempt %d: err = %v, want substring %q", i+1, err, st.wantMsg)
					}
				}
			})
		})
	}
}
