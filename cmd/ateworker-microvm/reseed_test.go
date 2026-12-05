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
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var testNonce = []byte("nonce")

// fakeAgentConn is a kata-agent connection whose ReseedRandomDev runs reseed.
type fakeAgentConn struct {
	reseed func(ctx context.Context, data []byte) error
	closes atomic.Int32
}

func (c *fakeAgentConn) ReseedRandomDev(ctx context.Context, data []byte) error {
	return c.reseed(ctx, data)
}

func (c *fakeAgentConn) Close() error {
	c.closes.Add(1)
	return nil
}

// hang blocks until the attempt's context ends, as a stalled agent does.
func hang(ctx context.Context, _ []byte) error {
	<-ctx.Done()
	return ctx.Err()
}

func answer(context.Context, []byte) error { return nil }

func transportFail(context.Context, []byte) error { return errors.New("connection reset") }

var errAgentFailed = fmt.Errorf("agent ReseedRandomDev: %w", status.Error(codes.Internal, "reseed refused"))

func agentFail(context.Context, []byte) error { return errAgentFailed }

// agentDeadline is the status the agent returns when it ends a call at the deadline
// ttrpc sent with it.
func agentDeadline(context.Context, []byte) error {
	return fmt.Errorf("agent ReseedRandomDev: %w", status.Error(codes.DeadlineExceeded, "timeout"))
}

// fakeDialer hands out fresh connections from next and records each one.
type fakeDialer struct {
	mu    sync.Mutex
	next  func(n int) (*fakeAgentConn, error)
	conns []*fakeAgentConn
}

func (d *fakeDialer) dial(context.Context) (*fakeAgentConn, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	c, err := d.next(len(d.conns) + 1)
	if err != nil {
		d.conns = append(d.conns, nil)
		return nil, err
	}
	d.conns = append(d.conns, c)
	return c, nil
}

func (d *fakeDialer) calls() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.conns)
}

// requireCloses checks which connection a reseed returned and how often each was
// closed. winner is 0 for first, n for the nth dial, or -1 for an error. first is
// closed once when a fresh connection wins and left open otherwise. A fresh winner
// is never closed, and every other fresh connection is closed once.
func (d *fakeDialer) requireCloses(t *testing.T, first, got *fakeAgentConn, winner int) {
	t.Helper()
	d.mu.Lock()
	defer d.mu.Unlock()
	var want *fakeAgentConn
	switch {
	case winner == 0:
		want = first
	case winner > 0 && winner <= len(d.conns):
		want = d.conns[winner-1]
	}
	if got != want {
		t.Errorf("returned connection %p, want %p (winner %d)", got, want, winner)
	}
	wantFirst := int32(0)
	if winner > 0 {
		wantFirst = 1
	}
	if n := first.closes.Load(); n != wantFirst {
		t.Errorf("caller's connection closed %d times, want %d", n, wantFirst)
	}
	for i, c := range d.conns {
		if c == nil {
			continue
		}
		wantFresh := int32(1)
		if i+1 == winner {
			wantFresh = 0
		}
		if n := c.closes.Load(); n != wantFresh {
			t.Errorf("fresh connection %d closed %d times, want %d", i+1, n, wantFresh)
		}
	}
}

func freshConns(reseed func(context.Context, []byte) error) func(int) (*fakeAgentConn, error) {
	return func(int) (*fakeAgentConn, error) { return &fakeAgentConn{reseed: reseed}, nil }
}

func guestStoppedDial(int) (*fakeAgentConn, error) {
	return nil, fmt.Errorf("%w (cloud-hypervisor removed %q)", errGuestStopped, "/run/vsock.sock")
}

func TestReseedGuestCRNG(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls int
		var gotNonce []byte
		var gotDeadline time.Time
		start := time.Now()
		first := &fakeAgentConn{reseed: func(ctx context.Context, data []byte) error {
			calls++
			gotNonce = append([]byte(nil), data...)
			gotDeadline, _ = ctx.Deadline()
			return nil
		}}
		d := &fakeDialer{next: freshConns(answer)}
		got, err := reseedGuestCRNG(t.Context(), "actor-a", first, d.dial)
		if err != nil {
			t.Fatalf("reseedGuestCRNG: %v", err)
		}
		if calls != 1 {
			t.Errorf("calls = %d, want 1", calls)
		}
		if n := d.calls(); n != 0 {
			t.Errorf("dial calls = %d, want 0 after the first attempt succeeded", n)
		}
		if len(gotNonce) != 32 {
			t.Errorf("nonce length = %d, want 32", len(gotNonce))
		}
		if !gotDeadline.Equal(start.Add(reseedAttemptTimeout)) {
			t.Errorf("call deadline = %v, want %v", gotDeadline, start.Add(reseedAttemptTimeout))
		}
		d.requireCloses(t, first, got, 0)
	})
}

func TestReseedWithRetries(t *testing.T) {
	checkNoGiveUp := func(t *testing.T, err error, _ *fakeDialer, logs string) {
		if strings.Contains(logs, "reseed gave up") || strings.Contains(err.Error(), "no successful answer") {
			t.Errorf("an early return was reported as the reseed giving up: %v\n%s", err, logs)
		}
	}

	for _, tc := range []struct {
		name string
		// first is the caller's connection; next hands out fresh ones.
		first func(context.Context, []byte) error
		next  func(n int) (*fakeAgentConn, error)
		// cancel makes the first attempt cancel the caller's context.
		cancel bool
		// cancelDuringPause cancels the caller's context during the retry pause after the first attempt.
		cancelDuringPause       bool
		wantErr                 bool
		wantErrIs, wantErrIsNot error
		wantErrText             string
		// wantDials is the exact dial count; -1 skips the check.
		wantDials int
		// winner is the connection that answers, as in requireCloses. Error rows set -1.
		winner int
		check  func(t *testing.T, err error, d *fakeDialer, logs string)
	}{
		{
			name: "first attempt answers", first: answer, next: freshConns(answer),
			wantDials: 0, winner: 0,
		},
		{
			name: "retry on a fresh connection", first: hang,
			next: freshConns(func(_ context.Context, data []byte) error {
				if !bytes.Equal(data, testNonce) {
					return fmt.Errorf("retry sent nonce %q, want %q", data, testNonce)
				}
				return nil
			}),
			wantDials: 1, winner: 1,
		},
		{
			name: "failed fresh connection, then success", first: hang,
			next: func(n int) (*fakeAgentConn, error) {
				if n == 1 {
					return &fakeAgentConn{reseed: transportFail}, nil
				}
				return &fakeAgentConn{reseed: answer}, nil
			},
			wantDials: 2, winner: 2,
		},
		{
			name: "agent error on attempt 1", first: agentFail, next: freshConns(answer),
			wantErr: true, wantErrIs: errAgentFailed, wantDials: 0, winner: -1,
			check: checkNoGiveUp,
		},
		{
			name: "agent error on a fresh connection after a stall", first: hang, next: freshConns(agentFail),
			wantErr: true, wantErrIs: errAgentFailed, wantDials: 1, winner: -1,
			check: checkNoGiveUp,
		},
		{
			name: "agent deadline status is retried", first: agentDeadline, next: freshConns(answer),
			wantDials: 1, winner: 1,
		},
		{
			name: "gives up after the budget", first: hang,
			next: func(n int) (*fakeAgentConn, error) {
				if n%2 == 0 {
					return &fakeAgentConn{reseed: transportFail}, nil
				}
				return &fakeAgentConn{reseed: hang}, nil
			},
			wantErr: true, wantErrIs: context.DeadlineExceeded, wantDials: -1, winner: -1,
			check: func(t *testing.T, err error, d *fakeDialer, _ string) {
				if want := fmt.Sprintf("over %d attempts", d.calls()+1); !strings.Contains(err.Error(), want) {
					t.Errorf("error = %q, want it to report %q", err, want)
				}
			},
		},
		{
			name: "dial error, then success", first: transportFail,
			next: func(n int) (*fakeAgentConn, error) {
				if n == 1 {
					return nil, errors.New("connection refused")
				}
				return &fakeAgentConn{reseed: answer}, nil
			},
			wantDials: 2, winner: 2,
			check: func(t *testing.T, _ error, _ *fakeDialer, logs string) {
				if !strings.Contains(logs, "outcome="+reseedOutcomeDialError) {
					t.Errorf("logs do not record a %s attempt:\n%s", reseedOutcomeDialError, logs)
				}
			},
		},
		{
			name: "caller cancels", first: hang, next: freshConns(hang), cancel: true,
			wantErr: true, wantErrIs: context.Canceled, wantDials: 0, winner: -1,
			check: checkNoGiveUp,
		},
		{
			name: "caller cancels during pause", first: transportFail, next: freshConns(answer),
			cancelDuringPause: true,
			wantErr:           true, wantErrIs: context.Canceled, wantDials: 0, winner: -1,
			check: checkNoGiveUp,
		},
		{
			// A stop during the reseed stays retryable for the caller, as before.
			name: "guest stopped", first: transportFail, next: guestStoppedDial,
			wantErr: true, wantErrIsNot: errGuestStopped, wantErrText: "guest stopped during the CRNG reseed",
			wantDials: 1, winner: -1,
		},
		{
			name: "pause between instant failures", first: transportFail, next: freshConns(transportFail),
			wantErr: true, wantDials: -1, winner: -1,
			check: func(t *testing.T, _ error, d *fakeDialer, _ string) {
				// With reseedRetryPause between attempts the budget fits at most
				// reseedTimeout/reseedRetryPause + 1 attempts; without it, instant failures would loop
				// thousands of times.
				attempts := d.calls() + 1
				if maxAttempts := int(reseedTimeout/reseedRetryPause) + 1; attempts > maxAttempts {
					t.Errorf("attempts = %d, want at most %d with a %v pause", attempts, maxAttempts, reseedRetryPause)
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var logs bytes.Buffer
			old := slog.Default()
			slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
			t.Cleanup(func() { slog.SetDefault(old) })

			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				reseed := tc.first
				if tc.cancel {
					reseed = func(c context.Context, data []byte) error {
						cancel()
						return tc.first(c, data)
					}
				} else if tc.cancelDuringPause {
					reseed = func(c context.Context, data []byte) error {
						done := make(chan struct{})
						timer := time.AfterFunc(reseedRetryPause/2, func() {
							defer close(done)
							cancel()
						})
						t.Cleanup(func() {
							if !timer.Stop() {
								<-done
							}
						})
						return tc.first(c, data)
					}
				}
				first := &fakeAgentConn{reseed: reseed}
				d := &fakeDialer{next: tc.next}

				got, err := reseedWithRetries(ctx, "actor-a", first, d.dial, testNonce)
				if (err != nil) != tc.wantErr {
					t.Fatalf("reseedWithRetries error = %v, want error %v", err, tc.wantErr)
				}
				if tc.wantErrIs != nil && !errors.Is(err, tc.wantErrIs) {
					t.Errorf("error = %v, want it to match %v", err, tc.wantErrIs)
				}
				if tc.wantErrIsNot != nil && errors.Is(err, tc.wantErrIsNot) {
					t.Errorf("error = %v matches %v, want it not to", err, tc.wantErrIsNot)
				}
				if tc.wantErrText != "" && !strings.Contains(err.Error(), tc.wantErrText) {
					t.Errorf("error = %q, want it to contain %q", err, tc.wantErrText)
				}
				if tc.wantDials >= 0 && d.calls() != tc.wantDials {
					t.Errorf("dial calls = %d, want %d", d.calls(), tc.wantDials)
				}
				if tc.check != nil {
					tc.check(t, err, d, logs.String())
				}
				d.requireCloses(t, first, got, tc.winner)
			})
		})
	}
}

// guestStoppedReseedErr runs a reseed whose retry finds the guest stopped, and
// returns reseedWithRetries' error.
func guestStoppedReseedErr(t *testing.T) error {
	t.Helper()
	var err error
	synctest.Test(t, func(t *testing.T) {
		first := &fakeAgentConn{reseed: transportFail}
		d := &fakeDialer{next: guestStoppedDial}
		var got *fakeAgentConn
		got, err = reseedWithRetries(t.Context(), "actor-a", first, d.dial, testNonce)
		d.requireCloses(t, first, got, -1)
	})
	return err
}
