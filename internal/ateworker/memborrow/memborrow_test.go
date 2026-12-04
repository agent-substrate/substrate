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

package memborrow

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

// want is more than any test pod has to lend
const want = 1 << 40

func ledger(limit, current int64, unbooked *atomic.Int64) *Ledger {
	return &Ledger{
		Unbooked:  func(int64) int64 { return unbooked.Load() },
		PodMemory: func() (int64, int64, error) { return limit, current, nil },
	}
}

func unbookedOf(n int64) *atomic.Int64 {
	var v atomic.Int64
	v.Store(n)
	return &v
}

func TestTake(t *testing.T) {
	const limit = 4 << 30
	for _, tc := range []struct {
		name     string
		current  int64
		unbooked int64
		want     int64
		got      int64
	}{
		{name: "capped by unbooked capacity", current: 1 << 30, unbooked: 2 << 30, want: want, got: 2 << 30},
		{name: "capped by free pod memory", current: limit - 512<<20, unbooked: 2 << 30, want: want, got: 512<<20 - margin},
		{name: "capped by what it wants", current: 0, unbooked: 2 << 30, want: 100 << 20, got: 100 << 20},
		{name: "pod full", current: limit, unbooked: 2 << 30, want: want, got: 0},
		{name: "nothing wanted", current: 0, unbooked: 2 << 30, want: -1, got: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := ledger(limit, tc.current, unbookedOf(tc.unbooked)).Take(tc.want); got != tc.got {
				t.Errorf("Take() = %d, want %d", got, tc.got)
			}
		})
	}
}

func TestTakeSharesUnbooked(t *testing.T) {
	l := ledger(4<<30, 0, unbookedOf(2<<30))
	first := l.Take(want)
	if second := l.Take(want); second != 0 {
		t.Errorf("second Take() = %d, want 0 with %d already borrowed", second, first)
	}
	l.Return(first)
	if again := l.Take(want); again != first {
		t.Errorf("Take() after Return = %d, want %d", again, first)
	}
}

func TestTakeWithoutPodLimit(t *testing.T) {
	l := ledger(0, 1<<30, unbookedOf(0))
	if got := l.Take(want); got != want {
		t.Errorf("Take() without a pod limit = %d, want %d", got, int64(want))
	}
	if err := l.Wait(context.Background()); err != nil {
		t.Errorf("Wait() without a pod limit = %v", err)
	}
	if tight, _ := l.Tight(); tight {
		t.Error("Tight() without a pod limit = true, want false")
	}
}

func TestTight(t *testing.T) {
	const limit = 4 << 30
	for _, tc := range []struct {
		name string
		// current and borrowed already include this snapshot's dirty pages and loan.
		current, unbooked, borrowed int64
		want                        bool
	}{
		{name: "room to spare", current: 2 << 30, unbooked: 3 << 30, borrowed: 1 << 30, want: false},
		{name: "more than a third unbooked", current: 2 << 30, unbooked: 2 << 30, borrowed: 512 << 20, want: false},
		{name: "exactly a third unbooked", current: 2 << 30, unbooked: 1<<30 + limit/3, borrowed: 1 << 30, want: true},
		{name: "a placement booked into the loan", current: 2 << 30, unbooked: 512 << 20, borrowed: 1 << 30, want: true},
		{name: "short of free memory", current: limit - margin + 1, unbooked: 3 << 30, borrowed: 1 << 30, want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l := ledger(limit, tc.current, unbookedOf(tc.unbooked))
			l.bytes = tc.borrowed
			got, recheck := l.Tight()
			if got != tc.want {
				t.Errorf("Tight() = %v, want %v", got, tc.want)
			}
			if (recheck == nil) != tc.want {
				t.Errorf("Tight() recheck nil = %v, want %v", recheck == nil, tc.want)
			}
		})
	}
	failing := &Ledger{
		Unbooked:  func(int64) int64 { return 2 << 30 },
		PodMemory: func() (int64, int64, error) { return 0, 0, errors.New("no cgroup") },
	}
	if tight, _ := failing.Tight(); !tight {
		t.Error("Tight() when pod memory can't be read = false, want true")
	}
}

func TestTightAskedAgainWhenWaitBlocks(t *testing.T) {
	unbooked := unbookedOf(3 << 30)
	l := ledger(4<<30, 1<<30, unbooked)
	l.Take(1 << 30)
	tight, recheck := l.Tight()
	if tight {
		t.Fatal("Tight() with room to spare = true, want false")
	}
	// A new actor books most of the remaining memory and blocks in Wait.
	unbooked.Store(512 << 20)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- l.Wait(ctx) }()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	select {
	case <-recheck:
	case <-time.After(10 * time.Second):
		t.Fatal("Wait held back a placement without closing Tight's channel")
	}
	// Even if another actor unhosts before the writer re-checks, Wait is still
	// parked on returned, so Tight must still ask for write-out.
	unbooked.Store(3 << 30)
	if tight, _ := l.Tight(); !tight {
		t.Error("Tight() with a placement waiting = false, want true")
	}
}

func TestTightWhenWaitBlocksBeforeTight(t *testing.T) {
	for _, tc := range []struct {
		name    string
		unpark  func(t *testing.T, l *Ledger, borrowed int64, unbooked *atomic.Int64, armNext func() <-chan struct{}, cancel context.CancelFunc)
		wantNil bool
	}{
		{
			name: "return wakes waiter",
			unpark: func(_ *testing.T, l *Ledger, borrowed int64, _ *atomic.Int64, _ func() <-chan struct{}, _ context.CancelFunc) {
				l.Return(borrowed)
			},
			wantNil: true,
		},
		{
			name: "partial return re-parks then unblocks",
			unpark: func(t *testing.T, l *Ledger, borrowed int64, unbooked *atomic.Int64, armNext func() <-chan struct{}, _ context.CancelFunc) {
				t.Helper()
				// Keep unbooked below the remaining loan after the first partial return
				// so Wait loops and re-parks, then drop the loan to fit unbooked (> 0).
				unbooked.Store(512 << 20)
				reparked := armNext()
				l.Return(borrowed / 4)
				select {
				case <-reparked:
				case <-time.After(10 * time.Second):
					t.Fatal("Wait did not re-check unbooked after partial Return")
				}
				unbooked.Store(3 << 30)
				if tight, _ := l.Tight(); !tight {
					t.Fatal("Tight() after Wait re-parked = false, want true")
				}
				unbooked.Store(512 << 20)
				l.Return(borrowed / 4) // leaves 512 MiB borrowed (<= unbooked) so Wait exits with bytes > 0
			},
			wantNil: true,
		},
		{
			name: "cancel exits waiter",
			unpark: func(_ *testing.T, _ *Ledger, _ int64, _ *atomic.Int64, _ func() <-chan struct{}, cancel context.CancelFunc) {
				cancel()
			},
			wantNil: false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			unbooked := unbookedOf(2 << 30)
			var nextCheck atomic.Pointer[chan struct{}]
			armNext := func() <-chan struct{} {
				ch := make(chan struct{})
				nextCheck.Store(&ch)
				return ch
			}
			l := &Ledger{
				Unbooked: func(int64) int64 {
					v := unbooked.Load()
					if p := nextCheck.Swap(nil); p != nil {
						close(*p)
					}
					return v
				},
				PodMemory: func() (int64, int64, error) { return 4 << 30, 1 << 30, nil },
			}
			// Unblocked Wait calls (bytes == 0 and bytes <= unbooked) must not
			// underflow waiters below zero.
			if err := l.Wait(context.Background()); err != nil {
				t.Fatalf("Wait() with nothing borrowed = %v", err)
			}
			borrowed := l.Take(1 << 30)
			if err := l.Wait(context.Background()); err != nil {
				t.Fatalf("Wait() with room to spare = %v", err)
			}

			// A placement blocks in Wait before Tight is ever called.
			unbooked.Store(512 << 20)
			waitChecked := armNext()
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan struct{})
			var waitErr error
			go func() {
				waitErr = l.Wait(ctx)
				close(done)
			}()
			t.Cleanup(func() {
				cancel()
				<-done
			})
			select {
			case <-waitChecked:
			case <-time.After(10 * time.Second):
				t.Fatal("Wait did not check unbooked")
			}

			// The checkpointing actor unhosts so the pod looks roomy again.
			// Tight acquires l.mu after Wait records itself and releases l.mu.
			unbooked.Store(3 << 30)
			if tight, _ := l.Tight(); !tight {
				t.Fatal("Tight() with a waiter parked before Tight = false, want true")
			}

			tc.unpark(t, l, borrowed, unbooked, armNext, cancel)
			select {
			case <-done:
				if (waitErr == nil) != tc.wantNil {
					t.Fatalf("Wait() err = %v, want nil=%v", waitErr, tc.wantNil)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("Wait did not exit")
			}

			// After Wait exits, waiters drops back to zero and a roomy pod is not tight.
			unbooked.Store(3 << 30)
			if l.bytes == 0 {
				l.Take(1 << 30)
			}
			if tight, _ := l.Tight(); tight {
				t.Error("Tight() after Wait exited = true, want false")
			}
		})
	}
}

func TestWait(t *testing.T) {
	unbooked := unbookedOf(2 << 30)
	l := ledger(4<<30, 1<<30, unbooked)
	borrowed := l.Take(1 << 30)
	// a placement that still leaves room for the borrow goes ahead
	if err := l.Wait(context.Background()); err != nil {
		t.Fatal(err)
	}
	// one that would grow into it waits for its return
	unbooked.Store(512 << 20)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := l.Wait(ctx); err == nil {
		t.Fatal("placement into borrowed memory did not wait")
	}
	done := make(chan error, 1)
	go func() { done <- l.Wait(context.Background()) }()
	l.Return(borrowed)
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("placement still waiting after the borrow was returned")
	}
}

func TestTakeAll(t *testing.T) {
	l := ledger(4<<30, 1<<30, unbookedOf(64<<20))
	if l.TakeAll(128 << 20) {
		t.Error("TakeAll() lent more than is unbooked")
	}
	if got := l.Take(want); got != 64<<20 {
		t.Errorf("Take() after a refused TakeAll = %d, want all %d still unbooked", got, int64(64<<20))
	}
	l = ledger(4<<30, 1<<30, unbookedOf(256<<20))
	if !l.TakeAll(128 << 20) {
		t.Fatal("TakeAll() refused what is unbooked")
	}
	if got := l.Take(want); got != 128<<20 {
		t.Errorf("Take() after TakeAll = %d, want the %d left", got, int64(128<<20))
	}
}

func TestCacheBudget(t *testing.T) {
	const (
		limit    = 4 << 30
		headroom = 16 << 20
	)
	for _, tc := range []struct {
		name         string
		l            *Ledger
		used         int64
		booked       int64
		wantBudget   int64
		wantBorrowed int64
		wantPodLimit int64
	}{
		{
			name:         "nil ledger uses booked minus used floored at headroom",
			l:            nil,
			used:         200 << 20,
			booked:       1 << 30,
			wantBudget:   1<<30 - 200<<20,
			wantBorrowed: 0,
			wantPodLimit: 0,
		},
		{
			name: "pod memory read error falls back to headroom",
			l: &Ledger{
				Unbooked:  func(int64) int64 { return 1 << 30 },
				PodMemory: func() (int64, int64, error) { return 0, 0, errors.New("boom") },
			},
			used:         200 << 20,
			booked:       1 << 30,
			wantBudget:   headroom,
			wantBorrowed: 0,
			wantPodLimit: 0,
		},
		{
			name:         "no pod limit lends all of used",
			l:            ledger(0, 1<<30, unbookedOf(0)),
			used:         512 << 20,
			booked:       1 << 30,
			wantBudget:   0,
			wantBorrowed: 512 << 20,
			wantPodLimit: 0,
		},
		{
			name:         "pod can lend all of used",
			l:            ledger(limit, 1<<30, unbookedOf(2<<30)),
			used:         512 << 20,
			booked:       1 << 30,
			wantBudget:   0,
			wantBorrowed: 512 << 20,
			wantPodLimit: limit,
		},
		{
			name:         "no overcommit with partial unbooked",
			l:            ledger(limit, 3699<<20, unbookedOf(141<<20)),
			used:         800 << 20,
			booked:       1024 << 20,
			wantBudget:   (1024 - 800 + 141) << 20,
			wantBorrowed: 141 << 20,
			wantPodLimit: limit,
		},
		{
			// Under memory overcommit, peers burst above their requests so Take is
			// capped by podFree (150 MiB). Adding booked-used (624 MiB) on top of
			// borrowed (150 MiB) would double-count free pod memory and risk pod OOM.
			name:         "overcommit caps growth at podFree instead of double-counting",
			l:            ledger(limit, limit-(150<<20+margin), unbookedOf(2<<30)),
			used:         400 << 20,
			booked:       1 << 30,
			wantBudget:   150 << 20,
			wantBorrowed: 150 << 20,
			wantPodLimit: limit,
		},
		{
			name:         "overcommit with zero unbooked still caps booked minus used by podFree",
			l:            ledger(limit, limit-(50<<20+margin), unbookedOf(0)),
			used:         500 << 20,
			booked:       2 << 30,
			wantBudget:   50 << 20,
			wantBorrowed: 0,
			wantPodLimit: limit,
		},
		{
			name:         "full pod with margin intact keeps headroom",
			l:            ledger(limit, limit-margin, unbookedOf(0)),
			used:         500 << 20,
			booked:       1 << 30,
			wantBudget:   headroom,
			wantBorrowed: 0,
			wantPodLimit: limit,
		},
		{
			name:         "severe overcommit inside margin caps at remaining pod bytes",
			l:            ledger(limit, limit-10<<20, unbookedOf(1<<30)),
			used:         500 << 20,
			booked:       1 << 30,
			wantBudget:   10 << 20,
			wantBorrowed: 0,
			wantPodLimit: limit,
		},
		{
			name:         "pod at memory.max clamps budget to 1 byte rather than unlimited 0",
			l:            ledger(limit, limit, unbookedOf(1<<30)),
			used:         500 << 20,
			booked:       1 << 30,
			wantBudget:   1,
			wantBorrowed: 0,
			wantPodLimit: limit,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			budget, borrowed, podLimit := tc.l.CacheBudget(tc.used, tc.booked, headroom)
			if budget != tc.wantBudget || borrowed != tc.wantBorrowed || podLimit != tc.wantPodLimit {
				t.Errorf("CacheBudget() = (%d, %d, %d), want (%d, %d, %d)",
					budget, borrowed, podLimit, tc.wantBudget, tc.wantBorrowed, tc.wantPodLimit)
			}
		})
	}
}
