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

package grpcpool

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"
)

func testResolve(key string) (string, error) {
	return "passthrough:///" + key, nil
}

func testDialOpts(string) ([]grpc.DialOption, error) {
	return []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}, nil
}

func isClosed(c *grpc.ClientConn) bool {
	return c.GetState() == connectivity.Shutdown
}

type acquireResult struct {
	conn    *grpc.ClientConn
	release func()
	err     error
}

func startAcquire[K comparable](p *Pool[K], key K) <-chan acquireResult {
	ch := make(chan acquireResult, 1)
	go func() {
		c, rel, err := p.Acquire(key)
		ch <- acquireResult{conn: c, release: rel, err: err}
	}()
	return ch
}

// gate blocks a single goroutine until release is called or the test ends.
type gate struct {
	entered chan struct{}
	unblock chan struct{}
	release func()
	conn    *grpc.ClientConn
}

func newGate(t *testing.T) *gate {
	t.Helper()
	g := &gate{
		entered: make(chan struct{}),
		unblock: make(chan struct{}),
	}
	g.release = sync.OnceFunc(func() { close(g.unblock) })
	t.Cleanup(g.release)
	return g
}

func (g *gate) pause(conn *grpc.ClientConn) {
	g.conn = conn
	close(g.entered)
	<-g.unblock
}

func (g *gate) wait(t *testing.T, done <-chan acquireResult) {
	t.Helper()
	select {
	case <-g.entered:
	case res := <-done:
		t.Fatalf("Acquire returned (%p, %v) before reaching the gate", res.conn, res.err)
	}
}

func runActiveAndIdle(t *testing.T, label string, fn func(t *testing.T, releaseFirst bool)) {
	for _, releaseFirst := range []bool{false, true} {
		state := "active"
		if releaseFirst {
			state = "idle"
		}
		t.Run(label+" "+state, func(t *testing.T) {
			fn(t, releaseFirst)
		})
	}
}

func TestNewPanicsOnInvalidArgs(t *testing.T) {
	tests := []struct {
		name string
		fn   func()
	}{
		{name: "zero size", fn: func() { New(0, testResolve, testDialOpts) }},
		{name: "negative size", fn: func() { New(-1, testResolve, testDialOpts) }},
		{name: "nil resolve", fn: func() { New[string](1, nil, testDialOpts) }},
		{name: "nil dialOpts", fn: func() { New(1, testResolve, nil) }},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Fatal("New did not panic, want panic")
				}
			}()
			tc.fn()
		})
	}
}

func TestPoolAcquire(t *testing.T) {
	t.Run("evicts oldest idle entry in LRU order", func(t *testing.T) {
		var dials atomic.Int32
		p := New(2, testResolve, func(key string) ([]grpc.DialOption, error) {
			dials.Add(1)
			return testDialOpts(key)
		})
		t.Cleanup(p.Close)

		c1, r1, err := p.Acquire("n1")
		if err != nil {
			t.Fatalf("Acquire(n1): %v", err)
		}
		r1()
		c2, r2, err := p.Acquire("n2")
		if err != nil {
			t.Fatalf("Acquire(n2): %v", err)
		}
		r2()

		// Touch n1 so n2 becomes the LRU idle entry.
		c1Again, r1Again, err := p.Acquire("n1")
		if err != nil || c1Again != c1 {
			t.Fatalf("Acquire(n1) = %p, %v, want %p", c1Again, err, c1)
		}
		r1Again()
		if got := dials.Load(); got != 2 {
			t.Fatalf("dials = %d, want 2", got)
		}

		c3, r3, err := p.Acquire("n3")
		if err != nil {
			t.Fatalf("Acquire(n3): %v", err)
		}
		defer r3()

		if isClosed(c1) {
			t.Error("MRU idle conn n1 was evicted")
		}
		if !isClosed(c2) {
			t.Errorf("LRU idle conn n2 state = %v, want %v", c2.GetState(), connectivity.Shutdown)
		}
		if isClosed(c3) {
			t.Error("fresh conn n3 was closed")
		}
		if got := p.Len(); got != 2 {
			t.Errorf("Len() = %d, want 2", got)
		}
	})

	t.Run("keeps active entry over newer idle entry and shares it", func(t *testing.T) {
		var dials atomic.Int32
		p := New(2, testResolve, func(key string) ([]grpc.DialOption, error) {
			dials.Add(1)
			return testDialOpts(key)
		})
		t.Cleanup(p.Close)

		c1, r1, err := p.Acquire("n1")
		if err != nil {
			t.Fatalf("Acquire(n1): %v", err)
		}
		c2, r2, err := p.Acquire("n2")
		if err != nil {
			t.Fatalf("Acquire(n2): %v", err)
		}
		r2()

		c3, r3, err := p.Acquire("n3")
		if err != nil {
			t.Fatalf("Acquire(n3): %v", err)
		}
		defer r3()

		if isClosed(c1) {
			t.Fatal("active conn n1 was closed")
		}
		if !isClosed(c2) {
			t.Errorf("idle conn n2 state = %v, want %v", c2.GetState(), connectivity.Shutdown)
		}
		if isClosed(c3) {
			t.Fatal("fresh conn n3 was closed")
		}

		c1Again, r1Again, err := p.Acquire("n1")
		if err != nil || c1Again != c1 {
			t.Fatalf("Acquire(n1) = %p, %v, want %p", c1Again, err, c1)
		}
		if got := dials.Load(); got != 3 {
			t.Fatalf("dials = %d, want 3 (active n1 reused without redial)", got)
		}

		r1()
		if isClosed(c1) {
			t.Fatal("n1 closed while second holder still active")
		}
		r1Again()
		if isClosed(c1) {
			t.Fatal("n1 closed even though pool is within maxSize")
		}
	})

	t.Run("closes over-capacity active entries on release", func(t *testing.T) {
		p := New(1, testResolve, testDialOpts)
		t.Cleanup(p.Close)

		c1, r1, err := p.Acquire("n1")
		if err != nil {
			t.Fatalf("Acquire(n1): %v", err)
		}
		_, r1Again, err := p.Acquire("n1")
		if err != nil {
			t.Fatalf("Acquire(n1) again: %v", err)
		}
		c2, r2, err := p.Acquire("n2")
		if err != nil {
			t.Fatalf("Acquire(n2): %v", err)
		}

		if isClosed(c1) || isClosed(c2) {
			t.Fatal("active conns closed before release")
		}
		// Calling r1 twice must leave the second holder's ref intact.
		r1()
		r1()
		if isClosed(c1) {
			t.Fatal("n1 closed while second holder still active")
		}
		r1Again()
		if !isClosed(c1) {
			t.Fatalf("c1 state = %v, want %v", c1.GetState(), connectivity.Shutdown)
		}
		r2()
		if isClosed(c2) {
			t.Fatal("c2 should remain pooled as the single idle entry")
		}
		if got := p.Len(); got != 1 {
			t.Fatalf("Len() = %d, want 1", got)
		}
	})

	t.Run("propagates resolve, dialOpts, and client errors without polluting the pool", func(t *testing.T) {
		resolveErr := errors.New("resolve failed")
		var failResolve atomic.Bool
		var dialCalls atomic.Int32
		p := New(2, func(key string) (string, error) {
			if failResolve.Load() {
				return "", resolveErr
			}
			return testResolve(key)
		}, func(key string) ([]grpc.DialOption, error) {
			dialCalls.Add(1)
			return testDialOpts(key)
		})
		t.Cleanup(p.Close)

		existing, rel, err := p.Acquire("n1")
		if err != nil {
			t.Fatalf("Acquire(n1): %v", err)
		}
		rel()

		failResolve.Store(true)
		if _, _, err := p.Acquire("n1"); !errors.Is(err, resolveErr) {
			t.Fatalf("Acquire(n1) error = %v, want %v", err, resolveErr)
		}
		if _, _, err := p.Acquire("n2"); !errors.Is(err, resolveErr) {
			t.Fatalf("Acquire(n2) error = %v, want %v", err, resolveErr)
		}
		if got := dialCalls.Load(); got != 1 {
			t.Errorf("dialCalls = %d, want 1", got)
		}
		if isClosed(existing) || p.Len() != 1 {
			t.Errorf("existing conn closed=%v len=%d, want open and len 1", isClosed(existing), p.Len())
		}

		dialErr := errors.New("dial failed")
		pOpts := New(2, testResolve, func(string) ([]grpc.DialOption, error) { return nil, dialErr })
		t.Cleanup(pOpts.Close)
		if _, _, err := pOpts.Acquire("n1"); !errors.Is(err, dialErr) {
			t.Fatalf("Acquire(n1) dialOpts error = %v, want %v", err, dialErr)
		}
		if got := pOpts.Len(); got != 0 {
			t.Errorf("Len() = %d, want 0", got)
		}

		// grpc.NewClient rejects missing transport credentials.
		pClient := New(2, testResolve, func(string) ([]grpc.DialOption, error) { return nil, nil })
		t.Cleanup(pClient.Close)
		if _, _, err := pClient.Acquire("n1"); err == nil {
			t.Fatal("Acquire(n1) without credentials succeeded, want error")
		}
		if got := pClient.Len(); got != 0 {
			t.Errorf("Len() = %d, want 0", got)
		}
	})

	t.Run("replaces idle and drains active conn when resolved target changes", func(t *testing.T) {
		var mu sync.Mutex
		target := "passthrough:///v1"
		p := New(4, func(string) (string, error) {
			mu.Lock()
			defer mu.Unlock()
			return target, nil
		}, testDialOpts)
		t.Cleanup(p.Close)

		oldIdle, relOldIdle, err := p.Acquire("idle")
		if err != nil {
			t.Fatalf("Acquire(idle): %v", err)
		}
		relOldIdle()

		oldActive, relOldActive, err := p.Acquire("active")
		if err != nil {
			t.Fatalf("Acquire(active): %v", err)
		}

		mu.Lock()
		target = "passthrough:///v2"
		mu.Unlock()

		newIdle, relNewIdle, err := p.Acquire("idle")
		if err != nil {
			t.Fatalf("Acquire(idle) after change: %v", err)
		}
		defer relNewIdle()
		if newIdle == oldIdle || newIdle.Target() != "passthrough:///v2" {
			t.Fatalf("newIdle = %p (%q), want fresh conn to passthrough:///v2", newIdle, newIdle.Target())
		}
		if !isClosed(oldIdle) {
			t.Errorf("oldIdle state = %v, want %v", oldIdle.GetState(), connectivity.Shutdown)
		}

		newActive, relNewActive, err := p.Acquire("active")
		if err != nil {
			t.Fatalf("Acquire(active) after change: %v", err)
		}
		defer relNewActive()
		if newActive == oldActive || newActive.Target() != "passthrough:///v2" {
			t.Fatalf("newActive = %p (%q), want fresh conn to passthrough:///v2", newActive, newActive.Target())
		}
		if isClosed(oldActive) {
			t.Fatal("oldActive closed while still held")
		}
		if got := p.Len(); got != 2 {
			t.Errorf("Len() = %d, want 2", got)
		}

		relOldActive()
		if !isClosed(oldActive) {
			t.Errorf("oldActive state after release = %v, want %v", oldActive.GetState(), connectivity.Shutdown)
		}
		if isClosed(newActive) {
			t.Error("newActive closed when oldActive was released")
		}
	})

	t.Run("dial failure after detaching stale entry leaves pool clean", func(t *testing.T) {
		var mu sync.Mutex
		target := "passthrough:///v1"
		failDial := false
		dialErr := errors.New("dialOpts failed")
		p := New(2, func(string) (string, error) {
			mu.Lock()
			defer mu.Unlock()
			return target, nil
		}, func(key string) ([]grpc.DialOption, error) {
			mu.Lock()
			shouldFail := failDial
			mu.Unlock()
			if shouldFail {
				if key == "idle" {
					return nil, dialErr
				}
				return nil, nil // grpc.NewClient rejects missing transport credentials.
			}
			return testDialOpts(key)
		})
		t.Cleanup(p.Close)

		oldIdle, relIdle, err := p.Acquire("idle")
		if err != nil {
			t.Fatalf("Acquire(idle): %v", err)
		}
		relIdle()
		oldActive, relActive, err := p.Acquire("active")
		if err != nil {
			t.Fatalf("Acquire(active): %v", err)
		}

		mu.Lock()
		target = "passthrough:///v2"
		failDial = true
		mu.Unlock()

		if _, _, err := p.Acquire("idle"); !errors.Is(err, dialErr) {
			t.Fatalf("Acquire(idle) error = %v, want %v", err, dialErr)
		}
		if !isClosed(oldIdle) {
			t.Errorf("oldIdle state = %v, want %v", oldIdle.GetState(), connectivity.Shutdown)
		}
		if got := p.Len(); got != 1 {
			t.Errorf("Len() = %d, want 1", got)
		}

		if _, _, err := p.Acquire("active"); err == nil {
			t.Fatal("Acquire(active) succeeded without credentials, want error")
		}
		if isClosed(oldActive) {
			t.Fatal("oldActive closed while still held")
		}
		if got := p.Len(); got != 0 {
			t.Errorf("Len() = %d, want 0", got)
		}
		relActive()
		if !isClosed(oldActive) {
			t.Errorf("oldActive state after release = %v, want %v", oldActive.GetState(), connectivity.Shutdown)
		}
	})

	t.Run("release of a replaced entry over capacity leaves its replacement pooled", func(t *testing.T) {
		var mu sync.Mutex
		target := "passthrough:///v1"
		p := New(1, func(key string) (string, error) {
			if key == "other" {
				return testResolve(key)
			}
			mu.Lock()
			defer mu.Unlock()
			return target, nil
		}, testDialOpts)
		t.Cleanup(p.Close)

		old, relOld, err := p.Acquire("n1")
		if err != nil {
			t.Fatalf("Acquire(n1): %v", err)
		}
		_, relOther, err := p.Acquire("other")
		if err != nil {
			t.Fatalf("Acquire(other): %v", err)
		}
		defer relOther()

		mu.Lock()
		target = "passthrough:///v2"
		mu.Unlock()
		fresh, relFresh, err := p.Acquire("n1")
		if err != nil {
			t.Fatalf("Acquire(n1) after change: %v", err)
		}
		defer relFresh()

		// Releasing old over capacity must not delete fresh by key.
		relOld()
		if !isClosed(old) {
			t.Errorf("old state = %v, want %v", old.GetState(), connectivity.Shutdown)
		}
		if isClosed(fresh) {
			t.Error("replacement closed when the replaced entry was released")
		}
		if got := p.Len(); got != 2 {
			t.Errorf("Len() = %d, want 2", got)
		}
		again, relAgain, err := p.Acquire("n1")
		if err != nil || again != fresh {
			t.Fatalf("Acquire(n1) = %p, %v, want %p", again, err, fresh)
		}
		relAgain()
	})

	t.Run("resolve and dialOpts run outside pool lock", func(t *testing.T) {
		resolveGate := newGate(t)
		dialGate := newGate(t)
		p := New(3, func(key string) (string, error) {
			if key == "slow-resolve" {
				resolveGate.pause(nil)
			}
			return testResolve(key)
		}, func(key string) ([]grpc.DialOption, error) {
			if key == "slow-dial" {
				dialGate.pause(nil)
			}
			return testDialOpts(key)
		})
		t.Cleanup(p.Close)

		resolveDone := startAcquire(p, "slow-resolve")
		dialDone := startAcquire(p, "slow-dial")
		resolveGate.wait(t, resolveDone)
		dialGate.wait(t, dialDone)

		fast, rFast, err := p.Acquire("fast")
		if err != nil {
			t.Fatalf("Acquire(fast): %v", err)
		}
		rFast()
		if isClosed(fast) {
			t.Fatal("fast conn was closed")
		}

		resolveGate.release()
		dialGate.release()
		for _, ch := range []<-chan acquireResult{resolveDone, dialDone} {
			res := <-ch
			if res.err != nil {
				t.Fatalf("Acquire: %v", res.err)
			}
			res.release()
		}
	})

	t.Run("concurrent duplicate dial reuses winner and closes discarded conn", func(t *testing.T) {
		runActiveAndIdle(t, "winner", func(t *testing.T, releaseWinnerFirst bool) {
			var dialCount atomic.Int32
			loserGate := newGate(t)
			p := newPool(2, testResolve, testDialOpts, func(target string, opts ...grpc.DialOption) (*grpc.ClientConn, error) {
				conn, err := grpc.NewClient(target, opts...)
				if err != nil {
					return nil, err
				}
				if dialCount.Add(1) == 1 {
					loserGate.pause(conn)
				}
				return conn, nil
			})
			t.Cleanup(p.Close)

			loserDone := startAcquire(p, "n1")
			loserGate.wait(t, loserDone)

			winner, releaseWinner, err := p.Acquire("n1")
			if err != nil {
				t.Fatalf("winner Acquire: %v", err)
			}
			if releaseWinnerFirst {
				releaseWinner()
			} else {
				defer releaseWinner()
			}

			loserGate.release()
			res := <-loserDone
			if res.err != nil {
				t.Fatalf("loser Acquire: %v", res.err)
			}
			defer res.release()

			if res.conn != winner {
				t.Fatal("loser did not reuse winner's pooled conn")
			}
			if isClosed(winner) {
				t.Fatal("winner conn was closed")
			}
			if !isClosed(loserGate.conn) {
				t.Errorf("discarded conn state = %v, want %v", loserGate.conn.GetState(), connectivity.Shutdown)
			}
			if got := p.Len(); got != 1 {
				t.Errorf("Len() = %d, want 1", got)
			}
			p.mu.Lock()
			idleLen := p.idle.Len()
			p.mu.Unlock()
			if idleLen != 0 {
				t.Errorf("idle.Len() = %d, want 0 while loser holds winner", idleLen)
			}
		})
	})

	t.Run("stale resolve before lookup re-resolves without evicting newer entry", func(t *testing.T) {
		runActiveAndIdle(t, "winner", func(t *testing.T, releaseWinnerFirst bool) {
			staleGate := newGate(t)
			var resolveCount, v1Dials atomic.Int32
			p := newPool(2, func(string) (string, error) {
				if resolveCount.Add(1) == 1 {
					staleGate.pause(nil)
					return "passthrough:///v1", nil
				}
				return "passthrough:///v2", nil
			}, testDialOpts, func(tgt string, opts ...grpc.DialOption) (*grpc.ClientConn, error) {
				if tgt == "passthrough:///v1" {
					v1Dials.Add(1)
				}
				return grpc.NewClient(tgt, opts...)
			})
			t.Cleanup(p.Close)

			staleDone := startAcquire(p, "n1")
			staleGate.wait(t, staleDone)

			winner, releaseWinner, err := p.Acquire("n1")
			if err != nil {
				t.Fatalf("winner Acquire: %v", err)
			}
			if releaseWinnerFirst {
				releaseWinner()
			} else {
				defer releaseWinner()
			}

			staleGate.release()
			res := <-staleDone
			if res.err != nil {
				t.Fatalf("stale Acquire: %v", res.err)
			}
			defer res.release()

			if res.conn != winner {
				t.Fatalf("stale Acquire returned %p (%q), want winner %p (%q)", res.conn, res.conn.Target(), winner, winner.Target())
			}
			if isClosed(winner) {
				t.Fatal("winner conn was closed")
			}
			if got := v1Dials.Load(); got != 0 {
				t.Errorf("v1 dials = %d, want 0", got)
			}
			if got := p.Len(); got != 1 {
				t.Errorf("Len() = %d, want 1", got)
			}
		})
	})

	t.Run("resolve error on lookup retry leaves existing entry intact", func(t *testing.T) {
		wantErr := errors.New("lookup retry resolve failed")
		var step, dialCalls atomic.Int32
		p := New(2, func(string) (string, error) {
			switch step.Add(1) {
			case 1, 4:
				return "passthrough:///v1", nil
			case 2:
				return "passthrough:///v2", nil
			default:
				return "", wantErr
			}
		}, func(key string) ([]grpc.DialOption, error) {
			dialCalls.Add(1)
			return testDialOpts(key)
		})
		t.Cleanup(p.Close)

		existing, rel, err := p.Acquire("n1")
		if err != nil {
			t.Fatalf("Acquire: %v", err)
		}
		rel()

		if _, _, err := p.Acquire("n1"); !errors.Is(err, wantErr) {
			t.Fatalf("Acquire after mismatch error = %v, want %v", err, wantErr)
		}
		if isClosed(existing) || p.Len() != 1 {
			t.Fatalf("existing closed=%v len=%d, want open and len 1", isClosed(existing), p.Len())
		}
		if got := dialCalls.Load(); got != 1 {
			t.Errorf("dialCalls = %d, want 1", got)
		}

		again, relAgain, err := p.Acquire("n1")
		if err != nil || again != existing {
			t.Fatalf("Acquire = %p, %v, want %p", again, err, existing)
		}
		relAgain()
	})

	t.Run("slow stale dial re-resolves instead of replacing newer target", func(t *testing.T) {
		var mu sync.Mutex
		target := "passthrough:///v1"
		staleGate := newGate(t)
		p := newPool(2, func(string) (string, error) {
			mu.Lock()
			defer mu.Unlock()
			return target, nil
		}, testDialOpts, func(tgt string, opts ...grpc.DialOption) (*grpc.ClientConn, error) {
			conn, err := grpc.NewClient(tgt, opts...)
			if err != nil {
				return nil, err
			}
			if tgt == "passthrough:///v1" {
				staleGate.pause(conn)
			}
			return conn, nil
		})
		t.Cleanup(p.Close)

		staleDone := startAcquire(p, "n1")
		staleGate.wait(t, staleDone)

		mu.Lock()
		target = "passthrough:///v2"
		mu.Unlock()
		winner, releaseWinner, err := p.Acquire("n1")
		if err != nil {
			t.Fatalf("winner Acquire: %v", err)
		}
		defer releaseWinner()

		staleGate.release()
		res := <-staleDone
		if res.err != nil {
			t.Fatalf("stale Acquire: %v", res.err)
		}
		defer res.release()

		if res.conn != winner {
			t.Fatalf("stale Acquire returned %p (%q), want winner %p (%q)", res.conn, res.conn.Target(), winner, winner.Target())
		}
		if !isClosed(staleGate.conn) {
			t.Errorf("staleConn state = %v, want %v", staleGate.conn.GetState(), connectivity.Shutdown)
		}
		if isClosed(winner) {
			t.Fatal("winner conn was closed")
		}
		if got := p.Len(); got != 1 {
			t.Errorf("Len() = %d, want 1", got)
		}
	})

	t.Run("fresh dial beaten by stale dial retries and replaces it", func(t *testing.T) {
		runActiveAndIdle(t, "stale", func(t *testing.T, releaseStaleFirst bool) {
			var mu sync.Mutex
			target := "passthrough:///v2"
			v2Gate := newGate(t)
			var v2Calls atomic.Int32
			p := newPool(2, func(string) (string, error) {
				mu.Lock()
				defer mu.Unlock()
				return target, nil
			}, testDialOpts, func(tgt string, opts ...grpc.DialOption) (*grpc.ClientConn, error) {
				conn, err := grpc.NewClient(tgt, opts...)
				if err != nil {
					return nil, err
				}
				if tgt == "passthrough:///v2" && v2Calls.Add(1) == 1 {
					v2Gate.pause(conn)
				}
				return conn, nil
			})
			t.Cleanup(p.Close)

			freshDone := startAcquire(p, "n1")
			v2Gate.wait(t, freshDone)

			mu.Lock()
			target = "passthrough:///v1"
			mu.Unlock()
			stale, releaseStale, err := p.Acquire("n1")
			if err != nil {
				t.Fatalf("stale Acquire: %v", err)
			}
			if releaseStaleFirst {
				releaseStale()
			}
			mu.Lock()
			target = "passthrough:///v2"
			mu.Unlock()

			v2Gate.release()
			res := <-freshDone
			if res.err != nil {
				t.Fatalf("fresh Acquire: %v", res.err)
			}
			defer res.release()

			if res.conn == v2Gate.conn || res.conn.Target() != "passthrough:///v2" {
				t.Fatalf("fresh Acquire returned %p (%q), want second v2 conn", res.conn, res.conn.Target())
			}
			if !isClosed(v2Gate.conn) {
				t.Errorf("first v2 conn state = %v, want %v", v2Gate.conn.GetState(), connectivity.Shutdown)
			}
			if isClosed(stale) != releaseStaleFirst {
				t.Errorf("stale closed = %v, want %v", isClosed(stale), releaseStaleFirst)
			}
			if !releaseStaleFirst {
				releaseStale()
				if !isClosed(stale) {
					t.Errorf("stale state after release = %v, want %v", stale.GetState(), connectivity.Shutdown)
				}
			}
			if got := p.Len(); got != 1 {
				t.Errorf("Len() = %d, want 1", got)
			}
		})
	})

	t.Run("second attempt replaces mismatched entry in add without evicting other keys", func(t *testing.T) {
		runActiveAndIdle(t, "existing", func(t *testing.T, releaseV4First bool) {
			var mu sync.Mutex
			target := "passthrough:///v1"
			v1Gate := newGate(t)
			v3Gate := newGate(t)
			p := newPool(2, func(key string) (string, error) {
				if key == "other" {
					return "passthrough:///other", nil
				}
				mu.Lock()
				defer mu.Unlock()
				return target, nil
			}, testDialOpts, func(tgt string, opts ...grpc.DialOption) (*grpc.ClientConn, error) {
				conn, err := grpc.NewClient(tgt, opts...)
				if err != nil {
					return nil, err
				}
				switch tgt {
				case "passthrough:///v1":
					v1Gate.pause(conn)
				case "passthrough:///v3":
					v3Gate.pause(conn)
				}
				return conn, nil
			})
			t.Cleanup(p.Close)

			other, relOther, err := p.Acquire("other")
			if err != nil {
				t.Fatalf("Acquire(other): %v", err)
			}
			relOther()

			done := startAcquire(p, "n1")
			v1Gate.wait(t, done)

			mu.Lock()
			target = "passthrough:///v2"
			mu.Unlock()
			connV2, relV2, err := p.Acquire("n1")
			if err != nil {
				t.Fatalf("Acquire(v2): %v", err)
			}
			relV2()

			mu.Lock()
			target = "passthrough:///v3"
			mu.Unlock()
			v1Gate.release()
			v3Gate.wait(t, done)

			mu.Lock()
			target = "passthrough:///v4"
			mu.Unlock()
			connV4, relV4, err := p.Acquire("n1")
			if err != nil {
				t.Fatalf("Acquire(v4): %v", err)
			}
			if releaseV4First {
				relV4()
			}
			v3Gate.release()

			res := <-done
			if res.err != nil {
				t.Fatalf("Acquire: %v", res.err)
			}
			defer res.release()

			if res.conn != v3Gate.conn {
				t.Fatalf("Acquire returned %p (%q), want v3 conn", res.conn, res.conn.Target())
			}
			if !isClosed(v1Gate.conn) || !isClosed(connV2) {
				t.Errorf("connV1 closed=%v connV2 closed=%v, want both true", isClosed(v1Gate.conn), isClosed(connV2))
			}
			if isClosed(connV4) != releaseV4First {
				t.Errorf("connV4 closed = %v, want %v", isClosed(connV4), releaseV4First)
			}
			if !releaseV4First {
				relV4()
				if !isClosed(connV4) {
					t.Errorf("connV4 state after release = %v, want %v", connV4.GetState(), connectivity.Shutdown)
				}
			}
			if isClosed(other) {
				t.Error("unrelated idle entry was evicted on replacement")
			}
			if got := p.Len(); got != 2 {
				t.Errorf("Len() = %d, want 2", got)
			}
		})
	})

	t.Run("resolve error on add retry leaves newer entry intact", func(t *testing.T) {
		var mu sync.Mutex
		target := "passthrough:///v1"
		var resolveErr error
		v1Gate := newGate(t)
		p := newPool(2, func(string) (string, error) {
			mu.Lock()
			defer mu.Unlock()
			if resolveErr != nil {
				return "", resolveErr
			}
			return target, nil
		}, testDialOpts, func(tgt string, opts ...grpc.DialOption) (*grpc.ClientConn, error) {
			conn, err := grpc.NewClient(tgt, opts...)
			if err != nil {
				return nil, err
			}
			if tgt == "passthrough:///v1" {
				v1Gate.pause(conn)
			}
			return conn, nil
		})
		t.Cleanup(p.Close)

		done := startAcquire(p, "n1")
		v1Gate.wait(t, done)

		mu.Lock()
		target = "passthrough:///v2"
		mu.Unlock()
		winner, relWinner, err := p.Acquire("n1")
		if err != nil {
			t.Fatalf("winner Acquire: %v", err)
		}
		defer relWinner()

		wantErr := errors.New("retry resolve failed")
		mu.Lock()
		resolveErr = wantErr
		mu.Unlock()
		v1Gate.release()

		if res := <-done; !errors.Is(res.err, wantErr) {
			t.Fatalf("Acquire error = %v, want %v", res.err, wantErr)
		}
		if !isClosed(v1Gate.conn) {
			t.Errorf("connV1 state = %v, want %v", v1Gate.conn.GetState(), connectivity.Shutdown)
		}
		if isClosed(winner) || p.Len() != 1 {
			t.Errorf("winner closed=%v len=%d, want open and len 1", isClosed(winner), p.Len())
		}
	})

	t.Run("close while resolve is blocked rejects without dialing", func(t *testing.T) {
		resolveGate := newGate(t)
		var dialCalled atomic.Bool
		p := newPool(2, func(key string) (string, error) {
			resolveGate.pause(nil)
			return testResolve(key)
		}, func(key string) ([]grpc.DialOption, error) {
			dialCalled.Store(true)
			return testDialOpts(key)
		}, func(target string, opts ...grpc.DialOption) (*grpc.ClientConn, error) {
			dialCalled.Store(true)
			return grpc.NewClient(target, opts...)
		})

		done := startAcquire(p, "n1")
		resolveGate.wait(t, done)
		p.Close()
		resolveGate.release()

		if res := <-done; !errors.Is(res.err, ErrClosed) {
			t.Fatalf("Acquire error = %v, want ErrClosed", res.err)
		}
		if dialCalled.Load() {
			t.Error("dialOpts or newClient called after Close")
		}
		if got := p.Len(); got != 0 {
			t.Errorf("Len() = %d, want 0", got)
		}
	})

	t.Run("close rejects future acquires and drains active entries", func(t *testing.T) {
		lateGate := newGate(t)
		p := newPool(2, func(key string) (string, error) {
			if key == "after" {
				t.Fatal("resolve called after Close")
			}
			return testResolve(key)
		}, func(key string) ([]grpc.DialOption, error) {
			if key == "after" {
				t.Fatal("dialOpts called after Close")
			}
			return testDialOpts(key)
		}, func(target string, opts ...grpc.DialOption) (*grpc.ClientConn, error) {
			conn, err := grpc.NewClient(target, opts...)
			if err != nil {
				return nil, err
			}
			if target == "passthrough:///late" {
				lateGate.pause(conn)
			}
			return conn, nil
		})

		idleConn, rIdle, err := p.Acquire("idle")
		if err != nil {
			t.Fatalf("Acquire(idle): %v", err)
		}
		rIdle()
		activeConn, rActive, err := p.Acquire("active")
		if err != nil {
			t.Fatalf("Acquire(active): %v", err)
		}

		// Start a dial that completes after Close.
		lateDone := startAcquire(p, "late")
		lateGate.wait(t, lateDone)

		p.Close()
		p.Close() // idempotent
		if got := p.Len(); got != 0 {
			t.Errorf("Len() after Close = %d, want 0", got)
		}

		if !isClosed(idleConn) {
			t.Errorf("idleConn state = %v, want %v", idleConn.GetState(), connectivity.Shutdown)
		}
		if isClosed(activeConn) {
			t.Error("activeConn closed before release")
		}
		if _, _, err := p.Acquire("after"); !errors.Is(err, ErrClosed) {
			t.Errorf("Acquire after Close error = %v, want ErrClosed", err)
		}

		lateGate.release()
		if res := <-lateDone; !errors.Is(res.err, ErrClosed) {
			t.Errorf("in-flight Acquire during Close error = %v, want ErrClosed", res.err)
		}
		if !isClosed(lateGate.conn) {
			t.Errorf("lateConn state = %v, want %v", lateGate.conn.GetState(), connectivity.Shutdown)
		}

		rActive()
		if !isClosed(activeConn) {
			t.Errorf("activeConn state after release = %v, want %v", activeConn.GetState(), connectivity.Shutdown)
		}
	})

	t.Run("concurrent over-capacity churn", func(t *testing.T) {
		var mu sync.Mutex
		var all []*grpc.ClientConn
		var version atomic.Int64
		p := newPool(3, func(key string) (string, error) {
			return fmt.Sprintf("passthrough:///%s-%d", key, version.Add(1)/8), nil
		}, testDialOpts, func(target string, opts ...grpc.DialOption) (*grpc.ClientConn, error) {
			c, err := grpc.NewClient(target, opts...)
			if err != nil {
				return nil, err
			}
			mu.Lock()
			all = append(all, c)
			mu.Unlock()
			return c, nil
		})
		t.Cleanup(p.Close)

		var wg sync.WaitGroup
		for g := range 16 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := range 50 {
					key := fmt.Sprintf("node-%d", (g+i)%10)
					c, rel, err := p.Acquire(key)
					if err != nil {
						t.Errorf("Acquire(%s): %v", key, err)
						return
					}
					if isClosed(c) {
						t.Errorf("conn for %s closed while checked out", key)
					}
					rel()
					rel()
				}
			}()
		}
		wg.Wait()

		if got := p.Len(); got > 3 {
			t.Fatalf("Len() after drain = %d, want <= 3", got)
		}
		p.Close()
		for i, c := range all {
			if !isClosed(c) {
				t.Fatalf("conn %d state = %v, want %v", i, c.GetState(), connectivity.Shutdown)
			}
		}
	})

	t.Run("concurrent close racing with acquire and release", func(t *testing.T) {
		var mu sync.Mutex
		var all []*grpc.ClientConn
		var dialCount atomic.Int32
		started := make(chan struct{})
		var signalStarted sync.Once
		var version atomic.Int64
		p := newPool(4, func(key string) (string, error) {
			return fmt.Sprintf("passthrough:///%s-%d", key, version.Add(1)/8), nil
		}, testDialOpts, func(target string, opts ...grpc.DialOption) (*grpc.ClientConn, error) {
			c, err := grpc.NewClient(target, opts...)
			if err != nil {
				return nil, err
			}
			mu.Lock()
			all = append(all, c)
			mu.Unlock()
			if dialCount.Add(1) >= 4 {
				signalStarted.Do(func() { close(started) })
			}
			return c, nil
		})
		t.Cleanup(p.Close)

		var wg sync.WaitGroup
		ready := make(chan struct{})
		for g := range 16 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-ready
				for i := range 50 {
					key := fmt.Sprintf("node-%d", (g+i)%8)
					c, rel, err := p.Acquire(key)
					if errors.Is(err, ErrClosed) {
						return
					}
					if err != nil {
						t.Errorf("Acquire(%s): %v", key, err)
						return
					}
					if isClosed(c) {
						t.Errorf("conn for %s closed while checked out", key)
					}
					rel()
				}
			}()
		}
		close(ready)
		<-started
		p.Close()
		wg.Wait()

		if got := p.Len(); got != 0 {
			t.Fatalf("Len() after Close and drain = %d, want 0", got)
		}
		for i, c := range all {
			if !isClosed(c) {
				t.Fatalf("conn %d state = %v, want %v", i, c.GetState(), connectivity.Shutdown)
			}
		}
	})
}
