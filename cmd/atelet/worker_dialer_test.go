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
	"sync"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
)

// TestWorkerDialerClosesIdleEvictedConns pins the eviction behavior: an idle
// connection pushed out of the pool must be closed, not forgotten. A forgotten
// conn keeps its goroutines and buffers for the life of the process, which
// turns worker pod churn past the pool size into an unbounded leak.
func TestWorkerDialerClosesIdleEvictedConns(t *testing.T) {
	d := newWorkerDialer(1)
	t.Cleanup(d.Close)

	first, releaseFirst, err := d.DialWorkerPod("pod-a")
	if err != nil {
		t.Fatalf("DialWorkerPod(pod-a) error = %v", err)
	}
	releaseFirst()

	_, releaseSecond, err := d.DialWorkerPod("pod-b")
	if err != nil {
		t.Fatalf("DialWorkerPod(pod-b) error = %v", err)
	}
	defer releaseSecond()

	if got := first.GetState(); got != connectivity.Shutdown {
		t.Errorf("idle evicted conn state = %v, want %v (closed on eviction)", got, connectivity.Shutdown)
	}
}

// TestWorkerDialerDrainsActiveConnsOverCapacity verifies that exceeding the
// pool size does not close a connection while a caller still holds a reference.
func TestWorkerDialerDrainsActiveConnsOverCapacity(t *testing.T) {
	d := newWorkerDialer(1)
	t.Cleanup(d.Close)

	first, releaseFirst, err := d.DialWorkerPod("pod-a")
	if err != nil {
		t.Fatalf("DialWorkerPod(pod-a) error = %v", err)
	}
	_, releaseSecond, err := d.DialWorkerPod("pod-b")
	if err != nil {
		t.Fatalf("DialWorkerPod(pod-b) error = %v", err)
	}
	defer releaseSecond()

	if got := first.GetState(); got == connectivity.Shutdown {
		t.Fatal("active conn closed before caller released it")
	}
	releaseFirst()
	if got := first.GetState(); got != connectivity.Shutdown {
		t.Errorf("over-capacity conn state after release = %v, want %v", got, connectivity.Shutdown)
	}
}

// TestWorkerDialerReusesPooledConn pins the pool hit path: dialing the same
// pod twice returns the same live connection.
func TestWorkerDialerReusesPooledConn(t *testing.T) {
	d := newWorkerDialer(2)
	t.Cleanup(d.Close)

	first, releaseFirst, err := d.DialWorkerPod("pod-a")
	if err != nil {
		t.Fatalf("DialWorkerPod(pod-a) error = %v", err)
	}
	defer releaseFirst()
	second, releaseSecond, err := d.DialWorkerPod("pod-a")
	if err != nil {
		t.Fatalf("DialWorkerPod(pod-a) again error = %v", err)
	}
	defer releaseSecond()
	if first != second {
		t.Errorf("second dial returned a different conn; want the pooled one")
	}
	if got := first.GetState(); got == connectivity.Shutdown {
		t.Errorf("pooled conn is shut down; want it live")
	}
}

// TestWorkerDialerConcurrentDialsShareConn pins that concurrent first dials
// for a pod share one conn.
func TestWorkerDialerConcurrentDialsShareConn(t *testing.T) {
	d := newWorkerDialer(1)
	t.Cleanup(d.Close)

	var mu sync.Mutex
	conns := map[*grpc.ClientConn]bool{}
	start := make(chan struct{})
	var wg sync.WaitGroup
	for range 64 {
		wg.Go(func() {
			<-start
			c, release, err := d.DialWorkerPod("pod-a")
			if err != nil {
				t.Errorf("DialWorkerPod(pod-a) error = %v", err)
				return
			}
			defer release()
			mu.Lock()
			conns[c] = true
			mu.Unlock()
		})
	}
	close(start)
	wg.Wait()

	if len(conns) != 1 {
		t.Errorf("distinct conns from concurrent dials = %d, want 1", len(conns))
	}
}
