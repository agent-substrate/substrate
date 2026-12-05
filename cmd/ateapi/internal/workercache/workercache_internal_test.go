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

package workercache

import (
	"context"
	"fmt"
	"testing"
	"time"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
)

type staticStore struct {
	workers []*ateapi.Worker
}

func (s *staticStore) WatchWorkers(context.Context) (*store.WorkerWatch, error) {
	return store.NewWorkerWatch(make(chan store.WorkerEvent), func() {}), nil
}

func (s *staticStore) ListWorkers(context.Context, store.ListOptions) (store.ListResponse[*ateapi.Worker], error) {
	return store.ListResponse[*ateapi.Worker]{Items: s.workers}, nil
}

func testWorker(name string, version int64, node string, lbls map[string]string, allocated int32) *ateapi.Worker {
	return &ateapi.Worker{
		Metadata: &ateapi.ResourceMetadata{
			Name:    name,
			Version: version,
		},
		WorkerPod: name,
		NodeName:  node,
		Labels:    lbls,
		Status: &ateapi.WorkerStatus{
			State:     ateapi.WorkerState_WORKER_STATE_ACTIVE,
			Allocated: &ateapi.WorkerResources{Actors: allocated},
		},
	}
}

func TestCache_StatusOnlyUpdatesPreserveBucketSnapshots(t *testing.T) {
	w1 := testWorker("w1", 1, "node-a", map[string]string{"pool": "p0", "domain": "d0"}, 0)
	w2 := testWorker("w2", 1, "node-b", map[string]string{"pool": "p0", "domain": "d1"}, 0)
	c := New(&staticStore{workers: []*ateapi.Worker{w1, w2}}, time.Hour)
	if err := c.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	// Materialize all snapshots (all, node, and label buckets).
	if err := c.ForEachMatching(nil, nil, func(*ateapi.Worker) bool { return true }); err != nil {
		t.Fatalf("ForEachMatching(all): %v", err)
	}
	if err := c.ForEachMatching([]string{"node-a"}, nil, func(*ateapi.Worker) bool { return true }); err != nil {
		t.Fatalf("ForEachMatching(node-a): %v", err)
	}
	if err := c.ForEachMatching(nil, [][2]string{{"pool", "p0"}}, func(*ateapi.Worker) bool { return true }); err != nil {
		t.Fatalf("ForEachMatching(pool): %v", err)
	}
	if err := c.ForEachMatching(nil, [][2]string{{"domain", "d0"}}, func(*ateapi.Worker) bool { return true }); err != nil {
		t.Fatalf("ForEachMatching(domain): %v", err)
	}

	c.mu.RLock()
	allSnap := c.allSnapshot.Load()
	nodeASnap := c.byNode["node-a"].snapshot.Load()
	poolSnap := c.byLabel[labelKey{key: "pool", value: "p0"}].snapshot.Load()
	domainD0Snap := c.byLabel[labelKey{key: "domain", value: "d0"}].snapshot.Load()
	c.mu.RUnlock()

	if allSnap == nil || nodeASnap == nil || poolSnap == nil || domainD0Snap == nil {
		t.Fatalf("expected non-nil warmed snapshots")
	}

	// Status-only update (bind/release/heartbeat): node and labels unchanged.
	w1Updated := testWorker("w1", 2, "node-a", map[string]string{"pool": "p0", "domain": "d0"}, 3)
	c.applyEvent(store.WorkerEvent{Type: store.WorkerEventUpdated, Worker: w1Updated})

	c.mu.RLock()
	if got := c.allSnapshot.Load(); got != allSnap {
		t.Errorf("allSnapshot invalidated on status-only update")
	}
	if got := c.byNode["node-a"].snapshot.Load(); got != nodeASnap {
		t.Errorf("byNode[node-a] snapshot invalidated on status-only update")
	}
	if got := c.byLabel[labelKey{key: "pool", value: "p0"}].snapshot.Load(); got != poolSnap {
		t.Errorf("byLabel[pool=p0] snapshot invalidated on status-only update")
	}
	if got := c.byLabel[labelKey{key: "domain", value: "d0"}].snapshot.Load(); got != domainD0Snap {
		t.Errorf("byLabel[domain=d0] snapshot invalidated on status-only update")
	}
	c.mu.RUnlock()

	// Readers must immediately see the updated status via every visitor path.
	var seenActors int32
	if err := c.ForEachMatching([]string{"node-a"}, [][2]string{{"pool", "p0"}}, func(w *ateapi.Worker) bool {
		if w.GetMetadata().GetName() == "w1" {
			seenActors = w.GetStatus().GetAllocated().GetActors()
		}
		return true
	}); err != nil {
		t.Fatalf("ForEachMatching: %v", err)
	}
	if seenActors != 3 {
		t.Fatalf("ForEachMatching observed actors=%d, want 3", seenActors)
	}

	// Label-only change on domain: unaffected buckets (all, node-a, pool=p0)
	// must NOT be invalidated, while domain=d0 is cleaned up and domain=d2 added.
	w1Relabeled := testWorker("w1", 3, "node-a", map[string]string{"pool": "p0", "domain": "d2"}, 4)
	c.applyEvent(store.WorkerEvent{Type: store.WorkerEventUpdated, Worker: w1Relabeled})

	c.mu.RLock()
	if got := c.allSnapshot.Load(); got != allSnap {
		t.Errorf("allSnapshot invalidated on label-only update")
	}
	if got := c.byNode["node-a"].snapshot.Load(); got != nodeASnap {
		t.Errorf("byNode[node-a] snapshot invalidated on label-only update")
	}
	if got := c.byLabel[labelKey{key: "pool", value: "p0"}].snapshot.Load(); got != poolSnap {
		t.Errorf("byLabel[pool=p0] snapshot invalidated when only domain label changed")
	}
	if _, ok := c.byLabel[labelKey{key: "domain", value: "d0"}]; ok {
		t.Errorf("stale bucket domain=d0 still present after relabel")
	}
	if b := c.byLabel[labelKey{key: "domain", value: "d2"}]; b == nil || len(b.members) != 1 {
		t.Errorf("expected domain=d2 bucket with 1 member after relabel")
	}
	c.mu.RUnlock()

	// Node move: pool=p0 and domain=d2 must stay intact while node buckets update.
	if err := c.ForEachMatching(nil, [][2]string{{"domain", "d2"}}, func(*ateapi.Worker) bool { return true }); err != nil {
		t.Fatalf("ForEachMatching(d2): %v", err)
	}
	c.mu.RLock()
	domainD2Snap := c.byLabel[labelKey{key: "domain", value: "d2"}].snapshot.Load()
	c.mu.RUnlock()

	w1Moved := testWorker("w1", 4, "node-c", map[string]string{"pool": "p0", "domain": "d2"}, 5)
	c.applyEvent(store.WorkerEvent{Type: store.WorkerEventUpdated, Worker: w1Moved})

	c.mu.RLock()
	if got := c.byLabel[labelKey{key: "pool", value: "p0"}].snapshot.Load(); got != poolSnap {
		t.Errorf("byLabel[pool=p0] snapshot invalidated on node-only move")
	}
	if got := c.byLabel[labelKey{key: "domain", value: "d2"}].snapshot.Load(); got != domainD2Snap {
		t.Errorf("byLabel[domain=d2] snapshot invalidated on node-only move")
	}
	if _, ok := c.byNode["node-a"]; ok {
		t.Errorf("stale bucket node-a still present after node move")
	}
	if b := c.byNode["node-c"]; b == nil || len(b.members) != 1 {
		t.Errorf("expected node-c bucket with 1 member after node move")
	}
	c.mu.RUnlock()
}

func TestCache_MatchingSlotsLocked_LabelWinsTieAgainstMultipleNodes(t *testing.T) {
	// 3 workers total: node-a (1) + node-b (1) = 2 ties domain=d0 (2).
	w1 := testWorker("w1", 1, "node-a", map[string]string{"domain": "d0"}, 0)
	w2 := testWorker("w2", 1, "node-b", map[string]string{"domain": "d0"}, 0)
	w3 := testWorker("w3", 1, "node-c", map[string]string{"domain": "d1"}, 0)
	c := New(&staticStore{workers: []*ateapi.Worker{w1, w2, w3}}, time.Hour)
	if err := c.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	var buf [8][]*workerSlot
	c.mu.RLock()
	single, nodeBuckets := c.matchingSlotsLocked([]string{"node-a", "node-b"}, [][2]string{{"domain", "d0"}}, buf[:0])
	c.mu.RUnlock()

	if len(single) != 2 || len(nodeBuckets) != 0 {
		t.Fatalf("matchingSlotsLocked tie = (single=%d, nodeBuckets=%d), want (2, 0)", len(single), len(nodeBuckets))
	}
}

// BenchmarkForEachMatching_UnderStatusChurn interleaves status-only updates
// (simulating continuous binds/releases/heartbeats) with broad pool=p0 bucket
// reads, proving bucket snapshots are never rebuilt or reallocated.
func BenchmarkForEachMatching_UnderStatusChurn(b *testing.B) {
	const n = 10000
	workers := make([]*ateapi.Worker, 0, n)
	for i := range n {
		workers = append(workers, testWorker(
			fmt.Sprintf("w-%d", i),
			1,
			fmt.Sprintf("node-%d", i/4),
			map[string]string{"pool": "p0", "domain": fmt.Sprintf("d-%d", i/16)},
			1,
		))
	}
	c := New(&staticStore{workers: workers}, time.Hour)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := c.Start(ctx); err != nil {
		b.Fatal(err)
	}

	poolFilter := [][2]string{{"pool", "p0"}}
	domainFilter := [][2]string{{"pool", "p0"}, {"domain", "d-100"}}
	// Warm both bucket snapshots before timing.
	if err := c.ForEachMatching(nil, poolFilter, func(*ateapi.Worker) bool { return true }); err != nil {
		b.Fatal(err)
	}
	if err := c.ForEachMatching(nil, domainFilter, func(*ateapi.Worker) bool { return true }); err != nil {
		b.Fatal(err)
	}

	// Pre-allocate an alternating pair of status-only updates for w-1600
	// (which belongs to both pool=p0 and domain=d-100).
	updateA := testWorker("w-1600", 2, "node-400", map[string]string{"pool": "p0", "domain": "d-100"}, 2)
	updateB := testWorker("w-1600", 2, "node-400", map[string]string{"pool": "p0", "domain": "d-100"}, 3)

	b.Run("status-update+narrow-read/n=10000", func(b *testing.B) {
		b.ReportAllocs()
		i := 0
		for b.Loop() {
			w := updateA
			if i&1 == 1 {
				w = updateB
			}
			i++
			c.applyEvent(store.WorkerEvent{Type: store.WorkerEventUpdated, Worker: w})
			count := 0
			if err := c.ForEachMatching(nil, domainFilter, func(*ateapi.Worker) bool {
				count++
				return true
			}); err != nil || count != 16 {
				b.Fatalf("ForEachMatching() = (%d, %v), want (16, nil)", count, err)
			}
		}
	})

	b.Run("status-update+broad-pool-read/n=10000", func(b *testing.B) {
		b.ReportAllocs()
		i := 0
		for b.Loop() {
			w := updateA
			if i&1 == 1 {
				w = updateB
			}
			i++
			c.applyEvent(store.WorkerEvent{Type: store.WorkerEventUpdated, Worker: w})
			count := 0
			if err := c.ForEachMatching(nil, poolFilter, func(*ateapi.Worker) bool {
				count++
				return true
			}); err != nil || count != n {
				b.Fatalf("ForEachMatching() = (%d, %v), want (%d, nil)", count, err, n)
			}
		}
	})
}
