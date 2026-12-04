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

package workercache_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/cmd/ateapi/internal/workercache"
	"google.golang.org/protobuf/testing/protocmp"
	"k8s.io/apimachinery/pkg/util/wait"
)

func TestCache_NotReadyBeforeStart(t *testing.T) {
	c := workercache.New(newFakeStore(), time.Hour)
	_, err := c.Workers()
	if err == nil {
		t.Fatal("expected error from Workers before Start, got nil")
	}
	if _, err := c.Worker(workerName("ns", "pod")); err == nil {
		t.Fatal("expected error from Worker before Start, got nil")
	}
}

func TestCache_SyncsOnStart(t *testing.T) {
	w1 := makeWorker("ns", "pod1", 1)
	w2 := makeWorker("ns", "pod2", 1)

	c := workercache.New(newFakeStore(w1, w2), time.Hour)
	ctx := t.Context()

	if err := c.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	got, err := c.Workers()
	if err != nil {
		t.Fatalf("Workers: %v", err)
	}
	if diff := cmp.Diff([]*ateapi.Worker{w1, w2}, got, protocmp.Transform(), workerSortOpt); diff != "" {
		t.Errorf("workers mismatch (-want +got):\n%s", diff)
	}
}

func TestCache_Worker(t *testing.T) {
	want := makeWorker("ns", "pod", 1)
	c := workercache.New(newFakeStore(want), time.Hour)
	if err := c.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	got, err := c.Worker(workerName("ns", "pod"))
	if err != nil {
		t.Fatalf("Worker: %v", err)
	}
	if diff := cmp.Diff(want, got, protocmp.Transform()); diff != "" {
		t.Errorf("worker mismatch (-want +got):\n%s", diff)
	}
	if _, err := c.Worker(workerName("ns", "missing")); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("missing Worker error = %v, want store.ErrNotFound", err)
	}
}

func TestCache_CreatedEvent(t *testing.T) {
	fs := newFakeStore()
	c := workercache.New(fs, time.Hour)
	ctx := t.Context()

	if err := c.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	w := makeWorker("ns", "pod1", 1)
	fs.send(store.WorkerEvent{Type: store.WorkerEventCreated, Worker: w})

	eventually(t, func() bool {
		workers, err := c.Workers()
		return err == nil && len(workers) == 1
	}, 2*time.Second)

	got, _ := c.Workers()
	if diff := cmp.Diff([]*ateapi.Worker{w}, got, protocmp.Transform(), workerSortOpt); diff != "" {
		t.Errorf("workers mismatch (-want +got):\n%s", diff)
	}
}

func TestCache_UpdatedEvent_NewerVersionApplied(t *testing.T) {
	w := makeWorker("ns", "pod1", 1)
	fs := newFakeStore(w)
	c := workercache.New(fs, time.Hour)
	ctx := t.Context()

	if err := c.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	updated := makeWorker("ns", "pod1", 2)
	updated.Status.Allocated = &ateapi.WorkerResources{Actors: 1}
	fs.send(store.WorkerEvent{Type: store.WorkerEventUpdated, Worker: updated})

	eventually(t, func() bool {
		workers, err := c.Workers()
		if err != nil || len(workers) != 1 {
			return false
		}
		return workers[0].GetStatus().GetAllocated().GetActors() == 1
	}, 2*time.Second)

	got, _ := c.Workers()
	if diff := cmp.Diff([]*ateapi.Worker{updated}, got, protocmp.Transform(), workerSortOpt); diff != "" {
		t.Errorf("workers mismatch (-want +got):\n%s", diff)
	}
}

func TestCache_UpdatedEvent_OlderVersionIgnored(t *testing.T) {
	w := makeWorker("ns", "pod1", 5)
	fs := newFakeStore(w)
	c := workercache.New(fs, time.Hour)
	ctx := t.Context()

	if err := c.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	// Send a stale update followed by a sentinel we can detect.
	stale := makeWorker("ns", "pod1", 3)
	stale.Status.Allocated = &ateapi.WorkerResources{Actors: 7}
	fs.send(store.WorkerEvent{Type: store.WorkerEventUpdated, Worker: stale})

	sentinel := makeWorker("ns", "pod2", 1)
	fs.send(store.WorkerEvent{Type: store.WorkerEventCreated, Worker: sentinel})

	// Wait for the sentinel to be processed so we know the stale event was also handled.
	eventually(t, func() bool {
		workers, err := c.Workers()
		return err == nil && len(workers) == 2
	}, 2*time.Second)

	got, _ := c.Workers()
	if diff := cmp.Diff([]*ateapi.Worker{w, sentinel}, got, protocmp.Transform(), workerSortOpt); diff != "" {
		t.Errorf("workers mismatch (-want +got):\n%s", diff)
	}
}

func TestCache_DeletedEvent(t *testing.T) {
	w := makeWorker("ns", "pod1", 1)
	fs := newFakeStore(w)
	c := workercache.New(fs, time.Hour)
	ctx := t.Context()

	if err := c.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	// Delete events carry only the name.
	fs.send(store.WorkerEvent{
		Type:   store.WorkerEventDeleted,
		Worker: &ateapi.Worker{Metadata: &ateapi.ResourceMetadata{Name: workerName("ns", "pod1")}},
	})

	eventually(t, func() bool {
		workers, err := c.Workers()
		return err == nil && len(workers) == 0
	}, 2*time.Second)
}

func TestCache_Disconnect_ResyncsWithFreshSnapshot(t *testing.T) {
	w1 := makeWorker("ns", "pod1", 1)
	fs := newFakeStore(w1)
	c := workercache.New(fs, time.Hour)
	ctx := t.Context()

	if err := c.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	// Add a worker to the store snapshot and disconnect to trigger resync.
	w2 := makeWorker("ns", "pod2", 1)
	fs.setWorkers(w1, w2)
	fs.disconnect()

	// After resync the cache should reflect the updated snapshot.
	eventually(t, func() bool {
		workers, err := c.Workers()
		return err == nil && len(workers) == 2
	}, 2*time.Second)

	got, _ := c.Workers()
	if diff := cmp.Diff([]*ateapi.Worker{w1, w2}, got, protocmp.Transform(), workerSortOpt); diff != "" {
		t.Errorf("workers after resync (-want +got):\n%s", diff)
	}
}

func TestCache_MultipleDisconnects(t *testing.T) {
	fs := newFakeStore()
	c := workercache.New(fs, time.Hour)
	ctx := t.Context()

	if err := c.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	// Disconnect three times, each time adding a worker to the snapshot.
	for i := range 3 {
		pod := makeWorker("ns", string(rune('a'+i)), 1)
		fs.setWorkers(append(fs.workers[:i], pod)...)
		fs.disconnect()

		want := i + 1
		eventually(t, func() bool {
			workers, err := c.Workers()
			return err == nil && len(workers) == want
		}, 2*time.Second)
	}
}

func TestCache_WatchClosedOnListWorkersFailure(t *testing.T) {
	fs := newFakeStore()
	fs.listErr = errors.New("store unavailable")
	c := workercache.New(fs, time.Hour)

	if err := c.Start(t.Context()); err == nil {
		t.Fatal("expected Start to fail when ListWorkers errors")
	}

	fs.mu.Lock()
	closes := fs.closes
	fs.mu.Unlock()
	if closes != 1 {
		t.Fatalf("expected watch to be closed once on sync failure, got %d closes", closes)
	}
}

func TestCache_WatchClosedOnShutdown(t *testing.T) {
	fs := newFakeStore()
	c := workercache.New(fs, time.Hour)
	ctx, cancel := context.WithCancel(t.Context())

	if err := c.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	cancel()

	eventually(t, func() bool {
		fs.mu.Lock()
		defer fs.mu.Unlock()
		return fs.closes == 1
	}, 2*time.Second)
}

func TestCache_WatchClosedOnDisconnectAndShutdown(t *testing.T) {
	fs := newFakeStore()
	c := workercache.New(fs, time.Hour)
	ctx, cancel := context.WithCancel(t.Context())

	if err := c.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	// Disconnect: the old watch should be closed and a new one opened.
	fs.disconnect()
	eventually(t, func() bool {
		fs.mu.Lock()
		defer fs.mu.Unlock()
		return fs.closes == 1
	}, 2*time.Second)

	// Shutdown: the new watch should also be closed.
	cancel()
	eventually(t, func() bool {
		fs.mu.Lock()
		defer fs.mu.Unlock()
		return fs.closes == 2
	}, 2*time.Second)
}

func TestCache_Relist_RecoversFromMissedCreate(t *testing.T) {
	w1 := makeWorker("ns", "pod1", 1)
	fs := newFakeStore(w1)
	c := workercache.New(fs, 10*time.Millisecond)

	if err := c.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	// Add a worker directly to the store without sending a watch event,
	// simulating a silent PUBLISH failure.
	w2 := makeWorker("ns", "pod2", 1)
	fs.setWorkers(w1, w2)

	eventually(t, func() bool {
		workers, err := c.Workers()
		return err == nil && len(workers) == 2
	}, 2*time.Second)

	got, _ := c.Workers()
	if diff := cmp.Diff([]*ateapi.Worker{w1, w2}, got, protocmp.Transform(), workerSortOpt); diff != "" {
		t.Errorf("workers after relist (-want +got):\n%s", diff)
	}
}

func TestCache_Relist_RecoversFromMissedDelete(t *testing.T) {
	w1 := makeWorker("ns", "pod1", 1)
	w2 := makeWorker("ns", "pod2", 1)
	fs := newFakeStore(w1, w2)
	c := workercache.New(fs, 10*time.Millisecond)

	if err := c.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	// Remove a worker from the store without a watch event,
	// simulating a silent PUBLISH failure on delete.
	fs.setWorkers(w1)

	eventually(t, func() bool {
		workers, err := c.Workers()
		return err == nil && len(workers) == 1
	}, 2*time.Second)

	got, _ := c.Workers()
	if diff := cmp.Diff([]*ateapi.Worker{w1}, got, protocmp.Transform(), workerSortOpt); diff != "" {
		t.Errorf("workers after relist (-want +got):\n%s", diff)
	}
}

func TestCache_Relist_FailureIsNonFatal(t *testing.T) {
	w1 := makeWorker("ns", "pod1", 1)
	fs := newFakeStore(w1)
	c := workercache.New(fs, 10*time.Millisecond)

	if err := c.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	// Make ListWorkers fail to simulate a transient store error.
	fs.mu.Lock()
	fs.listErr = errors.New("store unavailable")
	fs.mu.Unlock()

	// Wait long enough for at least one relist attempt.
	time.Sleep(50 * time.Millisecond)

	// Clear the error; the cache should still be usable with the old snapshot.
	fs.mu.Lock()
	fs.listErr = nil
	fs.mu.Unlock()

	workers, err := c.Workers()
	if err != nil {
		t.Fatalf("Workers: %v", err)
	}
	if diff := cmp.Diff([]*ateapi.Worker{w1}, workers, protocmp.Transform(), workerSortOpt); diff != "" {
		t.Errorf("workers mismatch (-want +got):\n%s", diff)
	}
}

type fakeStore struct {
	store.Interface

	mu        sync.Mutex
	workers   []*ateapi.Worker
	watchCh   chan store.WorkerEvent
	listErr   error       // if set, ListWorkers returns it
	closes    int         // number of times a returned watch was Closed
	listTimes []time.Time // timestamps of ListWorkers calls
}

func newFakeStore(workers ...*ateapi.Worker) *fakeStore {
	return &fakeStore{
		workers: workers,
		watchCh: make(chan store.WorkerEvent, 16),
	}
}

func (f *fakeStore) WatchWorkers(_ context.Context) (*store.WorkerWatch, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return store.NewWorkerWatch(f.watchCh, func() {
		f.mu.Lock()
		f.closes++
		f.mu.Unlock()
	}), nil
}

func (f *fakeStore) ListWorkers(_ context.Context, _ store.ListOptions) (store.ListResponse[*ateapi.Worker], error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.listTimes = append(f.listTimes, time.Now())
	if f.listErr != nil {
		return store.ListResponse[*ateapi.Worker]{}, f.listErr
	}
	out := make([]*ateapi.Worker, len(f.workers))
	copy(out, f.workers)
	return store.ListResponse[*ateapi.Worker]{Items: out}, nil
}

func (f *fakeStore) recordedListTimes() []time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]time.Time, len(f.listTimes))
	copy(out, f.listTimes)
	return out
}

func (f *fakeStore) send(event store.WorkerEvent) {
	f.mu.Lock()
	ch := f.watchCh
	f.mu.Unlock()
	ch <- event
}

func (f *fakeStore) setWorkers(workers ...*ateapi.Worker) {
	f.mu.Lock()
	f.workers = workers
	f.mu.Unlock()
}

func (f *fakeStore) disconnect() {
	f.mu.Lock()
	old := f.watchCh
	f.watchCh = make(chan store.WorkerEvent, 16)
	f.mu.Unlock()
	close(old)
}

// workerName stands in for the pod UID that names a real Worker. The tests only
// need it to be stable and unique per pod.
func workerName(namespace, pod string) string {
	return "uid-" + namespace + "-" + pod
}

func makeWorker(namespace, pod string, version int64) *ateapi.Worker {
	return &ateapi.Worker{
		Metadata: &ateapi.ResourceMetadata{
			Name:    workerName(namespace, pod),
			Version: version,
		},
		WorkerNamespace: namespace,
		WorkerPod:       pod,
		WorkerPodUid:    workerName(namespace, pod),
		Status:          &ateapi.WorkerStatus{},
	}
}

// workerSortOpt compares workers ignoring ordering.
var workerSortOpt = cmpopts.SortSlices(func(a, b *ateapi.Worker) bool {
	if a.GetWorkerNamespace() != b.GetWorkerNamespace() {
		return a.GetWorkerNamespace() < b.GetWorkerNamespace()
	}
	return a.GetWorkerPod() < b.GetWorkerPod()
})

// eventually polls condition every 10ms until it returns true or timeout elapses.
func eventually(t *testing.T, condition func() bool, timeout time.Duration) {
	t.Helper()
	err := wait.PollUntilContextTimeout(t.Context(), 10*time.Millisecond, timeout, true, func(context.Context) (bool, error) {
		return condition(), nil
	})
	if err != nil {
		t.Fatal("condition not met within timeout")
	}
}

// The watch may replay an event or deliver one out of order, so an event
// older than what the cache already holds must not regress it.
func TestCache_WatchEventsAreFenced(t *testing.T) {
	w := makeWorker("ns", "pod1", 1)
	fs := newFakeStore(w)
	c := workercache.New(fs, time.Hour)
	if err := c.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	updated := makeWorker("ns", "pod1", 2)
	updated.Status.Allocated = &ateapi.WorkerResources{Actors: 1}
	fs.send(store.WorkerEvent{Type: store.WorkerEventUpdated, Worker: updated})
	eventually(t, func() bool {
		w, err := c.Worker(workerName("ns", "pod1"))
		return err == nil && w.GetMetadata().GetVersion() == 2 && w.GetStatus().GetAllocated().GetActors() == 1
	}, 2*time.Second)

	// A replayed and an older event must both be no-ops.
	fs.send(store.WorkerEvent{Type: store.WorkerEventUpdated, Worker: updated})
	fs.send(store.WorkerEvent{Type: store.WorkerEventUpdated, Worker: makeWorker("ns", "pod1", 1)})
	// Ordering on the channel means observing a later event proves the two
	// above were already applied.
	fs.send(store.WorkerEvent{Type: store.WorkerEventCreated, Worker: makeWorker("ns", "pod2", 1)})
	eventually(t, func() bool {
		_, err := c.Worker(workerName("ns", "pod2"))
		return err == nil
	}, 2*time.Second)

	got, err := c.Worker(workerName("ns", "pod1"))
	if err != nil {
		t.Fatalf("Worker: %v", err)
	}
	if got.GetMetadata().GetVersion() != 2 || got.GetStatus().GetAllocated().GetActors() != 1 {
		t.Fatalf("stale event regressed the cache to version %d", got.GetMetadata().GetVersion())
	}
}

// handlerRecorder records the Workers a Cache handler is called with.
type handlerRecorder struct {
	mu   sync.Mutex
	seen []*ateapi.Worker
}

func (h *handlerRecorder) handle(w *ateapi.Worker) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.seen = append(h.seen, w)
}

// versions returns the versions the handler saw for the named Worker, in order.
func (h *handlerRecorder) versions(name string) []int64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	var out []int64
	for _, w := range h.seen {
		if w.GetMetadata().GetName() == name {
			out = append(out, w.GetMetadata().GetVersion())
		}
	}
	return out
}

// A handler added after Start is first called with what the cache holds.
func TestCache_AddHandler_ReplaysCurrentWorkers(t *testing.T) {
	c := workercache.New(newFakeStore(makeWorker("ns", "pod1", 1), makeWorker("ns", "pod2", 3)), time.Hour)
	if err := c.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	var h handlerRecorder
	c.AddHandler(h.handle)

	if diff := cmp.Diff([]int64{1}, h.versions(workerName("ns", "pod1"))); diff != "" {
		t.Errorf("pod1 versions (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff([]int64{3}, h.versions(workerName("ns", "pod2"))); diff != "" {
		t.Errorf("pod2 versions (-want +got):\n%s", diff)
	}
}

// A handler sees each change the cache applies, and not an event it fences
// off as stale or a delete.
func TestCache_AddHandler_SeesAppliedEvents(t *testing.T) {
	fs := newFakeStore(makeWorker("ns", "pod1", 2))
	c := workercache.New(fs, time.Hour)
	if err := c.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	var h handlerRecorder
	c.AddHandler(h.handle)

	fs.send(store.WorkerEvent{Type: store.WorkerEventUpdated, Worker: makeWorker("ns", "pod1", 1)})
	fs.send(store.WorkerEvent{Type: store.WorkerEventUpdated, Worker: makeWorker("ns", "pod1", 3)})
	fs.send(store.WorkerEvent{Type: store.WorkerEventCreated, Worker: makeWorker("ns", "pod2", 1)})
	fs.send(store.WorkerEvent{Type: store.WorkerEventDeleted, Worker: makeWorker("ns", "pod2", 1)})
	eventually(t, func() bool {
		_, err := c.Worker(workerName("ns", "pod2"))
		return errors.Is(err, store.ErrNotFound) && len(h.versions(workerName("ns", "pod2"))) == 1
	}, 2*time.Second)

	if diff := cmp.Diff([]int64{2, 3}, h.versions(workerName("ns", "pod1"))); diff != "" {
		t.Errorf("pod1 versions (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff([]int64{1}, h.versions(workerName("ns", "pod2"))); diff != "" {
		t.Errorf("pod2 versions (-want +got):\n%s", diff)
	}
}

// A relist hands the handler each Worker it finds new or changed, so a change
// whose event was missed still reaches it, and leaves the rest alone.
func TestCache_AddHandler_SeesRelistChanges(t *testing.T) {
	unchanged := makeWorker("ns", "pod2", 1)
	fs := newFakeStore(makeWorker("ns", "pod1", 1), unchanged)
	c := workercache.New(fs, 20*time.Millisecond)
	if err := c.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	var h handlerRecorder
	c.AddHandler(h.handle)

	fs.setWorkers(makeWorker("ns", "pod1", 5), unchanged, makeWorker("ns", "pod3", 1))
	eventually(t, func() bool {
		return len(h.versions(workerName("ns", "pod1"))) == 2 && len(h.versions(workerName("ns", "pod3"))) == 1
	}, 2*time.Second)
	// Let a few more relists run over the now-unchanged store.
	time.Sleep(100 * time.Millisecond)

	if diff := cmp.Diff([]int64{1, 5}, h.versions(workerName("ns", "pod1"))); diff != "" {
		t.Errorf("pod1 versions (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff([]int64{1}, h.versions(workerName("ns", "pod2"))); diff != "" {
		t.Errorf("pod2 versions (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff([]int64{1}, h.versions(workerName("ns", "pod3"))); diff != "" {
		t.Errorf("pod3 versions (-want +got):\n%s", diff)
	}
}

func TestNew_PanicsOnNonPositiveRelistInterval(t *testing.T) {
	for _, interval := range []time.Duration{0, -time.Second} {
		t.Run(interval.String(), func(t *testing.T) {
			defer func() {
				if r := recover(); r == nil {
					t.Fatalf("New(store, %v) did not panic, want panic", interval)
				}
			}()
			workercache.New(newFakeStore(), interval)
		})
	}
}

func TestCache_Relist_JitteredInterval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const (
			interval    = 5 * time.Minute
			maxInterval = interval + interval/5
		)
		fs := newFakeStore(makeWorker("ns", "pod1", 1))
		c := workercache.New(fs, interval)
		ctx, cancel := context.WithCancel(t.Context())
		defer func() {
			cancel()
			synctest.Wait()
		}()

		if err := c.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}

		// No periodic relist should fire before the base interval elapses.
		time.Sleep(interval - time.Nanosecond)
		synctest.Wait()
		if got := len(fs.recordedListTimes()); got != 1 {
			t.Fatalf("ListWorkers calls before base interval = %d, want 1 (initial sync only)", got)
		}

		// Advance across enough virtual time for at least 20 periodic relists.
		time.Sleep(20 * maxInterval)
		synctest.Wait()

		times := fs.recordedListTimes()
		if len(times) < 21 {
			t.Fatalf("ListWorkers calls = %d, want at least 21", len(times))
		}
		seen := make(map[time.Duration]struct{})
		for i := 1; i < len(times); i++ {
			d := times[i].Sub(times[i-1])
			if d < interval || d > maxInterval {
				t.Fatalf("relist #%d interval = %v, want in [%v, %v]", i, d, interval, maxInterval)
			}
			seen[d] = struct{}{}
		}
		if len(seen) < 2 {
			t.Fatalf("expected jittered relist intervals to vary, got only %d distinct value(s)", len(seen))
		}
	})
}

func TestCache_Relist_ResetsTimerAfterDisconnectResync(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const (
			interval    = 5 * time.Minute
			maxInterval = interval + interval/5
		)
		w1 := makeWorker("ns", "pod1", 1)
		fs := newFakeStore(w1)
		c := workercache.New(fs, interval)
		ctx, cancel := context.WithCancel(t.Context())
		defer func() {
			cancel()
			synctest.Wait()
		}()

		if err := c.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}

		// Disconnect near the end of the first interval; resync runs a full
		// relist and must push the next periodic relist out by a fresh interval.
		time.Sleep(4 * time.Minute)
		fs.disconnect()
		synctest.Wait()

		fs.mu.Lock()
		closes := fs.closes
		fs.mu.Unlock()
		if closes != 1 {
			t.Fatalf("watch closes after disconnect = %d, want 1", closes)
		}
		if got := len(fs.recordedListTimes()); got != 2 {
			t.Fatalf("ListWorkers calls after resync = %d, want 2", got)
		}

		// Add w2 silently and advance 4 more minutes (to t0+8m, well past the
		// original t0+6m upper bound). No periodic relist should fire yet.
		w2 := makeWorker("ns", "pod2", 1)
		fs.setWorkers(w1, w2)
		time.Sleep(4 * time.Minute)
		synctest.Wait()

		if got := len(fs.recordedListTimes()); got != 2 {
			t.Fatalf("ListWorkers calls 4m after resync = %d, want 2 (timer should have reset on resync)", got)
		}
		got, err := c.Workers()
		if err != nil {
			t.Fatalf("Workers: %v", err)
		}
		if diff := cmp.Diff([]*ateapi.Worker{w1}, got, protocmp.Transform(), workerSortOpt); diff != "" {
			t.Errorf("workers before reset relist (-want +got):\n%s", diff)
		}

		// Advance past resync + maxInterval (4m + 6m = 10m from t0); the
		// periodic relist must fire and pick up w2.
		time.Sleep(2 * time.Minute)
		synctest.Wait()

		times := fs.recordedListTimes()
		if len(times) != 3 {
			t.Fatalf("ListWorkers calls after reset interval = %d, want 3", len(times))
		}
		if d := times[2].Sub(times[1]); d < interval || d > maxInterval {
			t.Fatalf("periodic relist delay after resync = %v, want in [%v, %v]", d, interval, maxInterval)
		}
		got, err = c.Workers()
		if err != nil {
			t.Fatalf("Workers: %v", err)
		}
		if diff := cmp.Diff([]*ateapi.Worker{w1, w2}, got, protocmp.Transform(), workerSortOpt); diff != "" {
			t.Errorf("workers after periodic relist (-want +got):\n%s", diff)
		}
	})
}

func makeIndexedWorker(namespace, pod string, version int64, node string, lbls map[string]string) *ateapi.Worker {
	w := makeWorker(namespace, pod, version)
	w.NodeName = node
	w.Labels = lbls
	return w
}

func TestCache_SecondaryIndices_NotReadyBeforeStart(t *testing.T) {
	c := workercache.New(newFakeStore(), time.Hour)
	if _, err := c.WorkersByNode("node-a"); err == nil {
		t.Fatal("expected error from WorkersByNode before Start, got nil")
	}
	if _, err := c.WorkersByLabel("pool", "p0"); err == nil {
		t.Fatal("expected error from WorkersByLabel before Start, got nil")
	}
	if _, err := c.WorkersMatching([]string{"node-a"}, [][2]string{{"pool", "p0"}}); err == nil {
		t.Fatal("expected error from WorkersMatching before Start, got nil")
	}
	if err := c.ForEachByNode("node-a", func(*ateapi.Worker) bool { return true }); err == nil {
		t.Fatal("expected error from ForEachByNode before Start, got nil")
	}
	if err := c.ForEachByLabel("pool", "p0", func(*ateapi.Worker) bool { return true }); err == nil {
		t.Fatal("expected error from ForEachByLabel before Start, got nil")
	}
	if err := c.ForEachMatching([]string{"node-a"}, [][2]string{{"pool", "p0"}}, func(*ateapi.Worker) bool { return true }); err == nil {
		t.Fatal("expected error from ForEachMatching before Start, got nil")
	}
}

func TestCache_SecondaryIndices_Lifecycle(t *testing.T) {
	w1 := makeIndexedWorker("ns", "pod1", 1, "node-a", map[string]string{"pool": "p0", "domain": "d0", "empty": ""})
	w2 := makeIndexedWorker("ns", "pod2", 1, "node-b", map[string]string{"pool": "p0", "domain": "d1"})
	fs := newFakeStore(w1, w2)
	c := workercache.New(fs, time.Hour)
	if err := c.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	assertSlice := func(t *testing.T, label string, got, want []*ateapi.Worker) {
		t.Helper()
		if diff := cmp.Diff(want, got, protocmp.Transform(), workerSortOpt); diff != "" {
			t.Errorf("%s mismatch (-want +got):\n%s", label, diff)
		}
	}

	// Initial sync populates node and label indices (including empty label values).
	got, err := c.WorkersByNode("node-a")
	if err != nil {
		t.Fatalf("WorkersByNode: %v", err)
	}
	assertSlice(t, "WorkersByNode(node-a)", got, []*ateapi.Worker{w1})

	got, err = c.WorkersByLabel("pool", "p0")
	if err != nil {
		t.Fatalf("WorkersByLabel: %v", err)
	}
	assertSlice(t, "WorkersByLabel(pool=p0)", got, []*ateapi.Worker{w1, w2})

	got, err = c.WorkersByLabel("empty", "")
	if err != nil {
		t.Fatalf("WorkersByLabel(empty=''): %v", err)
	}
	assertSlice(t, "WorkersByLabel(empty='')", got, []*ateapi.Worker{w1})

	// Created event adds to node and label indices.
	w3 := makeIndexedWorker("ns", "pod3", 1, "node-a", map[string]string{"pool": "p1", "domain": "d0"})
	fs.send(store.WorkerEvent{Type: store.WorkerEventCreated, Worker: w3})
	eventually(t, func() bool {
		ws, err := c.WorkersByNode("node-a")
		return err == nil && len(ws) == 2
	}, 2*time.Second)
	got, _ = c.WorkersByLabel("pool", "p1")
	assertSlice(t, "after create WorkersByLabel(pool=p1)", got, []*ateapi.Worker{w3})

	// Updated event moves node, mutates/removes/adds labels.
	w1Updated := makeIndexedWorker("ns", "pod1", 2, "node-c", map[string]string{"pool": "p2", "domain": "d0", "extra": "yes"})
	fs.send(store.WorkerEvent{Type: store.WorkerEventUpdated, Worker: w1Updated})
	eventually(t, func() bool {
		ws, err := c.WorkersByNode("node-c")
		return err == nil && len(ws) == 1
	}, 2*time.Second)
	got, _ = c.WorkersByNode("node-a")
	assertSlice(t, "after move WorkersByNode(node-a)", got, []*ateapi.Worker{w3})
	got, _ = c.WorkersByLabel("pool", "p0")
	assertSlice(t, "after relabel WorkersByLabel(pool=p0)", got, []*ateapi.Worker{w2})
	got, _ = c.WorkersByLabel("pool", "p2")
	assertSlice(t, "after relabel WorkersByLabel(pool=p2)", got, []*ateapi.Worker{w1Updated})
	got, _ = c.WorkersByLabel("empty", "")
	assertSlice(t, "after label removal WorkersByLabel(empty='')", got, nil)

	// Stale update must not mutate indices.
	w1Stale := makeIndexedWorker("ns", "pod1", 1, "node-stale", map[string]string{"pool": "stale"})
	fs.send(store.WorkerEvent{Type: store.WorkerEventUpdated, Worker: w1Stale})
	// Name-only delete event removes worker from its indexed node and labels.
	fs.send(store.WorkerEvent{
		Type:   store.WorkerEventDeleted,
		Worker: &ateapi.Worker{Metadata: &ateapi.ResourceMetadata{Name: workerName("ns", "pod3")}},
	})
	eventually(t, func() bool {
		ws, err := c.WorkersByNode("node-a")
		return err == nil && len(ws) == 0
	}, 2*time.Second)
	got, _ = c.WorkersByNode("node-stale")
	assertSlice(t, "stale update ignored WorkersByNode(node-stale)", got, nil)
	got, _ = c.WorkersByLabel("pool", "p1")
	assertSlice(t, "after delete WorkersByLabel(pool=p1)", got, nil)

	// Forget removes worker from all secondary indices immediately.
	c.Forget(workerName("ns", "pod1"))
	got, _ = c.WorkersByNode("node-c")
	assertSlice(t, "after Forget WorkersByNode(node-c)", got, nil)
	got, _ = c.WorkersByLabel("pool", "p2")
	assertSlice(t, "after Forget WorkersByLabel(pool=p2)", got, nil)
}

func TestCache_SecondaryIndices_RelistRebuildsIndices(t *testing.T) {
	w1 := makeIndexedWorker("ns", "pod1", 1, "node-a", map[string]string{"pool": "p0"})
	fs := newFakeStore(w1)
	c := workercache.New(fs, 20*time.Millisecond)
	if err := c.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	w2 := makeIndexedWorker("ns", "pod2", 1, "node-relist", map[string]string{"pool": "relisted"})
	fs.setWorkers(w2)
	eventually(t, func() bool {
		ws, err := c.WorkersByNode("node-relist")
		return err == nil && len(ws) == 1
	}, 2*time.Second)

	got, _ := c.WorkersByNode("node-a")
	if len(got) != 0 {
		t.Errorf("after relist stale node-a still has %d workers, want 0", len(got))
	}
	got, _ = c.WorkersByLabel("pool", "p0")
	if len(got) != 0 {
		t.Errorf("after relist stale label pool=p0 still has %d workers, want 0", len(got))
	}
	got, _ = c.WorkersByLabel("pool", "relisted")
	if diff := cmp.Diff([]*ateapi.Worker{w2}, got, protocmp.Transform(), workerSortOpt); diff != "" {
		t.Errorf("after relist new label mismatch (-want +got):\n%s", diff)
	}
}

func TestCache_WorkersMatching_PicksNarrowestAndFastEmpty(t *testing.T) {
	// 10 workers share pool=p0; 2 share domain=d0; 1 is on node-rare.
	var workers []*ateapi.Worker
	for i := range 10 {
		node := "node-common"
		lbls := map[string]string{"pool": "p0", "domain": "d-other"}
		if i < 2 {
			lbls["domain"] = "d0"
		}
		if i == 0 {
			node = "node-rare"
		}
		workers = append(workers, makeIndexedWorker("ns", string(rune('a'+i)), 1, node, lbls))
	}
	c := workercache.New(newFakeStore(workers...), time.Hour)
	if err := c.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	// Single node (1) beats pool=p0 (10) and domain=d0 (2).
	got, err := c.WorkersMatching([]string{"node-rare"}, [][2]string{{"pool", "p0"}, {"domain", "d0"}})
	if err != nil {
		t.Fatalf("WorkersMatching(node-rare): %v", err)
	}
	if len(got) != 1 || got[0].GetWorkerPod() != "a" {
		t.Fatalf("WorkersMatching(node-rare) returned %d workers, want 1 (pod a)", len(got))
	}

	// Narrow label domain=d0 (2) beats pool=p0 (10) and multi-node common+rare (10).
	got, err = c.WorkersMatching([]string{"node-common", "node-rare"}, [][2]string{{"pool", "p0"}, {"domain", "d0"}})
	if err != nil {
		t.Fatalf("WorkersMatching(narrow label): %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("WorkersMatching(narrow label) returned %d workers, want 2 from domain=d0 bucket", len(got))
	}

	// Duplicate node names do not duplicate returned workers.
	got, err = c.WorkersMatching([]string{"node-rare", "node-rare"}, nil)
	if err != nil {
		t.Fatalf("WorkersMatching(dup nodes): %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("WorkersMatching(dup nodes) returned %d workers, want 1", len(got))
	}

	// Any missing required label or node yields empty slice in O(1).
	for name, tc := range map[string]struct {
		nodes  []string
		labels [][2]string
	}{
		"missing node":  {nodes: []string{"node-missing"}, labels: [][2]string{{"pool", "p0"}}},
		"missing label": {nodes: []string{"node-rare"}, labels: [][2]string{{"pool", "p0"}, {"domain", "missing"}}},
	} {
		got, err := c.WorkersMatching(tc.nodes, tc.labels)
		if err != nil {
			t.Fatalf("%s: unexpected error: %v", name, err)
		}
		if len(got) != 0 {
			t.Fatalf("%s: got %d workers, want 0", name, len(got))
		}
	}

	// Empty node name in requiredNodes does not drop matching label buckets.
	got, err = c.WorkersMatching([]string{""}, [][2]string{{"domain", "d0"}})
	if err != nil {
		t.Fatalf("WorkersMatching(empty node): %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("WorkersMatching(empty node) returned %d workers, want 2", len(got))
	}
}

func TestCache_SecondaryIndices_ConcurrentReadWrite(t *testing.T) {
	w1 := makeIndexedWorker("ns", "pod1", 1, "node-a", map[string]string{"pool": "p0"})
	fs := newFakeStore(w1)
	c := workercache.New(fs, time.Hour)
	if err := c.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	var wg sync.WaitGroup
	stop := make(chan struct{})
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					if ws, err := c.WorkersByNode("node-a"); err == nil {
						for _, w := range ws {
							if w.GetNodeName() != "node-a" {
								t.Errorf("WorkersByNode(node-a) returned worker on %q", w.GetNodeName())
							}
						}
					}
					if ws, err := c.WorkersByLabel("pool", "p0"); err == nil {
						for _, w := range ws {
							if w.GetLabels()["pool"] != "p0" {
								t.Errorf("WorkersByLabel(pool=p0) returned worker with pool=%q", w.GetLabels()["pool"])
							}
						}
					}
					_, _ = c.WorkersMatching([]string{"node-a"}, [][2]string{{"pool", "p0"}})
					_ = c.ForEachByNode("node-a", func(w *ateapi.Worker) bool {
						if w.GetNodeName() != "node-a" {
							t.Errorf("ForEachByNode(node-a) yielded worker on %q", w.GetNodeName())
						}
						return true
					})
					_ = c.ForEachByLabel("pool", "p0", func(w *ateapi.Worker) bool {
						if w.GetLabels()["pool"] != "p0" {
							t.Errorf("ForEachByLabel(pool=p0) yielded worker with pool=%q", w.GetLabels()["pool"])
						}
						return true
					})
					_ = c.ForEachMatching([]string{"node-a"}, [][2]string{{"pool", "p0"}}, func(*ateapi.Worker) bool { return true })
				}
			}
		}()
	}
	for v := int64(2); v <= 200; v++ {
		node := "node-a"
		if v%2 == 0 {
			node = "node-b"
		}
		fs.send(store.WorkerEvent{
			Type:   store.WorkerEventUpdated,
			Worker: makeIndexedWorker("ns", "pod1", v, node, map[string]string{"pool": "p0", "rev": string(rune('a' + v%5))}),
		})
	}
	eventually(t, func() bool {
		w, err := c.Worker(workerName("ns", "pod1"))
		return err == nil && w.GetMetadata().GetVersion() == 200
	}, 2*time.Second)
	close(stop)
	wg.Wait()
}

func TestCache_ForEach_EarlyStopAndLiveStatusUpdates(t *testing.T) {
	w1 := makeIndexedWorker("ns", "pod1", 1, "node-a", map[string]string{"pool": "p0", "domain": "d0"})
	w2 := makeIndexedWorker("ns", "pod2", 1, "node-a", map[string]string{"pool": "p0", "domain": "d0"})
	w3 := makeIndexedWorker("ns", "pod3", 1, "node-b", map[string]string{"pool": "p0", "domain": "d1"})
	fs := newFakeStore(w1, w2, w3)
	c := workercache.New(fs, time.Hour)
	if err := c.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	// Early stop terminates iteration after the first worker.
	visited := 0
	if err := c.ForEachByNode("node-a", func(*ateapi.Worker) bool {
		visited++
		return false
	}); err != nil {
		t.Fatalf("ForEachByNode: %v", err)
	}
	if visited != 1 {
		t.Fatalf("ForEachByNode early stop visited %d workers, want 1", visited)
	}

	visited = 0
	if err := c.ForEachByLabel("pool", "p0", func(*ateapi.Worker) bool {
		visited++
		return false
	}); err != nil {
		t.Fatalf("ForEachByLabel: %v", err)
	}
	if visited != 1 {
		t.Fatalf("ForEachByLabel early stop visited %d workers, want 1", visited)
	}

	visited = 0
	if err := c.ForEachMatching([]string{"node-a", "node-b"}, nil, func(*ateapi.Worker) bool {
		visited++
		return false
	}); err != nil {
		t.Fatalf("ForEachMatching: %v", err)
	}
	if visited != 1 {
		t.Fatalf("ForEachMatching early stop visited %d workers, want 1", visited)
	}

	// Warm all bucket snapshots, then apply a status-only update and verify
	// visitors immediately observe the updated status.
	_ = c.ForEachMatching([]string{"node-a"}, [][2]string{{"pool", "p0"}}, func(*ateapi.Worker) bool { return true })
	_ = c.ForEachMatching([]string{"node-a", "node-b"}, nil, func(*ateapi.Worker) bool { return true })

	w1Updated := makeIndexedWorker("ns", "pod1", 2, "node-a", map[string]string{"pool": "p0", "domain": "d0"})
	w1Updated.Status.Allocated = &ateapi.WorkerResources{Actors: 7}
	fs.send(store.WorkerEvent{Type: store.WorkerEventUpdated, Worker: w1Updated})

	eventually(t, func() bool {
		var got int32
		err := c.ForEachByLabel("pool", "p0", func(w *ateapi.Worker) bool {
			if w.GetWorkerPod() == "pod1" {
				got = w.GetStatus().GetAllocated().GetActors()
				return false
			}
			return true
		})
		return err == nil && got == 7
	}, 2*time.Second)

	var seenInMatching int32
	if err := c.ForEachMatching([]string{"node-a"}, [][2]string{{"pool", "p0"}}, func(w *ateapi.Worker) bool {
		if w.GetWorkerPod() == "pod1" {
			seenInMatching = w.GetStatus().GetAllocated().GetActors()
		}
		return true
	}); err != nil {
		t.Fatalf("ForEachMatching: %v", err)
	}
	if seenInMatching != 7 {
		t.Fatalf("ForEachMatching observed actors=%d, want 7", seenInMatching)
	}
}
