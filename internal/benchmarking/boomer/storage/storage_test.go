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

package storage

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/benchmarking/boomer/dynconfig"
	"go.ate.dev/substrate/internal/benchmarking/boomer/userclass"
	"go.ate.dev/substrate/internal/preview"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type fakeControlClient struct {
	ateapi.ControlClient

	mu             sync.Mutex
	created        []string
	resumed        []string
	suspended      []string
	suspendModes   []ateapi.DurabilityMode
	deleted        []string
	previewHeaders []string

	resumeErrFn  func(name string, attempt int) error
	createErrFn  func(name string) error
	deleteErrFn  func(name string) error
	deleteHookFn func(ctx context.Context, name string) error
	resumeCount  map[string]int
}

func (f *fakeControlClient) recordPreview(ctx context.Context) {
	md, _ := metadata.FromOutgoingContext(ctx)
	vals := md.Get(preview.Header)
	if len(vals) > 0 {
		f.previewHeaders = append(f.previewHeaders, vals[0])
	} else {
		f.previewHeaders = append(f.previewHeaders, "")
	}
}

func (f *fakeControlClient) CreateAtespace(ctx context.Context, _ *ateapi.CreateAtespaceRequest, _ ...grpc.CallOption) (*ateapi.Atespace, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.recordPreview(ctx)
	return &ateapi.Atespace{}, status.Error(codes.AlreadyExists, "exists")
}

func (f *fakeControlClient) CreateActor(ctx context.Context, req *ateapi.CreateActorRequest, _ ...grpc.CallOption) (*ateapi.Actor, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.recordPreview(ctx)
	name := req.GetActor().GetMetadata().GetName()
	if f.createErrFn != nil {
		if err := f.createErrFn(name); err != nil {
			return nil, err
		}
	}
	f.created = append(f.created, name)
	return &ateapi.Actor{}, nil
}

func (f *fakeControlClient) ResumeActor(ctx context.Context, req *ateapi.ResumeActorRequest, _ ...grpc.CallOption) (*ateapi.ResumeActorResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.recordPreview(ctx)
	name := req.GetActor().GetName()
	if f.resumeCount == nil {
		f.resumeCount = make(map[string]int)
	}
	f.resumeCount[name]++
	if f.resumeErrFn != nil {
		if err := f.resumeErrFn(name, f.resumeCount[name]); err != nil {
			return nil, err
		}
	}
	f.resumed = append(f.resumed, name)
	return &ateapi.ResumeActorResponse{}, nil
}

func (f *fakeControlClient) SuspendActor(ctx context.Context, req *ateapi.SuspendActorRequest, _ ...grpc.CallOption) (*ateapi.SuspendActorResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.recordPreview(ctx)
	f.suspended = append(f.suspended, req.GetActor().GetName())
	f.suspendModes = append(f.suspendModes, req.GetOptions().GetMode())
	return &ateapi.SuspendActorResponse{}, nil
}

func (f *fakeControlClient) DeleteActor(ctx context.Context, req *ateapi.DeleteActorRequest, _ ...grpc.CallOption) (*ateapi.Actor, error) {
	name := req.GetActor().GetName()
	f.mu.Lock()
	hook := f.deleteHookFn
	f.mu.Unlock()
	if hook != nil {
		if err := hook(ctx, name); err != nil {
			return nil, err
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.recordPreview(ctx)
	if f.deleteErrFn != nil {
		if err := f.deleteErrFn(name); err != nil {
			return nil, err
		}
	}
	f.deleted = append(f.deleted, name)
	return &ateapi.Actor{}, nil
}

type recordedEvent struct {
	category  string
	name      string
	respBytes int64
	errMsg    string
}

func newTestRuntime(t *testing.T, stub *fakeControlClient, cfgMap map[string]any) (*storageRuntime, *[]recordedEvent, *sync.Mutex) {
	t.Helper()
	holder := dynconfig.NewHolder(storageCodec)
	if cfgMap != nil {
		raw, err := json.Marshal(cfgMap)
		if err != nil {
			t.Fatalf("marshal config: %v", err)
		}
		if _, _, err := holder.Apply(raw); err != nil {
			t.Fatalf("apply config: %v", err)
		}
	}
	runCtx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	var (
		mu     sync.Mutex
		events []recordedEvent
	)
	rt := &storageRuntime{
		cfg: &userclass.Config{
			APIStub:  stub,
			Atespace: "benchmark",
			Dyn:      holder,
		},
		runCtx:     runCtx,
		cancelRun:  cancel,
		actors:     make(map[string]struct{}),
		cleanupSem: make(chan struct{}, 1),
		sleepFn:    func(context.Context, time.Duration) error { return nil },
		recordSuccessFn: func(category, name string, _ time.Duration, respBytes int64) {
			mu.Lock()
			events = append(events, recordedEvent{category: category, name: name, respBytes: respBytes})
			mu.Unlock()
		},
		recordFailureFn: func(category, name string, _ time.Duration, errMsg string) {
			mu.Lock()
			events = append(events, recordedEvent{category: category, name: name, errMsg: errMsg})
			mu.Unlock()
		},
	}
	return rt, &events, &mu
}

func TestStorageKnobsValidation(t *testing.T) {
	tests := []struct {
		name    string
		payload map[string]any
		wantErr string
	}{
		{
			name:    "defaults valid",
			payload: map[string]any{},
		},
		{
			name:    "invalid mode",
			payload: map[string]any{"storage_mode": "bogus"},
			wantErr: "storage_mode",
		},
		{
			name:    "zero actors",
			payload: map[string]any{"storage_actors": 0},
			wantErr: "storage_actors",
		},
		{
			name:    "bad preview bool",
			payload: map[string]any{"storage_preview": "maybe"},
			wantErr: "storage_preview",
		},
		{
			name:    "density max below start",
			payload: map[string]any{"storage_density_start": 50, "storage_density_max": 20},
			wantErr: "storage_density_max",
		},
		{
			name:    "implicit resume mode rejected",
			payload: map[string]any{"resume_mode": "implicit"},
			wantErr: "resume_mode",
		},
		{
			name:    "lifecycle mode none rejected",
			payload: map[string]any{"lifecycle_mode": "none"},
			wantErr: "lifecycle_mode",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			raw, err := json.Marshal(tc.payload)
			if err != nil {
				t.Fatalf("marshal: %v", err)
			}
			_, err = storageCodec.Decode(raw)
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("got err=%v, want substring %q", err, tc.wantErr)
			}
		})
	}
}

func TestLifecycleHappyPathAndPreviewHeader(t *testing.T) {
	stub := &fakeControlClient{}
	rt, events, mu := newTestRuntime(t, stub, map[string]any{
		"storage_mode":    "lifecycle",
		"storage_actors":  2,
		"storage_repeat":  2,
		"storage_settle":  0,
		"storage_preview": "true",
	})

	rt.run(rt.runCtx)

	if len(stub.created) != 4 || len(stub.resumed) != 8 || len(stub.suspended) != 4 || len(stub.deleted) != 4 {
		t.Fatalf("unexpected counts: created=%d resumed=%d suspended=%d deleted=%d",
			len(stub.created), len(stub.resumed), len(stub.suspended), len(stub.deleted))
	}
	for i, mode := range stub.suspendModes {
		if mode != ateapi.DurabilityMode_DURABILITY_MODE_ASYNCHRONOUS {
			t.Fatalf("suspend call %d: got mode %v, want %v", i, mode, ateapi.DurabilityMode_DURABILITY_MODE_ASYNCHRONOUS)
		}
	}
	for i, h := range stub.previewHeaders {
		if h != "true" {
			t.Fatalf("call %d missing preview header: got %q, want %q", i, h, "true")
		}
	}
	if len(rt.trackedActors()) != 0 {
		t.Fatalf("leaked tracked actors: %v", rt.trackedActors())
	}

	mu.Lock()
	defer mu.Unlock()
	counts := make(map[string]int)
	for _, e := range *events {
		if e.errMsg != "" {
			t.Fatalf("unexpected failure event: %+v", e)
		}
		counts[e.category+":"+e.name]++
	}
	for _, want := range []struct {
		key   string
		count int
	}{
		{"grpc:CreateActor", 4},
		{"grpc:ResumeActorFirstResume", 4},
		{"grpc:SuspendActorAsync", 4},
		{"grpc:ResumeActor", 4},
		{"grpc:DeleteActor", 4},
		{"summary:StorageRunDone", 1},
	} {
		if counts[want.key] != want.count {
			t.Errorf("%s: got %d, want %d", want.key, counts[want.key], want.count)
		}
	}
}

func TestDensityStopsOnFailureAndCleansUp(t *testing.T) {
	var createdCount int
	stub := &fakeControlClient{
		resumeErrFn: func(_ string, _ int) error {
			createdCount++
			if createdCount > 4 {
				return status.Error(codes.ResourceExhausted, "no worker has room")
			}
			return nil
		},
	}
	rt, events, mu := newTestRuntime(t, stub, map[string]any{
		"storage_mode":          "density",
		"storage_density_start": 2,
		"storage_density_step":  2,
		"storage_density_max":   6,
		"storage_settle":        0,
	})

	rt.run(rt.runCtx)

	if len(stub.created) != 6 {
		t.Fatalf("created=%d, want 6 (steps 2, 4, and failing step 6)", len(stub.created))
	}
	if len(stub.deleted) != 6 {
		t.Fatalf("deleted=%d, want 6 (all created actors cleaned up)", len(stub.deleted))
	}
	if len(rt.trackedActors()) != 0 {
		t.Fatalf("leaked tracked actors: %v", rt.trackedActors())
	}

	mu.Lock()
	defer mu.Unlock()
	var maxActors int64 = -1
	var doneOK bool
	for _, e := range *events {
		if e.category == "summary" && e.name == "StorageDensityMaxActors" {
			maxActors = e.respBytes
		}
		if e.category == "summary" && e.name == "StorageRunDone" && e.errMsg == "" {
			doneOK = true
		}
	}
	if maxActors != 4 {
		t.Fatalf("StorageDensityMaxActors=%d, want 4", maxActors)
	}
	if !doneOK {
		t.Fatalf("expected successful StorageRunDone after hitting density ceiling")
	}
}

func TestDensityCanceledContextDoesNotRecordFalseStep(t *testing.T) {
	stub := &fakeControlClient{}
	rt, events, mu := newTestRuntime(t, stub, map[string]any{
		"storage_mode":          "density",
		"storage_density_start": 2,
		"storage_density_step":  2,
		"storage_density_max":   4,
		"storage_settle":        0,
	})
	rt.cancelRun()

	err := rt.runDensity(rt.runCtx, rt.knobs(), retryPolicy{sleep: rt.sleep}, true, "cancel")
	if err == nil {
		t.Fatalf("expected context cancellation error, got nil")
	}
	mu.Lock()
	defer mu.Unlock()
	for _, e := range *events {
		if e.name == "DensityStep" {
			t.Fatalf("unexpected DensityStep recorded after cancellation: %+v", e)
		}
	}
}

func TestRetryPolicy(t *testing.T) {
	p := retryPolicy{
		maxConflict: 2,
		contention:  true,
		noRoom:      true,
		sleep:       func(context.Context, time.Duration) error { return nil },
	}

	var c retryCounts
	if _, ok := p.next(status.Error(codes.Aborted, "concurrent update conflict, please retry"), &c, false); !ok {
		t.Error("expected Aborted please retry conflict to retry")
	}
	if _, ok := p.next(status.Error(codes.Aborted, "actor is crashed"), &c, true); ok {
		t.Error("expected crashed Aborted not to retry")
	}
	if _, ok := p.next(status.Error(codes.Aborted, "worker is gone"), &c, true); ok {
		t.Error("expected terminal Aborted without please retry not to retry")
	}
	// Separate counters: many contention retries must not exhaust conflict retries.
	for range 5 {
		if _, ok := p.next(status.Error(codes.Internal, "concurrency contention, please retry"), &c, true); !ok {
			t.Fatal("expected contention error on resume to retry")
		}
	}
	if _, ok := p.next(status.Error(codes.Aborted, "concurrent update conflict, please retry"), &c, false); !ok {
		t.Error("expected second Aborted conflict retry after contention retries")
	}
	if _, ok := p.next(status.Error(codes.Aborted, "concurrent update conflict, please retry"), &c, false); ok {
		t.Error("expected third Aborted conflict above maxConflict not to retry")
	}
	if _, ok := p.next(status.Error(codes.Internal, "concurrency contention, please retry"), &c, false); ok {
		t.Error("expected contention error on non-resume not to retry")
	}
	if _, ok := p.next(status.Error(codes.ResourceExhausted, "no worker has room"), &c, true); !ok {
		t.Error("expected no-room error on resume to retry")
	}

	t.Run("another operation is in progress retried up to maxConflict", func(t *testing.T) {
		var lc retryCounts
		leaseErr := status.Error(codes.Aborted, "another operation is in progress for this actor")
		for i := range 2 {
			if _, ok := p.next(leaseErr, &lc, false); !ok {
				t.Fatalf("attempt %d: expected lease conflict to retry", i+1)
			}
		}
		if _, ok := p.next(leaseErr, &lc, false); ok {
			t.Error("expected third lease conflict above maxConflict not to retry")
		}
	})

	t.Run("Aborted concurrency contention gated by contention flag", func(t *testing.T) {
		noContention := retryPolicy{
			maxConflict: 5,
			contention:  false,
			sleep:       func(context.Context, time.Duration) error { return nil },
		}
		abortedContention := status.Error(codes.Aborted, "concurrency contention, please retry")
		var nc retryCounts
		if _, ok := noContention.next(abortedContention, &nc, true); ok {
			t.Error("expected Aborted concurrency contention not to retry when contention=false")
		}
		if _, ok := noContention.next(abortedContention, &nc, false); ok {
			t.Error("expected Aborted concurrency contention not to retry on non-resume")
		}
		if nc.conflict != 0 || nc.contention != 0 {
			t.Errorf("unexpected counters when contention=false: %+v", nc)
		}

		var cc retryCounts
		wantBase := []time.Duration{
			50 * time.Millisecond,
			100 * time.Millisecond,
			200 * time.Millisecond,
			400 * time.Millisecond,
			800 * time.Millisecond,
			time.Second,
		}
		for i, base := range wantBase {
			wait, ok := p.next(abortedContention, &cc, true)
			if !ok {
				t.Fatalf("attempt %d: expected Aborted concurrency contention to retry when contention=true", i+1)
			}
			if wait < base || wait > base+retryJitterMax {
				t.Errorf("attempt %d: wait=%v, want in [%v, %v]", i+1, wait, base, base+retryJitterMax)
			}
		}
		if cc.conflict != 0 || cc.contention != len(wantBase) {
			t.Errorf("got counters %+v, want conflict=0 contention=%d", cc, len(wantBase))
		}
		if _, ok := p.next(abortedContention, &cc, false); ok {
			t.Error("expected Aborted concurrency contention not to retry on non-resume when contention=true")
		}
	})
}

func TestLifecycleSuspendDurabilityMode(t *testing.T) {
	tests := []struct {
		name       string
		cfg        map[string]any
		wantMode   ateapi.DurabilityMode
		wantMetric string
	}{
		{
			name:       "default async",
			cfg:        map[string]any{"storage_mode": "lifecycle", "storage_actors": 1, "storage_repeat": 1, "storage_settle": 0},
			wantMode:   ateapi.DurabilityMode_DURABILITY_MODE_ASYNCHRONOUS,
			wantMetric: "grpc:SuspendActorAsync",
		},
		{
			name:       "explicit sync",
			cfg:        map[string]any{"storage_mode": "lifecycle", "storage_actors": 1, "storage_repeat": 1, "storage_settle": 0, "lifecycle_mode": "sync"},
			wantMode:   ateapi.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS,
			wantMetric: "grpc:SuspendActor",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			stub := &fakeControlClient{}
			rt, events, mu := newTestRuntime(t, stub, tc.cfg)

			rt.run(rt.runCtx)

			if len(stub.suspendModes) != 1 || stub.suspendModes[0] != tc.wantMode {
				t.Fatalf("suspendModes=%v, want [%v]", stub.suspendModes, tc.wantMode)
			}
			mu.Lock()
			defer mu.Unlock()
			var gotMetric bool
			for _, e := range *events {
				if e.category+":"+e.name == tc.wantMetric && e.errMsg == "" {
					gotMetric = true
				}
			}
			if !gotMetric {
				t.Errorf("missing expected metric %q in events: %+v", tc.wantMetric, *events)
			}
		})
	}
}

func TestResumeBatchRecordsCrashCount(t *testing.T) {
	stub := &fakeControlClient{
		resumeErrFn: func(name string, _ int) error {
			return status.Error(codes.Aborted, "actor "+name+" is crashed")
		},
	}
	rt, events, mu := newTestRuntime(t, stub, nil)

	resumed, err := rt.resumeBatch(
		rt.runCtx,
		[]string{"storage-run-c00-0000"},
		"ResumeActorFirstResume",
		rt.knobs(),
		retryPolicy{maxConflict: 2, sleep: rt.sleep},
		true,
	)
	if err == nil {
		t.Fatal("expected error from crashed actor resume, got nil")
	}
	if len(resumed) != 0 {
		t.Fatalf("resumed=%v, want empty", resumed)
	}
	if got := stub.resumeCount["storage-run-c00-0000"]; got != 1 {
		t.Errorf("resume attempts=%d, want 1", got)
	}

	mu.Lock()
	defer mu.Unlock()
	var crashEvent *recordedEvent
	for i := range *events {
		if (*events)[i].category == "actor" && (*events)[i].name == "CrashCount" {
			crashEvent = &(*events)[i]
		}
	}
	if crashEvent == nil {
		t.Fatalf("expected actor/CrashCount event, got %+v", *events)
	}
	const wantMsg = "actor entered ACTOR_STATE_CRASHED"
	if crashEvent.errMsg != wantMsg {
		t.Errorf("CrashCount errMsg=%q, want %q", crashEvent.errMsg, wantMsg)
	}
}

func TestLifecycleCreateFailureCleansUpImmediately(t *testing.T) {
	var deletedBeforeCycle1 atomic.Int32
	var sawCycle1 atomic.Bool
	var deletedCount atomic.Int32

	stub := &fakeControlClient{
		createErrFn: func(name string) error {
			if strings.Contains(name, "-c00-") {
				return status.Error(codes.DeadlineExceeded, "create timed out")
			}
			if sawCycle1.CompareAndSwap(false, true) {
				deletedBeforeCycle1.Store(deletedCount.Load())
			}
			return nil
		},
		deleteErrFn: func(_ string) error {
			deletedCount.Add(1)
			return nil
		},
	}
	rt, _, _ := newTestRuntime(t, stub, map[string]any{
		"storage_mode":   "lifecycle",
		"storage_actors": 2,
		"storage_repeat": 2,
		"storage_settle": 0,
	})

	err := rt.runLifecycle(rt.runCtx, rt.knobs(), retryPolicy{sleep: rt.sleep}, true, "failrun")
	if err == nil {
		t.Fatal("expected error from failed cycle 0 creates, got nil")
	}
	if !sawCycle1.Load() {
		t.Fatal("expected cycle 1 to run after cycle 0 cleanup")
	}
	if got := deletedBeforeCycle1.Load(); got != 2 {
		t.Errorf("deleted before cycle 1 started = %d, want 2", got)
	}
	if len(stub.deleted) != 4 {
		t.Errorf("total deleted=%d (%v), want 4", len(stub.deleted), stub.deleted)
	}
	if len(rt.trackedActors()) != 0 {
		t.Errorf("leaked tracked actors: %v", rt.trackedActors())
	}
}

func TestDensityMidRunCancelDeletesOnlyTracked(t *testing.T) {
	var rt *storageRuntime
	stub := &fakeControlClient{
		createErrFn: func(name string) error {
			if strings.HasSuffix(name, "-0002") {
				rt.cancelRun()
				return context.Canceled
			}
			return nil
		},
	}
	rt, _, _ = newTestRuntime(t, stub, map[string]any{
		"storage_mode":               "density",
		"storage_density_start":      2,
		"storage_density_step":       4,
		"storage_density_max":        6,
		"storage_create_concurrency": 1,
		"storage_settle":             0,
	})

	err := rt.runDensity(rt.runCtx, rt.knobs(), retryPolicy{sleep: rt.sleep}, true, "midcancel")
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("got err=%v, want context.Canceled", err)
	}
	if len(rt.trackedActors()) != 0 {
		t.Fatalf("leaked tracked actors: %v", rt.trackedActors())
	}

	gotDeleted := slices.Clone(stub.deleted)
	slices.Sort(gotDeleted)
	wantDeleted := []string{
		"storage-midcancel-0000",
		"storage-midcancel-0001",
		"storage-midcancel-0002",
	}
	if !slices.Equal(gotDeleted, wantDeleted) {
		t.Fatalf("deleted=%v, want %v (unattempted actors must not be deleted)", gotDeleted, wantDeleted)
	}
}

func TestDeleteBatchNotFoundNotRecordedAsSuccess(t *testing.T) {
	stub := &fakeControlClient{
		deleteErrFn: func(_ string) error {
			return status.Error(codes.NotFound, "not found")
		},
	}
	rt, events, mu := newTestRuntime(t, stub, nil)
	rt.trackActor("missing-actor")

	if err := rt.deleteBatch(rt.runCtx, []string{"missing-actor"}, rt.knobs(), retryPolicy{sleep: rt.sleep}, true); err != nil {
		t.Fatalf("deleteBatch unexpected err: %v", err)
	}
	if len(rt.trackedActors()) != 0 {
		t.Fatalf("expected actor to be untracked on NotFound")
	}
	mu.Lock()
	defer mu.Unlock()
	for _, e := range *events {
		if e.name == "DeleteActor" {
			t.Fatalf("unexpected DeleteActor sample recorded for NotFound: %+v", e)
		}
	}
}

func TestShutdownSweepsRemainingActorsAndRespectsDeadline(t *testing.T) {
	t.Run("sweeps tracked actors on shutdown", func(t *testing.T) {
		stub := &fakeControlClient{}
		rt, _, _ := newTestRuntime(t, stub, nil)
		rt.trackActor("leftover-0")
		rt.trackActor("leftover-1")

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		rt.shutdown(ctx)

		if len(rt.trackedActors()) != 0 {
			t.Fatalf("leaked tracked actors after shutdown: %v", rt.trackedActors())
		}
		got := slices.Clone(stub.deleted)
		slices.Sort(got)
		want := []string{"leftover-0", "leftover-1"}
		if !slices.Equal(got, want) {
			t.Fatalf("deleted=%v, want %v", got, want)
		}
	})

	t.Run("returns when ctx expires while cleanup holds lock", func(t *testing.T) {
		stub := &fakeControlClient{}
		rt, _, _ := newTestRuntime(t, stub, nil)
		rt.trackActor("stuck-actor")
		rt.cleanupSem <- struct{}{}
		t.Cleanup(func() { <-rt.cleanupSem })

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		done := make(chan struct{})
		go func() {
			rt.shutdown(ctx)
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("shutdown blocked past expired context while cleanupSem was held")
		}
	})
}

func TestCreateBatchRetryAlreadyExistsAndCancel(t *testing.T) {
	var attempts atomic.Int32
	stub := &fakeControlClient{
		createErrFn: func(_ string) error {
			switch attempts.Add(1) {
			case 1:
				return status.Error(codes.Aborted, "concurrent update, please retry")
			case 2:
				return status.Error(codes.AlreadyExists, "already exists")
			default:
				return nil
			}
		},
	}
	rt, _, _ := newTestRuntime(t, stub, map[string]any{
		"storage_max_conflict_retries": 3,
	})
	policy := retryPolicy{maxConflict: 3, sleep: rt.sleep}

	created, err := rt.createBatch(rt.runCtx, []string{"actor-retry"}, rt.knobs(), policy, true)
	if err != nil {
		t.Fatalf("createBatch unexpected err: %v", err)
	}
	if !slices.Equal(created, []string{"actor-retry"}) {
		t.Fatalf("created=%v, want [actor-retry]", created)
	}
	if got := attempts.Load(); got != 2 {
		t.Fatalf("attempts=%d, want 2", got)
	}

	// Verify retry loop stops when context is canceled during retry sleep.
	cancelCtx, cancel := context.WithCancel(context.Background())
	cancelPolicy := retryPolicy{
		maxConflict: 5,
		sleep: func(ctx context.Context, _ time.Duration) error {
			cancel()
			return ctx.Err()
		},
	}
	var calls int
	err = cancelPolicy.do(cancelCtx, false, func() error {
		calls++
		return status.Error(codes.Aborted, "concurrent update, please retry")
	})
	if err == nil || calls != 1 {
		t.Fatalf("do after sleep cancel: calls=%d err=%v, want calls=1 and error", calls, err)
	}
}
