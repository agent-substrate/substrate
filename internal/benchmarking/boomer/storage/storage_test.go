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
	"strings"
	"sync"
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
	deleted        []string
	previewHeaders []string

	resumeErrFn func(name string, attempt int) error
	createErrFn func(name string) error
	deleteErrFn func(name string) error
	resumeCount map[string]int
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
	return &ateapi.SuspendActorResponse{}, nil
}

func (f *fakeControlClient) DeleteActor(ctx context.Context, req *ateapi.DeleteActorRequest, _ ...grpc.CallOption) (*ateapi.Actor, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.recordPreview(ctx)
	name := req.GetActor().GetName()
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
		runCtx:    runCtx,
		cancelRun: cancel,
		actors:    make(map[string]struct{}),
		sleepFn:   func(context.Context, time.Duration) error { return nil },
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
