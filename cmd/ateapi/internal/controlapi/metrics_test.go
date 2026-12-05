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

package controlapi

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"testing"
	"time"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/ateattr"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// newWorkerCountReader registers ate.workerpool.workers against a local
// ManualReader-backed provider so tests stay parallel-safe and never touch the
// global meter provider.
func newWorkerCountReader(t *testing.T, workers func() ([]*ateapi.Worker, error)) *sdkmetric.ManualReader {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	if err := RegisterWorkerCount(mp.Meter("ateapi"), workers); err != nil {
		t.Fatalf("RegisterWorkerCount: %v", err)
	}
	return reader
}

func collectMetric(t *testing.T, reader *sdkmetric.ManualReader, name string) (metricdata.Metrics, bool) {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("collect: %v", err)
	}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name == name {
				return m, true
			}
		}
	}
	return metricdata.Metrics{}, false
}

func mustMetric(t *testing.T, reader *sdkmetric.ManualReader, name string) metricdata.Metrics {
	t.Helper()
	m, ok := collectMetric(t, reader, name)
	if !ok {
		t.Fatalf("metric %q not collected", name)
	}
	return m
}

// worker builds an ACTIVE worker holding allocated of capacity actor slots.
func worker(namespace, pool, class string, allocated, capacity int32) *ateapi.Worker {
	w := &ateapi.Worker{
		WorkerNamespace: namespace,
		WorkerPool:      pool,
		Status: &ateapi.WorkerStatus{
			State:     ateapi.WorkerState_WORKER_STATE_ACTIVE,
			Capacity:  &ateapi.WorkerResources{Actors: capacity},
			Allocated: &ateapi.WorkerResources{Actors: allocated},
		},
	}
	if class != "" {
		w.Status.SandboxClasses = []*ateapi.WorkerSandboxClass{{SandboxClass: class}}
	}
	return w
}

type series struct{ namespace, pool, state, class string }

// seeded adds the zero series ateapi reports for every state of a pool and
// class once a worker of that class reports in.
func seeded(m map[series]int64, namespace, pool, class string) map[series]int64 {
	if m == nil {
		m = make(map[series]int64)
	}
	for _, state := range []string{
		ateattr.WorkerStateIdle,
		ateattr.WorkerStatePartial,
		ateattr.WorkerStateAtCapacity,
		ateattr.WorkerStateUnschedulable,
	} {
		m[series{namespace, pool, state, class}] = 0
	}
	return m
}

func withCount(m map[series]int64, s series, n int64) map[series]int64 {
	m[s] = n
	return m
}

func seriesCounts(sum metricdata.Sum[int64]) map[series]int64 {
	got := make(map[series]int64)
	for _, dp := range sum.DataPoints {
		namespace, _ := dp.Attributes.Value(ateattr.WorkerPoolNamespaceKey)
		pool, _ := dp.Attributes.Value(ateattr.WorkerPoolNameKey)
		state, _ := dp.Attributes.Value(ateattr.WorkerStateKey)
		class, _ := dp.Attributes.Value(ateattr.SandboxClassKey)
		got[series{namespace.AsString(), pool.AsString(), state.AsString(), class.AsString()}] = dp.Value
	}
	return got
}

// TestWorkerCountTally covers the tally, including two pools that share a name in
// different namespaces: a WorkerPool is namespaced, so those must stay two series.
func TestWorkerCountTally(t *testing.T) {
	workers := func() ([]*ateapi.Worker, error) {
		return []*ateapi.Worker{
			worker("ns-1", "pool-a", "gvisor", 0, 1),
			worker("ns-1", "pool-a", "gvisor", 0, 1),
			worker("ns-1", "pool-a", "gvisor", 1, 1),
			worker("ns-1", "pool-a", "gvisor", 3, 20),
			worker("ns-1", "pool-b", "microvm", 0, 1),
			worker("ns-2", "pool-a", "gvisor", 0, 1),
		}, nil
	}
	reader := newWorkerCountReader(t, workers)

	m := mustMetric(t, reader, workerpoolWorkersMetric)
	if m.Unit != "{worker}" {
		t.Errorf("unit = %q, want {worker}", m.Unit)
	}
	sum, ok := m.Data.(metricdata.Sum[int64])
	if !ok {
		t.Fatalf("data type = %T, want Sum[int64]", m.Data)
	}
	if sum.IsMonotonic {
		t.Errorf("IsMonotonic = true, want false (updowncounter, not counter)")
	}

	got := seriesCounts(sum)
	want := seeded(nil, "ns-1", "pool-a", "gvisor")
	want = seeded(want, "ns-1", "pool-b", "microvm")
	want = seeded(want, "ns-2", "pool-a", "gvisor")
	want[series{"ns-1", "pool-a", ateattr.WorkerStateIdle, "gvisor"}] = 2
	want[series{"ns-1", "pool-a", ateattr.WorkerStateAtCapacity, "gvisor"}] = 1
	want[series{"ns-1", "pool-a", ateattr.WorkerStatePartial, "gvisor"}] = 1
	want[series{"ns-1", "pool-b", ateattr.WorkerStateIdle, "microvm"}] = 1
	want[series{"ns-2", "pool-a", ateattr.WorkerStateIdle, "gvisor"}] = 1
	if len(got) != len(want) {
		t.Fatalf("got %d series, want %d: %v", len(got), len(want), got)
	}
	for k, v := range want {
		if gv, ok := got[k]; !ok || gv != v {
			t.Errorf("series %v = %d (present=%v), want %d", k, gv, ok, v)
		}
	}
}

// TestWorkerCountSkipsWhenCacheNotReady asserts the callback emits nothing while
// the cache is warming up, so we never publish misleading zero-valued points.
func TestWorkerCountSkipsWhenCacheNotReady(t *testing.T) {
	notReady := func() ([]*ateapi.Worker, error) {
		return nil, context.DeadlineExceeded
	}
	reader := newWorkerCountReader(t, notReady)

	if _, ok := collectMetric(t, reader, workerpoolWorkersMetric); ok {
		t.Errorf("%s was collected, want no datapoints while cache not ready", workerpoolWorkersMetric)
	}
}

// newActorCountReader registers ate.actors against a local ManualReader-backed
// provider so tests stay parallel-safe and never touch the global meter
// provider.
func newActorCountReader(t *testing.T, actors func(context.Context) ([]*ateapi.Actor, error)) *sdkmetric.ManualReader {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	if err := RegisterActorCount(mp.Meter("ateapi"), actors); err != nil {
		t.Fatalf("RegisterActorCount: %v", err)
	}
	return reader
}

// actorWithState builds an actor whose status reports state.
func actorWithState(state ateapi.ActorState) *ateapi.Actor {
	return &ateapi.Actor{Status: &ateapi.ActorStatus{State: state}}
}

func actorStateCounts(sum metricdata.Sum[int64]) map[string]int64 {
	got := make(map[string]int64)
	for _, dp := range sum.DataPoints {
		state, _ := dp.Attributes.Value(ateattr.ActorStateKey)
		got[state.AsString()] = dp.Value
	}
	return got
}

// TestActorCountTally covers the tally across every actor state, including the
// zero-seeded states no actor currently occupies.
func TestActorCountTally(t *testing.T) {
	actors := func(context.Context) ([]*ateapi.Actor, error) {
		return []*ateapi.Actor{
			actorWithState(ateapi.ActorState_ACTOR_STATE_RUNNING),
			actorWithState(ateapi.ActorState_ACTOR_STATE_RUNNING),
			actorWithState(ateapi.ActorState_ACTOR_STATE_SUSPENDED),
		}, nil
	}
	reader := newActorCountReader(t, actors)

	m := mustMetric(t, reader, actorsMetric)
	if m.Unit != "{actor}" {
		t.Errorf("unit = %q, want {actor}", m.Unit)
	}
	sum, ok := m.Data.(metricdata.Sum[int64])
	if !ok {
		t.Fatalf("data type = %T, want Sum[int64]", m.Data)
	}
	if sum.IsMonotonic {
		t.Errorf("IsMonotonic = true, want false (updowncounter, not counter)")
	}

	got := actorStateCounts(sum)
	want := map[string]int64{
		ateattr.ActorStateResuming:   0,
		ateattr.ActorStateRunning:    2,
		ateattr.ActorStateSuspending: 0,
		ateattr.ActorStateSuspended:  1,
		ateattr.ActorStateCrashed:    0,
		ateattr.ActorStateDeleting:   0,
		ateattr.ActorStateReverting:  0,
		ateattr.ActorStateUnknown:    0,
	}
	if len(got) != len(want) {
		t.Fatalf("got %d series, want %d: %v", len(got), len(want), got)
	}
	for k, v := range want {
		if gv, ok := got[k]; !ok || gv != v {
			t.Errorf("state %q = %d (present=%v), want %d", k, gv, ok, v)
		}
	}
}

// TestActorCountSkipsWhenStoreNotReady asserts the callback emits nothing when
// the store is unreachable, so we never publish misleading zero-valued points.
func TestActorCountSkipsWhenStoreNotReady(t *testing.T) {
	notReady := func(context.Context) ([]*ateapi.Actor, error) {
		return nil, context.DeadlineExceeded
	}
	reader := newActorCountReader(t, notReady)

	if _, ok := collectMetric(t, reader, actorsMetric); ok {
		t.Errorf("%s was collected, want no datapoints while store not ready", actorsMetric)
	}
}

// newTestInstruments builds the lifecycle/scheduler histograms on a local
// ManualReader-backed provider so tests stay parallel-safe and never touch the
// global meter provider.
func newTestInstruments(t *testing.T) (*Instruments, *sdkmetric.ManualReader) {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	inst, err := NewInstruments(mp.Meter("ateapi"))
	if err != nil {
		t.Fatalf("NewInstruments: %v", err)
	}
	return inst, reader
}

// singleHistogramDP asserts name is a float histogram in seconds with exactly one
// datapoint and returns it.
func singleHistogramDP(t *testing.T, reader *sdkmetric.ManualReader, name string) metricdata.HistogramDataPoint[float64] {
	t.Helper()
	m := mustMetric(t, reader, name)
	if m.Unit != "s" {
		t.Errorf("%s unit = %q, want s", name, m.Unit)
	}
	hist, ok := m.Data.(metricdata.Histogram[float64])
	if !ok {
		t.Fatalf("%s data type = %T, want Histogram[float64]", name, m.Data)
	}
	if len(hist.DataPoints) != 1 {
		t.Fatalf("%s: got %d datapoints, want 1", name, len(hist.DataPoints))
	}
	return hist.DataPoints[0]
}

// assertAttrKeys asserts the datapoint carries exactly want, order-independent.
func assertAttrKeys(t *testing.T, dp metricdata.HistogramDataPoint[float64], want ...attribute.Key) {
	t.Helper()
	got := make(map[attribute.Key]bool, dp.Attributes.Len())
	for _, kv := range dp.Attributes.ToSlice() {
		got[kv.Key] = true
	}
	if len(got) != len(want) {
		t.Errorf("attribute keys = %v, want %v", dp.Attributes.ToSlice(), want)
	}
	for _, k := range want {
		if !got[k] {
			t.Errorf("missing attribute key %s; got %v", k, dp.Attributes.ToSlice())
		}
	}
}

// attrString returns the string value of key k and whether it is present.
func attrString(dp metricdata.HistogramDataPoint[float64], k attribute.Key) (string, bool) {
	v, ok := dp.Attributes.Value(k)
	return v.AsString(), ok
}

func TestLifecycleOpDurationShape(t *testing.T) {
	inst, reader := newTestInstruments(t)

	actor := &ateapi.Actor{
		ActorTemplate: &ateapi.ObjectRef{Atespace: "ate-agents", Name: "support-agent"},
		Status: &ateapi.ActorStatus{
			WorkerAssignment: &ateapi.WorkerAssignment{
				WorkerNamespace: "ate-workers",
				WorkerPool:      "pool-a",
				SandboxRuntime:  &ateapi.ActorSandboxRuntime{SandboxClass: "gvisor"},
			},
		},
	}
	inst.recordLifecycleOp(context.Background(), ateattr.OperationResume, time.Now(), nil,
		lifecycleOpAttrs(actor, ateattr.SnapshotKindLatest, ateattr.SnapshotFidelityVolumes)...)

	dp := singleHistogramDP(t, reader, lifecycleOpDurationMetric)
	assertAttrKeys(t, dp,
		ateattr.ActorOperationNameKey,
		ateattr.TemplateNameKey,
		ateattr.TemplateAtespaceKey,
		ateattr.WorkerPoolNamespaceKey,
		ateattr.WorkerPoolNameKey,
		ateattr.SandboxClassKey,
		ateattr.SnapshotKindKey,
		ateattr.SnapshotFidelityKey,
	)
	if op, _ := attrString(dp, ateattr.ActorOperationNameKey); op != ateattr.OperationResume {
		t.Errorf("operation = %q, want %q", op, ateattr.OperationResume)
	}
	// The pool is only identified by the pair: two pools may share a name in
	// different namespaces.
	if ns, _ := attrString(dp, ateattr.WorkerPoolNamespaceKey); ns != "ate-workers" {
		t.Errorf("worker pool namespace = %q, want %q", ns, "ate-workers")
	}
	// Kind and scope are independent: a data restore of the actor's
	// own latest snapshot must stay distinguishable from one of a local snapshot.
	if scope, _ := attrString(dp, ateattr.SnapshotFidelityKey); scope != ateattr.SnapshotFidelityVolumes {
		t.Errorf("snapshot fidelity = %q, want %q", scope, ateattr.SnapshotFidelityVolumes)
	}
	if kind, _ := attrString(dp, ateattr.SnapshotKindKey); kind != ateattr.SnapshotKindLatest {
		t.Errorf("snapshot kind = %q, want %q", kind, ateattr.SnapshotKindLatest)
	}
}

// TestLifecycleOpAttrsOmitsUnknownScope guards the failure path: a resume that
// dies before the restore request is built has no scope, and an empty-string
// series would be indistinguishable from a real one. The unassigned actor also
// pins the pool pair: a failure before the assign step emits neither key.
func TestLifecycleOpAttrsOmitsUnknownScope(t *testing.T) {
	actor := &ateapi.Actor{ActorTemplate: &ateapi.ObjectRef{Atespace: "ate-agents", Name: "support-agent"}}
	for _, kv := range lifecycleOpAttrs(actor, "", "") {
		switch kv.Key {
		case ateattr.SnapshotFidelityKey, ateattr.SnapshotKindKey, ateattr.WorkerPoolNamespaceKey, ateattr.WorkerPoolNameKey, ateattr.SandboxClassKey:
			t.Errorf("attribute %s must be omitted while unknown, got %q", kv.Key, kv.Value.AsString())
		}
	}
}

// TestLifecycleOpAttrsOmitsTemplateBeforeLoad guards a failure before or in the
// load step, such as lease contention or a missing ActorTemplate: the workflow
// holds no actor, so the template keys are omitted, as on a failed delete,
// rather than recorded as the empty string.
func TestLifecycleOpAttrsOmitsTemplateBeforeLoad(t *testing.T) {
	if got := lifecycleOpAttrs(nil, "", ""); len(got) != 0 {
		t.Errorf("lifecycleOpAttrs(nil actor) = %v, want no attributes", got)
	}
}

// TestRecordLifecycleOp_OutcomeClassification asserts success omits error.type and
// each gRPC failure maps onto its status-code string; the absence of error.type is
// the success signal, so there is no separate failure counter.
func TestRecordLifecycleOp_OutcomeClassification(t *testing.T) {
	tests := []struct {
		name          string
		op            string
		err           error
		wantErrorType string // empty means error.type must be absent
	}{
		{name: "create success", op: ateattr.OperationCreate, err: nil, wantErrorType: ""},
		{name: "create not found", op: ateattr.OperationCreate, err: apierror.NotFound("missing"), wantErrorType: "NotFound"},
		{name: "resume aborted", op: ateattr.OperationResume, err: apierror.Aborted("conflict"), wantErrorType: "Aborted"},
		{name: "resume crash", op: ateattr.OperationResume, err: apierror.DataLoss("crashed"), wantErrorType: "DataLoss"},
		{name: "wrapped apierror", op: ateattr.OperationResume, err: fmt.Errorf("workflow failed at step Load: %w", apierror.NotFound("missing")), wantErrorType: "NotFound"},
		{name: "upstream status is what the caller gets", op: ateattr.OperationResume, err: fmt.Errorf("actor crashed: %w", status.Error(codes.Unavailable, "atelet down")), wantErrorType: "Internal"},
		{name: "context deadline", op: ateattr.OperationSuspend, err: fmt.Errorf("while checkpointing: %w", context.DeadlineExceeded), wantErrorType: "DeadlineExceeded"},
		{name: "plain error", op: ateattr.OperationSuspend, err: errors.New("store is down"), wantErrorType: "Internal"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			inst, reader := newTestInstruments(t)
			inst.recordLifecycleOp(context.Background(), tt.op, time.Now(), tt.err,
				ateattr.TemplateNameKey.String("support-agent"),
				ateattr.TemplateAtespaceKey.String("ate-agents"),
			)

			dp := singleHistogramDP(t, reader, lifecycleOpDurationMetric)
			if op, _ := attrString(dp, ateattr.ActorOperationNameKey); op != tt.op {
				t.Errorf("operation = %q, want %q", op, tt.op)
			}
			gotErrType, hasErrType := attrString(dp, ateattr.ErrorTypeKey)
			if tt.wantErrorType == "" {
				if hasErrType {
					t.Errorf("error.type = %q, want absent", gotErrType)
				}
			} else if !hasErrType || gotErrType != tt.wantErrorType {
				t.Errorf("error.type = %q (present=%v), want %q", gotErrType, hasErrType, tt.wantErrorType)
			}
		})
	}
}

// TestSchedulerAssignmentShapeAndOutcomes asserts the assignment histogram stamps
// the pool pair only when a worker was assigned and error.type only for the error
// outcome, so no_capacity (a capacity signal) carries neither.
func TestSchedulerAssignmentShapeAndOutcomes(t *testing.T) {
	tests := []struct {
		name          string
		outcome       string
		poolNamespace string
		pool          string
		class         string
		err           error
		wantKeys      []attribute.Key
		wantErrorType string
	}{
		{
			name:          "assigned stamps the pool pair and class, no error.type",
			outcome:       ateattr.SchedulerOutcomeAssigned,
			poolNamespace: "ate-workers",
			pool:          "pool-a",
			class:         "gvisor",
			err:           nil,
			wantKeys:      []attribute.Key{ateattr.SchedulerOutcomeKey, ateattr.WorkerPoolNamespaceKey, ateattr.WorkerPoolNameKey, ateattr.SandboxClassKey},
		},
		{
			name:     "no_capacity carries class but neither pool key nor error.type",
			outcome:  ateattr.SchedulerOutcomeNoCapacity,
			pool:     "",
			class:    "gvisor",
			err:      apierror.FailedPrecondition("no worker has room for the actor"),
			wantKeys: []attribute.Key{ateattr.SchedulerOutcomeKey, ateattr.SandboxClassKey},
		},
		{
			name:          "error carries error.type, no pool keys, class omitted when unknown",
			outcome:       ateattr.SchedulerOutcomeError,
			pool:          "",
			class:         "",
			err:           errors.New("boom"),
			wantKeys:      []attribute.Key{ateattr.SchedulerOutcomeKey, ateattr.ErrorTypeKey},
			wantErrorType: "Internal",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			inst, reader := newTestInstruments(t)
			inst.recordSchedulerAssignment(context.Background(), 0, tt.outcome, tt.poolNamespace, tt.pool, tt.class, tt.err)

			dp := singleHistogramDP(t, reader, schedulerAssignmentMetric)
			assertAttrKeys(t, dp, tt.wantKeys...)
			if o, _ := attrString(dp, ateattr.SchedulerOutcomeKey); o != tt.outcome {
				t.Errorf("outcome = %q, want %q", o, tt.outcome)
			}
			if tt.wantErrorType != "" {
				if et, ok := attrString(dp, ateattr.ErrorTypeKey); !ok || et != tt.wantErrorType {
					t.Errorf("error.type = %q (present=%v), want %q", et, ok, tt.wantErrorType)
				}
			}
		})
	}
}

// TestWorkerCountSeedsZeroForPoolsWithWorkers covers the saturation case: a pool whose
// only worker is at_capacity still reports 0 for idle, partial, and
// unschedulable, so an idle==0 alert fires.
func TestWorkerCountSeedsZeroForPoolsWithWorkers(t *testing.T) {
	workers := func() ([]*ateapi.Worker, error) {
		return []*ateapi.Worker{worker("ns-1", "pool-a", "gvisor", 1, 1)}, nil
	}
	reader := newWorkerCountReader(t, workers)

	sum := mustMetric(t, reader, workerpoolWorkersMetric).Data.(metricdata.Sum[int64])
	got := seriesCounts(sum)
	want := seeded(nil, "ns-1", "pool-a", "gvisor")
	want[series{"ns-1", "pool-a", ateattr.WorkerStateAtCapacity, "gvisor"}] = 1
	if len(got) != len(want) {
		t.Fatalf("got %d series, want %d: %v", len(got), len(want), got)
	}
	for k, v := range want {
		if gv, ok := got[k]; !ok || gv != v {
			t.Errorf("series %v = %d (present=%v), want %d", k, gv, ok, v)
		}
	}
}

// TestWorkerCountEmptyClassWorker covers the workers whose process has not yet
// reported a class with SetWorkerSandboxRuntimes. They count under unknown and
// seed no zero series: the scheduler puts no actor on them, so the pool has no
// series for its class until a worker reports one.
func TestWorkerCountEmptyClassWorker(t *testing.T) {
	tests := []struct {
		name    string
		workers []*ateapi.Worker
		want    map[series]int64
	}{
		{
			// Three workers, one series. No gvisor series exists, so a plain
			// idle==0 alert on gvisor does not fire for this pool.
			name: "only workers without a class",
			workers: []*ateapi.Worker{
				worker("ns-1", "pool-empty", "", 0, 1),
				worker("ns-1", "pool-empty", "", 0, 1),
				worker("ns-1", "pool-empty", "", 0, 1),
			},
			want: map[series]int64{
				{"ns-1", "pool-empty", ateattr.WorkerStateIdle, ateattr.SandboxClassUnknown}: 3,
			},
		},
		{
			// The worker with a class seeds the gvisor series; the ones
			// without stay under unknown and do not count as gvisor capacity.
			name: "workers with and without a class",
			workers: []*ateapi.Worker{
				worker("ns-1", "pool-mixed", "gvisor", 1, 1),
				worker("ns-1", "pool-mixed", "", 0, 1),
				worker("ns-1", "pool-mixed", "", 0, 1),
				worker("ns-1", "pool-mixed", "", 0, 1),
			},
			want: withCount(
				withCount(seeded(nil, "ns-1", "pool-mixed", "gvisor"),
					series{"ns-1", "pool-mixed", ateattr.WorkerStateAtCapacity, "gvisor"}, 1),
				series{"ns-1", "pool-mixed", ateattr.WorkerStateIdle, ateattr.SandboxClassUnknown}, 3),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			workers := func() ([]*ateapi.Worker, error) { return tt.workers, nil }
			reader := newWorkerCountReader(t, workers)

			sum := mustMetric(t, reader, workerpoolWorkersMetric).Data.(metricdata.Sum[int64])
			got := seriesCounts(sum)
			if len(got) != len(tt.want) {
				t.Fatalf("got %d series, want %d: %v", len(got), len(tt.want), got)
			}
			for k, v := range tt.want {
				if gv, ok := got[k]; !ok || gv != v {
					t.Errorf("series %v = %d (present=%v), want %d", k, gv, ok, v)
				}
			}
		})
	}
}

func TestWorkerState(t *testing.T) {
	tests := []struct {
		name      string
		state     ateapi.WorkerState
		capacity  *ateapi.WorkerResources
		allocated *ateapi.WorkerResources
		want      string
	}{
		{"empty", ateapi.WorkerState_WORKER_STATE_ACTIVE, &ateapi.WorkerResources{Actors: 20}, nil, ateattr.WorkerStateIdle},
		{"some slots used", ateapi.WorkerState_WORKER_STATE_ACTIVE, &ateapi.WorkerResources{Actors: 20}, &ateapi.WorkerResources{Actors: 3}, ateattr.WorkerStatePartial},
		{"one below capacity", ateapi.WorkerState_WORKER_STATE_ACTIVE, &ateapi.WorkerResources{Actors: 20}, &ateapi.WorkerResources{Actors: 19}, ateattr.WorkerStatePartial},
		{"all slots used", ateapi.WorkerState_WORKER_STATE_ACTIVE, &ateapi.WorkerResources{Actors: 20}, &ateapi.WorkerResources{Actors: 20}, ateattr.WorkerStateAtCapacity},
		{"single slot used", ateapi.WorkerState_WORKER_STATE_ACTIVE, &ateapi.WorkerResources{Actors: 1}, &ateapi.WorkerResources{Actors: 1}, ateattr.WorkerStateAtCapacity},
		// Capacity can shrink below the allocation on a later report.
		{"over capacity", ateapi.WorkerState_WORKER_STATE_ACTIVE, &ateapi.WorkerResources{Actors: 2}, &ateapi.WorkerResources{Actors: 5}, ateattr.WorkerStateAtCapacity},
		{"capacity not reported yet", ateapi.WorkerState_WORKER_STATE_ACTIVE, nil, nil, ateattr.WorkerStateUnschedulable},
		{"zero capacity", ateapi.WorkerState_WORKER_STATE_ACTIVE, &ateapi.WorkerResources{Actors: 0}, nil, ateattr.WorkerStateUnschedulable},
		{"draining and empty", ateapi.WorkerState_WORKER_STATE_DRAINING, &ateapi.WorkerResources{Actors: 20}, nil, ateattr.WorkerStateUnschedulable},
		{"draining with actors", ateapi.WorkerState_WORKER_STATE_DRAINING, &ateapi.WorkerResources{Actors: 20}, &ateapi.WorkerResources{Actors: 3}, ateattr.WorkerStateUnschedulable},
		{"state unspecified", ateapi.WorkerState_WORKER_STATE_UNSPECIFIED, &ateapi.WorkerResources{Actors: 20}, nil, ateattr.WorkerStateUnschedulable},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			w := &ateapi.Worker{Status: &ateapi.WorkerStatus{State: tt.state, Capacity: tt.capacity, Allocated: tt.allocated}}
			if got := workerState(w); got != tt.want {
				t.Errorf("workerState = %q, want %q", got, tt.want)
			}
		})
	}
}

// TestWorkerCountSumsToPool checks that each worker lands in exactly one
// state, so the sum over the states stays the size of the pool.
func TestWorkerCountSumsToPool(t *testing.T) {
	draining := worker("ns-1", "pool-a", "gvisor", 2, 4)
	draining.Status.State = ateapi.WorkerState_WORKER_STATE_DRAINING
	unreported := worker("ns-1", "pool-a", "gvisor", 0, 0)
	unreported.Status.Capacity = nil
	ws := []*ateapi.Worker{
		worker("ns-1", "pool-a", "gvisor", 0, 4),
		worker("ns-1", "pool-a", "gvisor", 2, 4),
		worker("ns-1", "pool-a", "gvisor", 4, 4),
		draining,
		unreported,
	}
	reader := newWorkerCountReader(t, func() ([]*ateapi.Worker, error) { return ws, nil })

	got := seriesCounts(mustMetric(t, reader, workerpoolWorkersMetric).Data.(metricdata.Sum[int64]))
	want := seeded(nil, "ns-1", "pool-a", "gvisor")
	want[series{"ns-1", "pool-a", ateattr.WorkerStateIdle, "gvisor"}] = 1
	want[series{"ns-1", "pool-a", ateattr.WorkerStatePartial, "gvisor"}] = 1
	want[series{"ns-1", "pool-a", ateattr.WorkerStateAtCapacity, "gvisor"}] = 1
	want[series{"ns-1", "pool-a", ateattr.WorkerStateUnschedulable, "gvisor"}] = 2
	if len(got) != len(want) {
		t.Fatalf("got %d series, want %d: %v", len(got), len(want), got)
	}
	var total int64
	for k, v := range want {
		if gv, ok := got[k]; !ok || gv != v {
			t.Errorf("series %v = %d (present=%v), want %d", k, gv, ok, v)
		}
		total += got[k]
	}
	if total != int64(len(ws)) {
		t.Errorf("sum over states = %d, want pool size %d", total, len(ws))
	}
}

const (
	testWorkerName = "0b6c1f6e-6d0a-4c43-9a43-8f4a2b0e7d11"
	testWorkerPod  = "pool-a-7c9d8"
	testWorkerNode = "node-1"
)

// resourceWorker builds a worker of ns-1/pool-a that has registered as gvisor,
// so only state, capacity and allocated decide which series it has.
func resourceWorker(state ateapi.WorkerState, capacity, allocated *ateapi.WorkerResources) *ateapi.Worker {
	return &ateapi.Worker{
		Metadata:        &ateapi.ResourceMetadata{Name: testWorkerName},
		WorkerNamespace: "ns-1",
		WorkerPool:      "pool-a",
		WorkerPod:       testWorkerPod,
		NodeName:        testWorkerNode,
		Status: &ateapi.WorkerStatus{
			State:           state,
			Capacity:        capacity,
			Allocated:       allocated,
			RegisteredEpoch: 1,
			SandboxClasses:  []*ateapi.WorkerSandboxClass{{SandboxClass: "gvisor"}},
		},
	}
}

func newWorkerResourcesReader(t *testing.T, workers func() ([]*ateapi.Worker, error)) *sdkmetric.ManualReader {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	if err := RegisterWorkerResources(mp.Meter("ateapi"), workers); err != nil {
		t.Fatalf("RegisterWorkerResources: %v", err)
	}
	return reader
}

var workerResourceMetrics = []string{
	workerCPUCapacityMetric,
	workerCPUAllocatedMetric,
	workerMemoryCapacityMetric,
	workerMemoryAllocatedMetric,
	workerActorCapacityMetric,
	workerActorAllocatedMetric,
}

// workerResourceValues returns metric name -> worker name -> value for every
// per-worker resource series.
func workerResourceValues(t *testing.T, reader *sdkmetric.ManualReader) map[string]map[string]float64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("collect: %v", err)
	}
	got := make(map[string]map[string]float64)
	add := func(metricName string, attrs attribute.Set, v float64) {
		worker, _ := attrs.Value(ateattr.WorkerNameKey)
		if got[metricName] == nil {
			got[metricName] = make(map[string]float64)
		}
		got[metricName][worker.AsString()] = v
	}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			switch data := m.Data.(type) {
			case metricdata.Sum[float64]:
				for _, dp := range data.DataPoints {
					add(m.Name, dp.Attributes, dp.Value)
				}
			case metricdata.Sum[int64]:
				for _, dp := range data.DataPoints {
					add(m.Name, dp.Attributes, float64(dp.Value))
				}
			default:
				t.Fatalf("%s data type = %T, want a Sum", m.Name, m.Data)
			}
		}
	}
	return got
}

func TestWorkerResourceSeries(t *testing.T) {
	const gib = int64(1) << 30
	full := &ateapi.WorkerResources{CpuMillicores: 2500, MemoryBytes: 4 * gib, Actors: 10}
	booked := &ateapi.WorkerResources{CpuMillicores: 500, MemoryBytes: gib, Actors: 2}
	// Every worker reports allocated, so a worker with nothing booked has
	// these series at 0 rather than none.
	emptyAllocated := map[string]float64{
		workerCPUAllocatedMetric:    0,
		workerMemoryAllocatedMetric: 0,
		workerActorAllocatedMetric:  0,
	}
	with := func(base map[string]float64, extra map[string]float64) map[string]float64 {
		out := maps.Clone(base)
		maps.Copy(out, extra)
		return out
	}
	tests := []struct {
		name   string
		worker *ateapi.Worker
		want   map[string]float64
	}{
		{
			name:   "placeable worker reports both sides, cpu in cores",
			worker: resourceWorker(ateapi.WorkerState_WORKER_STATE_ACTIVE, full, booked),
			want: map[string]float64{
				workerCPUCapacityMetric:     2.5,
				workerCPUAllocatedMetric:    0.5,
				workerMemoryCapacityMetric:  float64(4 * gib),
				workerMemoryAllocatedMetric: float64(gib),
				workerActorCapacityMetric:   10,
				workerActorAllocatedMetric:  2,
			},
		},
		{
			// The ratio of allocated to capacity must read 0, not be missing.
			name:   "empty placeable worker reports allocated as 0",
			worker: resourceWorker(ateapi.WorkerState_WORKER_STATE_ACTIVE, full, nil),
			want: with(emptyAllocated, map[string]float64{
				workerCPUCapacityMetric:    2.5,
				workerMemoryCapacityMetric: float64(4 * gib),
				workerActorCapacityMetric:  10,
			}),
		},
		{
			// A capacity of 0 is a resource the worker did not report. A 0
			// series would read as a full worker.
			name:   "unreported resource has no capacity series",
			worker: resourceWorker(ateapi.WorkerState_WORKER_STATE_ACTIVE, &ateapi.WorkerResources{Actors: 10}, nil),
			want:   with(emptyAllocated, map[string]float64{workerActorCapacityMetric: 10}),
		},
		{
			// checkRoom places nothing on a worker with no actor slots, so its
			// CPU and memory are not room either.
			name: "worker without actor slots has no capacity",
			worker: resourceWorker(ateapi.WorkerState_WORKER_STATE_ACTIVE,
				&ateapi.WorkerResources{CpuMillicores: 2500, MemoryBytes: 4 * gib}, nil),
			want: emptyAllocated,
		},
		{
			// Allocated can exceed capacity after the capacity shrinks.
			name: "allocated above capacity is reported as is",
			worker: resourceWorker(ateapi.WorkerState_WORKER_STATE_ACTIVE,
				&ateapi.WorkerResources{Actors: 2}, &ateapi.WorkerResources{Actors: 5}),
			want: with(emptyAllocated, map[string]float64{
				workerActorCapacityMetric:  2,
				workerActorAllocatedMetric: 5,
			}),
		},
		{
			name:   "draining worker keeps its bookings and loses its capacity",
			worker: resourceWorker(ateapi.WorkerState_WORKER_STATE_DRAINING, full, booked),
			want: map[string]float64{
				workerCPUAllocatedMetric:    0.5,
				workerMemoryAllocatedMetric: float64(gib),
				workerActorAllocatedMetric:  2,
			},
		},
		{
			// The series must drop to 0, not vanish, or the backend keeps the
			// last bookings for its lookback window.
			name:   "emptied draining worker reports allocated as 0",
			worker: resourceWorker(ateapi.WorkerState_WORKER_STATE_DRAINING, full, nil),
			want:   emptyAllocated,
		},
		{
			name:   "unavailable worker has no capacity",
			worker: resourceWorker(ateapi.WorkerState_WORKER_STATE_UNAVAILABLE, full, nil),
			want:   emptyAllocated,
		},
		{
			// An ACTIVE worker whose new process has not reported its runtimes
			// takes no actor, so it must not read as free room.
			name: "unregistered active worker has no capacity",
			worker: func() *ateapi.Worker {
				w := resourceWorker(ateapi.WorkerState_WORKER_STATE_ACTIVE, full, &ateapi.WorkerResources{Actors: 1})
				w.Status.RegisteredEpoch = 0
				return w
			}(),
			want: with(emptyAllocated, map[string]float64{workerActorAllocatedMetric: 1}),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			reader := newWorkerResourcesReader(t, func() ([]*ateapi.Worker, error) {
				return []*ateapi.Worker{tt.worker}, nil
			})
			got := workerResourceValues(t, reader)
			for _, name := range workerResourceMetrics {
				gv, ok := got[name][testWorkerName]
				wv, want := tt.want[name]
				switch {
				case ok != want:
					t.Errorf("%s present = %v, want %v", name, ok, want)
				case ok && gv != wv:
					t.Errorf("%s = %v, want %v", name, gv, wv)
				}
			}
		})
	}
}

// TestWorkerResourceShape pins the units, the instrument kind and the labels,
// and checks that two workers of one pool stay two series.
func TestWorkerResourceShape(t *testing.T) {
	first := resourceWorker(ateapi.WorkerState_WORKER_STATE_ACTIVE,
		&ateapi.WorkerResources{CpuMillicores: 1000, MemoryBytes: 1 << 30, Actors: 4}, nil)
	second := resourceWorker(ateapi.WorkerState_WORKER_STATE_ACTIVE,
		&ateapi.WorkerResources{CpuMillicores: 1000, MemoryBytes: 1 << 30, Actors: 4}, nil)
	second.Metadata.Name = "second"
	reader := newWorkerResourcesReader(t, func() ([]*ateapi.Worker, error) {
		return []*ateapi.Worker{first, second}, nil
	})

	units := map[string]string{
		workerCPUCapacityMetric:     "{cpu}",
		workerCPUAllocatedMetric:    "{cpu}",
		workerMemoryCapacityMetric:  "By",
		workerMemoryAllocatedMetric: "By",
		workerActorCapacityMetric:   "{actor}",
		workerActorAllocatedMetric:  "{actor}",
	}
	wantAttrs := attribute.NewSet(
		ateattr.WorkerNameKey.String(testWorkerName),
		ateattr.K8sPodNameKey.String(testWorkerPod),
		ateattr.K8sNodeNameKey.String(testWorkerNode),
		ateattr.WorkerPoolNamespaceKey.String("ns-1"),
		ateattr.WorkerPoolNameKey.String("pool-a"),
		ateattr.SandboxClassKey.String("gvisor"),
	)

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("collect: %v", err)
	}
	seen := make(map[string]bool)
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			seen[m.Name] = true
			if want := units[m.Name]; m.Unit != want {
				t.Errorf("%s unit = %q, want %q", m.Name, m.Unit, want)
			}
			var monotonic bool
			var attrs []attribute.Set
			switch data := m.Data.(type) {
			case metricdata.Sum[float64]:
				monotonic = data.IsMonotonic
				for _, dp := range data.DataPoints {
					attrs = append(attrs, dp.Attributes)
				}
			case metricdata.Sum[int64]:
				monotonic = data.IsMonotonic
				for _, dp := range data.DataPoints {
					attrs = append(attrs, dp.Attributes)
				}
			default:
				t.Fatalf("%s data type = %T, want a Sum", m.Name, m.Data)
			}
			if monotonic {
				t.Errorf("%s IsMonotonic = true, want an updowncounter", m.Name)
			}
			if len(attrs) != 2 {
				t.Fatalf("%s has %d series, want one per worker", m.Name, len(attrs))
			}
			if !slices.ContainsFunc(attrs, func(s attribute.Set) bool { return s.Equals(&wantAttrs) }) {
				t.Errorf("%s has no series with %v, got %v", m.Name, wantAttrs.Encoded(attribute.DefaultEncoder()), attrs)
			}
		}
	}
	for _, name := range workerResourceMetrics {
		if !seen[name] {
			t.Errorf("%s not collected", name)
		}
	}
}

func TestWorkerResourcesSkipWhenCacheNotReady(t *testing.T) {
	reader := newWorkerResourcesReader(t, func() ([]*ateapi.Worker, error) {
		return nil, context.DeadlineExceeded
	})
	if got := workerResourceValues(t, reader); len(got) != 0 {
		t.Errorf("collected %v, want no series while the cache is not ready", got)
	}
}
