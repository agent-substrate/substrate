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
	"fmt"
	"time"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/scheduling"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/ateattr"
	"go.ate.dev/substrate/internal/hardware"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

const (
	workerpoolWorkersMetric     = "ate.workerpool.workers"
	workerCPUCapacityMetric     = "ate.worker.cpu.capacity"
	workerCPUAllocatedMetric    = "ate.worker.cpu.allocated"
	workerMemoryCapacityMetric  = "ate.worker.memory.capacity"
	workerMemoryAllocatedMetric = "ate.worker.memory.allocated"
	workerActorCapacityMetric   = "ate.worker.actor.capacity"
	workerActorAllocatedMetric  = "ate.worker.actor.allocated"
	lifecycleOpDurationMetric   = "ate.actor.lifecycle.operation.duration"
	schedulerAssignmentMetric   = "ate.scheduler.assignment.duration"
	actorCrashesMetric          = "ate.actor.crashes"
	actorsMetric                = "ate.actors"
)

var actorStates = []string{
	ateattr.ActorStateResuming,
	ateattr.ActorStateRunning,
	ateattr.ActorStateSuspending,
	ateattr.ActorStateSuspended,
	ateattr.ActorStateCrashed,
	ateattr.ActorStateDeleting,
	ateattr.ActorStateReverting,
	ateattr.ActorStateUnknown,
}

// RegisterActorCount wires the ate.actors observable against actors (a full
// scan over the actor store in prod; see FetchAllActors). Actor counts are
// spatially summable over states, which is the UpDownCounter contract; a
// gauge would be wrong for a value meant to be summed.
//
// TODO: this re-reads and unmarshals every actor row on each collection tick
// because the actors table has no indexed state column. Once one exists, back
// this with a GROUP BY state aggregate query instead of a full scan.
func RegisterActorCount(meter metric.Meter, actors func(ctx context.Context) ([]*ateapi.Actor, error)) error {
	counter, err := meter.Int64ObservableUpDownCounter(
		actorsMetric,
		metric.WithUnit("{actor}"),
		metric.WithDescription("Number of actors by state."),
	)
	if err != nil {
		return fmt.Errorf("create %s updowncounter: %w", actorsMetric, err)
	}

	_, err = meter.RegisterCallback(func(ctx context.Context, o metric.Observer) error {
		all, err := actors(ctx)
		if err != nil {
			// Store unavailable this cycle: skip the whole observation rather
			// than observe zero.
			return nil
		}
		tally := make(map[string]int64, len(actorStates))
		for _, s := range actorStates {
			tally[s] = 0
		}
		for _, a := range all {
			tally[ateattr.ActorStateValue(a.GetStatus().GetState())]++
		}
		for state, n := range tally {
			o.ObserveInt64(counter, n, metric.WithAttributes(ateattr.ActorStateKey.String(state)))
		}
		return nil
	}, counter)
	if err != nil {
		return fmt.Errorf("register %s callback: %w", actorsMetric, err)
	}
	return nil
}

// FetchAllActors pages through every actor in s across all atespaces. It
// exists to feed RegisterActorCount; see that function's TODO about the cost
// of doing this on every collection tick.
func FetchAllActors(ctx context.Context, s store.Interface) ([]*ateapi.Actor, error) {
	var all []*ateapi.Actor
	opts := store.ListOptions{PageSize: store.DefaultPageSize}
	for {
		page, err := s.ListActors(ctx, "", opts)
		if err != nil {
			return nil, fmt.Errorf("listing actors: %w", err)
		}
		all = append(all, page.Items...)
		if page.NextPageToken == "" {
			return all, nil
		}
		opts.PageToken = page.NextPageToken
	}
}

var actorCrashesCounter metric.Int64Counter

// RegisterActorCrashes initializes the ate.actor.crashes counter instrument.
func RegisterActorCrashes(meter metric.Meter) error {
	counter, err := meter.Int64Counter(
		actorCrashesMetric,
		metric.WithUnit("{crash}"),
		metric.WithDescription("Number of times actors transitioned to ACTOR_STATE_CRASHED with failure reasons."),
	)
	if err != nil {
		return fmt.Errorf("create %s counter: %w", actorCrashesMetric, err)
	}
	actorCrashesCounter = counter
	return nil
}

// recordActorCrash records a crash event on ate.actor.crashes with low-cardinality attributes.
func recordActorCrash(ctx context.Context, attrs []attribute.KeyValue) {
	if actorCrashesCounter == nil || len(attrs) == 0 {
		return
	}
	actorCrashesCounter.Add(ctx, 1, metric.WithAttributes(attrs...))
}

// RegisterWorkerCount wires the ate.workerpool.workers observable against workers
// (workercache.Cache.Workers in prod). Worker counts are spatially summable (over
// states = pool size, over pools = fleet), which is the UpDownCounter contract; a
// gauge would be wrong for a value meant to be summed.
func RegisterWorkerCount(meter metric.Meter, workers func() ([]*ateapi.Worker, error)) error {
	counter, err := meter.Int64ObservableUpDownCounter(
		workerpoolWorkersMetric,
		metric.WithUnit("{worker}"),
		metric.WithDescription("Number of workers by pool namespace, pool, worker state, and sandbox class."),
	)
	if err != nil {
		return fmt.Errorf("create %s updowncounter: %w", workerpoolWorkersMetric, err)
	}

	_, err = meter.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		ws, err := workers()
		if err != nil {
			// Worker cache unavailable (warmup/reconnect): skip the whole observation.
			return nil
		}
		type key struct{ namespace, pool, state, class string }
		tally := make(map[key]int64)
		for _, w := range ws {
			state := workerState(w)
			// A Worker has no sandbox class until its worker registers with
			// WorkerService. Report it as unknown, not as the pool's class: the
			// scheduler puts no actor on a worker that offers no class, thus
			// the pool's series must not count it as free capacity.
			class := ateattr.NormalizeSandboxClass(hardware.SandboxClass(w.GetStatus()))
			if class != ateattr.SandboxClassUnknown {
				// Seed every state at 0 for the worker's pool so an idle==0
				// alert sees 0 when the pool is full. Unknown seeds nothing,
				// so a pool has no series for its class until a worker reports
				// one; the idle query in docs/guides/observability.md allows for that.
				for _, s := range workerStates {
					k := key{w.GetWorkerNamespace(), w.GetWorkerPool(), s, class}
					if _, exists := tally[k]; !exists {
						tally[k] = 0
					}
				}
			}
			tally[key{w.GetWorkerNamespace(), w.GetWorkerPool(), state, class}]++
		}
		for k, n := range tally {
			o.ObserveInt64(counter, n, metric.WithAttributes(
				ateattr.WorkerPoolNamespaceKey.String(k.namespace),
				ateattr.WorkerPoolNameKey.String(k.pool),
				ateattr.WorkerStateKey.String(k.state),
				ateattr.SandboxClassKey.String(k.class),
			))
		}
		return nil
	}, counter)
	if err != nil {
		return fmt.Errorf("register %s callback: %w", workerpoolWorkersMetric, err)
	}
	return nil
}

var workerStates = []string{
	ateattr.WorkerStateIdle,
	ateattr.WorkerStatePartial,
	ateattr.WorkerStateAtCapacity,
	ateattr.WorkerStateUnschedulable,
}

// workerState counts actor slots only. A capacity not yet reported is
// unschedulable, not full.
func workerState(w *ateapi.Worker) string {
	capacity := w.GetStatus().GetCapacity().GetActors()
	if w.GetStatus().GetState() != ateapi.WorkerState_WORKER_STATE_ACTIVE || capacity <= 0 {
		return ateattr.WorkerStateUnschedulable
	}
	switch allocated := w.GetStatus().GetAllocated().GetActors(); {
	case allocated <= 0:
		return ateattr.WorkerStateIdle
	case allocated < capacity:
		return ateattr.WorkerStatePartial
	default:
		return ateattr.WorkerStateAtCapacity
	}
}

// RegisterWorkerResources wires the per-worker capacity and allocated
// instruments, the substrate form of k8s.node.{cpu,memory,pod}.allocatable.
// They are per worker and not per pool because free room does not add up
// across workers: ten workers with 0.5 CPU free each cannot take a 1 CPU actor.
//
// A worker has a capacity series for a resource only while the scheduler can
// place on it and it reports that resource, so a draining or unregistered
// worker never reads as free room. Allocated is what the actors booked (their
// limits plus runtime overhead), not what they use. Every worker reports it,
// 0 when empty: a series that vanished on emptying would leave its last
// non-zero value in the backend for the lookback window.
//
// Every ateapi replica reports every worker, and each instrument has one series
// per worker. Past 2000 workers that hits the SDK's default cardinality limit
// and the rest fold into one overflow series, so a larger fleet must raise
// OTEL_GO_X_CARDINALITY_LIMIT on ateapi.
func RegisterWorkerResources(meter metric.Meter, workers func() ([]*ateapi.Worker, error)) error {
	cpuCapacity, err := meter.Float64ObservableUpDownCounter(
		workerCPUCapacityMetric,
		metric.WithUnit("{cpu}"),
		metric.WithDescription("CPU cores of a worker that actors can book."),
	)
	if err != nil {
		return fmt.Errorf("create %s updowncounter: %w", workerCPUCapacityMetric, err)
	}
	cpuAllocated, err := meter.Float64ObservableUpDownCounter(
		workerCPUAllocatedMetric,
		metric.WithUnit("{cpu}"),
		metric.WithDescription("CPU cores of a worker that its actors booked."),
	)
	if err != nil {
		return fmt.Errorf("create %s updowncounter: %w", workerCPUAllocatedMetric, err)
	}
	memoryCapacity, err := meter.Int64ObservableUpDownCounter(
		workerMemoryCapacityMetric,
		metric.WithUnit("By"),
		metric.WithDescription("Memory of a worker that actors can book."),
	)
	if err != nil {
		return fmt.Errorf("create %s updowncounter: %w", workerMemoryCapacityMetric, err)
	}
	memoryAllocated, err := meter.Int64ObservableUpDownCounter(
		workerMemoryAllocatedMetric,
		metric.WithUnit("By"),
		metric.WithDescription("Memory of a worker that its actors booked."),
	)
	if err != nil {
		return fmt.Errorf("create %s updowncounter: %w", workerMemoryAllocatedMetric, err)
	}
	actorCapacity, err := meter.Int64ObservableUpDownCounter(
		workerActorCapacityMetric,
		metric.WithUnit("{actor}"),
		metric.WithDescription("Number of actors a worker can hold."),
	)
	if err != nil {
		return fmt.Errorf("create %s updowncounter: %w", workerActorCapacityMetric, err)
	}
	actorAllocated, err := meter.Int64ObservableUpDownCounter(
		workerActorAllocatedMetric,
		metric.WithUnit("{actor}"),
		metric.WithDescription("Number of actors assigned to a worker."),
	)
	if err != nil {
		return fmt.Errorf("create %s updowncounter: %w", workerActorAllocatedMetric, err)
	}

	_, err = meter.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		ws, err := workers()
		if err != nil {
			// Worker cache unavailable (warmup/reconnect): skip the whole observation.
			return nil
		}
		for _, w := range ws {
			capacity, allocated := w.GetStatus().GetCapacity(), w.GetStatus().GetAllocated()
			// checkRoom places nothing on a worker with no actor slots, whatever
			// CPU and memory it has.
			placeable := w.GetStatus().GetState() == ateapi.WorkerState_WORKER_STATE_ACTIVE &&
				scheduling.Registered(w) && capacity.GetActors() > 0
			attrs := metric.WithAttributes(ateattr.WorkerMetricAttributes(w)...)

			// A capacity of 0 is a resource the worker did not report, not a
			// full worker, so it gets no series.
			if placeable && capacity.GetCpuMillicores() > 0 {
				o.ObserveFloat64(cpuCapacity, cores(capacity.GetCpuMillicores()), attrs)
			}
			if placeable && capacity.GetMemoryBytes() > 0 {
				o.ObserveInt64(memoryCapacity, capacity.GetMemoryBytes(), attrs)
			}
			if placeable {
				o.ObserveInt64(actorCapacity, int64(capacity.GetActors()), attrs)
			}
			o.ObserveFloat64(cpuAllocated, cores(allocated.GetCpuMillicores()), attrs)
			o.ObserveInt64(memoryAllocated, allocated.GetMemoryBytes(), attrs)
			o.ObserveInt64(actorAllocated, int64(allocated.GetActors()), attrs)
		}
		return nil
	}, cpuCapacity, cpuAllocated, memoryCapacity, memoryAllocated, actorCapacity, actorAllocated)
	if err != nil {
		return fmt.Errorf("register worker resource callback: %w", err)
	}
	return nil
}

func cores(millicores int64) float64 {
	return float64(millicores) / 1000
}

// Instruments holds ateapi's actor-lifecycle and scheduler duration histograms.
// A nil *Instruments is a valid no-op, so call sites need no guard. Worker-count
// is registered separately (RegisterWorkerCount): a callback-driven observable,
// not a synchronous instrument.
type Instruments struct {
	lifecycleOpDuration         metric.Float64Histogram
	schedulerAssignmentDuration metric.Float64Histogram
}

// NewInstruments builds the two histograms against meter. Assignment buckets are
// finer than lifecycle's (a cache pick plus a few store writes, not a
// multi-second restore) but reach 5s so store latency spikes stay measurable.
func NewInstruments(meter metric.Meter) (*Instruments, error) {
	lifecycleOpDuration, err := meter.Float64Histogram(
		lifecycleOpDurationMetric,
		metric.WithUnit("s"),
		metric.WithDescription("Duration of an actor lifecycle operation (create, resume, suspend, delete, revert) handled by ateapi."),
		metric.WithExplicitBucketBoundaries(0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.15, 0.25, 0.5, 1, 2.5, 5, 10, 30),
	)
	if err != nil {
		return nil, fmt.Errorf("create %s histogram: %w", lifecycleOpDurationMetric, err)
	}

	schedulerAssignmentDuration, err := meter.Float64Histogram(
		schedulerAssignmentMetric,
		metric.WithUnit("s"),
		metric.WithDescription("Duration of the scheduler's worker-assignment step during actor resume."),
		metric.WithExplicitBucketBoundaries(0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5),
	)
	if err != nil {
		return nil, fmt.Errorf("create %s histogram: %w", schedulerAssignmentMetric, err)
	}

	return &Instruments{
		lifecycleOpDuration:         lifecycleOpDuration,
		schedulerAssignmentDuration: schedulerAssignmentDuration,
	}, nil
}

// recordLifecycleOp records op's duration. A non-nil err is classified onto
// error.type as the code the caller gets; error.type's absence marks success, so
// there is no parallel failure counter. extraAttrs carries the per-operation
// dimensions (template, pool, class, snapshot kind).
func (i *Instruments) recordLifecycleOp(ctx context.Context, op string, start time.Time, err error, extraAttrs ...attribute.KeyValue) {
	if i == nil || i.lifecycleOpDuration == nil {
		return
	}
	attrs := make([]attribute.KeyValue, 0, len(extraAttrs)+2)
	attrs = append(attrs, ateattr.ActorOperationNameKey.String(op))
	attrs = append(attrs, extraAttrs...)
	if err != nil {
		attrs = append(attrs, ateattr.ErrorTypeKey.String(apierror.Code(err).String()))
	}
	i.lifecycleOpDuration.Record(ctx, time.Since(start).Seconds(), metric.WithAttributes(attrs...))
}

// lifecycleOpAttrs builds the resume/suspend/revert dimensions from
// workflow state. Nil-safe, and omits the template, pool, sandbox-class,
// snapshot-kind and snapshot-fidelity labels until they are known so a failure
// before the load/assign/restore steps never emits an empty-string series.
// snapshotKind is empty for suspend, which does not restore; snapshotScope
// applies to resume and suspend and separates a full restore from a data-only
// one of the same kind.
// The pool keys are set together or not at all; see ateattr.WorkerPoolAttributes.
func lifecycleOpAttrs(actor *ateapi.Actor, snapshotKind, snapshotScope string) []attribute.KeyValue {
	var attrs []attribute.KeyValue
	if actor != nil {
		attrs = append(attrs,
			ateattr.TemplateNameKey.String(actor.GetActorTemplate().GetName()),
			ateattr.TemplateAtespaceKey.String(actor.GetActorTemplate().GetAtespace()),
		)
	}
	ass := actor.GetStatus().GetWorkerAssignment()
	attrs = append(attrs, ateattr.WorkerPoolAttributes(ass.GetWorkerNamespace(), ass.GetWorkerPool())...)
	class := ass.GetSandboxRuntime().GetSandboxClass()
	if class == "" {
		class = snapshotAtLatestGeneration(actor.GetStatus()).GetSandboxRuntime().GetSandboxClass()
	}
	if class != "" {
		attrs = append(attrs, ateattr.SandboxClassAttribute(class))
	}
	if snapshotKind != "" {
		attrs = append(attrs, ateattr.SnapshotKindKey.String(snapshotKind))
	}
	if snapshotScope != "" {
		attrs = append(attrs, ateattr.SnapshotFidelityKey.String(snapshotScope))
	}
	return attrs
}

// recordSchedulerAssignment records one assignment attempt. pool is set only
// when a worker was assigned and error.type only for the Error outcome, so
// no_capacity (a capacity signal, not a failure) carries neither. class is
// set on every outcome it is known for, so no_capacity names the capacity
// that ran out and stays comparable with assigned.
// The pool keys are set together or not at all; see ateattr.WorkerPoolAttributes.
// elapsed is the time that the attempt took.
func (i *Instruments) recordSchedulerAssignment(ctx context.Context, elapsed time.Duration, outcome, poolNamespace, pool, class string, err error) {
	if i == nil || i.schedulerAssignmentDuration == nil {
		return
	}
	attrs := make([]attribute.KeyValue, 0, 5)
	attrs = append(attrs, ateattr.SchedulerOutcomeKey.String(outcome))
	attrs = append(attrs, ateattr.WorkerPoolAttributes(poolNamespace, pool)...)
	if class != "" {
		attrs = append(attrs, ateattr.SandboxClassAttribute(class))
	}
	if outcome == ateattr.SchedulerOutcomeError && err != nil {
		attrs = append(attrs, ateattr.ErrorTypeKey.String(apierror.Code(err).String()))
	}
	i.schedulerAssignmentDuration.Record(ctx, elapsed.Seconds(), metric.WithAttributes(attrs...))
}
