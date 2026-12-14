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

// Package scheduling decides which worker should host an actor.
package scheduling

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/bits"
	"math/rand"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/hardware"
	"go.ate.dev/substrate/internal/resources"
	"k8s.io/apimachinery/pkg/labels"
)

// Constraints describes what a worker must satisfy to host an actor.
type Constraints struct {
	// SandboxClass, when set, is the sandbox class of the snapshot the actor
	// restores from, and the worker's must equal it. A snapshot's files, its
	// durable volumes included, are written by one class's worker and read
	// back by the same, so this holds for every fidelity and is never
	// relaxed. Empty for an actor with no snapshot, which boots on whichever
	// class its selectors pick.
	SandboxClass string

	// SnapshotRuntime is the runtime of the snapshot the actor restores from,
	// or the zero Requirement when it starts on a worker's default runtime.
	// Prepared once per Schedule, since BestRuntime asks it of every
	// candidate. It picks the worker runtime the actor runs under, and so the
	// overhead it is booked with.
	SnapshotRuntime hardware.Requirement

	// MinFidelity is the lowest SnapshotFidelity a worker may restore
	// SnapshotRuntime at to be eligible. Defaults to SNAPSHOT_FIDELITY_MEMORY
	// when unset.
	MinFidelity ateapi.SnapshotFidelity

	// RequiredCapabilities is the set of snapshot capabilities the worker's
	// sandbox class must advertise. Unlike SnapshotRuntime it is never relaxed.
	RequiredCapabilities CapabilityRequirement

	// TemplateSelector and ActorSelector must both match the worker's labels.
	TemplateSelector labels.Selector
	ActorSelector    labels.Selector

	// PreferredNode, when non-empty, is the node that holds the actor's
	// latest local snapshot. Schedule picks a worker on it that restores
	// SnapshotRuntime at SNAPSHOT_FIDELITY_MEMORY when one has room, and only
	// otherwise any worker at MinFidelity.
	PreferredNode string

	// Limits are the actor's declared resource limits, in the units a Worker
	// reports its capacity in, so the two subtract.
	Limits *ateapi.Resources

	// Requests are the actor's declared resource requests, in the units a
	// Worker reports its capacity in. Each zero dimension defaults to Limits.
	Requests *ateapi.Resources
}

// effectiveMinFidelity returns MinFidelity, or SNAPSHOT_FIDELITY_MEMORY when
// MinFidelity is unset.
func (c Constraints) effectiveMinFidelity() ateapi.SnapshotFidelity {
	if c.MinFidelity == ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_UNSPECIFIED {
		return ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY
	}
	return c.MinFidelity
}

// ErrNoCapacity is returned by Schedule when no worker that meets the
// constraints has room. The cause can be full workers, or no worker that meets
// the constraints at all.
var ErrNoCapacity = errors.New("no worker that meets the constraints has room")

// ErrDoesNotFit wraps ErrNoCapacity. Schedule returns it when no worker has room
// and the actor exceeds the whole capacity of every worker that meets the
// constraints. See doesNotFit for which workers count.
var ErrDoesNotFit = fmt.Errorf("%w: the actor exceeds the capacity of every such worker", ErrNoCapacity)

// Placement is a worker Schedule picked, the fidelity it picked it at, and
// what the actor books there.
type Placement struct {
	Worker *ateapi.Worker
	// Fidelity is the highest SnapshotFidelity Worker satisfies SnapshotRuntime
	// at, or SNAPSHOT_FIDELITY_MEMORY when SnapshotRuntime is the zero
	// Requirement (it measures runtime compatibility, not the snapshot's own
	// fidelity).
	Fidelity ateapi.SnapshotFidelity
	// Booking is the actor's requested resources (defaulting each unset
	// dimension to limits) plus the overhead of the runtime it runs under on
	// Worker.
	Booking *ateapi.Resources
}

// Scheduler answers placement questions against the current worker fleet.
type Scheduler interface {
	// Schedule returns a Placement on a worker that meets constraints and has
	// room. Returns ErrNoCapacity when no worker that meets constraints has
	// room, or ErrDoesNotFit when the actor exceeds the capacity of each of
	// them.
	Schedule(ctx context.Context, constraints Constraints) (Placement, error)

	// Applies reports whether worker is ACTIVE and satisfies non-capacity
	// constraints. Capacity is excluded so an existing assignment does not make
	// its Worker ineligible.
	Applies(worker *ateapi.Worker, constraints Constraints) bool

	// HasRoom reports whether worker's remaining capacity admits one more actor
	// of this size, in every dimension. Independent of Applies.
	HasRoom(worker *ateapi.Worker, constraints Constraints) bool
}

// WorkerSource provides the whole fleet of workers.
type WorkerSource interface {
	Workers() ([]*ateapi.Worker, error)
}

type scheduler struct {
	source WorkerSource
	// intn returns a uniformly distributed random value in [0,n).
	// Defaults to the global math/rand source
	intn func(n int) int
}

// Option configures the Scheduler returned by New.
type Option func(*scheduler)

// WithIntn overrides the random source used to sample candidate pairs: when
// n >= 2 candidates exist, Schedule calls intn(n) and then intn(n-1).
func WithIntn(intn func(n int) int) Option {
	return func(s *scheduler) { s.intn = intn }
}

// New returns a Scheduler placing onto workers reported by source.
func New(source WorkerSource, opts ...Option) Scheduler {
	s := &scheduler{source: source, intn: rand.Intn}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

// Schedule filters the fleet for the highest-fidelity candidates with room
// (see filter), samples two at random (power of two choices), and returns the
// less-loaded one, where load is the higher of actor-slot and
// compute-resource utilization. Spreading across the warm pool avoids hotspots
// until autoscaling reclaims idle workers.
func (s *scheduler) Schedule(ctx context.Context, constraints Constraints) (Placement, error) {
	workers, err := s.source.Workers()
	if err != nil {
		return Placement{}, fmt.Errorf("while listing workers: %w", err)
	}

	candidates, bestFidelity := filter(workers, constraints)
	if len(candidates) == 0 {
		if doesNotFit(workers, constraints) {
			return Placement{}, ErrDoesNotFit
		}
		return Placement{}, ErrNoCapacity
	}
	var picked *ateapi.Worker
	if len(candidates) == 1 {
		picked = candidates[0].worker
	} else {
		i := s.intn(len(candidates))
		j := s.intn(len(candidates) - 1)
		if j >= i {
			j++
		}
		picked = candidates[i].worker
		if lessLoaded(&candidates[j], &candidates[i]) {
			picked = candidates[j].worker
		}
	}
	// Computing Booking once on the picked worker avoids storing it on every
	// candidate in the loop.
	booking, _ := Booking(picked, constraints)
	return Placement{Worker: picked, Fidelity: bestFidelity, Booking: booking}, nil
}

// filter returns the candidates Schedule picks from, and their fidelity. With
// PreferredNode it scans that node's workers at SNAPSHOT_FIDELITY_MEMORY first,
// and every worker at MinFidelity only when none of those has room.
func filter(workers []*ateapi.Worker, constraints Constraints) ([]candidate, ateapi.SnapshotFidelity) {
	if constraints.PreferredNode != "" {
		// 1. Scan only the workers on PreferredNode. In the common case, one
		// of them has room, and filter skips the checks on the rest of the
		// fleet.
		if candidates, fidelity := scan(workers, constraints, constraints.PreferredNode, ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY); len(candidates) > 0 {
			return candidates, fidelity
		}
	}
	// 2. Scan every worker at MinFidelity if PreferredNode is unset, or if no
	// worker on it has room.
	return scan(workers, constraints, "", constraints.effectiveMinFidelity())
}

// scan returns the workers that run on node, or on any node when node is empty,
// meet constraints at minFidelity or higher, and have room. It keeps only those
// at the highest fidelity found, and returns that fidelity.
func scan(workers []*ateapi.Worker, constraints Constraints, node string, minFidelity ateapi.SnapshotFidelity) ([]candidate, ateapi.SnapshotFidelity) {
	var (
		bestFidelity ateapi.SnapshotFidelity
		candidates   []candidate
	)
	for _, worker := range workers {
		if node != "" && worker.GetNodeName() != node {
			continue
		}
		if !matchesStatic(worker, constraints) {
			continue
		}
		rt, fidelity := constraints.SnapshotRuntime.BestRuntime(worker.GetStatus())
		if fidelity < minFidelity || fidelity < bestFidelity {
			continue
		}
		booking, limitBooking, ok := bookingsFor(constraints.Requests, constraints.Limits, rt.GetActorOverhead())
		if !ok || !fitsEmpty(worker, limitBooking) {
			continue
		}
		cand, ok := checkRoom(worker, booking)
		if !ok {
			continue
		}
		if fidelity > bestFidelity {
			bestFidelity = fidelity
			candidates = candidates[:0]
		}
		candidates = append(candidates, cand)
	}
	return candidates, bestFidelity
}

// doesNotFit reports whether at least one registered worker meets constraints,
// and the actor exceeds the whole capacity of each of them, including UNAVAILABLE
// workers.
//
// TODO(#198): check WorkerPool sizes too.
func doesNotFit(workers []*ateapi.Worker, constraints Constraints) bool {
	minFidelity := constraints.effectiveMinFidelity()
	eligible := false
	for _, worker := range workers {
		// A DRAINING worker never takes actors again, so its size is
		// irrelevant.
		if worker.GetStatus().GetState() == ateapi.WorkerState_WORKER_STATE_DRAINING {
			continue
		}
		// Skip a worker that is unregistered or fails the other constraints.
		// Its state is ignored, so an UNAVAILABLE worker still counts.
		if !matchesStaticAnyState(worker, constraints) {
			continue
		}
		rt, fidelity := constraints.SnapshotRuntime.BestRuntime(worker.GetStatus())
		if fidelity < minFidelity {
			continue
		}
		eligible = true
		// The worker meets the constraints. If both the actor's limits and its
		// request booking fit the worker's whole capacity, it may fit once the
		// worker frees room or becomes ACTIVE.
		if booking, limitBooking, ok := bookingsFor(constraints.Requests, constraints.Limits, rt.GetActorOverhead()); ok && fitsEmpty(worker, limitBooking) && fitsEmpty(worker, booking) {
			return false
		}
	}
	return eligible
}

// candidate pairs an eligible worker with its cached compute utilization.
type candidate struct {
	worker *ateapi.Worker
	// resUtil is the worker's dominant compute-resource utilization in [0,1],
	// or -1 if not yet computed.
	resUtil float64
}

func (c *candidate) resourceUtilization() float64 {
	if c.resUtil < 0 {
		c.resUtil = workerResourceUtilization(c.worker)
	}
	return c.resUtil
}

// lessLoaded compares dominant utilization — the higher of actor-slot
// utilization (allocated/capacity) and compute-resource utilization — so either
// dimension can mark a worker as hot. Ties fall back to actor-slot utilization,
// then to remaining actor slots.
func lessLoaded(a, b *candidate) bool {
	aAlloc := int64(a.worker.GetStatus().GetAllocated().GetActors())
	bAlloc := int64(b.worker.GetStatus().GetAllocated().GetActors())
	// checkRoom admits only workers with allocated < capacity, so capacity >= 1.
	aCap := int64(a.worker.GetStatus().GetCapacity().GetActors())
	bCap := int64(b.worker.GetStatus().GetCapacity().GetActors())

	aLoad := max(float64(aAlloc)/float64(aCap), a.resourceUtilization())
	bLoad := max(float64(bAlloc)/float64(bCap), b.resourceUtilization())
	if aLoad != bLoad {
		return aLoad < bLoad
	}

	// Compare slot utilization exactly via cross-multiplication.
	if lhs, rhs := aAlloc*bCap, bAlloc*aCap; lhs != rhs {
		return lhs < rhs
	}

	return aCap-aAlloc > bCap-bAlloc
}

// workerResourceUtilization returns the highest allocated/capacity ratio across
// compute dimensions, or 1 when capacity is unreported.
func workerResourceUtilization(w *ateapi.Worker) float64 {
	return utilization(w.GetStatus().GetCapacity(), w.GetStatus().GetAllocated())
}

func utilization(capacity, used *ateapi.WorkerResources) float64 {
	var (
		maxRatio    float64
		hasPositive bool
	)
	for _, d := range [][2]int64{
		{capacity.GetCpuMillicores(), used.GetCpuMillicores()},
		{capacity.GetMemoryBytes(), used.GetMemoryBytes()},
	} {
		if d[0] > 0 {
			hasPositive = true
			maxRatio = max(maxRatio, float64(d[1])/float64(d[0]))
		}
	}
	if !hasPositive {
		return 1
	}
	return maxRatio
}

// Registered reports whether worker's current worker process has registered
// and reported its sandbox class and runtimes. The assignment records the
// runtime and atelet requires it on Run/Restore, so a worker without one
// cannot host anything yet.
func Registered(worker *ateapi.Worker) bool {
	return worker.GetStatus().GetRegisteredEpoch() != 0 && hardware.SandboxClass(worker.GetStatus()) != ""
}

// matchesStaticAnyState reports whether a registered worker satisfies the
// non-node, non-runtime, non-capacity constraints in any state.
func matchesStaticAnyState(worker *ateapi.Worker, constraints Constraints) bool {
	if !Registered(worker) {
		return false
	}
	workerClass := hardware.SandboxClass(worker.GetStatus())
	if constraints.SandboxClass != "" && workerClass != constraints.SandboxClass {
		return false
	}
	if !constraints.RequiredCapabilities.WorkerMatches(worker.GetStatus(), workerClass) {
		return false
	}
	set := labels.Set(worker.GetLabels())
	if constraints.TemplateSelector != nil && !constraints.TemplateSelector.Matches(set) {
		return false
	}
	return constraints.ActorSelector == nil || constraints.ActorSelector.Matches(set)
}

func matchesStatic(worker *ateapi.Worker, constraints Constraints) bool {
	return worker.GetStatus().GetState() == ateapi.WorkerState_WORKER_STATE_ACTIVE &&
		matchesStaticAnyState(worker, constraints)
}

func (s *scheduler) Applies(worker *ateapi.Worker, constraints Constraints) bool {
	if !matchesStatic(worker, constraints) {
		return false
	}
	_, fidelity := constraints.SnapshotRuntime.BestRuntime(worker.GetStatus())
	return fidelity >= constraints.effectiveMinFidelity()
}

// HasRoom reports whether worker's whole capacity can host the actor's limits
// (plus runtime overhead) and its remaining capacity admits one more actor of
// its booked size. A dimension the worker does not report is unconstrained, so
// placement is never blocked by missing data.
func (s *scheduler) HasRoom(worker *ateapi.Worker, constraints Constraints) bool {
	overhead := constraints.SnapshotRuntime.WorkerRuntimeFor(worker.GetStatus()).GetActorOverhead()
	booking, limitBooking, ok := bookingsFor(constraints.Requests, constraints.Limits, overhead)
	if !ok || !fitsEmpty(worker, limitBooking) {
		return false
	}
	_, ok = checkRoom(worker, booking)
	return ok
}

// Booking is what an actor takes from the worker's capacity: its requested
// resources (defaulting each unset dimension to Limits) plus the overhead of
// the worker runtime it would run under there. It reports false when that
// doesn't fit in an int64, and the actor doesn't fit on the worker.
func Booking(worker *ateapi.Worker, constraints Constraints) (*ateapi.Resources, bool) {
	overhead := constraints.SnapshotRuntime.WorkerRuntimeFor(worker.GetStatus()).GetActorOverhead()
	return bookingFor(constraints.Requests, constraints.Limits, overhead)
}

// bookingsFor returns both the request booking (checked against remaining
// worker capacity) and the limit booking (checked against the worker's whole
// capacity so a single bursting actor cannot exceed the worker pod).
func bookingsFor(requests, limits *ateapi.Resources, overhead *ateapi.RuntimeOverhead) (booking, limitBooking *ateapi.Resources, ok bool) {
	booking, ok = bookingFor(requests, limits, overhead)
	if !ok {
		return nil, nil, false
	}
	if requests == nil {
		return booking, booking, true
	}
	limitBooking, ok = bookingFor(nil, limits, overhead)
	if !ok {
		return nil, nil, false
	}
	return booking, limitBooking, true
}

func bookingFor(requests, limits *ateapi.Resources, overhead *ateapi.RuntimeOverhead) (*ateapi.Resources, bool) {
	cpu := requests.GetCpuMillicores()
	if cpu == 0 {
		cpu = limits.GetCpuMillicores()
	}
	mem := requests.GetMemoryBytes()
	if mem == 0 {
		mem = limits.GetMemoryBytes()
	}
	if overhead == nil {
		return resources.CPUMemory(cpu, mem), true
	}
	limit := limits.GetMemoryBytes()
	if limit == 0 {
		limit = mem
	}
	scaled, ok := perGiB(limit, overhead.GetMemoryBytesPerGib())
	if !ok {
		return nil, false
	}
	memory, ok := sum(mem, overhead.GetMemoryBytes(), scaled)
	if !ok {
		return nil, false
	}
	return resources.CPUMemory(cpu, memory), true
}

// perGiB scales rate bytes per GiB to n bytes, and reports false on overflow.
func perGiB(n, rate int64) (int64, bool) {
	if n < 0 || rate < 0 {
		return 0, false
	}
	hi, lo := bits.Mul64(uint64(n), uint64(rate))
	// divide the 128-bit product by 1<<30
	if hi>>30 != 0 {
		return 0, false
	}
	v := hi<<34 | lo>>30
	return int64(v), v <= math.MaxInt64
}

// sum adds non-negative values, and reports false on overflow.
func sum(vs ...int64) (int64, bool) {
	var total int64
	for _, v := range vs {
		if v < 0 || v > math.MaxInt64-total {
			return 0, false
		}
		total += v
	}
	return total, true
}

// fitsEmpty reports whether want fits the worker's whole capacity. It ignores
// the actor count, which limits how many actors fit and not how large one is.
func fitsEmpty(worker *ateapi.Worker, want *ateapi.Resources) bool {
	return resources.Covers(resources.Free(worker.GetStatus().GetCapacity(), nil), want)
}

func checkRoom(worker *ateapi.Worker, want *ateapi.Resources) (candidate, bool) {
	capacity := worker.GetStatus().GetCapacity()
	used := worker.GetStatus().GetAllocated()

	// No per-actor size to compare: every assignment costs one, so a worker at
	// its limit has no room however small the next actor is.
	if used.GetActors() >= capacity.GetActors() {
		return candidate{}, false
	}

	if want.GetCpuMillicores() == 0 && want.GetMemoryBytes() == 0 {
		return candidate{worker: worker, resUtil: -1}, true
	}
	if !resources.Covers(resources.Free(capacity, used), want) {
		return candidate{}, false
	}
	resUtil := utilization(capacity, used)
	return candidate{worker: worker, resUtil: resUtil}, true
}
