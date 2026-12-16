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
	"k8s.io/apimachinery/pkg/selection"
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
	// Booking is the actor's limits plus the overhead of the runtime it runs
	// under on Worker.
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

// indexedWorkerSource is optionally implemented by WorkerSource implementations
// (such as workercache.Cache) that maintain secondary indices by node and
// label, letting Schedule narrow the candidate set and iterate stable slot
// snapshots without copying slices.
type indexedWorkerSource interface {
	ForEachMatching(requiredNodes []string, requiredLabels [][2]string, fn func(*ateapi.Worker) bool) error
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
// (checking PreferredNode at SNAPSHOT_FIDELITY_MEMORY first before falling back
// to the fleet at MinFidelity), samples two at random (power of two choices),
// and returns the less-loaded one, where load is the higher of actor-slot and
// compute-resource utilization. Spreading across the warm pool avoids hotspots
// until autoscaling reclaims idle workers.
func (s *scheduler) Schedule(ctx context.Context, constraints Constraints) (Placement, error) {
	if idx, ok := s.source.(indexedWorkerSource); ok {
		return s.scheduleIndexed(idx, constraints)
	}
	workers, err := s.source.Workers()
	if err != nil {
		return Placement{}, fmt.Errorf("while listing workers: %w", err)
	}
	if constraints.PreferredNode != "" {
		// 1. Scan only the workers on PreferredNode at SNAPSHOT_FIDELITY_MEMORY.
		// In the common case, one has room and we skip the rest of the fleet.
		pass := schedulePass{
			constraints: constraints,
			minFidelity: ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY,
		}
		for _, worker := range workers {
			if worker.GetNodeName() == constraints.PreferredNode {
				pass.consider(worker)
			}
		}
		if len(pass.candidates) > 0 {
			return s.pickPlacement(constraints, pass.bestFidelity, pass.candidates, pass.eligible, pass.fitsAnyEmpty)
		}
	}
	// 2. Scan every worker at MinFidelity if PreferredNode is unset, or if no
	// worker on it has room.
	pass := schedulePass{
		constraints: constraints,
		minFidelity: constraints.effectiveMinFidelity(),
	}
	for _, worker := range workers {
		pass.consider(worker)
	}
	return s.pickPlacement(constraints, pass.bestFidelity, pass.candidates, pass.eligible, pass.fitsAnyEmpty)
}

func (s *scheduler) scheduleIndexed(idx indexedWorkerSource, constraints Constraints) (Placement, error) {
	exactLabels := extractExactLabels(constraints.TemplateSelector, constraints.ActorSelector)
	var state struct {
		schedulePass
		candBuf [8]candidate
	}
	state.constraints = constraints
	if constraints.PreferredNode != "" {
		var preferred [1]string
		preferred[0] = constraints.PreferredNode
		state.minFidelity = ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY
		state.candidates = state.candBuf[:0]
		if err := idx.ForEachMatching(preferred[:], exactLabels, state.consider); err != nil {
			return Placement{}, fmt.Errorf("while listing workers: %w", err)
		}
		if len(state.candidates) > 0 {
			return s.pickPlacement(constraints, state.bestFidelity, state.candidates, state.eligible, state.fitsAnyEmpty)
		}
		state.bestFidelity = 0
		state.eligible = false
		state.fitsAnyEmpty = false
	}
	state.minFidelity = constraints.effectiveMinFidelity()
	state.candidates = state.candBuf[:0]
	if err := idx.ForEachMatching(nil, exactLabels, state.consider); err != nil {
		return Placement{}, fmt.Errorf("while listing workers: %w", err)
	}
	return s.pickPlacement(constraints, state.bestFidelity, state.candidates, state.eligible, state.fitsAnyEmpty)
}

func (s *scheduler) pickPlacement(constraints Constraints, bestFidelity ateapi.SnapshotFidelity, candidates []candidate, eligible, fitsAnyEmpty bool) (Placement, error) {
	if len(candidates) == 0 {
		if eligible && !fitsAnyEmpty {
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

// schedulePass accumulates the highest-fidelity candidates with room in a
// single pass, while also tracking whether any non-draining eligible worker
// (including UNAVAILABLE workers) could fit the actor when empty so Schedule
// can distinguish ErrDoesNotFit from ErrNoCapacity without a second scan.
//
// TODO(#198): check WorkerPool sizes too.
type schedulePass struct {
	constraints  Constraints
	minFidelity  ateapi.SnapshotFidelity
	bestFidelity ateapi.SnapshotFidelity
	candidates   []candidate
	eligible     bool
	fitsAnyEmpty bool
}

func (p *schedulePass) consider(worker *ateapi.Worker) bool {
	state := worker.GetStatus().GetState()
	if state != ateapi.WorkerState_WORKER_STATE_ACTIVE {
		// A DRAINING worker never takes actors again, so its size is
		// irrelevant. Non-active non-draining workers (e.g. UNAVAILABLE) still
		// count toward ErrDoesNotFit when no candidate has room yet.
		if len(p.candidates) == 0 && !p.fitsAnyEmpty &&
			state != ateapi.WorkerState_WORKER_STATE_DRAINING &&
			matchesStaticAnyState(worker, p.constraints) {
			rt, fidelity := p.constraints.SnapshotRuntime.BestRuntime(worker.GetStatus())
			if fidelity >= p.minFidelity {
				p.eligible = true
				if booking, ok := bookingFor(p.constraints.Limits, rt.GetActorOverhead()); ok && fitsEmpty(worker, booking) {
					p.fitsAnyEmpty = true
				}
			}
		}
		return true
	}
	if !matchesStaticAnyState(worker, p.constraints) {
		return true
	}
	rt, fidelity := p.constraints.SnapshotRuntime.BestRuntime(worker.GetStatus())
	if fidelity < p.minFidelity || fidelity < p.bestFidelity {
		return true
	}
	if len(p.candidates) == 0 && !p.fitsAnyEmpty {
		p.eligible = true
	}
	booking, ok := bookingFor(p.constraints.Limits, rt.GetActorOverhead())
	if !ok {
		return true
	}
	cand, ok := checkRoom(worker, booking)
	if !ok {
		if len(p.candidates) == 0 && !p.fitsAnyEmpty && fitsEmpty(worker, booking) {
			p.fitsAnyEmpty = true
		}
		return true
	}
	if fidelity > p.bestFidelity {
		p.bestFidelity = fidelity
		p.candidates = p.candidates[:0]
	}
	p.candidates = append(p.candidates, cand)
	return true
}

// extractExactLabels extracts exact k=v equality requirements from templateSel
// and actorSel, allocating lazily only when at least one exact requirement is
// present. Conflicting values for the same key are both kept so ForEachMatching
// checks readiness before short-circuiting.
func extractExactLabels(templateSel, actorSel labels.Selector) [][2]string {
	extraCap := 0
	if actorSel != nil && !actorSel.Empty() {
		extraCap = 1
	}
	exactLabels := appendExactLabels(nil, templateSel, extraCap)
	return appendExactLabels(exactLabels, actorSel, 0)
}

// appendExactLabels extracts exact k=v equality requirements from sel and
// appends them to dst, allocating dst lazily only when an exact requirement is
// found.
func appendExactLabels(dst [][2]string, sel labels.Selector, extraCap int) [][2]string {
	if sel == nil || sel.Empty() {
		return dst
	}
	reqs, selectable := sel.Requirements()
	if !selectable {
		return dst
	}
	for i := range reqs {
		req := &reqs[i]
		switch req.Operator() {
		case selection.Equals, selection.DoubleEquals, selection.In:
		default:
			continue
		}
		vals := req.ValuesUnsorted()
		if len(vals) == 0 {
			continue
		}
		val := vals[0]
		singleVal := true
		for _, v := range vals[1:] {
			if v != val {
				singleVal = false
				break
			}
		}
		if !singleVal {
			continue
		}
		key := req.Key()
		dup := false
		for _, existing := range dst {
			if existing[0] == key && existing[1] == val {
				dup = true
				break
			}
		}
		if !dup {
			if dst == nil {
				dst = make([][2]string, 0, len(reqs)-i+extraCap)
			}
			dst = append(dst, [2]string{key, val})
		}
	}
	return dst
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

// HasRoom reports whether what the worker has left admits one more actor of
// this size. A dimension the worker does not report is unconstrained, so
// placement is never blocked by missing data.
func (s *scheduler) HasRoom(worker *ateapi.Worker, constraints Constraints) bool {
	booking, ok := Booking(worker, constraints)
	if !ok {
		return false
	}
	_, ok = checkRoom(worker, booking)
	return ok
}

// Booking is what an actor takes from the worker's capacity: its limits plus
// the overhead of the worker runtime it would run under there. It reports
// false when that doesn't fit in an int64, and the actor doesn't fit on the worker.
func Booking(worker *ateapi.Worker, constraints Constraints) (*ateapi.Resources, bool) {
	overhead := constraints.SnapshotRuntime.WorkerRuntimeFor(worker.GetStatus()).GetActorOverhead()
	return bookingFor(constraints.Limits, overhead)
}

func bookingFor(limits *ateapi.Resources, overhead *ateapi.RuntimeOverhead) (*ateapi.Resources, bool) {
	if overhead == nil {
		return limits, true
	}
	limit := limits.GetMemoryBytes()
	scaled, ok := perGiB(limit, overhead.GetMemoryBytesPerGib())
	if !ok {
		return nil, false
	}
	memory, ok := sum(limit, overhead.GetMemoryBytes(), scaled)
	if !ok {
		return nil, false
	}
	return &ateapi.Resources{CpuMillicores: limits.GetCpuMillicores(), MemoryBytes: memory}, true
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
