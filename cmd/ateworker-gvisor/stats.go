//go:build linux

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
	"context"
	"errors"
	"io/fs"
	"log/slog"
	"path/filepath"
	"sync"
	"time"

	atev1 "go.ate.dev/substrate/api/infra/k8s/ate/v1"
	"go.ate.dev/substrate/cmd/ateworker-gvisor/internal/cgroupstats"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/ateattr"
	"go.ate.dev/substrate/internal/ateworkervalidation"
	"go.ate.dev/substrate/internal/ocispec"
	"go.ate.dev/substrate/internal/proto/ateworkerpb"
	"go.ate.dev/substrate/internal/resources"
)

// defaultCgroupRoot is the worker pod's own cgroup scope. The worker runs in a
// private cgroup namespace, so this path is the pod's cgroup rather than the
// host root, and runsc's per-container leaves are its direct children (see
// cgroup.Delegate).
const defaultCgroupRoot = "/sys/fs/cgroup"

// sandboxCgroupContainer is the container whose cgroup leaf accounts for the
// sandbox as a whole.
//
// gVisor runs every container of a sandbox as threads inside one host process,
// the sentry. runsc starts that process from the sandbox's create, inside the
// sandbox's cgroup (container.createRoot wraps the sandbox spawn in
// cgroup.RunInCgroup), so the sentry lands in the sandbox's leaf. RunWorkload
// and RestoreWorkload create the sandbox first.
//
// The leaf is a direct child of the delegated scope rather than of ateworker's own
// cgroup, because runsc resolves cgroupsPath against the parent of the cgroup
// it is running in: cgroup v2 forbids a cgroup from holding processes and
// delegating controllers to children at once, so runsc walks up one level to
// find a directory it is allowed to create in. cgroup.Delegate moves
// ateworker into /sys/fs/cgroup/ateworker precisely so that one level up is the
// delegated scope.
//
// The actor's own containers get leaves too, since cmdCreate shapes a
// cgroupsPath into each of their specs, but those leaves stay empty by
// design. gVisor's setupCgroupForSubcontainer creates them with empty resources
// and explains why: "Since subcontainers run exclusively inside the sandbox,
// subcontainer cgroups on the host have no effect on them. However, some tools
// (e.g. cAdvisor) uses cgroups paths to discover new containers and report
// stats for them." They are discovery markers, not accounting.
//
// So the actor's memory and CPU are the sentry's and are charged here. That is
// why a sample is attributed to the actor rather than to a container, and why
// this reads one leaf instead of summing them — the others have nothing in them
// to sum.
//
// What the leaf holds besides the actor's own work: the sentry's own overhead
// (its Go heap, page tables, netstack) and the gofers. Process listings taken
// on a live node in #161 put runsc-sandbox and the gofers in the sandbox's
// cgroup leaf. Those runs predate #496 and the rename to _sandbox, so they
// establish only that everything lands in one leaf.
//
// So this measures the sandbox, not the actor's processes in isolation, which
// is what the proto means by "the unit of measurement is the SANDBOX". Sizing
// and chargeback want that number, since the sentry's overhead is a cost the
// node pays for running this actor, but it is not comparable to a container
// figure from a runc-based runtime, and a mostly idle actor reads as a nonzero
// floor. Splitting the actor's share out would need the sentry's own
// accounting, which the proto already says is not reported here.
//
// ocispec.GVisorCgroupLeaf supplies the leaf name for both shaping and stats.
const sandboxCgroupContainer = ocispec.SandboxID

// GetWorkloadStats implements ateworkerpb.Worker/GetWorkloadStats.
//
// It must not take the actor's lifecycle lock, which is held across whole
// boots and checkpoints: polls would stall behind runsc, and a checkpoint
// would wait on telemetry. The cgroup files are read with no lock held.
func (s *AteWorkerService) GetWorkloadStats(ctx context.Context, req *ateworkerpb.GetWorkloadStatsRequest) (*ateworkerpb.GetWorkloadStatsResponse, error) {
	if err := ateworkervalidation.ValidateGetWorkloadStatsRequest(ctx, req); err != nil {
		return nil, err
	}

	// NOT_FOUND rather than FAILED_PRECONDITION: the requested actor is not
	// here, which no amount of retrying on the same timer will change. Its
	// worker-to-actor mapping wants re-resolving.
	hosted := s.lookupActor(req.GetActorUid())
	if hosted == nil {
		return nil, apierror.NotFound("worker is not executing actor %q", req.GetActorUid())
	}
	// The raw reading is dropped: the dead-sandbox check runs in the usage
	// sweep, which reads every hosted actor.
	sample, _, err := s.measure(ctx, hosted)
	if err != nil {
		// The requested actor is the active one but its cgroup is not there.
		// Most often that is a poll landing in the boot: the ateworker retains the
		// attribution from the moment it accepts the actor, before runsc has
		// created the leaf. The other way in is a sandbox that went away
		// underneath the read, which the next CheckpointWorkload turns into the
		// NOT_FOUND above. Either way it is "no numbers right now" and the
		// caller should take the next sample, so FAILED_PRECONDITION. Anything
		// else is a real read failure.
		if errors.Is(err, fs.ErrNotExist) {
			return nil, apierror.FailedPrecondition("no sandbox cgroup to measure yet")
		}
		return nil, apierror.Internal("reading sandbox cgroup: %v", err)
	}

	// The read above holds no lifecycle lock, so a checkpoint plus a fresh run
	// can land underneath it. Pointer identity catches that: hostActor stores
	// a new record every time.
	if s.lookupActor(req.GetActorUid()) != hosted {
		return nil, apierror.NotFound("worker stopped executing actor %q while the sample was being taken", req.GetActorUid())
	}
	// The reading advanced the activation's CPU, so the cache keeps up with it.
	hosted.usage.Store(sample)

	return &ateworkerpb.GetWorkloadStatsResponse{Sample: sample}, nil
}

// GetActiveWorkloadStats implements ateworkerpb.Worker/GetActiveWorkloadStats: the
// discovery read. It serves each actor's latest sample from the sampler, so a
// poll costs no read of its own; an actor not sampled yet is pending.
func (s *AteWorkerService) GetActiveWorkloadStats(ctx context.Context, req *ateworkerpb.GetActiveWorkloadStatsRequest) (*ateworkerpb.GetActiveWorkloadStatsResponse, error) {
	hosted := s.hostedActors()
	samples := make([]*ateworkerpb.WorkloadStatsSample, 0, len(hosted))
	for _, h := range hosted {
		sample := h.usage.Latest()
		if sample == nil {
			sample = h.usage.WithEpoch(pendingSample(&h.attribution))
		}
		samples = append(samples, sample)
	}

	// An empty list is "available", per the proto: a normal answer for a
	// scraper to get, not an error.
	return &ateworkerpb.GetActiveWorkloadStatsResponse{Samples: samples}, nil
}

// sweepUsage samples every hosted actor between its initial reading and its
// final record, and stores each sample and writes its periodic record. Same
// lock discipline as GetWorkloadStats, for the same reasons.
func (s *AteWorkerService) sweepUsage(ctx context.Context) {
	for _, h := range s.hostedActors() {
		if !h.usage.Sampling() {
			continue
		}
		// An actor with no numbers is reported as pending, so a failed read for
		// one does not lose the others. Past the initial reading, a missing
		// cgroup means the sandbox is going away.
		sample, raw, err := s.measure(ctx, h)
		if err != nil {
			if !errors.Is(err, fs.ErrNotExist) {
				attrs := append(ateattr.ActorLogAttrs(h.attribution), slog.Any("err", err))
				slog.LogAttrs(ctx, slog.LevelWarn, "Failed to read sandbox cgroup", attrs...)
			}
			sample = h.usage.WithEpoch(pendingSample(&h.attribution))
		}
		// The read holds no lifecycle lock, and the cgroup is found by UID
		// alone. If the actor was re-hosted meanwhile, perhaps on another
		// template, the numbers are the new activation's: drop them, and let
		// the new activation start with its own initial reading.
		if s.lookupActor(h.attribution.UID) != h {
			continue
		}
		if raw.Empty { // a failed read returns a zero Sample
			s.warnDeadSandbox(ctx, h, raw)
		}
		h.usage.Periodic(sample, func() { s.usage.Emit(ctx, ateattr.StatsKindPeriodic, sample) })
	}
}

// recordInitial samples a new activation once its sandbox is up and writes its
// initial record.
func (s *AteWorkerService) recordInitial(ctx context.Context, h *hostedActor) {
	sample, _, err := s.measure(ctx, h)
	if err != nil {
		slog.WarnContext(ctx, "No initial usage sample", slog.String(string(ateattr.ActorUIDKey), h.attribution.UID), slog.Any("err", err))
		sample = nil
	}
	h.usage.Initial(sample, func() { s.usage.Emit(ctx, ateattr.StatsKindInitial, sample) })
}

// readFinal samples an activation while its sandbox still exists, for the final
// record a successful checkpoint or terminate writes. A failed read leaves the
// newest measured sample to stand in.
func (s *AteWorkerService) readFinal(ctx context.Context, h *hostedActor) {
	if sample, _, err := s.measure(ctx, h); err == nil {
		h.usage.Store(sample)
	}
}

// readDeadFinal reads the cgroup of h's sandbox, which has died, for the final
// record. The cgroup keeps its CPU counter and memory peak until the teardown
// removes it, but the memory went with the processes, so memory usage and
// working set are left unset: no one measured them at the death. measure does
// the same for any empty cgroup; this also covers a kernel that does not
// report cgroup.events. A failed read leaves the newest sample to stand in, as
// in readFinal.
func (s *AteWorkerService) readDeadFinal(ctx context.Context, h *hostedActor) {
	sample, _, err := s.measure(ctx, h)
	if err != nil {
		return
	}
	markMemoryUnmeasured(sample)
	h.usage.Store(sample)
}

// endActivation reads h's final usage with read, tears the activation down,
// and writes its final record, in that order: the reading needs the sandbox's
// cgroup, which the teardown removes. h is nil for an actor not hosted. It
// returns the teardown's error.
func (s *AteWorkerService) endActivation(ctx context.Context, h *hostedActor, read func(context.Context, *hostedActor), teardown func() error) error {
	if h != nil {
		read(ctx, h)
	}
	err := teardown()
	s.recordFinalIfEnded(ctx, h)
	return err
}

// recordFinalIfEnded writes h's final record if a checkpoint or terminate tore
// its activation down, which unhosts the actor even when a later step fails.
// The caller holds the actor's lock.
func (s *AteWorkerService) recordFinalIfEnded(ctx context.Context, h *hostedActor) {
	if h != nil && s.lookupActor(h.attribution.UID) != h {
		s.recordFinal(ctx, h)
	}
}

// recordFinal writes the final record of an activation that a checkpoint or a
// terminate ended, from its newest measured sample.
func (s *AteWorkerService) recordFinal(ctx context.Context, h *hostedActor) {
	pending := h.usage.WithEpoch(pendingSample(&h.attribution))
	h.usage.Final(func(measured *ateworkerpb.WorkloadStatsSample) {
		if measured == nil {
			measured = pending
		}
		s.usage.Emit(ctx, ateattr.StatsKindFinal, measured)
	})
}

// pendingSample is a workload with no numbers to give yet, as the discovery
// read reports it: attribution and the runtime family, measurements absent --
// source stays STATS_SOURCE_UNSPECIFIED, which the sample's contract defines
// as "not measured" rather than "measured as zero".
func pendingSample(active *resources.ActorAttribution) *ateworkerpb.WorkloadStatsSample {
	return &ateworkerpb.WorkloadStatsSample{
		Atespace:              active.Ref.Atespace,
		ActorName:             active.Ref.Name,
		ActorUid:              active.UID,
		ActorTemplateAtespace: active.TemplateAtespace,
		ActorTemplateName:     active.TemplateName,

		SandboxClass: string(atev1.SandboxClassGvisor),

		ObservedAtUnixNano: time.Now().UnixNano(),
	}
}

// measure reads h's sandbox cgroup as a reading of its activation, returning
// the raw cgroup reading alongside it for the dead-sandbox check.
func (s *AteWorkerService) measure(ctx context.Context, h *hostedActor) (*ateworkerpb.WorkloadStatsSample, cgroupstats.Sample, error) {
	var raw cgroupstats.Sample
	sample, err := h.usage.Measure(ctx, func() (*ateworkerpb.WorkloadStatsSample, map[string]uint64, error) {
		sample, r, err := s.sampleSandbox(h)
		raw = r
		return sample, nil, err
	})
	if err == nil && raw.Empty {
		// No process is left in the cgroup, as after the sandbox died: its
		// memory went with them, so none was measured. The CPU counter stays.
		markMemoryUnmeasured(sample)
	}
	return sample, raw, err
}

// markMemoryUnmeasured says s carries no memory usage or working set.
func markMemoryUnmeasured(s *ateworkerpb.WorkloadStatsSample) {
	s.MemoryCurrentBytes = 0
	s.MemoryWorkingSetBytes = 0
	s.MemoryUnmeasured = true
}

// sampleSandbox reads the sandbox cgroup and builds the sample attributed to
// h, returning the raw reading alongside it. Errors come back raw --
// notably fs.ErrNotExist for a cgroup that is not there yet -- because the
// callers disagree on what that means: an error code for the keyed read, a
// pending sample for the sweep.
// The read holds no lifecycle lock, so the keyed caller re-checks the actor
// record it loaded after this returns.
func (s *AteWorkerService) sampleSandbox(h *hostedActor) (*ateworkerpb.WorkloadStatsSample, cgroupstats.Sample, error) {
	active := &h.attribution
	read := s.readSandboxCgroup
	if read == nil {
		read = cgroupstats.Read
	}
	observedAt := time.Now()
	sample, err := h.leaf.read(filepath.Join(s.cgroupRoot, ocispec.GVisorCgroupLeaf(active.UID, sandboxCgroupContainer)), read)
	if err != nil {
		return nil, cgroupstats.Sample{}, err
	}

	return &ateworkerpb.WorkloadStatsSample{
		Atespace:              active.Ref.Atespace,
		ActorName:             active.Ref.Name,
		ActorUid:              active.UID,
		ActorTemplateAtespace: active.TemplateAtespace,
		ActorTemplateName:     active.TemplateName,

		SandboxClass: string(atev1.SandboxClassGvisor),
		Source:       ateworkerpb.StatsSource_STATS_SOURCE_CGROUP,

		MemoryCurrentBytes:    sample.MemoryCurrentBytes,
		MemoryPeakBytes:       sample.MemoryPeakBytes,
		MemoryWorkingSetBytes: sample.MemoryWorkingSetBytes,
		CpuUsageUsec:          sample.CPUUsageUsec,

		ObservedAtUnixNano: observedAt.UnixNano(),
	}, sample, nil
}

// leafUsage represents a freezable cgroup reading.
//
// Useful during checkpointing such that the reported usage does not
// include increased page file usage during checkpointing, which would
// return a misleading peak memory figure.
//
// A leaf that outlives its checkpoint, as after a failed one, keeps that page
// cache in its memory.peak, which the kernel never lowers. The first reading
// after the thaw takes that memory.peak as cachePeak. Until memory.peak rises
// past it, a reading reports the higher of the last reading's peak and its own
// memory.current.
type leafUsage struct {
	mu sync.Mutex
	// frozen determines whether to return `lastReading` or to take a
	// fresh reading.
	frozen bool
	// lastReading is the latest reading. Used if non-nil and frozen.
	lastReading *cgroupstats.Sample
	// thawed is set from thawReading until the next reading.
	thawed bool
	// cachePeak is the leaf's memory.peak at the first reading after its last
	// thaw. Zero before that. Also zero on kernels without memory.peak.
	cachePeak uint64
}

// freezeReading makes the leaf repeat its latest reading until thaw.
func (u *leafUsage) freezeReading() {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.frozen = true
}

// thawReading makes the leaf do actual cgroup stats reading again.
func (u *leafUsage) thawReading() {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.frozen = false
	u.thawed = true
}

// read reads the cgroup usage, or returns the latest reading if frozen.
func (u *leafUsage) read(dir string, read func(string) (cgroupstats.Sample, error)) (cgroupstats.Sample, error) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.frozen && u.lastReading != nil {
		return *u.lastReading, nil
	}
	sample, err := read(dir)
	if err != nil {
		return cgroupstats.Sample{}, err
	}
	if u.thawed && u.lastReading != nil {
		u.cachePeak = sample.MemoryPeakBytes
	}
	u.thawed = false
	if u.cachePeak != 0 && sample.MemoryPeakBytes <= u.cachePeak {
		sample.MemoryPeakBytes = max(u.lastReading.MemoryPeakBytes, sample.MemoryCurrentBytes)
	}
	u.lastReading = &sample
	return sample, nil
}

// warnDeadSandbox logs, once per activation, that h's sandbox cgroup has no
// process left. Nothing else notices this today: the actor stays RUNNING and
// its stats read like an idle actor's (#2211).
//
// A lifecycle RPC empties the cgroup on purpose when it tears the sandbox down,
// and holds the actor's lock while it does, so a busy actor is skipped. The
// cgroup was read before the lock was checked, and h is looked up again after,
// so a teardown that starts or finishes in between is never reported.
func (s *AteWorkerService) warnDeadSandbox(ctx context.Context, h *hostedActor, raw cgroupstats.Sample) {
	if h.deadReported.Load() {
		return
	}
	if s.locks.Busy(h.attribution.UID) || s.lookupActor(h.attribution.UID) != h {
		return
	}
	if !h.deadReported.CompareAndSwap(false, true) {
		return
	}
	attrs := append(ateattr.ActorLogAttrs(h.attribution), slog.Uint64(string(ateattr.SandboxOOMKillsKey), raw.OOMKills))
	slog.LogAttrs(ctx, slog.LevelWarn, "Sandbox has no processes left while the actor is hosted", attrs...)
}
