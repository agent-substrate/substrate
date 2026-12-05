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

// Package hardware probes host hardware compatibility attributes and evaluates
// sandbox runtime compatibility between workers and snapshots.
package hardware

import (
	"runtime"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/proto/ateletpb"
)

const (
	// SchemaVersionV1 is the initial compatibility schema version.
	SchemaVersionV1 = "v1"

	// SchemaVersionMSHV is SchemaVersionV1 for a microVM runtime on the MSHV
	// hypervisor backend. Guest memory captured on MSHV cannot restore on KVM
	// or the reverse, and a distinct schema version keeps every matcher,
	// including released ones, from matching a snapshot across the two. A
	// new schema version for SchemaVersionV1's attributes needs a new MSHV one
	// too.
	SchemaVersionMSHV = "v1-mshv"

	// AttrActorIPFamilies identifies the address families configured in a
	// microVM guest network.
	AttrActorIPFamilies = "actor_ip_families"

	// AttrArchitecture is the CPU architecture ("amd64", "arm64", etc.).
	AttrArchitecture = "architecture"

	// AttrSandboxBundleHash identifies the sandbox runtime bundle: a
	// sha256 over a SandboxConfig version's asset digests, computed by atelet.
	AttrSandboxBundleHash = "sandbox_bundle_hash"

	// AttrCPUFeatures is the set of CPU features `runsc cpu-features` reports
	// for a gVisor runtime, encoded by EncodeCPUFeatures as a hex bitmask over
	// the architecture's feature table. A snapshot's set must be a subset of
	// the worker's.
	AttrCPUFeatures = "cpu_features"

	// AttrCPUVendor identifies the host CPU vendor (e.g. "GenuineIntel",
	// "AuthenticAMD", or arm64 implementer "0x41") reported by microVM
	// runtimes.
	AttrCPUVendor = "cpu_vendor"

	// AttrCPUModel identifies the host CPU family/model (e.g. "6:143" on amd64
	// or "0x0:0xd40:1" on arm64) reported by microVM runtimes.
	AttrCPUModel = "cpu_model"
)

// ProbeHost returns a minimal v1 VersionedSandboxCompat with the current
// host's architecture in atelet wire format, for synthetic workers in tests
// and benchmarks. Production workers report the attributes atelet writes to
// sandbox-runtimes.json instead.
func ProbeHost() *ateletpb.VersionedSandboxCompat {
	return &ateletpb.VersionedSandboxCompat{
		SchemaVersion: SchemaVersionV1,
		Attributes: []*ateletpb.AttributeEntry{
			{
				Key:   AttrArchitecture,
				Value: runtime.GOARCH,
			},
		},
	}
}

// Requirement is what a worker must run to restore a snapshot: the
// ActorSandboxRuntime the snapshot was stamped with, prepared for matching against
// many workers. The scheduler asks it once per candidate, so the snapshot's
// AttrCPUFeatures is parsed here, once, rather than on every comparison. The
// zero Requirement, like NewRequirement(nil), requires nothing.
type Requirement struct {
	snap   *ateapi.ActorSandboxRuntime
	compat *ateapi.VersionedSandboxCompat // snap's version
	// cpuFeatures is compat's AttrCPUFeatures parsed, when it has one.
	// badCPUFeatures records one that is not a canonical mask, which no
	// worker satisfies.
	cpuFeatures    featureMask
	badCPUFeatures bool
}

// NewRequirement prepares snap for matching. A nil snap requires nothing.
func NewRequirement(snap *ateapi.ActorSandboxRuntime) Requirement {
	r := compatRequirement(snap.GetVersion())
	r.snap = snap
	return r
}

func compatRequirement(compat *ateapi.VersionedSandboxCompat) Requirement {
	r := Requirement{compat: compat}
	for _, a := range compat.GetAttributes() {
		if a.GetKey() == AttrCPUFeatures {
			var ok bool
			r.cpuFeatures, ok = parseFeatureMask(a.GetValue())
			r.badCPUFeatures = !ok
			break
		}
	}
	return r
}

// Runtime returns the ActorSandboxRuntime the requirement was prepared from, or
// nil when it requires nothing.
func (r Requirement) Runtime() *ateapi.ActorSandboxRuntime {
	return r.snap
}

// Matches reports whether rt, the runtime an assignment records, can restore
// the snapshot. A requirement of nothing is met by any runtime. Otherwise the
// sandbox classes must be equal and the compat must match.
func (r Requirement) Matches(rt *ateapi.ActorSandboxRuntime) bool {
	if r.snap == nil {
		return true
	}
	if rt == nil || rt.GetSandboxClass() != r.snap.GetSandboxClass() {
		return false
	}
	return r.matchesCompat(rt.GetVersion())
}

// matchesCompat reports whether worker can restore the snapshot: the same
// non-empty schema version, and every attribute on the snapshot satisfied by
// worker. AttrCPUFeatures is satisfied when the snapshot's feature bitmask is
// a subset of the worker's; every other attribute must be present on worker
// with an equal value. Keys only the worker has are ignored, so a worker can
// start reporting a new key under the same schema version without
// invalidating the snapshots taken before it; removing or recomputing a key
// is a new schema version, under which older snapshots no longer match.
func (r Requirement) matchesCompat(worker *ateapi.VersionedSandboxCompat) bool {
	if worker == nil || r.compat == nil {
		return false
	}
	if worker.GetSchemaVersion() == "" || worker.GetSchemaVersion() != r.compat.GetSchemaVersion() {
		return false
	}
	if r.badCPUFeatures {
		return false
	}
	wAttrs := worker.GetAttributes()
	// API validation bounds attributes to at most 32 entries with unique keys,
	// so the nested scan is small and avoids map allocation on the hot path.
	for _, sa := range r.compat.GetAttributes() {
		found := false
		for _, wa := range wAttrs {
			if wa.GetKey() != sa.GetKey() {
				continue
			}
			if !r.attributeSatisfied(sa.GetKey(), wa.GetValue(), sa.GetValue()) {
				return false
			}
			found = true
			break
		}
		if !found {
			return false
		}
	}
	return true
}

// attributeSatisfied reports whether a worker's value for key satisfies the
// snapshot's. AttrCPUFeatures is a set the worker's must include, compared
// against the mask parsed by NewRequirement; every other attribute must be
// equal.
func (r Requirement) attributeSatisfied(key, workerVal, snapVal string) bool {
	if key == AttrCPUFeatures {
		w, ok := parseFeatureMask(workerVal)
		return ok && r.cpuFeatures.subsetOf(w)
	}
	return workerVal == snapVal
}

// classOf returns the entry of status for class, or nil when the worker does
// not run that class.
func classOf(status *ateapi.WorkerStatus, class string) *ateapi.WorkerSandboxClass {
	for _, c := range status.GetSandboxClasses() {
		if c.GetSandboxClass() == class {
			return c
		}
	}
	return nil
}

// runtimeOf is the ActorSandboxRuntime an assignment or snapshot is stamped with
// for compat under class.
func runtimeOf(class string, compat *ateapi.VersionedSandboxCompat) *ateapi.ActorSandboxRuntime {
	return &ateapi.ActorSandboxRuntime{SandboxClass: class, Version: compat}
}

// BestRuntime returns the runtime from status that restores the most of the
// snapshot, and that fidelity: in the worker's entry for the snapshot's class,
// DefaultRuntime first, then RestorableRuntimes in order for
// SNAPSHOT_FIDELITY_MEMORY. When no runtime matches at MEMORY, a worker of the
// snapshot's class can cold-boot the snapshot without memory on DefaultRuntime
// at SNAPSHOT_FIDELITY_ROOTFS. Returns nil and SNAPSHOT_FIDELITY_UNSPECIFIED
// if the worker does not run that class. A zero Requirement imposes no runtime
// constraint: it returns DefaultRuntime at SNAPSHOT_FIDELITY_MEMORY, or nil
// and SNAPSHOT_FIDELITY_UNSPECIFIED before the worker has registered.
func (r Requirement) BestRuntime(status *ateapi.WorkerStatus) (*ateapi.WorkerSandboxRuntime, ateapi.SnapshotFidelity) {
	if r.snap == nil {
		classes := status.GetSandboxClasses()
		if len(classes) == 0 {
			return nil, ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_UNSPECIFIED
		}
		return classes[0].GetDefaultRuntime(), ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY
	}
	c := classOf(status, r.snap.GetSandboxClass())
	if c == nil {
		return nil, ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_UNSPECIFIED
	}
	def := c.GetDefaultRuntime()
	if r.matchesCompat(def.GetVersion()) {
		return def, ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY
	}
	for _, rt := range c.GetRestorableRuntimes() {
		if r.matchesCompat(rt.GetVersion()) {
			return rt, ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY
		}
	}
	return def, ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS
}

// matchingRuntime returns the runtime from status that can restore the
// snapshot with memory state: DefaultRuntime first, then RestorableRuntimes in
// order. nil if the worker does not run that class or nothing in its entry
// matches. Only for a requirement of something.
func (r Requirement) matchingRuntime(status *ateapi.WorkerStatus) *ateapi.WorkerSandboxRuntime {
	rt, fidelity := r.BestRuntime(status)
	if fidelity != ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY {
		return nil
	}
	return rt
}

// MatchingRuntime returns the runtime from status that can restore the
// snapshot, as a stamp: the snapshot's class with the version of the runtime
// matchingRuntime finds, or nil when it finds none. A requirement of nothing
// returns ColdBootRuntime.
func (r Requirement) MatchingRuntime(status *ateapi.WorkerStatus) *ateapi.ActorSandboxRuntime {
	if r.snap == nil {
		return ColdBootRuntime(status)
	}
	if rt := r.matchingRuntime(status); rt != nil {
		return runtimeOf(r.snap.GetSandboxClass(), rt.GetVersion())
	}
	return nil
}

// WorkerMatches reports whether a worker with status can restore the
// snapshot. A requirement of nothing is met by any worker.
func (r Requirement) WorkerMatches(status *ateapi.WorkerStatus) bool {
	return r.snap == nil || r.matchingRuntime(status) != nil
}

// WorkerRuntimeFor returns the worker's runtime that RuntimeFor stamps, as the
// worker reported it, or nil when the worker has not registered or does not
// run the snapshot's class.
func (r Requirement) WorkerRuntimeFor(status *ateapi.WorkerStatus) *ateapi.WorkerSandboxRuntime {
	rt, _ := r.BestRuntime(status)
	return rt
}

// RuntimeFor returns the runtime a worker with status runs an actor under
// whose snapshot is stamped with the required runtime: the matching runtime
// when it can restore the snapshot, else the ColdBootRuntime the guest boots
// fresh under. This is what an assignment records and what the actor's next
// checkpoint is stamped with.
func (r Requirement) RuntimeFor(status *ateapi.WorkerStatus) *ateapi.ActorSandboxRuntime {
	if rt := r.MatchingRuntime(status); rt != nil {
		return rt
	}
	return ColdBootRuntime(status)
}

// ColdBootRuntime returns the runtime a fresh actor starts under on a worker
// with status: the DefaultRuntime of its class, as a stamp, or nil before the
// worker has registered.
func ColdBootRuntime(status *ateapi.WorkerStatus) *ateapi.ActorSandboxRuntime {
	classes := status.GetSandboxClasses()
	if len(classes) == 0 {
		return nil
	}
	return runtimeOf(classes[0].GetSandboxClass(), classes[0].GetDefaultRuntime().GetVersion())
}

// SandboxClass returns the sandbox class a worker with status registered, or
// "" before it has.
func SandboxClass(status *ateapi.WorkerStatus) string {
	classes := status.GetSandboxClasses()
	if len(classes) == 0 {
		return ""
	}
	return classes[0].GetSandboxClass()
}

// Matches reports whether rt, the runtime an assignment records, can restore
// a snapshot stamped with snap, for one comparison; a caller holding one snap
// against many workers should prepare a Requirement once. A nil snap imposes
// no constraint.
func Matches(rt, snap *ateapi.ActorSandboxRuntime) bool {
	return NewRequirement(snap).Matches(rt)
}

// MatchesCompat reports whether worker can restore a snapshot stamped with
// snap, for one comparison. Unlike Matches, a nil snap is a stamp missing its
// identity and matches nothing.
func MatchesCompat(worker, snap *ateapi.VersionedSandboxCompat) bool {
	return compatRequirement(snap).matchesCompat(worker)
}

// MatchingRuntime is NewRequirement(snap).MatchingRuntime(status).
func MatchingRuntime(status *ateapi.WorkerStatus, snap *ateapi.ActorSandboxRuntime) *ateapi.ActorSandboxRuntime {
	return NewRequirement(snap).MatchingRuntime(status)
}

// WorkerMatches is NewRequirement(snap).WorkerMatches(status).
func WorkerMatches(status *ateapi.WorkerStatus, snap *ateapi.ActorSandboxRuntime) bool {
	return NewRequirement(snap).WorkerMatches(status)
}

// RuntimeFor is NewRequirement(snap).RuntimeFor(status).
func RuntimeFor(status *ateapi.WorkerStatus, snap *ateapi.ActorSandboxRuntime) *ateapi.ActorSandboxRuntime {
	return NewRequirement(snap).RuntimeFor(status)
}
