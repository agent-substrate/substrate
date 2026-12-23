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

package hardware

import (
	"runtime"
	"testing"

	"go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/protobuf/proto"
)

func TestProbeHost(t *testing.T) {
	compat := ProbeHost()
	if got := compat.GetSchemaVersion(); got != SchemaVersionV1 {
		t.Errorf("ProbeHost() schema_version = %q, want %q", got, SchemaVersionV1)
	}
	attrs := compat.GetAttributes()
	if len(attrs) != 1 || attrs[0].GetKey() != AttrArchitecture || attrs[0].GetValue() != runtime.GOARCH {
		t.Errorf("ProbeHost() attributes = %v, want [{%s: %s}]", attrs, AttrArchitecture, runtime.GOARCH)
	}
}

func TestMatches(t *testing.T) {
	runtimeWith := func(class, ver string, attrs ...*ateapi.AttributeEntry) *ateapi.ActorSandboxRuntime {
		return &ateapi.ActorSandboxRuntime{
			SandboxClass: class,
			Version: &ateapi.VersionedSandboxCompat{
				SchemaVersion: ver,
				Attributes:    attrs,
			},
		}
	}
	amd64GVisor := runtimeWith("gvisor", "v1",
		&ateapi.AttributeEntry{Key: AttrArchitecture, Value: "amd64"},
		&ateapi.AttributeEntry{Key: AttrCPUFeatures, Value: "7"},
	)
	amd64GVisorReordered := runtimeWith("gvisor", "v1",
		&ateapi.AttributeEntry{Key: AttrCPUFeatures, Value: "7"},
		&ateapi.AttributeEntry{Key: AttrArchitecture, Value: "amd64"},
	)
	arm64GVisor := runtimeWith("gvisor", "v1",
		&ateapi.AttributeEntry{Key: AttrArchitecture, Value: "arm64"},
		&ateapi.AttributeEntry{Key: AttrCPUFeatures, Value: "7"},
	)
	amd64MicroVM := runtimeWith("microvm", "v1",
		&ateapi.AttributeEntry{Key: AttrArchitecture, Value: "amd64"},
		&ateapi.AttributeEntry{Key: AttrCPUFeatures, Value: "7"},
	)
	amd64GVisorV2 := runtimeWith("gvisor", "v2",
		&ateapi.AttributeEntry{Key: AttrArchitecture, Value: "amd64"},
		&ateapi.AttributeEntry{Key: AttrCPUFeatures, Value: "7"},
	)
	amd64GVisorExtraAttr := runtimeWith("gvisor", "v1",
		&ateapi.AttributeEntry{Key: AttrArchitecture, Value: "amd64"},
		&ateapi.AttributeEntry{Key: AttrCPUFeatures, Value: "7"},
		&ateapi.AttributeEntry{Key: AttrSandboxBundleHash, Value: "sha256:abc"},
	)

	tests := []struct {
		name   string
		worker *ateapi.ActorSandboxRuntime
		snap   *ateapi.ActorSandboxRuntime
		want   bool
	}{
		{"nil snapshot imposes no constraint", amd64GVisor, nil, true},
		{"exact match", amd64GVisor, amd64GVisor, true},
		{"attribute order ignored", amd64GVisor, amd64GVisorReordered, true},
		{"different attribute value fails", arm64GVisor, amd64GVisor, false},
		{"different sandbox class fails", amd64MicroVM, amd64GVisor, false},
		{"different schema version fails", amd64GVisorV2, amd64GVisor, false},
		{"attribute only the worker has is ignored", amd64GVisorExtraAttr, amd64GVisor, true},
		{"attribute missing on worker fails", amd64GVisor, amd64GVisorExtraAttr, false},
		{"nil worker fails when snapshot is stamped", nil, amd64GVisor, false},
		{"nil version fails", &ateapi.ActorSandboxRuntime{SandboxClass: "gvisor"}, amd64GVisor, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := Matches(tc.worker, tc.snap); got != tc.want {
				t.Errorf("Matches() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestMatchesCompat(t *testing.T) {
	compat := func(ver string, attrs ...*ateapi.AttributeEntry) *ateapi.VersionedSandboxCompat {
		return &ateapi.VersionedSandboxCompat{SchemaVersion: ver, Attributes: attrs}
	}
	amd64 := &ateapi.AttributeEntry{Key: AttrArchitecture, Value: "amd64"}
	arm64 := &ateapi.AttributeEntry{Key: AttrArchitecture, Value: "arm64"}
	hash := &ateapi.AttributeEntry{Key: AttrSandboxBundleHash, Value: "sha256:abc"}
	cpuBits := func(val string) *ateapi.AttributeEntry {
		return &ateapi.AttributeEntry{Key: AttrCPUFeatures, Value: val}
	}

	// Build >64-bit masks so the subset check spans mask words, from gVisor's
	// blocks: 0 is CPUID.1:ECX (pni bit 0), 1 CPUID.1:EDX (sse2 bit 26), 2
	// CPUID.7:EBX (avx2 bit 5), 8 CPUID.7.1:EAX (avx_vnni bit 4, avx512_bf16
	// bit 5).
	mask := func(blocks string) string {
		t.Helper()
		m, err := EncodeCPUFeatureMask(blocks)
		if err != nil {
			t.Fatal(err)
		}
		return m
	}
	const blocks3to7 = ",0x00000000,0x00000000,0x00000000,0x00000000,0x00000000"
	highSnap := mask("0x00000001,0x00000000,0x00000020" + blocks3to7 + ",0x00000020")             // pni, avx2, avx512_bf16
	highWorkerSuperset := mask("0x00000001,0x04000000,0x00000020" + blocks3to7 + ",0x00000030")   // and sse2, avx_vnni
	highWorkerMissingOne := mask("0x00000001,0x04000000,0x00000020" + blocks3to7 + ",0x00000010") // without avx512_bf16

	tests := []struct {
		name         string
		worker, snap *ateapi.VersionedSandboxCompat
		want         bool
	}{
		{"equal", compat("v1", amd64), compat("v1", amd64), true},
		{"key only the worker has is ignored", compat("v1", amd64, cpuBits("7")), compat("v1", amd64), true},
		{"key only the snapshot has fails", compat("v1", amd64), compat("v1", amd64, cpuBits("7")), false},
		{"key only the snapshot has fails even at equal count", compat("v1", amd64, cpuBits("7")), compat("v1", amd64, hash), false},
		{"value differs", compat("v1", arm64), compat("v1", amd64), false},
		{"cpu_features exact match", compat("v1", amd64, cpuBits(highSnap)), compat("v1", amd64, cpuBits(highSnap)), true},
		{"cpu_features worker is superset of snapshot", compat("v1", amd64, cpuBits(highWorkerSuperset)), compat("v1", amd64, cpuBits(highSnap)), true},
		{"cpu_features worker missing a snapshot feature bit", compat("v1", amd64, cpuBits(highWorkerMissingOne)), compat("v1", amd64, cpuBits(highSnap)), false},
		{"cpu_features empty snapshot set matches any worker", compat("v1", amd64, cpuBits("7")), compat("v1", amd64, cpuBits("0")), true},
		{"cpu_features empty worker set matches nothing", compat("v1", amd64, cpuBits("0")), compat("v1", amd64, cpuBits("7")), false},
		{"cpu_features invalid worker bitmask fails", compat("v1", amd64, cpuBits("not-a-number")), compat("v1", amd64, cpuBits("7")), false},
		{"cpu_features invalid snapshot bitmask fails", compat("v1", amd64, cpuBits("7")), compat("v1", amd64, cpuBits("-1")), false},
		{"cpu_features non-canonical bitmask fails", compat("v1", amd64, cpuBits("07")), compat("v1", amd64, cpuBits("7")), false},
		{"cpu_features uppercase hex fails", compat("v1", amd64, cpuBits("1F")), compat("v1", amd64, cpuBits("7")), false},
		{"schema version differs", compat("v2", amd64), compat("v1", amd64), false},
		{"KVM memory on an MSHV worker", compat(SchemaVersionMSHV, amd64), compat(SchemaVersionV1, amd64), false},
		{"MSHV memory on a KVM worker", compat(SchemaVersionV1, amd64), compat(SchemaVersionMSHV, amd64), false},
		{"MSHV memory on an MSHV worker", compat(SchemaVersionMSHV, amd64), compat(SchemaVersionMSHV, amd64), true},
		{"both schema versions empty", compat("", amd64), compat("", amd64), false},
		{"no attributes on either", compat("v1"), compat("v1"), true},
		// Unlike Matches, a nil snapshot identity here is a stamped snapshot
		// missing its identity, not the absence of a constraint.
		{"nil snapshot identity", compat("v1", amd64), nil, false},
		{"nil worker identity", nil, compat("v1", amd64), false},
		{"both nil", nil, nil, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := MatchesCompat(tc.worker, tc.snap); got != tc.want {
				t.Errorf("MatchesCompat() = %v, want %v", got, tc.want)
			}
		})
	}
}

// A Requirement is prepared once and asked of many workers, so what it keeps
// of the snapshot must hold across comparisons, and the zero value must
// require nothing.
func TestRequirement(t *testing.T) {
	rt := func(cpu string) *ateapi.ActorSandboxRuntime {
		return &ateapi.ActorSandboxRuntime{
			SandboxClass: "gvisor",
			Version: &ateapi.VersionedSandboxCompat{
				SchemaVersion: SchemaVersionV1,
				Attributes: []*ateapi.AttributeEntry{
					{Key: AttrArchitecture, Value: "amd64"},
					{Key: AttrCPUFeatures, Value: cpu},
				},
			},
		}
	}
	snap := rt("7")
	req := NewRequirement(snap)
	if req.Runtime() != snap {
		t.Errorf("Runtime() = %v, want the prepared runtime", req.Runtime())
	}
	for _, tc := range []struct {
		name   string
		worker *ateapi.ActorSandboxRuntime
		want   bool
	}{
		{"worker superset", rt("f"), true},
		{"worker missing a bit", rt("3"), false},
		{"worker mask invalid", rt("zz"), false},
		{"worker superset after misses", rt("7"), true},
	} {
		if got := req.Matches(tc.worker); got != tc.want {
			t.Errorf("%s: Matches() = %v, want %v", tc.name, got, tc.want)
		}
	}
	status := &ateapi.WorkerStatus{SandboxClasses: []*ateapi.WorkerSandboxClass{{
		SandboxClass:       "gvisor",
		DefaultRuntime:     &ateapi.WorkerSandboxRuntime{Version: rt("3").GetVersion()},
		RestorableRuntimes: []*ateapi.WorkerSandboxRuntime{{Version: rt("f").GetVersion()}},
	}}}
	if got := req.MatchingRuntime(status); !proto.Equal(got, rt("f")) {
		t.Errorf("MatchingRuntime() = %v, want the restorable superset", got)
	}

	// A snapshot mask that does not parse is remembered as matching nothing.
	if NewRequirement(rt("zz")).Matches(rt("f")) {
		t.Error("Matches() with an invalid snapshot mask = true, want false")
	}

	var none Requirement
	if none.Runtime() != nil || !none.Matches(nil) || !none.WorkerMatches(nil) {
		t.Error("the zero Requirement must require nothing")
	}
	if got := none.RuntimeFor(status); !proto.Equal(got, rt("3")) {
		t.Errorf("zero Requirement RuntimeFor() = %v, want the default", got)
	}
}

func TestMatchingRuntimeAndWorkerMatches(t *testing.T) {
	compat := func(arch, hash string) *ateapi.VersionedSandboxCompat {
		attrs := []*ateapi.AttributeEntry{{Key: AttrArchitecture, Value: arch}}
		if hash != "" {
			attrs = append(attrs, &ateapi.AttributeEntry{Key: AttrSandboxBundleHash, Value: hash})
		}
		return &ateapi.VersionedSandboxCompat{SchemaVersion: SchemaVersionV1, Attributes: attrs}
	}
	rt := func(class string, c *ateapi.VersionedSandboxCompat) *ateapi.ActorSandboxRuntime {
		return &ateapi.ActorSandboxRuntime{SandboxClass: class, Version: c}
	}

	defCompat := compat("amd64", "v2-hash")
	restorable1 := compat("amd64", "v1-hash")
	restorable2 := compat("amd64", "v0-hash")
	defRT := rt("gvisor", defCompat)
	unmatchedRT := rt("gvisor", compat("arm64", "v2-hash"))

	status := &ateapi.WorkerStatus{SandboxClasses: []*ateapi.WorkerSandboxClass{{
		SandboxClass:       "gvisor",
		DefaultRuntime:     &ateapi.WorkerSandboxRuntime{Version: defCompat},
		RestorableRuntimes: []*ateapi.WorkerSandboxRuntime{{Version: restorable1}, {Version: restorable2}},
	}}}

	t.Run("nil snap matches any worker status and returns the default", func(t *testing.T) {
		if !WorkerMatches(nil, nil) {
			t.Errorf("WorkerMatches(nil, nil) = false, want true")
		}
		if !WorkerMatches(&ateapi.WorkerStatus{}, nil) {
			t.Errorf("WorkerMatches(empty, nil) = false, want true")
		}
		if got := MatchingRuntime(status, nil); !proto.Equal(got, defRT) {
			t.Errorf("MatchingRuntime(status, nil) = %v, want %v", got, defRT)
		}
	})

	t.Run("matches DefaultRuntime", func(t *testing.T) {
		if !WorkerMatches(status, defRT) {
			t.Errorf("WorkerMatches(status, defRT) = false, want true")
		}
		if got := MatchingRuntime(status, defRT); !proto.Equal(got, defRT) {
			t.Errorf("MatchingRuntime(status, defRT) = %v, want defRT", got)
		}
	})

	t.Run("matches RestorableRuntimes entry", func(t *testing.T) {
		want := rt("gvisor", restorable2)
		if !WorkerMatches(status, want) {
			t.Errorf("WorkerMatches(status, restorable2) = false, want true")
		}
		if got := MatchingRuntime(status, want); !proto.Equal(got, want) {
			t.Errorf("MatchingRuntime(status, restorable2) = %v, want %v", got, want)
		}
	})

	t.Run("returns nil and false when neither DefaultRuntime nor RestorableRuntimes match", func(t *testing.T) {
		if WorkerMatches(status, unmatchedRT) {
			t.Errorf("WorkerMatches(status, unmatchedRT) = true, want false")
		}
		if got := MatchingRuntime(status, unmatchedRT); got != nil {
			t.Errorf("MatchingRuntime(status, unmatchedRT) = %v, want nil", got)
		}
		if WorkerMatches(nil, defRT) {
			t.Errorf("WorkerMatches(nil, defRT) = true, want false")
		}
	})

	t.Run("a class the worker does not run matches nothing, whatever its compat", func(t *testing.T) {
		snap := rt("microvm", defCompat)
		if WorkerMatches(status, snap) {
			t.Errorf("WorkerMatches(status, microvm snap) = true, want false")
		}
		if got := MatchingRuntime(status, snap); got != nil {
			t.Errorf("MatchingRuntime(status, microvm snap) = %v, want nil", got)
		}
	})

	t.Run("RuntimeFor is the match, else the default a cold boot runs on", func(t *testing.T) {
		if got, want := RuntimeFor(status, rt("gvisor", restorable2)), rt("gvisor", restorable2); !proto.Equal(got, want) {
			t.Errorf("RuntimeFor(status, restorable2) = %v, want %v", got, want)
		}
		if got := RuntimeFor(status, unmatchedRT); !proto.Equal(got, defRT) {
			t.Errorf("RuntimeFor(status, unmatchedRT) = %v, want %v", got, defRT)
		}
		if got := RuntimeFor(status, nil); !proto.Equal(got, defRT) {
			t.Errorf("RuntimeFor(status, nil) = %v, want %v", got, defRT)
		}
		// A worker that reported no classes runs the actor under none.
		if got := RuntimeFor(&ateapi.WorkerStatus{}, unmatchedRT); got != nil {
			t.Errorf("RuntimeFor(empty, unmatchedRT) = %v, want nil", got)
		}
	})

	t.Run("ColdBootRuntime before registration", func(t *testing.T) {
		if got := ColdBootRuntime(&ateapi.WorkerStatus{}); got != nil {
			t.Errorf("ColdBootRuntime(empty) = %v, want nil", got)
		}
		if got := ColdBootRuntime(nil); got != nil {
			t.Errorf("ColdBootRuntime(nil) = %v, want nil", got)
		}
		if got := ColdBootRuntime(status); !proto.Equal(got, defRT) {
			t.Errorf("ColdBootRuntime(status) = %v, want %v", got, defRT)
		}
	})
}

func TestWorkerRuntimeFor(t *testing.T) {
	compat := func(hash string) *ateapi.VersionedSandboxCompat {
		return &ateapi.VersionedSandboxCompat{SchemaVersion: SchemaVersionV1, Attributes: []*ateapi.AttributeEntry{
			{Key: AttrArchitecture, Value: "amd64"},
			{Key: AttrSandboxBundleHash, Value: hash},
		}}
	}
	def := &ateapi.WorkerSandboxRuntime{Version: compat("new"), ActorOverhead: &ateapi.RuntimeOverhead{MemoryBytes: 4 << 20}}
	old := &ateapi.WorkerSandboxRuntime{Version: compat("old"), ActorOverhead: &ateapi.RuntimeOverhead{MemoryBytes: 16 << 20}}
	status := &ateapi.WorkerStatus{SandboxClasses: []*ateapi.WorkerSandboxClass{{
		SandboxClass:       "microvm",
		DefaultRuntime:     def,
		RestorableRuntimes: []*ateapi.WorkerSandboxRuntime{old},
	}}}
	stamp := func(c *ateapi.VersionedSandboxCompat) *ateapi.ActorSandboxRuntime {
		return &ateapi.ActorSandboxRuntime{SandboxClass: "microvm", Version: c}
	}
	for _, tc := range []struct {
		name string
		snap *ateapi.ActorSandboxRuntime
		want *ateapi.WorkerSandboxRuntime
	}{
		{name: "cold boot runs the default", want: def},
		{name: "a restore runs the matching runtime", snap: stamp(compat("old")), want: old},
		{name: "a snapshot nothing restores cold boots on the default", snap: stamp(compat("gone")), want: def},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := NewRequirement(tc.snap)
			got := r.WorkerRuntimeFor(status)
			if got != tc.want {
				t.Errorf("WorkerRuntimeFor() = %v, want %v", got, tc.want)
			}
			// it is the runtime RuntimeFor stamps
			if stamped := r.RuntimeFor(status); !proto.Equal(stamped.GetVersion(), got.GetVersion()) {
				t.Errorf("RuntimeFor() = %v, which is not WorkerRuntimeFor()'s %v", stamped, got)
			}
		})
	}
	if got := NewRequirement(nil).WorkerRuntimeFor(&ateapi.WorkerStatus{}); got != nil {
		t.Errorf("WorkerRuntimeFor() before registration = %v, want nil", got)
	}
}

func TestBestRuntime(t *testing.T) {
	compat := func(hash string) *ateapi.VersionedSandboxCompat {
		return &ateapi.VersionedSandboxCompat{SchemaVersion: SchemaVersionV1, Attributes: []*ateapi.AttributeEntry{
			{Key: AttrArchitecture, Value: "amd64"},
			{Key: AttrSandboxBundleHash, Value: hash},
		}}
	}
	def := &ateapi.WorkerSandboxRuntime{Version: compat("v2"), ActorOverhead: &ateapi.RuntimeOverhead{MemoryBytes: 4 << 20}}
	restorable1 := &ateapi.WorkerSandboxRuntime{Version: compat("v1"), ActorOverhead: &ateapi.RuntimeOverhead{MemoryBytes: 8 << 20}}
	restorable0 := &ateapi.WorkerSandboxRuntime{Version: compat("v0"), ActorOverhead: &ateapi.RuntimeOverhead{MemoryBytes: 16 << 20}}
	status := &ateapi.WorkerStatus{SandboxClasses: []*ateapi.WorkerSandboxClass{{
		SandboxClass:       "microvm",
		DefaultRuntime:     def,
		RestorableRuntimes: []*ateapi.WorkerSandboxRuntime{restorable1, restorable0},
	}}}
	stamp := func(class string, c *ateapi.VersionedSandboxCompat) *ateapi.ActorSandboxRuntime {
		return &ateapi.ActorSandboxRuntime{SandboxClass: class, Version: c}
	}
	// An MSHV worker serving the same bundle as status.
	mshvDef := &ateapi.WorkerSandboxRuntime{Version: compat("v2")}
	mshvDef.Version.SchemaVersion = SchemaVersionMSHV
	mshvStatus := &ateapi.WorkerStatus{SandboxClasses: []*ateapi.WorkerSandboxClass{{
		SandboxClass:   "microvm",
		DefaultRuntime: mshvDef,
	}}}
	mshvStamp := compat("v2")
	mshvStamp.SchemaVersion = SchemaVersionMSHV

	for _, tc := range []struct {
		name         string
		status       *ateapi.WorkerStatus
		snap         *ateapi.ActorSandboxRuntime
		wantRuntime  *ateapi.WorkerSandboxRuntime
		wantFidelity ateapi.SnapshotFidelity
	}{
		{
			name:         "zero requirement returns DefaultRuntime at MEMORY",
			status:       status,
			snap:         nil,
			wantRuntime:  def,
			wantFidelity: ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY,
		},
		{
			name:         "zero requirement before registration returns nil and UNSPECIFIED",
			status:       &ateapi.WorkerStatus{},
			snap:         nil,
			wantRuntime:  nil,
			wantFidelity: ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_UNSPECIFIED,
		},
		{
			name:         "matches DefaultRuntime at MEMORY",
			status:       status,
			snap:         stamp("microvm", compat("v2")),
			wantRuntime:  def,
			wantFidelity: ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY,
		},
		{
			name:         "matches RestorableRuntime at MEMORY over DefaultRuntime fallback",
			status:       status,
			snap:         stamp("microvm", compat("v0")),
			wantRuntime:  restorable0,
			wantFidelity: ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY,
		},
		{
			name:         "mismatched runtime of same class falls back to DefaultRuntime at ROOTFS",
			status:       status,
			snap:         stamp("microvm", compat("gone")),
			wantRuntime:  def,
			wantFidelity: ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS,
		},
		{
			name:         "KVM snapshot on an MSHV worker falls back to ROOTFS",
			status:       mshvStatus,
			snap:         stamp("microvm", compat("v2")),
			wantRuntime:  mshvDef,
			wantFidelity: ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS,
		},
		{
			name:         "MSHV snapshot on a KVM worker falls back to ROOTFS",
			status:       status,
			snap:         stamp("microvm", mshvStamp),
			wantRuntime:  def,
			wantFidelity: ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS,
		},
		{
			name:         "MSHV snapshot on an MSHV worker matches at MEMORY",
			status:       mshvStatus,
			snap:         stamp("microvm", mshvStamp),
			wantRuntime:  mshvDef,
			wantFidelity: ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY,
		},
		{
			name:         "different sandbox class returns nil and UNSPECIFIED",
			status:       status,
			snap:         stamp("gvisor", compat("v2")),
			wantRuntime:  nil,
			wantFidelity: ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_UNSPECIFIED,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gotRT, gotFidelity := NewRequirement(tc.snap).BestRuntime(tc.status)
			if gotRT != tc.wantRuntime || gotFidelity != tc.wantFidelity {
				t.Errorf("BestRuntime() = (%v, %v), want (%v, %v)", gotRT, gotFidelity, tc.wantRuntime, tc.wantFidelity)
			}
		})
	}
}
