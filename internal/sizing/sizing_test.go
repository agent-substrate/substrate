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

package sizing

import (
	"math"
	"testing"

	specs "github.com/opencontainers/runtime-spec/specs-go"
	"go.ate.dev/substrate/internal/proto/ateworkerpb"
)

func TestFromLimits(t *testing.T) {
	got := FromLimits(&ateworkerpb.Resources{CpuMillicores: 1500, MemoryBytes: 2147483648})
	if got.MilliCPU != 1500 || got.MemoryBytes != 2147483648 {
		t.Fatalf("FromLimits() = %+v", got)
	}
}

func TestFromLimitsClampsNegative(t *testing.T) {
	got := FromLimits(&ateworkerpb.Resources{CpuMillicores: -5, MemoryBytes: -1})
	if got.MilliCPU != 0 || got.MemoryBytes != 0 {
		t.Fatalf("FromLimits() = %+v, want zero", got)
	}
}

func TestBookedMemoryBytes(t *testing.T) {
	tests := []struct {
		name string
		in   *ateworkerpb.ResourceRequirements
		want int64
	}{
		{name: "nil", want: 0},
		{name: "limits only", in: &ateworkerpb.ResourceRequirements{Limits: &ateworkerpb.Resources{MemoryBytes: 512 << 20}}, want: 512 << 20},
		{name: "zero request falls back to limit", in: &ateworkerpb.ResourceRequirements{Limits: &ateworkerpb.Resources{MemoryBytes: 512 << 20}, Requests: &ateworkerpb.Resources{CpuMillicores: 250}}, want: 512 << 20},
		{name: "positive request wins", in: &ateworkerpb.ResourceRequirements{Limits: &ateworkerpb.Resources{MemoryBytes: 512 << 20}, Requests: &ateworkerpb.Resources{MemoryBytes: 128 << 20}}, want: 128 << 20},
		{name: "negative limit clamped", in: &ateworkerpb.ResourceRequirements{Limits: &ateworkerpb.Resources{MemoryBytes: -1}}, want: 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := BookedMemoryBytes(tc.in); got != tc.want {
				t.Errorf("BookedMemoryBytes() = %d, want %d", got, tc.want)
			}
		})
	}
}

func TestVCPUs(t *testing.T) {
	cases := []struct {
		milli int64
		want  int
	}{
		{0, 0},
		{1, 1},
		{999, 1},
		{1000, 1},
		{1001, 2},
		{2500, 3},
		{4000, 4},
	}
	for _, c := range cases {
		if got := (SandboxSize{MilliCPU: c.milli}).VCPUs(); got != c.want {
			t.Errorf("VCPUs(%d) = %d, want %d", c.milli, got, c.want)
		}
	}
}

func TestFromResources(t *testing.T) {
	tests := []struct {
		name string
		in   *ateworkerpb.ResourceRequirements
		want SandboxSize
	}{
		{name: "nil"},
		{
			name: "limits only defaults request CPU to limit",
			in:   &ateworkerpb.ResourceRequirements{Limits: &ateworkerpb.Resources{CpuMillicores: 2000, MemoryBytes: 1 << 30}},
			want: SandboxSize{MilliCPU: 2000, RequestMilliCPU: 2000, MemoryBytes: 1 << 30},
		},
		{
			name: "explicit CPU request below limit",
			in: &ateworkerpb.ResourceRequirements{
				Limits:   &ateworkerpb.Resources{CpuMillicores: 2000, MemoryBytes: 1 << 30},
				Requests: &ateworkerpb.Resources{CpuMillicores: 250, MemoryBytes: 256 << 20},
			},
			want: SandboxSize{MilliCPU: 2000, RequestMilliCPU: 250, MemoryBytes: 1 << 30},
		},
		{
			name: "zero request CPU falls back to limit",
			in: &ateworkerpb.ResourceRequirements{
				Limits:   &ateworkerpb.Resources{CpuMillicores: 1000, MemoryBytes: 1 << 30},
				Requests: &ateworkerpb.Resources{MemoryBytes: 256 << 20},
			},
			want: SandboxSize{MilliCPU: 1000, RequestMilliCPU: 1000, MemoryBytes: 1 << 30},
		},
		{
			name: "negative values clamped",
			in: &ateworkerpb.ResourceRequirements{
				Limits:   &ateworkerpb.Resources{CpuMillicores: -5, MemoryBytes: -1},
				Requests: &ateworkerpb.Resources{CpuMillicores: -2},
			},
			want: SandboxSize{},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := FromResources(tc.in); got != tc.want {
				t.Errorf("FromResources() = %+v, want %+v", got, tc.want)
			}
		})
	}
}

func TestCPUSharesAndWeight(t *testing.T) {
	cases := []struct {
		milli      int64
		wantShares uint64
		wantWeight int64
	}{
		{-10, 0, 0},
		{0, 0, 0},
		{1, 2, 1},
		{2, 2, 1},
		{100, 102, 4},
		{250, 256, 10},
		{500, 512, 20},
		{1000, 1024, 39},
		{2000, 2048, 79},
		{256000, 262144, 10000},
		{math.MaxInt64, 262144, 10000},
	}
	for _, tc := range cases {
		s := SandboxSize{RequestMilliCPU: tc.milli}
		if got := s.CPUShares(); got != tc.wantShares {
			t.Errorf("CPUShares(%d) = %d, want %d", tc.milli, got, tc.wantShares)
		}
		if got := s.CPUWeight(); got != tc.wantWeight {
			t.Errorf("CPUWeight(%d) = %d, want %d", tc.milli, got, tc.wantWeight)
		}
	}
}

func TestApplyToOCISpec(t *testing.T) {
	spec := &specs.Spec{}
	(SandboxSize{MilliCPU: 2000, RequestMilliCPU: 500, MemoryBytes: 1073741824}).ApplyToOCISpec(spec)

	if spec.Linux == nil || spec.Linux.Resources == nil {
		t.Fatal("resources not set")
	}
	cpu := spec.Linux.Resources.CPU
	if cpu == nil || cpu.Quota == nil || cpu.Period == nil || cpu.Shares == nil {
		t.Fatal("cpu not set")
	}
	if *cpu.Period != cpuQuotaPeriodMicros || *cpu.Quota != 2*cpuQuotaPeriodMicros {
		t.Errorf("cpu = quota %d period %d", *cpu.Quota, *cpu.Period)
	}
	if *cpu.Shares != 512 {
		t.Errorf("cpu shares = %d, want 512", *cpu.Shares)
	}
	mem := spec.Linux.Resources.Memory
	if mem == nil || mem.Limit == nil || *mem.Limit != 1073741824 {
		t.Errorf("memory limit not set correctly: %+v", mem)
	}
}

func TestApplyToOCISpecPreservesExistingAndSkipsUnset(t *testing.T) {
	shares := uint64(1024)
	spec := &specs.Spec{Linux: &specs.Linux{Resources: &specs.LinuxResources{
		CPU: &specs.LinuxCPU{Shares: &shares},
	}}}
	// Only memory set; CPU limit unset must not clobber existing shares and must
	// not add a quota.
	(SandboxSize{MemoryBytes: 512}).ApplyToOCISpec(spec)

	if spec.Linux.Resources.CPU.Shares == nil || *spec.Linux.Resources.CPU.Shares != 1024 {
		t.Error("existing cpu shares clobbered")
	}
	if spec.Linux.Resources.CPU.Quota != nil {
		t.Error("cpu quota set despite unset MilliCPU")
	}
	if spec.Linux.Resources.Memory == nil || *spec.Linux.Resources.Memory.Limit != 512 {
		t.Error("memory limit not applied")
	}
}

func TestApplyToOCISpecNoopWhenEmpty(t *testing.T) {
	spec := &specs.Spec{}
	(SandboxSize{}).ApplyToOCISpec(spec)
	if spec.Linux != nil {
		t.Error("empty SandboxSize mutated spec")
	}
}
