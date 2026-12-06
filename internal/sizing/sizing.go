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

// Package sizing right-sizes a sandbox to the actor's declared resource limits.
// The actor's limits arrive over the worker RPCs (RunWorkload / RestoreWorkload)
// as a SandboxSize. ateworker-gvisor calls ApplyToOCISpec to write them into the
// sandbox container's OCI spec, which runsc then applies to the host cgroup
// leaf. ateworker-microvm does not call ApplyToOCISpec: it uses SandboxSize only to
// size the VM itself (VCPUs, and MemoryBytes via resolveGuestMemMiB). A
// micro-VM container's own cgroup limit comes instead from that container's
// declared `spec.containers[].resources`, written into its OCI spec by atelet.
package sizing

import (
	specs "github.com/opencontainers/runtime-spec/specs-go"
	"go.ate.dev/substrate/internal/proto/ateworkerpb"
)

const (
	// cpuQuotaPeriodMicros is the cgroup v2 cpu.max period (100ms, the kernel
	// default) against which the CPU quota is expressed.
	cpuQuotaPeriodMicros = 100000

	// OCI CPU.Shares constants (cgroup v1 cpu.shares, converted to cgroup v2
	// cpu.weight by runsc and by CPUWeight below), matching Kubernetes.
	cpuSharesPerCore = 1024
	minCPUShares     = 2
	maxCPUShares     = 262144

	// cgroup v2 cpu.weight bounds.
	minCPUWeight = 1
	maxCPUWeight = 10000
)

// SandboxSize is the sandbox's target size, derived from the actor's declared
// resource requirements. A zero field means "unset".
type SandboxSize struct {
	// MilliCPU is the CPU limit in millicores (1000 = one core), or 0 if unset.
	MilliCPU int64
	// RequestMilliCPU is the CPU request in millicores (1000 = one core),
	// mapped to OCI CPU.Shares / cgroup v2 cpu.weight, or 0 if unset.
	RequestMilliCPU int64
	// MemoryBytes is the memory limit in bytes, or 0 if unset.
	MemoryBytes int64
}

// FromLimits builds a SandboxSize from an actor's declared limits as carried
// on the worker RPCs. Negative values are clamped to zero ("unset").
func FromLimits(l *ateworkerpb.Resources) SandboxSize {
	return SandboxSize{MilliCPU: max(l.GetCpuMillicores(), 0), MemoryBytes: max(l.GetMemoryBytes(), 0)}
}

// FromResources builds a SandboxSize from an actor's declared resource
// requirements as carried on the worker RPCs. It is runtime-agnostic; both
// ateworker-gvisor and ateworker-microvm call it. RequestMilliCPU defaults to
// the CPU limit when unset, matching how scheduling books CPU. Negative values
// are clamped to zero ("unset").
func FromResources(r *ateworkerpb.ResourceRequirements) SandboxSize {
	s := FromLimits(r.GetLimits())
	if reqCPU := r.GetRequests().GetCpuMillicores(); reqCPU > 0 {
		s.RequestMilliCPU = reqCPU
	} else {
		s.RequestMilliCPU = s.MilliCPU
	}
	return s
}

// BookedMemoryBytes returns the memory an actor books on the worker before
// runtime overhead: its memory request when positive, otherwise its memory
// limit. Negative values are clamped to zero.
func BookedMemoryBytes(r *ateworkerpb.ResourceRequirements) int64 {
	if mem := r.GetRequests().GetMemoryBytes(); mem > 0 {
		return mem
	}
	return max(r.GetLimits().GetMemoryBytes(), 0)
}

// CPUShares converts RequestMilliCPU to OCI CPU.Shares using the standard
// Kubernetes conversion (max(2, millicores * 1024 / 1000), capped at 262144).
// Returns 0 when RequestMilliCPU is unset.
func (s SandboxSize) CPUShares() uint64 {
	if s.RequestMilliCPU <= 0 {
		return 0
	}
	if s.RequestMilliCPU >= maxCPUShares*1000/cpuSharesPerCore {
		return maxCPUShares
	}
	return max(uint64(s.RequestMilliCPU)*cpuSharesPerCore/1000, minCPUShares)
}

// CPUWeight converts RequestMilliCPU to cgroup v2 cpu.weight [1, 10000] via
// CPUShares using the standard OCI/runc linear mapping:
// clamp(1 + ((shares - 2) * 9999) / 262142, 1, 10000).
// Returns 0 when RequestMilliCPU is unset.
func (s SandboxSize) CPUWeight() int64 {
	shares := s.CPUShares()
	if shares == 0 {
		return 0
	}
	weight := 1 + ((shares-minCPUShares)*(maxCPUWeight-minCPUWeight))/(maxCPUShares-minCPUShares)
	return int64(min(max(weight, minCPUWeight), maxCPUWeight))
}

// VCPUs converts the CPU limit to a whole vCPU count for the micro-VM, rounding
// up so a fractional limit still yields a usable core (minimum 1 when a limit is
// set). Returns 0 when the CPU limit is unset, letting the caller keep its
// default.
func (s SandboxSize) VCPUs() int {
	if s.MilliCPU <= 0 {
		return 0
	}
	v := (s.MilliCPU + 999) / 1000
	if v < 1 {
		v = 1
	}
	return int(v)
}

// ApplyToOCISpec writes the pod's CPU/memory limits and CPU shares into the
// container OCI spec's linux.resources so the sandbox cgroup is created with
// the right values. This is the gVisor sandbox-cgroup path: only
// ateworker-gvisor calls it, so runsc applies the result to the host cgroup
// leaf. Fields that are unset in SandboxSize are left untouched, preserving any
// existing values on the spec.
func (s SandboxSize) ApplyToOCISpec(spec *specs.Spec) {
	if s.MilliCPU <= 0 && s.RequestMilliCPU <= 0 && s.MemoryBytes <= 0 {
		return
	}
	if spec.Linux == nil {
		spec.Linux = &specs.Linux{}
	}
	if spec.Linux.Resources == nil {
		spec.Linux.Resources = &specs.LinuxResources{}
	}
	if s.MilliCPU > 0 || s.RequestMilliCPU > 0 {
		if spec.Linux.Resources.CPU == nil {
			spec.Linux.Resources.CPU = &specs.LinuxCPU{}
		}
		if s.MilliCPU > 0 {
			period := uint64(cpuQuotaPeriodMicros)
			quota := s.MilliCPU * cpuQuotaPeriodMicros / 1000
			spec.Linux.Resources.CPU.Period = &period
			spec.Linux.Resources.CPU.Quota = &quota
		}
		if shares := s.CPUShares(); shares > 0 {
			spec.Linux.Resources.CPU.Shares = &shares
		}
	}
	if s.MemoryBytes > 0 {
		if spec.Linux.Resources.Memory == nil {
			spec.Linux.Resources.Memory = &specs.LinuxMemory{}
		}
		limit := s.MemoryBytes
		spec.Linux.Resources.Memory.Limit = &limit
	}
}
