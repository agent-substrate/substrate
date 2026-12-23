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

package kata

import (
	specs "github.com/opencontainers/runtime-spec/specs-go"
	"go.ate.dev/substrate/cmd/ateworker-microvm/internal/third_party/kata/agentpb"
)

// DefaultCPUPeriodUS is the CFS period assumed when a spec carries a quota but
// no period. It matches the kernel default and the period atelet encodes
// against.
const DefaultCPUPeriodUS = 100000

// SpecToAgentPB converts an OCI runtime spec into the kata-agent's protobuf Spec
// (agentpb.Spec) for a CreateContainer ttrpc call. A blind json round-trip does NOT
// work: agentpb's Spec JSON tags are PascalCase (from oci.proto), while OCI
// config.json is lowercase.
//
// Only the fields the kata-agent needs to create + start a container are mapped
// (process, root, mounts, linux namespaces/resources/cgroup/masked+readonly paths).
// The container rootfs is provided out-of-band as storages; the caller sets the
// returned spec's Root.Path to the overlay mount point.
func SpecToAgentPB(s *specs.Spec) *agentpb.Spec {
	if s == nil {
		return nil
	}
	out := &agentpb.Spec{
		Version:     s.Version,
		Hostname:    s.Hostname,
		Annotations: s.Annotations,
	}

	if s.Process != nil {
		p := &agentpb.Process{
			Args:            s.Process.Args,
			Env:             s.Process.Env,
			Cwd:             s.Process.Cwd,
			NoNewPrivileges: s.Process.NoNewPrivileges,
			User: &agentpb.User{
				UID:            s.Process.User.UID,
				GID:            s.Process.User.GID,
				AdditionalGids: s.Process.User.AdditionalGids,
				Username:       s.Process.User.Username,
			},
		}
		if c := s.Process.Capabilities; c != nil {
			p.Capabilities = &agentpb.LinuxCapabilities{
				Bounding:    c.Bounding,
				Effective:   c.Effective,
				Inheritable: c.Inheritable,
				Permitted:   c.Permitted,
				Ambient:     c.Ambient,
			}
		}
		for _, rl := range s.Process.Rlimits {
			p.Rlimits = append(p.Rlimits, &agentpb.POSIXRlimit{
				Type: rl.Type, Hard: rl.Hard, Soft: rl.Soft,
			})
		}
		out.Process = p
	}

	if s.Root != nil {
		out.Root = &agentpb.Root{Path: s.Root.Path, Readonly: s.Root.Readonly}
	}

	for _, m := range s.Mounts {
		out.Mounts = append(out.Mounts, &agentpb.Mount{
			Destination: m.Destination,
			Source:      m.Source,
			Type:        m.Type,
			Options:     m.Options,
		})
	}

	if s.Linux != nil {
		l := &agentpb.Linux{
			CgroupsPath:   s.Linux.CgroupsPath,
			MaskedPaths:   s.Linux.MaskedPaths,
			ReadonlyPaths: s.Linux.ReadonlyPaths,
			Sysctl:        s.Linux.Sysctl,
		}
		// TODO: forward the remaining OCI security knobs the kata-agent supports
		// for parity with the OCI spec — Linux.Seccomp here, and
		// Process.ApparmorProfile / Process.SelinuxLabel above. The MVP runs the
		// actor with kata's defaults for these.
		for _, ns := range s.Linux.Namespaces {
			// Mirror the kata shim (kata_agent.go constrainGRPCSpec): the
			// network/cgroup/time namespaces are handled on the host / unsupported
			// in the guest agent, so DROP them (dropping the network ns makes the
			// container share the guest sandbox network = eth0/actor IP). The pid
			// namespace is added by the guest agent in CreateContainer, so it is
			// dropped too. Every
			// other namespace's host Path MUST be emptied, else the agent tries to
			// join a host namespace path inside the guest and fails ENOENT.
			switch ns.Type {
			case specs.NetworkNamespace, specs.CgroupNamespace, specs.TimeNamespace, specs.PIDNamespace:
				continue
			}
			l.Namespaces = append(l.Namespaces, &agentpb.LinuxNamespace{Type: string(ns.Type)})
		}
		if r := s.Linux.Resources; r != nil {
			res := &agentpb.LinuxResources{}
			for _, d := range r.Devices {
				dc := &agentpb.LinuxDeviceCgroup{Allow: d.Allow, Type: d.Type, Access: d.Access}
				if d.Major != nil {
					dc.Major = *d.Major
				}
				if d.Minor != nil {
					dc.Minor = *d.Minor
				}
				res.Devices = append(res.Devices, dc)
			}
			// The agent applies cgroup limits from this spec, so anything not
			// carried here is silently unenforced in the guest.
			if r.Memory != nil && r.Memory.Limit != nil {
				res.Memory = &agentpb.LinuxMemory{Limit: *r.Memory.Limit}
			}
			if r.CPU != nil {
				cpu := &agentpb.LinuxCPU{}
				if r.CPU.Shares != nil {
					cpu.Shares = *r.CPU.Shares
				}
				// A non-positive quota means "unlimited" in the OCI spec, so it is
				// left unset rather than sent as a literal zero, which the guest
				// would apply as no CPU at all. cpuLimitMillis reads it the same way.
				if r.CPU.Quota != nil && *r.CPU.Quota > 0 {
					cpu.Quota = *r.CPU.Quota
					// period is optional in OCI but not on the wire, where it is a
					// plain uint64 and an unset one is indistinguishable from zero.
					// A quota against a zero period is an unsatisfiable cgroup write,
					// so fall back to the CFS default the quota is expressed against.
					cpu.Period = DefaultCPUPeriodUS
				}
				if r.CPU.Period != nil && *r.CPU.Period > 0 {
					cpu.Period = *r.CPU.Period
				}
				res.CPU = cpu
			}
			l.Resources = res
		}
		out.Linux = l
	}

	return out
}
