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
	"strings"
)

// BaseKernelParams is the guest kernel command line parameters ateworker boots with
const BaseKernelParams = "cgroup_no_v1=all systemd.unified_cgroup_hierarchy=1"

// WithAgentWarnLog makes the guest agent log at warning level. At its default
// level, INFO, the agent writes each container's spec to the guest console,
// with the env values. It replaces a level that the parameters already have.
func WithAgentWarnLog(kernelParams string) string {
	return setKernelParam(kernelParams, "agent.log", "warn")
}

// WithAgentDebug enables guest agent debug logging and the debug console on
// vsock 1026. It replaces a level that the parameters already have.
func WithAgentDebug(kernelParams string) string {
	kernelParams = setKernelParam(kernelParams, "agent.log", "debug")
	return appendKernelParams(kernelParams, "agent.debug_console", "agent.debug_console agent.debug_console_vport=1026")
}

// setKernelParam sets key=value in a kernel_params string of words separated
// by spaces. A value that key already has is replaced in its place.
func setKernelParam(kernelParams, key, value string) string {
	set := key + "=" + value
	words := strings.Fields(kernelParams)
	out := words[:0]
	found := false
	for _, w := range words {
		if !strings.HasPrefix(w, key+"=") {
			out = append(out, w)
			continue
		}
		if !found {
			out = append(out, set)
			found = true
		}
	}
	if !found {
		out = append(out, set)
	}
	return strings.Join(out, " ")
}

// appendKernelParams appends add to a kernel_params string unless marker is
// already present (so repeated calls are no-ops).
func appendKernelParams(kernelParams, marker, add string) string {
	if strings.Contains(kernelParams, marker) {
		return kernelParams
	}
	if kernelParams == "" {
		return add
	}
	return kernelParams + " " + add
}
