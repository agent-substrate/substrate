#!/usr/bin/env bash

# Copyright 2026 The Agent Substrate Authors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# nydus-snapshotter-probe.sh checks that containerd-nydus-grpc is listening on
# its socket, its published generation matches /tmp/snapshotter.ready, and the
# recorded PID and kernel start time are still alive. Verifying PID + starttime
# rejects stale emptyDir files left behind after SIGKILL/OOM before the new
# container clears them.

set -euo pipefail

readonly nydus_run=/run/containerd-nydus
readonly snapshotter_sock="${nydus_run}/containerd-nydus-grpc.sock"
readonly generation_file="${nydus_run}/generation"
readonly ready_file=/tmp/snapshotter.ready

[[ -s "${ready_file}" ]]
[[ -S "${snapshotter_sock}" ]]
[[ -s "${generation_file}" ]]

read -r ready_gen ready_pid ready_start < "${ready_file}"
[[ -n "${ready_gen}" && "${ready_pid}" =~ ^[0-9]+$ && "${ready_start}" =~ ^[0-9]+$ ]]

live_gen="$(cat "${generation_file}")"
[[ "${ready_gen}" == "${live_gen}" ]]

[[ -r "/proc/${ready_pid}/stat" ]]
read -r proc_state proc_start < <(
  awk '{ sub(/^.*\) /, ""); print $1, $20 }' "/proc/${ready_pid}/stat"
)
[[ "${proc_state}" != "Z" && "${proc_state}" != "X" && "${proc_start}" == "${ready_start}" ]]
