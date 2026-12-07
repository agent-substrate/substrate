#!/usr/bin/env bash

# Copyright 2026 The Agent Substrate Authors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Lint the charts and run their unit tests.
set -o errexit -o nounset -o pipefail

ROOT="$(git rev-parse --show-toplevel)"
cd "${ROOT}"

# atenetDataPlane is required in the substrate-dataplane chart, and
# ateApi.snapshotLocation in the substrate chart. The other charts ignore them.
hack/run-tool.sh helm lint --set atenetDataPlane=envoy \
  --set ateApi.snapshotLocation=gs://ate-snapshots/ \
  charts/substrate-base charts/substrate-dataplane charts/substrate
hack/run-tool.sh helm lint --set atenetDataPlane=agentgateway charts/substrate-dataplane
hack/run-tool.sh helm-unittest charts/substrate-base charts/substrate-dataplane charts/substrate
