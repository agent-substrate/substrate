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

# ateApi.snapshotLocation and, on GCS, objectStorePlugin.transferServiceAccount
# are required in the substrate-apiserver chart, and atenetDataPlane in the
# substrate-runtime chart. Lint the substrate-runtime chart with each data plane.
hack/run-tool.sh helm lint charts/substrate-base
hack/run-tool.sh helm lint --set ateApi.snapshotLocation=gs://ate-snapshots/ --set objectStorePlugin.transferServiceAccount=snapshot-transfer@example.iam.gserviceaccount.com charts/substrate-apiserver
hack/run-tool.sh helm lint --set atenetDataPlane=envoy charts/substrate-runtime
hack/run-tool.sh helm lint --set atenetDataPlane=agentgateway charts/substrate-runtime
hack/run-tool.sh helm-unittest charts/substrate-base charts/substrate-apiserver charts/substrate-runtime
