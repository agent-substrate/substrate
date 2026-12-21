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

# Configure the runner's Docker daemon to pull Docker Hub images through
# mirror.gcr.io before falling back to registry-1.docker.io.

set -o errexit -o nounset -o pipefail

MIRROR="${DOCKERHUB_MIRROR:-https://mirror.gcr.io}"
DAEMON_JSON="/etc/docker/daemon.json"

current="{}"
if sudo test -s "${DAEMON_JSON}"; then
  current="$(sudo cat "${DAEMON_JSON}")"
fi

updated="$(jq --arg mirror "${MIRROR}" '
  .["registry-mirrors"] = ((.["registry-mirrors"] // []) + [$mirror] | unique)
' <<<"${current}")"

sudo mkdir -p /etc/docker
printf '%s\n' "${updated}" | sudo tee "${DAEMON_JSON}" >/dev/null
sudo systemctl restart docker

for ((i = 0; i < 30; i++)); do
  if docker info >/dev/null 2>&1; then
    echo "Docker registry mirrors: $(docker info --format '{{.RegistryConfig.Mirrors}}')"
    exit 0
  fi
  sleep 1
done

echo "error: docker daemon did not become ready after restart" >&2
exit 1
