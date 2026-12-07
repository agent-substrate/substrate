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

# Compiles each requirements.in into a requirements.txt that pins every
# dependency, direct and transitive, by version and hash. pip installs the
# result with --require-hashes.
#
# Pins already in a requirements.txt are kept. Extra arguments go to
# `uv pip compile`: pass --upgrade to move to the newest versions the
# requirements.in files allow.

set -o errexit -o nounset -o pipefail

ROOT="$(git rev-parse --show-toplevel)"
cd "${ROOT}"
source hack/util/venv.sh

UV_DIR="hack/python-tools/uv"
PYTEST_DIR="hack/python-tools/pytest"

ensure_venv "${UV_DIR}/venv"
venv_sync_requirements "${UV_DIR}/venv" "${UV_DIR}/requirements.txt"

# compile writes $1/requirements.txt from $1/requirements.in. The remaining
# arguments go to `uv pip compile`. --universal resolves for every platform
# and for each Python from --python-version up, so one file serves the image
# builds and the developer venvs.
compile() {
  local dir="$1"
  shift
  echo "Compiling ${dir}/requirements.txt"
  "${UV_DIR}/venv/bin/uv" pip compile \
    --quiet \
    --universal \
    --python-version 3.11 \
    --generate-hashes \
    --custom-compile-command hack/update/python-requirements.sh \
    --output-file "${dir}/requirements.txt" \
    "$@" \
    "${dir}/requirements.in"
}

# hack/verify/benchmarking-python.sh installs pytest into each suite's venv,
# on top of the suite's requirements.txt. Compile pytest first and constrain
# the rest to its pins so the two files agree on the packages they share.
compile "${PYTEST_DIR}" "$@"

while IFS= read -r requirements; do
  dir="$(dirname "${requirements}")"
  if [[ "${dir}" == "${PYTEST_DIR}" ]]; then
    continue
  fi
  compile "${dir}" --constraint "${PYTEST_DIR}/requirements.txt" "$@"
done < <(
  git ls-files \
    -cmo \
    --exclude-standard \
    -- \
    ':(glob)**/requirements.in' \
    ':!:vendor/*' \
    ':!:**/vendor/*' \
  | LC_ALL=C sort -u
)
