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

# Checks the metric registry with OpenTelemetry Weaver. Weaver reads
# docs/metrics/registry/ and makes sure that each group, each attribute and
# each reference is correct.
#
# The script uses a local `weaver` binary if there is one. If there is none, it
# uses the official image, like hack/verify/shellcheck.sh does.

set -o errexit -o nounset -o pipefail

ROOT="$(git rev-parse --show-toplevel)"
cd "${ROOT}"

REGISTRY_DIR="docs/metrics/registry"

# The version of weaver that this script accepts. It gates the local binary,
# and it names the release to install. The digest below is what CI actually
# pulls; keep this in sync with WEAVER_IMAGE.
#
# v0.25.1 refuses the definition_manifest/2.0 file_format of manifest.yaml.
# Weaver clones the semantic conventions that the manifest depends on, thus the
# check needs access to github.com.
WEAVER_VERSION="v0.27.0"
WEAVER_IMAGE="docker.io/otel/weaver:v0.27.0@sha256:3049b4079049d4abb1b5632f511ada2c33505a1c60f3f8535e93f87f0696f056"

# Allow overriding the docker CLI, as hack/third_party/kubernetes does.
DOCKER="${DOCKER:-docker}"

# The registry imports the semantic conventions at upstream_semconv_version.
# Weaver cannot read substrate.yaml, thus this script holds the two in step.
SEMCONV_VERSION="$(awk '/^upstream_semconv_version:/ {print $2}' docs/metrics/substrate.yaml)"
if [[ -z "${SEMCONV_VERSION}" ]] \
  || ! grep -qxF "  - schema_url: https://opentelemetry.io/schemas/${SEMCONV_VERSION}" "${REGISTRY_DIR}/manifest.yaml" \
  || ! grep -qxF "    registry_path: https://github.com/open-telemetry/semantic-conventions.git@v${SEMCONV_VERSION}[model]" "${REGISTRY_DIR}/manifest.yaml"; then
  cat >&2 <<EOF
FAIL: ${REGISTRY_DIR}/manifest.yaml does not depend on the semantic conventions
  at upstream_semconv_version (${SEMCONV_VERSION:-missing}) of docs/metrics/substrate.yaml.

  Change the schema_url and the registry_path of the dependency, or the
  version in substrate.yaml, so that the three name the same version.
EOF
  exit 1
fi

# Pulls a digest-pinned image if it is not already cached locally, retrying
# transient registry failures with exponential backoff.
pull_image() {
  local image="$1"
  if "${DOCKER}" image inspect "${image}" >/dev/null 2>&1; then
    return 0
  fi

  local attempts=5 backoff=2 attempt=1
  while true; do
    if "${DOCKER}" pull "${image}"; then
      return 0
    fi
    if ((attempt >= attempts)); then
      echo "FAIL: could not pull ${image} after ${attempts} attempts." >&2
      # Exit directly so the caller does not report a metric registry error.
      exit 1
    fi
    echo "${DOCKER} pull failed (attempt ${attempt}/${attempts}); retrying in ${backoff}s..." >&2
    sleep "${backoff}"
    backoff=$((backoff * 2))
    attempt=$((attempt + 1))
  done
}

run_weaver() {
  if command -v weaver >/dev/null 2>&1; then
    # Use the local binary only if it is the version that CI uses. A different
    # version can give a different answer, and then a green run on a laptop
    # means nothing.
    local local_version
    local_version="$(weaver --version | awk '{print $NF}')"
    if [[ "v${local_version}" != "${WEAVER_VERSION}" ]]; then
      cat >&2 <<EOF
FAIL: the local weaver is v${local_version}, and CI uses ${WEAVER_VERSION}.

  Install ${WEAVER_VERSION} from
  https://github.com/open-telemetry/weaver/releases/tag/${WEAVER_VERSION}
  or remove weaver from your PATH to use the pinned image.
EOF
      # Exit here, and do not return. The registry is not the problem, thus
      # the message at the end of this script would name the wrong file.
      exit 1
    fi
    echo "Using the local weaver ${WEAVER_VERSION} binary."
    weaver "$@"
    return
  fi

  if ! command -v "${DOCKER}" >/dev/null 2>&1; then
    echo "FAIL: this script needs either the weaver binary or ${DOCKER}." >&2
    echo "Install Weaver from https://github.com/open-telemetry/weaver/releases" >&2
    exit 1
  fi

  echo "Using the weaver ${WEAVER_VERSION} docker image."
  pull_image "${WEAVER_IMAGE}"
  # Weaver clones the dependency into $HOME/.weaver. The image's home belongs
  # to its own weaver user, which another uid cannot write to.
  "${DOCKER}" run \
    --rm \
    --user "$(id -u):$(id -g)" \
    --env HOME=/tmp \
    --volume "${ROOT}:/workspace:ro" \
    --workdir /workspace \
    "${WEAVER_IMAGE}" \
    "$@"
}

# --future makes the checks that Weaver plans to make default give an error and
# not a warning. A duplicate metric_name is one of them: without the flag the
# command prints a warning and ends with 0.
if ! run_weaver registry check --registry "${REGISTRY_DIR}" --future; then
  cat >&2 <<EOF

FAIL: the metric registry is not correct.

  Change ${REGISTRY_DIR}/metrics.yaml and run this script again.

  The rules that Weaver cannot hold are in docs/metrics/substrate.yaml. Keep
  that file beside the registry directory, and not in it. Weaver refuses a
  registry file that has a top-level key other than groups or imports.
EOF
  exit 1
fi
