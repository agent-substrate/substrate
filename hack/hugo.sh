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

# Runs the Hugo pinned in hack/tools/hugo with the pinned Dart Sass on PATH.
# Hugo compiles the site's SCSS with Dart Sass, which is not a Go program, so
# this script downloads it into bin/ on first use.

set -o errexit -o nounset -o pipefail

DART_SASS_VERSION="1.109.0"
linux_x64_SHA="0dfa237edc701f59aaaf2799a649ae7cf8f216b05b15fd52dc980fd2ab2910e8"
linux_arm64_SHA="be80b70da23755f7cdacd5bbe9f329f43f7cffa9783196ac537d90f19bda8ba0"
macos_x64_SHA="9114afd8d324d69ec7243d60fd065c9411de25252bb2d9e0b6891ce57ad94b5e"
macos_arm64_SHA="d9bb2cf63cda4940eb0dd7c716957aa164cb600f5fb0373c0d7ca44baaa53aeb"

case "$(uname -s)-$(uname -m)" in
  Linux-x86_64) PLATFORM="linux-x64" EXPECTED_SHA="${linux_x64_SHA}" ;;
  Linux-aarch64 | Linux-arm64) PLATFORM="linux-arm64" EXPECTED_SHA="${linux_arm64_SHA}" ;;
  Darwin-x86_64) PLATFORM="macos-x64" EXPECTED_SHA="${macos_x64_SHA}" ;;
  Darwin-arm64) PLATFORM="macos-arm64" EXPECTED_SHA="${macos_arm64_SHA}" ;;
  *)
    echo "Dart Sass: unsupported platform $(uname -s) $(uname -m)" >&2
    exit 1
    ;;
esac

ROOT="$(git rev-parse --show-toplevel)"
# The sass script runs a platform-specific binary, so a checkout shared between
# platforms gets one install per platform.
SASS_DIR="${ROOT}/bin/dart-sass-${DART_SASS_VERSION}-${PLATFORM}"

if [ ! -x "${SASS_DIR}/sass" ]; then
  echo "Downloading Dart Sass ${DART_SASS_VERSION} for ${PLATFORM}..." >&2
  mkdir -p "${ROOT}/bin"
  # On the same filesystem as SASS_DIR, so the mv below is a rename and an
  # interrupted run leaves no partial install.
  TMP="$(mktemp -d "${ROOT}/bin/.dart-sass.XXXXXX")"
  trap 'rm -rf "${TMP}"' EXIT
  TARBALL="dart-sass-${DART_SASS_VERSION}-${PLATFORM}.tar.gz"
  curl -sSfL "https://github.com/sass/dart-sass/releases/download/${DART_SASS_VERSION}/${TARBALL}" -o "${TMP}/${TARBALL}"
  ACTUAL_SHA="$(shasum -a 256 "${TMP}/${TARBALL}" | awk '{print $1}')"
  if [ "${ACTUAL_SHA}" != "${EXPECTED_SHA}" ]; then
    echo "Checksum verification failed for ${TARBALL}" >&2
    echo "Expected: ${EXPECTED_SHA}" >&2
    echo "Got:      ${ACTUAL_SHA}" >&2
    exit 1
  fi
  tar -xzf "${TMP}/${TARBALL}" -C "${TMP}"
  mv "${TMP}/dart-sass" "${SASS_DIR}"
  # exec below skips the EXIT trap.
  rm -rf "${TMP}"
  trap - EXIT
fi

export PATH="${SASS_DIR}:${PATH}"
# Hugo prefers DART_SASS_BINARY, then a dart-sass on PATH, over sass.
export DART_SASS_BINARY=sass
exec "${ROOT}/hack/run-tool.sh" hugo "$@"
