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

# Runs the pinned Hugo release binary with the pinned Dart Sass on PATH.
# Both binaries are downloaded into bin/ and verified by SHA256 on first use.

set -o errexit -o nounset -o pipefail

HUGO_VERSION="0.170.1"
HUGO_LINUX_AMD64_SHA="841a5462853aefc9942e4de1e8a5d75584b6a5181941e6ad3f1d745190e03cd8"
HUGO_LINUX_ARM64_SHA="6f57f13bc47c000c0d36c7f5a446d6c06f7956d8e102cc2a13735e0c0225b2d2"
HUGO_DARWIN_UNIVERSAL_SHA="f7672f5e47f13c488ecd9ae96450ed9d2044629d60fe23570312e896c1918d73"

DART_SASS_VERSION="1.109.0"
DART_SASS_LINUX_X64_SHA="0dfa237edc701f59aaaf2799a649ae7cf8f216b05b15fd52dc980fd2ab2910e8"
DART_SASS_LINUX_ARM64_SHA="be80b70da23755f7cdacd5bbe9f329f43f7cffa9783196ac537d90f19bda8ba0"
DART_SASS_MACOS_X64_SHA="9114afd8d324d69ec7243d60fd065c9411de25252bb2d9e0b6891ce57ad94b5e"
DART_SASS_MACOS_ARM64_SHA="d9bb2cf63cda4940eb0dd7c716957aa164cb600f5fb0373c0d7ca44baaa53aeb"

case "$(uname -s)-$(uname -m)" in
  Linux-x86_64)
    HUGO_PLATFORM="linux-amd64"
    HUGO_ARCHIVE="hugo_${HUGO_VERSION}_linux-amd64.tar.gz"
    HUGO_SHA="${HUGO_LINUX_AMD64_SHA}"
    SASS_PLATFORM="linux-x64"
    SASS_SHA="${DART_SASS_LINUX_X64_SHA}"
    ;;
  Linux-aarch64 | Linux-arm64)
    HUGO_PLATFORM="linux-arm64"
    HUGO_ARCHIVE="hugo_${HUGO_VERSION}_linux-arm64.tar.gz"
    HUGO_SHA="${HUGO_LINUX_ARM64_SHA}"
    SASS_PLATFORM="linux-arm64"
    SASS_SHA="${DART_SASS_LINUX_ARM64_SHA}"
    ;;
  Darwin-x86_64)
    HUGO_PLATFORM="darwin-universal"
    HUGO_ARCHIVE="hugo_${HUGO_VERSION}_darwin-universal.pkg"
    HUGO_SHA="${HUGO_DARWIN_UNIVERSAL_SHA}"
    SASS_PLATFORM="macos-x64"
    SASS_SHA="${DART_SASS_MACOS_X64_SHA}"
    ;;
  Darwin-arm64)
    HUGO_PLATFORM="darwin-universal"
    HUGO_ARCHIVE="hugo_${HUGO_VERSION}_darwin-universal.pkg"
    HUGO_SHA="${HUGO_DARWIN_UNIVERSAL_SHA}"
    SASS_PLATFORM="macos-arm64"
    SASS_SHA="${DART_SASS_MACOS_ARM64_SHA}"
    ;;
  *)
    echo "hugo.sh: unsupported platform $(uname -s) $(uname -m)" >&2
    exit 1
    ;;
esac

sha256_file() {
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum < "$1" | awk '{print $1}'
  elif command -v shasum >/dev/null 2>&1; then
    shasum -a 256 < "$1" | awk '{print $1}'
  else
    echo "hugo.sh: neither sha256sum nor shasum found on PATH" >&2
    exit 1
  fi
}

download_verified() {
  local url="$1" dest="$2" expected_sha="$3" actual_sha
  curl -fsSL --retry 5 --retry-connrefused "${url}" -o "${dest}"
  actual_sha="$(sha256_file "${dest}")"
  if [ "${actual_sha}" != "${expected_sha}" ]; then
    echo "Checksum verification failed for $(basename "${dest}")" >&2
    echo "Expected: ${expected_sha}" >&2
    echo "Got:      ${actual_sha}" >&2
    exit 1
  fi
}

ROOT="$(git rev-parse --show-toplevel)"
# A checkout shared between platforms gets one install per platform.
SASS_DIR="${ROOT}/bin/dart-sass-${DART_SASS_VERSION}-${SASS_PLATFORM}"
HUGO_DIR="${ROOT}/bin/hugo-${HUGO_VERSION}-${HUGO_PLATFORM}"
HUGO_BIN="${HUGO_DIR}/hugo"

if [ ! -x "${SASS_DIR}/sass" ]; then
  echo "Downloading Dart Sass ${DART_SASS_VERSION} for ${SASS_PLATFORM}..." >&2
  mkdir -p "${ROOT}/bin"
  # On the same filesystem as SASS_DIR, so the mv below is a rename and an
  # interrupted run leaves no partial install.
  TMP="$(mktemp -d "${ROOT}/bin/.dart-sass.XXXXXX")"
  trap 'rm -rf "${TMP}"' EXIT
  TARBALL="dart-sass-${DART_SASS_VERSION}-${SASS_PLATFORM}.tar.gz"
  download_verified \
    "https://github.com/sass/dart-sass/releases/download/${DART_SASS_VERSION}/${TARBALL}" \
    "${TMP}/${TARBALL}" \
    "${SASS_SHA}"
  tar -xzf "${TMP}/${TARBALL}" -C "${TMP}"
  mv "${TMP}/dart-sass" "${SASS_DIR}"
  # exec below skips the EXIT trap.
  rm -rf "${TMP}"
  trap - EXIT
fi

if [ ! -x "${HUGO_BIN}" ]; then
  echo "Downloading Hugo ${HUGO_VERSION} for ${HUGO_PLATFORM}..." >&2
  mkdir -p "${ROOT}/bin"
  TMP="$(mktemp -d "${ROOT}/bin/.hugo.XXXXXX")"
  trap 'rm -rf "${TMP}"' EXIT
  download_verified \
    "https://github.com/gohugoio/hugo/releases/download/v${HUGO_VERSION}/${HUGO_ARCHIVE}" \
    "${TMP}/${HUGO_ARCHIVE}" \
    "${HUGO_SHA}"
  case "${HUGO_ARCHIVE}" in
    *.tar.gz)
      tar -xzf "${TMP}/${HUGO_ARCHIVE}" -C "${TMP}" hugo
      ;;
    *.pkg)
      # macOS releases only ship a .pkg; expand it locally without installing.
      pkgutil --expand-full "${TMP}/${HUGO_ARCHIVE}" "${TMP}/pkg"
      mv "${TMP}/pkg/Payload/hugo" "${TMP}/hugo"
      ;;
  esac
  chmod +x "${TMP}/hugo"
  mkdir -p "${HUGO_DIR}"
  mv -f "${TMP}/hugo" "${HUGO_BIN}"
  rm -rf "${TMP}"
  trap - EXIT
fi

export PATH="${SASS_DIR}:${PATH}"
# Hugo prefers DART_SASS_BINARY, then a dart-sass on PATH, over sass.
export DART_SASS_BINARY=sass
exec "${HUGO_BIN}" "$@"
