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

# nydus-snapshotter.sh starts containerd-nydus-grpc with one shared nydusd in
# FUSE mode (--fs-driver=fusedev). Mounts under /var/lib/ate/image-provider-cache
# propagate to the host and image-provider container through Bidirectional mount
# propagation.
#
# nydus-snapshotter runs as a native sidecar (initContainer with
# restartPolicy: Always): kubelet starts it first, waits for its startupProbe
# before starting image-provider, and waits for image-provider to finish
# draining and exit before sending SIGTERM here.
#
# Environment:
#   REGISTRY_SCHEME  "https" (default) or "http" for plain-HTTP registries
#                    such as a local kind registry.

set -euo pipefail

readonly nydus_root=/var/lib/ate/image-provider-cache/nydus-snapshotter
readonly nydus_run=/run/containerd-nydus
readonly nydus_version=2.4.7
readonly snapshotter_bin=/opt/nydus-artifacts/usr/local/bin/containerd-nydus-grpc
readonly snapshotter_sock="${nydus_run}/containerd-nydus-grpc.sock"
readonly generation_file="${nydus_run}/generation"
readonly expected_generation_file=/tmp/expected-generation
readonly registry_scheme="${REGISTRY_SCHEME:-https}"
readonly shutdown_wait_seconds=15

case "${registry_scheme}" in
  http | https) ;;
  *)
    echo "FATAL: REGISTRY_SCHEME must be http or https, got ${registry_scheme}." >&2
    exit 1
    ;;
esac

if [[ ! -c /dev/fuse ]]; then
  echo "FATAL: /dev/fuse is missing or not a character device." >&2
  exit 1
fi

# is_running reports whether pid exists and is not an unreaped zombie.
is_running() {
  local state
  state="$(awk '$1 == "State:" { print $2 }' "/proc/$1/status" 2> /dev/null)" || return 1
  [[ -n "${state}" && "${state}" != "Z" && "${state}" != "X" ]]
}

unmount_nydus_root() {
  awk -v prefix="${nydus_root}/" 'index($5, prefix) == 1 { print $5 }' /proc/self/mountinfo |
    sort -r | while read -r mnt; do
    umount -l "${mnt}" 2> /dev/null || true
  done
}

# Record the expected generation in /tmp before clearing old state.
# startupProbe compares /tmp/expected-generation against generation_file
# (written only once containerd-nydus-grpc is serving), so stale files from a
# prior instance cannot pass the probe.
generation="$(cat /proc/sys/kernel/random/uuid)"
printf '%s\n' "${generation}" > "${expected_generation_file}"
rm -f "${generation_file}" "${snapshotter_sock}"

mkdir -p "${nydus_run}/docker"
chmod 0700 "${nydus_run}/docker"

# The plugin writes registry credentials here. containerd-nydus-grpc reads this
# file on mount and periodically hot-reloads username/password credentials into
# active fusedev mounts via credential_renewal_interval.
export DOCKER_CONFIG="${nydus_run}/docker"
if [[ ! -f "${DOCKER_CONFIG}/config.json" ]]; then
  (
    umask 077
    printf '{"auths":{}}\n' > "${DOCKER_CONFIG}/config.json.tmp"
    mv "${DOCKER_CONFIG}/config.json.tmp" "${DOCKER_CONFIG}/config.json"
  )
fi
chmod 0600 "${DOCKER_CONFIG}/config.json"

# FUSE mounts from an earlier nydusd die with that process; detach mounts
# under nydus_root deepest-first before recreating its state directories. Keep
# nydus_root/bin so cached nydusd binaries survive pod restarts.
unmount_nydus_root
mkdir -p "${nydus_root}/bin"
find "${nydus_root}" -mindepth 1 -maxdepth 1 ! -name bin -exec rm -rf -- {} +
mkdir -p "${nydus_root}/snapshots" "${nydus_root}/cache" "${nydus_root}/mnt"

# The nydusd v2.4.5 bundled in nydus-snapshotter:v0.16.1 fails on relative
# HTTP 302 Location redirects (RelativeUrlWithoutBase, used by Google Artifact
# Registry). Fetch the pinned nydusd v2.4.7 release (which includes
# dragonflyoss/nydus#2002) once into nydus_root/bin unless NYDUSD_BIN overrides
# it.
install_nydusd() {
  local arch sum url tmp_dir
  case "$(uname -m)" in
    x86_64)
      arch=amd64
      sum=45cc550c7ed3eb235a1063b25b36e820a5578b3c5875f58a47b4feab74bde1d9
      ;;
    aarch64)
      arch=arm64
      sum=72ba26c7933488f490d39a1192b96b48ce83608a2d6d00b0140b517fe7e7db64
      ;;
    *)
      echo "FATAL: unsupported architecture $(uname -m)." >&2
      exit 1
      ;;
  esac
  url="https://github.com/dragonflyoss/nydus/releases/download/v${nydus_version}/nydus-static-v${nydus_version}-linux-${arch}.tgz"
  tmp_dir="${nydus_root}/bin/.download.$$"
  rm -rf "${tmp_dir}"
  mkdir -p "${tmp_dir}"
  wget -q -O "${tmp_dir}/nydus.tgz" "${url}"
  echo "${sum}  ${tmp_dir}/nydus.tgz" | sha256sum -c -
  tar -xzf "${tmp_dir}/nydus.tgz" -C "${tmp_dir}" nydus-static/nydusd
  chmod 0755 "${tmp_dir}/nydus-static/nydusd"
  mv "${tmp_dir}/nydus-static/nydusd" "${nydusd_bin}"
  rm -rf "${tmp_dir}"
}

nydusd_bin="${NYDUSD_BIN:-${nydus_root}/bin/nydusd-v${nydus_version}}"
if [[ -z "${NYDUSD_BIN:-}" && ! -x "${nydusd_bin}" ]]; then
  install_nydusd
fi

cat > "${nydus_root}/nydusd-config.json" << EOF
{
  "device": {
    "backend": {
      "type": "registry",
      "config": {
        "scheme": "${registry_scheme}",
        "timeout": 30,
        "connect_timeout": 10,
        "retry_limit": 5
      }
    },
    "cache": {
      "type": "blobcache",
      "config": {
        "work_dir": "${nydus_root}/cache"
      }
    }
  },
  "mode": "direct",
  "digest_validate": false,
  "iostats_files": false,
  "enable_xattr": true,
  "amplify_io": 1048576,
  "fs_prefetch": {
    "enable": false
  }
}
EOF

# Disable nested cgroup creation so the snapshotter works inside kind pods.
# Enable cleanup_on_close so nydusd unmounts its FUSE mountpoint cleanly on
# SIGTERM (kubelet stops image-provider first because this container is a
# native sidecar), enable sync_remove so removed snapshots do not accumulate on
# disk, bind metrics to loopback only, and set credential_renewal_interval so
# refreshed DOCKER_CONFIG entries hot-reload into active fusedev nydusd mounts.
cat > "${nydus_root}/config.toml" << EOF
version = 1
cleanup_on_close = true
[daemon]
threads_number = 8
[cgroup]
enable = false
[snapshot]
sync_remove = true
[remote.auth]
credential_renewal_interval = "1m"
[metrics]
address = "127.0.0.1:9110"
EOF

pid=""
cleanup() {
  trap '' TERM INT
  # Remove generation_file and socket first so image-provider notices a crash
  # right away instead of waiting for shutdown cleanup.
  rm -f "${generation_file}" "${snapshotter_sock}"

  if [[ -n "${pid}" ]]; then
    kill -TERM "${pid}" 2> /dev/null || true
    local deadline=$((SECONDS + shutdown_wait_seconds))
    while ((SECONDS < deadline)); do
      if ! is_running "${pid}"; then
        break
      fi
      sleep 0.2
    done
    kill -KILL "${pid}" 2> /dev/null || true
    wait "${pid}" 2> /dev/null || true
  fi

  unmount_nydus_root
}
trap cleanup EXIT
trap 'exit 0' TERM INT

"${snapshotter_bin}" \
  --config="${nydus_root}/config.toml" \
  --log-level=info \
  --log-to-stdout \
  --fs-driver=fusedev \
  --daemon-mode=shared \
  --nydusd="${nydusd_bin}" \
  --nydusd-config="${nydus_root}/nydusd-config.json" \
  --address="${snapshotter_sock}" \
  --root="${nydus_root}" &
pid="$!"

ready=false
for _ in $(seq 1 150); do
  if ! is_running "${pid}"; then
    echo "FATAL: containerd-nydus-grpc exited before creating ${snapshotter_sock}." >&2
    exit 1
  fi
  if [[ -S "${snapshotter_sock}" ]]; then
    ready=true
    break
  fi
  sleep 0.1
done
if [[ "${ready}" != "true" ]]; then
  echo "FATAL: containerd-nydus-grpc did not create ${snapshotter_sock} in 15s." >&2
  exit 1
fi

# Atomically publish the generation once containerd-nydus-grpc is listening.
printf '%s\n' "${generation}" > "${generation_file}.tmp"
mv "${generation_file}.tmp" "${generation_file}"

wait "${pid}"
