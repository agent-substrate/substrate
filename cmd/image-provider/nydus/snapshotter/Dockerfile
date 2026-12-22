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

# Multi-arch image combining containerd/nydus-snapshotter v0.16.1 with nydusd
# v2.4.7. Upstream v0.16.1 ships per-arch tags instead of a manifest list, and
# its bundled nydusd v2.4.5 fails on relative HTTP 302 Location redirects
# (RelativeUrlWithoutBase, used by Google Artifact Registry). Baking nydusd
# v2.4.7 into the image removes runtime downloads from github.com.

FROM --platform=$BUILDPLATFORM alpine:3.21@sha256:bc21487101ae47172509130ee1092cc273a831968d64b617776d1f69c81e42ab AS nydusd-fetcher
ARG TARGETARCH
ARG NYDUS_VERSION=2.4.7
RUN case "$TARGETARCH" in \
      amd64) sum=45cc550c7ed3eb235a1063b25b36e820a5578b3c5875f58a47b4feab74bde1d9 ;; \
      arm64) sum=72ba26c7933488f490d39a1192b96b48ce83608a2d6d00b0140b517fe7e7db64 ;; \
      *) echo "unsupported TARGETARCH: $TARGETARCH" >&2; exit 1 ;; \
    esac \
    && wget -q -O /tmp/nydus.tgz "https://github.com/dragonflyoss/nydus/releases/download/v${NYDUS_VERSION}/nydus-static-v${NYDUS_VERSION}-linux-${TARGETARCH}.tgz" \
    && echo "${sum}  /tmp/nydus.tgz" | sha256sum -c - \
    && tar -xzf /tmp/nydus.tgz -C /tmp nydus-static/nydusd \
    && chmod 0755 /tmp/nydus-static/nydusd

FROM --platform=linux/amd64 ghcr.io/containerd/nydus-snapshotter:v0.16.1-amd64@sha256:d60d533f28dd610c690d132b9d998fa3c4cb957f3d5acfd79be041433efd7ed7 AS base-amd64
FROM --platform=linux/arm64 ghcr.io/containerd/nydus-snapshotter:v0.16.1-arm64@sha256:e6afdeeb30dcb5a39644de4c4f405494cccccae53c200c32fea1a1f2aee46088 AS base-arm64

FROM base-${TARGETARCH}
COPY --from=nydusd-fetcher /tmp/nydus-static/nydusd /opt/nydus-artifacts/usr/local/bin/nydusd
