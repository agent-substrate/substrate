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

# Stage 1: Build the release version of the Rust dynamic modules
# This stage runs on the build host and cross-compiles for the target platform,
# so building for another architecture avoids slow emulation.
FROM --platform=$BUILDPLATFORM rust:bookworm@sha256:93ce27a88655056a51dbdd8f5f2d7ddc071c7b0070fb288a37b5a285fc83971e AS builder
ARG BUILDARCH
ARG TARGETARCH

WORKDIR /usr/src/dynamic-modules

# Install build dependencies required by bindgen for generating Envoy ABI bindings,
# and when cross-compiling, the target's linker and libc
RUN case "$TARGETARCH" in \
      amd64) echo x86_64 > /target-arch ;; \
      arm64) echo aarch64 > /target-arch ;; \
      *) echo "unsupported TARGETARCH: $TARGETARCH" >&2; exit 1 ;; \
    esac \
    && arch="$(cat /target-arch)" \
    && if [ "$BUILDARCH" != "$TARGETARCH" ]; then cross="gcc-$(echo "$arch" | tr _ -)-linux-gnu libc6-dev-${TARGETARCH}-cross"; fi \
    && apt-get update && apt-get install -y --no-install-recommends \
    clang \
    libclang-dev \
    $cross \
    && rm -rf /var/lib/apt/lists/* \
    && rustup target add "${arch}-unknown-linux-gnu"

# Copy rust workspace source code
COPY dynamic-modules/ .

# Build release version of the dynamic module shared libraries
RUN arch="$(cat /target-arch)" \
    && if [ "$BUILDARCH" != "$TARGETARCH" ]; then \
      export "CARGO_TARGET_$(echo "$arch" | tr a-z A-Z)_UNKNOWN_LINUX_GNU_LINKER=${arch}-linux-gnu-gcc"; \
    fi \
    && cargo build --release --locked --target "${arch}-unknown-linux-gnu" \
    && mkdir -p target/release \
    && cp "target/${arch}-unknown-linux-gnu/release/libenvoy_substrate_egress_policy.so" \
      "target/${arch}-unknown-linux-gnu/release/libenvoy_substrate_ingress_cache.so" target/release/

# Stage 2: Create the runtime image containing Envoy and the built dynamic module shared libraries
# When changing Envoy version, the version of SDK in the Cargo.toml files SHOULD match.
# Pin the multi-platform image index, not one platform's manifest, so that the
# --platform the installer passes (the host architecture on kind, linux/amd64
# otherwise) selects a matching Envoy binary.
FROM envoyproxy/envoy:v1.40.2@sha256:8de97e654644827d62afdbf7e1d3dc9fee01a8690d410dd1c63a30dc6b6cecbb

# The Envoy image is Ubuntu 22.04, and its releases do not pick up Ubuntu's
# security updates between Envoy versions. Upgrade only the packages that
# carry a fixed advisory, so a rebuild does not pull in unrelated changes.
# The image cannot move to Envoy's distroless variant: the egress Envoy starts
# through the image's shell entrypoint, and both Envoys drain from a shell
# preStop hook.
RUN apt-get update \
    && apt-get install -y --no-install-recommends --only-upgrade \
        apt dpkg libapt-pkg6.0 \
        gcc-12-base libgcc-s1 libstdc++6 \
        libc-bin libc6 \
        libgssapi-krb5-2 libk5crypto3 libkrb5-3 libkrb5support0 \
        libpcre2-8-0 \
        libssl3 openssl \
        perl-base tar \
    && rm -rf /var/lib/apt/lists/*

# Copy the built dynamic module shared libraries from the builder stage
COPY --from=builder /usr/src/dynamic-modules/target/release/libenvoy_substrate_egress_policy.so /usr/local/lib/libenvoy_substrate_egress_policy.so
COPY --from=builder /usr/src/dynamic-modules/target/release/libenvoy_substrate_ingress_cache.so /usr/local/lib/libenvoy_substrate_ingress_cache.so

# Set default search path for Envoy dynamic modules
ENV ENVOY_DYNAMIC_MODULES_SEARCH_PATH=/usr/local/lib
