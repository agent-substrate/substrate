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

# Nighthawk router-capacity benchmark runner image. Build context is the
# repo root; always build with --platform linux/amd64
# (envoyproxy/nighthawk-dev publishes no arm64 images):
#   docker build --platform linux/amd64 -f benchmarking/nighthawk-ingress/Dockerfile .

# These pins move together: NIGHTHAWK_IMAGE_DIGEST is the digest of the
# Docker Hub tag envoyproxy/nighthawk-dev:<NIGHTHAWK_COMMIT> (resolve with
# docker buildx imagetools inspect), and ENVOY_COMMIT is nighthawk's envoy
# pin from bazel/repositories.bzl at that commit.
# XDS_COMMIT, PGV_COMMIT and GOOGLEAPIS_COMMIT are the proto dependencies
# that envoy pins in api/bazel/repository_locations.bzl at ENVOY_COMMIT:
# a commit for xds and googleapis, and a release tag for protoc-gen-validate
# (resolve its commit with git ls-remote).
ARG NIGHTHAWK_COMMIT=21f3f100b86b11e5211e5672ade956c87baaa75c
ARG ENVOY_COMMIT=ad01ae36a702169140334ebadb2d0fc3be56327e
ARG XDS_COMMIT=8bfbf64dc13ee1a570be4fbdcfccbdd8532463f0
ARG PGV_COMMIT=92b9a7df69ca9f71bfc492f7a90adf4d36eab569
ARG GOOGLEAPIS_COMMIT=fd52b5754b2b268bc3a22a10f29844f206abb327
ARG NIGHTHAWK_IMAGE_DIGEST=sha256:7729902afea9d83f593b240690ba7d6e8fff04f6215ada538cfb4c1452b2553e

# --- Stage 1: proto descriptor set -----------------------------------------
# nighthawk_service speaks protobuf: spec.py builds the adaptive-load session
# spec and output.py parses the result, and those message trees pull in types
# from envoy, xds, protoc-gen-validate and googleapis. This stage compiles
# that whole closure into one FileDescriptorSet, which spec.py/output.py load
# at runtime.
FROM python:3.12-slim@sha256:b18b261e1b4974b4f321451ad5251ded85abb22c2b8b262da527dda1d031ab30 AS protogen
ARG NIGHTHAWK_COMMIT
ARG ENVOY_COMMIT
ARG XDS_COMMIT
ARG PGV_COMMIT
ARG GOOGLEAPIS_COMMIT
# Same grpcio-tools pin as the ateapi client stage below.
COPY benchmarking/locust/codegen/requirements.txt /tmp/codegen-requirements.txt
RUN apt-get update && apt-get install -y --no-install-recommends git ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && pip install --no-cache-dir --require-hashes -r /tmp/codegen-requirements.txt

# Shallow-fetch each tree at its pin. The trees are pinned to bare
# commits, which clone --branch can't fetch, hence init+fetch.
RUN git init /src/xds \
    && git -C /src/xds fetch --depth 1 https://github.com/cncf/xds "${XDS_COMMIT}" \
    && git -C /src/xds checkout FETCH_HEAD
RUN git init /src/pgv \
    && git -C /src/pgv fetch --depth 1 https://github.com/bufbuild/protoc-gen-validate "${PGV_COMMIT}" \
    && git -C /src/pgv checkout FETCH_HEAD
RUN git init /src/googleapis \
    && git -C /src/googleapis fetch --depth 1 https://github.com/googleapis/googleapis "${GOOGLEAPIS_COMMIT}" \
    && git -C /src/googleapis checkout FETCH_HEAD
RUN git init /src/nighthawk \
    && git -C /src/nighthawk fetch --depth 1 https://github.com/envoyproxy/nighthawk "${NIGHTHAWK_COMMIT}" \
    && git -C /src/nighthawk checkout FETCH_HEAD
RUN git init /src/envoy \
    && git -C /src/envoy fetch --depth 1 https://github.com/envoyproxy/envoy "${ENVOY_COMMIT}" \
    && git -C /src/envoy checkout FETCH_HEAD

COPY benchmarking/nighthawk_common/protogen/generate_descriptor.sh /gen.sh
RUN bash /gen.sh /out/nighthawk.desc

# --- Stage 2: ateapi Python clients ------------------------------------------
# Generated from the protos rather than checked in; see
# benchmarking/locust/codegen/generate.sh. Only ateapi: the ingress benchmark
# never talks to glutton.
FROM python:3.12-slim@sha256:b18b261e1b4974b4f321451ad5251ded85abb22c2b8b262da527dda1d031ab30 AS ateprotos
WORKDIR /src
COPY benchmarking/locust/codegen/requirements.txt benchmarking/locust/codegen/
RUN pip install --no-cache-dir --require-hashes -r benchmarking/locust/codegen/requirements.txt
COPY benchmarking/locust/codegen/generate.sh benchmarking/locust/codegen/
COPY api api
RUN PYTHON=python3 OUT_DIR=/out benchmarking/locust/codegen/generate.sh api/ateapi/v1/ateapi.proto

# --- Stage 3: runtime -------------------------------------------------------
# nighthawk-dev has no stable tags; pinned by digest so the pull is
# immutable. Ships the nighthawk_* binaries in /usr/local/bin on ubuntu.
FROM envoyproxy/nighthawk-dev@${NIGHTHAWK_IMAGE_DIGEST}

# Deps must be installed with this image's own interpreter: grpcio/protobuf
# native extensions are python-version-specific.
COPY benchmarking/nighthawk-ingress/requirements.txt /tmp/requirements.txt
RUN apt-get update \
    && apt-get install -y --no-install-recommends python3 python3-pip ca-certificates \
    && python3 -m pip install --no-cache-dir --break-system-packages \
        --require-hashes --target=/app/deps -r /tmp/requirements.txt \
    && apt-get purge -y python3-pip \
    && apt-get autoremove -y \
    && rm -rf /var/lib/apt/lists/* /tmp/requirements.txt

WORKDIR /app
COPY --from=protogen /out/nighthawk.desc /app/nighthawk.desc

# ateapi client reused from the locust harness.
COPY benchmarking/locust/common/__init__.py /app/common/__init__.py
COPY benchmarking/locust/common/ateapi_channel.py /app/common/ateapi_channel.py
COPY --from=ateprotos /out/ /app/common/
COPY benchmarking/nighthawk_common /app/nighthawk_common
COPY benchmarking/runner_common /app/runner_common

COPY benchmarking/nighthawk-ingress/runner.py \
     benchmarking/nighthawk-ingress/spec.py \
     benchmarking/nighthawk-ingress/actors.py \
     /app/
COPY benchmarking/nighthawk-ingress/tests /app/tests

ENV PYTHONPATH=/app:/app/deps
ENV PYTHONUNBUFFERED=1
ENV NIGHTHAWK_DESC=/app/nighthawk.desc

ENTRYPOINT ["python3", "/app/runner.py"]
