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

# Build context must be the monorepo root so the Go builder can pull in
# api/, cmd/, internal/, pkg/, and vendor/. build_and_push.sh sets this up.

# Stage 1: Python dependency builder
FROM python:3.11-slim AS pydeps
WORKDIR /app
COPY benchmarking/locust/requirements.txt .
RUN pip install --no-cache-dir --require-hashes --target=/app/deps -r requirements.txt

# Stage 2: ateapi Python clients for golden_snapshot.py, generated from the
# protos rather than checked in. See codegen/generate.sh.
FROM python:3.11-slim@sha256:7032841967d07aa3353905945dc186901c89b6b319c61425f4439f677a4a8a34 AS ateprotos
WORKDIR /src
COPY benchmarking/locust/codegen/requirements.txt benchmarking/locust/codegen/
RUN pip install --no-cache-dir --require-hashes -r benchmarking/locust/codegen/requirements.txt
COPY benchmarking/locust/codegen/generate.sh benchmarking/locust/codegen/
COPY api api
RUN PYTHON=python3 OUT_DIR=/out benchmarking/locust/codegen/generate.sh api/ateapi/v1/ateapi.proto

# Stage 3: Go build of the boomer-worker worker. Lives in the same image so
# runner.py can spawn it as a subprocess during headless runs of glutton.
# CGO_ENABLED=0 keeps us on boomer's pure-Go ZMQ (gomq), no libzmq needed.
FROM golang:1.27.3-bookworm@sha256:5c3e9b43cfd3bb95c7937462e29d87ada57b481a96fa23ad0eb61778d7a00110 AS goboomer
ENV GOTOOLCHAIN=auto
WORKDIR /src
COPY go.mod go.sum ./
COPY vendor ./vendor
COPY api ./api
COPY cmd ./cmd
COPY internal ./internal
COPY pkg ./pkg
RUN CGO_ENABLED=0 GOFLAGS=-mod=vendor go build -o /out/boomer-worker ./cmd/benchmarking/boomer-worker

# Stage 4: Distroless runner. Carries the locust install AND the boomer
# binary; the manifest decides which to launch via the `args` field.
FROM gcr.io/distroless/python3-debian12
WORKDIR /app
COPY --from=pydeps /app/deps /app/deps
COPY --from=goboomer /out/boomer-worker /app/boomer-worker
COPY benchmarking/locust/common/ /app/common/
COPY --from=ateprotos /out/ /app/common/
COPY benchmarking/locust/shapes/ /app/shapes/
COPY benchmarking/locust/tests/ /app/tests/
COPY benchmarking/locust/runner.py /app/runner.py
COPY benchmarking/locust/cluster_facts.py /app/cluster_facts.py
COPY benchmarking/locust/golden_snapshot.py /app/golden_snapshot.py
COPY benchmarking/locust/server_telemetry.py /app/server_telemetry.py
COPY benchmarking/locust/phase_breakdown.py /app/phase_breakdown.py
COPY benchmarking/locust/ladder_steps.py /app/ladder_steps.py
COPY benchmarking/locust/turnover_window.py /app/turnover_window.py
COPY benchmarking/analysis/phase_report.py /app/phase_report.py
# Run evaluations (the --test-entry's evaluations), imported by runner.py as the evaluate package.
# The modules only: the directory also holds the tests and a local venv.
COPY benchmarking/evaluate/*.py /app/evaluate/
COPY benchmarking/evaluate/sources/ /app/evaluate/sources/
COPY benchmarking/runner_common /app/runner_common

ENV PYTHONPATH=/app:/app/deps
ENV PYTHONUNBUFFERED=1
