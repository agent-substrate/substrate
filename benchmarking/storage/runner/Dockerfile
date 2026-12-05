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

# Storage benchmark runner image: wakestorm plus runner.py. Build context is
# the repo root:
#   docker build --platform linux/amd64 -f benchmarking/storage/runner/Dockerfile .

FROM python:3.11-slim@sha256:7032841967d07aa3353905945dc186901c89b6b319c61425f4439f677a4a8a34 AS pydeps
COPY benchmarking/storage/runner/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir --target=/app/deps -r /tmp/requirements.txt

# Same Go image as benchmarking/locust/Dockerfile.
FROM golang:1.27.3-bookworm@sha256:5c3e9b43cfd3bb95c7937462e29d87ada57b481a96fa23ad0eb61778d7a00110 AS gobuild
ENV GOTOOLCHAIN=auto
WORKDIR /src
COPY go.mod go.sum ./
COPY vendor ./vendor
COPY api ./api
COPY benchmarking/storage/cmd ./benchmarking/storage/cmd
COPY cmd ./cmd
COPY internal ./internal
COPY pkg ./pkg
RUN CGO_ENABLED=0 GOFLAGS=-mod=vendor go build -o /out/wakestorm ./benchmarking/storage/cmd/wakestorm

FROM gcr.io/distroless/python3-debian12@sha256:2fdb05402a2cf21cf78fdb3ba4c5db167241e9e498140f5bf689d7efb773731f
WORKDIR /app
COPY --from=pydeps /app/deps /app/deps
COPY --from=gobuild /out/wakestorm /app/wakestorm
COPY benchmarking/storage/runner/runner.py /app/runner.py
ENV PYTHONPATH=/app/deps
ENV PYTHONUNBUFFERED=1
ENTRYPOINT ["python3", "/app/runner.py"]
