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

# Checks that packages do not depend on banned packages, directly or through
# another package, on every platform in .ko.yaml. A banned import path also
# bans the packages under it.

set -o errexit -o nounset -o pipefail

ROOT="$(git rev-parse --show-toplevel)"
cd "${ROOT}"

# ate-api-server moves snapshots through the object-store plugin sidecar, so it
# must not link the object-store SDKs.
ateapi_banned=(
  cloud.google.com/go/storage
  github.com/aws/aws-sdk-go-v2/service/s3
)

# Every provider's exchange imports actorauthz, in-tree or through
# pkg/objectstore/actorauthz, so neither may depend on one provider's wire
# format, credential or cloud SDK.
actorauthz_banned=(
  go.ate.dev/substrate/internal/proto/objectstoreexchangepb
  go.ate.dev/substrate/internal/objectstoreplugin/credential
  go.ate.dev/substrate/internal/objectstoreplugin/gcsboundary
  go.ate.dev/substrate/internal/objectstoreplugin/gcsissuer
  cloud.google.com/go
  google.golang.org/api
  golang.org/x/oauth2/google
  github.com/aws
  github.com/Azure
  github.com/AzureAD
)

# Providers outside this repository import pkg/objectstore/actorauthz, so it
# must not pull client-go into their builds.
pkg_actorauthz_banned=(
  k8s.io/client-go
)

# API validation, defaulting, controlapi, and store packages interact with
# persistence through store.Interface and should not link PostgreSQL driver or
# atepg packages directly.
postgres_banned=(
  go.ate.dev/substrate/cmd/ateapi/internal/store/atepg
  github.com/jackc/pgx
  github.com/openfga/openfga/pkg/storage/postgres
)

# ko builds every binary for each platform in .ko.yaml.
platforms=()
while IFS= read -r platform; do
  platforms+=("${platform}")
done < <(awk '/^defaultPlatforms:/ {in_list = 1; next} in_list && $1 == "-" {print $2; next} {in_list = 0}' .ko.yaml)
if [[ ${#platforms[@]} -eq 0 ]]; then
  echo "no defaultPlatforms in .ko.yaml." >&2
  exit 1
fi

status=0

# check sets status to 1 if package $1 depends on any import path after it.
check() {
  local pkg="$1"
  shift
  local platform deps banned hit
  for platform in "${platforms[@]}"; do
    deps="$(GOOS="${platform%/*}" GOARCH="${platform#*/}" CGO_ENABLED=0 go list -deps "${pkg}")"
    for banned in "$@"; do
      hit="$(awk -v p="${banned}" '$0 == p || index($0, p "/") == 1 {print; exit}' <<<"${deps}")"
      if [[ -n ${hit} ]]; then
        echo "${pkg} (${platform}) must not depend on ${hit}." >&2
        status=1
      fi
    done
  done
}

check ./cmd/ateapi "${ateapi_banned[@]}"
check ./cmd/ateapi/internal/controlapi "${postgres_banned[@]}"
check ./cmd/ateapi/internal/apivalidation "${postgres_banned[@]}"
check ./cmd/ateapi/internal/defaults "${postgres_banned[@]}"
check ./cmd/ateapi/internal/store "${postgres_banned[@]}"
check ./cmd/ateapi/internal/store/storecontract "${postgres_banned[@]}"
check ./internal/objectstoreplugin/actorauthz "${actorauthz_banned[@]}"
check ./pkg/objectstore/actorauthz "${actorauthz_banned[@]}" "${pkg_actorauthz_banned[@]}"
check ./pkg/oidcjwt "${actorauthz_banned[@]}" "${pkg_actorauthz_banned[@]}"

exit "${status}"
