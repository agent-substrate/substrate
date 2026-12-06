#!/usr/bin/env bash
# Builds and pushes the worker images via ate-setup, rewrites this
# directory's WorkerPool manifest's workerImage to the firecracker ref it
# printed, and applies the manifest. Run from inside the Lima VM (needs the
# kind cluster's docker/kind reachable).
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
manifest="$repo_root/k8s-manifests/workerpool-firecracker.yaml"

cd "$repo_root"
output="$(go run ./cmd/ate-setup --kind publish worker-images)"
echo "$output"

ref="$(printf '%s\n' "$output" | grep '^ateworker-firecracker:' | sed -E 's/^ateworker-firecracker:[[:space:]]*//')"
if [[ -z "$ref" ]]; then
	echo "error: no ateworker-firecracker line in publish output" >&2
	exit 1
fi

sed -i.bak -E "s#^([[:space:]]*workerImage:)[[:space:]]*.*#\1 ${ref}#" "$manifest"
rm -f "${manifest}.bak"

echo
echo "Updated $manifest"
echo "  workerImage: $ref"

echo
kubectl apply -f "$manifest"
