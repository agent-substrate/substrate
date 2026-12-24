---
name: develop-substrate
description: Contributor workflows for the Agent Substrate Go repository: build binaries, run unit tests, verify/lint, and find where code belongs. Use when changing this codebase, running local checks, or placing new packages.
---

# Develop Agent Substrate

Read [CONTRIBUTING.md](../../../CONTRIBUTING.md) and root
[AGENTS.md](../../../AGENTS.md) before large changes. Open an issue first for
anything beyond a small fix. Search open PRs and issues before starting.

## Layout (where new Go code goes)

| Situation | Location |
|---|---|
| One binary only | `cmd/<binary>/internal/<pkg>` |
| Shared, not for external import | `internal/<pkg>` |
| Public library | `pkg/<pkg>` |
| Public gRPC API | `api/<name>/<version>` |
| Kubernetes CRD types | `api/infra/k8s/<group>/<version>` |
| atelet ↔ ateworker proto | `internal/proto/<name>` |
| Dev/CI scripts | `hack/` (standalone `.sh`, not inline YAML) |
| Standalone Go tools | `tools/<name>` with its own `go.mod` |

Keep atelet and worker runtimes opaque to each other except
`internal/proto/ateworkerpb` and paths in `internal/nodepath`.

## Build

```bash
go build -o bin/kubectl-ate ./cmd/kubectl-ate
go build -o bin/ate-setup ./cmd/ate-setup
go install ./cmd/kubectl-ate
```

Images and full installs go through `go run ./cmd/ate-setup` (see
[install-substrate](../install-substrate/SKILL.md)).

## Test and verify

```bash
go test -race ./...
hack/verify-all.sh
```

New tests: prefer table rows; no fixed sleeps; run with
`go test -race -count=3 -shuffle=on` for touched packages.
E2E needs a cluster: `hack/run-e2e.sh` or `hack/run-e2e-kind.sh`.

Format before you finish Go edits: `hack/update/gofmt.sh`.
American English (`misspell` locale US).

CI-fail-closed: a test that skips when a precondition is missing must **fail**
in CI. Use a named predicate (see `docs/dev/best-practices/ci-fail-closed.md`),
never an inline `os.Getenv("CI")`.

## Version skew

From v1.0.0, upgrades and rollbacks must keep working. Before changing an RPC,
CRD, worker pod template, DB migration, or files atelet and ateworker share on
a node, read
[docs/reference/version-skew-policy.md](../../../docs/reference/version-skew-policy.md).

## Metrics

Instruments and events live in `docs/metrics/registry/`. Add or rename only by
following `docs/dev/best-practices/metrics.md`, then
`hack/verify/metrics.sh`.

## PR hygiene

- One change per PR; rebase onto upstream `main` (do not merge main in).
- Commit messages: describe what and why; no issue/PR numbers in commits.
- Disclose AI use in the PR description only; no AI co-author trailers.
- Only a human adds `Signed-off-by` for the DCO.

## Related skills

- [agents-md](../agents-md/SKILL.md) — refresh AGENTS.md files
- [review-crds](../review-crds/SKILL.md) — CRD convention review
- [detect-flaky-tests](../detect-flaky-tests/SKILL.md) — CI flake hunting
- [post-draft-review](../post-draft-review/SKILL.md) — draft PR review comments
