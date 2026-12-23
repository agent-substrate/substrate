# Releasing Substrate

A release is a `vX.Y.Z` tag, or `vX.Y.Z-rc.N` for a release candidate, with container images in `ghcr.io/agent-substrate/substrate`, the Helm chart `oci://ghcr.io/agent-substrate/substrate/charts/substrate`, and a GitHub release whose notes are generated from the merged pull requests. How the notes are generated, and how to label and title a pull request for them, is in [Release notes](release-notes.md).

## Who may release

Pushing a `vX.Y.Z` or `vX.Y.Z-PRERELEASE` tag publishes that commit's images to `ghcr.io/agent-substrate/substrate` and creates a release, under the repository's token. Whoever can push such a tag can therefore publish images for any commit. Only release managers may push one.

A tag ruleset on `agent-substrate/substrate` that restricts creating, updating, and deleting `v[0-9]*` tags to release managers enforces this for tag pushes. An organization admin maintains it, and it has to be in place before the first release that publishes images.

The ruleset limits tag pushes only. Anyone with write access can still publish images: they can start this workflow from the Actions tab, from any branch, and publish or overwrite the images of a tag whose release is still a draft, and a workflow on a branch they push can request `packages: write` as well. Once a tag's release is published, this workflow publishes nothing for it.

## Release branches

Releases should always be made from a release branch, named `release-X.Y`. Before tagging the first release candidate, land at least one commit unique to `release-X.Y` (such as an initial branch-cut commit or a cherry-pick) so release tags do not appear in `main`'s history.

When cutting `release-X.Y`, also tag `main` with `vX.(Y+1).0-dev` (an annotated tag on the first commit after the branch point). This keeps `git describe` (`vX.(Y+1).0-dev-<N>-g<sha>`) and Go pseudo-versions on `main` pointing at the next minor release and lets the nightly workflow derive the next minor version automatically. `release.yaml` ignores `*-dev` tags and `upgrade-e2e`'s `pick-from.sh` skips them, so pushing `vX.(Y+1).0-dev` does not publish a release or affect upgrade tests.

## Cut a release

```mermaid
flowchart TD
    merge["PR merged to release-X.Y"]
    ci["CI + upgrade-e2e"]
    cut["cut-release.sh"]
    images["release.yaml: images"]
    draft["release.yaml: draft + binaries"]
    publish["Edit notes and publish"]

    merge --> ci
    ci -->|green| cut
    cut -->|"push vX.Y.Z[-rc.N] tag"| images
    images --> draft
    draft --> publish
```

1. Tag the release branch head with [`hack/release/cut-release.sh`](../../hack/release/cut-release.sh):

   ```sh
   hack/release/cut-release.sh --dry-run v1.1.0-rc.1 release-1.1   # vet only
   hack/release/cut-release.sh v1.1.0-rc.1 release-1.1             # vet, confirm, and push tag
   ```

   The script checks that the version is `vX.Y.Z` or `vX.Y.Z-rc.N`, matches `release-X.Y`, is not an ancestor of `main`, and follows existing tag ordering without duplicating a tag or release. It refuses to reuse a tagged commit for a new release candidate or a newer patch, while allowing a final `vX.Y.Z` to tag the same commit as its `vX.Y.Z-rc.N`. It also requires completed, passing `CI` (`ci / run-tests`, `ci / verify`, `ci / e2e-test`, or the unprefixed names from `pr-workflow` on earlier release branches) and `upgrade-e2e` (`Plan upgrade lanes` and every `Upgrade e2e (<lane>, <sandbox>)` job that ran) check suites on the branch head. After confirmation, it fetches the branch head, checks it has not moved, creates an annotated tag, and pushes it using your `git` credentials.

   Pushing the tag starts the [`release`](../../.github/workflows/release.yaml) workflow, which does two things in order:
   1. The `images` job runs `ate-setup publish release-images`, which builds every release image for `linux/amd64` and `linux/arm64`, pushes it to `ghcr.io/agent-substrate/substrate/<image>:<tag>`, and then checks that every tag names the image just pushed, for both platforms. The ko images and `envoy-dataplane`, built from its Dockerfile with `docker buildx`, all cross-compile for arm64 without emulation. After the images, the job runs [`publish-charts.sh`](../../.github/scripts/release/publish-charts.sh), which packages `charts/substrate` with the chart version `X.Y.Z-preview` and the appVersion `vX.Y.Z`, and pushes it to `oci://ghcr.io/agent-substrate/substrate/charts`. A chart version that the registry already holds is not pushed again, unless the run sets overwrite.
   2. Once the images are verified, the `draft` job builds the `kubectl-ate` binaries with `ate-setup publish release-binaries`, then runs [`hack/release/draft-release.sh`](../../hack/release/draft-release.sh), which creates a draft release, and attaches the binaries to it. The notes cover every change since the previous `vX.Y.Z` release, except pull requests that release already shipped as cherry-picks, say where the release images are published and link to the list below, give the command that installs them, give the steps to check and install `kubectl-ate`, and end with a list of committers. A release candidate is marked as a prerelease.

   If the `images` job or the binary build fails, no draft is created. If attaching the binaries fails, the draft exists without them. Either way, fix the cause and run the workflow again from the Actions tab with the tag as input.
2. Edit the draft:
   - Write a summary at the top.
   - Rewrite each breaking change with its upgrade step, and summarize any upgrade notes.
   - Optionally, group the feature sections under one `## Features` heading.
   - Remove Other Changes entries users do not need, and move entries that landed in the wrong section.
3. Publish the release.

If the workflow did not run, start it from the Actions tab with the tag as input, or run the script with an authenticated `gh` that has write access to the repository:

```sh
hack/release/draft-release.sh --dry-run v0.3.0   # print the notes only
hack/release/draft-release.sh v0.3.0             # create the draft
```

The script never modifies a release that already exists.

To preview the notes before tagging, run the dry run with the tag you plan to push. If the tag does not exist yet, the notes run up to `origin/main` in your clone, which must already be in the repository.

## Release images

A release publishes `ate-idp-server`, `ateapi`, `atecontroller`, `atelet`, `atenet`, `ateworker-gvisor`, `ateworker-microvm`, `kubernetes-secrets` (the Kubernetes Secrets credential provider), `objectstore-plugin`, and `podcertcontroller` (`images.ReleaseComponents` in [`cmd/ate-setup/internal/images`](../../cmd/ate-setup/internal/images/images.go)), plus `envoy-dataplane` from [`cmd/dataplane/envoy`](../../cmd/dataplane/envoy), as `ghcr.io/agent-substrate/substrate/<image>:<tag>`. The object storage plugin ships with releases until it moves out of this repository.

Both lists are allowlists in `images.go`: `released` for the ko images and `releasedDockerfiles` for the images built from a Dockerfile. A new image is not published until a pull request adds it there, so publishing an image is always an explicit, reviewed change.

It leaves out the demos and the benchmarking fakes, which an install deploys only when asked to. An install that needs them has to take them from another registry, or build them from source. `ate-setup --image-repo` looks those images up like any other; if one is missing, the error says releases do not publish it.

Tags that begin `vX.Y.Z` start the workflow. `ate-setup` refuses any version that is not `vX.Y.Z` or `vX.Y.Z-PRERELEASE` before building, so a tag like `v1.2.3foo` publishes nothing.

Only `agent-substrate/substrate` publishes images. In a fork the `images` job is skipped, since GitHub bills package storage to the fork's owner, and the draft is created without them.

A rerun builds nothing if every image already exists for the tag on both platforms. An incomplete set, left by a failed run, is rebuilt in full. To rebuild and replace a complete set, run the workflow manually with `overwrite` checked. Replacing images changes their digests, so once the tag has a published (non-draft) release the `images` job publishes nothing and fails, with or without `overwrite`.

To test the image build without publishing anything, for example in a fork, run the workflow manually with `dry_run_images` checked. The images and the chart are pushed to a registry that exists only inside the job, and the images are checked there. No draft is created.

GitHub creates a new package as private. After the first release that adds an image, an owner of the `agent-substrate` organization must make the package public in its package settings, otherwise `ate-setup --image-repo` cannot read it without credentials.

To publish images by hand, check out the tag in a clean clone, log in to the registry with `docker login`, and run:

```sh
VERSION=v0.3.0 KO_DEFAULTPLATFORMS=linux/amd64,linux/arm64 \
  go run ./cmd/ate-setup publish release-images --ko-docker-repo <registry path>
```

The images are built from the work tree, so it must hold the tag and nothing else. The build needs Go, `ko` (which `ate-setup` runs from `hack/tools/ko`), and `docker buildx` for `envoy-dataplane`. A multi-platform push needs a builder that supports it, such as one made with `docker buildx create --driver docker-container --use`; the default `docker` driver supports it only with the containerd image store.

## Release chart

After the images, the `images` job publishes `charts/substrate` as `oci://ghcr.io/agent-substrate/substrate/charts/substrate`. The chart has the chart version `X.Y.Z-preview` and the appVersion `vX.Y.Z`, so its image tags default to the images of the release. A release candidate `vX.Y.Z-rc.N` gives `X.Y.Z-rc.N-preview`. The `-preview` suffix marks the chart as not stable, and it is dropped when the chart is. The chart in `charts/` keeps version 0.1.0; [`publish-charts.sh`](../../.github/scripts/release/publish-charts.sh) sets the versions when it packages it. `examples/substrate-dev` is not published.

A rerun skips a chart version that the registry already holds. With `overwrite` checked, it replaces it. Once the tag has a published release, the job publishes no chart, as for the images. A dry run pushes the chart to the registry inside the job.

As with the images, an owner of the `agent-substrate` organization must make the chart package public after the first release that publishes it, otherwise `helm install` cannot pull it without credentials.

To publish the chart by hand, check out the tag in a clean clone, log in to the registry with `helm registry login`, and run:

```sh
VERSION=v0.3.0 CHART_REPO=oci://<registry>/<path> .github/scripts/release/publish-charts.sh
```

## Release binaries

The `draft` job attaches `kubectl-ate` for `linux/amd64`, `linux/arm64`, `darwin/amd64`, and `darwin/arm64`, as raw binaries named `kubectl-ate-<os>-<arch>`, each with a `<name>.sha256` file. There is no Windows build. The binaries are static (`CGO_ENABLED=0`) and stamped with the tag, the commit, and the commit time, which `kubectl ate --version` prints.

Only `agent-substrate/substrate` attaches binaries; a fork's draft has none. A rerun replaces the binaries only while the release is still a draft.

To check and install one:

```sh
shasum -a 256 -c kubectl-ate-linux-amd64.sha256
install -m 0755 kubectl-ate-linux-amd64 ~/.local/bin/kubectl-ate
```

To build them by hand, check out the tag in a clean clone and run:

```sh
VERSION=v0.3.0 go run ./cmd/ate-setup publish release-binaries
```

## Nightly builds

The [`nightly`](../../.github/workflows/nightly.yaml) workflow publishes automated nightly container images and `kubectl-ate` binaries from `main` for early preview testing (`#4531`). Active `release-X.Y` branches do not publish nightlies.

- **Version format:** `vX.Y.0-nightly.YYYYMMDD.g<short-sha>`, derived from the `vX.Y.0-dev` tag on `main` (falling back to the highest `release-X.(Y-1)` branch + 1 minor if `main` has not been tagged yet). This is valid semver (`v1.1.x` < `v1.2.0-dev` < `v1.2.0-nightly.YYYYMMDD.g<sha>` < `v1.2.0-preview` < `v1.2.0-rc.1` < `v1.2.0`), valid as an OCI image tag, stays distinct from local dev builds and Helm `-preview` charts, and supports same-day reruns.
- **No `v*` git tags:** Nightlies publish image tags to `ghcr.io/agent-substrate/substrate/<image>:<version>` and upload `kubectl-ate` binaries to a rolling `nightly` GitHub pre-release. No `v*` git tags are created, avoiding Go module proxy permanence, `release.yaml` triggers, and `upgrade-e2e` tag-scan interference.
- **Schedule & quality gate:** Runs daily at `07:00 UTC` (~1.5h after `upgrade-e2e`'s `05:23 UTC` cron). `.github/scripts/nightly/plan-nightly.sh` walks back from `main`'s head and picks the newest commit where both `CI` (`ci / run-tests`, `ci / verify`, `ci / e2e-test`) and `upgrade-e2e` passed; if none of the last 25 commits is green, publication is skipped.
- **Enabling:** The workflow is off until a maintainer sets the `NIGHTLY_ENABLED` repository variable to `true`. Until then the schedule does nothing and manual runs can only dry run. Real publishes only ever run from `main`.
- **Support & upgrade expectations:** Nightly builds are **ephemeral / best-effort** (even for GA surfaces), with no version-skew or rollback guarantees. Use fresh test clusters rather than upgrading existing clusters (`ate-setup`'s `upgradepolicy` continues to accept only `vX.Y.Z` and `vX.Y.Z-rc.N`). Unstable APIs and behavioral changes on `main` must still stay behind preview gates.
- **30-day retention (do not pin):** After each successful publish, `.github/scripts/nightly/prune-images.sh` deletes nightly GHCR image versions older than **30 days** (based on the newest `YYYYMMDD` date in the version's nightly tags) while keeping at least the 5 most recent nightly versions per package. Before deleting an expired nightly, the pruner inspects all protected tagged versions (formal releases, RCs, and kept nightlies), deletes unreferenced untagged per-platform child manifests (`amd64`/`arm64`, attestations) first, and deletes the index last (failing closed on unreadable or empty protected manifests). To preview pruning without publishing (including before enabling `NIGHTLY_ENABLED`), run `nightly` manually on `main` with `prune_dry_run: true`. Note that the repository's `GITHUB_TOKEN` requires **Admin** access to each published GHCR package to delete versions (granted automatically for packages first pushed by a workflow in this repo). Customers or long-lived clusters must not pin to nightly tags; formal release tags (`vX.Y.Z`, `-rc.N`) are never touched.
- **Testing in a fork:** Trigger the `nightly` workflow manually with `dry_run_images: true` from any branch to build and verify all nightly images against an ephemeral in-job registry without publishing anything (the CI gate is skipped for dry runs).
