// Copyright 2026 The Agent Substrate Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package images decides where ate-setup gets container images from.
//
// The manifests name images as ko:// import paths, which ko builds and
// publishes on every install. That needs a checkout, a Go toolchain, and a
// registry to push to. Installing an already-published release instead means
// mapping those same references onto images that exist, which is what Source
// describes and Prebuilt performs.
package images

import (
	"fmt"
	"path"
	"slices"
	"strings"
)

// ModulePath is this repository's module path. A ko:// reference is it joined
// with a component's package.
const ModulePath = "go.ate.dev/substrate"

// Components is every package the installer can deploy a published image for,
// as an import path within the module.
//
// The list is closed on purpose. A reference that is not in it names something
// this build has no published image for, and failing beats guessing at a name
// that was never pushed. TestComponentsCoverTheManifests keeps it in step with
// the manifests, which is half of it: a new component also has to be published
// under the same repository and tag as the rest before a pre-built install can
// use it, and a release publishes it only once it is added to released.
var Components = []string{
	"cmd/ate-bootstrap",
	"cmd/ate-idp-server",
	"cmd/ateapi",
	"cmd/atecontroller",
	"cmd/atelet",
	"cmd/atenet",
	"cmd/ateworker-gvisor",
	"cmd/ateworker-microvm",
	"cmd/benchmarking/isolate/fake-atelet",
	"cmd/benchmarking/isolate/fake-workersync",
	"cmd/credential-provider/kubernetes-secrets",
	"cmd/objectstore-plugin",
	"cmd/podcertcontroller",
	"demos/counter",
	"demos/egress",
	"demos/multi-template/fspersist",
	"demos/sandbox",
}

// ChartOnly are the Components that only the Helm chart runs, so that no
// manifest names them. ate-bootstrap is the bootstrap Job of charts/substrate.
var ChartOnly = []string{
	"cmd/ate-bootstrap",
}

// released is the allowlist of Components a release publishes. A component is
// published only after it is added here, so one added to Components stays out
// of releases until it is added here in review. A pre-built install still
// looks an unlisted image up in its registry; if the lookup fails, the error
// says releases do not publish it.
var released = []string{
	"cmd/ate-bootstrap",
	"cmd/ate-idp-server",
	"cmd/ateapi",
	"cmd/atecontroller",
	"cmd/atelet",
	"cmd/atenet",
	"cmd/ateworker-gvisor",
	"cmd/ateworker-microvm",
	"cmd/credential-provider/kubernetes-secrets",
	"cmd/objectstore-plugin",
	"cmd/podcertcontroller",
}

// releasedTools is the allowlist of packages a release publishes as images
// although no manifest deploys them. The kubectl-ate CLI is one: Helm-based
// installs run its `admin make-ca-pool` and `admin make-jwt-pool` subcommands
// from a bootstrap Job, which otherwise has to download the release binary
// from GitHub at install time, an egress that air-gapped clusters cannot
// make. An entry here is looked up by nothing under --image-repo, since the
// manifests never name it.
var releasedTools = []string{
	"cmd/kubectl-ate",
}

// ReleaseComponents returns the Components a release publishes, plus the
// releasedTools.
func ReleaseComponents() []string {
	return append(slices.Clone(released), releasedTools...)
}

// DockerfileImage is an image built from a Dockerfile with docker buildx
// rather than with ko.
type DockerfileImage struct {
	// Name is the image name under the repository.
	Name string
	// Context is the build context, relative to the repository root.
	Context string
}

// EnvoyDataplane is the image the envoy router and egress gateways run.
var EnvoyDataplane = DockerfileImage{Name: "envoy-dataplane", Context: "cmd/dataplane/envoy"}

// releasedDockerfiles is the allowlist of DockerfileImages a release
// publishes, the counterpart of released.
var releasedDockerfiles = []DockerfileImage{EnvoyDataplane}

// ReleaseDockerfileImages returns the DockerfileImages a release publishes.
func ReleaseDockerfileImages() []DockerfileImage { return slices.Clone(releasedDockerfiles) }

// IsReleased reports whether a release publishes pkg.
func IsReleased(pkg string) bool {
	return slices.Contains(released, pkg) || slices.Contains(releasedTools, pkg)
}

// KoReference is the ko:// reference the manifests name pkg by.
//
// ko resolves a manifest reference as written, so a "./"-relative import path
// works there too. Naming packages in full is this repository's convention
// rather than ko's rule, and only the full form maps to an image here:
// TestComponentsCoverTheManifests holds the convention, and a reference spelled
// any other way fails the install rather than resolving.
func KoReference(pkg string) string { return "ko://" + ModulePath + "/" + pkg }

// ImageName is the image name pkg is published under: the last element of the
// import path, which is ko's --base-import-paths naming. ko lowercases it as
// well, which changes nothing while every package here already is.
//
// This only describes reality because every ko invocation asks for that
// naming: internal/ko passes the flag. ko's own default appends an md5 of the full import path, which
// nothing here can reproduce, so a build that loses the flag publishes images
// no --image-repo install can find.
func ImageName(pkg string) string { return path.Base(pkg) }

// Source describes where images come from.
//
// The zero value builds and publishes them from source with ko. Setting Repo
// switches to images already published in a registry, and ko is never invoked.
type Source struct {
	// Repo is the registry path holding the component images, without a
	// trailing slash, e.g. "registry.example.com/substrate".
	Repo string
	// Tag is the tag every component image carries. Releases tag all
	// components together, so one tag covers the set.
	Tag string
}

// IsPrebuilt reports whether images should be pulled rather than built.
func (s Source) IsPrebuilt() bool { return s.Repo != "" }

// TagWithoutDigest returns Tag without its optional @sha256 digest.
func (s Source) TagWithoutDigest() string {
	tag, _, _ := strings.Cut(s.Tag, "@")
	return tag
}

// Describe renders the source for the install log.
func (s Source) Describe() string {
	if !s.IsPrebuilt() {
		return "built from source with ko"
	}
	return fmt.Sprintf("pre-built from %s, tag %s", s.Repo, s.Tag)
}
