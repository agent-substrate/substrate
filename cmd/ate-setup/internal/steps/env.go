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

// Package steps holds the install and teardown operations that the shell
// installer implemented as bash functions. Each exported function corresponds
// to one of those and keeps its name in the [step] log line.
package steps

import (
	"context"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"go.ate.dev/substrate/cmd/ate-setup/internal/config"
	"go.ate.dev/substrate/cmd/ate-setup/internal/images"
	"go.ate.dev/substrate/cmd/ate-setup/internal/ko"
	"go.ate.dev/substrate/cmd/ate-setup/internal/kube"
	"go.ate.dev/substrate/cmd/ate-setup/internal/kustomize"
	"go.ate.dev/substrate/cmd/ate-setup/internal/log"
)

// Default timeouts for install and teardown waits. Most carry over from the
// --timeout values in the shell installer; bundled PostgreSQL was raised from
// the 60s rollout default to BootstrapTimeout.
const (
	NamespaceTimeout = 60 * time.Second
	// BootstrapTimeout covers the waits that default to 120s: the
	// podcertificate controller, bundled PostgreSQL, and the CSI drivers.
	// Pass it through Config.WaitTimeout, which lets --rollout-timeout
	// override it when set explicitly.
	BootstrapTimeout = 120 * time.Second
	// TrustBundleTimeout bounds the wait for the podcertificate controller's
	// first ClusterTrustBundles, shared across both bundles. The controller is
	// Ready before it has signed anything, so this covers its first pass over
	// the CA pools rather than a rollout. Config.WaitTimeout applies here too.
	TrustBundleTimeout = 300 * time.Second
	// DemoTimeout is longer because a cold cluster pays one-time costs on the
	// first ActorTemplate: downloading runsc, the first gVisor pod start, and
	// image pulls.
	DemoTimeout = 300 * time.Second
)

// Well-known namespaces.
const (
	// NamespaceAteSystem is the canonical control-plane namespace. It is the
	// default for Config.Namespace and the only value the checked-in manifests
	// under manifests/ate-install/ carry; steps address the installed control
	// plane through Env.Namespace rather than this constant.
	NamespaceAteSystem = "ate-system"
	NamespacePodCert   = "podcertificate-controller-system"
)

// imageResolver turns a manifest whose image references are ko:// import paths
// into one whose references are pullable. *ko.Runner builds and publishes them
// from source; *images.Prebuilt maps them onto an already-published release.
type imageResolver interface {
	ResolveBytes(ctx context.Context, manifest []byte) ([]byte, error)
}

// Env is the shared execution context for every step: resolved configuration
// plus the clients needed to act on the cluster.
type Env struct {
	Cfg  *config.Config
	Kube *kube.Client

	// resolver is created lazily. Steps that only apply static manifests must
	// work on a machine with no container registry credentials configured, and
	// the build-from-source resolver fails at construction without them.
	resolver imageResolver

	// dockerfileImages caches resolved Dockerfile image references by image
	// name so a multi-manifest deploy (e.g., router + egress) builds or pins
	// each Dockerfile image once.
	dockerfileImages map[string]string
}

// Namespace is the namespace the control plane is installed into. It is
// Config.Namespace, which defaults to NamespaceAteSystem.
func (e *Env) Namespace() string {
	if e.Cfg != nil && e.Cfg.Namespace != "" {
		return e.Cfg.Namespace
	}
	return NamespaceAteSystem
}

// RequireCanonicalNamespace refuses a relocated install for the steps that
// apply the checked-in manifests. Those manifests name ate-system literally,
// so proceeding would put the workloads there while this tool created their
// secrets and ConfigMaps somewhere else — an install that comes up far enough
// to look healthy and then fails on a missing envFrom source.
func (e *Env) RequireCanonicalNamespace(step string) error {
	if ns := e.Namespace(); ns != NamespaceAteSystem {
		return fmt.Errorf("%s cannot be used with ATE_NAMESPACE=%s: manifests/ate-install/ names %s literally; install into another namespace with a deployment that renders them, and use ate-setup only for the create steps", step, ns, NamespaceAteSystem)
	}
	return nil
}

// NewEnv connects to the cluster described by cfg.
func NewEnv(cfg *config.Config) (*Env, error) {
	client, err := kube.New(cfg.Kubeconfig, cfg.Context)
	if err != nil {
		return nil, err
	}
	return &Env{Cfg: cfg, Kube: client}, nil
}

// NewLocalEnv returns an Env with no Kubernetes client, for the publish
// commands, which build images and binaries without a cluster. Kube is nil, so
// a step that uses it must not run under such an Env.
func NewLocalEnv(cfg *config.Config) *Env {
	return &Env{Cfg: cfg}
}

// imageResolver returns the image resolver, creating it on first use.
func (e *Env) imageResolver() (imageResolver, error) {
	if e.resolver != nil {
		return e.resolver, nil
	}

	log.Stepf("images: %s", e.Cfg.Images.Describe())
	if e.Cfg.Images.IsPrebuilt() {
		e.resolver = images.NewPrebuilt(e.Cfg.Images, images.RemoteDigest)
		return e.resolver, nil
	}

	runner, err := ko.New(e.Cfg.Root, e.Cfg.KoEnv())
	if err != nil {
		return nil, err
	}
	e.resolver = runner
	return e.resolver, nil
}

// koRunner returns the resolver as the ko runner it is, for the steps that
// build an image rather than only resolve a reference to one. Building is not
// part of imageResolver because the pre-built resolver cannot do it:
// --image-repo names images someone else published, and the tag it installs
// need not correspond to anything in this checkout.
func (e *Env) koRunner() (*ko.Runner, error) {
	if e.Cfg.Images.IsPrebuilt() {
		return nil, fmt.Errorf("publishing images builds them from source, which --image-repo does not do; " +
			"drop it to build and push from this checkout")
	}
	resolver, err := e.imageResolver()
	if err != nil {
		return nil, err
	}
	runner, ok := resolver.(*ko.Runner)
	if !ok {
		return nil, fmt.Errorf("image resolver is %T, not a ko runner", resolver)
	}
	return runner, nil
}

// requireEnvoyDataplaneBuild checks for docker buildx before a deploy changes
// the cluster, when the deploy will build envoy-dataplane from source. A
// pre-built install, the agentgateway dataplane, and an install skipping both
// built-in gateways build nothing with docker.
func (e *Env) requireEnvoyDataplaneBuild(ctx context.Context) error {
	if e.Cfg.Images.IsPrebuilt() || e.Cfg.Router == config.RouterAgentgateway ||
		(e.Cfg.NoAtenetRouter && e.Cfg.NoAtenetEgress) {
		return nil
	}
	if err := images.CheckBuildx(ctx); err != nil {
		if ctx.Err() != nil {
			return err
		}
		return fmt.Errorf("%w\nOr install pre-built images with --image-repo and --image-tag", err)
	}
	return nil
}

// dockerfileImage returns the reference to install an image built from a
// Dockerfile rather than with ko, such as envoy-dataplane.
//
// A build from source builds contextDir with docker buildx and pushes it to
// KO_DOCKER_REPO. A pre-built install builds nothing: --image-repo installs
// images someone else published, and needs neither docker nor a registry to
// push to, so the image is pinned from REPO/name:TAG like every ko image.
// That only works if the repository holds it and can be read: releases
// publish it, but older releases and other mirrors may not.
func (e *Env) dockerfileImage(ctx context.Context, img images.DockerfileImage) (string, error) {
	if ref, ok := e.dockerfileImages[img.Name]; ok {
		return ref, nil
	}
	var ref string
	var err error
	if !e.Cfg.Images.IsPrebuilt() {
		ref, err = images.BuildDockerfileImage(ctx, e.Cfg.Root, e.Cfg.KODockerRepo, img.Name, e.Cfg.Path(img.Context), e.Cfg.KODefaultPlatforms, e.Cfg.DockerBuildFlags)
	} else {
		resolver, rErr := e.imageResolver()
		if rErr != nil {
			return "", rErr
		}
		prebuilt, ok := resolver.(*images.Prebuilt)
		if !ok {
			return "", fmt.Errorf("image resolver is %T, not a pre-built resolver", resolver)
		}
		ref, err = prebuilt.Pin(ctx, img.Name)
		if err != nil {
			return "", fmt.Errorf("%s is built from a Dockerfile, and the image repository has no readable copy; "+
				"build it from source by dropping --image-repo, or choose --atenet-dataplane=agentgateway, "+
				"which does not use it: %w", img.Name, err)
		}
	}
	if err != nil {
		return "", err
	}
	if e.dockerfileImages == nil {
		e.dockerfileImages = make(map[string]string)
	}
	e.dockerfileImages[img.Name] = ref
	return ref, nil
}

// ResolveAndApply resolves the images in a manifest path and applies the
// result. This is the run_ko apply of the shell scripts, split into its two
// real steps.
func (e *Env) ResolveAndApply(ctx context.Context, path string) error {
	manifest, err := e.ResolveManifest(ctx, path)
	if err != nil {
		return err
	}
	return e.Kube.ApplyBytes(ctx, manifest)
}

// ResolveManifest turns the ko:// references in a manifest path into pullable
// image references.
func (e *Env) ResolveManifest(ctx context.Context, path string) ([]byte, error) {
	manifest, err := kube.ReadPath(path)
	if err != nil {
		return nil, err
	}
	resolved, err := e.ResolveManifestBytes(ctx, manifest)
	if err != nil {
		return nil, fmt.Errorf("in %s: %w", path, err)
	}
	return resolved, nil
}

// ResolveManifestBytes resolves an in-memory manifest, such as kustomize output.
// Every manifest that deploys a substrate component passes through here, so
// this is also where each component gets its --preview argument.
func (e *Env) ResolveManifestBytes(ctx context.Context, manifest []byte) ([]byte, error) {
	resolver, err := e.imageResolver()
	if err != nil {
		return nil, err
	}
	manifest, err = injectPreviewArg(manifest, e.Cfg.PreviewGates)
	if err != nil {
		return nil, err
	}
	return resolver.ResolveBytes(ctx, manifest)
}

// ResolveAndApplyBytes resolves an in-memory manifest and applies the result.
func (e *Env) ResolveAndApplyBytes(ctx context.Context, manifest []byte) error {
	resolved, err := e.ResolveManifestBytes(ctx, manifest)
	if err != nil {
		return err
	}
	return e.Kube.ApplyBytes(ctx, resolved)
}

// Kustomize renders an overlay directory under the repository root.
func (e *Env) Kustomize(overlay string) ([]byte, error) {
	return kustomize.Build(e.Cfg.Path(overlay))
}

// EnsureAteSystemNamespace creates the control-plane namespace and waits for it
// to go Active. Every deploy path starts here so that RBAC, ConfigMaps, and
// workloads have somewhere to land.
//
// The canonical namespace comes from the checked-in manifest, which carries
// labels of its own and stays the source of truth for it. Any other namespace
// is created plainly, because that manifest names ate-system literally.
func (e *Env) EnsureAteSystemNamespace(ctx context.Context) error {
	ns := e.Namespace()
	if existing, err := e.Kube.Typed.CoreV1().Namespaces().Get(ctx, ns, metav1.GetOptions{}); err == nil && existing.Status.Phase == corev1.NamespaceTerminating {
		if err := e.Kube.WaitDeleted(ctx, schema.GroupVersionKind{Version: "v1", Kind: "Namespace"}, "", ns, e.Cfg.WaitTimeout(BootstrapTimeout)); err != nil {
			return err
		}
	}
	if ns == NamespaceAteSystem {
		if err := e.Kube.ApplyPath(ctx, e.Cfg.Manifest("ate-system-namespace.yaml")); err != nil {
			return err
		}
	} else if err := e.Kube.EnsureNamespace(ctx, ns); err != nil {
		return err
	}
	return e.Kube.WaitNamespaceActive(ctx, ns, NamespaceTimeout)
}

// RequireKind fails a step that only makes sense on a local Kind cluster.
func (e *Env) RequireKind(what string) error {
	if !e.Cfg.Kind {
		return fmt.Errorf("%s is only supported for Kind installations; re-run with --kind", what)
	}
	return nil
}
