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

// Package imageprovider verifies end-to-end actor execution through the
// node-local ImageProviderPlugin (using the in-tree standalone Nydus fusedev
// plugin) and plain-OCI fallback to atelet's built-in image cache.
package imageprovider

import (
	"context"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/e2e"
	"go.ate.dev/substrate/internal/preview"
	"go.ate.dev/substrate/internal/resources"
	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// TestImageProviderNydus exercises the ImageProviderPlugin preview gate on
// whichever sandbox class E2E_SANDBOX_CLASS selects (gVisor or microVM):
//  1. A Nydus RAFS v6 image is prepared through image-provider-nydus, serves
//     requests on cold start, and keeps serving after suspend and resume.
//  2. A plain OCI image is declined by image-provider-nydus and falls back to
//     atelet's built-in image cache cleanly.
//
// Setup (kind):
//
//	ATE_PREVIEW=ImageProviderPlugin go run ./cmd/ate-setup --kind deploy ate-system --credential-provider='{"name":"k8s.io"}'
//	hack/setup-image-provider-nydus-kind.sh
//	hack/run-e2e-kind.sh ./internal/e2e/suites/imageprovider -v -args --no-color --preview=ImageProviderPlugin
func TestImageProviderNydus(t *testing.T) {
	e2e.RequirePreview(t, preview.GateImageProviderPlugin)

	env, err := e2e.CheckEnv("KO_DOCKER_REPO")
	if err != nil {
		t.Fatalf("CheckEnv failed: %v", err)
	}
	koRepo := env["KO_DOCKER_REPO"]
	ctx := context.Background()
	clients := e2e.GetClients()

	// Verify the standalone Nydus plugin DaemonSet is installed and ready.
	ds, err := clients.K8s.AppsV1().DaemonSets("ate-system").Get(ctx, "image-provider-nydus", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get daemonset/image-provider-nydus in ate-system: %v", err)
	}
	if ds.Status.NumberReady == 0 || ds.Status.NumberReady < ds.Status.DesiredNumberScheduled {
		t.Fatalf("daemonset/image-provider-nydus ready = %d/%d, want all pods ready",
			ds.Status.NumberReady, ds.Status.DesiredNumberScheduled)
	}

	atespace, plainTmpl := e2e.DeployProbe(t, "imageprovider", e2e.WithoutGoldenSnapshot())

	nydusImage := os.Getenv("E2E_NYDUS_IMAGE")
	if nydusImage == "" {
		nydusImage = strings.TrimRight(koRepo, "/") + "/e2e-nydus-probe:latest"
	}
	nydusImage, nydusDigest := pinImageDigest(t, ctx, nydusImage)

	nydusTmpl := proto.Clone(plainTmpl).(*ateapi.ActorTemplate)
	nydusTmpl.Metadata = &ateapi.ResourceMetadata{
		Atespace: atespace,
		Name:     "probe-nydus",
	}
	nydusTmpl.Containers[0].Image = nydusImage
	if _, err := clients.SubstrateAPI.CreateActorTemplate(ctx, &ateapi.CreateActorTemplateRequest{
		ActorTemplate: nydusTmpl,
	}); err != nil {
		t.Fatalf("CreateActorTemplate %q: %v", nydusTmpl.GetMetadata().GetName(), err)
	}
	t.Cleanup(func() {
		_, _ = clients.SubstrateAPI.DeleteActorTemplate(ctx, &ateapi.DeleteActorTemplateRequest{
			ActorTemplate: &ateapi.ObjectRef{Atespace: atespace, Name: nydusTmpl.GetMetadata().GetName()},
		})
	})

	rc, err := e2e.NewRouterClient(t, ctx)
	if err != nil {
		t.Fatalf("NewRouterClient: %v", err)
	}
	defer rc.Close()

	t.Run("nydus lazy stream and suspend-resume", func(t *testing.T) {
		ref := &ateapi.ObjectRef{Atespace: atespace, Name: "nydus-actor"}
		if _, err := clients.SubstrateAPI.CreateActor(ctx, &ateapi.CreateActorRequest{Actor: &ateapi.Actor{
			Metadata:      &ateapi.ResourceMetadata{Atespace: ref.Atespace, Name: ref.Name},
			ActorTemplate: &ateapi.ObjectRef{Atespace: atespace, Name: nydusTmpl.GetMetadata().GetName()},
		}}); err != nil {
			t.Fatalf("CreateActor %q: %v", ref.Name, err)
		}
		t.Cleanup(func() {
			_, _ = clients.SubstrateAPI.DeleteActor(ctx, &ateapi.DeleteActorRequest{Actor: ref})
		})

		if _, err := e2e.ResumeActorAwaitCapacity(t, ctx, clients, &ateapi.ResumeActorRequest{Actor: ref}); err != nil {
			t.Fatalf("ResumeActor %q: %v", ref.Name, err)
		}
		assertProbeHealthy(t, ctx, rc, ref)
		assertNydusPrepared(t, ctx, clients, nydusDigest)

		suspended, err := clients.SubstrateAPI.SuspendActor(ctx, &ateapi.SuspendActorRequest{Actor: ref})
		if err != nil {
			t.Fatalf("SuspendActor %q: %v", ref.Name, err)
		}
		if got := suspended.GetActor().GetStatus().GetState(); got != ateapi.ActorState_ACTOR_STATE_SUSPENDED {
			t.Fatalf("SuspendActor %q: state %v, want %v", ref.Name, got, ateapi.ActorState_ACTOR_STATE_SUSPENDED)
		}

		if _, err := e2e.ResumeActorAwaitCapacity(t, ctx, clients, &ateapi.ResumeActorRequest{Actor: ref}); err != nil {
			t.Fatalf("ResumeActor %q after suspend: %v", ref.Name, err)
		}
		assertProbeHealthy(t, ctx, rc, ref)
	})

	t.Run("plain OCI fallback to image cache", func(t *testing.T) {
		ref := &ateapi.ObjectRef{Atespace: atespace, Name: "fallback-actor"}
		if _, err := clients.SubstrateAPI.CreateActor(ctx, &ateapi.CreateActorRequest{Actor: &ateapi.Actor{
			Metadata:      &ateapi.ResourceMetadata{Atespace: ref.Atespace, Name: ref.Name},
			ActorTemplate: &ateapi.ObjectRef{Atespace: atespace, Name: plainTmpl.GetMetadata().GetName()},
		}}); err != nil {
			t.Fatalf("CreateActor %q: %v", ref.Name, err)
		}
		t.Cleanup(func() {
			_, _ = clients.SubstrateAPI.DeleteActor(ctx, &ateapi.DeleteActorRequest{Actor: ref})
		})

		if _, err := e2e.ResumeActorAwaitCapacity(t, ctx, clients, &ateapi.ResumeActorRequest{Actor: ref}); err != nil {
			t.Fatalf("ResumeActor %q: %v", ref.Name, err)
		}
		assertProbeHealthy(t, ctx, rc, ref)
	})
}

func assertProbeHealthy(t *testing.T, ctx context.Context, rc *e2e.RouterClient, ref *ateapi.ObjectRef) {
	t.Helper()
	resp, err := rc.Do(ctx, http.MethodGet, resources.ActorRef{Atespace: ref.Atespace, Name: ref.Name}, "/healthz", nil)
	if err != nil {
		t.Fatalf("GET /healthz: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /healthz: status %d, body %q", resp.StatusCode, string(body))
	}
}

// assertNydusPrepared verifies that image-provider-nydus logged a "Prepared image"
// event for digest, confirming the actor's image was served by the plugin rather
// than silently falling back to image-cache.
func assertNydusPrepared(t *testing.T, ctx context.Context, clients *e2e.Clients, digest string) {
	t.Helper()
	pods, err := clients.K8s.CoreV1().Pods("ate-system").List(ctx, metav1.ListOptions{
		LabelSelector: "app=ate-image-provider",
	})
	if err != nil {
		t.Fatalf("list image-provider pods: %v", err)
	}
	wantDigest := "digest=" + digest
	for _, pod := range pods.Items {
		raw, err := clients.K8s.CoreV1().Pods("ate-system").GetLogs(pod.Name, &corev1.PodLogOptions{
			Container: "image-provider",
		}).DoRaw(ctx)
		if err != nil {
			continue
		}
		for _, line := range strings.Split(string(raw), "\n") {
			if strings.Contains(line, "Prepared image") &&
				strings.Contains(line, "provider=nydus") &&
				strings.Contains(line, wantDigest) {
				return
			}
		}
	}
	t.Fatalf("image-provider-nydus logged no \"Prepared image\" event for %s", wantDigest)
}

// pinImageDigest resolves a tagged image ref to a digest-pinned ref, which
// ActorTemplate validation requires, and returns both the pinned ref and digest.
func pinImageDigest(t *testing.T, ctx context.Context, imageRef string) (string, string) {
	t.Helper()
	if d, err := name.NewDigest(imageRef); err == nil {
		return imageRef, d.DigestStr()
	}
	var parseOpts []name.Option
	if strings.HasPrefix(imageRef, "localhost:") || strings.HasPrefix(imageRef, "127.0.0.1:") {
		parseOpts = append(parseOpts, name.Insecure)
	}
	ref, err := name.ParseReference(imageRef, parseOpts...)
	if err != nil {
		t.Fatalf("parse nydus image ref %q: %v", imageRef, err)
	}
	desc, err := remote.Head(ref, remote.WithContext(ctx), remote.WithAuthFromKeychain(authn.DefaultKeychain))
	if err != nil {
		t.Fatalf("resolve digest for %q: %v", imageRef, err)
	}
	return ref.Context().Digest(desc.Digest.String()).String(), desc.Digest.String()
}
