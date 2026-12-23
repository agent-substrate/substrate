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

// Package combinedvolumes exercises the three volume sources -- image volumes,
// durable dirs, and external volumes -- mounted together on a single actor,
// along with the mount semantics they share, against a live cluster.
package combinedvolumes

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/empty"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/tarball"
	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/e2e"
	"go.ate.dev/substrate/internal/preview"
	"go.ate.dev/substrate/internal/resources"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	atespace = "combinedvolumes"

	// mountPath must not collide with anything the probe's own image ships.
	mountPath = "/mnt/ate-image-volume"
	// mountPathAlias is a second mount of the same image volume: one volume
	// may be mounted at multiple paths.
	mountPathAlias = "/mnt/ate-image-volume-alias"

	// The scratch durable-dir volume is mounted at both of these paths; a
	// write through one must be readable through the other.
	scratchPathA = "/mnt/ate-scratch-a"
	scratchPathB = "/mnt/ate-scratch-b"

	// The external (CSI-backed) volume is mounted at both of these paths.
	// Unlike the durable dir it is provisioned per actor and detached on
	// suspend, so it must come back attached once and visible at both.
	extVolume   = "external"
	extPathA    = "/mnt/ate-external-a"
	extPathB    = "/mnt/ate-external-b"
	extCapacity = 1 << 30

	// probeWrittenContent is the fixed string the probe's /writefile writes.
	probeWrittenContent = "written by probe"

	payloadName    = "payload.txt"
	payloadContent = "delivered by an image volume"
	// shadowedName is written by two layers; the upper one must win.
	shadowedName    = "shadowed.txt"
	shadowedContent = "from the middle layer"
	// deletedName is shipped by the bottom layer and whited out by the top.
	deletedName = "deleted.txt"

	// postSnapshotName is written after the last snapshot was taken, so a
	// revert's effect on a volume shows up as whether it still exists.
	postSnapshotName = "post-snapshot.txt"
)

const probeName = e2e.ProbeName

// tarLayer builds a layer from a set of paths to contents. A path whose base
// name starts with ".wh." is an OCI whiteout for the same-named lower path.
func tarLayer(t *testing.T, files map[string]string) v1.Layer {
	t.Helper()

	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	for name, body := range files {
		if err := tw.WriteHeader(&tar.Header{Name: name, Mode: 0o444, Size: int64(len(body))}); err != nil {
			t.Fatalf("writing tar header for %q: %v", name, err)
		}
		if _, err := tw.Write([]byte(body)); err != nil {
			t.Fatalf("writing tar body for %q: %v", name, err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatalf("closing tar: %v", err)
	}

	layer, err := tarball.LayerFromOpener(func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(buf.Bytes())), nil
	})
	if err != nil {
		t.Fatalf("building layer: %v", err)
	}
	return layer
}

// buildFixtureImage pushes a three-layer image and returns its digest-pinned
// reference.
func buildFixtureImage(t *testing.T, repo string) string {
	t.Helper()

	img, err := mutate.AppendLayers(empty.Image,
		tarLayer(t, map[string]string{
			payloadName:  "from-the-bottom-layer",
			shadowedName: "from-the-bottom-layer",
			deletedName:  "should-not-survive",
		}),
		tarLayer(t, map[string]string{shadowedName: shadowedContent}),
		tarLayer(t, map[string]string{
			payloadName:          payloadContent,
			".wh." + deletedName: "",
		}),
	)
	if err != nil {
		t.Fatalf("appending layers: %v", err)
	}

	// A unique tag per run: some registries refuse to overwrite an existing
	// tag. The returned reference is digest-pinned, so the tag itself is
	// throwaway.
	ref := fmt.Sprintf("%s/e2e-combinedvolumes-fixture:%d", strings.TrimSuffix(repo, "/"), time.Now().UnixNano())
	tag, err := name.ParseReference(ref, name.Insecure)
	if err != nil {
		t.Fatalf("parsing %q: %v", ref, err)
	}
	// The default keychain reads the local docker config, so the push works
	// against an authenticated registry (a GKE dev cluster's gcr.io) as well
	// as CI's anonymous kind registry.
	if err := remote.Write(tag, img, remote.WithAuthFromKeychain(authn.DefaultKeychain)); err != nil {
		t.Fatalf("pushing %q: %v", ref, err)
	}

	digest, err := img.Digest()
	if err != nil {
		t.Fatalf("computing digest: %v", err)
	}
	return fmt.Sprintf("%s@%s", tag.Context().Name(), digest)
}

// externalVolumeClassOrEmpty returns the configured ExternalVolumeClass if
// external volumes are enabled and the class is registered, and "" if not.
// External volumes are a preview feature and the CSI driver is optional, so
// either missing drops the external volume from the template instead of
// failing every test in the suite. The exception is a missing class with the
// gate on when e2e.ExternalVolumeClassRequired (CI or
// REQUIRE_EXTERNAL_VOLUME_CLASS): that fails the test, so the external-volume
// cases cannot pass by skipping.
func externalVolumeClassOrEmpty(ctx context.Context, t *testing.T, clients *e2e.Clients) string {
	t.Helper()

	if !e2e.PreviewEnabled(preview.GateExternalVolumes) {
		t.Logf("preview gate %q is not enabled; the external-volume cases will be skipped", preview.GateExternalVolumes)
		return ""
	}
	if _, err := clients.SubstrateAPI.GetExternalVolumeClass(ctx, &ateapi.GetExternalVolumeClassRequest{
		ExternalVolumeClass: &ateapi.ObjectRef{Name: e2e.ExternalVolumeClass},
	}); err != nil {
		if status.Code(err) == codes.NotFound {
			if e2e.ExternalVolumeClassRequired() {
				t.Fatalf("ExternalVolumeClass %q not found; register it with `go run ./cmd/ate-setup --kind setup csi nfs` (with ExternalVolumes enabled on ate-api-server) or pass --external-volume-class. This is fatal because CI or REQUIRE_EXTERNAL_VOLUME_CLASS is set", e2e.ExternalVolumeClass)
			}
			t.Logf("ExternalVolumeClass %q not found; the external-volume case will be skipped", e2e.ExternalVolumeClass)
			return ""
		}
		t.Fatalf("GetExternalVolumeClass(%q): %v", e2e.ExternalVolumeClass, err)
	}
	return e2e.ExternalVolumeClass
}

// createTemplate builds a probe ActorTemplate with the fixture attached as an
// image volume, copying the resolved runtime from the shared probe template.
// The template's name is suffixed per test run: it lives in the suite's
// shared atespace, which outlives the per-test k8s namespace. A non-empty
// externalVolumeClass adds the external volume.
func createTemplate(ctx context.Context, t *testing.T, clients *e2e.Clients, ns *e2e.Namespace, fixtureImage, externalVolumeClass string) *ateapi.ActorTemplate {
	t.Helper()

	// The probe supplies this suite's container image and resolved runtime.
	// It runs as a non-root user, so the external-volume cases need atelet to
	// give the volume the container's group.
	probeAtespace, _ := e2e.DeployProbe(t, "combinedvolumes", e2e.WithProbeImageUser("nonroot:nonroot"))
	src := e2e.SubstrateFixture{
		Atespace:      probeAtespace,
		Name:          probeName,
		PoolNamespace: probeAtespace,
		PoolName:      probeName,
		DeployWith:    "the combinedvolumes suite's own DeployProbe",
	}

	return e2e.CreateSubstrateTemplateFrom(ctx, t, clients, ns.Name, src, e2e.SubstrateTemplateOptions{
		Atespace:     atespace,
		Name:         "probe-" + ns.Name,
		PoolName:     probeName,
		PoolReplicas: 2,
		// The pool is labeled uniquely to this namespace so the cluster-wide
		// scheduler cannot hand its workers to another suite's actors.
		Labels: map[string]string{"combinedvolumes": ns.Name},
		SnapshotConfig: &ateapi.SnapshotConfig{
			StorageLocation: e2e.SnapshotLocation(t, ns.Name),
		},
		Modify: func(tmpl *ateapi.ActorTemplate) {
			// Every volume is mounted at two paths, covering the read-only
			// (image), writable (durable-dir) and per-actor provisioned
			// (external) multi-path cases.
			tmpl.Containers[0].VolumeMounts = append(tmpl.Containers[0].VolumeMounts,
				&ateapi.VolumeMount{Name: "fixture", MountPath: mountPath},
				&ateapi.VolumeMount{Name: "fixture", MountPath: mountPathAlias},
				&ateapi.VolumeMount{Name: "scratch", MountPath: scratchPathA},
				&ateapi.VolumeMount{Name: "scratch", MountPath: scratchPathB})
			tmpl.Volumes = append(tmpl.Volumes,
				&ateapi.Volume{
					Name:  "fixture",
					Image: &ateapi.ImageVolumeSource{Reference: fixtureImage},
				},
				&ateapi.Volume{
					Name:       "scratch",
					DurableDir: &ateapi.DurableDirVolumeSource{},
				})
			if externalVolumeClass == "" {
				return
			}
			tmpl.Containers[0].VolumeMounts = append(tmpl.Containers[0].VolumeMounts,
				&ateapi.VolumeMount{Name: extVolume, MountPath: extPathA},
				&ateapi.VolumeMount{Name: extVolume, MountPath: extPathB})
			tmpl.Volumes = append(tmpl.Volumes, &ateapi.Volume{
				Name: extVolume,
				External: &ateapi.ExternalVolumeSource{Template: &ateapi.ExternalVolumeTemplate{
					CapacityBytes:       extCapacity,
					ExternalVolumeClass: &ateapi.ObjectRef{Name: externalVolumeClass},
				}},
			})
		},
	})
}

// probeJSON calls a probe endpoint through the router and decodes its reply.
func probeJSON(ctx context.Context, t *testing.T, router *e2e.RouterClient, actorRef resources.ActorRef, path string) map[string]string {
	t.Helper()

	resp, err := router.Get(ctx, actorRef, path)
	if err != nil {
		t.Fatalf("GET %s: %v", path, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("GET %s: status %d: %s", path, resp.StatusCode, body)
	}

	var out map[string]string
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatalf("decoding %s: %v", path, err)
	}
	return out
}

// requireContent fails unless path holds want. Used to verify a mount
// delivers what the volume behind it should.
func requireContent(ctx context.Context, t *testing.T, router *e2e.RouterClient, actorRef resources.ActorRef, path, want string) {
	t.Helper()

	got := probeJSON(ctx, t, router, actorRef, "/readfile?path="+path)
	if got["error"] != "" {
		t.Fatalf("reading %s: %s", path, got["error"])
	}
	if got["content"] != want {
		t.Errorf("content at %s = %q, want %q", path, got["content"], want)
	}
}

// requireContentAtBoth fails unless both paths hold want, so both mounts must
// be live and backed by the same volume.
func requireContentAtBoth(ctx context.Context, t *testing.T, router *e2e.RouterClient, actorRef resources.ActorRef, pathA, pathB, want string) {
	t.Helper()

	requireContent(ctx, t, router, actorRef, pathA, want)
	requireContent(ctx, t, router, actorRef, pathB, want)
}

// requireUnreadable fails if path can be read.
func requireUnreadable(ctx context.Context, t *testing.T, router *e2e.RouterClient, actorRef resources.ActorRef, path string) {
	t.Helper()

	if got := probeJSON(ctx, t, router, actorRef, "/readfile?path="+path); got["error"] == "" {
		t.Errorf("%s is readable (%q), want it hidden", path, got["content"])
	}
}

// requireWriteRejected fails if path can be written.
func requireWriteRejected(ctx context.Context, t *testing.T, router *e2e.RouterClient, actorRef resources.ActorRef, path string) {
	t.Helper()

	if got := probeJSON(ctx, t, router, actorRef, "/writefile?path="+path); got["error"] == "" {
		t.Errorf("write to %s succeeded, want it rejected as read-only", path)
	}
}

// requireWrite writes through path and fails if the write is rejected.
func requireWrite(ctx context.Context, t *testing.T, router *e2e.RouterClient, actorRef resources.ActorRef, path string) {
	t.Helper()

	if got := probeJSON(ctx, t, router, actorRef, "/writefile?path="+path); got["error"] != "" {
		t.Fatalf("writing %s: %s", path, got["error"])
	}
}

// requireSharedWrite writes through writePath and requires the content at both
// paths: writePath confirms the write persisted, aliasPath that the two mounts
// reach the same volume.
func requireSharedWrite(ctx context.Context, t *testing.T, router *e2e.RouterClient, actorRef resources.ActorRef, writePath, aliasPath string) {
	t.Helper()

	requireWrite(ctx, t, router, actorRef, writePath)
	requireContentAtBoth(ctx, t, router, actorRef, writePath, aliasPath, probeWrittenContent)
}

// requireAssignedNode fails unless the actor's status records want as its
// assigned_node. An empty want means no node is recorded.
func requireAssignedNode(t *testing.T, actor *ateapi.Actor, want string) {
	t.Helper()

	if got := actor.GetStatus().GetAssignedNode(); got != want {
		t.Errorf("actor assigned_node = %q, want %q", got, want)
	}
}

// requireAssignedToWorkerNode fails unless the running actor's assigned_node
// matches the node of its worker assignment. It returns the assigned node.
func requireAssignedToWorkerNode(ctx context.Context, t *testing.T, clients *e2e.Clients, actorRef resources.ActorRef) string {
	t.Helper()

	actor, err := clients.SubstrateAPI.GetActor(ctx, &ateapi.GetActorRequest{Actor: actorRef.ToObjectRef()})
	if err != nil {
		t.Fatalf("GetActor: %v", err)
	}
	node := actor.GetStatus().GetWorkerAssignment().GetNodeName()
	if node == "" {
		t.Fatalf("running actor's worker assignment names no node: %v", actor.GetStatus().GetWorkerAssignment())
	}
	requireAssignedNode(t, actor, node)
	return node
}

func TestCombinedVolumes(t *testing.T) {
	repo := os.Getenv("KO_DOCKER_REPO")
	if repo == "" {
		t.Skip("KO_DOCKER_REPO is unset; it names the registry both this host and the cluster can reach")
	}

	ctx := context.Background()
	clients := e2e.GetClients()
	ns := e2e.CreateNamespace(t)

	fixtureImage := buildFixtureImage(t, repo)
	t.Logf("fixture image: %s", fixtureImage)
	externalVolumeClass := externalVolumeClassOrEmpty(ctx, t, clients)
	tmpl := createTemplate(ctx, t, clients, ns, fixtureImage, externalVolumeClass)

	actorRef := resources.ActorRef{Atespace: atespace, Name: "cv-" + ns.Name}
	if _, err := clients.SubstrateAPI.CreateActor(ctx, &ateapi.CreateActorRequest{
		Actor: &ateapi.Actor{
			Metadata:      &ateapi.ResourceMetadata{Atespace: actorRef.Atespace, Name: actorRef.Name},
			ActorTemplate: e2e.TemplateRef(tmpl),
		},
	}); err != nil {
		t.Fatalf("CreateActor: %v", err)
	}
	t.Cleanup(func() {
		cleanupCtx := context.Background()
		_, _ = clients.SubstrateAPI.SuspendActor(cleanupCtx, &ateapi.SuspendActorRequest{Actor: actorRef.ToObjectRef()})
		_, _ = clients.SubstrateAPI.DeleteActor(cleanupCtx, &ateapi.DeleteActorRequest{Actor: actorRef.ToObjectRef()})
	})

	if _, err := e2e.ResumeActorAwaitCapacity(t, ctx, clients, &ateapi.ResumeActorRequest{Actor: actorRef.ToObjectRef()}); err != nil {
		t.Fatalf("ResumeActor: %v", err)
	}
	requireAssignedToWorkerNode(ctx, t, clients, actorRef)

	router, err := e2e.NewRouterClient(t, ctx)
	if err != nil {
		t.Fatalf("NewRouterClient: %v", err)
	}
	defer router.Close()

	payloadPath := mountPath + "/" + payloadName

	requireExternalVolume := func(t *testing.T) {
		t.Helper()
		e2e.RequirePreview(t, preview.GateExternalVolumes)
		if externalVolumeClass == "" {
			t.Skipf("ExternalVolumeClass %q is not registered", e2e.ExternalVolumeClass)
		}
	}

	t.Run("DeliversImageContents", func(t *testing.T) {
		requireContent(ctx, t, router, actorRef, payloadPath, payloadContent)
	})

	t.Run("UpperLayerWins", func(t *testing.T) {
		requireContent(ctx, t, router, actorRef, mountPath+"/"+shadowedName, shadowedContent)
	})

	t.Run("WhiteoutHidesLowerLayerFile", func(t *testing.T) {
		requireUnreadable(ctx, t, router, actorRef, mountPath+"/"+deletedName)
	})

	t.Run("MountIsReadOnly", func(t *testing.T) {
		requireWriteRejected(ctx, t, router, actorRef, mountPath+"/should-not-exist")
	})

	t.Run("SameImageVolumeAtTwoPaths", func(t *testing.T) {
		requireContentAtBoth(ctx, t, router, actorRef, payloadPath, mountPathAlias+"/"+payloadName, payloadContent)
	})

	t.Run("SameDurableVolumeAtTwoPathsSharesWrites", func(t *testing.T) {
		requireSharedWrite(ctx, t, router, actorRef, scratchPathA+"/multi.txt", scratchPathB+"/multi.txt")
	})

	t.Run("SameExternalVolumeAtTwoPathsSharesWrites", func(t *testing.T) {
		requireExternalVolume(t)
		requireSharedWrite(ctx, t, router, actorRef, extPathA+"/multi.txt", extPathB+"/multi.txt")
	})

	// The provisioned volume is recorded as an ExternalVolume in the actor's
	// atespace, under the name the actor's status carries.
	t.Run("ExternalVolumeRecorded", func(t *testing.T) {
		requireExternalVolume(t)
		actor, err := clients.SubstrateAPI.GetActor(ctx, &ateapi.GetActorRequest{Actor: actorRef.ToObjectRef()})
		if err != nil {
			t.Fatalf("GetActor: %v", err)
		}
		volumes := actor.GetStatus().GetExternalVolumes()
		if len(volumes) != 1 || volumes[0].GetExternalVolume().GetName() == "" {
			t.Fatalf("status.externalVolumes = %v, want one volume naming its ExternalVolume", volumes)
		}
		record, err := clients.SubstrateAPI.GetExternalVolume(ctx, &ateapi.GetExternalVolumeRequest{ExternalVolume: volumes[0].GetExternalVolume()})
		if err != nil {
			t.Fatalf("GetExternalVolume(%s): %v", volumes[0].GetExternalVolume(), err)
		}
		if csi := record.GetStatus().GetCsi(); csi.GetVolumeId() == "" || csi.GetDriverName() == "" {
			t.Errorf("ExternalVolume status.csi = %v, want the provisioned volume's ID and driver", csi)
		}
	})

	t.Run("SurvivesSuspendResume", func(t *testing.T) {
		runningNode := requireAssignedToWorkerNode(ctx, t, clients, actorRef)
		suspended, err := clients.SubstrateAPI.SuspendActor(ctx, &ateapi.SuspendActorRequest{Actor: actorRef.ToObjectRef(), Options: &ateapi.SuspendOptions{Mode: ateapi.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS}})
		if err != nil {
			t.Fatalf("SuspendActor: %v", err)
		}
		// Synchronous suspend preserves the actor's node binding while its
		// local snapshot copy is retained.
		requireAssignedNode(t, suspended.GetActor(), runningNode)

		// This suite checks volume restore, which can outlast the router's
		// request-parking budget on a busy node. Resume through the control
		// plane before checking the mounts and their shared writes.
		resumeCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
		defer cancel()
		if _, err := e2e.ResumeActorAwaitCapacity(t, resumeCtx, clients, &ateapi.ResumeActorRequest{Actor: actorRef.ToObjectRef()}); err != nil {
			t.Fatalf("ResumeActor after suspend: %v", err)
		}
		requireContentAtBoth(resumeCtx, t, router, actorRef, payloadPath, mountPathAlias+"/"+payloadName, payloadContent)
		requireContentAtBoth(resumeCtx, t, router, actorRef, scratchPathA+"/multi.txt", scratchPathB+"/multi.txt", probeWrittenContent)

		// Suspend detached the external volume; the resume must reattach it
		// once and restore both of its mounts.
		t.Run("ExternalVolumeReattached", func(t *testing.T) {
			requireExternalVolume(t)
			requireContentAtBoth(resumeCtx, t, router, actorRef, extPathA+"/multi.txt", extPathB+"/multi.txt", probeWrittenContent)
			requireAssignedToWorkerNode(ctx, t, clients, actorRef)
		})
	})

	// A revert rewinds to the last external snapshot.
	t.Run("RevertRewindsOnlySnapshottedVolumes", func(t *testing.T) {
		// Written after the suspend above, so it is in no snapshot the revert
		// can return the actor to.
		requireWrite(ctx, t, router, actorRef, scratchPathA+"/"+postSnapshotName)
		if externalVolumeClass != "" {
			requireWrite(ctx, t, router, actorRef, extPathA+"/"+postSnapshotName)
		}

		reverted, err := clients.SubstrateAPI.RevertActor(ctx, &ateapi.RevertActorRequest{Actor: actorRef.ToObjectRef()})
		if err != nil {
			t.Fatalf("RevertActor: %v", err)
		}
		if got := reverted.GetActor().GetStatus().GetState(); got != ateapi.ActorState_ACTOR_STATE_SUSPENDED {
			t.Fatalf("state after revert = %v, want SUSPENDED", got)
		}
		requireAssignedNode(t, reverted.GetActor(), "")

		resumeCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
		defer cancel()
		if _, err := e2e.ResumeActorAwaitCapacity(t, resumeCtx, clients, &ateapi.ResumeActorRequest{Actor: actorRef.ToObjectRef()}); err != nil {
			t.Fatalf("ResumeActor after revert: %v", err)
		}

		// The image volume is immutable and remounted from its digest, so it
		// is unaffected either way.
		requireContentAtBoth(resumeCtx, t, router, actorRef, payloadPath, mountPathAlias+"/"+payloadName, payloadContent)

		// The durable dir is part of the snapshot: the write it held when the
		// snapshot was taken comes back, and the one made afterwards is gone.
		requireContentAtBoth(resumeCtx, t, router, actorRef, scratchPathA+"/multi.txt", scratchPathB+"/multi.txt", probeWrittenContent)
		requireUnreadable(resumeCtx, t, router, actorRef, scratchPathA+"/"+postSnapshotName)

		// An external volume is a disk whose lifetime is the actor's and whose
		// contents are never part of a snapshot, so a revert does not rewind
		// it. The actor comes back with its memory and durable dir at the
		// snapshot but this volume exactly as the discarded execution left it.
		t.Run("ExternalVolumeNotReverted", func(t *testing.T) {
			requireExternalVolume(t)
			requireContentAtBoth(resumeCtx, t, router, actorRef, extPathA+"/"+postSnapshotName, extPathB+"/"+postSnapshotName, probeWrittenContent)
		})
	})
}

func TestVolumeMountViews(t *testing.T) {
	e2e.RequirePreview(t, preview.GateVolumeMountOptions)
	repo := os.Getenv("KO_DOCKER_REPO")
	if repo == "" {
		t.Skip("KO_DOCKER_REPO is unset; it names the registry both this host and the cluster can reach")
	}

	ctx := context.Background()
	clients := e2e.GetClients()
	ns := e2e.CreateNamespace(t)

	// Fixture image with two sibling directories so the test can verify
	// sub_path exposes only the selected directory.
	img, err := mutate.AppendLayers(empty.Image, tarLayer(t, map[string]string{
		"selected/data.txt":  "selected content",
		"sibling/secret.txt": "sibling content",
	}))
	if err != nil {
		t.Fatalf("building sub_path fixture image: %v", err)
	}
	tag, err := name.NewTag(strings.TrimRight(repo, "/") + "/e2e-subpath-fixture:latest")
	if err != nil {
		t.Fatalf("parsing image tag: %v", err)
	}
	if err := remote.Write(tag, img, remote.WithAuthFromKeychain(authn.DefaultKeychain)); err != nil {
		t.Fatalf("pushing fixture image %s: %v", tag, err)
	}
	digest, err := img.Digest()
	if err != nil {
		t.Fatalf("computing fixture image digest: %v", err)
	}
	fixtureImage := tag.Repository.Digest(digest.String()).String()

	externalVolumeClass := externalVolumeClassOrEmpty(ctx, t, clients)
	const (
		subImagePath = "/mnt/sub-image"
		scratchRW    = "/mnt/scratch-rw"
		scratchRO    = "/mnt/scratch-ro"
		extSubRW     = "/mnt/ext-sub-rw"
		extSubRO     = "/mnt/ext-sub-ro"
	)

	probeAtespace, _ := e2e.DeployProbe(t, "combinedvolumes", e2e.WithProbeImageUser("nonroot:nonroot"))
	src := e2e.SubstrateFixture{
		Atespace:      probeAtespace,
		Name:          probeName,
		PoolNamespace: probeAtespace,
		PoolName:      probeName,
		DeployWith:    "the combinedvolumes suite's own DeployProbe",
	}
	tmpl := e2e.CreateSubstrateTemplateFrom(ctx, t, clients, ns.Name, src, e2e.SubstrateTemplateOptions{
		Atespace:     atespace,
		Name:         "vmv-" + ns.Name,
		PoolName:     probeName,
		PoolReplicas: 2,
		Labels:       map[string]string{"combinedvolumes": ns.Name},
		SnapshotConfig: &ateapi.SnapshotConfig{
			StorageLocation: e2e.SnapshotLocation(t, ns.Name),
		},
		Modify: func(tmpl *ateapi.ActorTemplate) {
			tmpl.Containers[0].VolumeMounts = append(tmpl.Containers[0].VolumeMounts,
				&ateapi.VolumeMount{Name: "fixture", MountPath: subImagePath, SubPath: "selected"},
				&ateapi.VolumeMount{Name: "scratch", MountPath: scratchRW},
				&ateapi.VolumeMount{Name: "scratch", MountPath: scratchRO, ReadOnly: true},
			)
			tmpl.Volumes = append(tmpl.Volumes,
				&ateapi.Volume{Name: "fixture", Image: &ateapi.ImageVolumeSource{Reference: fixtureImage}},
				&ateapi.Volume{Name: "scratch", DurableDir: &ateapi.DurableDirVolumeSource{}},
			)
			if externalVolumeClass == "" {
				return
			}
			tmpl.Containers[0].VolumeMounts = append(tmpl.Containers[0].VolumeMounts,
				&ateapi.VolumeMount{Name: extVolume, MountPath: extSubRW, SubPath: "workspace"},
				&ateapi.VolumeMount{Name: extVolume, MountPath: extSubRO, SubPath: "workspace", ReadOnly: true},
			)
			tmpl.Volumes = append(tmpl.Volumes, &ateapi.Volume{
				Name: extVolume,
				External: &ateapi.ExternalVolumeSource{Template: &ateapi.ExternalVolumeTemplate{
					CapacityBytes:       extCapacity,
					ExternalVolumeClass: &ateapi.ObjectRef{Name: externalVolumeClass},
				}},
			})
		},
	})

	actorRef := resources.ActorRef{Atespace: atespace, Name: "vmv-" + ns.Name}
	if _, err := clients.SubstrateAPI.CreateActor(ctx, &ateapi.CreateActorRequest{
		Actor: &ateapi.Actor{
			Metadata:      &ateapi.ResourceMetadata{Atespace: actorRef.Atespace, Name: actorRef.Name},
			ActorTemplate: e2e.TemplateRef(tmpl),
		},
	}); err != nil {
		t.Fatalf("CreateActor: %v", err)
	}
	t.Cleanup(func() {
		cleanupCtx := context.Background()
		_, _ = clients.SubstrateAPI.SuspendActor(cleanupCtx, &ateapi.SuspendActorRequest{Actor: actorRef.ToObjectRef()})
		_, _ = clients.SubstrateAPI.DeleteActor(cleanupCtx, &ateapi.DeleteActorRequest{Actor: actorRef.ToObjectRef()})
	})

	if _, err := e2e.ResumeActorAwaitCapacity(t, ctx, clients, &ateapi.ResumeActorRequest{Actor: actorRef.ToObjectRef()}); err != nil {
		t.Fatalf("ResumeActor: %v", err)
	}

	router, err := e2e.NewRouterClient(t, ctx)
	if err != nil {
		t.Fatalf("NewRouterClient: %v", err)
	}
	defer router.Close()

	verify := func(callCtx context.Context) {
		requireContent(callCtx, t, router, actorRef, subImagePath+"/data.txt", "selected content")
		requireUnreadable(callCtx, t, router, actorRef, subImagePath+"/secret.txt")
		requireWriteRejected(callCtx, t, router, actorRef, subImagePath+"/denied.txt")

		requireContentAtBoth(callCtx, t, router, actorRef, scratchRW+"/shared.txt", scratchRO+"/shared.txt", probeWrittenContent)
		requireWriteRejected(callCtx, t, router, actorRef, scratchRO+"/denied.txt")

		if externalVolumeClass != "" {
			requireContentAtBoth(callCtx, t, router, actorRef, extSubRW+"/note.txt", extSubRO+"/note.txt", probeWrittenContent)
			requireWriteRejected(callCtx, t, router, actorRef, extSubRO+"/denied.txt")
		}
	}

	requireWrite(ctx, t, router, actorRef, scratchRW+"/shared.txt")
	if externalVolumeClass != "" {
		requireWrite(ctx, t, router, actorRef, extSubRW+"/note.txt")
	}
	verify(ctx)

	if _, err := clients.SubstrateAPI.SuspendActor(ctx, &ateapi.SuspendActorRequest{
		Actor:   actorRef.ToObjectRef(),
		Options: &ateapi.SuspendOptions{Mode: ateapi.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS},
	}); err != nil {
		t.Fatalf("SuspendActor: %v", err)
	}
	resumeCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	if _, err := e2e.ResumeActorAwaitCapacity(t, resumeCtx, clients, &ateapi.ResumeActorRequest{Actor: actorRef.ToObjectRef()}); err != nil {
		t.Fatalf("ResumeActor after suspend: %v", err)
	}
	verify(resumeCtx)
}
