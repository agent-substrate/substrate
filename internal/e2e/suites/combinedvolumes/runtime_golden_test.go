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

package combinedvolumes

import (
	"context"
	"testing"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/e2e"
	"go.ate.dev/substrate/internal/preview"
	"go.ate.dev/substrate/internal/resources"
)

func TestRuntimeGoldenSnapshotWithExternalVolumes(t *testing.T) {
	t.Parallel()
	e2e.RequirePreview(t, preview.GateRuntimeGoldenSnapshots)
	e2e.RequirePreview(t, preview.GateExternalVolumes)

	ctx := context.Background()
	clients := e2e.GetClients()
	extClass := externalVolumeClassOrEmpty(ctx, t, clients)
	if extClass == "" {
		t.Skipf("ExternalVolumeClass %q is not registered", e2e.ExternalVolumeClass)
	}

	ns := e2e.CreateNamespace(t)
	probeAtespace, _ := e2e.DeployProbe(t, "runtimegolden")
	src := e2e.SubstrateFixture{
		Atespace:      probeAtespace,
		Name:          probeName,
		PoolNamespace: probeAtespace,
		PoolName:      probeName,
	}
	tmpl := e2e.CreateSubstrateTemplateFrom(ctx, t, clients, ns.Name, src, e2e.SubstrateTemplateOptions{
		Atespace:     atespace,
		Name:         "runtime-golden-" + ns.Name,
		PoolName:     probeName,
		PoolReplicas: 2,
		Labels:       map[string]string{"runtimegolden": ns.Name},
		SnapshotConfig: &ateapi.SnapshotConfig{
			StorageLocation:      e2e.SnapshotLocation(t, ns.Name),
			GoldenSnapshotConfig: &ateapi.GoldenSnapshotConfig{Mode: ateapi.GoldenSnapshotMode_GOLDEN_SNAPSHOT_MODE_RUNTIME},
		},
		Modify: func(x *ateapi.ActorTemplate) {
			x.Containers[0].VolumeMounts = append(x.Containers[0].VolumeMounts,
				&ateapi.VolumeMount{Name: "ext", MountPath: extPathA},
				&ateapi.VolumeMount{Name: "ext", MountPath: extPathB})
			x.Volumes = append(x.Volumes, &ateapi.Volume{
				Name: "ext",
				External: &ateapi.ExternalVolumeSource{
					Template: &ateapi.ExternalVolumeTemplate{
						CapacityBytes:       1 << 30,
						ExternalVolumeClass: &ateapi.ObjectRef{Name: extClass},
					},
				},
			})
		},
	})

	router, err := e2e.NewRouterClient(t, ctx)
	if err != nil {
		t.Fatalf("NewRouterClient: %v", err)
	}
	defer router.Close()

	createAndResume := func(name string) resources.ActorRef {
		actor, err := clients.SubstrateAPI.CreateActor(ctx, &ateapi.CreateActorRequest{
			Actor: &ateapi.Actor{
				Metadata:      &ateapi.ResourceMetadata{Atespace: atespace, Name: name},
				ActorTemplate: e2e.TemplateRef(tmpl),
			},
		})
		if err != nil {
			t.Fatalf("CreateActor(%s): %v", name, err)
		}
		ref := resources.ActorRefFromActor(actor)
		t.Cleanup(func() {
			_, _ = clients.SubstrateAPI.DeleteActor(context.Background(), &ateapi.DeleteActorRequest{Actor: ref.ToObjectRef()})
		})
		if _, err := clients.SubstrateAPI.ResumeActor(ctx, &ateapi.ResumeActorRequest{Actor: ref.ToObjectRef()}); err != nil {
			t.Fatalf("ResumeActor(%s): %v", ref, err)
		}
		return ref
	}

	actorA := createAndResume("rg-a-" + ns.Name)
	actorB := createAndResume("rg-b-" + ns.Name)

	// Each actor cloned from the runtime golden snapshot mounts its own CSI volume.
	requireSharedWrite(ctx, t, router, actorA, extPathA+"/a.txt", extPathB+"/a.txt")
	requireUnreadable(ctx, t, router, actorB, extPathA+"/a.txt")
	requireSharedWrite(ctx, t, router, actorB, extPathA+"/b.txt", extPathB+"/b.txt")

	// Suspend and resume actorA to verify subsequent full snapshots preserve its volume.
	if _, err := clients.SubstrateAPI.SuspendActor(ctx, &ateapi.SuspendActorRequest{
		Actor:   actorA.ToObjectRef(),
		Options: &ateapi.SuspendOptions{Mode: ateapi.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS},
	}); err != nil {
		t.Fatalf("SuspendActor(%s): %v", actorA, err)
	}
	if _, err := clients.SubstrateAPI.ResumeActor(ctx, &ateapi.ResumeActorRequest{Actor: actorA.ToObjectRef()}); err != nil {
		t.Fatalf("ResumeActor(%s) after suspend: %v", actorA, err)
	}
	requireContent(ctx, t, router, actorA, extPathA+"/a.txt", probeWrittenContent)
}
