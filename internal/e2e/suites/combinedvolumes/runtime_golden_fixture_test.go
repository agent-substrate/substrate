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
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/e2e"
	"go.ate.dev/substrate/internal/resources"
	"google.golang.org/protobuf/proto"
)

const (
	sharedVolume = "shared"
	sharedPath   = "/mnt/ate-shared"
)

type runtimeGoldenFixture struct {
	golden, cold *ateapi.ActorTemplate
	volumes      []string
	name         string
	router       *e2e.RouterClient
	ctx          context.Context
	clients      *e2e.Clients
}

func newRuntimeGoldenFixture(t *testing.T) *runtimeGoldenFixture {
	t.Helper()
	logDir := os.Getenv("E2E_RUNTIME_LOG_DIR")
	if logDir == "" {
		t.Fatal("E2E_RUNTIME_LOG_DIR required to preserve runtime evidence")
	}
	if err := os.MkdirAll(logDir, 0o755); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	clients := e2e.GetClients()
	extClass := externalVolumeClassOrEmpty(ctx, t, clients)
	if extClass == "" {
		t.Fatal("real ExternalVolumeClass CSI required")
	}
	ns := e2e.CreateNamespace(t)
	env, err := e2e.CheckEnv("BUCKET_NAME")
	if err != nil {
		t.Fatal(err)
	}
	probeAtespace, _ := e2e.DeployProbe(t, "runtimegolden")
	src := e2e.SubstrateFixture{Atespace: probeAtespace, Name: probeName, PoolNamespace: probeAtespace, PoolName: probeName}
	golden := e2e.CreateSubstrateTemplateFrom(ctx, t, clients, ns.Name, src, e2e.SubstrateTemplateOptions{
		Atespace: atespace, Name: "runtime-" + ns.Name, PoolName: probeName, PoolReplicas: 2,
		Labels: map[string]string{"runtimegolden": ns.Name},
		SnapshotConfig: &ateapi.SnapshotConfig{
			StorageLocation:      fmt.Sprintf("gs://%s/%s/", env["BUCKET_NAME"], ns.Name),
			GoldenSnapshotConfig: &ateapi.GoldenSnapshotConfig{Mode: ateapi.GoldenSnapshotMode_GOLDEN_SNAPSHOT_MODE_RUNTIME},
		},
		Modify: func(x *ateapi.ActorTemplate) {
			x.Containers[0].VolumeMounts = append(x.Containers[0].VolumeMounts, &ateapi.VolumeMount{Name: sharedVolume, MountPath: sharedPath})
			x.Volumes = append(x.Volumes, &ateapi.Volume{
				Name:     sharedVolume,
				External: &ateapi.ExternalVolumeSource{Volume: &ateapi.ExternalVolumeReference{}},
			})
		},
	})
	cold := proto.CloneOf(golden)
	cold.Metadata = &ateapi.ResourceMetadata{Atespace: atespace, Name: "cold-" + ns.Name}
	cold.Status = nil
	cold.SnapshotConfig.GoldenSnapshotConfig.Mode = ateapi.GoldenSnapshotMode_GOLDEN_SNAPSHOT_MODE_DISABLED
	cold, err = clients.SubstrateAPI.CreateActorTemplate(ctx, &ateapi.CreateActorTemplateRequest{ActorTemplate: cold})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = clients.SubstrateAPI.DeleteActorTemplate(context.Background(), &ateapi.DeleteActorTemplateRequest{ActorTemplate: e2e.TemplateRef(cold)})
	})
	volumes := []string{"a-" + ns.Name, "b-" + ns.Name}
	for _, v := range volumes {
		_, err := clients.SubstrateAPI.CreateExternalVolume(ctx, &ateapi.CreateExternalVolumeRequest{
			ExternalVolume: &ateapi.ExternalVolume{
				Metadata: &ateapi.ResourceMetadata{Atespace: atespace, Name: v},
				Template: &ateapi.ExternalVolumeTemplate{
					ExternalVolumeClass: &ateapi.ObjectRef{Name: extClass},
					CapacityBytes:       extCapacity,
				},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			_, err := clients.SubstrateAPI.DeleteExternalVolume(context.Background(), &ateapi.DeleteExternalVolumeRequest{
				ExternalVolume: &ateapi.ObjectRef{Atespace: atespace, Name: v},
			})
			if err != nil {
				t.Error(err)
			}
		})
	}
	t.Cleanup(func() {
		dir := logDir
		kctx := os.Getenv("KUBECTL_CONTEXT")
		pods, err := exec.Command("kubectl", "--context="+kctx, "-n", ns.Name, "get", "pods", "-o", "name").Output()
		if err != nil {
			t.Error(err)
			return
		}
		for _, pod := range strings.Fields(string(pods)) {
			logs, err := exec.Command("kubectl", "--context="+kctx, "-n", ns.Name, "logs", pod, "--all-containers=true", "--prefix=true", "--tail=-1").CombinedOutput()
			if err != nil {
				t.Errorf("collect %s: %v", pod, err)
			}
			if err := os.WriteFile(filepath.Join(dir, ns.Name+"-"+strings.TrimPrefix(pod, "pod/")+".log"), logs, 0o644); err != nil {
				t.Error(err)
			}
		}
	})
	router, err := e2e.NewRouterClient(t, ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(router.Close)
	return &runtimeGoldenFixture{golden: golden, cold: cold, volumes: volumes, name: ns.Name, router: router, ctx: ctx, clients: clients}
}

func (f *runtimeGoldenFixture) create(t *testing.T, tmpl *ateapi.ActorTemplate, name, vol string) *ateapi.Actor {
	t.Helper()
	a, err := f.clients.SubstrateAPI.CreateActor(f.ctx, &ateapi.CreateActorRequest{
		Actor: &ateapi.Actor{
			Metadata:      &ateapi.ResourceMetadata{Atespace: atespace, Name: name},
			ActorTemplate: e2e.TemplateRef(tmpl),
			ExternalVolumeBindings: []*ateapi.ActorExternalVolumeBinding{{
				Name:           sharedVolume,
				ExternalVolume: &ateapi.ObjectRef{Atespace: atespace, Name: vol},
			}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func (f *runtimeGoldenFixture) remove(t *testing.T, a *ateapi.Actor) {
	ref := resources.ActorRefFromActor(a).ToObjectRef()
	_, _ = f.clients.SubstrateAPI.SuspendActor(context.Background(), &ateapi.SuspendActorRequest{Actor: ref})
	if _, err := f.clients.SubstrateAPI.DeleteActor(context.Background(), &ateapi.DeleteActorRequest{Actor: ref}); err != nil {
		t.Errorf("delete actor: %v", err)
	}
}

func (f *runtimeGoldenFixture) resume(t *testing.T, a *ateapi.Actor) {
	t.Helper()
	if _, err := e2e.ResumeActorAwaitCapacity(t, f.ctx, f.clients, &ateapi.ResumeActorRequest{Actor: resources.ActorRefFromActor(a).ToObjectRef()}); err != nil {
		t.Fatal(err)
	}
}

func (f *runtimeGoldenFixture) suspend(t *testing.T, a *ateapi.Actor) *ateapi.Actor {
	t.Helper()
	r, err := f.clients.SubstrateAPI.SuspendActor(f.ctx, &ateapi.SuspendActorRequest{Actor: resources.ActorRefFromActor(a).ToObjectRef()})
	if err != nil {
		t.Fatal(err)
	}
	return r.GetActor()
}

func (f *runtimeGoldenFixture) post(t *testing.T, a *ateapi.Actor, path string, body any) {
	t.Helper()
	b, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := f.router.PostJSON(f.ctx, resources.ActorRefFromActor(a), path, b)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusNoContent {
		t.Fatalf("%s status %d", path, resp.StatusCode)
	}
}

func runtimeStatePath() string {
	return "/runtime-state?runtime=" + os.Getenv("E2E_SANDBOX_CLASS")
}

// gVisor regenerates its procfs boot ID on restore.
func usesGuestBootMarker() bool { return os.Getenv("E2E_SANDBOX_CLASS") == "microvm" }
