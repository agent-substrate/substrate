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

package sizing

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"testing"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/e2e"
	"go.ate.dev/substrate/internal/resources"
)

const (
	sizingTemplate = "probe-sized"

	// The limits declared in probe-sized-template.yaml.tmpl. Keep these in sync
	// with the manifest: the whole point of the suite is to assert the sandbox
	// observes exactly what the ActorTemplate declared.
	wantCPU      = 2
	wantMemBytes = 512 * 1024 * 1024 // 512Mi
)

// sizingNamespace is where deploySizedProbe applies the fixture, and the
// atespace its actor lives in. Suffixed per sandbox class (see
// e2e.FixtureName) so the two lanes' fixtures never collide.
var sizingNamespace = e2e.FixtureName("ate-e2e") + "-sizing"

// resourcesResponse mirrors the /resources endpoint of the probe fixture.
type resourcesResponse struct {
	NumCPU        int    `json:"num_cpu"`
	MemTotalBytes int64  `json:"mem_total_bytes"`
	MemTotalError string `json:"mem_total_error"`
	CPUMax        string `json:"cpu_max"`
	MemoryMax     string `json:"memory_max"`
}

// TestActorSizing_SandboxObservesDeclaredLimits is the end-to-end gate for the
// resource-limits redesign: an ActorTemplate that declares spec.resources.limits
// must produce a sandbox sized to those limits. The plumbing unit tests prove
// the limits reach the OCI spec; this proves the running sandbox actually
// honors them, by resuming an actor and asking it (via the probe /resources
// endpoint) what compute envelope it sees from the inside.
//
// Both runtimes reach the declared numbers by different routes, and the
// assertions below are written to hold for either: gVisor sizes the sentry from
// the CPU quota and the cgroup memory limit, while the micro-VM sizes the guest
// VM itself (see internal/sizing).
func TestActorSizing_SandboxObservesDeclaredLimits(t *testing.T) {
	if _, err := e2e.CheckEnv("KO_DOCKER_REPO"); err != nil {
		t.Fatalf("CheckEnv failed: %v", err)
	}
	ctx := context.Background()
	clients := e2e.GetClients()

	deploySizedProbe(t, ctx, clients)

	const id = "sized-actor"
	createAndResumeActor(t, ctx, clients, id)

	rc, err := e2e.NewRouterClient(t, ctx)
	if err != nil {
		t.Fatalf("NewRouterClient: %v", err)
	}
	defer rc.Close()

	got := getResources(t, ctx, rc, id)
	t.Logf("sandbox /resources: num_cpu=%d mem_total_bytes=%d cpu_max=%q memory_max=%q mem_total_error=%q",
		got.NumCPU, got.MemTotalBytes, got.CPUMax, got.MemoryMax, got.MemTotalError)

	// CPU: runsc provisions the sentry's vCPU count from the CPU quota
	// (--cpu-num-from-quota) and the micro-VM boots the guest with
	// SandboxSize.VCPUs(); either way the sandbox must see exactly the declared
	// limit.
	if got.NumCPU != wantCPU {
		t.Errorf("sandbox NumCPU = %d, want %d (declared limits.cpu=%d) — sandbox not sized to actor limits", got.NumCPU, wantCPU, wantCPU)
	}

	// Memory: the sandbox must be bounded by the declared limit. Both runtimes
	// report under it — gVisor by its reserved overhead, the microVM by what
	// the guest kernel takes — but neither may see more; a value near the
	// node's full RAM means the limit was not applied. Allow 10% headroom above the limit for
	// accounting differences, and half the limit below it for those overheads.
	if got.MemTotalError != "" {
		t.Errorf("probe could not read MemTotal: %s", got.MemTotalError)
	} else if got.MemTotalBytes > wantMemBytes*11/10 {
		t.Errorf("sandbox MemTotal = %d bytes, want <= ~%d (declared limits.memory=512Mi) — memory limit not applied", got.MemTotalBytes, wantMemBytes)
	} else if got.MemTotalBytes < wantMemBytes/2 {
		t.Errorf("sandbox MemTotal = %d bytes, unexpectedly far below the declared 512Mi limit", got.MemTotalBytes)
	}

	t.Run("requests book less while sandbox keeps limits", func(t *testing.T) {
		baseTmpl, err := clients.SubstrateAPI.GetActorTemplate(ctx, &ateapi.GetActorTemplateRequest{
			ActorTemplate: &ateapi.ObjectRef{Atespace: sizingNamespace, Name: sizingTemplate},
		})
		if err != nil {
			t.Fatalf("GetActorTemplate %q: %v", sizingTemplate, err)
		}
		const (
			reqTemplate = "probe-sized-requests"
			reqActor    = "sized-requested-actor"
			reqCPU      = 250
			reqMemBytes = 256 * 1024 * 1024
		)
		if _, err := clients.SubstrateAPI.CreateActorTemplate(ctx, &ateapi.CreateActorTemplateRequest{
			ActorTemplate: &ateapi.ActorTemplate{
				Metadata:       &ateapi.ResourceMetadata{Atespace: sizingNamespace, Name: reqTemplate},
				WorkerSelector: baseTmpl.GetWorkerSelector(),
				Containers:     baseTmpl.GetContainers(),
				SnapshotConfig: &ateapi.SnapshotConfig{
					GoldenSnapshotConfig: &ateapi.GoldenSnapshotConfig{Mode: ateapi.GoldenSnapshotMode_GOLDEN_SNAPSHOT_MODE_DISABLED},
				},
				Resources: &ateapi.ResourceRequirements{
					Limits:   resources.CPUMemory(wantCPU*1000, wantMemBytes),
					Requests: resources.CPUMemory(reqCPU, reqMemBytes),
				},
			},
		}); err != nil {
			t.Fatalf("CreateActorTemplate %q: %v", reqTemplate, err)
		}
		t.Cleanup(func() {
			_, _ = clients.SubstrateAPI.DeleteActorTemplate(ctx, &ateapi.DeleteActorTemplateRequest{
				ActorTemplate: &ateapi.ObjectRef{Atespace: sizingNamespace, Name: reqTemplate},
			})
		})

		createAndResumeActorFromTemplate(t, ctx, clients, reqActor, reqTemplate)

		actorRef := &ateapi.ObjectRef{Atespace: sizingNamespace, Name: reqActor}
		assertSandboxAndBooking := func(phase string) {
			t.Helper()
			reqGot := getResources(t, ctx, rc, reqActor)
			if reqGot.NumCPU != wantCPU {
				t.Errorf("%s: sandbox NumCPU with requests = %d, want %d", phase, reqGot.NumCPU, wantCPU)
			}
			if reqGot.MemTotalError != "" {
				t.Errorf("%s: probe could not read MemTotal: %s", phase, reqGot.MemTotalError)
			} else if reqGot.MemTotalBytes > wantMemBytes*11/10 || reqGot.MemTotalBytes < wantMemBytes/2 {
				t.Errorf("%s: sandbox MemTotal with requests = %d bytes, want near 512Mi limit (%d)", phase, reqGot.MemTotalBytes, wantMemBytes)
			}

			actor, err := clients.SubstrateAPI.GetActor(ctx, &ateapi.GetActorRequest{Actor: actorRef})
			if err != nil {
				t.Fatalf("%s: GetActor %q: %v", phase, reqActor, err)
			}
			workerRef := actor.GetStatus().GetWorkerAssignment().GetWorker()
			assignments, err := clients.SubstrateAPI.ListWorkerActorAssignments(ctx, &ateapi.ListWorkerActorAssignmentsRequest{
				Worker: workerRef,
			})
			if err != nil {
				t.Fatalf("%s: ListWorkerActorAssignments: %v", phase, err)
			}
			var booked *ateapi.Resources
			for _, a := range assignments.GetActorAssignments() {
				if a.GetActorUid() == actor.GetMetadata().GetUid() {
					booked = a.GetResources()
					break
				}
			}
			if booked == nil {
				t.Fatalf("%s: worker %v has no assignment for actor UID %q", phase, workerRef, actor.GetMetadata().GetUid())
			}
			if booked.GetCpuMillicores() != reqCPU {
				t.Errorf("%s: booked cpu_millicores = %d, want %d", phase, booked.GetCpuMillicores(), reqCPU)
			}
			worker, err := clients.SubstrateAPI.GetWorker(ctx, &ateapi.GetWorkerRequest{Worker: workerRef})
			if err != nil {
				t.Fatalf("%s: GetWorker %v: %v", phase, workerRef, err)
			}
			var overhead *ateapi.RuntimeOverhead
			if classes := worker.GetStatus().GetSandboxClasses(); len(classes) > 0 {
				overhead = classes[0].GetDefaultRuntime().GetActorOverhead()
			}
			wantBookedMem := reqMemBytes + overhead.GetMemoryBytes() + wantMemBytes*overhead.GetMemoryBytesPerGib()/(1<<30)
			if booked.GetMemoryBytes() != wantBookedMem {
				t.Errorf("%s: booked memory_bytes = %d, want %d", phase, booked.GetMemoryBytes(), wantBookedMem)
			}
		}

		assertSandboxAndBooking("cold boot")

		suspended, err := clients.SubstrateAPI.SuspendActor(ctx, &ateapi.SuspendActorRequest{Actor: actorRef})
		if err != nil {
			t.Fatalf("SuspendActor %q: %v", reqActor, err)
		}
		if got := suspended.GetActor().GetStatus().GetState(); got != ateapi.ActorState_ACTOR_STATE_SUSPENDED {
			t.Fatalf("SuspendActor %q: state %v, want %v", reqActor, got, ateapi.ActorState_ACTOR_STATE_SUSPENDED)
		}
		if len(suspended.GetActor().GetStatus().GetSnapshots()) == 0 {
			t.Fatalf("suspended actor %q has no snapshot, want one for restore", reqActor)
		}
		if _, err := e2e.ResumeActorAwaitCapacity(t, ctx, clients, &ateapi.ResumeActorRequest{Actor: actorRef}); err != nil {
			t.Fatalf("ResumeActor after suspend %q: %v", reqActor, err)
		}

		assertSandboxAndBooking("restore")
	})
}

// deploySizedProbe installs the sized probe fixture for the sandbox class
// under test and waits for its golden snapshot.
func deploySizedProbe(t *testing.T, ctx context.Context, clients *e2e.Clients) {
	t.Helper()
	e2e.DeploySubstrateFixture(t, ctx, clients, e2e.SubstrateFixtureManifests{
		Pool:     "internal/e2e/fixtures/probe/probe-sized.yaml.tmpl",
		Template: "internal/e2e/fixtures/probe/probe-sized-template.yaml.tmpl",
	}, "sizing", nil)
}

func createAndResumeActor(t *testing.T, ctx context.Context, clients *e2e.Clients, id string) {
	t.Helper()
	createAndResumeActorFromTemplate(t, ctx, clients, id, sizingTemplate)
}

func createAndResumeActorFromTemplate(t *testing.T, ctx context.Context, clients *e2e.Clients, id, templateName string) {
	t.Helper()
	if _, err := clients.SubstrateAPI.CreateActor(ctx, &ateapi.CreateActorRequest{Actor: &ateapi.Actor{
		Metadata:      &ateapi.ResourceMetadata{Atespace: sizingNamespace, Name: id},
		ActorTemplate: &ateapi.ObjectRef{Atespace: sizingNamespace, Name: templateName},
	}}); err != nil {
		t.Fatalf("CreateActor %q: %v", id, err)
	}
	t.Cleanup(func() {
		// DeleteActor requires the actor to be suspended.
		_, _ = clients.SubstrateAPI.SuspendActor(ctx, &ateapi.SuspendActorRequest{Actor: &ateapi.ObjectRef{Atespace: sizingNamespace, Name: id}})
		_, _ = clients.SubstrateAPI.DeleteActor(ctx, &ateapi.DeleteActorRequest{Actor: &ateapi.ObjectRef{Atespace: sizingNamespace, Name: id}})
	})

	if _, err := e2e.ResumeActorAwaitCapacity(t, ctx, clients, &ateapi.ResumeActorRequest{Actor: &ateapi.ObjectRef{Atespace: sizingNamespace, Name: id}}); err != nil {
		t.Fatalf("ResumeActor %q: %v", id, err)
	}
}

func getResources(t *testing.T, ctx context.Context, rc *e2e.RouterClient, id string) resourcesResponse {
	t.Helper()
	resp, err := rc.Get(ctx, resources.ActorRef{Atespace: sizingNamespace, Name: id}, "/resources")
	if err != nil {
		t.Fatalf("GET /resources for %q: %v", id, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("GET /resources for %q: status %d, body %q", id, resp.StatusCode, body)
	}
	var out resourcesResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatalf("decoding /resources for %q: %v", id, err)
	}
	return out
}
