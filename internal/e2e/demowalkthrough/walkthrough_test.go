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

// Package demowalkthrough automates the user-facing README walkthroughs for
// the bundled demos under demos/ that are not already exercised as shared E2E
// fixtures: jupyter, sandbox, multi-template, and parking.
//
// Each subtest deploys the demo via `ate-setup deploy demo <name>`, drives the
// documented workflow through SubstrateAPI and the ingress atenet-router, and
// tears the demo down via `ate-setup delete demo <name>` before the next
// subtest starts so single-node Kind clusters are not oversubscribed by
// running all four demos at once.
package demowalkthrough

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/atenet"
	"go.ate.dev/substrate/internal/e2e"
	"go.ate.dev/substrate/internal/resources"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestDemoWalkthroughs(t *testing.T) {
	if e2e.IsMicroVM() {
		t.Skip("bundled demo manifests under demos/{jupyter,sandbox,multi-template,parking} currently target the gvisor sandbox class")
	}

	ctx := t.Context()
	clients := e2e.GetClients()

	router, err := e2e.NewRouterClient(t, ctx)
	if err != nil {
		t.Fatalf("creating router client: %v", err)
	}
	defer router.Close()

	// Run sequentially so each demo cleans up its WorkerPool before the next
	// one deploys, keeping resource usage bounded on single-node Kind clusters.
	t.Run("Jupyter", func(t *testing.T) {
		testJupyterWalkthrough(t, t.Context(), clients, router)
	})
	t.Run("Sandbox", func(t *testing.T) {
		testSandboxWalkthrough(t, t.Context(), clients, router)
	})
	t.Run("MultiTemplate", func(t *testing.T) {
		testMultiTemplateWalkthrough(t, t.Context(), clients, router)
	})
	t.Run("Parking", func(t *testing.T) {
		testParkingWalkthrough(t, t.Context(), clients, router)
	})
}

// testJupyterWalkthrough follows demos/jupyter/README.md:
// deploy -> create actor -> GET /api & /lab -> write file via Contents API ->
// suspend -> GET /api/contents/test.txt auto-resumes and verifies persisted state.
func testJupyterWalkthrough(t *testing.T, ctx context.Context, clients *e2e.Clients, router *e2e.RouterClient) {
	deployDemo(t, "jupyter")

	const (
		atespace  = "ate-demo-jupyter"
		template  = "jupyter"
		actorName = "jupyter-notebook"
		wantText  = "hello from jupyter"
	)
	actorRef := resources.ActorRef{Atespace: atespace, Name: actorName}
	createActor(t, ctx, clients, atespace, template, actorName)

	// Query /api to wake the actor and confirm Jupyter Server responds.
	body := routerGetOK(t, ctx, router, actorRef, "/api")
	var apiResp map[string]any
	if err := json.Unmarshal([]byte(body), &apiResp); err != nil {
		t.Fatalf("GET /api returned non-JSON body %q: %v", body, err)
	}
	if _, ok := apiResp["version"]; !ok {
		t.Errorf("GET /api JSON missing \"version\" field: %q", body)
	}

	// Confirm the JupyterLab UI route serves HTTP 200 without a password.
	_ = routerGetOK(t, ctx, router, actorRef, "/lab")

	// Write a file via Jupyter's Contents API before suspending so we verify
	// snapshot/restore state persistence rather than a cold-booted server.
	putPayload, err := json.Marshal(map[string]string{
		"type":    "file",
		"format":  "text",
		"content": wantText,
	})
	if err != nil {
		t.Fatalf("marshaling Jupyter Contents API payload: %v", err)
	}
	putReq, err := http.NewRequestWithContext(ctx, http.MethodPut, router.BaseURL()+"/api/contents/test.txt", bytes.NewReader(putPayload))
	if err != nil {
		t.Fatalf("creating PUT /api/contents/test.txt request: %v", err)
	}
	putReq.Header.Set("Content-Type", "application/json")
	putReq.Header.Set(atenet.TargetActorHeader, actorRef.String())
	putResp, err := router.DoReq(putReq)
	if err != nil {
		t.Fatalf("PUT /api/contents/test.txt failed: %v", err)
	}
	putBody, _ := io.ReadAll(putResp.Body)
	putResp.Body.Close()
	if putResp.StatusCode != http.StatusCreated && putResp.StatusCode != http.StatusOK {
		t.Fatalf("PUT /api/contents/test.txt status = %d (body %q), want 200 or 201", putResp.StatusCode, string(putBody))
	}

	// Checkpoint and suspend the actor.
	suspendActor(t, ctx, clients, atespace, actorName, ateapi.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS)
	waitForActorState(t, ctx, clients, atespace, actorName, ateapi.ActorState_ACTOR_STATE_SUSPENDED)

	// Read the file back while suspended: atenet-router should auto-resume
	// from the snapshot and serve the persisted content.
	contentsBody := routerGetOK(t, ctx, router, actorRef, "/api/contents/test.txt")
	var contentsResp struct {
		Content string `json:"content"`
	}
	if err := json.Unmarshal([]byte(contentsBody), &contentsResp); err != nil {
		t.Fatalf("GET /api/contents/test.txt after resume returned non-JSON body %q: %v", contentsBody, err)
	}
	if contentsResp.Content != wantText {
		t.Errorf("GET /api/contents/test.txt content after resume = %q, want %q", contentsResp.Content, wantText)
	}
	waitForActorState(t, ctx, clients, atespace, actorName, ateapi.ActorState_ACTOR_STATE_RUNNING)
}

type sandboxProcessRequest struct {
	Command []string `json:"command"`
}

type sandboxProcessResponse struct {
	Stdout   string `json:"stdout"`
	Stderr   string `json:"stderr"`
	ExitCode int    `json:"exitCode"`
	Error    string `json:"error,omitempty"`
}

// testSandboxWalkthrough follows demos/sandbox/README.md:
// deploy -> create actor -> POST /process writing test.txt -> suspend ->
// resume via POST /process reading test.txt to verify state persisted.
func testSandboxWalkthrough(t *testing.T, ctx context.Context, clients *e2e.Clients, router *e2e.RouterClient) {
	deployDemo(t, "sandbox")

	const (
		atespace  = "ate-demo-sandbox"
		template  = "sandbox-template"
		actorName = "my-sandbox-1"
	)
	actorRef := resources.ActorRef{Atespace: atespace, Name: actorName}
	createActor(t, ctx, clients, atespace, template, actorName)

	// Write a file inside the container and read it back.
	writeResp := runSandboxCommand(t, ctx, router, actorRef, `echo "Hello" > test.txt && cat test.txt`)
	if writeResp.ExitCode != 0 || writeResp.Error != "" {
		t.Fatalf("write command failed: exitCode=%d error=%q stderr=%q", writeResp.ExitCode, writeResp.Error, writeResp.Stderr)
	}
	if got := strings.TrimSpace(writeResp.Stdout); got != "Hello" {
		t.Fatalf("write command stdout = %q, want %q", got, "Hello")
	}

	// Suspend the actor to checkpoint container filesystem and memory state.
	suspendActor(t, ctx, clients, atespace, actorName, ateapi.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS)
	waitForActorState(t, ctx, clients, atespace, actorName, ateapi.ActorState_ACTOR_STATE_SUSPENDED)

	// Resume via a new /process request and verify test.txt survived.
	readResp := runSandboxCommand(t, ctx, router, actorRef, `cat test.txt`)
	if readResp.ExitCode != 0 || readResp.Error != "" {
		t.Fatalf("read command after resume failed: exitCode=%d error=%q stderr=%q", readResp.ExitCode, readResp.Error, readResp.Stderr)
	}
	if got := strings.TrimSpace(readResp.Stdout); got != "Hello" {
		t.Fatalf("read command stdout after resume = %q, want %q", got, "Hello")
	}
}

// testMultiTemplateWalkthrough follows demos/multi-template/README.md:
// deploy shared-pool + counter & fspersist templates in separate atespaces ->
// create c1 & f1 -> verify responses and shared pool placement -> suspend f1 ->
// verify f1 history persists across snapshot/restore.
func testMultiTemplateWalkthrough(t *testing.T, ctx context.Context, clients *e2e.Clients, router *e2e.RouterClient) {
	deployDemo(t, "multi-template")

	const (
		counterAtespace   = "ate-demo-multi-template-counter"
		fspersistAtespace = "ate-demo-multi-template-fspersist"
	)
	createActor(t, ctx, clients, counterAtespace, "counter", "c1")
	createActor(t, ctx, clients, fspersistAtespace, "fspersist", "f1")

	c1Ref := resources.ActorRef{Atespace: counterAtespace, Name: "c1"}
	f1Ref := resources.ActorRef{Atespace: fspersistAtespace, Name: "f1"}

	// Request c1 (counter binary).
	c1Body := routerGetOK(t, ctx, router, c1Ref, "/")
	for _, want := range []string{
		"preserved memory count: 1",
		"preserved file counter: 1",
		"preserved rootfs counter: 1",
	} {
		if !strings.Contains(c1Body, want) {
			t.Errorf("c1 response = %q, want substring %q", c1Body, want)
		}
	}

	// Request f1 (fspersist binary).
	f1Body1 := routerGetOK(t, ctx, router, f1Ref, "/")
	for _, want := range []string{"pod:", "--- history ---", "count=0"} {
		if !strings.Contains(f1Body1, want) {
			t.Errorf("f1 initial response = %q, want substring %q", f1Body1, want)
		}
	}

	// Confirm both actors from different atespaces landed on workers in the
	// shared pool's namespace.
	const sharedPoolNamespace = "ate-demo-multi-template-pool"
	for _, ref := range []resources.ActorRef{c1Ref, f1Ref} {
		actor, err := clients.SubstrateAPI.GetActor(ctx, &ateapi.GetActorRequest{
			Actor: &ateapi.ObjectRef{Atespace: ref.Atespace, Name: ref.Name},
		})
		if err != nil {
			t.Fatalf("GetActor(%s/%s): %v", ref.Atespace, ref.Name, err)
		}
		workerNS := actor.GetStatus().GetWorkerAssignment().GetWorkerNamespace()
		if workerNS != sharedPoolNamespace {
			t.Errorf("actor %s/%s assigned to worker namespace %q, want %q", ref.Atespace, ref.Name, workerNS, sharedPoolNamespace)
		}
	}

	// Suspend f1 and re-request it to verify history persists and count climbs.
	suspendActor(t, ctx, clients, fspersistAtespace, "f1", ateapi.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS)
	waitForActorState(t, ctx, clients, fspersistAtespace, "f1", ateapi.ActorState_ACTOR_STATE_SUSPENDED)

	f1Body2 := routerGetOK(t, ctx, router, f1Ref, "/")
	for _, want := range []string{"count=0", "count=1"} {
		if !strings.Contains(f1Body2, want) {
			t.Errorf("f1 response after suspend/resume = %q, want substring %q", f1Body2, want)
		}
	}
}

// testParkingWalkthrough follows demos/parking/README.md (section A):
// deploy 2-worker parking demo -> create p1..p3 -> occupy both workers with
// p1 and p2 -> request p3 so it parks -> async-suspend p1 -> verify p3
// completes with HTTP 200 and p1 reaches SUSPENDED.
func testParkingWalkthrough(t *testing.T, ctx context.Context, clients *e2e.Clients, router *e2e.RouterClient) {
	deployDemo(t, "parking")

	const (
		atespace = "ate-demo-parking"
		template = "parking"
	)
	for _, name := range []string{"p1", "p2", "p3"} {
		createActor(t, ctx, clients, atespace, template, name)
	}

	// Occupy both workers in the 2-replica pool.
	for _, name := range []string{"p1", "p2"} {
		_ = routerGetOK(t, ctx, router, resources.ActorRef{Atespace: atespace, Name: name}, "/")
		waitForActorState(t, ctx, clients, atespace, name, ateapi.ActorState_ACTOR_STATE_RUNNING)
	}

	dataplane := e2e.CurrentAtenetDataplane()
	parking, err := dataplane.NewParkingObserver(ctx)
	if err != nil {
		t.Fatalf("creating parking observer: %v", err)
	}
	defer parking.Close()

	// Request p3 while both workers are occupied so the request parks, then
	// async-suspend p1 (matching `kubectl ate suspend actor p1` in the README)
	// so the worker frees before snapshot upload within the 5s park budget.
	type result struct {
		resp *http.Response
		body string
		err  error
	}
	p3Ref := resources.ActorRef{Atespace: atespace, Name: "p3"}
	reqCtx, cancelReq := context.WithCancel(ctx)
	resCh := make(chan result, 1)
	received := false
	defer func() {
		cancelReq()
		if !received {
			<-resCh
		}
	}()
	go func() {
		resp, err := router.Get(reqCtx, p3Ref, "/")
		var body string
		if err == nil {
			b, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			body = string(b)
		}
		resCh <- result{resp, body, err}
	}()

	if last, err := parking.WaitForCount(ctx, func(active int) bool { return active >= 1 }); err != nil {
		select {
		case early := <-resCh:
			received = true
			if early.err != nil {
				t.Logf("p3 request returned early with error: %v", early.err)
			} else {
				t.Logf("p3 request returned early with status %d (body %q)", early.resp.StatusCode, early.body)
			}
		default:
		}
		t.Fatalf("waiting for p3 request to park (last active=%d): %v", last, err)
	}
	suspendActor(t, ctx, clients, atespace, "p1", ateapi.DurabilityMode_DURABILITY_MODE_ASYNCHRONOUS)

	res := <-resCh
	received = true
	if res.err != nil {
		t.Fatalf("parked request for p3 failed transport-level: %v", res.err)
	}
	if res.resp.StatusCode != http.StatusOK {
		t.Fatalf("parked request for p3: status = %d (body %q), want 200", res.resp.StatusCode, res.body)
	}
	if !strings.Contains(res.body, "preserved memory count: 1") {
		t.Errorf("parked request for p3 body = %q, want counter output", res.body)
	}
	waitForActorState(t, ctx, clients, atespace, "p1", ateapi.ActorState_ACTOR_STATE_SUSPENDED)
	waitForActorState(t, ctx, clients, atespace, "p3", ateapi.ActorState_ACTOR_STATE_RUNNING)
	if last, err := parking.WaitForCount(ctx, func(active int) bool { return active == 0 }); err != nil {
		t.Fatalf("waiting for parking slot to clear (last active=%d): %v", last, err)
	}
}

// deployDemo installs a bundled demo via `ate-setup deploy demo <name>` and
// registers a cleanup beforehand to uninstall it via `ate-setup delete demo
// <name>`, so a mid-deploy failure still cleans up partial resources.
func deployDemo(t *testing.T, name string) {
	t.Helper()
	t.Cleanup(func() {
		ateSetup(t, "delete", "demo", name)
	})
	ateSetup(t, "deploy", "demo", name)
}

// ateSetup runs this checkout's cmd/ate-setup with the same environment
// conventions as internal/e2e/upgrade: E2E_ATE_SETUP_CONFIG or
// E2E_ATE_SETUP_FLAGS when set, otherwise --kind.
func ateSetup(t *testing.T, args ...string) {
	t.Helper()
	root, err := e2e.FindRepoRoot()
	if err != nil {
		t.Fatalf("FindRepoRoot: %v", err)
	}
	cmd := []string{"run", filepath.Join(root, "cmd", "ate-setup")}
	switch {
	case os.Getenv("E2E_ATE_SETUP_CONFIG") != "":
		cmd = append(cmd, "--config="+os.Getenv("E2E_ATE_SETUP_CONFIG"))
	case os.Getenv("E2E_ATE_SETUP_FLAGS") != "":
		cmd = append(cmd, strings.Fields(os.Getenv("E2E_ATE_SETUP_FLAGS"))...)
	default:
		cmd = append(cmd, "--kind")
	}
	if e2e.KubeContext != "" {
		cmd = append(cmd, "--context="+e2e.KubeContext)
	}
	cmd = append(cmd, "--rollout-timeout=5m")
	cmd = append(cmd, args...)
	e2e.RunCmd(t, "go", cmd...)
}

func runSandboxCommand(t *testing.T, ctx context.Context, router *e2e.RouterClient, actorRef resources.ActorRef, shellCmd string) sandboxProcessResponse {
	t.Helper()
	payload, err := json.Marshal(sandboxProcessRequest{Command: []string{"sh", "-c", shellCmd}})
	if err != nil {
		t.Fatalf("marshaling sandbox request: %v", err)
	}
	resp, err := router.PostJSON(ctx, actorRef, "/process", payload)
	if err != nil {
		t.Fatalf("POST /process to %s/%s failed: %v", actorRef.Atespace, actorRef.Name, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("reading POST /process response: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST /process status = %d (body %q), want 200", resp.StatusCode, string(raw))
	}
	var out sandboxProcessResponse
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("unmarshaling POST /process response %q: %v", string(raw), err)
	}
	return out
}

func routerGetOK(t *testing.T, ctx context.Context, router *e2e.RouterClient, actorRef resources.ActorRef, path string) string {
	t.Helper()
	resp, err := router.Get(ctx, actorRef, path)
	if err != nil {
		t.Fatalf("GET %s on %s/%s failed: %v", path, actorRef.Atespace, actorRef.Name, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("reading GET %s response: %v", path, err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET %s on %s/%s status = %d (body %q), want 200", path, actorRef.Atespace, actorRef.Name, resp.StatusCode, string(body))
	}
	return string(body)
}

func createActor(t *testing.T, ctx context.Context, clients *e2e.Clients, atespace, templateName, name string) {
	t.Helper()
	if _, err := clients.SubstrateAPI.CreateActor(ctx, &ateapi.CreateActorRequest{
		Actor: &ateapi.Actor{
			Metadata:      &ateapi.ResourceMetadata{Atespace: atespace, Name: name},
			ActorTemplate: &ateapi.ObjectRef{Atespace: atespace, Name: templateName},
		},
	}); err != nil {
		t.Fatalf("failed to create actor %s/%s: %v", atespace, name, err)
	}
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		ref := &ateapi.ObjectRef{Atespace: atespace, Name: name}
		if _, err := e2e.RetryAborted(t, cleanupCtx, clients.SubstrateAPI.SuspendActor, &ateapi.SuspendActorRequest{
			Actor: ref,
		}); err != nil && status.Code(err) != codes.NotFound {
			t.Logf("cleanup SuspendActor(%s/%s): %v", atespace, name, err)
		}
		if _, err := e2e.RetryAborted(t, cleanupCtx, clients.SubstrateAPI.DeleteActor, &ateapi.DeleteActorRequest{
			Actor: ref,
		}); err != nil && status.Code(err) != codes.NotFound {
			t.Logf("cleanup DeleteActor(%s/%s): %v", atespace, name, err)
		}
	})
}

func suspendActor(t *testing.T, ctx context.Context, clients *e2e.Clients, atespace, name string, mode ateapi.DurabilityMode) {
	t.Helper()
	if _, err := e2e.RetryAborted(t, ctx, clients.SubstrateAPI.SuspendActor, &ateapi.SuspendActorRequest{
		Actor:   &ateapi.ObjectRef{Atespace: atespace, Name: name},
		Options: &ateapi.SuspendOptions{Mode: mode},
	}); err != nil {
		t.Fatalf("failed to suspend actor %s/%s: %v", atespace, name, err)
	}
}

func waitForActorState(t *testing.T, ctx context.Context, clients *e2e.Clients, atespace, name string, want ateapi.ActorState) {
	t.Helper()
	deadline := time.Now().Add(60 * time.Second)
	var (
		lastState ateapi.ActorState
		lastErr   error
	)
	for time.Now().Before(deadline) {
		resp, err := clients.SubstrateAPI.GetActor(ctx, &ateapi.GetActorRequest{
			Actor: &ateapi.ObjectRef{Atespace: atespace, Name: name},
		})
		if err == nil {
			lastErr = nil
			lastState = resp.GetStatus().GetState()
			if lastState == want {
				return
			}
			if (lastState == ateapi.ActorState_ACTOR_STATE_CRASHED || lastState == ateapi.ActorState_ACTOR_STATE_DELETING) && lastState != want {
				t.Fatalf("actor %s/%s entered %v while waiting for %v", atespace, name, lastState, want)
			}
		} else {
			if status.Code(err) == codes.NotFound {
				t.Fatalf("actor %s/%s not found while waiting for %v: %v", atespace, name, want, err)
			}
			lastErr = err
		}
		select {
		case <-ctx.Done():
			t.Fatalf("context canceled waiting for actor %s/%s to reach %v (last state=%v, last err=%v): %v", atespace, name, want, lastState, lastErr, ctx.Err())
		case <-time.After(1 * time.Second):
		}
	}
	t.Fatalf("timed out waiting for actor %s/%s to reach %v (last state=%v, last err=%v)", atespace, name, want, lastState, lastErr)
}
