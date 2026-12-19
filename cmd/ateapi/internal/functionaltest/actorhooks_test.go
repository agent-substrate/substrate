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

package functionaltest

import (
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/testing/protocmp"

	"go.ate.dev/substrate/api/ateapi/v1"
	hookv1 "go.ate.dev/substrate/api/hook/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/functionaltest/harness"
	"go.ate.dev/substrate/internal/preview"
)

// Creating an actor invokes OnCreateActor over TLS 1.3 mTLS with the finalized
// actor (pre-assigned metadata, snapshots, and initial external volumes) matching
// the CreateActor response and the caller's mTLS principal, and persists the
// actor when the hook returns DECISION_ALLOW.
func TestActorHookCreateAllows(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewClient(), harness.WithPreviewServer(preview.GateExternalVolumes, preview.GateAPIActorHooks), harness.WithActorHooks())
	as := h.CreateAtespace("hooked")
	pool := h.CreateWorkerPool("pool1", nil)
	h.AddWorker(pool, h.Node("a"))
	tmpl := h.NewTemplate(as, pool, h.WithExternalVolume("data", "/data"))

	rec := h.ActorHooks.RecordCalls()
	created, err := h.Control.CreateActor(t.Context(), &ateapi.CreateActorRequest{
		Actor: &ateapi.Actor{
			Metadata:      &ateapi.ResourceMetadata{Atespace: as, Name: "actor-hooked"},
			ActorTemplate: &ateapi.ObjectRef{Atespace: as, Name: tmpl.GetMetadata().GetName()},
		},
	})
	if err != nil {
		t.Fatalf("CreateActor: %v", err)
	}

	assertCalls(t, rec, harness.HookOnCreateActor)
	req := onlyCall[*hookv1.OnCreateActorRequest](t, rec)
	if diff := cmp.Diff(created, req.GetActor(), protocmp.Transform()); diff != "" {
		t.Errorf("OnCreateActor actor (-want +got):\n%s", diff)
	}
	if req.GetActor().GetMetadata().GetUid() == "" || req.GetActor().GetMetadata().GetVersion() != 1 {
		t.Errorf("expected pre-assigned uid and version=1, got %v", req.GetActor().GetMetadata())
	}
	if req.GetActor().GetStatus().GetState() != ateapi.ActorState_ACTOR_STATE_SUSPENDED {
		t.Errorf("OnCreateActor state = %v, want SUSPENDED", req.GetActor().GetStatus().GetState())
	}
	if len(req.GetActor().GetStatus().GetExternalVolumes()) != 1 || len(req.GetActor().GetStatus().GetSnapshots()) != 1 {
		t.Errorf("expected 1 external volume and 1 snapshot, got vols=%d snaps=%d",
			len(req.GetActor().GetStatus().GetExternalVolumes()), len(req.GetActor().GetStatus().GetSnapshots()))
	}
	wantCaller := &hookv1.CallerPrincipal{
		Principal: &hookv1.CallerPrincipal_Mtls{Mtls: &hookv1.MTLSPrincipal{SpiffeId: harness.ClientID("harness-client")}},
	}
	if diff := cmp.Diff(wantCaller, req.GetCallerPrincipal(), protocmp.Transform()); diff != "" {
		t.Errorf("CallerPrincipal (-want +got):\n%s", diff)
	}
}

// Configuring tls.server_name as a spiffe:// URI SAN verifies the hook server's
// SPIFFE identity over TLS 1.3 mTLS during CreateActor.
func TestActorHookCreateSPIFFEServerName(t *testing.T) {
	t.Parallel()
	const hookSPIFFE = "spiffe://hook.harness.local/ns/default/sa/hook"
	h := harness.New(t,
		harness.WithPreviewServer(preview.GateAPIActorHooks),
		harness.WithActorHooks(harness.WithHookSPIFFEID(hookSPIFFE)),
	)
	as := h.CreateAtespace("hooked")
	pool := h.CreateWorkerPool("pool1", nil)
	h.AddWorker(pool, h.Node("a"))
	tmpl := h.NewTemplate(as, pool)

	rec := h.ActorHooks.RecordCalls()
	created, err := h.Control.CreateActor(t.Context(), &ateapi.CreateActorRequest{
		Actor: &ateapi.Actor{
			Metadata:      &ateapi.ResourceMetadata{Atespace: as, Name: "actor-spiffe"},
			ActorTemplate: &ateapi.ObjectRef{Atespace: as, Name: tmpl.GetMetadata().GetName()},
		},
	})
	if err != nil {
		t.Fatalf("CreateActor: %v", err)
	}

	assertCalls(t, rec, harness.HookOnCreateActor)
	req := onlyCall[*hookv1.OnCreateActorRequest](t, rec)
	if diff := cmp.Diff(created, req.GetActor(), protocmp.Transform()); diff != "" {
		t.Errorf("OnCreateActor actor (-want +got):\n%s", diff)
	}
}

// Explicit hook denials on CreateActor return the mapped gRPC status code and
// status message, leave no actor in storage, and send no compensating delete.
func TestActorHookCreateDenials(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewServer(preview.GateAPIActorHooks), harness.WithActorHooks())
	as := h.CreateAtespace("hooked")
	pool := h.CreateWorkerPool("pool1", nil)
	h.AddWorker(pool, h.Node("a"))
	tmpl := h.NewTemplate(as, pool)

	cases := []struct {
		name     string
		decision hookv1.Decision
		wantCode codes.Code
		msg      string
	}{
		{name: "permission denied", decision: hookv1.Decision_DECISION_PERMISSION_DENIED, wantCode: codes.PermissionDenied, msg: "quota policy denied"},
		{name: "invalid argument", decision: hookv1.Decision_DECISION_INVALID_ARGUMENT, wantCode: codes.InvalidArgument, msg: "invalid actor label"},
		{name: "resource exhausted", decision: hookv1.Decision_DECISION_RESOURCE_EXHAUSTED, wantCode: codes.ResourceExhausted, msg: "tenant quota full"},
	}

	for i, tc := range cases {
		h.ActorHooks.QueueDecision(harness.HookOnCreateActor, tc.decision, tc.msg)
		rec := h.ActorHooks.RecordCalls()
		actorName := "actor-deny-" + string(rune('a'+i))
		_, err := h.Control.CreateActor(t.Context(), &ateapi.CreateActorRequest{
			Actor: &ateapi.Actor{
				Metadata:      &ateapi.ResourceMetadata{Atespace: as, Name: actorName},
				ActorTemplate: &ateapi.ObjectRef{Atespace: as, Name: tmpl.GetMetadata().GetName()},
			},
		})
		if status.Code(err) != tc.wantCode {
			t.Errorf("%s: CreateActor code = %v, want %v (err=%v)", tc.name, status.Code(err), tc.wantCode, err)
		}
		if !strings.Contains(status.Convert(err).Message(), tc.msg) {
			t.Errorf("%s: error %q missing %q", tc.name, status.Convert(err).Message(), tc.msg)
		}
		assertCalls(t, rec, harness.HookOnCreateActor)
		if _, getErr := h.Control.GetActor(t.Context(), &ateapi.GetActorRequest{
			Actor: &ateapi.ObjectRef{Atespace: as, Name: actorName},
		}); status.Code(getErr) != codes.NotFound {
			t.Errorf("%s: GetActor = %v, want NotFound", tc.name, getErr)
		}
	}
}

// Returning DECISION_UNSPECIFIED from OnCreateActor fails closed with
// UNAVAILABLE, leaves no actor in storage, and sends a compensating
// OnDeleteActor carrying the pre-assigned uid.
func TestActorHookCreateUnspecifiedFailsClosedWithRollback(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewServer(preview.GateAPIActorHooks), harness.WithActorHooks())
	as := h.CreateAtespace("hooked")
	pool := h.CreateWorkerPool("pool1", nil)
	h.AddWorker(pool, h.Node("a"))
	tmpl := h.NewTemplate(as, pool)

	h.ActorHooks.QueueDecision(harness.HookOnCreateActor, hookv1.Decision_DECISION_UNSPECIFIED, "")
	rec := h.ActorHooks.RecordCalls()
	_, err := h.Control.CreateActor(t.Context(), &ateapi.CreateActorRequest{
		Actor: &ateapi.Actor{
			Metadata:      &ateapi.ResourceMetadata{Atespace: as, Name: "actor-unspec"},
			ActorTemplate: &ateapi.ObjectRef{Atespace: as, Name: tmpl.GetMetadata().GetName()},
		},
	})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("CreateActor code = %v, want Unavailable", status.Code(err))
	}

	assertCalls(t, rec, harness.HookOnCreateActor, harness.HookOnDeleteActor)
	calls := rec.Calls()
	createReq := calls[0].Request.(*hookv1.OnCreateActorRequest)
	deleteReq := calls[1].Request.(*hookv1.OnDeleteActorRequest)
	if deleteReq.GetUid() == "" || deleteReq.GetUid() != createReq.GetActor().GetMetadata().GetUid() {
		t.Errorf("rollback uid = %q, want %q", deleteReq.GetUid(), createReq.GetActor().GetMetadata().GetUid())
	}
	if _, getErr := h.Control.GetActor(t.Context(), &ateapi.GetActorRequest{
		Actor: &ateapi.ObjectRef{Atespace: as, Name: "actor-unspec"},
	}); status.Code(getErr) != codes.NotFound {
		t.Errorf("GetActor = %v, want NotFound", getErr)
	}
}

// Blocking OnCreateActor past the configured hook timeout fails CreateActor with
// UNAVAILABLE, sends a compensating OnDeleteActor with the pre-assigned uid,
// and leaves no actor in storage.
func TestActorHookCreateTimeoutSendsRollback(t *testing.T) {
	t.Parallel()
	h := harness.New(t,
		harness.WithPreviewServer(preview.GateAPIActorHooks),
		harness.WithActorHooks(harness.WithHookTimeout(80*time.Millisecond)),
	)
	as := h.CreateAtespace("hooked")
	pool := h.CreateWorkerPool("pool1", nil)
	h.AddWorker(pool, h.Node("a"))
	tmpl := h.NewTemplate(as, pool)

	gate := h.ActorHooks.On(harness.HookOnCreateActor).Block()

	rec := h.ActorHooks.RecordCalls()
	_, err := h.Control.CreateActor(t.Context(), &ateapi.CreateActorRequest{
		Actor: &ateapi.Actor{
			Metadata:      &ateapi.ResourceMetadata{Atespace: as, Name: "actor-timeout"},
			ActorTemplate: &ateapi.ObjectRef{Atespace: as, Name: tmpl.GetMetadata().GetName()},
		},
	})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("CreateActor code = %v, want Unavailable (err=%v)", status.Code(err), err)
	}
	gate.Wait(t)

	assertCalls(t, rec, harness.HookOnCreateActor, harness.HookOnDeleteActor)
	calls := rec.Calls()
	createReq := calls[0].Request.(*hookv1.OnCreateActorRequest)
	deleteReq := calls[1].Request.(*hookv1.OnDeleteActorRequest)
	if deleteReq.GetUid() == "" || deleteReq.GetUid() != createReq.GetActor().GetMetadata().GetUid() {
		t.Errorf("rollback uid = %q, want %q", deleteReq.GetUid(), createReq.GetActor().GetMetadata().GetUid())
	}
	if _, getErr := h.Control.GetActor(t.Context(), &ateapi.GetActorRequest{
		Actor: &ateapi.ObjectRef{Atespace: as, Name: "actor-timeout"},
	}); status.Code(getErr) != codes.NotFound {
		t.Errorf("GetActor = %v, want NotFound", getErr)
	}
}

// UpdateActor invokes OnUpdateActor with old and new actor states and persists
// changes when allowed; a hook denial aborts the update leaving the actor
// unchanged; ResumeActor and SuspendActor never invoke OnUpdateActor.
func TestActorHookUpdateAllowsAndDeniesAndSkipsInternalTransitions(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewServer(preview.GateAPIActorHooks), harness.WithActorHooks())
	as := h.CreateAtespace("hooked")
	pool := h.CreateWorkerPool("pool1", map[string]string{"tier": "1"})
	h.AddWorker(pool, h.Node("a"))
	actor := h.NewActor(as, h.NewTemplate(as, pool))
	ref := harness.ActorRef(actor)

	before := h.GetActor(ref)
	toUpdate := mutated(before, func(a *ateapi.Actor) {
		a.WorkerSelector = &ateapi.Selector{MatchLabels: map[string]string{"tier": "1"}}
	})

	rec := h.ActorHooks.RecordCalls()
	updated, err := h.Control.UpdateActor(t.Context(), &ateapi.UpdateActorRequest{Actor: toUpdate})
	if err != nil {
		t.Fatalf("UpdateActor: %v", err)
	}
	assertCalls(t, rec, harness.HookOnUpdateActor)
	updReq := onlyCall[*hookv1.OnUpdateActorRequest](t, rec)
	if diff := cmp.Diff(before, updReq.GetOldActor(), protocmp.Transform()); diff != "" {
		t.Errorf("OnUpdateActor old_actor (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff(updated, updReq.GetActor(), protocmp.Transform(), ignoreVersion, ignoreUpdateTime); diff != "" {
		t.Errorf("OnUpdateActor actor (-want +got):\n%s", diff)
	}
	wantCaller := &hookv1.CallerPrincipal{
		Principal: &hookv1.CallerPrincipal_Mtls{Mtls: &hookv1.MTLSPrincipal{SpiffeId: harness.ClientID("harness-client")}},
	}
	if diff := cmp.Diff(wantCaller, updReq.GetCallerPrincipal(), protocmp.Transform()); diff != "" {
		t.Errorf("OnUpdateActor CallerPrincipal (-want +got):\n%s", diff)
	}

	h.ActorHooks.QueueDecision(harness.HookOnUpdateActor, hookv1.Decision_DECISION_PERMISSION_DENIED, "mutation denied")
	deniedUpdate := mutated(updated, func(a *ateapi.Actor) {
		a.WorkerSelector = &ateapi.Selector{MatchLabels: map[string]string{"tier": "2"}}
	})
	if _, err := h.Control.UpdateActor(t.Context(), &ateapi.UpdateActorRequest{Actor: deniedUpdate}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("denied UpdateActor = %v, want PermissionDenied", err)
	}
	afterDenied := h.GetActor(ref)
	if diff := cmp.Diff(updated, afterDenied, protocmp.Transform()); diff != "" {
		t.Errorf("actor changed after denied UpdateActor (-want +got):\n%s", diff)
	}

	transitionRec := h.ActorHooks.RecordCalls()
	if _, err := h.ResumeActorWithRetries(t.Context(), &ateapi.ResumeActorRequest{Actor: ref}); err != nil {
		t.Fatalf("ResumeActor: %v", err)
	}
	if _, err := h.Control.SuspendActor(t.Context(), &ateapi.SuspendActorRequest{
		Actor:   ref,
		Options: &ateapi.SuspendOptions{Mode: ateapi.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS},
	}); err != nil {
		t.Fatalf("SuspendActor: %v", err)
	}
	assertCalls(t, transitionRec)
}

// DeleteActor invokes OnDeleteActor best-effort and succeeds even when the hook
// endpoint fails with Unavailable.
func TestActorHookDeleteBestEffort(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewServer(preview.GateAPIActorHooks), harness.WithActorHooks())
	as := h.CreateAtespace("hooked")
	pool := h.CreateWorkerPool("pool1", nil)
	h.AddWorker(pool, h.Node("a"))
	actor := h.NewActor(as, h.NewTemplate(as, pool))
	ref := harness.ActorRef(actor)

	h.ActorHooks.On(harness.HookOnDeleteActor).FailNext(harness.ErrUnavailable)
	rec := h.ActorHooks.RecordCalls()
	if _, err := h.Control.DeleteActor(t.Context(), &ateapi.DeleteActorRequest{Actor: ref}); err != nil {
		t.Fatalf("DeleteActor: %v", err)
	}

	assertCalls(t, rec, harness.HookOnDeleteActor)
	delReq := onlyCall[*hookv1.OnDeleteActorRequest](t, rec)
	if delReq.GetAtespace() != as || delReq.GetName() != actor.GetMetadata().GetName() || delReq.GetUid() != actor.GetMetadata().GetUid() {
		t.Errorf("OnDeleteActor target mismatch: got %v", delReq)
	}
	if _, err := h.Control.GetActor(t.Context(), &ateapi.GetActorRequest{Actor: ref}); status.Code(err) != codes.NotFound {
		t.Errorf("GetActor after delete = %v, want NotFound", err)
	}
}

// Golden actors stay bypassed when include_golden_actors is false while user
// actors invoke hooks.
func TestActorHookExcludesGoldenActorsByDefault(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewServer(preview.GateAPIActorHooks), harness.WithActorHooks())
	as := h.CreateAtespace("team-wild")
	pool := h.CreateWorkerPool("pool1", nil)
	h.AddWorker(pool, h.Node("a"))

	rec := h.ActorHooks.RecordCalls()
	tmpl := h.NewTemplate(as, pool)
	assertCalls(t, rec)

	created, err := h.Control.CreateActor(t.Context(), &ateapi.CreateActorRequest{
		Actor: &ateapi.Actor{
			Metadata:      &ateapi.ResourceMetadata{Atespace: as, Name: "user-wild"},
			ActorTemplate: &ateapi.ObjectRef{Atespace: as, Name: tmpl.GetMetadata().GetName()},
		},
	})
	if err != nil {
		t.Fatalf("CreateActor: %v", err)
	}
	assertCalls(t, rec, harness.HookOnCreateActor)
	req := onlyCall[*hookv1.OnCreateActorRequest](t, rec)
	if diff := cmp.Diff(created, req.GetActor(), protocmp.Transform()); diff != "" {
		t.Errorf("OnCreateActor actor (-want +got):\n%s", diff)
	}
}

// Enabling include_golden_actors invokes OnCreateActor and OnDeleteActor for
// golden actors with caller_principal unset, and retries transient Unavailable
// hook failures until the golden snapshot succeeds.
func TestActorHookGoldenActorAllowAndUnavailableRetry(t *testing.T) {
	t.Parallel()
	h := harness.New(t,
		harness.WithPreviewServer(preview.GateAPIActorHooks),
		harness.WithActorHooks(harness.WithIncludeGoldenActors(true)),
	)
	as := h.CreateAtespace("team-golden-allow")
	pool := h.CreateWorkerPool("pool1", nil)
	h.AddWorker(pool, h.Node("a"))

	h.ActorHooks.On(harness.HookOnCreateActor).FailNext(harness.ErrUnavailable)
	rec := h.ActorHooks.RecordCalls()

	tmpl := h.NewTemplate(as, pool)
	if tmpl.GetStatus().GetGoldenSnapshotStatus().GetGoldenTag() == nil {
		t.Fatalf("expected golden tag to be ready")
	}

	calls := rec.Calls()
	if len(calls) < 3 {
		t.Fatalf("expected Unavailable create + retry create + cleanup delete, got %v", calls)
	}
	for _, call := range calls {
		switch req := call.Request.(type) {
		case *hookv1.OnCreateActorRequest:
			if req.GetCallerPrincipal() != nil {
				t.Errorf("golden OnCreateActor caller_principal = %v, want nil", req.GetCallerPrincipal())
			}
		case *hookv1.OnDeleteActorRequest:
			if req.GetCallerPrincipal() != nil {
				t.Errorf("golden OnDeleteActor caller_principal = %v, want nil", req.GetCallerPrincipal())
			}
		}
	}
}

// Denying a golden actor with PERMISSION_DENIED when include_golden_actors is
// enabled records a terminal error on the template's golden snapshot status
// and stops retrying OnCreateActor.
func TestActorHookGoldenActorDenialStopsRetrying(t *testing.T) {
	t.Parallel()
	h := harness.New(t,
		harness.WithPreviewServer(preview.GateAPIActorHooks),
		harness.WithActorHooks(harness.WithIncludeGoldenActors(true)),
	)
	as := h.CreateAtespace("team-golden-deny")
	pool := h.CreateWorkerPool("pool1", nil)
	h.AddWorker(pool, h.Node("a"))

	h.ActorHooks.SetDefaultDecision(harness.HookOnCreateActor, hookv1.Decision_DECISION_PERMISSION_DENIED, "golden quota exceeded")
	rec := h.ActorHooks.RecordCalls()

	created, err := h.Control.CreateActorTemplate(t.Context(), &ateapi.CreateActorTemplateRequest{
		ActorTemplate: &ateapi.ActorTemplate{
			Metadata: &ateapi.ResourceMetadata{Atespace: as, Name: "tmpl-golden-deny"},
			Containers: []*ateapi.Container{{
				Name:    "main",
				Image:   harness.Image,
				Command: []string{"/main"},
				WakeupProbe: &ateapi.WakeupProbe{
					HttpGet: &ateapi.HttpGetAction{Path: "/healthz", Port: 8080},
				},
			}},
			WorkerSelector: &ateapi.Selector{MatchLabels: pool.Labels},
			Resources:      &ateapi.ResourceRequirements{Limits: templateResources()},
		},
	})
	if err != nil {
		t.Fatalf("CreateActorTemplate: %v", err)
	}
	ref := &ateapi.ObjectRef{Atespace: as, Name: created.GetMetadata().GetName()}

	var got *ateapi.ActorTemplate
	h.Eventually("golden snapshot records terminal hook denial", func() bool {
		tGot, err := h.Control.GetActorTemplate(t.Context(), &ateapi.GetActorTemplateRequest{ActorTemplate: ref})
		if err != nil {
			return false
		}
		got = tGot
		return got.GetStatus().GetGoldenSnapshotStatus().GetErrorMessage() != ""
	})

	errMsg := got.GetStatus().GetGoldenSnapshotStatus().GetErrorMessage()
	if !strings.Contains(errMsg, "golden quota exceeded") {
		t.Errorf("ErrorMessage = %q, want substring %q", errMsg, "golden quota exceeded")
	}
	assertCalls(t, rec, harness.HookOnCreateActor)
}
