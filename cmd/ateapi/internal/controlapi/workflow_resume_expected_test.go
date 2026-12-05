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

package controlapi

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/cmd/ateapi/internal/store/storetest"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/resources"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
)

func TestValidateResumeSnapshot(t *testing.T) {
	for _, tt := range []struct {
		name  string
		state ateapi.ActorState
		snap  *ateapi.Snapshot
		opt   *ateapi.ResumeActorRequest_Options
		want  codes.Code
	}{
		{name: "unconditional", state: ateapi.ActorState_ACTOR_STATE_SUSPENDED},
		{name: "matching durable", state: ateapi.ActorState_ACTOR_STATE_SUSPENDED, snap: &ateapi.Snapshot{Uuid: "snap-1", Generation: 1, DurableSnapshot: &ateapi.SnapshotStorage{State: ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED}}, opt: &ateapi.ResumeActorRequest_Options{SnapshotUuid: "snap-1", SnapshotGeneration: 1}},
		{name: "matching running pending", state: ateapi.ActorState_ACTOR_STATE_RUNNING, snap: &ateapi.Snapshot{Uuid: "snap-1", Generation: 1, DurableSnapshot: &ateapi.SnapshotStorage{State: ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_PENDING}}, opt: &ateapi.ResumeActorRequest_Options{SnapshotUuid: "snap-1", SnapshotGeneration: 1}},
		{name: "snapshot UUID mismatch", state: ateapi.ActorState_ACTOR_STATE_SUSPENDED, snap: &ateapi.Snapshot{Uuid: "snap-2", Generation: 1}, opt: &ateapi.ResumeActorRequest_Options{SnapshotUuid: "snap-1", SnapshotGeneration: 1}, want: codes.Aborted},
		{name: "snapshot generation mismatch", state: ateapi.ActorState_ACTOR_STATE_SUSPENDED, snap: &ateapi.Snapshot{Uuid: "snap-1", Generation: 2}, opt: &ateapi.ResumeActorRequest_Options{SnapshotUuid: "snap-1", SnapshotGeneration: 1}, want: codes.Aborted},
		{name: "no held snapshot", state: ateapi.ActorState_ACTOR_STATE_SUSPENDED, opt: &ateapi.ResumeActorRequest_Options{SnapshotUuid: "snap-1", SnapshotGeneration: 1}, want: codes.Aborted},
		{name: "wrong state", state: ateapi.ActorState_ACTOR_STATE_CRASHED, snap: &ateapi.Snapshot{Uuid: "snap-1", Generation: 1}, opt: &ateapi.ResumeActorRequest_Options{SnapshotUuid: "snap-1", SnapshotGeneration: 1}, want: codes.FailedPrecondition},
		{name: "pending upload", state: ateapi.ActorState_ACTOR_STATE_SUSPENDED, snap: &ateapi.Snapshot{Uuid: "snap-1", Generation: 1, DurableSnapshot: &ateapi.SnapshotStorage{State: ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_PENDING}}, opt: &ateapi.ResumeActorRequest_Options{SnapshotUuid: "snap-1", SnapshotGeneration: 1}, want: codes.Unavailable},
		{name: "missing durable copy", state: ateapi.ActorState_ACTOR_STATE_SUSPENDED, snap: &ateapi.Snapshot{Uuid: "snap-1", Generation: 1}, opt: &ateapi.ResumeActorRequest_Options{SnapshotUuid: "snap-1", SnapshotGeneration: 1}, want: codes.FailedPrecondition},
	} {
		t.Run(tt.name, func(t *testing.T) {
			actor := &ateapi.Actor{Status: &ateapi.ActorStatus{State: tt.state}}
			if tt.snap != nil {
				actor.Status.Snapshots = []*ateapi.Snapshot{tt.snap}
			}
			if got := apierror.Code((&ActorWorkflow{}).validateResumeSnapshot(context.Background(), actor, tt.opt)); got != tt.want {
				t.Errorf("validateResumeSnapshot() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestCheckResumeTemplate(t *testing.T) {
	options := &ateapi.ResumeActorRequest_Options{SnapshotUuid: "snap-1", SnapshotGeneration: 1}
	first := &ateapi.Actor{ActorTemplate: &ateapi.ObjectRef{Atespace: "ns", Name: "one"}}
	unchanged := &ateapi.Actor{ActorTemplate: proto.CloneOf(first.GetActorTemplate())}
	changed := &ateapi.Actor{ActorTemplate: &ateapi.ObjectRef{Atespace: "ns", Name: "two"}}
	if err := checkResumeTemplate(first, unchanged, options); err != nil {
		t.Fatalf("unchanged template: %v", err)
	}
	if got := apierror.Code(checkResumeTemplate(first, changed, options)); got != codes.Aborted {
		t.Fatalf("changed template = %v, want ABORTED", got)
	}
	if err := checkResumeTemplate(first, changed, nil); err != nil {
		t.Fatalf("unguarded template change: %v", err)
	}
}

func TestResumeActor_SnapshotOptions(t *testing.T) {
	pending := func(a *ateapi.Actor) {
		a.Status.Snapshots[0].DurableSnapshot.State = ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_PENDING
	}
	local := func(a *ateapi.Actor) { a.Status.AssignedNode, a.Status.Snapshots[0].Locality = "node-1", "node-1" }
	newer := func(a *ateapi.Actor) {
		a.Status.LastAssignedGeneration = 2
		a.Status.Snapshots = append(a.Status.Snapshots, newInProgressSnapshot(t, 2, ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY, "snap-2"))
	}
	changed := func(a *ateapi.Actor) {
		a.Status.State = ateapi.ActorState_ACTOR_STATE_SUSPENDED
		a.Status.Snapshots[0].Uuid, a.Status.Snapshots[0].Generation, a.Status.LastAssignedGeneration = "snap-2", 2, 2
	}
	for _, tc := range []struct {
		name, phase string
		mutate      func(*ateapi.Actor)
		request     func(*ateapi.ResumeActorRequest_Options)
		apiUpdate   bool
		noop        bool
		retry       bool
		diagnostic  string
		want        codes.Code
	}{
		{name: "matching checkpoint/durable"},
		{name: "invalid lifecycle state", mutate: func(a *ateapi.Actor) { a.Status.State = ateapi.ActorState_ACTOR_STATE_CRASHED }, diagnostic: "cannot resume a guarded snapshot", want: codes.FailedPrecondition},
		{name: "no held snapshot", mutate: func(a *ateapi.Actor) { a.Status.Snapshots = nil }, want: codes.Aborted},
		{name: "local checkpoint/no durable copy", mutate: func(a *ateapi.Actor) {
			local(a)
			a.Status.Snapshots[0].DurableSnapshot = nil
		}, want: codes.FailedPrecondition},
		{name: "local checkpoint/unspecified durable status", mutate: func(a *ateapi.Actor) {
			local(a)
			a.Status.Snapshots[0].DurableSnapshot.State = ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_UNSPECIFIED
		}, want: codes.FailedPrecondition},
		{name: "matching checkpoint/UUID mismatch", request: func(e *ateapi.ResumeActorRequest_Options) { e.SnapshotUuid = "other" }, diagnostic: "newest held snapshot", want: codes.Aborted},
		{name: "matching checkpoint/generation mismatch", request: func(e *ateapi.ResumeActorRequest_Options) { e.SnapshotGeneration = 2 }, diagnostic: "newest held snapshot", want: codes.Aborted},
		{name: "matching checkpoint/lost response identical retry", phase: "lost response"},
		{name: "matching checkpoint/retryable RESUMING", phase: "resuming"},
		{name: "matching checkpoint/newer durable overrides older local", mutate: func(a *ateapi.Actor) {
			local(a)
			next := proto.CloneOf(a.Status.Snapshots[0])
			next.Uuid, next.Generation, next.Locality = "snap-2", 2, ""
			a.Status.Snapshots = append(a.Status.Snapshots, next)
			a.Status.LastAssignedGeneration = 2
		}, request: func(e *ateapi.ResumeActorRequest_Options) { e.SnapshotUuid, e.SnapshotGeneration = "snap-2", 2 }},
		{name: "GetActor-ResumeActor race/intervening suspend", phase: "suspend", want: codes.Aborted},
		{name: "GetActor-ResumeActor race/source changes after preflight", phase: "lease", mutate: changed, want: codes.Aborted},
		{name: "GetActor-ResumeActor race/template changes before lease", phase: "lease", mutate: func(a *ateapi.Actor) { a.ActorTemplate.Name = "tmpl2" }, apiUpdate: true, retry: true, want: codes.Aborted},
		{name: "same-name replacement", phase: "replace", diagnostic: "uid", want: codes.Aborted},
		{name: "RUNNING/matching checkpoint", mutate: func(a *ateapi.Actor) { a.Status.State = ateapi.ActorState_ACTOR_STATE_RUNNING }, noop: true},
		{name: "RUNNING/pending held checkpoint", mutate: func(a *ateapi.Actor) {
			a.Status.State = ateapi.ActorState_ACTOR_STATE_RUNNING
			pending(a)
		}, noop: true},
		{name: "RUNNING/UUID mismatch", mutate: func(a *ateapi.Actor) { a.Status.State = ateapi.ActorState_ACTOR_STATE_RUNNING }, request: func(e *ateapi.ResumeActorRequest_Options) { e.SnapshotUuid = "other" }, diagnostic: "newest held snapshot", want: codes.Aborted},
		{name: "RUNNING/newer held snapshot under lease", phase: "lease", mutate: func(a *ateapi.Actor) {
			a.Status.State = ateapi.ActorState_ACTOR_STATE_RUNNING
			newer(a)
		}, diagnostic: "newest held snapshot", want: codes.Aborted},
		{name: "newer pending checkpoint/older completed refused", mutate: newer, want: codes.Aborted},
		{name: "newer pending checkpoint/matching upload unavailable", mutate: newer, request: func(e *ateapi.ResumeActorRequest_Options) { e.SnapshotUuid, e.SnapshotGeneration = "snap-2", 2 }, want: codes.Unavailable},
		{name: "template change/assignment conflict", phase: "conflict", mutate: func(a *ateapi.Actor) { a.ActorTemplate.Name = "tmpl2" }, apiUpdate: true, retry: true, want: codes.Aborted},
		{name: "matching checkpoint/assignment refresh rejects changed snapshot", phase: "conflict", mutate: func(a *ateapi.Actor) { a.Status.Snapshots[0].Uuid = "other" }, want: codes.Aborted},
		{name: "template change/unrelated update retries", phase: "conflict", mutate: func(a *ateapi.Actor) { a.WorkerSelector = &ateapi.Selector{} }},
		{name: "malformed expectation", phase: "malformed", request: func(e *ateapi.ResumeActorRequest_Options) { e.Uid = "not-a-uuid" }, want: codes.InvalidArgument},
		{name: "no expectation", phase: "unconditional", mutate: func(a *ateapi.Actor) { local(a); pending(a) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			st := newTestPersistence(t)
			newTestActorWorkflow(t, st, "ns", "tmpl1")
			if tc.apiUpdate {
				newTestActorWorkflow(t, st, "ns", "tmpl2")
			}
			seedRuntimeWorker(t, ctx, st, "pod-1", "node-1", testSandboxRuntime())
			w, atelet, _ := newWireFinalizeWorkflow(t, st)
			scheduling := newSchedulingWorkflow(t, ctx, st)
			w.scheduler, w.workerCache = scheduling.scheduler, scheduling.workerCache
			actor := storetest.MustCreateActor(t, ctx, st, &ateapi.Actor{
				Metadata:      &ateapi.ResourceMetadata{Atespace: "team-a", Name: "id1"},
				ActorTemplate: &ateapi.ObjectRef{Atespace: "ns", Name: "tmpl1"},
				Status: &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_SUSPENDED,
					LastAssignedGeneration: 1, Snapshots: []*ateapi.Snapshot{durableMemorySnapshot(t, testSandboxRuntime())}},
			})
			ref := resources.ActorRefFromActor(actor)
			s := &RPCService{gates: testGates, impl: newServiceImpl(st, testGates), actorWorkflow: w}
			observed, err := s.GetActor(ctx, &ateapi.GetActorRequest{Actor: ref.ToObjectRef()})
			if err != nil {
				t.Fatal(err)
			}
			req := &ateapi.ResumeActorRequest{Actor: ref.ToObjectRef(), Options: &ateapi.ResumeActorRequest_Options{
				Uid: observed.GetMetadata().GetUid(), SnapshotUuid: "snap-1", SnapshotGeneration: 1,
			}}
			if tc.request != nil {
				tc.request(req.Options)
			}
			injected := false
			mutate := func() {
				update := st.UpdateActor
				if tc.apiUpdate {
					update = newServiceImpl(st, testGates).UpdateActor
				}
				actor, err = update(ctx, ref, store.PreconditionFrom(actor), func(a *ateapi.Actor) error { tc.mutate(a); return nil })
				if err != nil {
					t.Fatal(err)
				}
				injected = true
			}
			counted := &leaseCountingStore{Interface: st}
			switch tc.phase {
			case "conflict":
				counted.Interface = &conflictInjectingStore{Interface: st, inject: mutate}
			case "lease":
				counted.Interface = &resumeLeaseChangingStore{Interface: st, beforeAcquire: mutate}
			case "resuming":
				tmpl, err := resolveActorTemplate(ctx, st, actor)
				if err != nil {
					t.Fatal(err)
				}
				actor, _, err = w.ensureWorkerAssigned(ctx, ref, actor, tmpl, store.Precondition{}, req.Options)
				if err != nil || actor.GetStatus().GetState() != ateapi.ActorState_ACTOR_STATE_RESUMING {
					t.Fatalf("persist RESUMING: %v, %v", actor, err)
				}
			case "suspend":
				if _, err := s.ResumeActor(ctx, &ateapi.ResumeActorRequest{Actor: ref.ToObjectRef()}); err != nil {
					t.Fatal(err)
				}
				if _, err := s.SuspendActor(ctx, &ateapi.SuspendActorRequest{Actor: ref.ToObjectRef(), Options: &ateapi.SuspendOptions{Mode: ateapi.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS}}); err != nil {
					t.Fatal(err)
				}
				actor = mustReadActor(t, ctx, st, ref)
				if latest := snapshotAtLatestGeneration(actor.GetStatus()); latest.GetGeneration() != 2 || latest.GetUuid() == "snap-1" {
					t.Fatalf("intervening suspend did not replace checkpoint: %v", latest)
				}
			case "replace":
				if _, err := st.DeleteActor(ctx, ref, store.Precondition{}); err != nil {
					t.Fatal(err)
				}
				actor.Metadata = &ateapi.ResourceMetadata{Atespace: ref.Atespace, Name: ref.Name}
				actor = storetest.MustCreateActor(t, ctx, st, actor)
			case "malformed":
				// Invalid input must fail with no workflow or external dependencies.
				s = &RPCService{gates: testGates}
			default:
				if tc.mutate != nil {
					mutate()
				}
				if tc.phase == "unconditional" {
					req.Options = nil
				}
			}
			w.store = counted
			previousRestore, previousRun := atelet.requests()
			resp, err := s.ResumeActor(ctx, req)
			if got := apierror.Code(err); got != tc.want {
				t.Fatalf("ResumeActor = %v (%v), want %v", got, err, tc.want)
			}
			wantLeases := 1
			if tc.phase == "malformed" || tc.phase == "replace" {
				wantLeases = 0
			}
			if counted.acquireCalls != wantLeases {
				t.Errorf("lease acquisitions = %d, want %d", counted.acquireCalls, wantLeases)
			}
			if (tc.phase == "conflict" || tc.phase == "lease") && !injected {
				t.Error("concurrent update was not injected")
			}
			restore, run := atelet.requests()
			after := mustReadActor(t, ctx, st, ref)
			if tc.want != codes.OK {
				if tc.diagnostic != "" {
					var details []string
					if tc.diagnostic == "uid" {
						details = []string{req.GetOptions().GetUid()}
					} else if tc.diagnostic == "newest held snapshot" {
						held := latestSnapshot(after.GetStatus(), func(*ateapi.Snapshot) bool { return true })
						details = []string{held.GetUuid(), fmt.Sprintf("generation %d", held.GetGeneration()), req.GetOptions().GetSnapshotUuid(), fmt.Sprintf("generation %d", req.GetOptions().GetSnapshotGeneration())}
					}
					for _, detail := range append(details, tc.diagnostic) {
						if !strings.Contains(err.Error(), detail) {
							t.Errorf("rejection %q omits %q", err, detail)
						}
					}
				}
				if !proto.Equal(restore, previousRestore) || !proto.Equal(run, previousRun) || !proto.Equal(after, actor) {
					t.Error("rejected resume called atelet or changed actor")
				}
				if assignment := firstAssignment(t, st, testWorkerUID("pod-1")); assignment != nil {
					t.Errorf("rejected resume retained worker assignment: %v", assignment)
				}
				worker, err := st.GetWorker(ctx, testWorkerUID("pod-1"))
				if err != nil || worker.GetStatus().GetAllocated().GetActors() != 0 {
					t.Errorf("rejected resume retained capacity: worker=%v, err=%v", worker, err)
				}
				if !tc.retry {
					return
				}
				// The same checkpoint can resume after reloading the new template.
				resp, err = s.ResumeActor(ctx, req)
				if err != nil {
					t.Fatalf("identical retry after template change: %v", err)
				}
				if counted.acquireCalls != 2 {
					t.Errorf("lease acquisitions after retry = %d, want 2", counted.acquireCalls)
				}
				after = mustReadActor(t, ctx, st, ref)
				restore, run = atelet.requests()
			}
			if tc.noop {
				if resp.GetResumed() || !proto.Equal(resp.GetActor(), actor) || !proto.Equal(after, actor) || !proto.Equal(restore, previousRestore) || !proto.Equal(run, previousRun) {
					t.Errorf("already-running resume was not a no-op: %v", resp)
				}
				return
			}
			if !resp.GetResumed() || after.GetStatus().GetState() != ateapi.ActorState_ACTOR_STATE_RUNNING {
				t.Errorf("resume did not finish: %v", resp)
			}
			if !proto.Equal(after.GetWorkerSelector(), actor.GetWorkerSelector()) {
				t.Error("resume lost updated worker selector")
			}
			wantUUID, wantGeneration := "snap-1", int32(1)
			if req.Options != nil {
				wantUUID, wantGeneration = req.Options.GetSnapshotUuid(), req.Options.GetSnapshotGeneration()
			}
			if restore.GetSnapshot().GetSnapshotUuid() != wantUUID || restore.GetSnapshot().GetGeneration() != wantGeneration || run != nil {
				t.Errorf("restore = %v, run = %v; want snapshot %q generation %d", restore, run, wantUUID, wantGeneration)
			}
			if tc.phase == "lost response" {
				// The first response is lost; retry the original request unchanged.
				atelet.mu.Lock()
				atelet.restore, atelet.run = nil, nil
				atelet.mu.Unlock()
				retry, err := s.ResumeActor(ctx, req)
				if err != nil {
					t.Fatalf("identical retry after success: %v", err)
				}
				restore, run = atelet.requests()
				if retry.GetResumed() || !proto.Equal(retry.GetActor(), after) || !proto.Equal(mustReadActor(t, ctx, st, ref), after) || restore != nil || run != nil {
					t.Errorf("identical retry was not a no-op: %v", retry)
				}
				if counted.acquireCalls != 2 {
					t.Errorf("lease acquisitions after retry = %d, want 2", counted.acquireCalls)
				}
			}
		})
	}
}

// resumeLeaseChangingStore changes the source after preflight, before the lease.
type resumeLeaseChangingStore struct {
	store.Interface
	beforeAcquire func()
}

func (s *resumeLeaseChangingStore) AcquireLease(ctx context.Context, key string) (*store.Lease, error) {
	s.beforeAcquire()
	return s.Interface.AcquireLease(ctx, key)
}
