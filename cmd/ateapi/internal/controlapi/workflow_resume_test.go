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
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/scheduling"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/cmd/ateapi/internal/store/storetest"
	"go.ate.dev/substrate/cmd/ateapi/internal/workercache"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/ateattr"
	"go.ate.dev/substrate/internal/ateinterceptors"
	"go.ate.dev/substrate/internal/hardware"
	"go.ate.dev/substrate/internal/installdefaults"
	"go.ate.dev/substrate/internal/preview"
	"go.ate.dev/substrate/internal/proto/ateletpb"
	"go.ate.dev/substrate/internal/resources"
	"go.ate.dev/substrate/internal/volume"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/testing/protocmp"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
)

// TestSchedulerRecordable guards the retry-dedup rule: the assignment loop
// re-runs attempts on store.ErrVersionConflict, and those attempts (raw or
// wrapped) must not be recorded, while the terminal success or real error
// must be.
func TestSchedulerRecordable(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{name: "success is recorded", err: nil, want: true},
		{name: "version conflict is skipped", err: store.ErrVersionConflict, want: false},
		{name: "wrapped version conflict is skipped", err: fmt.Errorf("update worker: %w", store.ErrVersionConflict), want: false},
		{name: "filled up worker is skipped", err: errWorkerFilledUp, want: false},
		{name: "wrapped filled up worker is skipped", err: fmt.Errorf("bind actor: %w", errWorkerFilledUp), want: false},
		{name: "real error is recorded", err: status.Error(codes.Internal, "boom"), want: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := schedulerRecordable(tt.err); got != tt.want {
				t.Errorf("schedulerRecordable(%v) = %v, want %v", tt.err, got, tt.want)
			}
		})
	}
}

type leaseCountingStore struct {
	store.Interface
	acquireCalls int
}

func (s *leaseCountingStore) AcquireLease(ctx context.Context, key string) (*store.Lease, error) {
	s.acquireCalls++
	return s.Interface.AcquireLease(ctx, key)
}

func TestResumeActor_RunningFastPathDoesNotAcquireLease(t *testing.T) {
	ctx := context.Background()
	persistence := newTestPersistence(t)
	created := storetest.MustCreateActor(t, ctx, persistence, &ateapi.Actor{
		Metadata: &ateapi.ResourceMetadata{Atespace: "team-a", Name: "id1"},
		Status:   &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_RUNNING},
	})
	st := &leaseCountingStore{Interface: persistence}
	w := &ActorWorkflow{gates: testGates, store: st}

	got, resumed, err := w.ResumeActor(ctx, resources.ActorRef{Atespace: "team-a", Name: "id1"}, store.Precondition{})
	if err != nil {
		t.Fatalf("ResumeActor: %v", err)
	}
	if resumed {
		t.Error("ResumeActor resumed = true, want false")
	}
	if !proto.Equal(got, created) {
		t.Errorf("ResumeActor actor = %v, want %v", got, created)
	}
	if st.acquireCalls != 0 {
		t.Errorf("AcquireLease calls = %d, want 0", st.acquireCalls)
	}
}

func TestResumeActor_NonResumableFastPathDoesNotAcquireLease(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	persistence := newTestPersistence(t)

	for _, state := range []ateapi.ActorState{
		ateapi.ActorState_ACTOR_STATE_CRASHED,
		ateapi.ActorState_ACTOR_STATE_DELETING,
	} {
		t.Run(state.String(), func(t *testing.T) {
			actorRef := resources.ActorRef{Atespace: "team-a", Name: fmt.Sprintf("id%d", state)}
			created := storetest.MustCreateActor(t, ctx, persistence, &ateapi.Actor{
				Metadata: &ateapi.ResourceMetadata{Atespace: actorRef.Atespace, Name: actorRef.Name},
				Status:   &ateapi.ActorStatus{State: state},
			})
			lease, err := persistence.AcquireLease(ctx, actorLeaseKey(actorRef))
			if err != nil {
				t.Fatalf("AcquireLease: %v", err)
			}
			defer lease.Close()

			wantMsg := fmt.Sprintf("Actor %s cannot be resumed from %v", actorRef, state)
			tests := []struct {
				name         string
				precondition store.Precondition
				wantCode     codes.Code
				wantMsg      string
			}{
				{
					name:     "empty precondition",
					wantCode: codes.FailedPrecondition,
					wantMsg:  wantMsg,
				},
				{
					name:         "version mismatch",
					precondition: store.Precondition{Version: created.GetMetadata().GetVersion() + 1},
					wantCode:     codes.Aborted,
				},
				{
					name:         "uid mismatch",
					precondition: store.Precondition{UID: "00000000-0000-0000-0000-000000000099"},
					wantCode:     codes.Aborted,
				},
			}

			for _, tt := range tests {
				t.Run(tt.name, func(t *testing.T) {
					st := &leaseCountingStore{Interface: persistence}
					w := &ActorWorkflow{gates: testGates, store: st}

					got, resumed, err := w.ResumeActor(ctx, actorRef, tt.precondition)
					stErr, ok := apierror.FromError(err)
					if !ok {
						t.Fatalf("apierror.FromError(%v) ok = false, want true", err)
					}
					if stErr.Code() != tt.wantCode {
						t.Fatalf("status code = %v, want %v (err: %v)", stErr.Code(), tt.wantCode, err)
					}
					if tt.wantMsg != "" && stErr.Message() != tt.wantMsg {
						t.Errorf("status message = %q, want %q", stErr.Message(), tt.wantMsg)
					}
					if got != nil {
						t.Errorf("ResumeActor actor = %v, want nil", got)
					}
					if resumed {
						t.Error("ResumeActor resumed = true, want false")
					}
					if st.acquireCalls != 0 {
						t.Errorf("AcquireLease calls = %d, want 0", st.acquireCalls)
					}
				})
			}
		})
	}
}

func TestResumeActor_NonResumableUnderLeaseShortCircuits(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	persistence := newTestPersistence(t)

	for _, state := range allActorStates {
		switch state {
		case ateapi.ActorState_ACTOR_STATE_RUNNING,
			ateapi.ActorState_ACTOR_STATE_SUSPENDED,
			ateapi.ActorState_ACTOR_STATE_RESUMING:
			continue
		}
		t.Run(state.String(), func(t *testing.T) {
			actorRef := resources.ActorRef{Atespace: "team-a", Name: fmt.Sprintf("id%d", state)}
			// Seed SUSPENDED with a missing template and an unprovisioned
			// external volume. After the pre-lease read, the actor moves to
			// state before the lease is acquired, so the post-lease path must
			// reject it without reading the template or creating volumes.
			seedWorkflowActor(t, ctx, persistence, actorRef, "ns", "missing-tmpl", ateapi.ActorState_ACTOR_STATE_SUSPENDED, func(a *ateapi.Actor) {
				a.Status.ExternalVolumes = []*ateapi.ActorExternalVolume{{Name: "data"}}
			})
			seeded := mustReadActor(t, ctx, persistence, actorRef)

			st := &replacingLeaseStore{
				Interface: persistence,
				replace: func() {
					mustUpdateActorStatus(t, ctx, persistence, seeded, func(s *ateapi.ActorStatus) {
						s.State = state
					})
				},
			}
			w := &ActorWorkflow{gates: testGates, store: st}

			got, resumed, err := w.ResumeActor(ctx, actorRef, store.Precondition{})
			stErr, ok := apierror.FromError(err)
			if !ok {
				t.Fatalf("apierror.FromError(%v) ok = false, want true", err)
			}
			if stErr.Code() != codes.FailedPrecondition {
				t.Fatalf("status code = %v, want %v (err: %v)", stErr.Code(), codes.FailedPrecondition, err)
			}
			wantMsg := fmt.Sprintf("Actor %s cannot be resumed from %v", actorRef, state)
			if stErr.Message() != wantMsg {
				t.Errorf("status message = %q, want %q", stErr.Message(), wantMsg)
			}
			if got != nil {
				t.Errorf("ResumeActor actor = %v, want nil", got)
			}
			if resumed {
				t.Error("ResumeActor resumed = true, want false")
			}
			stored := mustReadActor(t, ctx, persistence, actorRef)
			if stored.GetStatus().GetState() != state {
				t.Errorf("stored state = %v, want %v", stored.GetStatus().GetState(), state)
			}
			vols := stored.GetStatus().GetExternalVolumes()
			if len(vols) != 1 {
				t.Fatalf("stored external volumes = %d, want 1", len(vols))
			}
			if gotVol := vols[0].GetExternalVolume(); gotVol != nil {
				t.Errorf("stored external volume = %v, want nil", gotVol)
			}
		})
	}
}

// TestResumeActor_TransitionalStatesAcquireLease verifies that SUSPENDING and
// REVERTING still attempt lease acquisition before state rejection so callers
// contending with an in-flight suspend or revert receive retryable Aborted.
func TestResumeActor_TransitionalStatesAcquireLease(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	persistence := newTestPersistence(t)

	for _, state := range []ateapi.ActorState{
		ateapi.ActorState_ACTOR_STATE_SUSPENDING,
		ateapi.ActorState_ACTOR_STATE_REVERTING,
	} {
		t.Run(state.String(), func(t *testing.T) {
			actorRef := resources.ActorRef{Atespace: "team-a", Name: fmt.Sprintf("id%d", state)}
			storetest.MustCreateActor(t, ctx, persistence, &ateapi.Actor{
				Metadata: &ateapi.ResourceMetadata{Atespace: actorRef.Atespace, Name: actorRef.Name},
				Status:   &ateapi.ActorStatus{State: state},
			})
			lease, err := persistence.AcquireLease(ctx, actorLeaseKey(actorRef))
			if err != nil {
				t.Fatalf("AcquireLease: %v", err)
			}
			defer lease.Close()

			st := &leaseCountingStore{Interface: persistence}
			w := &ActorWorkflow{gates: testGates, store: st}

			got, resumed, err := w.ResumeActor(ctx, actorRef, store.Precondition{})
			if code := apierror.Code(err); code != codes.Aborted {
				t.Fatalf("apierror.Code(err) = %v, want %v (err: %v)", code, codes.Aborted, err)
			}
			if got != nil {
				t.Errorf("ResumeActor actor = %v, want nil", got)
			}
			if resumed {
				t.Error("ResumeActor resumed = true, want false")
			}
			if st.acquireCalls != 1 {
				t.Errorf("AcquireLease calls = %d, want 1", st.acquireCalls)
			}
		})
	}
}

// seedFinalizeActor stores a RESUMING actor bound to a Worker whose registered
// epoch is registered and whose registered IPs are newIPs. The actor's
// assignment still carries epoch 1 and the IPs it was bound with.
func seedFinalizeActor(t *testing.T, ctx context.Context, persistence store.Interface, registered int64, newIPs []string) {
	t.Helper()
	workerName := testWorkerUID("pod-1")
	if _, err := persistence.CreateWorker(ctx, &ateapi.Worker{
		Metadata:        &ateapi.ResourceMetadata{Name: workerName},
		WorkerNamespace: "worker-ns",
		WorkerPool:      "pool",
		WorkerPod:       "pod-1",
		WorkerPodUid:    workerName,
		NodeName:        "node-1",
		Status: &ateapi.WorkerStatus{
			State:           ateapi.WorkerState_WORKER_STATE_ACTIVE,
			RegisteredEpoch: registered,
			Ips:             newIPs,
		},
	}); err != nil {
		t.Fatalf("CreateWorker: %v", err)
	}
	storetest.MustCreateActor(t, ctx, persistence, &ateapi.Actor{
		Metadata:      &ateapi.ResourceMetadata{Atespace: "team-a", Name: "id1"},
		ActorTemplate: &ateapi.ObjectRef{Atespace: "team-a", Name: "tmpl-2"},
		Status: &ateapi.ActorStatus{
			State:                  ateapi.ActorState_ACTOR_STATE_RESUMING,
			AssignedNode:           "node-1",
			LastAssignedGeneration: 1,
			WorkerAssignment: &ateapi.WorkerAssignment{
				Worker:       &ateapi.ObjectRef{Name: workerName},
				WorkerPodIps: []string{"10.0.0.1"},
				WorkerEpoch:  1,
			},
			Snapshots: []*ateapi.Snapshot{
				newPausedSnapshot(t, 1, ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY, "", "local-1", "node-1"),
			},
		},
	})
}

// TestFinalizeRunning_CommitsRunning verifies the last step of a resume moves
// the actor out of RESUMING against a freshly read version, and keeps the
// locality of the local snapshot it restored from: resume does not delete the
// snapshot's files from the node.
func TestFinalizeRunning_CommitsRunning(t *testing.T) {
	ctx := context.Background()
	persistence := newTestPersistence(t)
	seedFinalizeActor(t, ctx, persistence, 1, []string{"10.0.0.1"})
	w := &ActorWorkflow{gates: testGates, store: persistence}

	got, err := w.finalizeRunning(ctx, resources.ActorRef{Atespace: "team-a", Name: "id1"}, 1, "")
	if err != nil {
		t.Fatalf("finalizeRunning: %v", err)
	}
	if got.GetStatus().GetState() != ateapi.ActorState_ACTOR_STATE_RUNNING {
		t.Errorf("state = %v, want RUNNING", got.GetStatus().GetState())
	}
	if locality := findLatestLocalSnapshot(got.GetStatus()).GetLocality(); locality != "node-1" {
		t.Errorf("local snapshot locality = %q, want %q kept after resume", locality, "node-1")
	}
}

// A resume bound before the worker restarted, whose restore ran on the new
// worker process, is stamped with that process's epoch and the IPs it
// registered, so the reconciler keeps it and traffic reaches it.
func TestFinalizeRunning_StampsReportedEpochAndIPs(t *testing.T) {
	const activationUID = "89a2bbd3-87a5-4f5a-a5f5-825c60ec41c9"
	ctx := context.Background()
	persistence := newTestPersistence(t)
	seedFinalizeActor(t, ctx, persistence, 2, []string{"10.0.0.2"})
	w := &ActorWorkflow{gates: testGates, store: persistence}

	got, err := w.finalizeRunning(ctx, resources.ActorRef{Atespace: "team-a", Name: "id1"}, 2, activationUID)
	if err != nil {
		t.Fatalf("finalizeRunning: %v", err)
	}
	assignment := got.GetStatus().GetWorkerAssignment()
	if assignment.GetActorActivationUid() != activationUID {
		t.Errorf("actor_activation_uid = %q, want %q", assignment.GetActorActivationUid(), activationUID)
	}
	if assignment.GetWorkerEpoch() != 2 {
		t.Errorf("worker_epoch = %d, want 2", assignment.GetWorkerEpoch())
	}
	if diff := cmp.Diff([]string{"10.0.0.2"}, assignment.GetWorkerPodIps()); diff != "" {
		t.Errorf("worker_pod_ips mismatch (-want +got):\n%s", diff)
	}
}

// A restore that ran on a worker process that has since been replaced or
// deleted left no sandbox behind, so RUNNING is not committed and the resume
// is retried.
func TestFinalizeRunning_ReplacedWorkerProcess(t *testing.T) {
	for _, tc := range []struct {
		name     string
		reported int64
		// deleteWorker deletes the worker, as a worker delete that took over
		// the actor's lease does.
		deleteWorker bool
		want         codes.Code
	}{
		{name: "replaced process", reported: 1, want: codes.Unavailable},
		{name: "epoch above the active one", reported: 3, want: codes.Internal},
		{name: "deleted worker", reported: 2, deleteWorker: true, want: codes.Aborted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			persistence := newTestPersistence(t)
			seedFinalizeActor(t, ctx, persistence, 2, []string{"10.0.0.2"})
			if tc.deleteWorker {
				if _, err := persistence.DeleteWorker(ctx, testWorkerUID("pod-1"), store.Precondition{}); err != nil {
					t.Fatalf("DeleteWorker: %v", err)
				}
			}
			w := &ActorWorkflow{gates: testGates, store: persistence}

			_, err := w.finalizeRunning(ctx, resources.ActorRef{Atespace: "team-a", Name: "id1"}, tc.reported, "")
			if got := apierror.Code(err); got != tc.want {
				t.Fatalf("finalizeRunning() = %v (err %v), want %v", got, err, tc.want)
			}
			actor, err := persistence.GetActor(ctx, resources.ActorRef{Atespace: "team-a", Name: "id1"})
			if err != nil {
				t.Fatalf("GetActor: %v", err)
			}
			if got := actor.GetStatus().GetState(); got != ateapi.ActorState_ACTOR_STATE_RESUMING {
				t.Errorf("state = %v, want RESUMING", got)
			}
		})
	}
}

// A restore from the upload of a snapshot on a deleted node commits RUNNING
// even when the record can't take the upload, since the workload already runs.
func TestFinalizeRunning_UnrecordableUploadStillRuns(t *testing.T) {
	ctx := context.Background()
	persistence := newTestPersistence(t)
	ref := resources.ActorRef{Atespace: "team-a", Name: "id1"}
	seedFinalizeActor(t, ctx, persistence, 1, []string{"10.0.0.1"})
	actor, err := persistence.GetActor(ctx, ref)
	if err != nil {
		t.Fatalf("GetActor: %v", err)
	}
	mustUpdateActorStatus(t, ctx, persistence, actor, func(s *ateapi.ActorStatus) {
		s.Snapshots[0].Locality = "node-3"
		s.Snapshots[0].Fidelity = ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_UNSPECIFIED
	})
	w := &ActorWorkflow{gates: testGates, store: persistence}

	got, err := w.finalizeRunning(ctx, ref, 1, "")
	if err != nil {
		t.Fatalf("finalizeRunning: %v", err)
	}
	if got.GetStatus().GetState() != ateapi.ActorState_ACTOR_STATE_RUNNING {
		t.Errorf("state = %v, want RUNNING", got.GetStatus().GetState())
	}
	if snap := got.GetStatus().GetSnapshots()[0]; snap.GetDurableSnapshot().GetState() != ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_PENDING || snap.GetLocality() != "node-3" {
		t.Errorf("snapshot = %v, want it unrecorded: PENDING on node-3", snap)
	}
}

func TestRecordRestoredUpload(t *testing.T) {
	memory := ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY
	pending := ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_PENDING
	completed := ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED
	snapshot := func(locality string, fidelity ateapi.SnapshotFidelity, storage ateapi.SnapshotStorageState) *ateapi.Snapshot {
		snap := newPausedSnapshot(t, 1, fidelity, "", "snap-1", locality)
		snap.DurableSnapshot.State = storage
		return snap
	}
	for _, tt := range []struct {
		name string
		snap *ateapi.Snapshot
		// want is the snapshot after the call, or nil when it is unchanged.
		want    *ateapi.Snapshot
		wantErr bool
	}{
		{name: "local on the assigned node: unchanged", snap: snapshot("node-2", memory, pending)},
		{name: "durable only: unchanged", snap: snapshot("", memory, completed)},
		{name: "local on a deleted node: recorded", snap: snapshot("node-1", memory, pending), want: snapshot("", memory, completed)},
		{name: "local on a deleted node with no fidelity: unchanged, error", snap: snapshot("node-1", ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_UNSPECIFIED, pending), wantErr: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			status := &ateapi.ActorStatus{
				State:                  ateapi.ActorState_ACTOR_STATE_RUNNING,
				AssignedNode:           "node-2",
				LastAssignedGeneration: 1,
				Snapshots:              []*ateapi.Snapshot{proto.CloneOf(tt.snap)},
			}
			err := recordRestoredUpload(context.Background(), status)
			if (err != nil) != tt.wantErr {
				t.Fatalf("recordRestoredUpload() = %v, want error %v", err, tt.wantErr)
			}
			want := tt.want
			if want == nil {
				want = tt.snap
			}
			if got := status.GetSnapshots()[0]; !proto.Equal(got, want) {
				t.Errorf("snapshot = %v, want %v", got, want)
			}
			if status.GetAssignedNode() != "node-2" {
				t.Errorf("assigned node = %q, want node-2", status.GetAssignedNode())
			}
		})
	}
}

// bindErrorStore fails every claim, standing in for a worker that moved or
// vanished between the pick and the write.
type bindErrorStore struct {
	store.Interface
	err error
}

func (s *bindErrorStore) BindActorToWorker(context.Context, string, *ateapi.ActorAssignment, func(*ateapi.Worker) error, resources.ActorRef, store.Precondition, func(*ateapi.Actor) error) (*ateapi.Actor, error) {
	return nil, s.err
}

// TestAssignWorkerAttempt_BindNotFound covers a bind that finds the picked
// Worker or the Actor gone. Only a gone Worker is forgotten and retried.
func TestAssignWorkerAttempt_BindNotFound(t *testing.T) {
	for _, tc := range []struct {
		name    string
		bindErr error
		// wantErr is matched with errors.Is when set, else wantCode is.
		wantErr     error
		wantCode    codes.Code
		wantWorkers int
	}{
		{name: "worker gone", bindErr: store.ErrWorkerNotFound, wantErr: store.ErrVersionConflict, wantWorkers: 0},
		{name: "actor gone", bindErr: store.ErrNotFound, wantCode: codes.NotFound, wantWorkers: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			persistence := newTestPersistence(t)
			actor, wc := seedAssignFixture(t, ctx, persistence)
			st := &bindErrorStore{Interface: persistence, err: tc.bindErr}
			w := &ActorWorkflow{gates: testGates, store: st, workerCache: wc, scheduler: scheduling.New(wc)}

			_, _, _, err := w.assignWorkerAttempt(ctx, resources.ActorRef{Atespace: "team-a", Name: "id1"}, actor, &ateapi.ActorTemplate{}, store.Precondition{})
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("assignWorkerAttempt error = %v, want %v", err, tc.wantErr)
				}
			} else if got := apierror.Code(err); got != tc.wantCode {
				t.Fatalf("apierror.Code(err) = %v, want %v (err: %v)", got, tc.wantCode, err)
			}
			workers, err := wc.Workers()
			if err != nil {
				t.Fatalf("Workers: %v", err)
			}
			if len(workers) != tc.wantWorkers {
				t.Errorf("cached workers after the failed bind = %d, want %d", len(workers), tc.wantWorkers)
			}
		})
	}
}

func TestEnsureWorkerAssigned_ConflictExhaustionIsRetryable(t *testing.T) {
	ctx := context.Background()
	persistence := newTestPersistence(t)
	actor, wc := seedAssignFixture(t, ctx, persistence)
	st := &bindErrorStore{Interface: persistence, err: store.ErrVersionConflict}
	w := &ActorWorkflow{gates: testGates, store: st, workerCache: wc, scheduler: scheduling.New(wc)}
	tmpl := &ateapi.ActorTemplate{}

	_, _, err := w.ensureWorkerAssigned(ctx, resources.ActorRef{Atespace: "team-a", Name: "id1"}, actor, tmpl, store.Precondition{})
	if !errors.Is(err, store.ErrVersionConflict) {
		t.Fatalf("ensureWorkerAssigned error = %v, want ErrVersionConflict", err)
	}
}

func TestAssignWorkerAttempt_SkipsWorkerAssignedInOtherAtespace(t *testing.T) {
	ctx := context.Background()
	persistence := newTestPersistence(t)

	// The only worker is held by a same-named actor in another atespace. It is
	// eligible for the template, so a name-only match would adopt it.
	worker := &ateapi.Worker{
		Metadata:        &ateapi.ResourceMetadata{Name: testWorkerUID("pod-1")},
		WorkerNamespace: "worker-ns",
		WorkerPool:      "pool",
		WorkerPod:       "pod-1",
		WorkerPodUid:    testWorkerUID("pod-1"),
		Status: registered(&ateapi.WorkerStatus{
			State:          ateapi.WorkerState_WORKER_STATE_ACTIVE,
			Capacity:       &ateapi.WorkerResources{Actors: 1},
			SandboxClasses: workerSandboxClasses(testSandboxRuntime()),
		}),
	}
	if _, err := persistence.CreateWorker(ctx, worker); err != nil {
		t.Fatalf("CreateWorker: %v", err)
	}
	seedAssignment(t, persistence, testWorkerUID("pod-1"), &ateapi.ActorAssignment{
		Actor:    &ateapi.ObjectRef{Atespace: "team-b", Name: "shared"},
		ActorUid: "team-b-actor-uid",
	})

	cacheCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	wc := workercache.New(persistence, time.Minute)
	if err := wc.Start(cacheCtx); err != nil {
		t.Fatalf("workercache.Start: %v", err)
	}

	w := &ActorWorkflow{gates: testGates, store: persistence, workerCache: wc, scheduler: scheduling.New(wc)}
	actor := &ateapi.Actor{
		Metadata: &ateapi.ResourceMetadata{Atespace: "team-a", Name: "shared", Uid: "actor-uid"},
	}
	tmpl := &ateapi.ActorTemplate{}
	_, _, _, err := w.assignWorkerAttempt(ctx, resources.ActorRef{Atespace: "team-a", Name: "shared"}, actor, tmpl, store.Precondition{})
	if apierror.Code(err) != codes.ResourceExhausted {
		t.Fatalf("assignWorkerAttempt() error = %v, want ResourceExhausted (no worker has room)", err)
	}

	stored := firstAssignment(t, persistence, testWorkerUID("pod-1"))
	if got := stored.GetActorUid(); got != "team-b-actor-uid" {
		t.Errorf("worker assignment uid = %q, want %q (assignment: %v)", got, "team-b-actor-uid", stored)
	}
	if got := stored.GetActor().GetAtespace(); got != "team-b" {
		t.Errorf("worker assignment atespace = %q, want %q (assignment: %v)", got, "team-b", stored)
	}
}

// TestEnsureWorkerAssigned_MissingUploadClaimsNoWorker verifies that a local
// snapshot that records no upload fails the resume before a worker is claimed,
// so the actor stays SUSPENDED and the worker stays free.
func TestEnsureWorkerAssigned_MissingUploadClaimsNoWorker(t *testing.T) {
	ctx := context.Background()
	persistence := newTestPersistence(t)

	worker := &ateapi.Worker{
		Metadata:        &ateapi.ResourceMetadata{Name: testWorkerUID("pod-1")},
		WorkerNamespace: "worker-ns",
		WorkerPool:      "pool",
		WorkerPod:       "pod-1",
		WorkerPodUid:    testWorkerUID("pod-1"),
		Status: &ateapi.WorkerStatus{
			State:          ateapi.WorkerState_WORKER_STATE_ACTIVE,
			Capacity:       &ateapi.WorkerResources{Actors: 1},
			SandboxClasses: workerSandboxClasses(testSandboxRuntime()),
		},
	}
	if _, err := persistence.CreateWorker(ctx, worker); err != nil {
		t.Fatalf("CreateWorker: %v", err)
	}

	cacheCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	wc := workercache.New(persistence, time.Minute)
	if err := wc.Start(cacheCtx); err != nil {
		t.Fatalf("workercache.Start: %v", err)
	}

	actorRef := resources.ActorRef{Atespace: "team-a", Name: "id1"}
	seedWorkflowActor(t, ctx, persistence, actorRef, "ns", "tmpl1", ateapi.ActorState_ACTOR_STATE_SUSPENDED, func(a *ateapi.Actor) {
		a.Status.LastAssignedGeneration = 1
		snap := newPausedSnapshot(t, 1, ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY, "", "snap-1", "node-1")
		snap.DurableSnapshot = nil
		a.Status.Snapshots = []*ateapi.Snapshot{snap}
	})
	actor, err := persistence.GetActor(ctx, actorRef)
	if err != nil {
		t.Fatalf("GetActor: %v", err)
	}

	w := &ActorWorkflow{gates: testGates, store: persistence, workerCache: wc, scheduler: scheduling.New(wc)}
	if _, _, err := w.ensureWorkerAssigned(ctx, actorRef, actor, &ateapi.ActorTemplate{}, store.Precondition{}); apierror.Code(err) != codes.DataLoss {
		t.Fatalf("ensureWorkerAssigned() error = %v, want DataLoss", err)
	}

	if got := firstAssignment(t, persistence, testWorkerUID("pod-1")); got != nil {
		t.Errorf("worker assignment = %v, want none", got)
	}
	stored, err := persistence.GetActor(ctx, actorRef)
	if err != nil {
		t.Fatalf("GetActor: %v", err)
	}
	if got := stored.GetStatus().GetState(); got != ateapi.ActorState_ACTOR_STATE_SUSPENDED {
		t.Errorf("stored state = %v, want SUSPENDED", got)
	}
	if got := stored.GetStatus().GetWorkerAssignment(); got != nil {
		t.Errorf("stored WorkerAssignment = %v, want none", got)
	}
}

// TestAssignWorkerAttempt_RetryAfterConflictPicksFreshWorker verifies an
// assignment attempt carries no state from a conflicted predecessor: when a
// concurrent resume wins the picked worker, the loser's retry re-selects from
// the cache instead of re-submitting the same stale version until the backoff
// is exhausted.
func TestAssignWorkerAttempt_RetryAfterConflictPicksFreshWorker(t *testing.T) {
	ctx := context.Background()
	persistence := newTestPersistence(t)

	wantRuntime := testSandboxRuntime()
	contested := &ateapi.Worker{
		Metadata:        &ateapi.ResourceMetadata{Name: testWorkerUID("contested-pod")},
		WorkerNamespace: "worker-ns",
		WorkerPool:      "pool",
		WorkerPod:       "contested-pod",
		WorkerPodUid:    testWorkerUID("contested-pod"),
		NodeName:        "node-1",
		Status: registered(&ateapi.WorkerStatus{
			State:          ateapi.WorkerState_WORKER_STATE_ACTIVE,
			Capacity:       &ateapi.WorkerResources{Actors: 1},
			SandboxClasses: workerSandboxClasses(wantRuntime),
		}),
	}
	fallback := &ateapi.Worker{
		Metadata:        &ateapi.ResourceMetadata{Name: testWorkerUID("fallback-pod")},
		WorkerNamespace: "worker-ns",
		WorkerPool:      "pool",
		WorkerPod:       "fallback-pod",
		WorkerPodUid:    testWorkerUID("fallback-pod"),
		NodeName:        "node-1",
		Status: registered(&ateapi.WorkerStatus{
			State:          ateapi.WorkerState_WORKER_STATE_ACTIVE,
			Capacity:       &ateapi.WorkerResources{Actors: 1},
			SandboxClasses: workerSandboxClasses(wantRuntime),
		}),
	}
	for _, w := range []*ateapi.Worker{contested, fallback} {
		if _, err := persistence.CreateWorker(ctx, w); err != nil {
			t.Fatalf("CreateWorker(%s): %v", w.GetWorkerPod(), err)
		}
	}

	// A concurrent resume of another actor wins the contested worker, bumping
	// its stored version past the failed attempt's snapshot.
	seedAssignment(t, persistence, testWorkerUID("contested-pod"), &ateapi.ActorAssignment{
		Actor:    &ateapi.ObjectRef{Atespace: "team-a", Name: "other"},
		ActorUid: "other-actor-uid",
	})

	actor := storetest.MustCreateActor(t, ctx, persistence, &ateapi.Actor{
		Metadata: &ateapi.ResourceMetadata{Atespace: "team-a", Name: "id1"},
		Status:   &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_SUSPENDED},
	})

	cacheCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	wc := workercache.New(persistence, time.Minute)
	if err := wc.Start(cacheCtx); err != nil {
		t.Fatalf("workercache.Start: %v", err)
	}

	w := &ActorWorkflow{gates: testGates, store: persistence, workerCache: wc, scheduler: scheduling.New(wc)}
	tmpl := &ateapi.ActorTemplate{}
	_, worker, _, err := w.assignWorkerAttempt(ctx, resources.ActorRef{Atespace: "team-a", Name: "id1"}, actor, tmpl, store.Precondition{})
	if err != nil {
		t.Fatalf("assignWorkerAttempt() on retry = %v, want nil (must re-pick a free worker)", err)
	}
	if got := worker.GetWorkerPod(); got != "fallback-pod" {
		t.Errorf("assigned worker = %q, want %q", got, "fallback-pod")
	}

	storedContested := firstAssignment(t, persistence, testWorkerUID("contested-pod"))
	if got := storedContested.GetActorUid(); got != "other-actor-uid" {
		t.Errorf("contested worker assignment = %v, want to remain with actor %q", storedContested, "other-actor-uid")
	}
	storedFallback := firstAssignment(t, persistence, testWorkerUID("fallback-pod"))
	if got := storedFallback.GetActorUid(); got != actor.GetMetadata().GetUid() {
		t.Errorf("fallback worker assignment = %v, want actor uid %q", storedFallback, actor.GetMetadata().GetUid())
	}

	storedActor, err := persistence.GetActor(ctx, resources.ActorRef{Atespace: "team-a", Name: "id1"})
	if err != nil {
		t.Fatalf("GetActor: %v", err)
	}
	if storedActor.GetStatus().GetState() != ateapi.ActorState_ACTOR_STATE_RESUMING {
		t.Errorf("stored actor state = %v, want %v", storedActor.GetStatus().GetState(), ateapi.ActorState_ACTOR_STATE_RESUMING)
	}
	if got := storedActor.GetStatus().GetWorkerAssignment().GetWorkerPod(); got != "fallback-pod" {
		t.Errorf("stored actor WorkerAssignment.WorkerPod = %q, want %q", got, "fallback-pod")
	}
	if gotRt := storedActor.GetStatus().GetWorkerAssignment().GetSandboxRuntime(); !proto.Equal(gotRt, wantRuntime) {
		t.Errorf("stored actor WorkerAssignment.SandboxRuntime = %v, want %v", gotRt, wantRuntime)
	}
}

// conflictInjectingStore wraps a store and runs inject exactly once,
// immediately before the first update, simulating a concurrent writer racing
// the step's read-modify-write window.
type conflictInjectingStore struct {
	store.Interface
	once   sync.Once
	inject func()
}

func (c *conflictInjectingStore) UpdateActor(ctx context.Context, actorRef resources.ActorRef, precondition store.Precondition, mutate func(*ateapi.Actor) error) (*ateapi.Actor, error) {
	c.once.Do(c.inject)
	return c.Interface.UpdateActor(ctx, actorRef, precondition, mutate)
}

func (c *conflictInjectingStore) BindActorToWorker(ctx context.Context, workerName string, assignment *ateapi.ActorAssignment, admit func(*ateapi.Worker) error, actorRef resources.ActorRef, precondition store.Precondition, mutate func(*ateapi.Actor) error) (*ateapi.Actor, error) {
	c.once.Do(c.inject)
	return c.Interface.BindActorToWorker(ctx, workerName, assignment, admit, actorRef, precondition, mutate)
}

func (c *conflictInjectingStore) UpdateTag(ctx context.Context, tagRef resources.TagRef, precondition store.Precondition, mutate func(*ateapi.Tag) error) (*ateapi.Tag, error) {
	c.once.Do(c.inject)
	return c.Interface.UpdateTag(ctx, tagRef, precondition, mutate)
}

// seedAssignFixture stores one free gvisor worker and a SUSPENDED actor and
// returns the actor plus a started worker cache.
func seedAssignFixture(t *testing.T, ctx context.Context, persistence store.Interface) (*ateapi.Actor, *workercache.Cache) {
	t.Helper()
	if _, err := persistence.CreateWorker(ctx, &ateapi.Worker{
		Metadata:        &ateapi.ResourceMetadata{Name: testWorkerUID("pod-1")},
		WorkerNamespace: "worker-ns",
		WorkerPool:      "pool",
		WorkerPod:       "pod-1",
		WorkerPodUid:    testWorkerUID("pod-1"),
		NodeName:        "node-1",
		Status: registered(&ateapi.WorkerStatus{
			State:          ateapi.WorkerState_WORKER_STATE_ACTIVE,
			Capacity:       &ateapi.WorkerResources{Actors: 1},
			SandboxClasses: workerSandboxClasses(testSandboxRuntime()),
		}),
	}); err != nil {
		t.Fatalf("CreateWorker: %v", err)
	}
	actor := storetest.MustCreateActor(t, ctx, persistence, &ateapi.Actor{
		Metadata: &ateapi.ResourceMetadata{Atespace: "team-a", Name: "id1"},
		Status:   &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_SUSPENDED},
	})
	cacheCtx, cancel := context.WithCancel(ctx)
	t.Cleanup(cancel)
	wc := workercache.New(persistence, time.Minute)
	if err := wc.Start(cacheCtx); err != nil {
		t.Fatalf("workercache.Start: %v", err)
	}
	return actor, wc
}

// recreatingGetStore deletes and recreates the actor on the first GetActor.
type recreatingGetStore struct {
	store.Interface
	once     sync.Once
	recreate func()
}

func (s *recreatingGetStore) GetActor(ctx context.Context, actorRef resources.ActorRef) (*ateapi.Actor, error) {
	s.once.Do(s.recreate)
	return s.Interface.GetActor(ctx, actorRef)
}

// TestAssignWorkerAttempt_ConflictRefreshesActor verifies the actor write's
// conflict handling within a single attempt: a concurrent spec write leaves
// ErrVersionConflict with the refreshed actor returned for the retry, while
// a concurrent transition out of a resumable state, or a recreated actor,
// aborts the resume.
func TestAssignWorkerAttempt_ConflictRefreshesActor(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		// mutate is the racing concurrent write applied to the fresh actor.
		mutate func(fresh *ateapi.Actor)
		// recreateBeforeBind deletes and recreates the actor before the bind.
		recreateBeforeBind bool
		// recreateOnRefresh deletes and recreates the actor between the
		// failed bind and the refresh.
		recreateOnRefresh bool
		// versionGuard passes the caller's version guard, checked against the
		// actor before the racing write.
		versionGuard bool
		// wantRetry means the attempt surfaces ErrVersionConflict with the
		// refreshed actor returned; otherwise Aborted.
		wantRetry bool
		// wantUIDConflict means the error must report a UID mismatch for actor.
		wantUIDConflict bool
		// wantSchedulerObs is the expected count of scheduler assignment
		// observations recorded for the attempt.
		wantSchedulerObs int
		// wantStoredState is the persisted state after Execute.
		wantStoredState ateapi.ActorState
	}{
		{
			name: "another writer refreshes state.Actor - can recover",
			mutate: func(fresh *ateapi.Actor) {
				fresh.WorkerSelector = &ateapi.Selector{MatchLabels: map[string]string{"team": "blue"}}
			},
			wantRetry:        true,
			wantSchedulerObs: 0,
			wantStoredState:  ateapi.ActorState_ACTOR_STATE_SUSPENDED,
		},
		{
			name: "another writer crash the Actor",
			mutate: func(fresh *ateapi.Actor) {
				fresh.Status.State = ateapi.ActorState_ACTOR_STATE_CRASHED
			},
			wantRetry:        false,
			wantSchedulerObs: 1,
			wantStoredState:  ateapi.ActorState_ACTOR_STATE_CRASHED,
		},
		{
			name:               "the actor is recreated before the bind",
			recreateBeforeBind: true,
			wantRetry:          false,
			wantUIDConflict:    true,
			wantSchedulerObs:   0,
			wantStoredState:    ateapi.ActorState_ACTOR_STATE_SUSPENDED,
		},
		{
			name: "the actor is recreated before the refresh",
			mutate: func(fresh *ateapi.Actor) {
				fresh.WorkerSelector = &ateapi.Selector{MatchLabels: map[string]string{"team": "blue"}}
			},
			recreateOnRefresh: true,
			wantRetry:         false,
			wantUIDConflict:   true,
			wantSchedulerObs:  0,
			wantStoredState:   ateapi.ActorState_ACTOR_STATE_SUSPENDED,
		},
		{
			name: "another writer refreshes the Actor under a version guard",
			mutate: func(fresh *ateapi.Actor) {
				fresh.WorkerSelector = &ateapi.Selector{MatchLabels: map[string]string{"team": "blue"}}
			},
			versionGuard:     true,
			wantRetry:        false,
			wantSchedulerObs: 0,
			wantStoredState:  ateapi.ActorState_ACTOR_STATE_SUSPENDED,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			persistence := newTestPersistence(t)
			actor, wc := seedAssignFixture(t, ctx, persistence)
			recreateActor := func() {
				if _, err := persistence.DeleteActor(ctx, resources.ActorRefFromActor(actor), store.Precondition{}); err != nil {
					t.Errorf("recreate DeleteActor: %v", err)
					return
				}
				storetest.MustCreateActor(t, ctx, persistence, &ateapi.Actor{
					Metadata: &ateapi.ResourceMetadata{Atespace: "team-a", Name: "id1"},
					Status:   &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_SUSPENDED},
				})
			}

			base := persistence
			if tc.recreateOnRefresh {
				base = &recreatingGetStore{Interface: persistence, recreate: recreateActor}
			}
			var injected *ateapi.Actor
			st := &conflictInjectingStore{Interface: base, inject: func() {
				if tc.recreateBeforeBind {
					recreateActor()
					return
				}
				fresh, err := persistence.GetActor(ctx, resources.ActorRef{Atespace: "team-a", Name: "id1"})
				if err != nil {
					t.Errorf("inject GetActor: %v", err)
					return
				}
				// Guards on the uid and version just read, so the racing
				// write lands and the attempt under test is the one that loses.
				injected, err = persistence.UpdateActor(ctx, resources.ActorRef{Atespace: "team-a", Name: "id1"}, store.PreconditionFrom(fresh), func(toUpdate *ateapi.Actor) error {
					tc.mutate(toUpdate)
					return nil
				})
				if err != nil {
					t.Errorf("inject UpdateActor: %v", err)
				}
			}}

			instruments, reader := newAssignmentReader(t)
			w := &ActorWorkflow{gates: testGates, store: st, workerCache: wc, scheduler: scheduling.New(wc), instruments: instruments}
			tmpl := &ateapi.ActorTemplate{}
			var precondition store.Precondition
			if tc.versionGuard {
				precondition.Version = actor.GetMetadata().GetVersion()
			}
			actorRef := resources.ActorRef{Atespace: "team-a", Name: "id1"}
			refreshed, _, _, err := w.assignWorkerAttempt(ctx, actorRef, actor, tmpl, precondition)

			if tc.wantRetry {
				if !errors.Is(err, store.ErrVersionConflict) {
					t.Fatalf("assignWorkerAttempt: %v, want ErrVersionConflict", err)
				}
				if got := refreshed.GetMetadata().GetVersion(); got != injected.GetMetadata().GetVersion() {
					t.Errorf("refreshed actor version = %d, want %d (refreshed for the retry)", got, injected.GetMetadata().GetVersion())
				}
				if !proto.Equal(refreshed.GetWorkerSelector(), injected.GetWorkerSelector()) {
					t.Errorf("refreshed actor WorkerSelector = %v, want %v (concurrent write must survive)", refreshed.GetWorkerSelector(), injected.GetWorkerSelector())
				}
			} else {
				if got := apierror.Code(err); got != codes.Aborted {
					t.Fatalf("apierror.Code(err) = %v, want %v (err: %v)", got, codes.Aborted, err)
				}
				if errors.Is(err, store.ErrVersionConflict) {
					t.Errorf("assignWorkerAttempt error = %v, must not match ErrVersionConflict", err)
				}
				if tc.wantUIDConflict {
					want := fmt.Sprintf("Actor %s does not have uid %s", actorRef, actor.GetMetadata().GetUid())
					if !strings.Contains(err.Error(), want) {
						t.Errorf("assignWorkerAttempt error = %q, want substring %q", err, want)
					}
				}
			}

			if got, outcomes := assignmentObservations(t, reader); got != tc.wantSchedulerObs {
				t.Errorf("observations on ate.scheduler.assignment.duration = %d %v, want %d", got, outcomes, tc.wantSchedulerObs)
			}

			stored, err := persistence.GetActor(ctx, actorRef)
			if err != nil {
				t.Fatalf("GetActor: %v", err)
			}
			if stored.GetStatus().GetState() != tc.wantStoredState {
				t.Errorf("stored state = %v, want %v", stored.GetStatus().GetState(), tc.wantStoredState)
			}
			wantRecreated := tc.recreateBeforeBind || tc.recreateOnRefresh
			if got := stored.GetMetadata().GetUid() != actor.GetMetadata().GetUid(); got != wantRecreated {
				t.Errorf("stored actor recreated = %v, want %v", got, wantRecreated)
			}
			// The losing bind rolls back with the actor update.
			if worker := storetest.WorkerHostingActor(t, ctx, persistence, stored.GetMetadata().GetUid()); worker != "" {
				t.Errorf("worker %q holds the actor, want none: the losing bind leaves no claim", worker)
			}
		})
	}
}

// TestResumeActorWorkflow_RejectedAndIdempotentPaths covers the two
// short-circuit paths of the resume workflow: rejection of the resume edge
// for a non-resumable actor and the idempotent fast-forward for a RUNNING one.
func TestResumeActorWorkflow_RejectedAndIdempotentPaths(t *testing.T) {
	tests := []struct {
		name      string
		seedState ateapi.ActorState
		// wantErr true means ResumeActor must fail with FailedPrecondition.
		wantErr bool
		// wantState is the stored state after the call.
		wantState ateapi.ActorState
	}{
		{
			// The resume edge only exists from SUSPENDED and RESUMING; a
			// CRASHED actor is rejected before acquiring a lease and its state
			// is left untouched.
			name:      "crashed rejected",
			seedState: ateapi.ActorState_ACTOR_STATE_CRASHED,
			wantErr:   true,
			wantState: ateapi.ActorState_ACTOR_STATE_CRASHED,
		},
		{
			// Resuming a RUNNING actor succeeds idempotently: every step
			// fast-forwards via IsComplete.
			name:      "already running succeeds",
			seedState: ateapi.ActorState_ACTOR_STATE_RUNNING,
			wantState: ateapi.ActorState_ACTOR_STATE_RUNNING,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			st, cleanup := storetest.SetupTestStore(t)
			defer cleanup()
			w := newTestActorWorkflow(t, st, "ns", "tmpl1")

			seedWorkflowActor(t, ctx, st, resources.ActorRef{Atespace: "team-a", Name: "id1"}, "ns", "tmpl1", tc.seedState, func(a *ateapi.Actor) {
				a.Status.WorkerAssignment = &ateapi.WorkerAssignment{
					Worker:          &ateapi.ObjectRef{Name: "uid"},
					WorkerNamespace: "wns",
					WorkerPool:      "pool1",
					WorkerPod:       "wpod",
					WorkerPodUid:    "uid",
					WorkerPodIps:    []string{"1.2.3.4"},
				}
			})

			actor, resumed, err := w.ResumeActor(ctx, resources.ActorRef{Atespace: "team-a", Name: "id1"}, store.Precondition{})
			if tc.wantErr {
				if got := apierror.Code(err); got != codes.FailedPrecondition {
					t.Fatalf("apierror.Code(err) = %v, want %v (err: %v)", got, codes.FailedPrecondition, err)
				}
			} else {
				if err != nil {
					t.Fatalf("ResumeActor failed: %v", err)
				}
				if actor.GetStatus().GetState() != tc.wantState {
					t.Errorf("returned state = %v, want %v", actor.GetStatus().GetState(), tc.wantState)
				}
				if tc.seedState == ateapi.ActorState_ACTOR_STATE_RUNNING {
					if resumed {
						t.Errorf("expected resumed = false for already running actor, got true")
					}
				} else {
					if !resumed {
						t.Errorf("expected resumed = true for cold activation, got false")
					}
				}
			}

			got, err := st.GetActor(ctx, resources.ActorRef{Atespace: "team-a", Name: "id1"})
			if err != nil {
				t.Fatalf("GetActor failed: %v", err)
			}
			if got.GetStatus().GetState() != tc.wantState {
				t.Errorf("stored state = %v, want %v", got.GetStatus().GetState(), tc.wantState)
			}
		})
	}
}

// TestEnsureWorkerAssigned_RejectsNonResumableStates verifies the resume
// edge's state gating: every state outside SUSPENDED and RESUMING is
// rejected with FailedPrecondition before any dependency is touched.
// (SUSPENDED assignment and RESUMING recovery are exercised by the
// assignment-attempt and worker-validation tests; other states never reach
// this step from ResumeActor because the orchestrator early-returns.)
func TestEnsureWorkerAssigned_RejectsNonResumableStates(t *testing.T) {
	ctx := context.Background()
	w := &ActorWorkflow{gates: testGates}
	for _, st := range allActorStates {
		switch st {
		case ateapi.ActorState_ACTOR_STATE_SUSPENDED, ateapi.ActorState_ACTOR_STATE_RESUMING:
			continue
		}
		actor := &ateapi.Actor{Status: &ateapi.ActorStatus{State: st}, Metadata: &ateapi.ResourceMetadata{Name: "id1", Uid: "actor-uid-1"}}
		_, _, err := w.ensureWorkerAssigned(ctx, resources.ActorRef{Name: "id1"}, actor, &ateapi.ActorTemplate{}, store.Precondition{})
		assertPrerequisiteResult(t, st, err, false)
	}
}

// TestResumeActor_MetricSkipsAlreadyRunningNoop guards the recording rule: the
// router resumes per routed request, so a clean already-running no-op must not
// be recorded, while failures must be.
func TestResumeActor_MetricSkipsAlreadyRunningNoop(t *testing.T) {
	tests := []struct {
		name       string
		seedState  ateapi.ActorState
		wantRecord bool
	}{
		{name: "already running no-op is skipped", seedState: ateapi.ActorState_ACTOR_STATE_RUNNING, wantRecord: false},
		{name: "failed resume is recorded", seedState: ateapi.ActorState_ACTOR_STATE_CRASHED, wantRecord: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			st, cleanup := storetest.SetupTestStore(t)
			defer cleanup()
			w := newTestActorWorkflow(t, st, "ns", "tmpl1")
			inst, reader := newTestInstruments(t)
			w.instruments = inst

			seedWorkflowActor(t, ctx, st, resources.ActorRef{Atespace: "team-a", Name: "id1"}, "ns", "tmpl1", tt.seedState, func(a *ateapi.Actor) {
				a.Status.WorkerAssignment = &ateapi.WorkerAssignment{
					Worker:          &ateapi.ObjectRef{Name: "uid"},
					WorkerNamespace: "wns",
					WorkerPool:      "pool1",
					WorkerPod:       "wpod",
					WorkerPodUid:    "uid",
				}
			})

			_, _, err := w.ResumeActor(ctx, resources.ActorRef{Atespace: "team-a", Name: "id1"}, store.Precondition{})
			if tt.wantRecord && err == nil {
				t.Fatal("expected resume to fail, got nil error")
			}
			if !tt.wantRecord && err != nil {
				t.Fatalf("ResumeActor failed: %v", err)
			}

			_, recorded := collectMetric(t, reader, lifecycleOpDurationMetric)
			if recorded != tt.wantRecord {
				t.Errorf("lifecycle datapoint recorded = %v, want %v", recorded, tt.wantRecord)
			}
		})
	}
}

// TestValidateAssignedWorker verifies that RESUMING recovery only proceeds on
// a live, registered, non-draining worker that still suits the actor, crashes
// the actor, releasing its assignment, when the worker can never take it back,
// and leaves an actor that has moved on since it was read alone.
func TestValidateAssignedWorker(t *testing.T) {
	activeStatus := registered(&ateapi.WorkerStatus{
		State:          ateapi.WorkerState_WORKER_STATE_ACTIVE,
		Capacity:       &ateapi.WorkerResources{Actors: 1},
		SandboxClasses: workerSandboxClasses(testSandboxRuntime()),
	})
	drainingStatus := &ateapi.WorkerStatus{State: ateapi.WorkerState_WORKER_STATE_DRAINING, Capacity: &ateapi.WorkerResources{Actors: 1}, SandboxClasses: workerSandboxClasses(testSandboxRuntime())}
	unavailableStatus := &ateapi.WorkerStatus{State: ateapi.WorkerState_WORKER_STATE_UNAVAILABLE, Capacity: &ateapi.WorkerResources{Actors: 1}, SandboxClasses: workerSandboxClasses(testSandboxRuntime())}

	tests := []struct {
		name         string
		workerStatus *ateapi.WorkerStatus
		// movedOn stores the actor RUNNING with no assignment on the worker the
		// resume read, as a revert and a new resume that took over the actor's
		// lease leave it.
		movedOn bool
		// workerGone seeds no worker, as a worker delete that took over the
		// actor's lease leaves.
		workerGone   bool
		tmplSelector map[string]string
		// wantCode is codes.OK when validateAssignedWorker must return nil.
		wantCode       codes.Code
		wantActorState ateapi.ActorState
		// wantCrashMessage is the crash recorded when the actor is crashed.
		wantCrashMessage string
		// wantReleased is whether the worker no longer holds the actor's
		// assignment afterwards. Otherwise the worker version must not move.
		wantReleased bool
	}{
		{
			name:             "crashes actor and releases its assignment when worker is draining",
			workerStatus:     drainingStatus,
			wantCode:         codes.Aborted,
			wantActorState:   ateapi.ActorState_ACTOR_STATE_CRASHED,
			wantCrashMessage: "resume failed: " + crashMessageWorkerDraining,
			wantReleased:     true,
		},
		{
			name:           "leaves actor and worker untouched when worker is unavailable",
			workerStatus:   unavailableStatus,
			wantCode:       codes.Unavailable,
			wantActorState: ateapi.ActorState_ACTOR_STATE_RESUMING,
		},
		{
			// A restarted worker process between registering and reporting
			// its runtimes takes Actors again shortly.
			name: "leaves actor and worker untouched while the worker process finishes registering",
			workerStatus: &ateapi.WorkerStatus{
				State:           ateapi.WorkerState_WORKER_STATE_ACTIVE,
				RegisteredEpoch: 2,
				Capacity:        &ateapi.WorkerResources{Actors: 1},
			},
			wantCode:       codes.Unavailable,
			wantActorState: ateapi.ActorState_ACTOR_STATE_RESUMING,
		},
		{
			name:           "leaves actor untouched when it has moved off the worker it was read on",
			workerStatus:   activeStatus,
			movedOn:        true,
			wantCode:       codes.Aborted,
			wantActorState: ateapi.ActorState_ACTOR_STATE_RUNNING,
			wantReleased:   true,
		},
		{
			name:           "leaves actor untouched when its worker is gone",
			workerGone:     true,
			wantCode:       codes.Aborted,
			wantActorState: ateapi.ActorState_ACTOR_STATE_RESUMING,
		},
		{
			name:           "passes for own eligible worker",
			workerStatus:   activeStatus,
			wantCode:       codes.OK,
			wantActorState: ateapi.ActorState_ACTOR_STATE_RESUMING,
		},
		{
			name:             "releases own ineligible worker and crashes actor",
			workerStatus:     activeStatus,
			tmplSelector:     map[string]string{"pool": "other"},
			wantCode:         codes.Aborted,
			wantActorState:   ateapi.ActorState_ACTOR_STATE_CRASHED,
			wantCrashMessage: "resume failed: " + crashMessageWorkerIneligible,
			wantReleased:     true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			persistence := newTestPersistence(t)

			storedState := ateapi.ActorState_ACTOR_STATE_RESUMING
			if tt.movedOn {
				storedState = ateapi.ActorState_ACTOR_STATE_RUNNING
			}
			seedWorkflowActor(t, ctx, persistence, resources.ActorRef{Atespace: "team-a", Name: "shared"}, "ns", "tmpl1", storedState)
			stored, err := persistence.GetActor(ctx, resources.ActorRef{Atespace: "team-a", Name: "shared"})
			if err != nil {
				t.Fatalf("GetActor: %v", err)
			}
			uid := stored.GetMetadata().GetUid()

			var seeded *ateapi.Worker
			if !tt.workerGone {
				if _, err := persistence.CreateWorker(ctx, &ateapi.Worker{
					Metadata:        &ateapi.ResourceMetadata{Name: testWorkerUID("pod-1")},
					WorkerNamespace: "worker-ns",
					WorkerPool:      "pool",
					WorkerPod:       "pod-1",
					WorkerPodUid:    testWorkerUID("pod-1"),
					Status:          tt.workerStatus,
				}); err != nil {
					t.Fatalf("CreateWorker: %v", err)
				}
				if !tt.movedOn {
					seedAssignment(t, persistence, testWorkerUID("pod-1"), &ateapi.ActorAssignment{
						Actor:    &ateapi.ObjectRef{Atespace: "team-a", Name: "shared"},
						ActorUid: uid,
					})
				}
				// Fetch the stored version so the no-write assertion below can
				// detect any optimistic update.
				if seeded, err = persistence.GetWorker(ctx, testWorkerUID("pod-1")); err != nil {
					t.Fatalf("GetWorker: %v", err)
				}
			}

			w := &ActorWorkflow{gates: testGates, store: persistence, scheduler: scheduling.New(nil)}
			resumingActor := &ateapi.Actor{
				Metadata: &ateapi.ResourceMetadata{Atespace: "team-a", Name: "shared", Uid: uid},
				Status: &ateapi.ActorStatus{
					State: ateapi.ActorState_ACTOR_STATE_RESUMING,
					WorkerAssignment: &ateapi.WorkerAssignment{
						Worker:          &ateapi.ObjectRef{Name: testWorkerUID("pod-1")},
						WorkerNamespace: "worker-ns",
						WorkerPool:      "pool",
						WorkerPod:       "pod-1",
						WorkerPodUid:    testWorkerUID("pod-1"),
					},
				},
			}
			tmpl := &ateapi.ActorTemplate{}
			if tt.tmplSelector != nil {
				tmpl.WorkerSelector = &ateapi.Selector{MatchLabels: tt.tmplSelector}
			}
			_, err = w.validateAssignedWorker(ctx, resources.ActorRef{Atespace: "team-a", Name: "shared"}, resumingActor, tmpl)
			if got := apierror.Code(err); got != tt.wantCode {
				t.Fatalf("apierror.Code(err) = %v, want %v (err: %v)", got, tt.wantCode, err)
			}

			actor, err := persistence.GetActor(ctx, resources.ActorRef{Atespace: "team-a", Name: "shared"})
			if err != nil {
				t.Fatalf("GetActor: %v", err)
			}
			if actor.GetStatus().GetState() != tt.wantActorState {
				t.Errorf("stored actor state = %v, want %v", actor.GetStatus().GetState(), tt.wantActorState)
			}
			if msg := actor.GetStatus().GetCrash().GetMessage(); msg != tt.wantCrashMessage {
				t.Errorf("crash message = %q, want %q", msg, tt.wantCrashMessage)
			}
			if tt.workerGone {
				return
			}

			storedWorker, err := persistence.GetWorker(ctx, testWorkerUID("pod-1"))
			if err != nil {
				t.Fatalf("GetWorker: %v", err)
			}
			if released := firstAssignment(t, persistence, testWorkerUID("pod-1")) == nil; released != tt.wantReleased {
				t.Errorf("assignment released = %v, want %v", released, tt.wantReleased)
			}
			if !tt.wantReleased && storedWorker.GetMetadata().GetVersion() != seeded.GetMetadata().GetVersion() {
				t.Errorf("worker version moved %d -> %d, want no write", seeded.GetMetadata().GetVersion(), storedWorker.GetMetadata().GetVersion())
			}
		})
	}
}

func TestLoadActorForResume_RunningActorShortCircuits(t *testing.T) {
	ctx := context.Background()
	persistence := newTestPersistence(t)
	actorRef := resources.ActorRef{Atespace: "team-a", Name: "id1"}

	// Seed the actor as RUNNING. Note: No snapshot or template is seeded in the
	// store, proving that loadActorForResume short-circuits before attempting
	// to fetch either.
	seedWorkflowActor(t, ctx, persistence, actorRef, "ns", "missing-tmpl", ateapi.ActorState_ACTOR_STATE_RUNNING)

	w := &ActorWorkflow{gates: testGates, store: persistence}

	actor, tmpl, err := w.loadActorForResume(ctx, actorRef, store.Precondition{})
	if err != nil {
		t.Fatalf("loadActorForResume() unexpected error = %v", err)
	}
	if actor.GetStatus().GetState() != ateapi.ActorState_ACTOR_STATE_RUNNING {
		t.Errorf("actor state = %v, want %v", actor.GetStatus().GetState(), ateapi.ActorState_ACTOR_STATE_RUNNING)
	}
	if tmpl != nil {
		t.Errorf("expected nil template, got %v", tmpl)
	}
}

// capturingAtelet records the last request of each RPC it receives, so a test
// can assert on the exact wire request a workflow sends.
type capturingAtelet struct {
	ateletpb.UnimplementedAteletServer

	mu          sync.Mutex
	restore     *ateletpb.RestoreRequest
	run         *ateletpb.RunRequest
	checkpoint  *ateletpb.CheckpointRequest
	promote     *ateletpb.PromoteSnapshotRequest
	checkpoints int
	promotes    int

	// restoreErr, when set, fails Restore after it is recorded.
	restoreErr error
	// onCheckpoint, when set, runs before Checkpoint returns, standing in for
	// whatever else happens while the workload checkpoints. Its error fails
	// the RPC.
	onCheckpoint func(ctx context.Context) error
	// checkpointState is what Checkpoint returns.
	checkpointState *ateletpb.ActorSnapshotState
	// promoteState is the snapshot state PromoteSnapshot returns.
	promoteState *ateletpb.ActorSnapshotState
	// promoteErr, when set, fails PromoteSnapshot after it is recorded.
	promoteErr error
	// detach is the last DetachActor request, and detachState the snapshot
	// state DetachActor returns. detachErr, when set, fails DetachActor after
	// it is recorded.
	detach      *ateletpb.DetachActorRequest
	detachState *ateletpb.ActorSnapshotState
	detachErr   error
	// onDetach, when set, runs before DetachActor returns.
	onDetach     func()
	terminateErr error
	onTerminate  func()
}

func (f *capturingAtelet) Restore(ctx context.Context, req *ateletpb.RestoreRequest) (*ateletpb.RestoreResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.restore = proto.Clone(req).(*ateletpb.RestoreRequest)
	if f.restoreErr != nil {
		return nil, f.restoreErr
	}
	return &ateletpb.RestoreResponse{WorkerEpoch: registeredEpoch}, nil
}

func (f *capturingAtelet) Run(ctx context.Context, req *ateletpb.RunRequest) (*ateletpb.RunResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.run = proto.Clone(req).(*ateletpb.RunRequest)
	return &ateletpb.RunResponse{WorkerEpoch: registeredEpoch}, nil
}

func (f *capturingAtelet) Checkpoint(ctx context.Context, req *ateletpb.CheckpointRequest) (*ateletpb.CheckpointResponse, error) {
	f.mu.Lock()
	f.checkpoint = proto.Clone(req).(*ateletpb.CheckpointRequest)
	f.checkpoints++
	hook := f.onCheckpoint
	f.mu.Unlock()
	if hook != nil {
		if err := hook(ctx); err != nil {
			return nil, err
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return &ateletpb.CheckpointResponse{
		State: proto.CloneOf(f.checkpointState),
	}, nil
}

func (f *capturingAtelet) PromoteSnapshot(ctx context.Context, req *ateletpb.PromoteSnapshotRequest) (*ateletpb.PromoteSnapshotResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.promote = proto.Clone(req).(*ateletpb.PromoteSnapshotRequest)
	f.promotes++
	if f.promoteErr != nil {
		return nil, f.promoteErr
	}
	return &ateletpb.PromoteSnapshotResponse{State: proto.CloneOf(f.promoteState)}, nil
}

func (f *capturingAtelet) DetachActor(ctx context.Context, req *ateletpb.DetachActorRequest) (*ateletpb.DetachActorResponse, error) {
	f.mu.Lock()
	hook := f.onDetach
	f.mu.Unlock()
	if hook != nil {
		hook()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.detach = proto.CloneOf(req)
	if f.detachErr != nil {
		return nil, f.detachErr
	}
	return &ateletpb.DetachActorResponse{State: proto.CloneOf(f.detachState)}, nil
}

func (f *capturingAtelet) Terminate(ctx context.Context, req *ateletpb.TerminateRequest) (*ateletpb.TerminateResponse, error) {
	f.mu.Lock()
	hook := f.onTerminate
	f.mu.Unlock()
	if hook != nil {
		hook()
	}
	f.mu.Lock()
	err := f.terminateErr
	f.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return &ateletpb.TerminateResponse{}, nil
}

func (f *capturingAtelet) detachRequest() *ateletpb.DetachActorRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return proto.CloneOf(f.detach)
}

// calls returns how many Checkpoint and PromoteSnapshot RPCs were received.
func (f *capturingAtelet) calls() (checkpoints, promotes int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.checkpoints, f.promotes
}

func (f *capturingAtelet) checkpointRequest() *ateletpb.CheckpointRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.checkpoint == nil {
		return nil
	}
	return proto.Clone(f.checkpoint).(*ateletpb.CheckpointRequest)
}

func (f *capturingAtelet) promoteRequest() *ateletpb.PromoteSnapshotRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.promote == nil {
		return nil
	}
	return proto.Clone(f.promote).(*ateletpb.PromoteSnapshotRequest)
}

// requests returns the recorded Restore and Run requests, nil for an RPC that
// was never called.
func (f *capturingAtelet) requests() (*ateletpb.RestoreRequest, *ateletpb.RunRequest) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var restore *ateletpb.RestoreRequest
	var run *ateletpb.RunRequest
	if f.restore != nil {
		restore = proto.Clone(f.restore).(*ateletpb.RestoreRequest)
	}
	if f.run != nil {
		run = proto.Clone(f.run).(*ateletpb.RunRequest)
	}
	return restore, run
}

// wireTestAssignment is the worker assignment matching the pods
// newWireCaptureWorkflow seeds in the dialer's informer caches.
func wireTestAssignment() *ateapi.WorkerAssignment {
	return &ateapi.WorkerAssignment{
		Worker:          &ateapi.ObjectRef{Name: "worker-1"},
		WorkerNamespace: "worker-ns",
		WorkerPool:      "pool",
		WorkerPod:       "pod-1",
		WorkerPodUid:    "worker-pod-uid",
		NodeName:        "node-1",
	}
}

// newWireCaptureWorkflow builds an ActorWorkflow whose atelet dialer resolves
// to an in-process capturing fake.
func newWireCaptureWorkflow(t *testing.T, persistence store.Interface) (*ActorWorkflow, *capturingAtelet) {
	t.Helper()

	fake := &capturingAtelet{}
	return &ActorWorkflow{gates: testGates, store: persistence, dialer: newNodeAteletDialer(t, fake)}, fake
}

// newNodeAteletDialer resolves node-1's atelet to an in-process fake. The
// dialer's conn cache is pre-warmed with a bufconn-backed connection for the
// atelet pod's UID and IP, so DialForAteletOnNode returns it without dialing
// the pod IP. The server runs atelet's interceptor, so its errors reach the
// workflow with the code atelet would send.
func newNodeAteletDialer(t *testing.T, srvImpl ateletpb.AteletServer) *AteletDialer {
	t.Helper()

	srv := grpc.NewServer(grpc.UnaryInterceptor(ateinterceptors.InternalServerUnaryInterceptor))
	ateletpb.RegisterAteletServer(srv, srvImpl)
	lis := bufconn.Listen(1 << 20)
	go func() {
		if err := srv.Serve(lis); err != nil {
			t.Logf("fake atelet server exited: %v", err)
		}
	}()
	conn, err := grpc.NewClient("passthrough://bufnet",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}))
	if err != nil {
		t.Fatalf("connecting to the fake atelet: %v", err)
	}
	t.Cleanup(func() {
		conn.Close()
		srv.Stop()
	})

	ateletPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: installdefaults.SystemNamespace, Name: "atelet-1", UID: "atelet-uid"},
		Spec:       corev1.PodSpec{NodeName: "node-1"},
		Status:     corev1.PodStatus{PodIPs: []corev1.PodIP{{IP: "10.0.0.1"}}},
	}
	dialer := NewAteletDialer(newTestAteletIndexer(t, ateletPod), installdefaults.SystemNamespace, "", "")
	dialer.ateletConns.Add("atelet-uid", &ateletConn{ip: "10.0.0.1", conn: conn})
	return dialer
}

// TestResumeActor_AteletWireRequest is the characteristic test for the
// loadActorForResume + ensureAteletRestored seam: for every combination of
// boot-source inputs it pins the exact request atelet receives — which RPC,
// req.Fidelity, and the snapshot the config names — and that a source-resolution
// error never produces an atelet RPC.
//
// The rows are ordered strictly by input columns (local → external → tmplUID →
// golden) so a missing permutation is visible by scanning.
func TestResumeActor_AteletWireRequest(t *testing.T) {
	const localSnapshotName = "pause-snap-1"
	// durableSnapshotName is the uuid of every durable snapshot a row seeds.
	const durableSnapshotName = "snap-1"

	actorURI := someActorSnapshotURI(t, testStorageLocation, "team-a", durableSnapshotName)
	goldenURI := someActorSnapshotURI(t, "gs://bucket/golden-root", "team-a", "golden-1")

	fullScope := ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY
	rootfsScope := ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS
	dataScope := ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_VOLUMES
	unspecScope := ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_UNSPECIFIED

	extSnap := func(uri string, fidelity ateapi.SnapshotFidelity) *ateapi.Snapshot {
		return newDurableSnapshot(1, ateapi.SnapshotOwner_SNAPSHOT_OWNER_ACTOR, fidelity, "", durableSnapshotName, uri, ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED)
	}
	localSnap := func(name string, fidelity ateapi.SnapshotFidelity) *ateapi.Snapshot {
		return newPausedSnapshot(t, 1, fidelity, "", name, "node-1")
	}
	stampedLocalSnap := func(name string, fidelity ateapi.SnapshotFidelity, rt *ateapi.ActorSandboxRuntime) *ateapi.Snapshot {
		snap := localSnap(name, fidelity)
		snap.SandboxRuntime = rt
		return snap
	}
	// pauseUploadURI is where atelet uploads the local snapshot.
	pauseUploadURI := someActorSnapshotURI(t, testStorageLocation, "team-a", localSnapshotName)
	uploadedLocalSnap := func(name string, fidelity ateapi.SnapshotFidelity) *ateapi.Snapshot {
		snap := localSnap(name, fidelity)
		snap.DurableSnapshot = &ateapi.SnapshotStorage{
			State:  ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED,
			Object: &ateapi.ObjectSnapshot{SnapshotUri: pauseUploadURI},
		}
		return snap
	}
	// localSnapWithUpload is a local snapshot whose record names upload as
	// its durable copy, or none when upload is nil.
	localSnapWithUpload := func(name string, fidelity ateapi.SnapshotFidelity, upload *ateapi.SnapshotStorage) *ateapi.Snapshot {
		snap := localSnap(name, fidelity)
		snap.DurableSnapshot = upload
		return snap
	}

	// actorSeed is the actor status a row persists before resuming.
	type actorSeed struct {
		// localSnapshot seeds a completed local snapshot;
		// a non-nil value also pins the actor to the snapshot's node.
		localSnapshot *ateapi.Snapshot
		// externalSnapshot seeds a completed durable snapshot.
		externalSnapshot *ateapi.Snapshot
		// tmplUID stamps externalSnapshot. "current" means the created template's UID.
		tmplUID string
		// localTmplUID stamps localSnapshot independently.
		localTmplUID string
		// sourceTag seeds Actor.SourceTag when testing explicit tag clones.
		sourceTag *ateapi.ObjectRef
		// assignedRuntime seeds WorkerAssignment.SandboxRuntime.
		assignedRuntime *ateapi.ActorSandboxRuntime
		// externalNewer gives externalSnapshot a higher generation than
		// localSnapshot. By default the local snapshot is newer.
		externalNewer bool
	}
	// templateSeed is the ActorTemplate configuration a row persists.
	type templateSeed struct {
		// golden seeds the template's golden tag snapshot.
		golden *ateapi.Snapshot
	}
	// restoreWant pins the request atelet receives. On a non-OK code neither
	// Restore nor Run may reach atelet; with run set the Run RPC (cold boot)
	// must fire instead of Restore; otherwise exactly one Restore carrying
	// these wire values.
	type restoreWant struct {
		code codes.Code
		run  bool
		// snapshotName is Snapshot.SnapshotUuid and snapshotURI is
		// Snapshot.Object.SnapshotUri. Both are asserted on every Restore, so
		// a local row also pins which durable copy, if any, is sent.
		snapshotName string
		snapshotURI  string
		scope        ateletpb.SnapshotFidelity
		// kind is the restore's snapshot kind label: local when the
		// restored snapshot is on a node, otherwise latest.
		kind string
	}

	amd64RT := testSandboxRuntime()
	arm64RT := testRuntime("arm64", "")
	kvmRT := testMicroVMRuntime(hardware.SchemaVersionV1)
	mshvRT := testMicroVMRuntime(hardware.SchemaVersionMSHV)
	wantAteletRuntime := map[*ateapi.ActorSandboxRuntime]*ateletpb.ActorSandboxRuntime{
		amd64RT: {
			SandboxClass: "gvisor",
			Version: &ateletpb.VersionedSandboxCompat{
				SchemaVersion: "v1",
				Attributes:    []*ateletpb.AttributeEntry{{Key: "architecture", Value: "amd64"}},
			},
		},
		arm64RT: {
			SandboxClass: "gvisor",
			Version: &ateletpb.VersionedSandboxCompat{
				SchemaVersion: "v1",
				Attributes:    []*ateletpb.AttributeEntry{{Key: "architecture", Value: "arm64"}},
			},
		},
		// The worker's runtime reaches atelet whatever the snapshot was
		// stamped with.
		kvmRT: {
			SandboxClass: "microvm",
			Version: &ateletpb.VersionedSandboxCompat{
				SchemaVersion: "v1",
				Attributes:    []*ateletpb.AttributeEntry{{Key: "architecture", Value: "amd64"}},
			},
		},
		mshvRT: {
			SandboxClass: "microvm",
			Version: &ateletpb.VersionedSandboxCompat{
				SchemaVersion: "v1-mshv",
				Attributes:    []*ateletpb.AttributeEntry{{Key: "architecture", Value: "amd64"}},
			},
		},
	}
	stampedExtSnap := func(owner ateapi.SnapshotOwner, uri string, fidelity ateapi.SnapshotFidelity, rt *ateapi.ActorSandboxRuntime) *ateapi.Snapshot {
		snap := newDurableSnapshot(1, owner, fidelity, "", durableSnapshotName, uri, ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED)
		snap.SandboxRuntime = rt
		return snap
	}

	tests := []struct {
		name  string
		actor actorSeed
		tmpl  templateSeed
		want  restoreWant
	}{
		{
			name:  "01 nothing to restore cold-boots from the spec",
			actor: actorSeed{assignedRuntime: amd64RT},
			want:  restoreWant{run: true},
		},
		{
			name:  "02 inherited golden snapshot restores in Full",
			actor: actorSeed{externalSnapshot: extSnap(goldenURI, fullScope), tmplUID: "current"},
			tmpl:  templateSeed{golden: extSnap(goldenURI, fullScope)},
			want: restoreWant{
				snapshotName: durableSnapshotName,
				kind:         ateattr.SnapshotKindLatest,
				snapshotURI:  goldenURI,
				scope:        ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY,
			},
		},
		{
			name: "03 late non-Full golden does not change a cold boot",
			tmpl: templateSeed{golden: extSnap(goldenURI, dataScope)},
			want: restoreWant{run: true},
		},
		{
			name:  "05 template repoint with a late golden still cold-boots",
			actor: actorSeed{tmplUID: "old-template-uid"},
			tmpl:  templateSeed{golden: extSnap(goldenURI, fullScope)},
			want:  restoreWant{run: true},
		},
		{
			name:  "06 Full durable snapshot restores itself in Full",
			actor: actorSeed{externalSnapshot: extSnap(actorURI, fullScope)},
			want: restoreWant{
				snapshotName: durableSnapshotName,
				kind:         ateattr.SnapshotKindLatest,
				snapshotURI:  actorURI,
				scope:        ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY,
			},
		},
		{
			name: "07 durable snapshot built on the current template stays Full",
			actor: actorSeed{
				externalSnapshot: extSnap(actorURI, fullScope),
				tmplUID:          "current",
			},
			want: restoreWant{
				snapshotName: durableSnapshotName,
				kind:         ateattr.SnapshotKindLatest,
				snapshotURI:  actorURI,
				scope:        ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY,
			},
		},
		{
			// The snapshot's guest state was built on another template; the
			// repointed actor must drop to Data so the new template's image
			// boots fresh and only the volume data carries over.
			name: "08 repointed actor's Full durable snapshot drops to Data",
			actor: actorSeed{
				externalSnapshot: extSnap(actorURI, fullScope),
				tmplUID:          "mismatch",
			},
			want: restoreWant{
				snapshotName: durableSnapshotName,
				kind:         ateattr.SnapshotKindLatest,
				snapshotURI:  actorURI,
				scope:        ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_VOLUMES,
			},
		},
		{
			name:  "08a Rootfs durable snapshot restores as Rootfs",
			actor: actorSeed{externalSnapshot: extSnap(actorURI, rootfsScope)},
			want: restoreWant{
				snapshotName: durableSnapshotName,
				kind:         ateattr.SnapshotKindLatest,
				snapshotURI:  actorURI,
				scope:        ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS,
			},
		},
		{
			// A rootfs upper is only valid over the image it was written on,
			// so a repointed actor drops to Data like a Full snapshot does.
			name: "08b repointed actor's Rootfs durable snapshot drops to Data",
			actor: actorSeed{
				externalSnapshot: extSnap(actorURI, rootfsScope),
				tmplUID:          "mismatch",
			},
			want: restoreWant{
				snapshotName: durableSnapshotName,
				kind:         ateattr.SnapshotKindLatest,
				snapshotURI:  actorURI,
				scope:        ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_VOLUMES,
			},
		},
		{
			name:  "09 Data durable snapshot restores as Data",
			actor: actorSeed{externalSnapshot: extSnap(actorURI, dataScope)},
			want: restoreWant{
				snapshotName: durableSnapshotName,
				kind:         ateattr.SnapshotKindLatest,
				snapshotURI:  actorURI,
				scope:        ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_VOLUMES,
			},
		},
		{
			// The template's golden snapshot never supplies guest state for a
			// Data snapshot: it restores as plain Data.
			name:  "10 Data durable snapshot ignores the template's golden",
			actor: actorSeed{externalSnapshot: extSnap(actorURI, dataScope)},
			tmpl:  templateSeed{golden: extSnap(goldenURI, fullScope)},
			want: restoreWant{
				snapshotName: durableSnapshotName,
				kind:         ateattr.SnapshotKindLatest,
				snapshotURI:  actorURI,
				scope:        ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_VOLUMES,
			},
		},
		{
			// A stored snapshot always records its fidelity; one without is a
			// drifted record, and ateapi forwards it unchanged for atelet's
			// validation to reject rather than guessing MEMORY.
			name:  "11 unspecified durable fidelity goes out unspecified",
			actor: actorSeed{externalSnapshot: extSnap(actorURI, unspecScope)},
			want: restoreWant{
				snapshotName: durableSnapshotName,
				kind:         ateattr.SnapshotKindLatest,
				snapshotURI:  actorURI,
				scope:        ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_UNSPECIFIED,
			},
		},
		{
			// An async suspend snapshot's upload is PENDING until atelet reports
			// it, but a local restore names it anyway, so atelet can download the
			// snapshot if it detached the actor before the report landed.
			name: "13 Full pause snapshot restores locally as Full",
			actor: actorSeed{
				localSnapshot:   localSnap(localSnapshotName, fullScope),
				assignedRuntime: amd64RT,
			},
			want: restoreWant{
				snapshotName: localSnapshotName,
				kind:         ateattr.SnapshotKindLocal,
				snapshotURI:  pauseUploadURI,
				scope:        ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY,
			},
		},
		{
			name: "14 local snapshot built on the current template stays Full",
			actor: actorSeed{
				localSnapshot: localSnap(localSnapshotName, fullScope),
				localTmplUID:  "current",
			},
			want: restoreWant{
				snapshotName: localSnapshotName,
				kind:         ateattr.SnapshotKindLocal,
				snapshotURI:  pauseUploadURI,
				scope:        ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY,
			},
		},
		{
			name: "14a repointed actor's Full local snapshot drops to Data",
			actor: actorSeed{
				localSnapshot: localSnap(localSnapshotName, fullScope),
				localTmplUID:  "mismatch",
			},
			want: restoreWant{
				snapshotName: localSnapshotName,
				kind:         ateattr.SnapshotKindLocal,
				snapshotURI:  pauseUploadURI,
				scope:        ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_VOLUMES,
			},
		},
		{
			name: "14b repointed actor's Rootfs local snapshot drops to Data",
			actor: actorSeed{
				localSnapshot: localSnap(localSnapshotName, rootfsScope),
				localTmplUID:  "mismatch",
			},
			want: restoreWant{
				snapshotName: localSnapshotName,
				kind:         ateattr.SnapshotKindLocal,
				snapshotURI:  pauseUploadURI,
				scope:        ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_VOLUMES,
			},
		},
		{
			name: "15 Data pause snapshot restores locally as Data",
			actor: actorSeed{
				localSnapshot: localSnap(localSnapshotName, dataScope),
			},
			want: restoreWant{
				snapshotName: localSnapshotName,
				kind:         ateattr.SnapshotKindLocal,
				snapshotURI:  pauseUploadURI,
				scope:        ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_VOLUMES,
			},
		},
		{
			name: "16 Data pause snapshot ignores the template's golden",
			actor: actorSeed{
				localSnapshot: localSnap(localSnapshotName, dataScope),
			},
			tmpl: templateSeed{
				golden: extSnap(goldenURI, fullScope),
			},
			want: restoreWant{
				snapshotName: localSnapshotName,
				kind:         ateattr.SnapshotKindLocal,
				snapshotURI:  pauseUploadURI,
				scope:        ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_VOLUMES,
			},
		},
		{
			// The local snapshot takes precedence at restore, carrying its own
			// scope and upload rather than the durable snapshot's.
			name: "17 local snapshot wins over a Full durable snapshot",
			actor: actorSeed{
				localSnapshot:    localSnap(localSnapshotName, dataScope),
				externalSnapshot: extSnap(actorURI, fullScope),
			},
			want: restoreWant{
				snapshotName: localSnapshotName,
				kind:         ateattr.SnapshotKindLocal,
				snapshotURI:  pauseUploadURI,
				scope:        ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_VOLUMES,
			},
		},
		{
			// An older external snapshot's template mismatch does not affect a
			// local restore captured under the current template.
			name: "18 local snapshot ignores an older external snapshot's template mismatch",
			actor: actorSeed{
				localSnapshot: func() *ateapi.Snapshot {
					s := localSnap(localSnapshotName, fullScope)
					s.ActorTemplateUid = "current"
					return s
				}(),
				externalSnapshot: extSnap(actorURI, fullScope),
				tmplUID:          "mismatch",
				localTmplUID:     "current",
			},
			want: restoreWant{
				snapshotName: localSnapshotName,
				kind:         ateattr.SnapshotKindLocal,
				snapshotURI:  pauseUploadURI,
				scope:        ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY,
			},
		},
		{
			name: "18a newer durable snapshot wins over an older local snapshot",
			actor: actorSeed{
				localSnapshot:    localSnap(localSnapshotName, fullScope),
				externalSnapshot: extSnap(actorURI, rootfsScope),
				externalNewer:    true,
			},
			want: restoreWant{
				snapshotName: durableSnapshotName,
				kind:         ateattr.SnapshotKindLatest,
				snapshotURI:  actorURI,
				scope:        ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS,
			},
		},
		{
			name: "19 stamped Full durable snapshot on matching worker restores in Full",
			actor: actorSeed{
				externalSnapshot: stampedExtSnap(ateapi.SnapshotOwner_SNAPSHOT_OWNER_ACTOR, actorURI, fullScope, amd64RT),
				tmplUID:          "current",
				assignedRuntime:  amd64RT,
			},
			want: restoreWant{
				snapshotName: durableSnapshotName,
				kind:         ateattr.SnapshotKindLatest,
				snapshotURI:  actorURI,
				scope:        ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY,
			},
		},
		{
			name: "20 stamped actor-owned Full durable snapshot on incompatible worker drops to Rootfs",
			actor: actorSeed{
				externalSnapshot: stampedExtSnap(ateapi.SnapshotOwner_SNAPSHOT_OWNER_ACTOR, actorURI, fullScope, amd64RT),
				tmplUID:          "current",
				assignedRuntime:  arm64RT,
			},
			want: restoreWant{
				snapshotName: durableSnapshotName,
				kind:         ateattr.SnapshotKindLatest,
				snapshotURI:  actorURI,
				scope:        ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS,
			},
		},
		{
			name: "21 stamped borrowed golden snapshot on incompatible worker drops to Rootfs",
			actor: actorSeed{
				externalSnapshot: stampedExtSnap(ateapi.SnapshotOwner_SNAPSHOT_OWNER_TAG, goldenURI, fullScope, amd64RT),
				tmplUID:          "current",
				assignedRuntime:  arm64RT,
			},
			tmpl: templateSeed{golden: stampedExtSnap(ateapi.SnapshotOwner_SNAPSHOT_OWNER_TAG, goldenURI, fullScope, amd64RT)},
			want: restoreWant{
				snapshotName: durableSnapshotName,
				kind:         ateattr.SnapshotKindLatest,
				snapshotURI:  goldenURI,
				scope:        ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS,
			},
		},
		{
			name: "22 stamped explicit source_tag clone on incompatible worker drops to Rootfs",
			actor: actorSeed{
				externalSnapshot: stampedExtSnap(ateapi.SnapshotOwner_SNAPSHOT_OWNER_TAG, actorURI, fullScope, amd64RT),
				tmplUID:          "current",
				sourceTag:        &ateapi.ObjectRef{Atespace: "team-a", Name: "user-tag"},
				assignedRuntime:  arm64RT,
			},
			want: restoreWant{
				snapshotName: durableSnapshotName,
				kind:         ateattr.SnapshotKindLatest,
				snapshotURI:  actorURI,
				scope:        ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS,
			},
		},
		{
			// A repointed actor drops to Volumes whatever the worker's runtime.
			name: "23 stamped Full durable snapshot with replaced template on incompatible worker drops to Volumes",
			actor: actorSeed{
				externalSnapshot: stampedExtSnap(ateapi.SnapshotOwner_SNAPSHOT_OWNER_ACTOR, actorURI, fullScope, amd64RT),
				tmplUID:          "mismatch",
				assignedRuntime:  arm64RT,
			},
			want: restoreWant{
				snapshotName: durableSnapshotName,
				kind:         ateattr.SnapshotKindLatest,
				snapshotURI:  actorURI,
				scope:        ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_VOLUMES,
			},
		},
		{
			name: "24 stamped Rootfs durable snapshot on worker with different runtime stays Rootfs",
			actor: actorSeed{
				externalSnapshot: stampedExtSnap(ateapi.SnapshotOwner_SNAPSHOT_OWNER_ACTOR, actorURI, rootfsScope, amd64RT),
				tmplUID:          "current",
				assignedRuntime:  arm64RT,
			},
			want: restoreWant{
				snapshotName: durableSnapshotName,
				kind:         ateattr.SnapshotKindLatest,
				snapshotURI:  actorURI,
				scope:        ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS,
			},
		},
		{
			name: "24a stamped local snapshot on incompatible worker drops to Rootfs",
			actor: actorSeed{
				localSnapshot:   stampedLocalSnap(localSnapshotName, fullScope, amd64RT),
				localTmplUID:    "current",
				assignedRuntime: arm64RT,
			},
			want: restoreWant{
				snapshotName: localSnapshotName,
				kind:         ateattr.SnapshotKindLocal,
				snapshotURI:  pauseUploadURI,
				scope:        ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS,
			},
		},
		{
			name: "24b stamped local snapshot on matching worker restores in Full",
			actor: actorSeed{
				localSnapshot:   stampedLocalSnap(localSnapshotName, fullScope, amd64RT),
				localTmplUID:    "current",
				assignedRuntime: amd64RT,
			},
			want: restoreWant{
				snapshotName: localSnapshotName,
				kind:         ateattr.SnapshotKindLocal,
				snapshotURI:  pauseUploadURI,
				scope:        ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY,
			},
		},
		{
			// A recorded upload changes nothing: a local restore names the
			// local snapshot's upload whether or not it is COMPLETED.
			name: "25 uploaded pause snapshot restores locally and sends its upload",
			actor: actorSeed{
				localSnapshot: uploadedLocalSnap(localSnapshotName, fullScope),
			},
			want: restoreWant{
				snapshotName: localSnapshotName,
				kind:         ateattr.SnapshotKindLocal,
				snapshotURI:  pauseUploadURI,
				scope:        ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY,
			},
		},
		{
			// A local restore names the local snapshot's upload, so a record
			// that cannot name it fails.
			name:  "26 local snapshot with no upload recorded fails with DataLoss",
			actor: actorSeed{localSnapshot: localSnapWithUpload(localSnapshotName, fullScope, nil)},
			want:  restoreWant{code: codes.DataLoss},
		},
		{
			// A rootfs upper holds no hypervisor state, so it survives a
			// move to the other backend.
			name: "30 KVM Rootfs durable snapshot on an MSHV worker restores as Rootfs",
			actor: actorSeed{
				externalSnapshot: stampedExtSnap(ateapi.SnapshotOwner_SNAPSHOT_OWNER_ACTOR, actorURI, rootfsScope, kvmRT),
				tmplUID:          "current",
				assignedRuntime:  mshvRT,
			},
			want: restoreWant{
				snapshotName: durableSnapshotName,
				snapshotURI:  actorURI,
				scope:        ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS,
				kind:         ateattr.SnapshotKindLatest,
			},
		},
		{
			name: "31 MSHV Rootfs durable snapshot on a KVM worker restores as Rootfs",
			actor: actorSeed{
				externalSnapshot: stampedExtSnap(ateapi.SnapshotOwner_SNAPSHOT_OWNER_ACTOR, actorURI, rootfsScope, mshvRT),
				tmplUID:          "current",
				assignedRuntime:  kvmRT,
			},
			want: restoreWant{
				snapshotName: durableSnapshotName,
				snapshotURI:  actorURI,
				scope:        ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS,
				kind:         ateattr.SnapshotKindLatest,
			},
		},
		{
			name: "32 KVM Full durable snapshot on an MSHV worker drops to Rootfs",
			actor: actorSeed{
				externalSnapshot: stampedExtSnap(ateapi.SnapshotOwner_SNAPSHOT_OWNER_ACTOR, actorURI, fullScope, kvmRT),
				tmplUID:          "current",
				assignedRuntime:  mshvRT,
			},
			want: restoreWant{
				snapshotName: durableSnapshotName,
				snapshotURI:  actorURI,
				scope:        ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS,
				kind:         ateattr.SnapshotKindLatest,
			},
		},
		{
			name: "33 KVM Full durable snapshot on a KVM worker restores in Full",
			actor: actorSeed{
				externalSnapshot: stampedExtSnap(ateapi.SnapshotOwner_SNAPSHOT_OWNER_ACTOR, actorURI, fullScope, kvmRT),
				tmplUID:          "current",
				assignedRuntime:  kvmRT,
			},
			want: restoreWant{
				snapshotName: durableSnapshotName,
				snapshotURI:  actorURI,
				scope:        ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY,
				kind:         ateattr.SnapshotKindLatest,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			persistence := newTestPersistence(t)
			w, atelet := newWireCaptureWorkflow(t, persistence)

			storetest.MustCreateAtespace(t, ctx, persistence, "ns")
			tmpl := &ateapi.ActorTemplate{
				Metadata: &ateapi.ResourceMetadata{Atespace: "ns", Name: "tmpl1"},
				SnapshotConfig: &ateapi.SnapshotConfig{
					StorageLocation: testStorageLocation,
				},
			}
			if tt.tmpl.golden != nil {
				tmpl.Status = &ateapi.ActorTemplateStatus{GoldenSnapshotStatus: &ateapi.GoldenSnapshotStatus{
					GoldenTag: &ateapi.ObjectRef{Atespace: "ns", Name: "golden"},
				}}
			}
			createdTmpl, err := persistence.CreateActorTemplate(ctx, tmpl)
			if err != nil {
				t.Fatalf("create template: %v", err)
			}
			if tt.tmpl.golden != nil {
				if _, err := persistence.CreateTag(ctx, &ateapi.Tag{
					Metadata:    &ateapi.ResourceMetadata{Atespace: "ns", Name: "golden"},
					SourceActor: &ateapi.ObjectRef{Atespace: "ns", Name: "golden"},
					Scope:       ateapi.TagScope_TAG_SCOPE_PUBLISHED,
					Status:      &ateapi.TagStatus{ActorTemplateUid: createdTmpl.GetMetadata().GetUid(), Snapshot: tt.tmpl.golden},
				}); err != nil {
					t.Fatalf("create golden tag: %v", err)
				}
			}
			if createdTmpl.GetMetadata().GetUid() == "" {
				t.Fatal("created template has no UID; the matching tmplUID case would be vacuous")
			}

			// Sync and async suspended actors are both SUSPENDED; a node-local
			// checkpoint is what makes the resume local.
			actorRef := resources.ActorRef{Atespace: "team-a", Name: "id1"}
			var extGen, localGen int32
			seedWorkflowActor(t, ctx, persistence, actorRef, "ns", "tmpl1", ateapi.ActorState_ACTOR_STATE_SUSPENDED, func(a *ateapi.Actor) {
				a.SourceTag = tt.actor.sourceTag
				a.Status.WorkerAssignment = wireTestAssignment()
				a.Status.WorkerAssignment.SandboxRuntime = proto.CloneOf(tt.actor.assignedRuntime)
				resolve := func(uid string) string {
					if uid == "current" {
						return createdTmpl.GetMetadata().GetUid()
					}
					return uid
				}
				var gen int32
				seedExternal := func() {
					if tt.actor.externalSnapshot == nil {
						return
					}
					gen++
					extGen = gen
					ext := proto.CloneOf(tt.actor.externalSnapshot)
					ext.Generation = gen
					if ext.ActorTemplateUid == "" {
						ext.ActorTemplateUid = resolve(tt.actor.tmplUID)
					}
					a.Status.Snapshots = append(a.Status.Snapshots, ext)
				}
				seedLocal := func() {
					if tt.actor.localSnapshot == nil {
						return
					}
					gen++
					localGen = gen
					a.Status.AssignedNode = "node-1"
					loc := proto.CloneOf(tt.actor.localSnapshot)
					loc.Generation = gen
					if loc.ActorTemplateUid == "" {
						loc.ActorTemplateUid = resolve(tt.actor.localTmplUID)
					} else if loc.ActorTemplateUid == "current" {
						loc.ActorTemplateUid = createdTmpl.GetMetadata().GetUid()
					}
					a.Status.Snapshots = append(a.Status.Snapshots, loc)
				}
				if tt.actor.externalNewer {
					seedLocal()
					seedExternal()
				} else {
					seedExternal()
					seedLocal()
				}
				a.Status.LastAssignedGeneration = gen
			})

			actor, loadedTmpl, err := w.loadActorForResume(ctx, actorRef, store.Precondition{})
			var tele restoreTelemetry
			if err == nil {
				tele, _, _, err = w.ensureAteletRestored(ctx, actorRef, actor, loadedTmpl, nil, nil)
			}
			if got := apierror.Code(err); got != tt.want.code {
				t.Fatalf("apierror.Code(err) = %v, want %v (err: %v)", got, tt.want.code, err)
			}

			restore, run := atelet.requests()
			if tt.want.code != codes.OK {
				if restore != nil || run != nil {
					t.Fatalf("atelet received a request after a resolution error: restore=%v run=%v", restore, run)
				}
				return
			}

			wantSandboxRuntime := wantAteletRuntime[tt.actor.assignedRuntime]
			if tt.want.run {
				if run == nil || restore != nil {
					t.Fatalf("atelet requests = (restore=%v, run=%v), want exactly one Run", restore, run)
				}
				if !proto.Equal(run.GetSandboxRuntime(), wantSandboxRuntime) {
					t.Errorf("run ActorSandboxRuntime = %v, want %v", run.GetSandboxRuntime(), wantSandboxRuntime)
				}
				if tele.SnapshotKind != ateattr.SnapshotKindBoot {
					t.Errorf("SnapshotKind = %q, want %q", tele.SnapshotKind, ateattr.SnapshotKindBoot)
				}
				return
			}
			if restore == nil || run != nil {
				t.Fatalf("atelet requests = (restore=%v, run=%v), want exactly one Restore", restore, run)
			}
			if !proto.Equal(restore.GetSandboxRuntime(), wantSandboxRuntime) {
				t.Errorf("restore ActorSandboxRuntime = %v, want %v", restore.GetSandboxRuntime(), wantSandboxRuntime)
			}
			if got := restore.GetSnapshot().GetSnapshotUuid(); got != tt.want.snapshotName {
				t.Errorf("Snapshot.SnapshotUuid = %q, want %q", got, tt.want.snapshotName)
			}
			if got := restore.GetSnapshot().GetObject().GetSnapshotUri(); got != tt.want.snapshotURI {
				t.Errorf("Snapshot.Object.SnapshotUri = %q, want %q", got, tt.want.snapshotURI)
			}
			if got := restore.GetSnapshot().GetFidelity(); got != tt.want.scope {
				t.Errorf("restore scope = %v, want %v", got, tt.want.scope)
			}
			if want := ateattr.SnapshotFidelityValue(tt.want.scope); tele.WireFidelity != want {
				t.Errorf("WireFidelity = %q, want %q, the fidelity sent to atelet", tele.WireFidelity, want)
			}
			if tele.SnapshotKind != tt.want.kind {
				t.Errorf("SnapshotKind = %q, want %q", tele.SnapshotKind, tt.want.kind)
			}
			wantGen := extGen
			if tt.want.snapshotName == localSnapshotName {
				wantGen = localGen
			}
			if got := restore.GetSnapshot().GetGeneration(); got != wantGen {
				t.Errorf("Snapshot.Generation = %d, want %d, the restored snapshot's", got, wantGen)
			}
		})
	}
}

// publishContextVolumePlugin records AttachVolume requests and hands back a
// fixed publish context, standing in for a driver whose node plugin needs
// attachment metadata.
type publishContextVolumePlugin struct {
	volume.VolumePluginControlPlane
	publishContext map[string]string
	attachCalls    []volume.AttachVolumeRequest
}

func (p *publishContextVolumePlugin) AttachVolume(ctx context.Context, req volume.AttachVolumeRequest) (volume.AttachVolumeResponse, error) {
	p.attachCalls = append(p.attachCalls, req)
	return volume.AttachVolumeResponse{PublishContext: p.publishContext}, nil
}

// The attach step hands the publish context to the Restore call in memory and
// leaves the stored actor untouched.
func TestEnsureVolumesAttached_ReturnsPublishContext(t *testing.T) {
	ctx := context.Background()
	persistence := newTestPersistence(t)
	actorRef := resources.ActorRef{Atespace: "team-a", Name: "id1"}
	storetest.MustCreateActor(t, ctx, persistence, &ateapi.Actor{
		Metadata: &ateapi.ResourceMetadata{Atespace: "team-a", Name: "id1"},
		Status: &ateapi.ActorStatus{
			State: ateapi.ActorState_ACTOR_STATE_RESUMING,
			ExternalVolumes: []*ateapi.ActorExternalVolume{
				{Name: "mounted"},
				{Name: "unmounted"},
			},
		},
	})
	actor, err := persistence.GetActor(ctx, actorRef)
	if err != nil {
		t.Fatalf("GetActor: %v", err)
	}

	plugin := &publishContextVolumePlugin{publishContext: map[string]string{"devicePath": "/dev/xvdba"}}
	w := &ActorWorkflow{
		gates: preview.NewForTest(t, "ExternalVolumes"),
		store: persistence,
		pluginRegistry: &mockPluginRegistry{plugins: map[string]volume.VolumePluginControlPlane{
			"mock": plugin,
		}},
	}
	worker := &ateapi.Worker{NodeName: "node-1"}
	tmpl := &ateapi.ActorTemplate{
		Volumes: []*ateapi.Volume{
			{Name: "mounted", External: &ateapi.ExternalVolumeSource{Template: &ateapi.ExternalVolumeTemplate{ExternalVolumeClass: &ateapi.ObjectRef{Name: "sc"}}}},
			{Name: "unmounted", External: &ateapi.ExternalVolumeSource{Template: &ateapi.ExternalVolumeTemplate{ExternalVolumeClass: &ateapi.ObjectRef{Name: "sc"}}}},
		},
		Containers: []*ateapi.Container{
			{Name: "main", Image: "img", VolumeMounts: []*ateapi.VolumeMount{{Name: "mounted", MountPath: "/data"}}},
		},
	}

	volumes := []actorVolume{provisionedVolume("mounted", "mock", "storage-mounted"), provisionedVolume("unmounted", "mock", "storage-unmounted")}
	got, err := w.ensureVolumesAttached(ctx, actor, volumes, worker, tmpl)
	if err != nil {
		t.Fatalf("ensureVolumesAttached: %v", err)
	}
	want := map[string]map[string]string{"mounted": {"devicePath": "/dev/xvdba"}}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("publish contexts mismatch (-want +got):\n%s", diff)
	}
	wantCalls := []volume.AttachVolumeRequest{{VolumeID: "storage-mounted", Node: "node-1"}}
	if diff := cmp.Diff(wantCalls, plugin.attachCalls); diff != "" {
		t.Errorf("attachCalls mismatch (-want +got):\n%s", diff)
	}

	stored, err := persistence.GetActor(ctx, actorRef)
	if err != nil {
		t.Fatalf("GetActor: %v", err)
	}
	if diff := cmp.Diff(actor, stored, protocmp.Transform()); diff != "" {
		t.Errorf("attach wrote to the stored actor (-before +after):\n%s", diff)
	}
}

// createCountingVolumePlugin provisions volumes and counts the calls. A
// non-nil createErr fails them.
type createCountingVolumePlugin struct {
	volume.VolumePluginControlPlane
	creates   int
	createErr error
}

func (p *createCountingVolumePlugin) CreateVolume(ctx context.Context, req volume.CreateVolumeRequest) (volume.CreateVolumeResponse, error) {
	p.creates++
	if p.createErr != nil {
		return volume.CreateVolumeResponse{}, p.createErr
	}
	return volume.CreateVolumeResponse{VolumeID: "id-" + req.Name}, nil
}

// A resume records and provisions the actor's volumes. An actor being deleted
// gets no volume.
func TestEnsureVolumesCreated(t *testing.T) {
	tmpl := &ateapi.ActorTemplate{
		Volumes: []*ateapi.Volume{{
			Name:     "data",
			External: &ateapi.ExternalVolumeSource{Template: &ateapi.ExternalVolumeTemplate{ExternalVolumeClass: &ateapi.ObjectRef{Name: "sc"}}},
		}},
	}
	tests := []struct {
		name  string
		state ateapi.ActorState
		// provisioned starts the actor with its volume recorded and
		// provisioned as "disk-1".
		provisioned bool
		// createFails fails the plugin's CreateVolume.
		createFails bool
		// actorDeleted deletes the actor after the workflow read it, as a
		// delete that won the actor lease would.
		actorDeleted bool
		wantCode     codes.Code
		wantCreates  int
		// wantVolumeID is the volume ID on the actor's ExternalVolume
		// afterwards. Empty means the record has no CSI volume.
		wantVolumeID string
		// wantRecorded is whether the stored actor references its
		// ExternalVolume afterwards.
		wantRecorded bool
	}{
		{name: "suspended actor gets its volume", state: ateapi.ActorState_ACTOR_STATE_SUSPENDED, wantCreates: 1, wantVolumeID: "id-substrate-%s-data", wantRecorded: true},
		{name: "deleting actor gets no volume", state: ateapi.ActorState_ACTOR_STATE_DELETING, wantCode: codes.FailedPrecondition},
		{name: "provisioned volume is not created again", state: ateapi.ActorState_ACTOR_STATE_SUSPENDED, provisioned: true, wantVolumeID: "disk-1", wantRecorded: true},
		{name: "a failed provisioning keeps the reference to the record", state: ateapi.ActorState_ACTOR_STATE_SUSPENDED, createFails: true, wantCode: codes.Internal, wantCreates: 1, wantRecorded: true},
		{name: "a deleted actor leaves no record behind", state: ateapi.ActorState_ACTOR_STATE_SUSPENDED, actorDeleted: true, wantCode: codes.NotFound},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			persistence := newTestPersistence(t)
			if _, err := persistence.CreateCSIDriver(ctx, &ateapi.CsiDriver{
				Metadata:   &ateapi.ResourceMetadata{Name: "csi-mock"},
				DriverName: "mock",
			}); err != nil {
				t.Fatalf("CreateCSIDriver: %v", err)
			}
			if _, err := persistence.CreateExternalVolumeClass(ctx, &ateapi.ExternalVolumeClass{
				Metadata: &ateapi.ResourceMetadata{Name: "sc"},
				Csi:      &ateapi.CsiExternalVolumeClass{CsiDriver: &ateapi.ObjectRef{Name: "csi-mock"}},
			}); err != nil {
				t.Fatalf("CreateExternalVolumeClass: %v", err)
			}
			actorRef := resources.ActorRef{Atespace: "team-a", Name: "id1"}
			storetest.MustCreateActor(t, ctx, persistence, &ateapi.Actor{
				Metadata: &ateapi.ResourceMetadata{Atespace: "team-a", Name: "id1"},
				Status: &ateapi.ActorStatus{
					State:           tt.state,
					ExternalVolumes: []*ateapi.ActorExternalVolume{{Name: "data"}},
				},
			})
			actor, err := persistence.GetActor(ctx, actorRef)
			if err != nil {
				t.Fatalf("GetActor: %v", err)
			}
			uid := actor.GetMetadata().GetUid()
			recordRef := provisionedExternalVolumeRef(actor, "data")
			if tt.provisioned {
				if _, err := persistence.CreateExternalVolume(ctx, externalVolumeRecord(recordRef.Name, "mock", "disk-1", nil)); err != nil {
					t.Fatalf("CreateExternalVolume: %v", err)
				}
				actor = mustUpdateActorStatus(t, ctx, persistence, actor, func(s *ateapi.ActorStatus) {
					s.ExternalVolumes[0] = recordedVolume(actor, "data")
				})
			}
			if tt.actorDeleted {
				if _, err := persistence.DeleteActor(ctx, actorRef, store.Precondition{}); err != nil {
					t.Fatalf("DeleteActor: %v", err)
				}
			}

			plugin := &createCountingVolumePlugin{}
			if tt.createFails {
				plugin.createErr = errors.New("out of capacity")
			}
			w := &ActorWorkflow{
				gates: testGates,
				// The store the server runs the workflow over. It maps the errors
				// of an actor write, which the raw store does not.
				store:          newServiceImpl(persistence, testGates),
				pluginRegistry: &mockPluginRegistry{plugins: map[string]volume.VolumePluginControlPlane{"mock": plugin}},
			}

			_, volumes, err := w.ensureVolumesCreated(ctx, actorRef, actor, tmpl)
			if code := apierror.Code(err); code != tt.wantCode {
				t.Fatalf("ensureVolumesCreated code = %v, want %v; error = %v", code, tt.wantCode, err)
			}
			if plugin.creates != tt.wantCreates {
				t.Errorf("CreateVolume calls = %d, want %d", plugin.creates, tt.wantCreates)
			}
			wantVolumeID := tt.wantVolumeID
			if strings.Contains(wantVolumeID, "%s") {
				wantVolumeID = fmt.Sprintf(wantVolumeID, uid)
			}
			if tt.wantCode == codes.OK {
				want := []actorVolume{provisionedVolume("data", "mock", wantVolumeID)}
				if diff := cmp.Diff(want, volumes, cmpActorVolumes, protocmp.Transform()); diff != "" {
					t.Errorf("ensureVolumesCreated volumes (-want +got):\n%s", diff)
				}
			}

			if !tt.actorDeleted {
				stored, err := persistence.GetActor(ctx, actorRef)
				if err != nil {
					t.Fatalf("GetActor: %v", err)
				}
				if recorded := stored.GetStatus().GetExternalVolumes()[0].GetExternalVolume() != nil; recorded != tt.wantRecorded {
					t.Errorf("stored volume references an ExternalVolume = %t, want %t", recorded, tt.wantRecorded)
				}
			}
			record, err := persistence.GetExternalVolume(ctx, recordRef)
			if tt.wantRecorded {
				if err != nil {
					t.Fatalf("GetExternalVolume: %v", err)
				}
				if got := record.GetStatus().GetCsi().GetVolumeId(); got != wantVolumeID {
					t.Errorf("ExternalVolume volume_id = %q, want %q", got, wantVolumeID)
				}
			} else if !errors.Is(err, store.ErrNotFound) {
				t.Errorf("GetExternalVolume = %v, want ErrNotFound", err)
			}
		})
	}
}

// filledUpScheduler hands out workers in order and refuses room on the ones
// named in full. It stands in for a stale worker cache: Schedule offers a
// worker that looked free, and the admit callback that BindActorToWorker runs
// under the Worker's row lock then refuses it with errWorkerFilledUp.
type filledUpScheduler struct {
	workers []*ateapi.Worker
	full    map[string]bool
	calls   int
	// onSchedule runs after each Schedule call, with the number of calls made
	// so far, so a test can act between attempts.
	onSchedule func(calls int)
	// err, if set, is what every Schedule call returns.
	err error
}

// Schedule repeats the last worker, so a test that offers no free one keeps
// returning a full worker until the backoff ends.
func (s *filledUpScheduler) Schedule(_ context.Context, c scheduling.Constraints) (scheduling.Placement, error) {
	i := min(s.calls, len(s.workers)-1)
	s.calls++
	if s.onSchedule != nil {
		s.onSchedule(s.calls)
	}
	if s.err != nil {
		return scheduling.Placement{}, s.err
	}
	return placementOf(s.workers[i], c), nil
}

func (s *filledUpScheduler) Applies(*ateapi.Worker, scheduling.Constraints) bool { return true }

func (s *filledUpScheduler) HasRoom(worker *ateapi.Worker, _ scheduling.Constraints) bool {
	return !s.full[worker.GetWorkerPod()]
}

// placementOf is the Placement the real Schedule returns when it picks worker
// under c.
func placementOf(worker *ateapi.Worker, c scheduling.Constraints) scheduling.Placement {
	_, fidelity := c.SnapshotRuntime.BestRuntime(worker.GetStatus())
	booking, _ := scheduling.Booking(worker, c)
	return scheduling.Placement{Worker: worker, Fidelity: fidelity, Booking: booking}
}

// contentionStore is the smallest store that an assignment attempt needs. The
// bug under test is in the metric path, so nothing here reaches a database.
type contentionStore struct {
	actorWorkflowStore
	workers         map[string]*ateapi.Worker
	actor           *ateapi.Actor
	boundAssignment *ateapi.ActorAssignment
}

// BindActorToWorker runs admit as the real store does under the Worker's row
// lock, and returns its refusal unchanged.
func (s *contentionStore) BindActorToWorker(_ context.Context, workerName string, assignment *ateapi.ActorAssignment, admit func(*ateapi.Worker) error, _ resources.ActorRef, _ store.Precondition, mutate func(*ateapi.Actor) error) (*ateapi.Actor, error) {
	worker, ok := s.workers[workerName]
	if !ok {
		return nil, store.ErrNotFound
	}
	if admit != nil {
		if err := admit(worker); err != nil {
			return nil, err
		}
	}
	updated := proto.Clone(s.actor).(*ateapi.Actor)
	if err := mutate(updated); err != nil {
		return nil, err
	}
	s.actor = updated
	s.boundAssignment = proto.CloneOf(assignment)
	return updated, nil
}

// newAssignmentReader gives a workflow its own ManualReader-backed
// Instruments, so a test reads ate.scheduler.assignment.duration without the
// global meter provider.
func newAssignmentReader(t *testing.T) (*Instruments, *sdkmetric.ManualReader) {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	instruments, err := NewInstruments(mp.Meter("ateapi"))
	if err != nil {
		t.Fatalf("NewInstruments: %v", err)
	}
	return instruments, reader
}

// assignmentObservations returns how many observations reached
// ate.scheduler.assignment.duration, and the outcome of each one. An outcome
// that carries error.type is reported as "outcome/error.type".
func assignmentObservations(t *testing.T, reader *sdkmetric.ManualReader) (int, []string) {
	t.Helper()
	m, ok := collectMetric(t, reader, "ate.scheduler.assignment.duration")
	if !ok {
		return 0, nil
	}
	hist, ok := m.Data.(metricdata.Histogram[float64])
	if !ok {
		t.Fatalf("ate.scheduler.assignment.duration data = %T, want Histogram[float64]", m.Data)
	}
	total := 0
	var outcomes []string
	for _, dp := range hist.DataPoints {
		total += int(dp.Count)
		outcome, _ := dp.Attributes.Value(ateattr.SchedulerOutcomeKey)
		label := outcome.AsString()
		if errType, ok := dp.Attributes.Value(ateattr.ErrorTypeKey); ok {
			label += "/" + errType.AsString()
		}
		for range dp.Count {
			outcomes = append(outcomes, label)
		}
	}
	return total, outcomes
}

// assignmentSum returns the total of every observation on
// ate.scheduler.assignment.duration, in seconds.
func assignmentSum(t *testing.T, reader *sdkmetric.ManualReader) float64 {
	t.Helper()
	m, ok := collectMetric(t, reader, "ate.scheduler.assignment.duration")
	if !ok {
		return 0
	}
	hist, ok := m.Data.(metricdata.Histogram[float64])
	if !ok {
		t.Fatalf("ate.scheduler.assignment.duration data = %T, want Histogram[float64]", m.Data)
	}
	var sum float64
	for _, dp := range hist.DataPoints {
		sum += dp.Sum
	}
	return sum
}

func contendedWorker(podName string) *ateapi.Worker {
	return &ateapi.Worker{
		Metadata:        &ateapi.ResourceMetadata{Name: testWorkerUID(podName)},
		WorkerNamespace: "worker-ns",
		WorkerPool:      "pool",
		WorkerPod:       podName,
		WorkerPodUid:    testWorkerUID(podName),
		NodeName:        "node-1",
		Status: registered(&ateapi.WorkerStatus{
			State:          ateapi.WorkerState_WORKER_STATE_ACTIVE,
			Capacity:       &ateapi.WorkerResources{Actors: 1},
			SandboxClasses: workerSandboxClasses(testSandboxRuntime()),
		}),
	}
}

// staticWorkerSource feeds a worker cache a fixed fleet and a watch that
// never fires, which is the stale cache this contention arises from.
type staticWorkerSource struct {
	workers []*ateapi.Worker
}

func (s *staticWorkerSource) WatchWorkers(context.Context) (*store.WorkerWatch, error) {
	return store.NewWorkerWatch(make(chan store.WorkerEvent), func() {}), nil
}

func (s *staticWorkerSource) ListWorkers(context.Context, store.ListOptions) (store.ListResponse[*ateapi.Worker], error) {
	return store.ListResponse[*ateapi.Worker]{Items: s.workers}, nil
}

// newContendedWorkflow builds a workflow around sched, with a SUSPENDED actor
// ready to resume and a cache that holds every worker sched offers.
func newContendedWorkflow(t *testing.T, sched *filledUpScheduler) (*ActorWorkflow, *ateapi.Actor, *sdkmetric.ManualReader) {
	t.Helper()
	actor := &ateapi.Actor{
		Metadata: &ateapi.ResourceMetadata{Atespace: "team-a", Name: "id1", Uid: "actor-uid", Version: 1},
		Status:   &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_SUSPENDED},
	}
	byName := make(map[string]*ateapi.Worker, len(sched.workers))
	for _, worker := range sched.workers {
		byName[worker.GetMetadata().GetName()] = worker
	}
	instruments, reader := newAssignmentReader(t)

	cacheCtx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	wc := workercache.New(&staticWorkerSource{workers: sched.workers}, time.Minute)
	if err := wc.Start(cacheCtx); err != nil {
		t.Fatalf("workercache.Start: %v", err)
	}
	w := &ActorWorkflow{
		gates:       testGates,
		store:       &contentionStore{workers: byName, actor: actor},
		workerCache: wc,
		scheduler:   sched,
		instruments: instruments,
	}
	return w, actor, reader
}

// TestEnsureWorkerAssigned_ContentionRecordsOneObservation holds the note on
// ate.scheduler.assignment.duration: ateapi records only the last attempt. A
// resume that loses a race for the last slot on a worker retries, and the
// retried attempt must not reach the histogram. Losing that race is a
// capacity condition, and the registry says a lack of room is not a failure.
func TestEnsureWorkerAssigned_ContentionRecordsOneObservation(t *testing.T) {
	sched := &filledUpScheduler{
		workers: []*ateapi.Worker{contendedWorker("full-pod"), contendedWorker("free-pod")},
		full:    map[string]bool{"full-pod": true},
	}
	w, actor, reader := newContendedWorkflow(t, sched)

	_, worker, err := w.ensureWorkerAssigned(context.Background(), resources.ActorRef{Atespace: "team-a", Name: "id1"}, actor, &ateapi.ActorTemplate{}, store.Precondition{})
	if err != nil {
		t.Fatalf("ensureWorkerAssigned: %v", err)
	}
	if got := worker.GetWorkerPod(); got != "free-pod" {
		t.Errorf("assigned worker = %q, want %q", got, "free-pod")
	}

	got, outcomes := assignmentObservations(t, reader)
	if got != 1 {
		t.Errorf("observations on ate.scheduler.assignment.duration = %d %v, want 1: the retried attempt must not be recorded", got, outcomes)
	}
	for _, outcome := range outcomes {
		if outcome != ateattr.SchedulerOutcomeAssigned {
			t.Errorf("recorded outcome %q, want only %q", outcome, ateattr.SchedulerOutcomeAssigned)
		}
	}
}

// TestEnsureWorkerAssigned_ExhaustedBackoffRecordsOneError covers the other
// end: every attempt loses the race, the retries run out, and the resume
// fails. The histogram carries one observation for the resume, and not one
// for each attempt. error.type is the code RPCService.ResumeActor returns, so
// the scheduler histogram agrees with the router. The returned error carries
// that code too, so ate.actor.lifecycle.operation.duration, which classifies
// the same error, also records Aborted. The record times the last attempt and
// not the backoff, as every other record on the histogram does.
func TestEnsureWorkerAssigned_ExhaustedBackoffRecordsOneError(t *testing.T) {
	sched := &filledUpScheduler{
		workers: []*ateapi.Worker{contendedWorker("full-pod")},
		full:    map[string]bool{"full-pod": true},
	}
	w, actor, reader := newContendedWorkflow(t, sched)

	_, _, err := w.ensureWorkerAssigned(context.Background(), resources.ActorRef{Atespace: "team-a", Name: "id1"}, actor, &ateapi.ActorTemplate{}, store.Precondition{})
	if err == nil {
		t.Fatal("ensureWorkerAssigned succeeded, want a failure after the backoff ended")
	}
	if got := apierror.Code(err); got != codes.Aborted {
		t.Errorf("apierror.Code(err) = %v, want %v (err: %v)", got, codes.Aborted, err)
	}
	if !errors.Is(err, store.ErrVersionConflict) {
		t.Errorf("ensureWorkerAssigned error = %v, want one that wraps store.ErrVersionConflict for RPCService.ResumeActor", err)
	}

	got, outcomes := assignmentObservations(t, reader)
	if got != 1 {
		t.Fatalf("observations on ate.scheduler.assignment.duration = %d %v, want 1 for the whole resume", got, outcomes)
	}
	want := ateattr.SchedulerOutcomeError + "/" + codes.Aborted.String()
	if outcomes[0] != want {
		t.Errorf("recorded outcome %q, want %q: error.type must be the code ResumeActor returns", outcomes[0], want)
	}

	// One attempt against the stubs takes microseconds, so a record that
	// includes the sleep after the last attempt goes above half of it.
	_, sleep := replayBackoff(t, assignmentBackoff)
	if recorded := assignmentSum(t, reader); recorded >= sleep.Seconds()/2 {
		t.Errorf("recorded duration = %.3fs, want less than %.3fs: the record must time the last attempt, not the backoff", recorded, sleep.Seconds()/2)
	}
}

// replayBackoff returns how many attempts wait.ExponentialBackoff makes with
// b, and the shortest sleep it makes after the last attempt before it gives
// up. It replays the steps of ExponentialBackoff without jitter.
func replayBackoff(t *testing.T, b wait.Backoff) (attempts int, lastSleep time.Duration) {
	t.Helper()
	b.Jitter = 0
	for b.Steps > 0 {
		attempts++
		if b.Steps == 1 {
			t.Fatal("the backoff ends on Steps, with no sleep after the last attempt; these tests need a backoff that ends on Cap")
		}
		lastSleep = b.Step()
	}
	return attempts, lastSleep
}

// TestEnsureWorkerAssigned_CancelledDuringBackoffRecordsOne covers the loop
// ending between attempts. The caller goes away while an attempt that lost a
// race is waiting to retry, so no attempt records, and the resume would leave
// no trace on the histogram without the one record the loop writes. That
// record times the attempt that lost the race, not the context check after it.
func TestEnsureWorkerAssigned_CancelledDuringBackoffRecordsOne(t *testing.T) {
	sched := &filledUpScheduler{
		workers: []*ateapi.Worker{contendedWorker("full-pod")},
		full:    map[string]bool{"full-pod": true},
	}
	w, actor, reader := newContendedWorkflow(t, sched)

	// Cancel once the first attempt has lost its race, so the loop ends in the
	// pre-check of the second attempt and not before the first. The sleep
	// makes that attempt long enough to tell apart from the context check.
	const attemptTime = 50 * time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	sched.onSchedule = func(calls int) {
		if calls == 1 {
			time.Sleep(attemptTime)
			cancel()
		}
	}
	defer cancel()

	_, _, err := w.ensureWorkerAssigned(ctx, resources.ActorRef{Atespace: "team-a", Name: "id1"}, actor, &ateapi.ActorTemplate{}, store.Precondition{})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("ensureWorkerAssigned error = %v, want context.Canceled", err)
	}

	got, outcomes := assignmentObservations(t, reader)
	if got != 1 {
		t.Fatalf("observations on ate.scheduler.assignment.duration = %d %v, want 1 for the whole resume", got, outcomes)
	}
	want := ateattr.SchedulerOutcomeError + "/" + codes.Canceled.String()
	if outcomes[0] != want {
		t.Errorf("recorded outcome %q, want %q", outcomes[0], want)
	}
	if recorded := assignmentSum(t, reader); recorded < attemptTime.Seconds() {
		t.Errorf("recorded duration = %.3fs, want at least %.3fs: the record must time the attempt that lost the race", recorded, attemptTime.Seconds())
	}
}

// TestEnsureWorkerAssigned_CancelledBeforeFirstAttemptRecordsNothing covers a
// context that ended before the loop began. No attempt ran, so there is no
// attempt to time and the histogram gets no record.
func TestEnsureWorkerAssigned_CancelledBeforeFirstAttemptRecordsNothing(t *testing.T) {
	sched := &filledUpScheduler{
		workers: []*ateapi.Worker{contendedWorker("free-pod")},
	}
	w, actor, reader := newContendedWorkflow(t, sched)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, _, err := w.ensureWorkerAssigned(ctx, resources.ActorRef{Atespace: "team-a", Name: "id1"}, actor, &ateapi.ActorTemplate{}, store.Precondition{})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("ensureWorkerAssigned error = %v, want context.Canceled", err)
	}
	if sched.calls != 0 {
		t.Fatalf("Schedule calls = %d, want 0: no attempt may run after the context ended", sched.calls)
	}
	if got, outcomes := assignmentObservations(t, reader); got != 0 {
		t.Errorf("observations on ate.scheduler.assignment.duration = %d %v, want 0", got, outcomes)
	}
}

// TestEnsureWorkerAssigned_CancelledInLastSleepRecordsOne covers the context
// ending in the sleep after the last attempt. The backoff then gives up with
// its own timeout, but the caller went away, so the resume reports the
// context error and not that the retries ran out.
func TestEnsureWorkerAssigned_CancelledInLastSleepRecordsOne(t *testing.T) {
	sched := &filledUpScheduler{
		workers: []*ateapi.Worker{contendedWorker("full-pod")},
		full:    map[string]bool{"full-pod": true},
	}
	w, actor, reader := newContendedWorkflow(t, sched)

	attempts, _ := replayBackoff(t, assignmentBackoff)
	ctx, cancel := context.WithCancel(context.Background())
	sched.onSchedule = func(calls int) {
		if calls == attempts {
			cancel()
		}
	}
	defer cancel()

	_, _, err := w.ensureWorkerAssigned(ctx, resources.ActorRef{Atespace: "team-a", Name: "id1"}, actor, &ateapi.ActorTemplate{}, store.Precondition{})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("ensureWorkerAssigned error = %v, want context.Canceled", err)
	}
	if sched.calls != attempts {
		t.Fatalf("Schedule calls = %d, want %d: the context must end after the last attempt", sched.calls, attempts)
	}

	got, outcomes := assignmentObservations(t, reader)
	if got != 1 {
		t.Fatalf("observations on ate.scheduler.assignment.duration = %d %v, want 1 for the whole resume", got, outcomes)
	}
	want := ateattr.SchedulerOutcomeError + "/" + codes.Canceled.String()
	if outcomes[0] != want {
		t.Errorf("recorded outcome %q, want %q", outcomes[0], want)
	}
}

// TestEnsureWorkerAssigned_ContextEndsInsideAttemptRecordsOne covers an
// attempt that fails because the context ended inside it. The attempt records
// itself, so the loop must not add a second record, and the caller gets the
// context error and not Aborted.
func TestEnsureWorkerAssigned_ContextEndsInsideAttemptRecordsOne(t *testing.T) {
	sched := &filledUpScheduler{
		workers: []*ateapi.Worker{contendedWorker("free-pod")},
		err:     fmt.Errorf("list workers: %w", context.DeadlineExceeded),
	}
	w, actor, reader := newContendedWorkflow(t, sched)

	_, _, err := w.ensureWorkerAssigned(context.Background(), resources.ActorRef{Atespace: "team-a", Name: "id1"}, actor, &ateapi.ActorTemplate{}, store.Precondition{})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("ensureWorkerAssigned error = %v, want context.DeadlineExceeded", err)
	}
	if got := apierror.Code(err); got != codes.DeadlineExceeded {
		t.Errorf("apierror.Code(err) = %v, want %v (err: %v)", got, codes.DeadlineExceeded, err)
	}

	got, outcomes := assignmentObservations(t, reader)
	if got != 1 {
		t.Fatalf("observations on ate.scheduler.assignment.duration = %d %v, want 1 for the whole resume", got, outcomes)
	}
	want := ateattr.SchedulerOutcomeError + "/" + codes.DeadlineExceeded.String()
	if outcomes[0] != want {
		t.Errorf("recorded outcome %q, want %q", outcomes[0], want)
	}
}

// TestEnsureWorkerAssigned_CapacityOutcome checks the record of an attempt
// that finds no room. An actor larger than every worker records error.
func TestEnsureWorkerAssigned_CapacityOutcome(t *testing.T) {
	tests := []struct {
		name         string
		schedErr     error
		wantCode     codes.Code
		wantOutcomes []string
	}{
		{
			name:         "full workers",
			schedErr:     scheduling.ErrNoCapacity,
			wantCode:     codes.ResourceExhausted,
			wantOutcomes: []string{ateattr.SchedulerOutcomeNoCapacity},
		},
		{
			name:         "larger than every worker",
			schedErr:     scheduling.ErrDoesNotFit,
			wantCode:     codes.FailedPrecondition,
			wantOutcomes: []string{ateattr.SchedulerOutcomeError + "/" + codes.FailedPrecondition.String()},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sched := &filledUpScheduler{
				workers: []*ateapi.Worker{contendedWorker("free-pod")},
				err:     tt.schedErr,
			}
			w, actor, reader := newContendedWorkflow(t, sched)

			_, _, err := w.ensureWorkerAssigned(context.Background(), resources.ActorRef{Atespace: "team-a", Name: "id1"}, actor, &ateapi.ActorTemplate{}, store.Precondition{})
			if got := apierror.Code(err); got != tt.wantCode {
				t.Errorf("ensureWorkerAssigned() = %v, want code %v", err, tt.wantCode)
			}
			_, outcomes := assignmentObservations(t, reader)
			if diff := cmp.Diff(tt.wantOutcomes, outcomes); diff != "" {
				t.Errorf("recorded outcomes (-want +got):\n%s", diff)
			}
		})
	}
}

// testRuntime is a gvisor ActorSandboxRuntime for arch under compatibility schema
// v1. A non-empty bundleHash adds a sandbox_bundle_hash attribute, so two
// runtimes can share an architecture and still differ, as two versions of
// one SandboxConfig do.
func testRuntime(arch, bundleHash string) *ateapi.ActorSandboxRuntime {
	attrs := []*ateapi.AttributeEntry{{Key: "architecture", Value: arch}}
	if bundleHash != "" {
		attrs = append(attrs, &ateapi.AttributeEntry{Key: hardware.AttrSandboxBundleHash, Value: bundleHash})
	}
	return &ateapi.ActorSandboxRuntime{
		SandboxClass: "gvisor",
		Version:      &ateapi.VersionedSandboxCompat{SchemaVersion: "v1", Attributes: attrs},
	}
}

// testMicroVMRuntime is the runtime an amd64 microVM worker reports under
// schema: hardware.SchemaVersionV1 on KVM, hardware.SchemaVersionMSHV on MSHV.
func testMicroVMRuntime(schema string) *ateapi.ActorSandboxRuntime {
	return &ateapi.ActorSandboxRuntime{
		SandboxClass: "microvm",
		Version: &ateapi.VersionedSandboxCompat{
			SchemaVersion: schema,
			Attributes:    []*ateapi.AttributeEntry{{Key: hardware.AttrArchitecture, Value: "amd64"}},
		},
	}
}

// testSandboxRuntime is the amd64 gvisor runtime most tests report and stamp.
func testSandboxRuntime() *ateapi.ActorSandboxRuntime {
	return testRuntime("amd64", "")
}

// workerSandboxClasses is the sandbox_classes a worker reports to run def as
// its default runtime and restore restorable beyond it, all of def's class.
// The arguments are the ActorSandboxRuntimes a test also stamps snapshots and
// assignments with, so both sides of a match derive from one value.
func workerSandboxClasses(def *ateapi.ActorSandboxRuntime, restorable ...*ateapi.ActorSandboxRuntime) []*ateapi.WorkerSandboxClass {
	class := &ateapi.WorkerSandboxClass{SandboxClass: def.GetSandboxClass(), DefaultRuntime: &ateapi.WorkerSandboxRuntime{Version: def.GetVersion()}}
	for _, r := range restorable {
		class.RestorableRuntimes = append(class.RestorableRuntimes, &ateapi.WorkerSandboxRuntime{Version: r.GetVersion()})
	}
	return []*ateapi.WorkerSandboxClass{class}
}

// newRuntimeWorker returns an ACTIVE worker of def's sandbox class on node with
// room for one actor, reporting def as its default runtime and restorable
// beyond it.
func newRuntimeWorker(pod, node string, def *ateapi.ActorSandboxRuntime, restorable ...*ateapi.ActorSandboxRuntime) *ateapi.Worker {
	return &ateapi.Worker{
		Metadata:        &ateapi.ResourceMetadata{Name: testWorkerUID(pod)},
		WorkerNamespace: "worker-ns",
		WorkerPool:      "pool",
		WorkerPod:       pod,
		WorkerPodUid:    testWorkerUID(pod),
		NodeName:        node,
		Status: &ateapi.WorkerStatus{
			State:           ateapi.WorkerState_WORKER_STATE_ACTIVE,
			RegisteredEpoch: registeredEpoch,
			Capacity:        &ateapi.WorkerResources{Actors: 1},
			SandboxClasses:  workerSandboxClasses(def, restorable...),
		},
	}
}

// seedRuntimeWorker stores the worker newRuntimeWorker returns.
func seedRuntimeWorker(t *testing.T, ctx context.Context, st store.Interface, pod, node string, def *ateapi.ActorSandboxRuntime, restorable ...*ateapi.ActorSandboxRuntime) *ateapi.Worker {
	t.Helper()
	worker, err := st.CreateWorker(ctx, newRuntimeWorker(pod, node, def, restorable...))
	if err != nil {
		t.Fatalf("CreateWorker(%s): %v", pod, err)
	}
	return worker
}

// durableMemorySnapshot is a completed, actor-owned MEMORY snapshot of
// generation 1 under team-a/id1's own prefix, stamped with runtime.
func durableMemorySnapshot(t *testing.T, runtime *ateapi.ActorSandboxRuntime) *ateapi.Snapshot {
	t.Helper()
	snap := newDurableSnapshot(1, ateapi.SnapshotOwner_SNAPSHOT_OWNER_ACTOR, ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY, "", "snap-1", someActorSnapshotURI(t, testStorageLocation, "team-a", "snap-1"), ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED)
	snap.SandboxRuntime = runtime
	return snap
}

// seedMicroVMWorker stores an ACTIVE microvm worker on node with room for one
// actor, reporting a microvm default runtime.
func seedMicroVMWorker(t *testing.T, ctx context.Context, st store.Interface, pod, node string) *ateapi.Worker {
	t.Helper()
	worker, err := st.CreateWorker(ctx, &ateapi.Worker{
		Metadata:        &ateapi.ResourceMetadata{Name: testWorkerUID(pod)},
		WorkerNamespace: "worker-ns",
		WorkerPool:      "vm-pool",
		WorkerPod:       pod,
		WorkerPodUid:    testWorkerUID(pod),
		NodeName:        node,
		Status: &ateapi.WorkerStatus{
			State:           ateapi.WorkerState_WORKER_STATE_ACTIVE,
			RegisteredEpoch: registeredEpoch,
			Capacity:        &ateapi.WorkerResources{Actors: 1},
			SandboxClasses: []*ateapi.WorkerSandboxClass{{
				SandboxClass: "microvm",
				DefaultRuntime: &ateapi.WorkerSandboxRuntime{Version: &ateapi.VersionedSandboxCompat{SchemaVersion: "v1", Attributes: []*ateapi.AttributeEntry{
					{Key: "architecture", Value: "amd64"},
				}}},
			}},
		},
	})
	if err != nil {
		t.Fatalf("CreateWorker(%s): %v", pod, err)
	}
	return worker
}

// seedActorWithSnapshot stores actor team-a/id1 in state holding snap as its
// only snapshot. node is the AssignedNode a suspended actor with a local
// snapshot keeps.
func seedActorWithSnapshot(t *testing.T, ctx context.Context, st store.Interface, state ateapi.ActorState, node string, snap *ateapi.Snapshot) *ateapi.Actor {
	t.Helper()
	return storetest.MustCreateActor(t, ctx, st, &ateapi.Actor{
		Metadata: &ateapi.ResourceMetadata{Atespace: "team-a", Name: "id1"},
		Status: &ateapi.ActorStatus{
			State:                  state,
			AssignedNode:           node,
			LastAssignedGeneration: snap.GetGeneration(),
			Snapshots:              []*ateapi.Snapshot{snap},
		},
	})
}

// newSchedulingWorkflow is a workflow that schedules over a worker cache fed
// by st. The cache is started now and stopped when the test ends.
func newSchedulingWorkflow(t *testing.T, ctx context.Context, st store.Interface) *ActorWorkflow {
	t.Helper()
	cacheCtx, cancel := context.WithCancel(ctx)
	t.Cleanup(cancel)
	wc := workercache.New(st, time.Minute)
	if err := wc.Start(cacheCtx); err != nil {
		t.Fatalf("workercache.Start: %v", err)
	}
	return &ActorWorkflow{gates: testGates, store: st, workerCache: wc, scheduler: scheduling.New(wc)}
}

// assertAssignedRuntime checks the runtime recorded on actor's assignment,
// which is what its next checkpoint will be stamped with.
func assertAssignedRuntime(t *testing.T, actor *ateapi.Actor, want *ateapi.ActorSandboxRuntime) {
	t.Helper()
	if diff := cmp.Diff(want, actor.GetStatus().GetWorkerAssignment().GetSandboxRuntime(), protocmp.Transform()); diff != "" {
		t.Errorf("WorkerAssignment.SandboxRuntime mismatch (-want +got):\n%s", diff)
	}
}

// relaxingTestScheduler returns a fixed cached worker for a relaxable
// Schedule call (MinFidelity == ROOTFS), while using the real Applies and
// HasRoom under the store's row lock.
type relaxingTestScheduler struct {
	t *testing.T
	scheduling.Scheduler
	relaxedWorker *ateapi.Worker
}

func (s *relaxingTestScheduler) Schedule(_ context.Context, c scheduling.Constraints) (scheduling.Placement, error) {
	if c.MinFidelity != ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS {
		s.t.Fatalf("Schedule called with MinFidelity %v, want ROOTFS", c.MinFidelity)
	}
	return placementOf(s.relaxedWorker, c), nil
}

func TestAssignWorkerAttempt_PrefersRuntimeMatchingWorkerAndFallsBack(t *testing.T) {
	amd64RT := testSandboxRuntime()
	arm64RT := testRuntime("arm64", "")
	// Two runtimes of one architecture that differ only by binary: a
	// SandboxConfig whose default moved on while the old version stays
	// enabled for restores.
	newDefaultRT := testRuntime("amd64", "new-default")
	oldRestorableRT := testRuntime("amd64", "old-restorable")
	actorRef := resources.ActorRef{Atespace: "team-a", Name: "id1"}
	suspended := ateapi.ActorState_ACTOR_STATE_SUSPENDED

	t.Run("places on runtime-compatible worker when available", func(t *testing.T) {
		ctx := context.Background()
		st := newTestPersistence(t)
		seedRuntimeWorker(t, ctx, st, "arm-pod", "node-arm", arm64RT)
		seedRuntimeWorker(t, ctx, st, "amd-pod", "node-amd", amd64RT)
		actor := seedActorWithSnapshot(t, ctx, st, suspended, "", durableMemorySnapshot(t, amd64RT))

		stored, worker, _, err := newSchedulingWorkflow(t, ctx, st).assignWorkerAttempt(ctx, actorRef, actor, &ateapi.ActorTemplate{}, store.Precondition{})
		if err != nil {
			t.Fatalf("assignWorkerAttempt: %v", err)
		}
		if got := worker.GetWorkerPod(); got != "amd-pod" {
			t.Errorf("assigned worker = %q, want %q", got, "amd-pod")
		}
		assertAssignedRuntime(t, stored, amd64RT)
	})

	t.Run("records matched restorable_runtimes entry on WorkerAssignment", func(t *testing.T) {
		ctx := context.Background()
		st := newTestPersistence(t)
		seedRuntimeWorker(t, ctx, st, "amd-pod", "node-amd", newDefaultRT, oldRestorableRT)
		actor := seedActorWithSnapshot(t, ctx, st, suspended, "", durableMemorySnapshot(t, oldRestorableRT))

		stored, _, _, err := newSchedulingWorkflow(t, ctx, st).assignWorkerAttempt(ctx, actorRef, actor, &ateapi.ActorTemplate{}, store.Precondition{})
		if err != nil {
			t.Fatalf("assignWorkerAttempt: %v", err)
		}
		// The actor restores under the old version, not the worker's default,
		// and its next checkpoint must say so.
		assertAssignedRuntime(t, stored, oldRestorableRT)
	})

	t.Run("falls back to incompatible worker when no runtime-matching worker has room", func(t *testing.T) {
		ctx := context.Background()
		st := newTestPersistence(t)
		seedRuntimeWorker(t, ctx, st, "arm-pod", "node-arm", arm64RT)
		actor := seedActorWithSnapshot(t, ctx, st, suspended, "", durableMemorySnapshot(t, amd64RT))

		stored, worker, _, err := newSchedulingWorkflow(t, ctx, st).assignWorkerAttempt(ctx, actorRef, actor, &ateapi.ActorTemplate{}, store.Precondition{})
		if err != nil {
			t.Fatalf("assignWorkerAttempt: %v", err)
		}
		if got := worker.GetWorkerPod(); got != "arm-pod" {
			t.Errorf("assigned worker = %q, want %q", got, "arm-pod")
		}
		// The restore without memory state runs under the fallback worker's default.
		assertAssignedRuntime(t, stored, arm64RT)
	})

	t.Run("does not fall back to a worker of another sandbox class", func(t *testing.T) {
		// A snapshot's files are written by one class's worker and read back
		// by the same, so relaxing the runtime never crosses classes, not
		// even for a volumes-only restore that needs no runtime at all.
		for _, fidelity := range []ateapi.SnapshotFidelity{
			ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY,
			ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS,
			ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_VOLUMES,
		} {
			t.Run(fidelity.String(), func(t *testing.T) {
				ctx := context.Background()
				st := newTestPersistence(t)
				seedMicroVMWorker(t, ctx, st, "vm-pod", "node-vm")
				snap := durableMemorySnapshot(t, amd64RT)
				snap.Fidelity = fidelity
				actor := seedActorWithSnapshot(t, ctx, st, suspended, "", snap)

				_, _, _, err := newSchedulingWorkflow(t, ctx, st).assignWorkerAttempt(ctx, actorRef, actor, &ateapi.ActorTemplate{}, store.Precondition{})
				if apierror.Code(err) != codes.ResourceExhausted {
					t.Fatalf("assignWorkerAttempt with only a microvm worker = %v, want ResourceExhausted", err)
				}
			})
		}
	})

	t.Run("relaxed schedule landing on restorable worker records matched restorable runtime", func(t *testing.T) {
		ctx := context.Background()
		st := newTestPersistence(t)
		// A Schedule with MinFidelity ROOTFS that lands on a worker which can
		// restore at MEMORY still stamps the matching restorable runtime.
		worker := seedRuntimeWorker(t, ctx, st, "amd-pod", "node-amd", newDefaultRT, oldRestorableRT)
		actor := seedActorWithSnapshot(t, ctx, st, suspended, "", durableMemorySnapshot(t, oldRestorableRT))

		w := &ActorWorkflow{gates: testGates, store: st, scheduler: &relaxingTestScheduler{t: t, Scheduler: scheduling.New(nil), relaxedWorker: worker}}
		stored, _, _, err := w.assignWorkerAttempt(ctx, actorRef, actor, &ateapi.ActorTemplate{}, store.Precondition{})
		if err != nil {
			t.Fatalf("assignWorkerAttempt: %v", err)
		}
		// Lowering MinFidelity must not relabel the assignment: it is derived
		// from the snapshot's stamp, not from MinFidelity.
		assertAssignedRuntime(t, stored, oldRestorableRT)
	})

	t.Run("refuses row-locked worker that lost the runtime it was picked for", func(t *testing.T) {
		ctx := context.Background()
		st := newTestPersistence(t)
		// The stored row no longer lists the old version; the cached copy the
		// scheduler hands back still does, so Schedule picked it for MEMORY.
		fresh := seedRuntimeWorker(t, ctx, st, "amd-pod", "node-amd", newDefaultRT)
		stale := proto.CloneOf(fresh)
		stale.Status.SandboxClasses = workerSandboxClasses(newDefaultRT, oldRestorableRT)
		actor := seedActorWithSnapshot(t, ctx, st, suspended, "", durableMemorySnapshot(t, oldRestorableRT))

		w := &ActorWorkflow{gates: testGates, store: st, scheduler: &relaxingTestScheduler{t: t, Scheduler: scheduling.New(nil), relaxedWorker: stale}}
		if _, _, _, err := w.assignWorkerAttempt(ctx, actorRef, actor, &ateapi.ActorTemplate{}, store.Precondition{}); !errors.Is(err, errWorkerFilledUp) {
			t.Fatalf("assignWorkerAttempt error = %v, want errWorkerFilledUp", err)
		}
		after, err := st.GetActor(ctx, actorRef)
		if err != nil {
			t.Fatalf("GetActor: %v", err)
		}
		if got := after.GetStatus().GetState(); got != suspended {
			t.Errorf("state = %v, want SUSPENDED", got)
		}
		if got := after.GetStatus().GetWorkerAssignment(); got != nil {
			t.Errorf("WorkerAssignment = %v, want none", got)
		}
		if worker := storetest.WorkerHostingActor(t, ctx, st, actor.GetMetadata().GetUid()); worker != "" {
			t.Errorf("worker %q holds the actor, want none", worker)
		}
	})

	t.Run("records runtime from row-locked worker when cached worker runtime is stale", func(t *testing.T) {
		ctx := context.Background()
		st := newTestPersistence(t)
		// The stored row gained the old version since the cache saw it: Schedule
		// picked it at ROOTFS, and admit accepts the fresh row and records the
		// restorable runtime it now carries.
		fresh := seedRuntimeWorker(t, ctx, st, "amd-pod", "node-amd", newDefaultRT, oldRestorableRT)
		stale := proto.CloneOf(fresh)
		stale.Status.SandboxClasses = workerSandboxClasses(newDefaultRT)
		actor := seedActorWithSnapshot(t, ctx, st, suspended, "", durableMemorySnapshot(t, oldRestorableRT))

		w := &ActorWorkflow{gates: testGates, store: st, scheduler: &relaxingTestScheduler{t: t, Scheduler: scheduling.New(nil), relaxedWorker: stale}}
		stored, bound, _, err := w.assignWorkerAttempt(ctx, actorRef, actor, &ateapi.ActorTemplate{}, store.Precondition{})
		if err != nil {
			t.Fatalf("assignWorkerAttempt: %v", err)
		}
		assertAssignedRuntime(t, stored, oldRestorableRT)
		if diff := cmp.Diff(fresh.GetStatus().GetSandboxClasses(), bound.GetStatus().GetSandboxClasses(), protocmp.Transform()); diff != "" {
			t.Errorf("returned worker SandboxClasses mismatch, want the fresh row's (-fresh +got):\n%s", diff)
		}
	})
}

// TestAssignWorkerAttempt_HypervisorBackend pins that only a MEMORY snapshot
// is held to the hypervisor backend it was taken on: a ROOTFS snapshot imposes
// no runtime constraint, so it is placed on a worker of either backend.
func TestAssignWorkerAttempt_HypervisorBackend(t *testing.T) {
	kvmRT := testMicroVMRuntime(hardware.SchemaVersionV1)
	mshvRT := testMicroVMRuntime(hardware.SchemaVersionMSHV)
	// The sandbox class comes from the snapshot's runtime.
	tmpl := &ateapi.ActorTemplate{}
	actorRef := resources.ActorRef{Atespace: "team-a", Name: "id1"}
	suspended := ateapi.ActorState_ACTOR_STATE_SUSPENDED
	durable := func(t *testing.T, fidelity ateapi.SnapshotFidelity, rt *ateapi.ActorSandboxRuntime) *ateapi.Snapshot {
		snap := durableMemorySnapshot(t, rt)
		snap.Fidelity = fidelity
		return snap
	}
	local := func(t *testing.T, fidelity ateapi.SnapshotFidelity, rt *ateapi.ActorSandboxRuntime) *ateapi.Snapshot {
		snap := newPausedSnapshot(t, 1, fidelity, "", "local-1", "node-1")
		snap.SandboxRuntime = rt
		return snap
	}

	t.Run("KVM ROOTFS snapshot is placed on an MSHV worker", func(t *testing.T) {
		ctx := context.Background()
		st := newTestPersistence(t)
		seedRuntimeWorker(t, ctx, st, "mshv-pod", "node-mshv", mshvRT)
		actor := seedActorWithSnapshot(t, ctx, st, suspended, "", durable(t, ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS, kvmRT))

		stored, worker, _, err := newSchedulingWorkflow(t, ctx, st).assignWorkerAttempt(ctx, actorRef, actor, tmpl, store.Precondition{})
		if err != nil {
			t.Fatalf("assignWorkerAttempt: %v", err)
		}
		if got := worker.GetWorkerPod(); got != "mshv-pod" {
			t.Errorf("assigned worker = %q, want %q", got, "mshv-pod")
		}
		assertAssignedRuntime(t, stored, mshvRT)
	})

	t.Run("KVM ROOTFS local checkpoint is not held to its backend", func(t *testing.T) {
		ctx := context.Background()
		st := newTestPersistence(t)
		seedRuntimeWorker(t, ctx, st, "mshv-pod", "node-1", mshvRT)
		actor := seedActorWithSnapshot(t, ctx, st, suspended, "node-1", local(t, ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS, kvmRT))

		// A pick that cannot restore the checkpoint in place detaches it
		// first, which needs atelet, so success means the backend did not
		// constrain it.
		stored, _, _, err := newSchedulingWorkflow(t, ctx, st).assignWorkerAttempt(ctx, actorRef, actor, tmpl, store.Precondition{})
		if err != nil {
			t.Fatalf("assignWorkerAttempt: %v", err)
		}
		assertAssignedRuntime(t, stored, mshvRT)
	})

	t.Run("KVM MEMORY local checkpoint is held to its backend", func(t *testing.T) {
		ctx := context.Background()
		st := newTestPersistence(t)
		seedRuntimeWorker(t, ctx, st, "mshv-pod", "node-1", mshvRT)
		actor := seedActorWithSnapshot(t, ctx, st, suspended, "node-1", local(t, ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY, kvmRT))

		// The MSHV worker cannot restore KVM memory, so it is picked only at
		// ROOTFS, and assignWorkerAttempt detaches the actor before it binds.
		placement, err := newSchedulingWorkflow(t, ctx, st).scheduler.Schedule(ctx, schedulingConstraints(actor, tmpl))
		if err != nil {
			t.Fatalf("Schedule: %v", err)
		}
		if got := placement.Fidelity; got != ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS {
			t.Errorf("placement fidelity = %v, want %v", got, ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS)
		}
	})

	t.Run("KVM MEMORY snapshot prefers a KVM worker", func(t *testing.T) {
		ctx := context.Background()
		st := newTestPersistence(t)
		seedRuntimeWorker(t, ctx, st, "mshv-pod", "node-mshv", mshvRT)
		seedRuntimeWorker(t, ctx, st, "kvm-pod", "node-kvm", kvmRT)
		actor := seedActorWithSnapshot(t, ctx, st, suspended, "", durable(t, ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY, kvmRT))

		stored, worker, _, err := newSchedulingWorkflow(t, ctx, st).assignWorkerAttempt(ctx, actorRef, actor, tmpl, store.Precondition{})
		if err != nil {
			t.Fatalf("assignWorkerAttempt: %v", err)
		}
		if got := worker.GetWorkerPod(); got != "kvm-pod" {
			t.Errorf("assigned worker = %q, want %q", got, "kvm-pod")
		}
		assertAssignedRuntime(t, stored, kvmRT)
	})
}

func TestValidateAssignedWorker_RuntimeFallback(t *testing.T) {
	t.Run("accepts fallback worker on re-entry for durable snapshot", func(t *testing.T) {
		ctx := context.Background()
		st := newTestPersistence(t)
		arm64RT := testRuntime("arm64", "")
		seedRuntimeWorker(t, ctx, st, "arm-pod", "node-arm", arm64RT)
		seedAssignment(t, st, testWorkerUID("arm-pod"), &ateapi.ActorAssignment{
			Actor:    &ateapi.ObjectRef{Atespace: "team-a", Name: "id1"},
			ActorUid: "own-actor-uid",
		})

		// A previous attempt bound the actor relaxed, under the worker's
		// default, because no worker could restore its amd64 snapshot.
		resumingActor := &ateapi.Actor{
			Metadata: &ateapi.ResourceMetadata{Atespace: "team-a", Name: "id1", Uid: "own-actor-uid"},
			Status: &ateapi.ActorStatus{
				State:                  ateapi.ActorState_ACTOR_STATE_RESUMING,
				AssignedNode:           "node-arm",
				LastAssignedGeneration: 1,
				Snapshots:              []*ateapi.Snapshot{durableMemorySnapshot(t, testSandboxRuntime())},
				WorkerAssignment: &ateapi.WorkerAssignment{
					Worker:          &ateapi.ObjectRef{Name: testWorkerUID("arm-pod")},
					WorkerNamespace: "worker-ns",
					WorkerPool:      "pool",
					WorkerPod:       "arm-pod",
					WorkerPodUid:    testWorkerUID("arm-pod"),
					NodeName:        "node-arm",
					SandboxRuntime:  arm64RT,
				},
			},
		}

		w := &ActorWorkflow{gates: testGates, store: st, scheduler: scheduling.New(nil)}
		worker, err := w.validateAssignedWorker(ctx, resources.ActorRef{Atespace: "team-a", Name: "id1"}, resumingActor, &ateapi.ActorTemplate{})
		if err != nil {
			t.Fatalf("validateAssignedWorker: %v", err)
		}
		if got := worker.GetWorkerPod(); got != "arm-pod" {
			t.Errorf("validated worker = %q, want %q", got, "arm-pod")
		}
	})

	t.Run("accepts fallback worker on re-entry for an uploaded pause snapshot", func(t *testing.T) {
		ctx := context.Background()
		st := newTestPersistence(t)
		arm64RT := testRuntime("arm64", "")
		seedRuntimeWorker(t, ctx, st, "arm-pod", "node-arm", arm64RT)
		seedAssignment(t, st, testWorkerUID("arm-pod"), &ateapi.ActorAssignment{
			Actor:    &ateapi.ObjectRef{Atespace: "team-a", Name: "id1"},
			ActorUid: "own-actor-uid",
		})

		// Re-entry must accept a previously allowed ROOTFS assignment.
		local := newPausedSnapshot(t, 1, ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY, "", "local-1", "node-arm")
		local.SandboxRuntime = testSandboxRuntime()
		local.DurableSnapshot.State = ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED
		resumingActor := &ateapi.Actor{
			Metadata: &ateapi.ResourceMetadata{Atespace: "team-a", Name: "id1", Uid: "own-actor-uid"},
			Status: &ateapi.ActorStatus{
				State:                  ateapi.ActorState_ACTOR_STATE_RESUMING,
				AssignedNode:           "node-arm",
				LastAssignedGeneration: 1,
				Snapshots:              []*ateapi.Snapshot{local},
				WorkerAssignment: &ateapi.WorkerAssignment{
					Worker:          &ateapi.ObjectRef{Name: testWorkerUID("arm-pod")},
					WorkerNamespace: "worker-ns",
					WorkerPool:      "pool",
					WorkerPod:       "arm-pod",
					WorkerPodUid:    testWorkerUID("arm-pod"),
					NodeName:        "node-arm",
					SandboxRuntime:  arm64RT,
				},
			},
		}

		w := &ActorWorkflow{gates: testGates, store: st, scheduler: scheduling.New(nil)}
		worker, err := w.validateAssignedWorker(ctx, resources.ActorRef{Atespace: "team-a", Name: "id1"}, resumingActor, &ateapi.ActorTemplate{})
		if err != nil {
			t.Fatalf("validateAssignedWorker: %v", err)
		}
		if got := worker.GetWorkerPod(); got != "arm-pod" {
			t.Errorf("validated worker = %q, want %q", got, "arm-pod")
		}
	})

	t.Run("crashes actor on re-entry when assigned worker loses required capability", func(t *testing.T) {
		ctx := context.Background()
		st := newTestPersistence(t)
		arm64RT := testRuntime("arm64", "")
		seedRuntimeWorker(t, ctx, st, "arm-pod", "node-arm", arm64RT)
		snap := durableMemorySnapshot(t, testSandboxRuntime())
		snap.Capabilities = &ateapi.SnapshotCapabilities{Required: []string{"cap-a-v1"}}
		storetest.MustCreateActor(t, ctx, st, &ateapi.Actor{
			Metadata:      &ateapi.ResourceMetadata{Atespace: "team-a", Name: "id1"},
			ActorTemplate: &ateapi.ObjectRef{Atespace: "team-a", Name: "tmpl"},
			Status: &ateapi.ActorStatus{
				State:                  ateapi.ActorState_ACTOR_STATE_RESUMING,
				AssignedNode:           "node-arm",
				LastAssignedGeneration: 1,
				Snapshots:              []*ateapi.Snapshot{snap},
				WorkerAssignment: &ateapi.WorkerAssignment{
					Worker:          &ateapi.ObjectRef{Name: testWorkerUID("arm-pod")},
					WorkerNamespace: "worker-ns",
					WorkerPool:      "pool",
					WorkerPod:       "arm-pod",
					WorkerPodUid:    testWorkerUID("arm-pod"),
					NodeName:        "node-arm",
					SandboxRuntime:  arm64RT,
				},
			},
		})
		resumingActor := mustReadActor(t, ctx, st, resources.ActorRef{Atespace: "team-a", Name: "id1"})
		// Re-seed assignment with the real stored actor UID.
		seedAssignment(t, st, testWorkerUID("arm-pod"), &ateapi.ActorAssignment{
			Actor:    &ateapi.ObjectRef{Atespace: "team-a", Name: "id1"},
			ActorUid: resumingActor.GetMetadata().GetUid(),
		})

		w := &ActorWorkflow{gates: testGates, store: st, scheduler: scheduling.New(nil)}
		_, err := w.validateAssignedWorker(ctx, resources.ActorRef{Atespace: "team-a", Name: "id1"}, resumingActor, &ateapi.ActorTemplate{})
		if got := apierror.Code(err); got != codes.Aborted {
			t.Fatalf("validateAssignedWorker() = %v, want Aborted", err)
		}
		stored := mustReadActor(t, ctx, st, resources.ActorRef{Atespace: "team-a", Name: "id1"})
		if got := stored.GetStatus().GetState(); got != ateapi.ActorState_ACTOR_STATE_CRASHED {
			t.Errorf("state = %v, want CRASHED", got)
		}
		if got := stored.GetStatus().GetWorkerAssignment(); got != nil {
			t.Errorf("WorkerAssignment = %v, want nil after crash", got)
		}
		if got, want := stored.GetStatus().GetCrash().GetMessage(), "resume failed: "+crashMessageWorkerIneligible; got != want {
			t.Errorf("crash message = %q, want %q", got, want)
		}
	})
}

// TestRequiredSnapshotRuntime pins which snapshot a resume takes its sandbox
// class and runtime constraint from, and when it takes no runtime constraint.
func TestRequiredSnapshotRuntime(t *testing.T) {
	const tmplUID = "tmpl-uid"
	tmpl := &ateapi.ActorTemplate{Metadata: &ateapi.ResourceMetadata{Uid: tmplUID}}
	localRT := testRuntime("amd64", "paused-under")
	localRT.SandboxClass = "microvm"
	durableRT := testRuntime("amd64", "suspended-under")
	mshvRT := testMicroVMRuntime(hardware.SchemaVersionMSHV)
	memory := ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY
	rootfs := ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS
	volumes := ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_VOLUMES
	completed := ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED
	pending := ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_PENDING

	durable := func(gen int32, fidelity ateapi.SnapshotFidelity, capturedUnder string, state ateapi.SnapshotStorageState, rt *ateapi.ActorSandboxRuntime) *ateapi.Snapshot {
		snap := newDurableSnapshot(gen, ateapi.SnapshotOwner_SNAPSHOT_OWNER_ACTOR, fidelity, capturedUnder, "snap", "gs://bucket/snap", state)
		snap.SandboxRuntime = rt
		return snap
	}
	local := func(gen int32, fidelity ateapi.SnapshotFidelity, capturedUnder string, rt *ateapi.ActorSandboxRuntime) *ateapi.Snapshot {
		snap := newPausedSnapshot(t, gen, fidelity, capturedUnder, "local", "node-1")
		snap.SandboxRuntime = rt
		return snap
	}

	tests := []struct {
		name      string
		snapshots []*ateapi.Snapshot
		want      *ateapi.ActorSandboxRuntime
		wantClass string
	}{
		{name: "no snapshot cold-boots unconstrained"},
		{
			name:      "completed MEMORY durable snapshot requires its runtime",
			snapshots: []*ateapi.Snapshot{durable(1, memory, tmplUID, completed, durableRT)},
			want:      durableRT,
			wantClass: "gvisor",
		},
		{
			name:      "completed ROOTFS durable snapshot restores no memory state",
			snapshots: []*ateapi.Snapshot{durable(1, rootfs, tmplUID, completed, durableRT)},
			wantClass: "gvisor",
		},
		{
			name:      "VOLUMES durable snapshot restores no memory state",
			snapshots: []*ateapi.Snapshot{durable(1, volumes, tmplUID, completed, durableRT)},
			wantClass: "gvisor",
		},
		{
			name:      "microVM MEMORY durable snapshot requires its backend",
			snapshots: []*ateapi.Snapshot{durable(1, memory, tmplUID, completed, mshvRT)},
			want:      mshvRT,
			wantClass: "microvm",
		},
		{
			name:      "microVM ROOTFS durable snapshot imposes no constraint",
			snapshots: []*ateapi.Snapshot{durable(1, rootfs, tmplUID, completed, mshvRT)},
			wantClass: "microvm",
		},
		{
			name:      "microVM MEMORY local checkpoint requires its backend",
			snapshots: []*ateapi.Snapshot{local(1, memory, tmplUID, mshvRT)},
			want:      mshvRT,
			wantClass: "microvm",
		},
		{
			name:      "durable snapshot captured under a replaced template is not restored",
			snapshots: []*ateapi.Snapshot{durable(1, memory, "old-tmpl-uid", completed, durableRT)},
			wantClass: "gvisor",
		},
		{
			name:      "durable snapshot with no template uid keeps its runtime",
			snapshots: []*ateapi.Snapshot{durable(1, memory, "", completed, durableRT)},
			want:      durableRT,
			wantClass: "gvisor",
		},
		{
			name:      "unstamped durable snapshot imposes no constraint",
			snapshots: []*ateapi.Snapshot{durable(1, memory, tmplUID, completed, nil)},
		},
		{
			name:      "PENDING durable snapshot is not a restore source",
			snapshots: []*ateapi.Snapshot{durable(1, memory, tmplUID, pending, durableRT)},
		},
		{
			name:      "local checkpoint requires its runtime",
			snapshots: []*ateapi.Snapshot{local(1, memory, tmplUID, localRT)},
			want:      localRT,
			wantClass: "microvm",
		},
		{
			name:      "local checkpoint with no template uid keeps its runtime",
			snapshots: []*ateapi.Snapshot{local(1, memory, "", localRT)},
			want:      localRT,
			wantClass: "microvm",
		},
		{
			name:      "local checkpoint captured under a replaced template is not restored",
			snapshots: []*ateapi.Snapshot{local(1, memory, "old-tmpl-uid", localRT)},
			wantClass: "microvm",
		},
		{
			name: "newer durable snapshot takes precedence over an older local checkpoint",
			snapshots: []*ateapi.Snapshot{
				local(1, memory, tmplUID, localRT),
				durable(2, memory, tmplUID, completed, durableRT),
			},
			want:      durableRT,
			wantClass: "gvisor",
		},
		{
			name: "newer local checkpoint takes precedence over an older durable snapshot",
			snapshots: []*ateapi.Snapshot{
				local(2, memory, tmplUID, localRT),
				durable(1, memory, tmplUID, completed, durableRT),
			},
			want:      localRT,
			wantClass: "microvm",
		},
		{
			name: "ROOTFS local checkpoint imposes no constraint beside a stamped durable snapshot",
			snapshots: []*ateapi.Snapshot{
				local(2, rootfs, tmplUID, localRT),
				durable(1, memory, tmplUID, completed, durableRT),
			},
			wantClass: "microvm",
		},
		{
			name: "VOLUMES local checkpoint imposes no constraint beside a stamped durable snapshot",
			snapshots: []*ateapi.Snapshot{
				local(2, volumes, tmplUID, localRT),
				durable(1, memory, tmplUID, completed, durableRT),
			},
			wantClass: "microvm",
		},
		{
			// Restore uses the newer local snapshot's template.
			name: "local checkpoint ignores an older durable snapshot's replaced template",
			snapshots: []*ateapi.Snapshot{
				durable(1, memory, "old-tmpl-uid", completed, durableRT),
				local(2, memory, tmplUID, localRT),
			},
			want:      localRT,
			wantClass: "microvm",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			actor := &ateapi.Actor{Status: &ateapi.ActorStatus{Snapshots: tc.snapshots}}
			if diff := cmp.Diff(tc.want, requiredSnapshotRuntime(snapshotToResume(actor.GetStatus()), tmpl), protocmp.Transform()); diff != "" {
				t.Errorf("requiredSnapshotRuntime mismatch (-want +got):\n%s", diff)
			}
			if got := snapshotSandboxClass(actor); got != tc.wantClass {
				t.Errorf("snapshotSandboxClass = %q, want %q", got, tc.wantClass)
			}
		})
	}
}

// mockVolume returns a volume served by the "mock" plugin. An empty storageID
// leaves it unprovisioned.
func mockVolume(name, storageID string) actorVolume {
	if storageID == "" {
		return actorVolume{name: name}
	}
	return provisionedVolume(name, "mock", storageID)
}

// volumeTemplate returns a template that declares the volumes named in
// declared and mounts those named in mounted.
func volumeTemplate(declared []string, mounted ...string) *ateapi.ActorTemplate {
	tmpl := &ateapi.ActorTemplate{
		Containers: []*ateapi.Container{{Name: "main", Image: "img"}},
	}
	for _, name := range declared {
		tmpl.Volumes = append(tmpl.Volumes, &ateapi.Volume{Name: name, External: &ateapi.ExternalVolumeSource{Template: &ateapi.ExternalVolumeTemplate{ExternalVolumeClass: &ateapi.ObjectRef{Name: "sc"}}}})
	}
	for _, name := range mounted {
		tmpl.Containers[0].VolumeMounts = append(tmpl.Containers[0].VolumeMounts, &ateapi.VolumeMount{Name: name, MountPath: "/" + name})
	}
	return tmpl
}

// seedVolumeAssignFixture stores one free gvisor worker on node and a
// SUSPENDED actor holding volumes, and returns the stored actor plus a
// started worker cache.
func seedVolumeAssignFixture(t *testing.T, ctx context.Context, persistence store.Interface, node string, volumes ...actorVolume) (*ateapi.Actor, *workercache.Cache) {
	t.Helper()
	var statuses []*ateapi.ActorExternalVolume
	for _, vol := range volumes {
		statuses = append(statuses, &ateapi.ActorExternalVolume{Name: vol.name})
	}
	if _, err := persistence.CreateWorker(ctx, &ateapi.Worker{
		Metadata:        &ateapi.ResourceMetadata{Name: testWorkerUID("pod-1")},
		WorkerNamespace: "worker-ns",
		WorkerPool:      "pool",
		WorkerPod:       "pod-1",
		WorkerPodUid:    testWorkerUID("pod-1"),
		NodeName:        node,
		Status: registered(&ateapi.WorkerStatus{
			State:          ateapi.WorkerState_WORKER_STATE_ACTIVE,
			Capacity:       &ateapi.WorkerResources{Actors: 1},
			SandboxClasses: workerSandboxClasses(testSandboxRuntime()),
		}),
	}); err != nil {
		t.Fatalf("CreateWorker: %v", err)
	}
	storetest.MustCreateActor(t, ctx, persistence, &ateapi.Actor{
		Metadata: &ateapi.ResourceMetadata{Atespace: "team-a", Name: "id1"},
		Status:   &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_SUSPENDED, ExternalVolumes: statuses},
	})
	actor, err := persistence.GetActor(ctx, resources.ActorRef{Atespace: "team-a", Name: "id1"})
	if err != nil {
		t.Fatalf("GetActor: %v", err)
	}
	cacheCtx, cancel := context.WithCancel(ctx)
	t.Cleanup(cancel)
	wc := workercache.New(persistence, time.Minute)
	if err := wc.Start(cacheCtx); err != nil {
		t.Fatalf("workercache.Start: %v", err)
	}
	return actor, wc
}

// newVolumeAssignWorkflow returns a workflow that schedules from wc and
// serves "mock" volumes with plugin.
func newVolumeAssignWorkflow(st store.Interface, wc *workercache.Cache, plugin volume.VolumePluginControlPlane) *ActorWorkflow {
	return &ActorWorkflow{
		gates:          testGates,
		store:          st,
		workerCache:    wc,
		scheduler:      scheduling.New(wc),
		pluginRegistry: &mockPluginRegistry{plugins: map[string]volume.VolumePluginControlPlane{"mock": plugin}},
	}
}

// TestResume_ChecksMountedVolumesBeforeAttach runs the assignment write and
// the attach step together: the assignment write records AssignedNode on the
// actor, and ensureVolumesAttached publishes only mounted volumes to it. A
// selected volume that is not provisioned fails the attach step with
// FailedPrecondition before any publish call, even when a valid volume
// precedes it.
func TestResume_ChecksMountedVolumesBeforeAttach(t *testing.T) {
	gates := preview.NewForTest(t, "ExternalVolumes")
	tests := []struct {
		name string
		// last is the second mounted volume, placed after every other volume.
		last actorVolume
		// wantErr is a substring of the expected FailedPrecondition; empty
		// means the attach succeeds.
		wantErr string
	}{{
		name: "all provisioned",
		last: mockVolume("b", "id-b"),
	}, {
		name:    "mounted volume that is not provisioned",
		last:    mockVolume("b", ""),
		wantErr: `volume "b" is not provisioned`,
	}}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			persistence := newTestPersistence(t)
			actorRef := resources.ActorRef{Atespace: "team-a", Name: "id1"}
			volumes := []actorVolume{mockVolume("a", "id-a"), mockVolume("u", ""), mockVolume("o", ""), tt.last}
			actor, wc := seedVolumeAssignFixture(t, ctx, persistence, "node-1", volumes...)
			plugin := &publishContextVolumePlugin{}
			w := newVolumeAssignWorkflow(persistence, wc, plugin)
			w.gates = gates
			// u is declared but not mounted; o is not declared at all.
			tmpl := volumeTemplate([]string{"a", "u", "b"}, "a", "b")

			assigned, worker, _, err := w.assignWorkerAttempt(ctx, actorRef, actor, tmpl, store.Precondition{})
			if err != nil {
				t.Fatalf("assignWorkerAttempt: %v", err)
			}
			if got := assigned.GetStatus().GetAssignedNode(); got != "node-1" {
				t.Errorf("assigned actor AssignedNode = %q, want node-1", got)
			}
			_, attachErr := w.ensureVolumesAttached(ctx, assigned, volumes, worker, tmpl)

			nameByID := make(map[string]string)
			for _, vol := range volumes {
				nameByID[vol.csi.GetVolumeId()] = vol.name
			}

			if tt.wantErr != "" {
				if got := apierror.Code(attachErr); got != codes.FailedPrecondition {
					t.Fatalf("ensureVolumesAttached error = %v (code %v), want FailedPrecondition", attachErr, got)
				}
				if !strings.Contains(attachErr.Error(), tt.wantErr) {
					t.Errorf("ensureVolumesAttached error = %q, want it to contain %q", attachErr, tt.wantErr)
				}
				if len(plugin.attachCalls) != 0 {
					t.Errorf("attach calls = %v, want none", plugin.attachCalls)
				}
				return
			}
			if attachErr != nil {
				t.Fatalf("ensureVolumesAttached: %v", attachErr)
			}
			var published []string
			for _, call := range plugin.attachCalls {
				if call.Node != "node-1" {
					t.Errorf("attach of %q went to node %q, want node-1", call.VolumeID, call.Node)
				}
				published = append(published, nameByID[call.VolumeID])
			}
			if diff := cmp.Diff([]string{"a", "b"}, published); diff != "" {
				t.Errorf("published volumes mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

// TestCanRelaxRuntime pins when a resume may drop its runtime constraint: only
// when it has one, and never while a local pause checkpoint pins the actor.
func TestCanRelaxRuntime(t *testing.T) {
	rt := testSandboxRuntime()
	memory := ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY
	completed := ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED
	pending := ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_PENDING
	suspended := ateapi.ActorState_ACTOR_STATE_SUSPENDED
	resuming := ateapi.ActorState_ACTOR_STATE_RESUMING

	durable := func(gen int32) *ateapi.Snapshot {
		return newDurableSnapshot(gen, ateapi.SnapshotOwner_SNAPSHOT_OWNER_ACTOR, memory, "", "snap", "gs://bucket/snap", completed)
	}
	local := func(gen int32) *ateapi.Snapshot {
		return newPausedSnapshot(t, gen, memory, "", "local", "node-1")
	}
	localDurable := func(gen int32, storageState ateapi.SnapshotStorageState) *ateapi.Snapshot {
		snap := local(gen)
		snap.GetDurableSnapshot().State = storageState
		return snap
	}
	localNoDurable := func(gen int32) *ateapi.Snapshot {
		snap := local(gen)
		snap.DurableSnapshot = nil
		return snap
	}

	tests := []struct {
		name      string
		state     ateapi.ActorState
		node      string
		snapshots []*ateapi.Snapshot
		required  *ateapi.ActorSandboxRuntime
		want      bool
	}{
		{
			name:      "nothing to relax without a runtime constraint",
			state:     suspended,
			snapshots: []*ateapi.Snapshot{durable(1)},
		},
		{
			name:      "durable snapshot may fall back",
			state:     suspended,
			snapshots: []*ateapi.Snapshot{durable(1)},
			required:  rt,
			want:      true,
		},
		{
			name:      "pinned local checkpoint may fall back off its node",
			state:     suspended,
			node:      "node-1",
			snapshots: []*ateapi.Snapshot{local(1)},
			required:  rt,
			want:      true,
		},
		{
			name:      "pinned local checkpoint beside a durable snapshot may fall back off its node",
			state:     suspended,
			node:      "node-1",
			snapshots: []*ateapi.Snapshot{durable(1), local(2)},
			required:  rt,
			want:      true,
		},
		{
			name:      "pinned uploaded checkpoint may fall back off its node",
			state:     suspended,
			node:      "node-1",
			snapshots: []*ateapi.Snapshot{localDurable(2, completed)},
			required:  rt,
			want:      true,
		},
		{
			name:      "unbound uploaded checkpoint may fall back",
			state:     suspended,
			snapshots: []*ateapi.Snapshot{localDurable(2, completed)},
			required:  rt,
			want:      true,
		},
		{
			name:      "resuming uploaded checkpoint keeps its relaxed assignment",
			state:     resuming,
			node:      "node-1",
			snapshots: []*ateapi.Snapshot{localDurable(2, completed)},
			required:  rt,
			want:      true,
		},
		{
			name:      "resuming pending checkpoint cannot relax",
			state:     resuming,
			node:      "node-1",
			snapshots: []*ateapi.Snapshot{localDurable(2, pending)},
			required:  rt,
		},
		{
			name:      "resuming checkpoint without a durable copy cannot relax",
			state:     resuming,
			node:      "node-1",
			snapshots: []*ateapi.Snapshot{localNoDurable(2)},
			required:  rt,
		},
		{
			name:      "older durable copy cannot authorize a resuming checkpoint",
			state:     resuming,
			node:      "node-1",
			snapshots: []*ateapi.Snapshot{durable(1), localNoDurable(2)},
			required:  rt,
		},
		{
			name:      "pinned actor may fall back off its node to a newer durable snapshot",
			state:     suspended,
			node:      "node-1",
			snapshots: []*ateapi.Snapshot{local(1), durable(2)},
			required:  rt,
			want:      true,
		},
		{
			name:      "pending checkpoint released from its deleted node may fall back",
			state:     suspended,
			snapshots: []*ateapi.Snapshot{localDurable(2, pending)},
			required:  rt,
			want:      true,
		},
		{
			name:      "resuming pending checkpoint from a deleted node keeps its relaxed assignment",
			state:     resuming,
			node:      "node-2",
			snapshots: []*ateapi.Snapshot{localDurable(2, pending)},
			required:  rt,
			want:      true,
		},
		{
			name:      "newer durable snapshot may fall back beside an older pending checkpoint",
			state:     suspended,
			snapshots: []*ateapi.Snapshot{localDurable(1, pending), durable(2)},
			required:  rt,
			want:      true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			actor := &ateapi.Actor{Status: &ateapi.ActorStatus{
				State:        tc.state,
				AssignedNode: tc.node,
				Snapshots:    tc.snapshots,
			}}
			if got := canRelaxRuntime(actor, snapshotToResume(actor.GetStatus()), tc.required); got != tc.want {
				t.Errorf("canRelaxRuntime = %v, want %v", got, tc.want)
			}
		})
	}
}

// atenet-router requires the assignment's SPIFFE ID on atunnel's certificate,
// so the worker's has to reach it.
func TestWorkerAssignmentFromCopiesSPIFFEID(t *testing.T) {
	const id = "spiffe://cluster.local/ns/workers/sa/substrate-worker"
	got := workerAssignmentFrom(&ateapi.Worker{WorkerSpiffeId: id}, hardware.Requirement{})
	if got.GetWorkerSpiffeId() != id {
		t.Errorf("worker SPIFFE ID = %q, want %q", got.GetWorkerSpiffeId(), id)
	}
}

func TestToAteletSandboxRuntime(t *testing.T) {
	tests := []struct {
		name string
		in   *ateapi.ActorSandboxRuntime
		want *ateletpb.ActorSandboxRuntime
	}{
		{name: "nil"},
		{
			name: "class only",
			in:   &ateapi.ActorSandboxRuntime{SandboxClass: "gvisor"},
			want: &ateletpb.ActorSandboxRuntime{SandboxClass: "gvisor"},
		},
		{
			name: "full",
			in: &ateapi.ActorSandboxRuntime{
				SandboxClass: "gvisor",
				Version: &ateapi.VersionedSandboxCompat{
					SchemaVersion: "v1",
					Attributes: []*ateapi.AttributeEntry{
						{Key: "architecture", Value: "amd64"},
						{Key: "cpu_features", Value: "3f"},
					},
				},
			},
			want: &ateletpb.ActorSandboxRuntime{
				SandboxClass: "gvisor",
				Version: &ateletpb.VersionedSandboxCompat{
					SchemaVersion: "v1",
					Attributes: []*ateletpb.AttributeEntry{
						{Key: "architecture", Value: "amd64"},
						{Key: "cpu_features", Value: "3f"},
					},
				},
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if diff := cmp.Diff(tc.want, toAteletSandboxRuntime(tc.in), protocmp.Transform()); diff != "" {
				t.Errorf("toAteletSandboxRuntime mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

// TestAssignWorkerAttempt_WorkerWithoutNodeRejectsVolumes verifies a worker
// with no node name is not claimed: the attempt fails with FailedPrecondition
// before the bind, leaving no worker claim and no actor write.
func TestAssignWorkerAttempt_WorkerWithoutNodeRejectsVolumes(t *testing.T) {
	tests := []struct {
		name    string
		mounted []string
	}{
		{name: "mounted volume", mounted: []string{"vol"}},
		{name: "unmounted volume", mounted: nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			persistence := newTestPersistence(t)
			actorRef := resources.ActorRef{Atespace: "team-a", Name: "id1"}
			actor, wc := seedVolumeAssignFixture(t, ctx, persistence, "",
				mockVolume("vol", "storage-vol"),
			)
			plugin := &publishContextVolumePlugin{}
			w := newVolumeAssignWorkflow(persistence, wc, plugin)
			tmpl := volumeTemplate([]string{"vol"}, tt.mounted...)

			_, _, _, err := w.assignWorkerAttempt(ctx, actorRef, actor, tmpl, store.Precondition{})
			stored, gerr := persistence.GetActor(ctx, actorRef)
			if gerr != nil {
				t.Fatalf("GetActor: %v", gerr)
			}
			claim := firstAssignment(t, persistence, testWorkerUID("pod-1"))
			if got := apierror.Code(err); got != codes.FailedPrecondition {
				t.Fatalf("assignWorkerAttempt error = %v (code %v), want FailedPrecondition", err, got)
			}
			if want := "has no node name"; !strings.Contains(err.Error(), want) {
				t.Errorf("assignWorkerAttempt error = %q, want it to contain %q", err, want)
			}
			if claim != nil {
				t.Errorf("worker claim = %v, want none", claim)
			}
			if diff := cmp.Diff(actor, stored, protocmp.Transform()); diff != "" {
				t.Errorf("assignment wrote to the stored actor (-before +after):\n%s", diff)
			}
			if len(plugin.attachCalls) != 0 {
				t.Errorf("attach calls = %v, want none", plugin.attachCalls)
			}
		})
	}
}

// A Worker that re-registered with a different overhead since the cache saw
// it is refused under its row lock, so what the assignment records is what
// admit checked.
func TestAssignWorkerAttempt_RefusesChangedOverhead(t *testing.T) {
	cached := contendedWorker("pod-a")
	cached.Status.SandboxClasses[0].DefaultRuntime.ActorOverhead = &ateapi.RuntimeOverhead{MemoryBytes: 4 << 20}
	sched := &filledUpScheduler{workers: []*ateapi.Worker{cached}}
	w, actor, _ := newContendedWorkflow(t, sched)
	locked := proto.Clone(cached).(*ateapi.Worker)
	locked.Status.SandboxClasses[0].DefaultRuntime.ActorOverhead = &ateapi.RuntimeOverhead{MemoryBytes: 16 << 20}
	w.store.(*contentionStore).workers[locked.GetMetadata().GetName()] = locked

	tmpl := &ateapi.ActorTemplate{Resources: &ateapi.ResourceRequirements{Limits: &ateapi.Resources{MemoryBytes: 256 << 20}}}
	_, _, _, err := w.assignWorkerAttempt(context.Background(), resources.ActorRef{Atespace: "team-a", Name: "id1"}, actor, tmpl, store.Precondition{})
	if !errors.Is(err, errWorkerFilledUp) {
		t.Fatalf("assignWorkerAttempt() = %v, want %v", err, errWorkerFilledUp)
	}

	w.store.(*contentionStore).workers[locked.GetMetadata().GetName()] = cached
	if _, _, _, err := w.assignWorkerAttempt(context.Background(), resources.ActorRef{Atespace: "team-a", Name: "id1"}, actor, tmpl, store.Precondition{}); err != nil {
		t.Fatalf("assignWorkerAttempt() with an unchanged overhead = %v", err)
	}
	wantBooking := &ateapi.Resources{MemoryBytes: 256<<20 + 4<<20}
	if got := w.store.(*contentionStore).boundAssignment.GetResources(); !proto.Equal(got, wantBooking) {
		t.Errorf("assignment.Resources = %v, want %v", got, wantBooking)
	}
}

func TestAssignWorkerAttempt_RequiredCapabilities(t *testing.T) {
	amd64A := testRuntime("amd64", "bundle-a")
	amd64B := testRuntime("amd64", "bundle-b")

	setWorkerCaps := func(t *testing.T, st store.Interface, w *ateapi.Worker, caps ...string) *ateapi.Worker {
		t.Helper()
		updated, err := st.UpdateWorker(context.Background(), w.GetMetadata().GetName(), store.PreconditionFrom(w), func(toUpdate *ateapi.Worker) error {
			if len(caps) == 0 {
				toUpdate.Status.SandboxClasses[0].DeclaredCapabilities = nil
				return nil
			}
			toUpdate.Status.SandboxClasses[0].DeclaredCapabilities = &ateapi.WorkerCapabilities{Supported: caps}
			return nil
		})
		if err != nil {
			t.Fatalf("UpdateWorker(%s): %v", w.GetMetadata().GetName(), err)
		}
		return updated
	}

	tests := []struct {
		name         string
		fidelity     ateapi.SnapshotFidelity
		snapTmplUID  string
		tmplUID      string
		workerRT     *ateapi.ActorSandboxRuntime
		workerCaps   []string
		wantAssigned bool
		wantOutcome  string
	}{
		{
			name:         "matches runtime and required capabilities",
			fidelity:     ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY,
			snapTmplUID:  "tmpl-1",
			tmplUID:      "tmpl-1",
			workerRT:     amd64A,
			workerCaps:   []string{"cap-a-v1"},
			wantAssigned: true,
			wantOutcome:  ateattr.SchedulerOutcomeAssigned,
		},
		{
			name:         "relaxes runtime while enforcing required capabilities",
			fidelity:     ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY,
			snapTmplUID:  "tmpl-1",
			tmplUID:      "tmpl-1",
			workerRT:     amd64B,
			workerCaps:   []string{"cap-a-v1"},
			wantAssigned: true,
			wantOutcome:  ateattr.SchedulerOutcomeAssigned,
		},
		{
			name:         "rejects worker lacking required capabilities",
			fidelity:     ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY,
			snapTmplUID:  "tmpl-1",
			tmplUID:      "tmpl-1",
			workerRT:     amd64B,
			workerCaps:   nil,
			wantAssigned: false,
			wantOutcome:  ateattr.SchedulerOutcomeNoCapacity,
		},
		{
			name:         "volumes restore enforces required capabilities",
			fidelity:     ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_VOLUMES,
			snapTmplUID:  "tmpl-1",
			tmplUID:      "tmpl-1",
			workerRT:     amd64A,
			workerCaps:   nil,
			wantAssigned: false,
			wantOutcome:  ateattr.SchedulerOutcomeNoCapacity,
		},
		{
			name:         "rootfs restore enforces required capabilities",
			fidelity:     ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS,
			snapTmplUID:  "tmpl-1",
			tmplUID:      "tmpl-1",
			workerRT:     amd64A,
			workerCaps:   nil,
			wantAssigned: false,
			wantOutcome:  ateattr.SchedulerOutcomeNoCapacity,
		},
		{
			name:         "template replacement enforces required capabilities",
			fidelity:     ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY,
			snapTmplUID:  "tmpl-old",
			tmplUID:      "tmpl-new",
			workerRT:     amd64A,
			workerCaps:   nil,
			wantAssigned: false,
			wantOutcome:  ateattr.SchedulerOutcomeNoCapacity,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			st := newTestPersistence(t)
			actorRef := resources.ActorRef{Atespace: "team-a", Name: "id1"}
			wkr := seedRuntimeWorker(t, ctx, st, "pod-1", "node-1", tt.workerRT)
			wkr = setWorkerCaps(t, st, wkr, tt.workerCaps...)

			snap := newDurableSnapshot(
				1,
				ateapi.SnapshotOwner_SNAPSHOT_OWNER_ACTOR,
				tt.fidelity,
				tt.snapTmplUID,
				"snap-1",
				"gs://bucket/atespaces/team-a/actors/actor-1/snapshots/snap-1",
				ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED,
			)
			snap.SandboxRuntime = amd64A
			snap.Capabilities = &ateapi.SnapshotCapabilities{Required: []string{"cap-a-v1"}}
			actor := seedActorWithSnapshot(t, ctx, st, ateapi.ActorState_ACTOR_STATE_SUSPENDED, "", snap)
			tmpl := &ateapi.ActorTemplate{Metadata: &ateapi.ResourceMetadata{Atespace: "team-a", Name: "tmpl", Uid: tt.tmplUID}}

			instruments, reader := newAssignmentReader(t)
			wf := &ActorWorkflow{
				gates:       testGates,
				store:       st,
				scheduler:   scheduling.New(staticFleet{wkr}),
				instruments: instruments,
			}

			_, assigned, _, err := wf.assignWorkerAttempt(ctx, actorRef, actor, tmpl, store.Precondition{})
			_, outcomes := assignmentObservations(t, reader)
			if !slices.Equal(outcomes, []string{tt.wantOutcome}) {
				t.Errorf("outcomes = %v, want [%s]", outcomes, tt.wantOutcome)
			}
			if tt.wantAssigned {
				if err != nil {
					t.Fatalf("assignWorkerAttempt() = %v, want success", err)
				}
				if assigned.GetWorkerPod() != "pod-1" {
					t.Errorf("assigned pod = %q, want pod-1", assigned.GetWorkerPod())
				}
				return
			}
			if got := apierror.Code(err); got != codes.ResourceExhausted {
				t.Fatalf("assignWorkerAttempt() = %v (code %v), want ResourceExhausted", err, got)
			}
		})
	}

	t.Run("window 1 admit rejects worker that lost required capability before bind", func(t *testing.T) {
		cached := contendedWorker("pod-a")
		cached.Status.SandboxClasses[0].DeclaredCapabilities = &ateapi.WorkerCapabilities{Supported: []string{"cap-a-v1"}}
		locked := proto.CloneOf(cached)
		locked.Status.SandboxClasses[0].DeclaredCapabilities = nil

		realSched := scheduling.New(staticFleet{cached})
		st := &contentionStore{
			workers: map[string]*ateapi.Worker{locked.GetMetadata().GetName(): locked},
		}
		snap := durableMemorySnapshot(t, testSandboxRuntime())
		snap.Capabilities = &ateapi.SnapshotCapabilities{Required: []string{"cap-a-v1"}}
		actor := &ateapi.Actor{
			Metadata: &ateapi.ResourceMetadata{Atespace: "team-a", Name: "id1", Uid: "uid-1", Version: 1},
			Status: &ateapi.ActorStatus{
				State:                  ateapi.ActorState_ACTOR_STATE_SUSPENDED,
				LastAssignedGeneration: 1,
				Snapshots:              []*ateapi.Snapshot{snap},
			},
		}
		st.actor = actor
		wf := &ActorWorkflow{gates: testGates, store: st, scheduler: realSched}

		_, _, _, err := wf.assignWorkerAttempt(context.Background(), resources.ActorRef{Atespace: "team-a", Name: "id1"}, actor, &ateapi.ActorTemplate{}, store.Precondition{})
		if !errors.Is(err, errWorkerFilledUp) {
			t.Fatalf("assignWorkerAttempt() = %v, want %v", err, errWorkerFilledUp)
		}
	})
}

type staticFleet []*ateapi.Worker

func (f staticFleet) Workers() ([]*ateapi.Worker, error) { return f, nil }
