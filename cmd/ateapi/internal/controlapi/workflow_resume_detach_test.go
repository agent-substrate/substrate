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
	"cmp"
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/scheduling"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/cmd/ateapi/internal/store/storetest"
	"go.ate.dev/substrate/cmd/ateapi/internal/workercache"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/ateattr"
	ateletstatus "go.ate.dev/substrate/internal/atelet"
	"go.ate.dev/substrate/internal/installdefaults"
	"go.ate.dev/substrate/internal/proto/ateletpb"
	"go.ate.dev/substrate/internal/resources"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
)

// newDetachTestWorkflow schedules over the workers already in st and dials the
// capturing atelet on node-1.
func newDetachTestWorkflow(t *testing.T, ctx context.Context, st store.Interface) (*ActorWorkflow, *capturingAtelet) {
	t.Helper()
	w, atelet := newWireCaptureWorkflow(t, st)
	cacheCtx, cancel := context.WithCancel(ctx)
	t.Cleanup(cancel)
	wc := workercache.New(st, time.Minute)
	if err := wc.Start(cacheCtx); err != nil {
		t.Fatalf("workercache.Start: %v", err)
	}
	w.workerCache = wc
	w.scheduler = scheduling.New(wc)
	return w, atelet
}

// fillWorker binds another actor to worker, using up its one place.
func fillWorker(t *testing.T, st store.Interface, worker *ateapi.Worker) {
	t.Helper()
	seedAssignment(t, st, worker.GetMetadata().GetName(), &ateapi.ActorAssignment{
		Actor:    &ateapi.ObjectRef{Atespace: "team-a", Name: "other"},
		ActorUid: "other-uid",
	})
}

// detachedState is atelet's state after detaching snap.
func detachedState(snap *ateapi.Snapshot) *ateletpb.ActorSnapshotState {
	return &ateletpb.ActorSnapshotState{LatestDurable: &ateletpb.SnapshotReport{Snapshot: &ateletpb.Snapshot{
		SnapshotUuid: snap.GetUuid(),
		Generation:   snap.GetGeneration(),
		Fidelity:     fidelityToAtelet(snap.GetFidelity()),
		Object:       &ateletpb.ObjectStorage{SnapshotUri: snap.GetDurableSnapshot().GetObject().GetSnapshotUri()},
	}}}
}

// TestDetachFromNode runs the step for a pinned actor.
func TestDetachFromNode(t *testing.T) {
	actorRef := resources.ActorRef{Atespace: "team-a", Name: "id1"}
	suspended := ateapi.ActorState_ACTOR_STATE_SUSPENDED
	const uuid = "pause-snap-1"

	tests := []struct {
		name string
		// node is the actor's node. Only node-1 has an atelet.
		node string
		// completed records the snapshot's upload COMPLETED.
		completed bool
		cancel    bool
		noIPs     bool
		// nodeGone deletes node's Node object. nodeLookupErr fails every
		// Node read, and cancelOnNodeLookup cancels the step during one.
		// completeOnNodeLookup records the upload COMPLETED during one.
		nodeGone             bool
		nodeLookupErr        error
		cancelOnNodeLookup   bool
		completeOnNodeLookup bool
		// before updates the actor before the step runs, and during while
		// atelet detaches it. The step gets the actor as before left it,
		// or as seeded when stale is set.
		before, during func(*ateapi.Actor)
		// detachState builds DetachActor's reply from the snapshot.
		detachState func(*ateapi.Snapshot) *ateletpb.ActorSnapshotState
		detachErr   error
		// stale passes the step the actor as seeded, before before changed it.
		stale bool
		// wantConflict expects store.ErrVersionConflict and the stored actor.
		wantConflict bool
		wantDetached bool
		// wantReleased expects the node released with the snapshot unchanged.
		wantReleased bool
		wantCode     codes.Code
		// wantErrText is text the error must contain.
		wantErrText string
		wantCall    bool
	}{{
		name:         "another node has room: detaches",
		node:         "node-1",
		detachState:  detachedState,
		wantDetached: true,
		wantCall:     true,
	}, {
		name:         "actor changed since it was scheduled: version conflict, without detaching",
		node:         "node-1",
		before:       func(*ateapi.Actor) {},
		stale:        true,
		detachState:  detachedState,
		wantConflict: true,
	}, {
		name:        "actor updated while atelet detaches: Aborted, record unchanged",
		node:        "node-1",
		during:      func(*ateapi.Actor) {},
		detachState: detachedState,
		wantCode:    codes.Aborted,
		wantCall:    true,
	}, {
		name:         "atelet holds no entry, upload COMPLETED: detaches",
		node:         "node-1",
		completed:    true,
		detachState:  func(*ateapi.Snapshot) *ateletpb.ActorSnapshotState { return &ateletpb.ActorSnapshotState{} },
		wantDetached: true,
		wantCall:     true,
	}, {
		name:        "atelet holds no entry, upload PENDING: FailedPrecondition, record unchanged",
		node:        "node-1",
		detachState: func(*ateapi.Snapshot) *ateletpb.ActorSnapshotState { return &ateletpb.ActorSnapshotState{} },
		wantCode:    codes.FailedPrecondition,
		wantCall:    true,
	}, {
		name:         "no atelet on the node, upload completed: detaches",
		node:         "node-3",
		completed:    true,
		wantDetached: true,
	}, {
		name:         "atelet unreachable, upload completed: detaches",
		node:         "node-1",
		completed:    true,
		detachErr:    apierror.Unavailable("connection refused"),
		wantDetached: true,
		wantCall:     true,
	}, {
		name:         "atelet deadline exceeded, upload completed: detaches",
		node:         "node-1",
		completed:    true,
		detachErr:    context.DeadlineExceeded,
		wantDetached: true,
		wantCall:     true,
	}, {
		name:      "actor updated while unreachable: Aborted, record unchanged",
		node:      "node-1",
		completed: true,
		during:    func(*ateapi.Actor) {},
		detachErr: apierror.Unavailable("connection refused"),
		wantCode:  codes.Aborted,
		wantCall:  true,
	}, {
		name:      "workflow canceled during detach: actor stays on its node",
		node:      "node-1",
		completed: true,
		cancel:    true,
		detachErr: apierror.Unavailable("connection refused"),
		wantCode:  codes.Canceled,
	}, {
		name:      "atelet missing IP: actor stays on its node",
		node:      "node-1",
		completed: true,
		noIPs:     true,
		wantCode:  codes.Unavailable,
	}, {
		name:     "no atelet on the node: Unavailable, actor stays on its node",
		node:     "node-3",
		wantCode: codes.Unavailable,
	}, {
		name:         "node gone, upload completed: detaches",
		node:         "node-3",
		completed:    true,
		nodeGone:     true,
		wantDetached: true,
	}, {
		name:         "node gone, upload PENDING: releases the node, keeps the snapshot",
		node:         "node-3",
		nodeGone:     true,
		wantReleased: true,
	}, {
		name:                 "node gone, upload completes during the node lookup: detaches",
		node:                 "node-3",
		nodeGone:             true,
		completeOnNodeLookup: true,
		wantDetached:         true,
	}, {
		// A SUSPENDED actor never carries a crash record, so this state is
		// synthetic. It checks that resume crashes only when the latest
		// snapshot is not durable.
		name:      "node gone, crash recorded, upload completed: Unavailable, actor stays on its node",
		node:      "node-3",
		completed: true,
		nodeGone:  true,
		before: func(a *ateapi.Actor) {
			a.Status.Crash = &ateapi.ActorCrash{Message: "restore failed"}
		},
		wantCode: codes.Unavailable,
	}, {
		name:          "node lookup fails: Unavailable, actor stays on its node",
		node:          "node-3",
		nodeGone:      true,
		nodeLookupErr: errors.New("connection refused"),
		wantCode:      codes.Unavailable,
		wantErrText:   "while checking the node",
	}, {
		name:               "workflow canceled during the node lookup: actor stays on its node",
		node:               "node-3",
		nodeGone:           true,
		cancelOnNodeLookup: true,
		wantCode:           codes.Canceled,
	}, {
		name:      "atelet refuses: Aborted, actor stays on its node",
		node:      "node-1",
		detachErr: apierror.Aborted("actor is in use on this node"),
		wantCode:  codes.Aborted,
		wantCall:  true,
	}, {
		name:      "atelet unreachable: Unavailable, actor stays on its node",
		node:      "node-1",
		detachErr: apierror.Unavailable("connection refused"),
		wantCode:  codes.Unavailable,
		wantCall:  true,
	}, {
		name: "atelet keeps a local copy: Internal, actor stays on its node",
		node: "node-1",
		detachState: func(snap *ateapi.Snapshot) *ateletpb.ActorSnapshotState {
			st := detachedState(snap)
			st.LatestLocal = st.GetLatestDurable()
			return st
		},
		wantCode: codes.Internal,
		wantCall: true,
	}, {
		name: "returned state conflicts with the record: Internal, actor stays on its node",
		node: "node-1",
		detachState: func(snap *ateapi.Snapshot) *ateletpb.ActorSnapshotState {
			st := detachedState(snap)
			st.LatestDurable.Snapshot.Object.SnapshotUri = someActorSnapshotURI(t, testStorageLocation, "team-a", "other")
			return st
		},
		wantCode: codes.Internal,
		wantCall: true,
	}}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			t.Cleanup(cancel)
			st := newTestPersistence(t)
			snap := newPausedSnapshot(t, 1, ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY, "", uuid, tt.node)
			if tt.completed {
				snap.DurableSnapshot.State = ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED
			}
			actor := seedActorWithSnapshot(t, ctx, st, suspended, tt.node, snap)
			w, atelet := newDetachTestWorkflow(t, ctx, st)
			if tt.noIPs {
				w.dialer = NewAteletDialer(newTestAteletIndexer(t, &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{Namespace: installdefaults.SystemNamespace, Name: "atelet-1", UID: "atelet-uid"},
					Spec:       corev1.PodSpec{NodeName: tt.node},
				}), installdefaults.SystemNamespace, "", "")
			}
			nodes := []string{"node-1", "node-2"}
			if !tt.nodeGone {
				nodes = append(nodes, tt.node)
			}
			getNode := nodeGetter(tt.nodeLookupErr, nodes...)
			if tt.cancelOnNodeLookup {
				getNode = func(ctx context.Context, _ string) error {
					cancel()
					return ctx.Err()
				}
			}
			if tt.completeOnNodeLookup {
				lookup := getNode
				getNode = func(ctx context.Context, name string) error {
					cur, err := st.GetActor(ctx, actorRef)
					if err != nil {
						t.Errorf("GetActor: %v", err)
					} else if _, err := st.UpdateActor(ctx, actorRef, store.PreconditionFrom(cur), func(a *ateapi.Actor) error {
						a.Status.Snapshots[0].DurableSnapshot.State = ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED
						return nil
					}); err != nil {
						t.Errorf("UpdateActor: %v", err)
					}
					return lookup(ctx, name)
				}
			}
			WithNodeGetter(getNode)(w.dialer)
			if tt.detachState != nil {
				atelet.detachState = tt.detachState(snap)
			}
			atelet.detachErr = tt.detachErr
			// update writes mutate to the stored actor, moving its version on.
			update := func(mutate func(*ateapi.Actor)) {
				t.Helper()
				cur, err := st.GetActor(ctx, actorRef)
				if err != nil {
					t.Fatalf("GetActor: %v", err)
				}
				if _, err := st.UpdateActor(ctx, actorRef, store.PreconditionFrom(cur), func(toUpdate *ateapi.Actor) error {
					mutate(toUpdate)
					return nil
				}); err != nil {
					t.Fatalf("UpdateActor: %v", err)
				}
			}
			if tt.before != nil {
				update(tt.before)
			}
			if tt.during != nil {
				atelet.onDetach = func() { update(tt.during) }
			}
			if tt.cancel {
				atelet.onDetach = cancel
			}
			// The record unchanged by a failed step is the one as last written.
			want, err := st.GetActor(ctx, actorRef)
			if err != nil {
				t.Fatalf("GetActor: %v", err)
			}

			scheduled := want
			if tt.stale {
				scheduled = actor
			}
			stored, err := w.detachFromNode(ctx, actorRef, scheduled, store.Precondition{})
			if tt.wantConflict {
				if !errors.Is(err, store.ErrVersionConflict) {
					t.Fatalf("detachFromNode() = %v, want a version conflict", err)
				}
				if !proto.Equal(stored, want) {
					t.Errorf("returned actor = %v, want the stored %v", stored, want)
				}
			} else if got := apierror.Code(err); got != tt.wantCode {
				t.Fatalf("detachFromNode() = %v, want code %v", err, tt.wantCode)
			}
			if tt.wantErrText != "" && !strings.Contains(err.Error(), tt.wantErrText) {
				t.Fatalf("detachFromNode() = %v, want it to contain %q", err, tt.wantErrText)
			}
			req := atelet.detachRequest()
			if !tt.cancel && (req != nil) != tt.wantCall {
				t.Fatalf("DetachActor request = %v, want a call: %v", req, tt.wantCall)
			}
			if req != nil {
				want := &ateletpb.DetachActorRequest{Atespace: "team-a", ActorName: "id1", ActorUid: actor.GetMetadata().GetUid()}
				if !proto.Equal(req, want) {
					t.Errorf("DetachActor request = %v, want %v", req, want)
				}
			}

			after, err := st.GetActor(context.Background(), actorRef)
			if err != nil {
				t.Fatalf("GetActor: %v", err)
			}
			if tt.wantReleased {
				// Only assigned_node changes. The PENDING snapshot keeps its
				// locality, so the resume restores it from its upload.
				released := proto.CloneOf(want.GetStatus())
				released.AssignedNode = ""
				if !proto.Equal(after.GetStatus(), released) {
					t.Errorf("status = %v, want %v", after.GetStatus(), released)
				}
				if !proto.Equal(stored, after) {
					t.Errorf("returned actor = %v, want the stored %v", stored, after)
				}
				return
			}
			if !tt.wantDetached {
				if !proto.Equal(after.GetStatus(), want.GetStatus()) {
					t.Errorf("status = %v, want unchanged %v", after.GetStatus(), want.GetStatus())
				}
				return
			}
			if !proto.Equal(stored, after) {
				t.Errorf("returned actor = %v, want the stored %v", stored, after)
			}
			if got := after.GetStatus().GetAssignedNode(); got != "" {
				t.Errorf("AssignedNode = %q, want none", got)
			}
			got := after.GetStatus().GetSnapshots()
			if len(got) != 1 || got[0].GetLocality() != "" ||
				got[0].GetDurableSnapshot().GetState() != ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED {
				t.Errorf("snapshots = %v, want %s durable only and COMPLETED", got, uuid)
			}
		})
	}
}

// TestResumeActor_DetachesFromFullNode resumes an actor pinned to node-1 with
// room on node-2: it moves to node-2 only when node-1 is full. Each resume
// writes one scheduler record, unless the detach fails.
func TestResumeActor_DetachesFromFullNode(t *testing.T) {
	tests := []struct {
		name      string
		node1     bool
		node2Full bool
		// setupWorkers adds workers after the ones on node-1 and node-2 are
		// stored, before the worker cache starts.
		setupWorkers func(t *testing.T, ctx context.Context, st store.Interface, workers map[string]*ateapi.Worker)
		// onDetach runs while atelet detaches, off the test goroutine.
		onDetach func(t *testing.T, ctx context.Context, st store.Interface, w *ActorWorkflow, workers map[string]*ateapi.Worker)
		// afterFirstSchedule runs once the first Schedule call returns, before
		// the detach.
		afterFirstSchedule func(t *testing.T, ctx context.Context, st store.Interface, w *ActorWorkflow, workers map[string]*ateapi.Worker, actorRef resources.ActorRef)
		// limits are the template's limits. The workers report no CPU or
		// memory, so any limit makes the actor larger than every worker.
		limits *ateapi.Resources
		// detachErr is the error atelet returns from DetachActor.
		detachErr error
		wantCode  codes.Code
		wantNode  string
		// wantWorker is the key in workers of the worker that restores, when
		// it is not wantNode.
		wantWorker string
		// wantFidelity is the fidelity of the restore, when it is not MEMORY.
		wantFidelity ateletpb.SnapshotFidelity
		wantOutcomes []string
	}{
		{
			name:         "node-1 full: detaches and resumes on node-2",
			wantNode:     "node-2",
			wantOutcomes: []string{ateattr.SchedulerOutcomeAssigned},
		},
		{
			name:         "node-1 has room: resumes there from the local copy",
			node1:        true,
			wantNode:     "node-1",
			wantOutcomes: []string{ateattr.SchedulerOutcomeAssigned},
		},
		{
			name:         "both nodes full: ResourceExhausted without detaching",
			node2Full:    true,
			wantCode:     codes.ResourceExhausted,
			wantOutcomes: []string{ateattr.SchedulerOutcomeNoCapacity},
		},
		{
			name:         "no worker fits the actor: FailedPrecondition without detaching",
			limits:       resources.CPUMemory(1000, 0),
			wantCode:     codes.FailedPrecondition,
			wantOutcomes: []string{ateattr.SchedulerOutcomeError + "/" + codes.FailedPrecondition.String()},
		},
		{
			name:      "node-1 has room only at ROOTFS: detaches and resumes there from the upload",
			node2Full: true,
			setupWorkers: func(t *testing.T, ctx context.Context, st store.Interface, workers map[string]*ateapi.Worker) {
				workers["node-1-rootfs"] = seedRuntimeWorker(t, ctx, st, "pod-1-rootfs", "node-1", testRuntime("arm64", ""))
			},
			wantNode:     "node-1",
			wantWorker:   "node-1-rootfs",
			wantFidelity: ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS,
			wantOutcomes: []string{ateattr.SchedulerOutcomeAssigned},
		},
		{
			name: "node-2 fills during the detach: retries unpinned and resumes on node-3",
			onDetach: func(t *testing.T, ctx context.Context, st store.Interface, w *ActorWorkflow, workers map[string]*ateapi.Worker) {
				// Add pod-3 before filling node-2, and wait for the cache to see
				// both, so the retry never sees node-2 full before pod-3 is cached.
				w3, err := st.CreateWorker(ctx, newRuntimeWorker("pod-3", "node-3", testSandboxRuntime()))
				if err != nil {
					t.Errorf("CreateWorker(pod-3): %v", err)
					return
				}
				workers["node-3"] = w3
				node2 := workers["node-2"]
				node2Name := node2.GetMetadata().GetName()
				if _, err := st.UpdateWorker(ctx, node2Name, store.PreconditionFrom(node2), func(toUpdate *ateapi.Worker) error {
					toUpdate.Status.Allocated = &ateapi.WorkerResources{Actors: 1}
					return nil
				}); err != nil {
					t.Errorf("UpdateWorker(pod-2): %v", err)
					return
				}
				if err := wait.PollUntilContextTimeout(ctx, time.Millisecond, 5*time.Second, true, func(context.Context) (bool, error) {
					cached, err := w.workerCache.Workers()
					if err != nil {
						return false, err
					}
					sawNode3 := false
					sawNode2Full := false
					for _, cw := range cached {
						switch cw.GetMetadata().GetName() {
						case w3.GetMetadata().GetName():
							sawNode3 = true
						case node2Name:
							sawNode2Full = cw.GetStatus().GetAllocated().GetActors() >= 1
						}
					}
					return sawNode3 && sawNode2Full, nil
				}); err != nil {
					t.Errorf("waiting for worker cache update: %v", err)
				}
			},
			wantNode:     "node-3",
			wantOutcomes: []string{ateattr.SchedulerOutcomeAssigned},
		},
		{
			name: "actor changes before the detach: schedules again under the new actor",
			setupWorkers: func(t *testing.T, ctx context.Context, st store.Interface, workers map[string]*ateapi.Worker) {
				node3 := newRuntimeWorker("pod-3", "node-3", testSandboxRuntime())
				node3.Labels = map[string]string{"zone": "b"}
				w3, err := st.CreateWorker(ctx, node3)
				if err != nil {
					t.Fatalf("CreateWorker(pod-3): %v", err)
				}
				workers["node-3"] = w3
			},
			afterFirstSchedule: func(t *testing.T, ctx context.Context, st store.Interface, _ *ActorWorkflow, _ map[string]*ateapi.Worker, actorRef resources.ActorRef) {
				actor, err := st.GetActor(ctx, actorRef)
				if err != nil {
					t.Fatalf("GetActor: %v", err)
				}
				if _, err := st.UpdateActor(ctx, actorRef, store.PreconditionFrom(actor), func(toUpdate *ateapi.Actor) error {
					toUpdate.WorkerSelector = &ateapi.Selector{MatchLabels: map[string]string{"zone": "b"}}
					return nil
				}); err != nil {
					t.Fatalf("UpdateActor: %v", err)
				}
			},
			wantNode:     "node-3",
			wantOutcomes: []string{ateattr.SchedulerOutcomeAssigned},
		},
		{
			// 1. Schedule tries node-1 first. It is full, so Schedule picks
			//    node-2 and the resume goes to detach the actor.
			// 2. Before the detach, the actor changes and pod-1b adds room
			//    on node-1.
			// 3. The detach finds the newer actor and returns a version
			//    conflict, so the resume schedules again.
			// 4. The newer actor is still pinned to node-1, so Schedule picks
			//    pod-1b and the actor resumes from its local copy.
			// The update keeps the constraints, so node-2 still admits the
			// actor. A resume that skipped step 3 would detach and bind there.
			name: "version conflict before the detach: retries scheduling",
			afterFirstSchedule: func(t *testing.T, ctx context.Context, st store.Interface, w *ActorWorkflow, workers map[string]*ateapi.Worker, actorRef resources.ActorRef) {
				actor, err := st.GetActor(ctx, actorRef)
				if err != nil {
					t.Fatalf("GetActor: %v", err)
				}
				if _, err := st.UpdateActor(ctx, actorRef, store.PreconditionFrom(actor), func(*ateapi.Actor) error { return nil }); err != nil {
					t.Fatalf("UpdateActor: %v", err)
				}
				w1b, err := st.CreateWorker(ctx, newRuntimeWorker("pod-1b", "node-1", testSandboxRuntime()))
				if err != nil {
					t.Fatalf("CreateWorker(pod-1b): %v", err)
				}
				workers["node-1b"] = w1b
				if err := wait.PollUntilContextTimeout(ctx, time.Millisecond, 5*time.Second, true, func(context.Context) (bool, error) {
					cached, err := w.workerCache.Workers()
					if err != nil {
						return false, err
					}
					return slices.ContainsFunc(cached, func(cw *ateapi.Worker) bool {
						return cw.GetMetadata().GetName() == w1b.GetMetadata().GetName()
					}), nil
				}); err != nil {
					t.Fatalf("waiting for worker cache update: %v", err)
				}
			},
			wantNode:     "node-1",
			wantWorker:   "node-1b",
			wantOutcomes: []string{ateattr.SchedulerOutcomeAssigned},
		},
		{
			name:      "atelet unreachable: Unavailable after scheduling, no record",
			detachErr: apierror.Unavailable("connection refused"),
			wantCode:  codes.Unavailable,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			st := newTestPersistence(t)
			actorRef := resources.ActorRef{Atespace: "team-a", Name: "id1"}

			storetest.MustCreateAtespace(t, ctx, st, "ns")
			if _, err := st.CreateActorTemplate(ctx, &ateapi.ActorTemplate{
				Metadata:       &ateapi.ResourceMetadata{Atespace: "ns", Name: "tmpl1"},
				SnapshotConfig: &ateapi.SnapshotConfig{StorageLocation: testStorageLocation},
				Resources:      &ateapi.ResourceRequirements{Limits: tt.limits},
			}); err != nil {
				t.Fatalf("create template: %v", err)
			}
			workers := map[string]*ateapi.Worker{
				"node-1": seedRuntimeWorker(t, ctx, st, "pod-1", "node-1", testSandboxRuntime()),
				"node-2": seedRuntimeWorker(t, ctx, st, "pod-2", "node-2", testSandboxRuntime()),
			}
			if !tt.node1 {
				fillWorker(t, st, workers["node-1"])
			}
			if tt.node2Full {
				seedAssignment(t, st, workers["node-2"].GetMetadata().GetName(), &ateapi.ActorAssignment{
					Actor:    &ateapi.ObjectRef{Atespace: "team-a", Name: "other-2"},
					ActorUid: "other-2-uid",
				})
			}
			if tt.setupWorkers != nil {
				tt.setupWorkers(t, ctx, st, workers)
			}
			snap := newPausedSnapshot(t, 1, ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY, "", "pause-snap-1", "node-1")
			snap.SandboxRuntime = testSandboxRuntime()
			seedWorkflowActor(t, ctx, st, actorRef, "ns", "tmpl1", ateapi.ActorState_ACTOR_STATE_SUSPENDED, func(a *ateapi.Actor) {
				a.Status.AssignedNode = "node-1"
				a.Status.LastAssignedGeneration = 1
				a.Status.Snapshots = []*ateapi.Snapshot{proto.CloneOf(snap)}
			})
			w, atelet := newDetachTestWorkflow(t, ctx, st)
			instruments, reader := newAssignmentReader(t)
			w.instruments = instruments
			addAteletOnNode(t, w, "node-2")
			addAteletOnNode(t, w, "node-3")
			atelet.detachState = detachedState(snap)
			atelet.detachErr = tt.detachErr
			if tt.onDetach != nil {
				atelet.onDetach = func() { tt.onDetach(t, ctx, st, w, workers) }
			}
			if tt.afterFirstSchedule != nil {
				w.scheduler = &afterFirstScheduleScheduler{Scheduler: w.scheduler, after: func() {
					tt.afterFirstSchedule(t, ctx, st, w, workers, actorRef)
				}}
			}

			got, resumed, err := w.ResumeActor(ctx, actorRef, store.Precondition{})
			if code := apierror.Code(err); code != tt.wantCode {
				t.Fatalf("ResumeActor() = %v, want code %v", err, tt.wantCode)
			}
			_, outcomes := assignmentObservations(t, reader)
			if !slices.Equal(outcomes, tt.wantOutcomes) {
				t.Errorf("recorded outcomes = %v, want %v", outcomes, tt.wantOutcomes)
			}
			if tt.wantCode != codes.OK {
				detached := atelet.detachRequest() != nil
				if wantDetach := tt.detachErr != nil; detached != wantDetach {
					t.Errorf("DetachActor called = %v, want %v", detached, wantDetach)
				}
				return
			}
			if !resumed || got.GetStatus().GetState() != ateapi.ActorState_ACTOR_STATE_RUNNING {
				t.Fatalf("ResumeActor = (state %v, resumed %v), want RUNNING and resumed", got.GetStatus().GetState(), resumed)
			}
			wantWorker := cmp.Or(tt.wantWorker, tt.wantNode)
			// Only a worker on node-1 that restores at MEMORY keeps the
			// local copy.
			detached := atelet.detachRequest() != nil
			if wantDetach := tt.wantNode != "node-1" || tt.wantFidelity != 0; detached != wantDetach {
				t.Errorf("DetachActor called = %v, want %v", detached, wantDetach)
			}
			if node := got.GetStatus().GetAssignedNode(); node != tt.wantNode {
				t.Errorf("AssignedNode = %q, want %s", node, tt.wantNode)
			}
			restore, run := atelet.requests()
			if restore == nil || run != nil {
				t.Fatalf("atelet requests = (restore=%v, run=%v), want exactly one Restore", restore, run)
			}
			if got, want := restore.GetWorkerPodUid(), workers[wantWorker].GetWorkerPodUid(); got != want {
				t.Errorf("Restore worker = %q, want %s's %q", got, wantWorker, want)
			}
			want := &ateletpb.Snapshot{
				SnapshotUuid: snap.GetUuid(),
				Generation:   snap.GetGeneration(),
				Fidelity:     cmp.Or(tt.wantFidelity, ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY),
				// The actor's own snapshot, so private, whether atelet
				// downloads it or restores the local copy.
				Object: &ateletpb.ObjectStorage{
					SnapshotUri: snap.GetDurableSnapshot().GetObject().GetSnapshotUri(),
					Sharing:     ateletpb.SnapshotSharing_SNAPSHOT_SHARING_PRIVATE,
				},
			}
			if !proto.Equal(restore.GetSnapshot(), want) {
				t.Errorf("Restore snapshot = %v, want %v", restore.GetSnapshot(), want)
			}
		})
	}
}

// TestResumeActor_NodeGoneWithPendingUpload resumes a suspended actor whose
// node was deleted before atelet reported the upload of its latest snapshot.
// Resume restores that snapshot from its upload on another node. When atelet
// finds no upload, the actor crashes, a revert returns it to its older durable
// snapshot, and the next resume restores that one.
func TestResumeActor_NodeGoneWithPendingUpload(t *testing.T) {
	for _, tt := range []struct {
		name string
		// assignedNode is node-3, the deleted node, or empty when an earlier
		// resume already released it.
		assignedNode string
		// uploaded is false when atelet finds no upload to restore.
		uploaded bool
		// csiNotFound makes atelet report a missing CSI volume during restore.
		csiNotFound bool
		// otherRuntime gives the only free worker a runtime other than the
		// snapshot's, so the restore falls back to ROOTFS.
		otherRuntime bool
	}{
		{name: "uploaded: restores on another node", assignedNode: "node-3", uploaded: true},
		{name: "released by an earlier resume: restores on another node", uploaded: true},
		{name: "uploaded, only another runtime has room: restores at ROOTFS", assignedNode: "node-3", uploaded: true, otherRuntime: true},
		{name: "never uploaded: crashes, then revert and resume restore the older snapshot", assignedNode: "node-3"},
		{name: "CSI volume not found: keeps the mount error", assignedNode: "node-3", csiNotFound: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			st := newTestPersistence(t)
			actorRef := resources.ActorRef{Atespace: "team-a", Name: "id1"}

			storetest.MustCreateAtespace(t, ctx, st, "ns")
			if _, err := st.CreateActorTemplate(ctx, &ateapi.ActorTemplate{
				Metadata:       &ateapi.ResourceMetadata{Atespace: "ns", Name: "tmpl1"},
				SnapshotConfig: &ateapi.SnapshotConfig{StorageLocation: testStorageLocation},
			}); err != nil {
				t.Fatalf("create template: %v", err)
			}
			workerRuntime := testSandboxRuntime()
			wantFidelity := ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY
			if tt.otherRuntime {
				workerRuntime = testRuntime("arm64", "")
				wantFidelity = ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS
			}
			worker := seedRuntimeWorker(t, ctx, st, "pod-2", "node-2", workerRuntime)
			memory := ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY
			durable := newDurableSnapshot(1, ateapi.SnapshotOwner_SNAPSHOT_OWNER_ACTOR, memory, "", "durable-1",
				someActorSnapshotURI(t, testStorageLocation, "team-a", "durable-1"), ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED)
			pending := newPausedSnapshot(t, 2, memory, "", "pending-2", "node-3")
			if tt.otherRuntime {
				pending.SandboxRuntime = testRuntime("amd64", "")
			}
			seedWorkflowActor(t, ctx, st, actorRef, "ns", "tmpl1", ateapi.ActorState_ACTOR_STATE_SUSPENDED, func(a *ateapi.Actor) {
				a.Status.AssignedNode = tt.assignedNode
				a.Status.LastAssignedGeneration = 2
				a.Status.Snapshots = []*ateapi.Snapshot{proto.CloneOf(durable), proto.CloneOf(pending)}
			})
			w, atelet := newDetachTestWorkflow(t, ctx, st)
			addAteletOnNode(t, w, "node-2")
			WithNodeGetter(nodeGetter(nil, "node-1", "node-2"))(w.dialer)
			if tt.csiNotFound {
				st := status.New(codes.NotFound, "CSI NodePublishVolume failed")
				ateletClientErr := st.Err()
				atelet.restoreErr = apierror.PreserveStatus(st, ateletClientErr)
			} else if !tt.uploaded {
				atelet.restoreErr = ateletstatus.SnapshotMissing(errors.New("snapshot has no usable local copy and no uploaded copy"))
			}

			got, resumed, err := w.ResumeActor(ctx, actorRef, store.Precondition{})
			restore, _ := atelet.requests()
			if restore.GetWorkerPodUid() != worker.GetWorkerPodUid() || restore.GetSnapshot().GetSnapshotUuid() != pending.GetUuid() {
				t.Fatalf("Restore = (worker %q, snapshot %q), want (%q, %q)", restore.GetWorkerPodUid(), restore.GetSnapshot().GetSnapshotUuid(), worker.GetWorkerPodUid(), pending.GetUuid())
			}
			if got := restore.GetSnapshot().GetFidelity(); got != wantFidelity {
				t.Errorf("Restore fidelity = %v, want %v", got, wantFidelity)
			}

			if tt.uploaded {
				if err != nil {
					t.Fatalf("ResumeActor: %v", err)
				}
				s := got.GetStatus()
				if !resumed || s.GetState() != ateapi.ActorState_ACTOR_STATE_RUNNING || s.GetAssignedNode() != "node-2" {
					t.Fatalf("ResumeActor = (state %v, node %q, resumed %v), want RUNNING on node-2", s.GetState(), s.GetAssignedNode(), resumed)
				}
				// The restore proved the upload complete.
				snap := findSnapshotByGeneration(s.GetSnapshots(), 2)
				if snap.GetDurableSnapshot().GetState() != ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED || snap.GetLocality() != "" {
					t.Errorf("generation 2 = %v, want COMPLETED with no locality", snap)
				}
				return
			}

			if tt.csiNotFound {
				if apierror.Code(err) != codes.Internal || !strings.Contains(err.Error(), "CSI NodePublishVolume failed") {
					t.Fatalf("ResumeActor = %v, want the CSI mount error reported as Internal", err)
				}
				return
			}
			if apierror.Code(err) != codes.FailedPrecondition {
				t.Fatalf("ResumeActor = %v, want FailedPrecondition", err)
			}
			crashed, err := st.GetActor(ctx, actorRef)
			if err != nil {
				t.Fatalf("GetActor: %v", err)
			}
			s := crashed.GetStatus()
			if s.GetState() != ateapi.ActorState_ACTOR_STATE_CRASHED || !strings.Contains(s.GetCrash().GetMessage(), crashMessageLocalSnapshotNodeGone) {
				t.Fatalf("after resume: state %v, crash %v, want CRASHED with %q", s.GetState(), s.GetCrash(), crashMessageLocalSnapshotNodeGone)
			}
			// Both snapshots stay, so a revert can delete the partial upload
			// and return to generation 1.
			if snaps := s.GetSnapshots(); len(snaps) != 2 || !proto.Equal(snaps[0], durable) || !proto.Equal(snaps[1], pending) {
				t.Errorf("snapshots = %v, want %v and %v unchanged", snaps, durable, pending)
			}

			// The crash leaves the actor on node-2, so revert terminates it
			// there.
			reverted, err := w.RevertActor(ctx, actorRef, store.Precondition{})
			if err != nil {
				t.Fatalf("RevertActor: %v", err)
			}
			if s := reverted.GetStatus(); s.GetState() != ateapi.ActorState_ACTOR_STATE_SUSPENDED || s.GetAssignedNode() != "" {
				t.Fatalf("after revert: state %v, assigned node %q, want SUSPENDED with no node", s.GetState(), s.GetAssignedNode())
			}
			atelet.mu.Lock()
			atelet.restoreErr = nil
			atelet.mu.Unlock()
			if _, _, err := w.ResumeActor(ctx, actorRef, store.Precondition{}); err != nil {
				t.Fatalf("second ResumeActor: %v", err)
			}
			if restore, _ := atelet.requests(); restore.GetSnapshot().GetSnapshotUuid() != durable.GetUuid() {
				t.Errorf("second Restore snapshot = %q, want %q", restore.GetSnapshot().GetSnapshotUuid(), durable.GetUuid())
			}
		})
	}
}

// addAteletOnNode routes node's atelet to the same capturing fake as node-1's.
func addAteletOnNode(t *testing.T, w *ActorWorkflow, node string) {
	t.Helper()
	uid := types.UID("atelet-uid-" + node)
	if err := w.dialer.ateletIndexer.Add(&corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: installdefaults.SystemNamespace, Name: "atelet-" + node, UID: uid},
		Spec:       corev1.PodSpec{NodeName: node},
		Status:     corev1.PodStatus{PodIPs: []corev1.PodIP{{IP: "10.0.0.2"}}},
	}); err != nil {
		t.Fatalf("adding atelet pod on %s: %v", node, err)
	}
}

// Under the caller's version guard, an actor written since the resume read it
// aborts the detach before atelet is asked.
func TestDetachFromNode_VersionGuardAbortsOnNewerActor(t *testing.T) {
	ctx := context.Background()
	st := newTestPersistence(t)
	actorRef := resources.ActorRef{Atespace: "team-a", Name: "id1"}
	snap := newPausedSnapshot(t, 1, ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY, "", "pause-snap-1", "node-1")
	actor := seedActorWithSnapshot(t, ctx, st, ateapi.ActorState_ACTOR_STATE_SUSPENDED, "node-1", snap)
	w, atelet := newDetachTestWorkflow(t, ctx, st)
	atelet.detachState = detachedState(snap)

	if _, err := st.UpdateActor(ctx, actorRef, store.PreconditionFrom(actor), func(*ateapi.Actor) error { return nil }); err != nil {
		t.Fatalf("UpdateActor: %v", err)
	}
	guard := store.Precondition{Version: actor.GetMetadata().GetVersion()}
	if _, err := w.detachFromNode(ctx, actorRef, actor, guard); apierror.Code(err) != codes.Aborted {
		t.Fatalf("detachFromNode() = %v, want Aborted", err)
	}
	if atelet.detach != nil {
		t.Errorf("DetachActor called with %v, want no call", atelet.detach)
	}
}

// TestDetachFromNode_ReentryRecordsAfterConflict loses the record write
// to a concurrent update, then runs the step again, as the next resume does:
// the second attempt detaches again and records the detach.
func TestDetachFromNode_ReentryRecordsAfterConflict(t *testing.T) {
	ctx := context.Background()
	st := newTestPersistence(t)
	actorRef := resources.ActorRef{Atespace: "team-a", Name: "id1"}
	snap := newPausedSnapshot(t, 1, ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY, "", "pause-snap-1", "node-1")
	actor := seedActorWithSnapshot(t, ctx, st, ateapi.ActorState_ACTOR_STATE_SUSPENDED, "node-1", snap)
	w, atelet := newDetachTestWorkflow(t, ctx, st)
	atelet.detachState = detachedState(snap)

	// A concurrent update while atelet detaches.
	atelet.onDetach = func() {
		cur, err := st.GetActor(ctx, actorRef)
		if err != nil {
			t.Errorf("GetActor: %v", err)
			return
		}
		if _, err := st.UpdateActor(ctx, actorRef, store.PreconditionFrom(cur), func(*ateapi.Actor) error { return nil }); err != nil {
			t.Errorf("UpdateActor: %v", err)
		}
	}
	if _, err := w.detachFromNode(ctx, actorRef, actor, store.Precondition{}); apierror.Code(err) != codes.Aborted {
		t.Fatalf("first detachFromNode() = %v, want Aborted", err)
	}

	atelet.onDetach = nil
	// The next resume reads the actor again.
	actor, err := st.GetActor(ctx, actorRef)
	if err != nil {
		t.Fatalf("GetActor: %v", err)
	}
	stored, err := w.detachFromNode(ctx, actorRef, actor, store.Precondition{})
	if err != nil {
		t.Fatalf("second detachFromNode() = %v, want success", err)
	}
	if got := stored.GetStatus().GetAssignedNode(); got != "" {
		t.Errorf("AssignedNode = %q, want none", got)
	}
	if got := stored.GetStatus().GetSnapshots(); len(got) != 1 || got[0].GetLocality() != "" ||
		got[0].GetDurableSnapshot().GetState() != ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED {
		t.Errorf("snapshots = %v, want pause-snap-1 durable only and COMPLETED", got)
	}
}

func TestResumeActor_DetachOnCapabilityMismatch(t *testing.T) {
	tests := []struct {
		name         string
		skipNode1Pod bool
		node2Caps    []string
		node2Full    bool
		wantCode     codes.Code
		wantNode     string
		wantDetach   bool
		wantOutcomes []string
	}{
		{
			name:         "detaches from node-1 when node-2 advertises required capability",
			node2Caps:    []string{"cap-a-v1"},
			wantCode:     codes.OK,
			wantNode:     "node-2",
			wantDetach:   true,
			wantOutcomes: []string{ateattr.SchedulerOutcomeAssigned},
		},
		{
			name:         "stays pinned with ResourceExhausted when no worker advertises required capability",
			node2Caps:    nil,
			wantCode:     codes.ResourceExhausted,
			wantNode:     "node-1",
			wantDetach:   false,
			wantOutcomes: []string{ateattr.SchedulerOutcomeNoCapacity},
		},
		{
			name:         "pinned node lacks capability and cluster-wide capable worker is full returns ResourceExhausted",
			node2Caps:    []string{"cap-a-v1"},
			node2Full:    true,
			wantCode:     codes.ResourceExhausted,
			wantNode:     "node-1",
			wantDetach:   false,
			wantOutcomes: []string{ateattr.SchedulerOutcomeNoCapacity},
		},
		{
			name:         "pinned node has no worker while cluster-wide workers lack capability returns ResourceExhausted",
			skipNode1Pod: true,
			node2Caps:    nil,
			wantCode:     codes.ResourceExhausted,
			wantNode:     "node-1",
			wantDetach:   false,
			wantOutcomes: []string{ateattr.SchedulerOutcomeNoCapacity},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			st := newTestPersistence(t)
			actorRef := resources.ActorRef{Atespace: "team-a", Name: "id1"}
			storetest.MustCreateAtespace(t, ctx, st, "ns")
			if _, err := st.CreateActorTemplate(ctx, &ateapi.ActorTemplate{
				Metadata:       &ateapi.ResourceMetadata{Atespace: "ns", Name: "tmpl1"},
				SnapshotConfig: &ateapi.SnapshotConfig{StorageLocation: testStorageLocation},
			}); err != nil {
				t.Fatalf("create template: %v", err)
			}
			if !tt.skipNode1Pod {
				seedRuntimeWorker(t, ctx, st, "pod-1", "node-1", testSandboxRuntime())
			}
			w2 := seedRuntimeWorker(t, ctx, st, "pod-2", "node-2", testSandboxRuntime())
			if len(tt.node2Caps) > 0 {
				var err error
				w2, err = st.UpdateWorker(ctx, w2.GetMetadata().GetName(), store.PreconditionFrom(w2), func(toUpdate *ateapi.Worker) error {
					toUpdate.Status.SandboxClasses[0].DeclaredCapabilities = &ateapi.WorkerCapabilities{Supported: tt.node2Caps}
					return nil
				})
				if err != nil {
					t.Fatalf("UpdateWorker(pod-2): %v", err)
				}
			}
			if tt.node2Full {
				fillWorker(t, st, w2)
			}
			snap := newPausedSnapshot(t, 1, ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY, "", "pause-snap-1", "node-1")
			snap.DurableSnapshot.State = ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED
			snap.Capabilities = &ateapi.SnapshotCapabilities{Required: []string{"cap-a-v1"}}
			seedWorkflowActor(t, ctx, st, actorRef, "ns", "tmpl1", ateapi.ActorState_ACTOR_STATE_SUSPENDED, func(a *ateapi.Actor) {
				a.Status.AssignedNode = "node-1"
				a.Status.LastAssignedGeneration = 1
				a.Status.Snapshots = []*ateapi.Snapshot{proto.CloneOf(snap)}
			})

			w, atelet := newDetachTestWorkflow(t, ctx, st)
			instruments, reader := newAssignmentReader(t)
			w.instruments = instruments
			addAteletOnNode(t, w, "node-2")
			atelet.detachState = detachedState(snap)

			got, _, err := w.ResumeActor(ctx, actorRef, store.Precondition{})
			if code := apierror.Code(err); code != tt.wantCode {
				t.Fatalf("ResumeActor() = %v (code %v), want code %v", err, code, tt.wantCode)
			}
			_, outcomes := assignmentObservations(t, reader)
			if !slices.Equal(outcomes, tt.wantOutcomes) {
				t.Errorf("recorded outcomes = %v, want %v", outcomes, tt.wantOutcomes)
			}
			if detached := atelet.detachRequest() != nil; detached != tt.wantDetach {
				t.Errorf("DetachActor called = %v, want %v", detached, tt.wantDetach)
			}
			stored := mustReadActor(t, ctx, st, actorRef)
			if tt.wantCode == codes.OK {
				if got.GetStatus().GetAssignedNode() != tt.wantNode {
					t.Errorf("AssignedNode = %q, want %q", got.GetStatus().GetAssignedNode(), tt.wantNode)
				}
			} else if stored.GetStatus().GetAssignedNode() != tt.wantNode {
				t.Errorf("stored AssignedNode = %q, want pinned to %q", stored.GetStatus().GetAssignedNode(), tt.wantNode)
			}
		})
	}
}

// afterFirstScheduleScheduler runs after once the first Schedule call returns.
type afterFirstScheduleScheduler struct {
	scheduling.Scheduler
	after func()
	ran   bool
}

func (s *afterFirstScheduleScheduler) Schedule(ctx context.Context, c scheduling.Constraints) (scheduling.Placement, error) {
	placement, err := s.Scheduler.Schedule(ctx, c)
	if !s.ran {
		s.ran = true
		s.after()
	}
	return placement, err
}
