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
	"slices"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/cmd/ateapi/internal/store/storetest"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/ateattr"
	"go.ate.dev/substrate/internal/installdefaults"
	"go.ate.dev/substrate/internal/objectstore/objectstoretest"
	"go.ate.dev/substrate/internal/objectstoreplugin/objectstoreplugintest"
	"go.ate.dev/substrate/internal/proto/ateletpb"
	"go.ate.dev/substrate/internal/resources"
	"go.ate.dev/substrate/internal/volume"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/testing/protocmp"
)

func TestDeleteActorWorkflow_ExecutionPaths(t *testing.T) {
	tests := []struct {
		name        string
		seedState   ateapi.ActorState
		missingTmpl bool
		// markActorForDeletion marks the actor before the call, as a failed delete would.
		markActorForDeletion bool
	}{
		{
			name:      "delete suspended actor succeeds",
			seedState: ateapi.ActorState_ACTOR_STATE_SUSPENDED,
		},
		{
			name:      "delete crashed actor succeeds",
			seedState: ateapi.ActorState_ACTOR_STATE_CRASHED,
		},
		{
			name:                 "delete deleting actor succeeds",
			seedState:            ateapi.ActorState_ACTOR_STATE_DELETING,
			markActorForDeletion: true,
		},
		{
			name:      "delete running actor succeeds",
			seedState: ateapi.ActorState_ACTOR_STATE_RUNNING,
		},
		{
			name:        "delete suspended actor with missing template succeeds",
			seedState:   ateapi.ActorState_ACTOR_STATE_SUSPENDED,
			missingTmpl: true,
		},
		{
			name:        "delete running actor with missing template succeeds",
			seedState:   ateapi.ActorState_ACTOR_STATE_RUNNING,
			missingTmpl: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			st, cleanup := storetest.SetupTestStore(t)
			defer cleanup()
			w := newTestActorWorkflow(t, st, "ns", "tmpl1")

			actorRef := resources.ActorRef{Atespace: "team-a", Name: "id1"}
			tmplName := "tmpl1"
			if tc.missingTmpl {
				tmplName = "missing-tmpl"
			}
			seedWorkflowActor(t, ctx, st, actorRef, "ns", tmplName, tc.seedState)
			if tc.markActorForDeletion {
				if _, err := st.MarkActorForDeletion(ctx, actorRef, store.Precondition{}, nil); err != nil {
					t.Fatalf("MarkActorForDeletion: %v", err)
				}
			}

			deleted, err := w.DeleteActor(ctx, actorRef, store.Precondition{})
			if err != nil {
				t.Fatalf("DeleteActor failed: %v", err)
			}
			if deleted == nil {
				t.Fatalf("expected non-nil deleted actor")
			}
			if _, err := st.GetActor(ctx, actorRef); err == nil {
				t.Errorf("expected actor to be deleted from store, but it still exists")
			}
		})
	}
}

// unreadableTemplateStore fails every ActorTemplate read.
type unreadableTemplateStore struct {
	store.Interface
}

func (unreadableTemplateStore) GetActorTemplate(context.Context, resources.ActorTemplateRef) (*ateapi.ActorTemplate, error) {
	return nil, errors.New("connection reset")
}

// A delete that cannot read the actor's template fails and leaves the actor's
// ExternalVolumes alone. An unread template is not a deleted one, and the
// retry may need it to find the driver of a volume whose ID was not recorded.
func TestDeleteActor_UnreadableTemplateKeepsVolumes(t *testing.T) {
	ctx := context.Background()
	st, cleanup := storetest.SetupTestStore(t)
	defer cleanup()
	w := newTestActorWorkflow(t, st, "ns", "tmpl1")
	actorRef := resources.ActorRef{Atespace: "team-a", Name: "id1"}
	seedWorkflowActor(t, ctx, st, actorRef, "ns", "tmpl1", ateapi.ActorState_ACTOR_STATE_SUSPENDED)
	actor, err := st.GetActor(ctx, actorRef)
	if err != nil {
		t.Fatalf("get seeded actor: %v", err)
	}
	recordRef := provisionedExternalVolumeRef(actor, "vol1")
	if _, err := st.CreateExternalVolume(ctx, bareRecord(recordRef.Name)); err != nil {
		t.Fatalf("create ExternalVolume: %v", err)
	}
	mustUpdateActorStatus(t, ctx, st, actor, func(s *ateapi.ActorStatus) {
		s.ExternalVolumes = []*ateapi.ActorExternalVolume{recordedVolume(actor, "vol1")}
	})

	readable := w.store
	w.store = unreadableTemplateStore{Interface: st}
	if _, err := w.DeleteActor(ctx, actorRef, store.Precondition{}); err == nil {
		t.Fatal("DeleteActor with an unreadable template succeeded, want an error")
	}
	if _, err := st.GetExternalVolume(ctx, recordRef); err != nil {
		t.Errorf("GetExternalVolume after the failed delete = %v, want the record kept", err)
	}

	w.store = readable
	if _, err := w.DeleteActor(ctx, actorRef, store.Precondition{}); err != nil {
		t.Fatalf("DeleteActor retry: %v", err)
	}
	if _, err := st.GetExternalVolume(ctx, recordRef); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("GetExternalVolume after the retry = %v, want ErrNotFound", err)
	}
}

// A deleted Node object counts as the node being gone for good, so revert and
// delete do not wait for its atelet. A node that is still there may get its
// atelet back, and a failed lookup proves nothing, so both stay retryable.
func TestEnsureAteletTerminated_NodeGone(t *testing.T) {
	actorRef := resources.ActorRef{Atespace: "team-a", Name: "id1"}
	actor := &ateapi.Actor{Status: &ateapi.ActorStatus{AssignedNode: "node1"}}
	for _, tc := range []struct {
		name      string
		nodes     []string
		lookupErr error
		wantErr   bool
	}{
		{name: "node gone", nodes: []string{"node2"}},
		{name: "node still there", nodes: []string{"node1"}, wantErr: true},
		{name: "node lookup fails", lookupErr: errors.New("connection refused"), wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newTestActorWorkflow(t, newTestPersistence(t), "team-a", "tmpl")
			w.dialer = NewAteletDialer(newTestAteletIndexer(t), installdefaults.AteletSPIFFEID(installdefaults.SystemNamespace), "", "",
				WithNodeGetter(nodeGetter(tc.lookupErr, tc.nodes...)))
			err := w.ensureAteletTerminated(context.Background(), actorRef, actor, nil, "revert")
			if tc.wantErr != (err != nil) {
				t.Fatalf("ensureAteletTerminated = %v, want error %v", err, tc.wantErr)
			}
			if tc.wantErr && !errors.Is(err, ErrNoAteletOnNode) {
				t.Fatalf("ensureAteletTerminated = %v, want ErrNoAteletOnNode", err)
			}
			if tc.lookupErr != nil && !strings.Contains(err.Error(), tc.lookupErr.Error()) {
				t.Fatalf("ensureAteletTerminated = %v, want the node lookup error in it", err)
			}
		})
	}
}

// detachDeletePlugin is a volume plugin for a whole delete: it records
// detaches like mockDetachVolumePlugin and accepts the volume delete.
type detachDeletePlugin struct{ mockDetachVolumePlugin }

func (*detachDeletePlugin) DeleteVolume(context.Context, string) error { return nil }

// TestRevertAndDelete_AssignedNodeGone runs the whole revert and delete
// workflows for a paused actor with a PENDING upload and a crashed actor whose
// assigned node has no atelet (#2470). If the Node object is gone, both finish,
// and revert clears assigned_node. If it still exists, both fail with
// ErrNoAteletOnNode and leave the actor REVERTING or DELETING for a retry.
// A volume detach on the gone node still runs: OK and NotFound from the plugin
// count as detached, and any other error fails the step as before.
func TestRevertAndDelete_AssignedNodeGone(t *testing.T) {
	memory := ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY
	completed := ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED
	for _, tc := range []struct {
		name      string
		state     ateapi.ActorState
		paused    bool
		nodeKept  bool
		volume    bool
		detachErr error
		wantErr   error // ErrNoAteletOnNode for a kept node
		// wantDetachErr expects the plugin's detach error back.
		wantDetachErr bool
	}{
		{name: "paused, node gone", state: ateapi.ActorState_ACTOR_STATE_SUSPENDED, paused: true},
		{name: "crashed, node gone", state: ateapi.ActorState_ACTOR_STATE_CRASHED},
		{name: "paused, node kept", state: ateapi.ActorState_ACTOR_STATE_SUSPENDED, paused: true, nodeKept: true, wantErr: ErrNoAteletOnNode},
		{name: "crashed, node kept", state: ateapi.ActorState_ACTOR_STATE_CRASHED, nodeKept: true, wantErr: ErrNoAteletOnNode},
		{name: "node gone, volume detach OK", state: ateapi.ActorState_ACTOR_STATE_CRASHED, volume: true},
		{name: "node gone, volume detach NotFound", state: ateapi.ActorState_ACTOR_STATE_CRASHED, volume: true, detachErr: status.Error(codes.NotFound, "no such node")},
		{name: "node gone, volume detach fails", state: ateapi.ActorState_ACTOR_STATE_CRASHED, volume: true, detachErr: status.Error(codes.Internal, "instance not found"), wantDetachErr: true},
	} {
		for _, verb := range []string{"revert", "delete"} {
			t.Run(tc.name+"/"+verb, func(t *testing.T) {
				ctx := context.Background()
				st, cleanup := storetest.SetupTestStore(t)
				defer cleanup()
				w := newTestActorWorkflow(t, st, "ns", "tmpl1")
				nodes := []string{"node-2"}
				if tc.nodeKept {
					nodes = append(nodes, "node-1")
				}
				w.dialer = NewAteletDialer(newTestAteletIndexer(t), installdefaults.AteletSPIFFEID(installdefaults.SystemNamespace), "", "",
					WithNodeGetter(nodeGetter(nil, nodes...)))
				plugin := &detachDeletePlugin{mockDetachVolumePlugin{detachErrs: map[string]error{"storage-vol-1": tc.detachErr}}}
				w.pluginRegistry = &mockPluginRegistry{plugins: map[string]volume.VolumePluginControlPlane{"mock": plugin}}
				tmpl := &ateapi.ActorTemplate{
					Metadata:       &ateapi.ResourceMetadata{Atespace: "ns", Name: "tmpl-vol"},
					SnapshotConfig: &ateapi.SnapshotConfig{StorageLocation: "gs://snapshots"},
					Volumes:        []*ateapi.Volume{{Name: "vol1"}},
					Containers:     []*ateapi.Container{{VolumeMounts: []*ateapi.VolumeMount{{Name: "vol1"}}}},
				}
				if _, err := st.CreateActorTemplate(ctx, tmpl); err != nil {
					t.Fatalf("create ActorTemplate: %v", err)
				}

				actorRef := resources.ActorRef{Atespace: "team-a", Name: "id1"}
				seedWorkflowActor(t, ctx, st, actorRef, "ns", "tmpl-vol", tc.state)
				actor, err := st.GetActor(ctx, actorRef)
				if err != nil {
					t.Fatalf("get seeded actor: %v", err)
				}
				if tc.volume {
					record := externalVolumeRecord(provisionedExternalVolumeName(actor.GetMetadata().GetUid(), "vol1"), "mock", "storage-vol-1", nil)
					if _, err := st.CreateExternalVolume(ctx, record); err != nil {
						t.Fatalf("create ExternalVolume: %v", err)
					}
				}
				mustUpdateActorStatus(t, ctx, st, actor, func(s *ateapi.ActorStatus) {
					s.AssignedNode = "node-1"
					s.LastAssignedGeneration = 1
					s.Snapshots = []*ateapi.Snapshot{newDurableSnapshot(1, ateapi.SnapshotOwner_SNAPSHOT_OWNER_ACTOR, memory, "", "kept",
						mustActorSnapshotURI(t, tmpl, actor, "kept").String(), completed)}
					if tc.paused {
						local := newPausedSnapshot(t, 2, memory, "", "local", "node-1")
						local.DurableSnapshot.Object.SnapshotUri = mustActorSnapshotURI(t, tmpl, actor, "local").String()
						s.LastAssignedGeneration = 2
						s.Snapshots = append(s.Snapshots, local)
					}
					if tc.volume {
						s.ExternalVolumes = []*ateapi.ActorExternalVolume{recordedVolume(actor, "vol1")}
					}
				})

				wantState := ateapi.ActorState_ACTOR_STATE_REVERTING
				if verb == "revert" {
					_, err = w.RevertActor(ctx, actorRef, store.Precondition{})
				} else {
					wantState = ateapi.ActorState_ACTOR_STATE_DELETING
					_, err = w.DeleteActor(ctx, actorRef, store.Precondition{})
				}
				switch {
				case tc.wantDetachErr:
					if err == nil || !strings.Contains(err.Error(), "instance not found") {
						t.Fatalf("%s = %v, want the detach error", verb, err)
					}
				case tc.wantErr != nil:
					if !errors.Is(err, tc.wantErr) {
						t.Fatalf("%s = %v, want %v", verb, err, tc.wantErr)
					}
				case err != nil:
					t.Fatalf("%s: %v", verb, err)
				}
				if tc.volume {
					if want := []detachCall{{VolumeID: "storage-vol-1", Node: "node-1"}}; !slices.Equal(plugin.detachCalls, want) {
						t.Errorf("detach calls = %v, want %v", plugin.detachCalls, want)
					}
				}

				got, getErr := st.GetActor(ctx, actorRef)
				switch {
				case tc.wantErr != nil || tc.wantDetachErr:
					if getErr != nil {
						t.Fatalf("get actor after failed %s: %v", verb, getErr)
					}
					if s := got.GetStatus(); s.GetState() != wantState || s.GetAssignedNode() != "node-1" {
						t.Errorf("after failed %s: state %v, assigned node %q, want %v on node-1", verb, s.GetState(), s.GetAssignedNode(), wantState)
					}
				case verb == "revert":
					if getErr != nil {
						t.Fatalf("get actor after revert: %v", getErr)
					}
					if s := got.GetStatus(); s.GetState() != ateapi.ActorState_ACTOR_STATE_SUSPENDED || s.GetAssignedNode() != "" {
						t.Errorf("after revert: state %v, assigned node %q, want SUSPENDED with no node", s.GetState(), s.GetAssignedNode())
					}
					if snaps := got.GetStatus().GetSnapshots(); len(snaps) != 1 || snaps[0].GetGeneration() != 1 || snaps[0].GetDurableSnapshot().GetState() != completed {
						t.Errorf("after revert: snapshots %v, want only the completed durable snapshot at generation 1", snaps)
					}
				default:
					if !errors.Is(getErr, store.ErrNotFound) {
						t.Errorf("get actor after delete = %v, want ErrNotFound", getErr)
					}
				}
			})
		}
	}
}

// TestEnsureMarkedDeleting_AllStates checks that every actor state can be
// marked DELETING, and that a second call leaves the marked actor unwritten.
func TestEnsureMarkedDeleting_AllStates(t *testing.T) {
	for _, seedState := range allActorStates {
		t.Run(seedState.String(), func(t *testing.T) {
			ctx := context.Background()
			st, cleanup := storetest.SetupTestStore(t)
			defer cleanup()
			w := newTestActorWorkflow(t, st, "ns", "tmpl1")

			actorRef := resources.ActorRef{Atespace: "team-a", Name: "id1"}
			seedWorkflowActor(t, ctx, st, actorRef, "ns", "tmpl1", seedState)
			actor, err := st.GetActor(ctx, actorRef)
			if err != nil {
				t.Fatalf("get seeded actor: %v", err)
			}

			updated, err := w.ensureMarkedDeleting(ctx, actorRef, store.Precondition{Version: actor.GetMetadata().GetVersion()})
			if err != nil {
				t.Fatalf("ensureMarkedDeleting failed: %v", err)
			}
			if got := updated.GetStatus().GetState(); got != ateapi.ActorState_ACTOR_STATE_DELETING {
				t.Errorf("ensureMarkedDeleting returned actor in %v, want DELETING", got)
			}
			if updated.GetMetadata().GetDeleteTime() == nil {
				t.Error("ensureMarkedDeleting left delete_time unset")
			}

			again, err := w.ensureMarkedDeleting(ctx, actorRef, store.Precondition{})
			if err != nil {
				t.Fatalf("second ensureMarkedDeleting failed: %v", err)
			}
			if got, want := again.GetMetadata().GetVersion(), updated.GetMetadata().GetVersion(); got != want {
				t.Errorf("second ensureMarkedDeleting moved the version to %d, want %d", got, want)
			}
		})
	}
}

// TestEnsureExternalSnapshotsReleased covers what a delete collects on its way
// out: the external snapshot the actor owns, and any snapshot an abandoned
// suspend left in flight, but never one the actor is only borrowing from a tag.
func TestEnsureExternalSnapshotsReleased(t *testing.T) {
	// inFlightSnapshotName names a snapshot written during a suspend operation
	// that never finalized.
	const inFlightSnapshotName = "2026-01-01t00-00-00z-abandoned"

	tests := []struct {
		name string
		// tagOwnedSnapshot makes the actor's external snapshot a tag's rather than one
		// it took itself, which is how an actor created from a tag starts out.
		tagOwnedSnapshot bool
		// inFlight, when set, names a snapshot an abandoned suspend left
		// behind. It must always be collected by the delete.
		inFlight            string
		wantCurrentReleased bool
	}{
		{
			name:                "releases the external snapshot the actor owns",
			wantCurrentReleased: true,
		},
		{
			// The actor can't delete a snapshot it only borrows from a tag:
			// that snapshot goes away with the tag.
			name:                "leaves an external snapshot borrowed from a tag in place",
			tagOwnedSnapshot:    true,
			wantCurrentReleased: false,
		},
		{
			name:                "collects the external snapshot an abandoned suspend left in flight",
			inFlight:            inFlightSnapshotName,
			wantCurrentReleased: true,
		},
		{
			name:                "collects an in-flight external snapshot even while borrowing",
			tagOwnedSnapshot:    true,
			inFlight:            inFlightSnapshotName,
			wantCurrentReleased: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			persistence := newTestPersistence(t)
			template := seedSubstrateTemplate(t, ctx, persistence, "sub-tmpl")
			w, objects := newFinalizeWorkflow(persistence)

			actor := storetest.MustCreateActor(t, ctx, persistence, &ateapi.Actor{
				Metadata:      &ateapi.ResourceMetadata{Atespace: "team-a", Name: "actor-1"},
				ActorTemplate: &ateapi.ObjectRef{Atespace: "team-a", Name: "sub-tmpl"},
				Status:        &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_DELETING},
			})

			// The actor's prefix is keyed on the UID the store just assigned, so
			// its snapshots can only be placed now.
			current := mustActorSnapshotURI(t, template, actor, "current")
			currentType := ateapi.SnapshotOwner_SNAPSHOT_OWNER_ACTOR
			if tt.tagOwnedSnapshot {
				current = mustTagSnapshotURI(t, template, "team-a", "v1-snapshot")
				currentType = ateapi.SnapshotOwner_SNAPSHOT_OWNER_TAG
			}
			objects.PutSnapshot(t, current, "manifest.json")
			inFlight := mustActorSnapshotURI(t, template, actor, inFlightSnapshotName)
			if tt.inFlight != "" {
				objects.PutSnapshot(t, inFlight, "manifest.json")
			}
			actor = mustUpdateActorStatus(t, ctx, persistence, actor, func(s *ateapi.ActorStatus) {
				s.LastAssignedGeneration = 2
				s.Snapshots = []*ateapi.Snapshot{
					newDurableSnapshot(1, currentType, ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY, "", current.Name(), current.String(), ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED),
					newDurableSnapshot(2, ateapi.SnapshotOwner_SNAPSHOT_OWNER_ACTOR, ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY, "", inFlight.Name(), inFlight.String(), ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_PENDING),
				}
			})

			if err := w.ensureExternalSnapshotsReleased(ctx, actor); err != nil {
				t.Fatalf("ensureExternalSnapshotsReleased: %v", err)
			}
			if released := len(objects.Snapshot(t, current)) == 0; released != tt.wantCurrentReleased {
				t.Errorf("current external snapshot released = %v, want %v", released, tt.wantCurrentReleased)
			}
			if tt.inFlight != "" && len(objects.Snapshot(t, inFlight)) != 0 {
				t.Errorf("in-flight external snapshot %v was not released", inFlight)
			}
		})
	}
}

// TestEnsureExternalSnapshotsReleased_CollectsStrandedSnapshots covers that
// any leaked resource in external storage is cleaned upon actor deletion because
// they're under the same storage prefix:
//   - objects that dont have an entry in the DB
//   - a suspend that died before it recorded anything in the DB
func TestEnsureExternalSnapshotsReleased_CollectsStrandedSnapshots(t *testing.T) {
	ctx := context.Background()
	persistence := newTestPersistence(t)
	template := seedSubstrateTemplate(t, ctx, persistence, "sub-tmpl")
	w, objects := newFinalizeWorkflow(persistence)

	actor := storetest.MustCreateActor(t, ctx, persistence, &ateapi.Actor{
		Metadata:      &ateapi.ResourceMetadata{Atespace: "team-a", Name: "actor-1"},
		ActorTemplate: &ateapi.ObjectRef{Atespace: "team-a", Name: "sub-tmpl"},
		Status:        &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_DELETING},
	})
	otherActor := storetest.MustCreateActor(t, ctx, persistence, &ateapi.Actor{
		Metadata:      &ateapi.ResourceMetadata{Atespace: "team-a", Name: "actor-2"},
		ActorTemplate: &ateapi.ObjectRef{Atespace: "team-a", Name: "sub-tmpl"},
		Status:        &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_SUSPENDED},
	})

	currentSnapshot := mustActorSnapshotURI(t, template, actor, "current")
	strandedSnapshot := mustActorSnapshotURI(t, template, actor, "stranded")
	otherActorsSnapshot := mustActorSnapshotURI(t, template, otherActor, "current")
	for _, uri := range []resources.SnapshotURI{currentSnapshot, strandedSnapshot, otherActorsSnapshot} {
		objects.PutSnapshot(t, uri, "manifest.json")
	}
	actor = mustUpdateActorStatus(t, ctx, persistence, actor, func(s *ateapi.ActorStatus) {
		s.LastAssignedGeneration = 1
		s.Snapshots = []*ateapi.Snapshot{
			newDurableSnapshot(1, ateapi.SnapshotOwner_SNAPSHOT_OWNER_ACTOR, ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY, "", currentSnapshot.Name(), currentSnapshot.String(), ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED),
		}
	})

	if err := w.ensureExternalSnapshotsReleased(ctx, actor); err != nil {
		t.Fatalf("ensureExternalSnapshotsReleased: %v", err)
	}
	if remaining := objects.Snapshot(t, strandedSnapshot); len(remaining) != 0 {
		t.Errorf("stranded external snapshot %v was not released, %v remains", strandedSnapshot, remaining)
	}
	// Deletion should not release snapshots from other actors
	if len(objects.Snapshot(t, otherActorsSnapshot)) == 0 {
		t.Errorf("another actor's external snapshot %v was released", otherActorsSnapshot)
	}
}

// TestDeleteActor_CollectsSnapshotWithoutActorTemplate checks that snapshots
// are collected even if the actor template is gone.
func TestDeleteActor_CollectsInFlightSnapshotWithoutTemplate(t *testing.T) {
	ctx := context.Background()
	persistence := newTestPersistence(t)
	objects := objectstoretest.New()
	w := NewActorWorkflow(persistence, nil, nil, nil, "", nil, objectstoreplugintest.ControlClient(objects), testGates)

	actorRef := resources.ActorRef{Atespace: "team-a", Name: "actor-1"}
	actor := storetest.MustCreateActor(t, ctx, persistence, &ateapi.Actor{
		Metadata:      &ateapi.ResourceMetadata{Atespace: actorRef.Atespace, Name: actorRef.Name},
		ActorTemplate: &ateapi.ObjectRef{Atespace: "team-a", Name: "gone-tmpl"},
		Status:        &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_CRASHED},
	})

	// The template that holds the storage location is gone (was never written to storage).
	// We should still be able to access/delete the current snapshot for this actor.
	inFlight := mustActorSnapshotURI(t, &ateapi.ActorTemplate{
		SnapshotConfig: &ateapi.SnapshotConfig{StorageLocation: testStorageLocation},
	}, actor, "abandoned")
	objects.PutSnapshot(t, inFlight, "manifest.json")
	mustUpdateActorStatus(t, ctx, persistence, actor, func(s *ateapi.ActorStatus) {
		s.LastAssignedGeneration = 1
		s.Snapshots = []*ateapi.Snapshot{
			newDurableSnapshot(1, ateapi.SnapshotOwner_SNAPSHOT_OWNER_ACTOR, ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY, "", inFlight.Name(), inFlight.String(), ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_PENDING),
		}
	})

	if _, err := w.DeleteActor(ctx, actorRef, store.Precondition{}); err != nil {
		t.Fatalf("DeleteActor: %v", err)
	}
	if left := objects.Prefix(t, inFlight.OwnerPrefix()); len(left) != 0 {
		t.Errorf("Deleting the actor left %v under its own prefix, want the in-flight snapshot collected", left)
	}
}

// TestEnsureExternalSnapshotsReleased_DeletePrefixFailure verifies that if
// objectstore.DeletePrefix fails with a transient error during actor deletion,
// ensureExternalSnapshotsReleased returns that error, preserves the un-deleted
// objects, and cleanly completes the deletion on a subsequent retry.
func TestEnsureExternalSnapshotsReleased_DeletePrefixFailure(t *testing.T) {
	ctx := context.Background()
	persistence := newTestPersistence(t)
	template := seedSubstrateTemplate(t, ctx, persistence, "sub-tmpl")
	w, objects := newFinalizeWorkflow(persistence)

	actor := storetest.MustCreateActor(t, ctx, persistence, &ateapi.Actor{
		Metadata:      &ateapi.ResourceMetadata{Atespace: "team-a", Name: "actor-1"},
		ActorTemplate: &ateapi.ObjectRef{Atespace: "team-a", Name: "sub-tmpl"},
		Status:        &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_DELETING},
	})

	current := mustActorSnapshotURI(t, template, actor, "current")
	objects.PutSnapshot(t, current, "manifest.json", "memory.zst")
	actor = mustUpdateActorStatus(t, ctx, persistence, actor, func(s *ateapi.ActorStatus) {
		s.LastAssignedGeneration = 1
		s.Snapshots = []*ateapi.Snapshot{
			newDurableSnapshot(1, ateapi.SnapshotOwner_SNAPSHOT_OWNER_ACTOR, ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY, "", current.Name(), current.String(), ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED),
		}
	})

	errTransient := errors.New("simulated transient delete failure")
	objects.OnDelete = func(bucket, object string) error {
		return errTransient
	}

	err := w.ensureExternalSnapshotsReleased(ctx, actor)
	if err == nil || !strings.Contains(err.Error(), errTransient.Error()) {
		t.Fatalf("ensureExternalSnapshotsReleased error = %v, want it to report %v", err, errTransient)
	}

	// Objects should not have been deleted
	if len(objects.Snapshot(t, current)) == 0 {
		t.Fatal("objects were unexpectedly deleted despite OnDelete failure")
	}

	// Retry without failure: should successfully clean up the snapshot objects
	objects.OnDelete = nil
	if err := w.ensureExternalSnapshotsReleased(ctx, actor); err != nil {
		t.Fatalf("ensureExternalSnapshotsReleased on retry failed: %v", err)
	}
	if remaining := objects.Snapshot(t, current); len(remaining) != 0 {
		t.Errorf("external snapshot objects remain after retry: %v", remaining)
	}
}

// TestDeleteActor_CollectsSnapshotsAfterWorkerDelete verifies that
// deleting an actor whose suspend a worker delete crashed mid-finalize deletes
// every object that suspend wrote. When an actor crashes mid-suspend, only
// DeleteActor or RevertActor can delete the in-progress snapshot:
// whatever they cannot name is leaked for good.
func TestDeleteActor_CollectsSnapshotsAfterWorkerDelete(t *testing.T) {
	tests := []struct {
		name string
		// hasBeenSuspended means the actor was replacing a snapshot it took
		// itself, rather than suspending for the first time. Only the first
		// suspend needs the retained in-progress name to find what it wrote; a
		// replacement is already reachable through the snapshot it owns.
		hasBeenSuspended bool
	}{
		{
			name:             "replacing a snapshot the actor owned",
			hasBeenSuspended: true,
		},
		{
			name:             "first suspend, nothing to replace",
			hasBeenSuspended: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			persistence := newTestPersistence(t)
			template := seedSubstrateTemplate(t, ctx, persistence, "sub-tmpl")
			objects := objectstoretest.New()

			actorRef := resources.ActorRef{Atespace: "team-a", Name: "actor-1"}
			workerName := wireTestAssignment().GetWorker().GetName()
			actor := storetest.MustCreateActor(t, ctx, persistence, &ateapi.Actor{
				Metadata:      &ateapi.ResourceMetadata{Atespace: actorRef.Atespace, Name: actorRef.Name},
				ActorTemplate: &ateapi.ObjectRef{Atespace: "team-a", Name: "sub-tmpl"},
				Status: &ateapi.ActorStatus{
					State:            ateapi.ActorState_ACTOR_STATE_RUNNING,
					WorkerAssignment: wireTestAssignment(),
				},
			})
			seedWireWorker(t, ctx, persistence, assignmentOf(actor))

			if tt.hasBeenSuspended {
				previous := mustActorSnapshotURI(t, template, actor, "old")
				objects.PutSnapshot(t, previous, "manifest.json")
				mustUpdateActorStatus(t, ctx, persistence, actor, func(s *ateapi.ActorStatus) {
					s.LastAssignedGeneration = 1
					s.Snapshots = []*ateapi.Snapshot{
						newDurableSnapshot(1, ateapi.SnapshotOwner_SNAPSHOT_OWNER_ACTOR, ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY, "", previous.Name(), previous.String(), ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED),
					}
				})
			}

			actorWorkflow, atelet := newWireCaptureWorkflow(t, persistence)
			actorWorkflow.objectStorePlugin = objectstoreplugintest.ControlClient(objects)
			// atelet writes part of the snapshot, then the worker's pod goes
			// away mid-checkpoint, so the checkpoint fails and the suspend never
			// commits.
			var fresh resources.SnapshotURI
			atelet.onCheckpoint = func(context.Context) error {
				uri, err := resources.ParseSnapshotURI(atelet.checkpointRequest().GetSnapshot().GetObject().GetSnapshotUri())
				if err != nil {
					t.Errorf("ParseSnapshotURI: %v", err)
					return err
				}
				fresh = uri
				objects.PutSnapshot(t, fresh, "manifest.json")
				return apierror.Unavailable("worker pod is gone")
			}
			if _, err := actorWorkflow.SuspendActor(ctx, actorRef, store.Precondition{}, suspendSync); apierror.Code(err) != codes.Unavailable {
				t.Fatalf("SuspendActor err = %v, want Unavailable from the failed checkpoint", err)
			}
			// SuspendActor failed mid-checkpoint and released the actor's lease,
			// leaving the actor in SUSPENDING; DeleteWorker then crashes it.
			if _, err := NewWorkerWorkflow(persistence, actorWorkflow.dialer, testGates).DeleteWorker(ctx, workerName, store.Precondition{}); err != nil {
				t.Fatalf("DeleteWorker: %v", err)
			}

			// The actor is CRASHED; DeleteActor deletes the in-progress snapshot
			// (in_progress_snapshot_uri).
			stored, err := persistence.GetActor(ctx, actorRef)
			if err != nil {
				t.Fatalf("GetActor: %v", err)
			}
			if got := stored.GetStatus().GetState(); got != ateapi.ActorState_ACTOR_STATE_CRASHED {
				t.Fatalf("state = %v, want CRASHED", got)
			}
			if _, err := actorWorkflow.DeleteActor(ctx, actorRef, store.Precondition{}); err != nil {
				t.Fatalf("DeleteActor: %v", err)
			}
			if left := objects.Prefix(t, fresh.OwnerPrefix()); len(left) != 0 {
				t.Errorf("deleting the actor left %v under its own prefix, want everything it wrote collected", left)
			}
		})
	}
}

// TestDeleteActorWorkflow_RetryKeepsAdmission fails a guarded delete partway
// and retries it. The first attempt spends the version guard and stamps
// delete_time. Retries keep that delete_time and write nothing until the delete
// finishes.
func TestDeleteActorWorkflow_RetryKeepsAdmission(t *testing.T) {
	ctx := context.Background()
	persistence := newTestPersistence(t)
	objects := objectstoretest.New()
	w := NewActorWorkflow(persistence, nil, nil, nil, "", nil, objectstoreplugintest.ControlClient(objects), testGates)

	actorRef := resources.ActorRef{Atespace: "team-a", Name: "actor-1"}
	actor := storetest.MustCreateActor(t, ctx, persistence, &ateapi.Actor{
		Metadata:      &ateapi.ResourceMetadata{Atespace: actorRef.Atespace, Name: actorRef.Name},
		ActorTemplate: &ateapi.ObjectRef{Atespace: "team-a", Name: "gone-tmpl"},
		Status:        &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_CRASHED},
	})
	inFlight := mustActorSnapshotURI(t, &ateapi.ActorTemplate{
		SnapshotConfig: &ateapi.SnapshotConfig{StorageLocation: testStorageLocation},
	}, actor, "abandoned")
	objects.PutSnapshot(t, inFlight, "manifest.json")
	observed := mustUpdateActorStatus(t, ctx, persistence, actor, func(s *ateapi.ActorStatus) {
		s.LastAssignedGeneration = 1
		s.Snapshots = []*ateapi.Snapshot{
			newDurableSnapshot(1, ateapi.SnapshotOwner_SNAPSHOT_OWNER_ACTOR, ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY, "", inFlight.Name(), inFlight.String(), ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_PENDING),
		}
	})
	// The guards a client sends after reading the actor.
	guards := store.Precondition{UID: observed.GetMetadata().GetUid(), Version: observed.GetMetadata().GetVersion()}

	objects.OnDelete = func(string, string) error { return errObjectStore }
	if _, err := w.DeleteActor(ctx, actorRef, guards); !isObjectStoreErr(err) {
		t.Fatalf("DeleteActor = %v, want it to report %v", err, errObjectStore)
	}
	admitted, err := persistence.GetActor(ctx, actorRef)
	if err != nil {
		t.Fatalf("GetActor after the failure: %v", err)
	}
	if admitted.GetMetadata().GetDeleteTime() == nil {
		t.Fatal("a failed delete left delete_time unset")
	}
	if got := admitted.GetStatus().GetState(); got != ateapi.ActorState_ACTOR_STATE_DELETING {
		t.Fatalf("state after the failure = %v, want DELETING", got)
	}

	if _, err := w.DeleteActor(ctx, actorRef, store.Precondition{UID: guards.UID}); !isObjectStoreErr(err) {
		t.Fatalf("retried DeleteActor = %v, want it to report %v", err, errObjectStore)
	}
	retried, err := persistence.GetActor(ctx, actorRef)
	if err != nil {
		t.Fatalf("GetActor after the retried failure: %v", err)
	}
	if got, want := retried.GetMetadata().GetVersion(), admitted.GetMetadata().GetVersion(); got != want {
		t.Errorf("a retried delete moved the version to %d, want %d", got, want)
	}

	objects.OnDelete = nil
	// The first attempt spent the version guard. The uid guard still holds.
	if _, err := w.DeleteActor(ctx, actorRef, guards); apierror.Code(err) != codes.Aborted {
		t.Fatalf("retry with the original version = %v, want ABORTED", err)
	}
	deleted, err := w.DeleteActor(ctx, actorRef, store.Precondition{UID: guards.UID})
	if err != nil {
		t.Fatalf("retry with the uid alone: %v", err)
	}
	if !deleted.GetMetadata().GetDeleteTime().AsTime().Equal(admitted.GetMetadata().GetDeleteTime().AsTime()) {
		t.Errorf("the retry re-stamped delete_time: %v, want %v", deleted.GetMetadata().GetDeleteTime().AsTime(), admitted.GetMetadata().GetDeleteTime().AsTime())
	}
	if _, err := w.DeleteActor(ctx, actorRef, store.Precondition{}); apierror.Code(err) != codes.NotFound {
		t.Errorf("DeleteActor after the row is gone = %v, want NOT_FOUND", err)
	}
}

// TestEnsureWorkerReleased_RecreatedActorKeepsAssignment runs the release of a
// delete that lost its lease after another delete finished and the name was
// recreated and resumed. The stale delete must leave the new Actor bound.
func TestEnsureWorkerReleased_RecreatedActorKeepsAssignment(t *testing.T) {
	ctx := context.Background()
	persistence := newTestPersistence(t)
	w := &ActorWorkflow{gates: testGates, store: persistence}
	bound := func(uid string) *ateapi.Actor {
		return &ateapi.Actor{
			Metadata:      &ateapi.ResourceMetadata{Atespace: "team-a", Name: "actor-1", Uid: uid},
			ActorTemplate: &ateapi.ObjectRef{Atespace: "team-a", Name: "tmpl-1"},
			Status: &ateapi.ActorStatus{
				State:            ateapi.ActorState_ACTOR_STATE_RUNNING,
				AssignedNode:     wireTestAssignment().GetNodeName(),
				WorkerAssignment: wireTestAssignment(),
			},
		}
	}

	deleted := storetest.MustCreateActor(t, ctx, persistence, bound(""))
	actorRef := resources.ActorRefFromActor(deleted)
	// The delete that finished released the Actor's worker before removing it.
	if _, err := persistence.MarkActorForDeletion(ctx, actorRef, store.Precondition{}, func(a *ateapi.Actor) error {
		a.Status.WorkerAssignment = nil
		return nil
	}); err != nil {
		t.Fatalf("MarkActorForDeletion: %v", err)
	}
	if _, err := persistence.DeleteActor(ctx, actorRef, store.Precondition{}); err != nil {
		t.Fatalf("DeleteActor: %v", err)
	}
	recreated := storetest.MustCreateActor(t, ctx, persistence, bound(""))
	seedWireWorker(t, ctx, persistence, assignmentOf(recreated))

	if _, err := w.ensureWorkerReleased(ctx, actorRef, deleted); apierror.Code(err) != codes.Aborted {
		t.Fatalf("ensureWorkerReleased = %v, want ABORTED", err)
	}
	wantWorker := wireTestAssignment().GetWorker().GetName()
	if got := storetest.WorkerHostingActor(t, ctx, persistence, recreated.GetMetadata().GetUid()); got != wantWorker {
		t.Errorf("worker hosting the recreated actor = %q, want %q", got, wantWorker)
	}
	if got := mustReadActor(t, ctx, persistence, actorRef).GetStatus().GetWorkerAssignment().GetWorker().GetName(); got != wantWorker {
		t.Errorf("status.worker_assignment names %q, want %q", got, wantWorker)
	}
}

type deleteStepStore struct {
	store.Interface
	actor     *ateapi.Actor
	volumes   map[resources.ExternalVolumeRef]*ateapi.ExternalVolume
	templates map[resources.ActorTemplateRef]*ateapi.ActorTemplate
}

func (s *deleteStepStore) AcquireLease(ctx context.Context, _ string) (*store.Lease, error) {
	return store.NewLease(ctx, func() {}), nil
}

func (s *deleteStepStore) MarkActorForDeletion(_ context.Context, _ resources.ActorRef, _ store.Precondition, mutate func(*ateapi.Actor) error) (*ateapi.Actor, error) {
	if mutate != nil {
		if err := mutate(s.actor); err != nil {
			return nil, err
		}
	}
	return proto.CloneOf(s.actor), nil
}

func (s *deleteStepStore) DeleteActor(_ context.Context, _ resources.ActorRef, _ store.Precondition) (*ateapi.Actor, error) {
	deleted := proto.CloneOf(s.actor)
	s.actor = nil
	return deleted, nil
}

func (s *deleteStepStore) GetExternalVolume(_ context.Context, ref resources.ExternalVolumeRef) (*ateapi.ExternalVolume, error) {
	v, ok := s.volumes[ref]
	if !ok {
		return nil, store.ErrNotFound
	}
	return proto.CloneOf(v), nil
}

func (s *deleteStepStore) DeleteExternalVolume(_ context.Context, ref resources.ExternalVolumeRef, _ store.Precondition) (*ateapi.ExternalVolume, error) {
	v, ok := s.volumes[ref]
	if !ok {
		return nil, store.ErrNotFound
	}
	delete(s.volumes, ref)
	return proto.CloneOf(v), nil
}

func (s *deleteStepStore) GetActorTemplate(_ context.Context, ref resources.ActorTemplateRef) (*ateapi.ActorTemplate, error) {
	tmpl, ok := s.templates[ref]
	if !ok {
		return nil, store.ErrNotFound
	}
	return proto.CloneOf(tmpl), nil
}

func TestEnsureAteletTerminated_TemplateVolumeMismatch(t *testing.T) {
	const (
		img      = "example.com/app:v1@sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
		actorUID = "3b9f1e77-2c4d-4a80-91be-6d5c8f0a7e21"
	)
	wa := wireTestAssignment()
	wa.WorkerPodUid = testWorkerUID(wa.GetWorkerPod())
	actor := &ateapi.Actor{
		Metadata:      &ateapi.ResourceMetadata{Atespace: "team-a", Name: "actor-1", Uid: actorUID},
		ActorTemplate: &ateapi.ObjectRef{Atespace: "team-a", Name: "tmpl-1"},
		Status: &ateapi.ActorStatus{
			State:            ateapi.ActorState_ACTOR_STATE_DELETING,
			AssignedNode:     wa.GetNodeName(),
			WorkerAssignment: wa,
		},
	}
	actor.Status.ExternalVolumes = []*ateapi.ActorExternalVolume{
		recordedVolume(actor, "vol1"),
		recordedVolume(actor, "vol2"),
		{Name: "pending"},
	}
	vol1Ref := provisionedExternalVolumeRef(actor, "vol1")
	vol2Ref := provisionedExternalVolumeRef(actor, "vol2")
	vol1Rec := externalVolumeRecord(vol1Ref.Name, "mock", "disk-vol1", map[string]string{"server": "nfs"})
	vol1Rec.Status.Csi.MountOptions = []string{"ro"}
	extVol := func(name string) *ateapi.Volume {
		return &ateapi.Volume{
			Name: name,
			External: &ateapi.ExternalVolumeSource{Template: &ateapi.ExternalVolumeTemplate{
				ExternalVolumeClass: &ateapi.ObjectRef{Name: "standard"},
				CapacityBytes:       1 << 30,
			}},
		}
	}
	wantMountedVol1 := &ateletpb.Volume{
		Name: "vol1",
		External: &ateletpb.ExternalVolumeSource{
			StorageVolumeId: "disk-vol1",
			DriverName:      "mock",
			VolumeContext:   map[string]string{"server": "nfs"},
			MountOptions:    []string{"ro"},
		},
	}
	wantFallbackVol1 := &ateletpb.Volume{
		Name: "vol1",
		External: &ateletpb.ExternalVolumeSource{
			StorageVolumeId: "disk-vol1",
			DriverName:      "mock",
			VolumeContext:   map[string]string{"server": "nfs"},
		},
	}
	wantFallbackVol2 := &ateletpb.Volume{
		Name:     "vol2",
		External: &ateletpb.ExternalVolumeSource{StorageVolumeId: "disk-vol2", DriverName: "mock"},
	}
	wantFallbackContainers := []*ateletpb.Container{{Name: "main", Image: img}}

	var maxDurableDirs []*ateapi.Volume
	for i := range 32 {
		maxDurableDirs = append(maxDurableDirs, &ateapi.Volume{
			Name:       fmt.Sprintf("dir-%d", i),
			DurableDir: &ateapi.DurableDirVolumeSource{},
		})
	}

	for _, tc := range []struct {
		name        string
		dropVol1Rec bool
		template    *ateapi.ActorTemplate
		wantSpec    *ateletpb.WorkloadSpec
	}{
		{
			name: "matching template skips unmounted provisioned volume",
			template: &ateapi.ActorTemplate{
				Volumes:    []*ateapi.Volume{extVol("vol1"), extVol("vol2"), extVol("pending")},
				Containers: []*ateapi.Container{{Name: "main", Image: img, VolumeMounts: []*ateapi.VolumeMount{{Name: "vol1", MountPath: "/data"}}}},
			},
			wantSpec: &ateletpb.WorkloadSpec{
				Containers: []*ateletpb.Container{{Name: "main", Image: img, VolumeMounts: []*ateletpb.VolumeMount{{Name: "vol1", MountPath: "/data"}}}},
				Volumes:    []*ateletpb.Volume{wantMountedVol1},
			},
		},
		{
			name:     "missing template",
			template: nil,
			wantSpec: &ateletpb.WorkloadSpec{Volumes: []*ateletpb.Volume{wantFallbackVol1, wantFallbackVol2}},
		},
		{
			name:        "mounted volume record missing preserves container names",
			dropVol1Rec: true,
			template: &ateapi.ActorTemplate{
				Volumes:    []*ateapi.Volume{extVol("vol1"), extVol("vol2"), extVol("pending")},
				Containers: []*ateapi.Container{{Name: "main", Image: img, VolumeMounts: []*ateapi.VolumeMount{{Name: "vol1", MountPath: "/data"}}}},
			},
			wantSpec: &ateletpb.WorkloadSpec{
				Containers: wantFallbackContainers,
				Volumes:    []*ateletpb.Volume{wantFallbackVol2},
			},
		},
		{
			name: "removed external volume",
			template: &ateapi.ActorTemplate{
				Containers: []*ateapi.Container{{Name: "main", Image: img}},
			},
			wantSpec: &ateletpb.WorkloadSpec{
				Containers: wantFallbackContainers,
				Volumes:    []*ateletpb.Volume{wantFallbackVol1, wantFallbackVol2},
			},
		},
		{
			name: "external volume changed to durableDir",
			template: &ateapi.ActorTemplate{
				Volumes:    []*ateapi.Volume{{Name: "vol1", DurableDir: &ateapi.DurableDirVolumeSource{}}, extVol("vol2"), extVol("pending")},
				Containers: []*ateapi.Container{{Name: "main", Image: img, VolumeMounts: []*ateapi.VolumeMount{{Name: "vol1", MountPath: "/data"}}}},
			},
			wantSpec: &ateletpb.WorkloadSpec{
				Containers: wantFallbackContainers,
				Volumes:    []*ateletpb.Volume{wantFallbackVol1, wantFallbackVol2},
			},
		},
		{
			name: "extra unprovisioned external volume",
			template: &ateapi.ActorTemplate{
				Volumes:    []*ateapi.Volume{extVol("vol1"), extVol("vol2"), extVol("pending"), extVol("vol3")},
				Containers: []*ateapi.Container{{Name: "main", Image: img, VolumeMounts: []*ateapi.VolumeMount{{Name: "vol1", MountPath: "/data"}, {Name: "vol3", MountPath: "/data3"}}}},
			},
			wantSpec: &ateletpb.WorkloadSpec{
				Containers: wantFallbackContainers,
				Volumes:    []*ateletpb.Volume{wantFallbackVol1, wantFallbackVol2},
			},
		},
		{
			name: "replacement at 32-volume limit",
			template: &ateapi.ActorTemplate{
				Volumes:    maxDurableDirs,
				Containers: []*ateapi.Container{{Name: "main", Image: img}},
			},
			wantSpec: &ateletpb.WorkloadSpec{
				Containers: wantFallbackContainers,
				Volumes:    []*ateletpb.Volume{wantFallbackVol1, wantFallbackVol2},
			},
		},
	} {
		for _, op := range []string{ateattr.OperationDelete, ateattr.OperationRevert} {
			t.Run(tc.name+"/"+op, func(t *testing.T) {
				vols := map[resources.ExternalVolumeRef]*ateapi.ExternalVolume{
					vol2Ref: externalVolumeRecord(vol2Ref.Name, "mock", "disk-vol2", nil),
				}
				if !tc.dropVol1Rec {
					vols[vol1Ref] = vol1Rec
				}
				w, atelet := newWireCaptureWorkflow(t, &deleteStepStore{volumes: vols})
				err := w.ensureAteletTerminated(context.Background(), resources.ActorRefFromActor(actor), actor, tc.template, op)
				if err != nil {
					t.Fatalf("ensureAteletTerminated: %v", err)
				}
				got := atelet.terminateRequest()
				if got == nil {
					t.Fatal("Terminate was not sent")
				}
				if diff := cmp.Diff(tc.wantSpec, got.GetSpec(), protocmp.Transform()); diff != "" {
					t.Errorf("TerminateRequest.Spec mismatch (-want +got):\n%s", diff)
				}
			})
		}
	}
}

func TestDeleteAndRevert_DetachBehavior(t *testing.T) {
	const (
		img      = "example.com/app:v1@sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
		actorUID = "3b9f1e77-2c4d-4a80-91be-6d5c8f0a7e21"
	)
	extVol := func(name string) *ateapi.Volume {
		return &ateapi.Volume{
			Name: name,
			External: &ateapi.ExternalVolumeSource{Template: &ateapi.ExternalVolumeTemplate{
				ExternalVolumeClass: &ateapi.ObjectRef{Name: "standard"},
				CapacityBytes:       1 << 30,
			}},
		}
	}

	for _, tc := range []struct {
		name            string
		template        *ateapi.ActorTemplate
		detachErrs      map[string]error
		wantDetachCalls []detachCall
		wantTermVols    []string
	}{
		{
			name: "template removed external volumes detaches all provisioned",
			template: &ateapi.ActorTemplate{
				Metadata:   &ateapi.ResourceMetadata{Atespace: "team-a", Name: "tmpl-1"},
				Containers: []*ateapi.Container{{Name: "main", Image: img}},
			},
			wantDetachCalls: []detachCall{
				{VolumeID: "disk-vol1", Node: "node-1"},
				{VolumeID: "disk-vol2", Node: "node-1"},
			},
			wantTermVols: []string{"vol1", "vol2"},
		},
		{
			name: "matching template skips unmounted volume even when its detach fails",
			template: &ateapi.ActorTemplate{
				Metadata:   &ateapi.ResourceMetadata{Atespace: "team-a", Name: "tmpl-1"},
				Volumes:    []*ateapi.Volume{extVol("vol1"), extVol("vol2"), extVol("pending")},
				Containers: []*ateapi.Container{{Name: "main", Image: img, VolumeMounts: []*ateapi.VolumeMount{{Name: "vol1", MountPath: "/data"}}}},
			},
			detachErrs: map[string]error{
				"disk-vol2": status.Error(codes.Unavailable, "csi unavailable"),
			},
			wantDetachCalls: []detachCall{
				{VolumeID: "disk-vol1", Node: "node-1"},
			},
			wantTermVols: []string{"vol1"},
		},
	} {
		newRig := func(t *testing.T) (*ActorWorkflow, *ateapi.Actor, *capturingAtelet, *detachDeletePlugin) {
			t.Helper()
			actor := &ateapi.Actor{
				Metadata:      &ateapi.ResourceMetadata{Atespace: "team-a", Name: "actor-1", Uid: actorUID},
				ActorTemplate: &ateapi.ObjectRef{Atespace: "team-a", Name: "tmpl-1"},
				Status: &ateapi.ActorStatus{
					State:        ateapi.ActorState_ACTOR_STATE_CRASHED,
					AssignedNode: "node-1",
				},
			}
			actor.Status.ExternalVolumes = []*ateapi.ActorExternalVolume{
				recordedVolume(actor, "vol1"),
				recordedVolume(actor, "vol2"),
				{Name: "pending"},
			}
			vol1Ref := provisionedExternalVolumeRef(actor, "vol1")
			vol2Ref := provisionedExternalVolumeRef(actor, "vol2")
			st := &deleteStepStore{
				actor: proto.CloneOf(actor),
				volumes: map[resources.ExternalVolumeRef]*ateapi.ExternalVolume{
					vol1Ref: externalVolumeRecord(vol1Ref.Name, "mock", "disk-vol1", nil),
					vol2Ref: externalVolumeRecord(vol2Ref.Name, "mock", "disk-vol2", nil),
				},
				templates: map[resources.ActorTemplateRef]*ateapi.ActorTemplate{
					{Atespace: "team-a", Name: "tmpl-1"}: tc.template,
				},
			}
			w, atelet := newWireCaptureWorkflow(t, st)
			plugin := &detachDeletePlugin{mockDetachVolumePlugin{detachErrs: tc.detachErrs}}
			w.pluginRegistry = &mockPluginRegistry{plugins: map[string]volume.VolumePluginControlPlane{"mock": plugin}}
			return w, actor, atelet, plugin
		}

		for _, op := range []string{ateattr.OperationDelete, ateattr.OperationRevert} {
			t.Run(tc.name+"/"+op, func(t *testing.T) {
				w, actor, atelet, plugin := newRig(t)
				var err error
				if op == ateattr.OperationDelete {
					_, err = w.DeleteActor(context.Background(), resources.ActorRefFromActor(actor), store.Precondition{})
				} else {
					err = w.ensureWorkerDiscarded(context.Background(), resources.ActorRefFromActor(actor), actor, tc.template)
				}
				if err != nil {
					t.Fatalf("%s: %v", op, err)
				}
				if diff := cmp.Diff(tc.wantDetachCalls, plugin.detachCalls); diff != "" {
					t.Errorf("detachCalls mismatch (-want +got):\n%s", diff)
				}
				req := atelet.terminateRequest()
				if req == nil {
					t.Fatal("Terminate was not sent")
				}
				var gotTermVols []string
				for _, v := range req.GetSpec().GetVolumes() {
					gotTermVols = append(gotTermVols, v.GetName())
				}
				if diff := cmp.Diff(tc.wantTermVols, gotTermVols); diff != "" {
					t.Errorf("terminate volumes mismatch (-want +got):\n%s", diff)
				}
				if got := req.GetSpec().GetContainers(); len(got) != 1 || got[0].GetName() != "main" {
					t.Errorf("terminate containers = %v, want [main]", got)
				}
			})
		}
	}
}
