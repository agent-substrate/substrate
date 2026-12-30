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
	"sync"
	"testing"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/preview"
	"go.ate.dev/substrate/internal/resources"
	"go.ate.dev/substrate/internal/volume"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type fakeRestoreVolumePlugin struct {
	fakeSnapshotPlugin
	mu             sync.Mutex
	createVolFunc  func(context.Context, volume.CreateVolumeRequest) (volume.CreateVolumeResponse, error)
	deleteVolFunc  func(context.Context, string) error
	createVolCalls []volume.CreateVolumeRequest
	deleteVolCalls []string
}

func (f *fakeRestoreVolumePlugin) CreateVolume(ctx context.Context, req volume.CreateVolumeRequest) (volume.CreateVolumeResponse, error) {
	f.mu.Lock()
	f.createVolCalls = append(f.createVolCalls, req)
	fn := f.createVolFunc
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx, req)
	}
	return volume.CreateVolumeResponse{
		VolumeID:                "vol-" + req.Name,
		ContentSourceSnapshotID: req.SourceSnapshotID,
	}, nil
}

func (f *fakeRestoreVolumePlugin) DeleteVolume(ctx context.Context, id string) error {
	f.mu.Lock()
	f.deleteVolCalls = append(f.deleteVolCalls, id)
	fn := f.deleteVolFunc
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx, id)
	}
	return nil
}

// raceDeletingTagStore wraps a store and marks the tag for deletion (and
// deletes its snapshots) the first time ListExternalVolumeSnapshotsByTag runs.
type raceDeletingTagStore struct {
	store.Interface
	tagRef resources.TagRef
	tagUID string
	once   sync.Once
}

func (r *raceDeletingTagStore) ListExternalVolumeSnapshotsByTag(ctx context.Context, tagRef resources.TagRef, tagUID string) ([]*ateapi.ExternalVolumeSnapshot, error) {
	r.once.Do(func() {
		_, _ = r.Interface.MarkTagForDeletion(ctx, r.tagRef, store.Precondition{}, nil)
		snaps, _ := r.Interface.ListExternalVolumeSnapshotsByTag(ctx, r.tagRef, r.tagUID)
		for _, snap := range snaps {
			_, _ = r.Interface.DeleteExternalVolumeSnapshot(ctx, resources.ExternalVolumeSnapshotRefFromExternalVolumeSnapshot(snap), store.Precondition{})
		}
	})
	return r.Interface.ListExternalVolumeSnapshotsByTag(ctx, tagRef, tagUID)
}

func TestValidateTagVolumeSnapshotsForCreateActor(t *testing.T) {
	ctx := context.Background()

	t.Run("catches concurrent DeleteTag via post-list re-read", func(t *testing.T) {
		persistence := newTestPersistence(t)
		w, objects := newFinalizeWorkflow(persistence)
		plugin := &fakeRestoreVolumePlugin{
			fakeSnapshotPlugin: fakeSnapshotPlugin{caps: volume.Capabilities{CreateDeleteSnapshot: true, GetSnapshot: true}},
		}
		actor, tmpl := seedTagActorWithExternalVolumes(t, ctx, persistence, w, &plugin.fakeSnapshotPlugin)
		objects.Put(actor.GetStatus().GetSnapshots()[0].GetDurableSnapshot().GetObject().GetSnapshotUri(), "manifest.json", "ok")

		tag, err := w.TagActorSnapshot(ctx, tagToCreate(resources.ActorRefFromActor(actor), "v-race-del"), nil)
		if err != nil {
			t.Fatalf("TagActorSnapshot: %v", err)
		}
		racing := &raceDeletingTagStore{
			Interface: persistence,
			tagRef:    resources.TagRefFromTag(tag),
			tagUID:    tag.GetMetadata().GetUid(),
		}

		err = validateTagVolumeSnapshotsForCreateActor(ctx, w.pluginRegistry, persistence, racing, tag, tmpl)
		if code := apierror.Code(err); code != codes.FailedPrecondition {
			t.Fatalf("validateTagVolumeSnapshotsForCreateActor error = %v (code %v), want FailedPrecondition", err, code)
		}
	})

	t.Run("refreshes unready snapshot and rejects still-unready snapshot", func(t *testing.T) {
		persistence := newTestPersistence(t)
		w, objects := newFinalizeWorkflow(persistence)
		readyNow := false
		plugin := &fakeRestoreVolumePlugin{
			fakeSnapshotPlugin: fakeSnapshotPlugin{
				caps: volume.Capabilities{CreateDeleteSnapshot: true, GetSnapshot: true},
				createFunc: func(_ context.Context, req volume.CreateSnapshotRequest) (volume.Snapshot, error) {
					return volume.Snapshot{SnapshotID: "csi-snap-1", SourceVolumeID: req.SourceVolumeID, ReadyToUse: false}, nil
				},
				getFunc: func(_ context.Context, id string) (volume.Snapshot, bool, error) {
					return volume.Snapshot{SnapshotID: id, ReadyToUse: readyNow}, true, nil
				},
			},
		}
		actor, tmpl := seedTagActorWithExternalVolumes(t, ctx, persistence, w, &plugin.fakeSnapshotPlugin)
		objects.Put(actor.GetStatus().GetSnapshots()[0].GetDurableSnapshot().GetObject().GetSnapshotUri(), "manifest.json", "ok")

		tag, err := w.TagActorSnapshot(ctx, tagToCreate(resources.ActorRefFromActor(actor), "v-unready"), nil)
		if err != nil {
			t.Fatalf("TagActorSnapshot: %v", err)
		}

		if err := validateTagVolumeSnapshotsForCreateActor(ctx, w.pluginRegistry, persistence, persistence, tag, tmpl); apierror.Code(err) != codes.FailedPrecondition {
			t.Fatalf("unready snapshot error = %v, want FailedPrecondition", err)
		}

		readyNow = true
		if err := validateTagVolumeSnapshotsForCreateActor(ctx, w.pluginRegistry, persistence, persistence, tag, tmpl); err != nil {
			t.Fatalf("refreshed ready snapshot error = %v, want nil", err)
		}
	})
}

func TestProvisionActorVolumes_FromTagSnapshot(t *testing.T) {
	ctx := context.Background()

	seedCloneActor := func(t *testing.T, plugin *fakeRestoreVolumePlugin) (store.Interface, *mockPluginRegistry, *ateapi.Tag, *ateapi.Actor, *ateapi.ActorTemplate) {
		t.Helper()
		persistence := newTestPersistence(t)
		w, objects := newFinalizeWorkflow(persistence)
		srcActor, tmpl := seedTagActorWithExternalVolumes(t, ctx, persistence, w, &plugin.fakeSnapshotPlugin)
		reg := &mockPluginRegistry{plugins: map[string]volume.VolumePluginControlPlane{
			"pd.csi.storage.gke.io": plugin,
		}}
		w.pluginRegistry = reg
		objects.Put(srcActor.GetStatus().GetSnapshots()[0].GetDurableSnapshot().GetObject().GetSnapshotUri(), "manifest.json", "ok")

		tag, err := w.TagActorSnapshot(ctx, tagToCreate(resources.ActorRefFromActor(srcActor), "v1"), nil)
		if err != nil {
			t.Fatalf("TagActorSnapshot: %v", err)
		}

		evData, err := persistence.CreateExternalVolume(ctx, &ateapi.ExternalVolume{
			Metadata: &ateapi.ResourceMetadata{Atespace: "team-a", Name: "clone-vol-data"},
		})
		if err != nil {
			t.Fatalf("CreateExternalVolume(clone-vol-data): %v", err)
		}
		evCache, err := persistence.CreateExternalVolume(ctx, &ateapi.ExternalVolume{
			Metadata: &ateapi.ResourceMetadata{Atespace: "team-a", Name: "clone-vol-cache"},
		})
		if err != nil {
			t.Fatalf("CreateExternalVolume(clone-vol-cache): %v", err)
		}
		cloneActor, err := persistence.CreateActor(ctx, &ateapi.Actor{
			Metadata:      &ateapi.ResourceMetadata{Atespace: "team-a", Name: "clone-1"},
			ActorTemplate: resources.ActorTemplateRefFromActorTemplate(tmpl).ToObjectRef(),
			SourceTag:     resources.TagRefFromTag(tag).ToObjectRef(),
			Status: &ateapi.ActorStatus{
				State:        ateapi.ActorState_ACTOR_STATE_SUSPENDED,
				SourceTagUid: tag.GetMetadata().GetUid(),
				ExternalVolumes: []*ateapi.ActorExternalVolume{
					{Name: "data", ExternalVolume: &ateapi.ObjectRef{Atespace: "team-a", Name: evData.GetMetadata().GetName()}},
					{Name: "cache", ExternalVolume: &ateapi.ObjectRef{Atespace: "team-a", Name: evCache.GetMetadata().GetName()}},
				},
			},
		})
		if err != nil {
			t.Fatalf("CreateActor(clone): %v", err)
		}
		return persistence, reg, tag, cloneActor, tmpl
	}

	t.Run("restores snapshotted volume and creates empty volume for non-snapshotted volume", func(t *testing.T) {
		plugin := &fakeRestoreVolumePlugin{
			fakeSnapshotPlugin: fakeSnapshotPlugin{caps: volume.Capabilities{CreateDeleteSnapshot: true, GetSnapshot: true}},
		}
		persistence, reg, tag, cloneActor, tmpl := seedCloneActor(t, plugin)

		vols, err := provisionActorVolumes(ctx, reg, persistence, persistence, cloneActor, tmpl)
		if err != nil {
			t.Fatalf("provisionActorVolumes: %v", err)
		}
		if len(vols) != 2 {
			t.Fatalf("provisioned %d volumes, want 2", len(vols))
		}
		if len(plugin.createVolCalls) != 2 {
			t.Fatalf("CreateVolume calls = %d, want 2", len(plugin.createVolCalls))
		}
		if plugin.createVolCalls[0].SourceSnapshotID == "" {
			t.Errorf("data volume CreateVolume SourceSnapshotID = empty, want tag snapshot handle")
		}
		if plugin.createVolCalls[1].SourceSnapshotID != "" {
			t.Errorf("cache volume CreateVolume SourceSnapshotID = %q, want empty", plugin.createVolCalls[1].SourceSnapshotID)
		}

		evData, err := persistence.GetExternalVolume(ctx, resources.ExternalVolumeRef{Atespace: "team-a", Name: "clone-vol-data"})
		if err != nil {
			t.Fatalf("GetExternalVolume: %v", err)
		}
		wantRef := tag.GetStatus().GetExternalVolumeSnapshots()[0]
		if evData.GetSourceExternalVolumeSnapshot().GetName() != wantRef.GetExternalVolumeSnapshot().GetName() {
			t.Errorf("ExternalVolume.source_external_volume_snapshot = %v, want %v", evData.GetSourceExternalVolumeSnapshot(), wantRef.GetExternalVolumeSnapshot())
		}
		if evData.GetStatus().GetSourceExternalVolumeSnapshotUid() != wantRef.GetUid() {
			t.Errorf("ExternalVolume.status.source_external_volume_snapshot_uid = %q, want %q", evData.GetStatus().GetSourceExternalVolumeSnapshotUid(), wantRef.GetUid())
		}
	})

	t.Run("driver ignores snapshot source deletes volume and fails", func(t *testing.T) {
		plugin := &fakeRestoreVolumePlugin{
			fakeSnapshotPlugin: fakeSnapshotPlugin{caps: volume.Capabilities{CreateDeleteSnapshot: true, GetSnapshot: true}},
			createVolFunc: func(_ context.Context, req volume.CreateVolumeRequest) (volume.CreateVolumeResponse, error) {
				return volume.CreateVolumeResponse{VolumeID: "leaked-vol", ContentSourceSnapshotID: ""}, nil
			},
		}
		persistence, reg, _, cloneActor, tmpl := seedCloneActor(t, plugin)

		_, err := provisionActorVolumes(ctx, reg, persistence, persistence, cloneActor, tmpl)
		if code := apierror.Code(err); code != codes.FailedPrecondition {
			t.Fatalf("provisionActorVolumes error = %v (code %v), want FailedPrecondition", err, code)
		}
		if len(plugin.deleteVolCalls) != 1 || plugin.deleteVolCalls[0] != "leaked-vol" {
			t.Errorf("DeleteVolume cleanup calls = %v, want [leaked-vol]", plugin.deleteVolCalls)
		}
	})

	t.Run("source_ignored cleanup failure does not persist Status.Csi and retry still fails", func(t *testing.T) {
		plugin := &fakeRestoreVolumePlugin{
			fakeSnapshotPlugin: fakeSnapshotPlugin{caps: volume.Capabilities{CreateDeleteSnapshot: true, GetSnapshot: true}},
			createVolFunc: func(_ context.Context, _ volume.CreateVolumeRequest) (volume.CreateVolumeResponse, error) {
				return volume.CreateVolumeResponse{VolumeID: "uncleaned-vol", ContentSourceSnapshotID: "wrong-snap"}, nil
			},
			deleteVolFunc: func(context.Context, string) error {
				return status.Error(codes.Unavailable, "delete failed")
			},
		}
		persistence, reg, _, cloneActor, tmpl := seedCloneActor(t, plugin)

		_, err := provisionActorVolumes(ctx, reg, persistence, persistence, cloneActor, tmpl)
		if code := apierror.Code(err); code != codes.FailedPrecondition {
			t.Fatalf("first provisionActorVolumes error = %v (code %v), want FailedPrecondition", err, code)
		}
		evData, err := persistence.GetExternalVolume(ctx, resources.ExternalVolumeRef{Atespace: "team-a", Name: "clone-vol-data"})
		if err != nil {
			t.Fatalf("GetExternalVolume: %v", err)
		}
		if evData.GetStatus().GetCsi() != nil {
			t.Errorf("ExternalVolume.status.csi = %v, want nil so retry cannot mount empty volume", evData.GetStatus().GetCsi())
		}
		// Retry must still refuse to mount the un-restored volume.
		if _, err := provisionActorVolumes(ctx, reg, persistence, persistence, cloneActor, tmpl); apierror.Code(err) != codes.FailedPrecondition {
			t.Fatalf("retry provisionActorVolumes error = %v, want FailedPrecondition", err)
		}
	})

	t.Run("source tag uid mismatch fails before CreateVolume", func(t *testing.T) {
		plugin := &fakeRestoreVolumePlugin{
			fakeSnapshotPlugin: fakeSnapshotPlugin{caps: volume.Capabilities{CreateDeleteSnapshot: true, GetSnapshot: true}},
		}
		persistence, reg, _, cloneActor, tmpl := seedCloneActor(t, plugin)
		cloneActor.Status.SourceTagUid = "99999999-9999-4999-8999-999999999999"

		_, err := provisionActorVolumes(ctx, reg, persistence, persistence, cloneActor, tmpl)
		if code := apierror.Code(err); code != codes.FailedPrecondition {
			t.Fatalf("provisionActorVolumes error = %v (code %v), want FailedPrecondition", err, code)
		}
		if len(plugin.createVolCalls) != 0 {
			t.Errorf("CreateVolume called %d times, want 0", len(plugin.createVolCalls))
		}
	})
}

func TestCreateVolumeError(t *testing.T) {
	tests := []struct {
		name     string
		csiCode  codes.Code
		wantCode codes.Code
	}{
		{"NotFound", codes.NotFound, codes.FailedPrecondition},
		{"OutOfRange", codes.OutOfRange, codes.FailedPrecondition},
		{"InvalidArgument", codes.InvalidArgument, codes.FailedPrecondition},
		{"FailedPrecondition", codes.FailedPrecondition, codes.FailedPrecondition},
		{"Aborted", codes.Aborted, codes.Aborted},
		{"Unavailable", codes.Unavailable, codes.Unavailable},
		{"DeadlineExceeded", codes.DeadlineExceeded, codes.DeadlineExceeded},
		{"ResourceExhausted", codes.ResourceExhausted, codes.ResourceExhausted},
		{"Internal", codes.Internal, codes.Internal},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := createVolumeError("data", true, status.Error(tt.csiCode, "boom"))
			if got := status.Code(err); got != tt.wantCode {
				if apiCode := apierror.Code(err); apiCode != tt.wantCode {
					t.Errorf("createVolumeError(%v) code = %v (apierror %v), want %v", tt.csiCode, got, apiCode, tt.wantCode)
				}
			}
		})
	}
}

func TestCreateActor_SetsSourceTagUID(t *testing.T) {
	ctx := preview.ContextWithOptIn(context.Background())
	persistence := newTestPersistence(t)
	w, objects := newFinalizeWorkflow(persistence)
	plugin := &fakeRestoreVolumePlugin{
		fakeSnapshotPlugin: fakeSnapshotPlugin{caps: volume.Capabilities{CreateDeleteSnapshot: true, GetSnapshot: true}},
	}
	srcActor, tmpl := seedTagActorWithExternalVolumes(t, ctx, persistence, w, &plugin.fakeSnapshotPlugin)
	reg := &mockPluginRegistry{plugins: map[string]volume.VolumePluginControlPlane{
		"pd.csi.storage.gke.io": plugin,
	}}
	w.pluginRegistry = reg
	objects.Put(srcActor.GetStatus().GetSnapshots()[0].GetDurableSnapshot().GetObject().GetSnapshotUri(), "manifest.json", "ok")

	tag, err := w.TagActorSnapshot(ctx, tagToCreate(resources.ActorRefFromActor(srcActor), "v-clone"), nil)
	if err != nil {
		t.Fatalf("TagActorSnapshot: %v", err)
	}

	gates := preview.NewForTest(t, string(preview.GateExternalVolumes))
	svc := &ServiceImpl{store: persistence, gates: gates, pluginRegistry: reg}

	created, err := svc.CreateActor(ctx, &ateapi.Actor{
		Metadata:      &ateapi.ResourceMetadata{Atespace: "team-a", Name: "cloned-actor"},
		ActorTemplate: resources.ActorTemplateRefFromActorTemplate(tmpl).ToObjectRef(),
		SourceTag:     resources.TagRefFromTag(tag).ToObjectRef(),
	})
	if err != nil {
		t.Fatalf("CreateActor from tag: %v", err)
	}
	if created.GetStatus().GetSourceTagUid() != tag.GetMetadata().GetUid() {
		t.Errorf("Actor.status.source_tag_uid = %q, want %q", created.GetStatus().GetSourceTagUid(), tag.GetMetadata().GetUid())
	}
}
