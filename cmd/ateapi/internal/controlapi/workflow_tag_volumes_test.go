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
	"strings"
	"sync"
	"testing"
	"unicode/utf8"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/internal/resources"
	"go.ate.dev/substrate/internal/volume"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type fakeSnapshotPlugin struct {
	volume.VolumePluginControlPlane
	mu          sync.Mutex
	caps        volume.Capabilities
	createFunc  func(context.Context, volume.CreateSnapshotRequest) (volume.Snapshot, error)
	getFunc     func(context.Context, string) (volume.Snapshot, bool, error)
	deleteFunc  func(context.Context, string) error
	createCalls []volume.CreateSnapshotRequest
	deleteCalls []string
}

func (f *fakeSnapshotPlugin) ControllerCapabilities(context.Context) (volume.Capabilities, error) {
	return f.caps, nil
}

func (f *fakeSnapshotPlugin) CreateSnapshot(ctx context.Context, req volume.CreateSnapshotRequest) (volume.Snapshot, error) {
	f.mu.Lock()
	f.createCalls = append(f.createCalls, req)
	fn := f.createFunc
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx, req)
	}
	return volume.Snapshot{
		SnapshotID:     "csi-" + req.Name,
		SourceVolumeID: req.SourceVolumeID,
		ReadyToUse:     true,
		SizeBytes:      1024,
	}, nil
}

func (f *fakeSnapshotPlugin) GetSnapshot(ctx context.Context, id string) (volume.Snapshot, bool, error) {
	f.mu.Lock()
	fn := f.getFunc
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx, id)
	}
	return volume.Snapshot{SnapshotID: id, ReadyToUse: true, SizeBytes: 2048}, true, nil
}

func (f *fakeSnapshotPlugin) DeleteSnapshot(ctx context.Context, id string) error {
	f.mu.Lock()
	f.deleteCalls = append(f.deleteCalls, id)
	fn := f.deleteFunc
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx, id)
	}
	return nil
}

func seedTagActorWithExternalVolumes(t *testing.T, ctx context.Context, persistence store.Interface, w *ActorWorkflow, plugin *fakeSnapshotPlugin) (*ateapi.Actor, *ateapi.ActorTemplate) {
	t.Helper()
	w.pluginRegistry = &mockPluginRegistry{plugins: map[string]volume.VolumePluginControlPlane{
		"pd.csi.storage.gke.io": plugin,
	}}
	if _, err := persistence.CreateCSIDriver(ctx, &ateapi.CsiDriver{
		Metadata:   &ateapi.ResourceMetadata{Name: "pd-driver"},
		DriverName: "pd.csi.storage.gke.io",
	}); err != nil {
		t.Fatalf("CreateCSIDriver: %v", err)
	}
	if _, err := persistence.CreateExternalVolumeClass(ctx, &ateapi.ExternalVolumeClass{
		Metadata: &ateapi.ResourceMetadata{Name: "pd-standard"},
		Csi:      &ateapi.CsiExternalVolumeClass{CsiDriver: &ateapi.ObjectRef{Name: "pd-driver"}},
	}); err != nil {
		t.Fatalf("CreateExternalVolumeClass: %v", err)
	}
	if _, err := persistence.CreateAtespace(ctx, &ateapi.Atespace{
		Metadata: &ateapi.ResourceMetadata{Name: "team-a"},
	}); err != nil {
		t.Fatalf("CreateAtespace: %v", err)
	}
	tmpl, err := persistence.CreateActorTemplate(ctx, &ateapi.ActorTemplate{
		Metadata: &ateapi.ResourceMetadata{Atespace: "team-a", Name: "vol-tmpl"},
		Volumes: []*ateapi.Volume{
			{
				Name: "data",
				External: &ateapi.ExternalVolumeSource{
					Template: &ateapi.ExternalVolumeTemplate{
						ExternalVolumeClass: &ateapi.ObjectRef{Name: "pd-standard"},
					},
					SnapshotOnTag: true,
				},
			},
			{
				Name: "cache",
				External: &ateapi.ExternalVolumeSource{
					Template: &ateapi.ExternalVolumeTemplate{
						ExternalVolumeClass: &ateapi.ObjectRef{Name: "pd-standard"},
					},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateActorTemplate: %v", err)
	}
	volData, err := persistence.CreateExternalVolume(ctx, &ateapi.ExternalVolume{
		Metadata: &ateapi.ResourceMetadata{Atespace: "team-a", Name: "vol-data"},
		Status: &ateapi.ExternalVolumeStatus{
			Csi: &ateapi.CsiVolumeStatus{DriverName: "pd.csi.storage.gke.io", VolumeId: "csi-vol-data"},
		},
	})
	if err != nil {
		t.Fatalf("CreateExternalVolume(data): %v", err)
	}
	volCache, err := persistence.CreateExternalVolume(ctx, &ateapi.ExternalVolume{
		Metadata: &ateapi.ResourceMetadata{Atespace: "team-a", Name: "vol-cache"},
		Status: &ateapi.ExternalVolumeStatus{
			Csi: &ateapi.CsiVolumeStatus{DriverName: "pd.csi.storage.gke.io", VolumeId: "csi-vol-cache"},
		},
	})
	if err != nil {
		t.Fatalf("CreateExternalVolume(cache): %v", err)
	}
	actor, err := persistence.CreateActor(ctx, &ateapi.Actor{
		Metadata:      &ateapi.ResourceMetadata{Atespace: "team-a", Name: "actor-1"},
		ActorTemplate: resources.ActorTemplateRefFromActorTemplate(tmpl).ToObjectRef(),
		Status: &ateapi.ActorStatus{
			State:                  ateapi.ActorState_ACTOR_STATE_SUSPENDED,
			LastAssignedGeneration: 1,
			ExternalVolumes: []*ateapi.ActorExternalVolume{
				{Name: "data", ExternalVolume: &ateapi.ObjectRef{Atespace: volData.GetMetadata().GetAtespace(), Name: volData.GetMetadata().GetName()}},
				{Name: "cache", ExternalVolume: &ateapi.ObjectRef{Atespace: volCache.GetMetadata().GetAtespace(), Name: volCache.GetMetadata().GetName()}},
			},
			Snapshots: []*ateapi.Snapshot{{
				Generation:       1,
				ActorTemplateUid: tmpl.GetMetadata().GetUid(),
				Owner:            ateapi.SnapshotOwner_SNAPSHOT_OWNER_ACTOR,
				Fidelity:         ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY,
				DurableSnapshot: &ateapi.SnapshotStorage{
					State:  ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED,
					Object: &ateapi.ObjectSnapshot{SnapshotUri: "gs://bucket/atespaces/team-a/actors/actor-1/snapshots/1"},
				},
			}},
		},
	})
	if err != nil {
		t.Fatalf("CreateActor: %v", err)
	}
	return actor, tmpl
}

func TestTagActorSnapshot_ExternalVolumes(t *testing.T) {
	ctx := context.Background()

	t.Run("default snapshot_on_tag captures unready then refreshes to ready", func(t *testing.T) {
		persistence := newTestPersistence(t)
		w, objects := newFinalizeWorkflow(persistence)
		plugin := &fakeSnapshotPlugin{
			caps: volume.Capabilities{CreateDeleteSnapshot: true, GetSnapshot: true},
			createFunc: func(_ context.Context, req volume.CreateSnapshotRequest) (volume.Snapshot, error) {
				return volume.Snapshot{SnapshotID: "csi-snap-1", SourceVolumeID: req.SourceVolumeID, ReadyToUse: false}, nil
			},
			getFunc: func(_ context.Context, id string) (volume.Snapshot, bool, error) {
				return volume.Snapshot{SnapshotID: id, ReadyToUse: true, SizeBytes: 4096}, true, nil
			},
		}
		actor, _ := seedTagActorWithExternalVolumes(t, ctx, persistence, w, plugin)
		objects.Put(actor.GetStatus().GetSnapshots()[0].GetDurableSnapshot().GetObject().GetSnapshotUri(), "manifest.json", "ok")

		tag, err := w.TagActorSnapshot(ctx, tagToCreate(resources.ActorRefFromActor(actor), "v1"), nil)
		if err != nil {
			t.Fatalf("TagActorSnapshot: %v", err)
		}
		if len(tag.GetStatus().GetExternalVolumeSnapshots()) != 1 {
			t.Fatalf("tag external_volume_snapshots = %d, want 1", len(tag.GetStatus().GetExternalVolumeSnapshots()))
		}
		if tag.GetStatus().GetReadyToUse() {
			t.Errorf("tag ready_to_use = true while CSI snapshot is unready, want false")
		}

		// Refresh via refreshTagVolumeSnapshots marks both snapshot and tag ready.
		refreshed, err := refreshTagVolumeSnapshots(ctx, w.pluginRegistry, persistence, tag)
		if err != nil {
			t.Fatalf("refreshTagVolumeSnapshots: %v", err)
		}
		if !refreshed.GetStatus().GetReadyToUse() {
			t.Errorf("refreshed tag ready_to_use = false, want true")
		}
		snaps, err := persistence.ListExternalVolumeSnapshotsByTag(ctx, resources.TagRefFromTag(tag), tag.GetMetadata().GetUid())
		if err != nil || len(snaps) != 1 || !snaps[0].GetStatus().GetReadyToUse() || snaps[0].GetStatus().GetRestoreSizeBytes() != 4096 {
			t.Errorf("stored snapshot after refresh = %v, %v; want ReadyToUse=true, RestoreSizeBytes=4096", snaps, err)
		}
	})

	t.Run("override external_volumes and driver without GetSnapshot marks ready immediately", func(t *testing.T) {
		persistence := newTestPersistence(t)
		w, objects := newFinalizeWorkflow(persistence)
		plugin := &fakeSnapshotPlugin{
			caps: volume.Capabilities{CreateDeleteSnapshot: true},
			createFunc: func(_ context.Context, req volume.CreateSnapshotRequest) (volume.Snapshot, error) {
				return volume.Snapshot{SnapshotID: "csi-snap-cache", SourceVolumeID: req.SourceVolumeID, ReadyToUse: false}, nil
			},
		}
		actor, _ := seedTagActorWithExternalVolumes(t, ctx, persistence, w, plugin)
		objects.Put(actor.GetStatus().GetSnapshots()[0].GetDurableSnapshot().GetObject().GetSnapshotUri(), "manifest.json", "ok")

		tag, err := w.TagActorSnapshot(ctx, tagToCreate(resources.ActorRefFromActor(actor), "v-cache"), []string{"cache"})
		if err != nil {
			t.Fatalf("TagActorSnapshot: %v", err)
		}
		if !tag.GetStatus().GetReadyToUse() {
			t.Errorf("tag ready_to_use = false for driver without GetSnapshot/ListSnapshots, want true")
		}
		if len(plugin.createCalls) != 1 || plugin.createCalls[0].SourceVolumeID != "csi-vol-cache" {
			t.Errorf("CreateSnapshot calls = %+v, want 1 call for csi-vol-cache", plugin.createCalls)
		}
	})

	t.Run("CreateSnapshot failure records Tag.status.error_message", func(t *testing.T) {
		persistence := newTestPersistence(t)
		w, objects := newFinalizeWorkflow(persistence)
		plugin := &fakeSnapshotPlugin{
			caps: volume.Capabilities{CreateDeleteSnapshot: true},
			createFunc: func(context.Context, volume.CreateSnapshotRequest) (volume.Snapshot, error) {
				return volume.Snapshot{}, status.Error(codes.Internal, "csi snapshot boom")
			},
		}
		actor, _ := seedTagActorWithExternalVolumes(t, ctx, persistence, w, plugin)
		objects.Put(actor.GetStatus().GetSnapshots()[0].GetDurableSnapshot().GetObject().GetSnapshotUri(), "manifest.json", "ok")

		if _, err := w.TagActorSnapshot(ctx, tagToCreate(resources.ActorRefFromActor(actor), "v-fail"), nil); err == nil {
			t.Fatal("TagActorSnapshot succeeded, want error")
		}
		stored, err := persistence.GetTag(ctx, resources.TagRef{Atespace: "team-a", Name: "v-fail"})
		if err != nil {
			t.Fatalf("GetTag: %v", err)
		}
		if !strings.Contains(stored.GetStatus().GetErrorMessage(), "csi snapshot boom") {
			t.Errorf("tag error_message = %q, want it to contain %q", stored.GetStatus().GetErrorMessage(), "csi snapshot boom")
		}
	})
}

func TestDeleteTag_ExternalVolumeSnapshots(t *testing.T) {
	ctx := context.Background()

	t.Run("releases snapshots and deletes tag, retrying after DeleteSnapshot error clears error_message", func(t *testing.T) {
		persistence := newTestPersistence(t)
		w, objects := newFinalizeWorkflow(persistence)
		failOnce := true
		plugin := &fakeSnapshotPlugin{
			caps: volume.Capabilities{CreateDeleteSnapshot: true, GetSnapshot: true},
			deleteFunc: func(_ context.Context, _ string) error {
				if failOnce {
					failOnce = false
					return status.Error(codes.Unavailable, "csi unavailable")
				}
				return nil
			},
		}
		actor, _ := seedTagActorWithExternalVolumes(t, ctx, persistence, w, plugin)
		objects.Put(actor.GetStatus().GetSnapshots()[0].GetDurableSnapshot().GetObject().GetSnapshotUri(), "manifest.json", "ok")

		tag, err := w.TagActorSnapshot(ctx, tagToCreate(resources.ActorRefFromActor(actor), "v-del"), nil)
		if err != nil {
			t.Fatalf("TagActorSnapshot: %v", err)
		}
		tagRef := resources.TagRefFromTag(tag)

		// First DeleteTag fails on DeleteSnapshot and records error_message.
		if _, err := w.DeleteTag(ctx, tagRef, store.Precondition{}); err == nil {
			t.Fatal("first DeleteTag succeeded, want error")
		}
		failed, err := persistence.GetTag(ctx, tagRef)
		if err != nil {
			t.Fatalf("GetTag after failed delete: %v", err)
		}
		if !strings.Contains(failed.GetStatus().GetErrorMessage(), "csi unavailable") {
			t.Errorf("error_message = %q, want it to contain csi unavailable", failed.GetStatus().GetErrorMessage())
		}

		// Retry succeeds and deletes both snapshot rows and tag.
		if _, err := w.DeleteTag(ctx, tagRef, store.Precondition{}); err != nil {
			t.Fatalf("retry DeleteTag: %v", err)
		}
		if _, err := persistence.GetTag(ctx, tagRef); !errors.Is(err, store.ErrNotFound) {
			t.Errorf("GetTag after retry = %v, want ErrNotFound", err)
		}
		snaps, err := persistence.ListExternalVolumeSnapshotsByTag(ctx, tagRef, tag.GetMetadata().GetUid())
		if err != nil || len(snaps) != 0 {
			t.Errorf("snapshots remaining after DeleteTag = %v, %v; want empty", snaps, err)
		}
	})

	t.Run("pending snapshot recovery treats ResourceExhausted as final and deletes row", func(t *testing.T) {
		persistence := newTestPersistence(t)
		w, objects := newFinalizeWorkflow(persistence)
		plugin := &fakeSnapshotPlugin{
			caps: volume.Capabilities{CreateDeleteSnapshot: true},
			createFunc: func(context.Context, volume.CreateSnapshotRequest) (volume.Snapshot, error) {
				return volume.Snapshot{}, status.Error(codes.ResourceExhausted, "quota exceeded")
			},
		}
		actor, _ := seedTagActorWithExternalVolumes(t, ctx, persistence, w, plugin)
		objects.Put(actor.GetStatus().GetSnapshots()[0].GetDurableSnapshot().GetObject().GetSnapshotUri(), "manifest.json", "ok")

		if _, err := w.TagActorSnapshot(ctx, tagToCreate(resources.ActorRefFromActor(actor), "v-quota"), nil); err == nil {
			t.Fatal("TagActorSnapshot succeeded, want error")
		}
		tagRef := resources.TagRef{Atespace: "team-a", Name: "v-quota"}
		if _, err := w.DeleteTag(ctx, tagRef, store.Precondition{}); err != nil {
			t.Fatalf("DeleteTag after ResourceExhausted recovery: %v", err)
		}
		if _, err := persistence.GetTag(ctx, tagRef); !errors.Is(err, store.ErrNotFound) {
			t.Errorf("GetTag after DeleteTag = %v, want ErrNotFound", err)
		}
	})
}

func TestRefreshVolumeSnapshotReadiness_VersionConflictRereads(t *testing.T) {
	ctx := context.Background()
	persistence := newTestPersistence(t)
	w, objects := newFinalizeWorkflow(persistence)
	plugin := &fakeSnapshotPlugin{
		caps: volume.Capabilities{CreateDeleteSnapshot: true, GetSnapshot: true},
		createFunc: func(_ context.Context, req volume.CreateSnapshotRequest) (volume.Snapshot, error) {
			return volume.Snapshot{SnapshotID: "csi-snap-race", SourceVolumeID: req.SourceVolumeID, ReadyToUse: false}, nil
		},
		getFunc: func(_ context.Context, id string) (volume.Snapshot, bool, error) {
			return volume.Snapshot{SnapshotID: id, ReadyToUse: true, SizeBytes: 1024}, true, nil
		},
	}
	actor, _ := seedTagActorWithExternalVolumes(t, ctx, persistence, w, plugin)
	objects.Put(actor.GetStatus().GetSnapshots()[0].GetDurableSnapshot().GetObject().GetSnapshotUri(), "manifest.json", "ok")

	tag, err := w.TagActorSnapshot(ctx, tagToCreate(resources.ActorRefFromActor(actor), "v-race"), nil)
	if err != nil {
		t.Fatalf("TagActorSnapshot: %v", err)
	}
	snaps, err := persistence.ListExternalVolumeSnapshotsByTag(ctx, resources.TagRefFromTag(tag), tag.GetMetadata().GetUid())
	if err != nil || len(snaps) != 1 {
		t.Fatalf("ListExternalVolumeSnapshotsByTag: %v, %v", snaps, err)
	}
	staleSnap := snaps[0]
	snapRef := resources.ExternalVolumeSnapshotRefFromExternalVolumeSnapshot(staleSnap)

	// Simulate another caller winning the update first.
	if _, err := persistence.UpdateExternalVolumeSnapshot(ctx, snapRef, store.PreconditionFrom(staleSnap), func(toUpdate *ateapi.ExternalVolumeSnapshot) error {
		toUpdate.Status.ReadyToUse = true
		return nil
	}); err != nil {
		t.Fatalf("winning UpdateExternalVolumeSnapshot: %v", err)
	}

	// Loser calling refresh with staleSnap hits ErrVersionConflict and must re-read ReadyToUse=true.
	got, err := refreshVolumeSnapshotReadiness(ctx, w.pluginRegistry, persistence, staleSnap)
	if err != nil {
		t.Fatalf("refreshVolumeSnapshotReadiness: %v", err)
	}
	if !got.GetStatus().GetReadyToUse() {
		t.Errorf("refreshed snapshot after ErrVersionConflict has ReadyToUse=false, want true")
	}
}

func TestTruncateTagErrorMessage_UTF8Boundary(t *testing.T) {
	// Place a 3-byte UTF-8 rune ("€") straddling byte 4096.
	msg := strings.Repeat("a", maxTagErrorMessageBytes-1) + "€€"
	got := truncateTagErrorMessage(errors.New(msg))
	if len(got) > maxTagErrorMessageBytes {
		t.Errorf("len(got) = %d, want <= %d", len(got), maxTagErrorMessageBytes)
	}
	if !utf8.ValidString(got) {
		t.Errorf("truncated error message is not valid UTF-8")
	}
}

func TestValidateSnapshotCapableTemplateVolumes(t *testing.T) {
	ctx := context.Background()
	persistence := newTestPersistence(t)
	w, _ := newFinalizeWorkflow(persistence)

	plugin := &fakeSnapshotPlugin{caps: volume.Capabilities{CreateDeleteSnapshot: false}}
	_, tmpl := seedTagActorWithExternalVolumes(t, ctx, persistence, w, plugin)

	if err := validateSnapshotCapableTemplateVolumes(ctx, w.pluginRegistry, persistence, tmpl); err == nil {
		t.Fatal("validateSnapshotCapableTemplateVolumes succeeded without CREATE_DELETE_SNAPSHOT, want error")
	}

	plugin.caps.CreateDeleteSnapshot = true
	if err := validateSnapshotCapableTemplateVolumes(ctx, w.pluginRegistry, persistence, tmpl); err != nil {
		t.Fatalf("validateSnapshotCapableTemplateVolumes with CREATE_DELETE_SNAPSHOT: %v", err)
	}
}
