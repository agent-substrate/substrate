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
	"errors"
	"testing"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/cmd/ateapi/internal/store/storetest"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/preview"
	"go.ate.dev/substrate/internal/resources"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
)

// TestServiceImplExternalVolumeSnapshotValidation checks that ServiceImpl
// validates what it stores: the whole snapshot on create, and the change on
// update.
func TestServiceImplExternalVolumeSnapshotValidation(t *testing.T) {
	persistence, cleanup := storetest.SetupTestStore(t)
	t.Cleanup(cleanup)
	ctx := t.Context()
	svc := &ServiceImpl{store: persistence, gates: preview.NewForTest(t)}
	tag := storetest.MustCreateTag(t, ctx, persistence, &ateapi.Tag{
		Metadata: &ateapi.ResourceMetadata{Atespace: testAtespace, Name: "v1"},
		Scope:    ateapi.TagScope_TAG_SCOPE_ATESPACE,
		Status: &ateapi.TagStatus{Snapshot: newDurableSnapshot(1, ateapi.SnapshotOwner_SNAPSHOT_OWNER_TAG, ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY,
			"", "v1", "gs://bucket/atespaces/"+testAtespace+"/tags/v1", ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_PENDING)},
	})
	snapshot := func(volume string) *ateapi.ExternalVolumeSnapshot {
		return &ateapi.ExternalVolumeSnapshot{
			Metadata:             &ateapi.ResourceMetadata{Atespace: testAtespace, Name: "snap-" + volume},
			SourceExternalVolume: &ateapi.ObjectRef{Atespace: testAtespace, Name: "vol-" + volume},
			Status: &ateapi.ExternalVolumeSnapshotStatus{
				ManagementMode: ateapi.ExternalVolumeManagementMode_EXTERNAL_VOLUME_MANAGEMENT_MODE_MANAGED,
				Owner: &ateapi.TagOwnerRef{
					Tag:              resources.TagRefFromTag(tag).ToObjectRef(),
					TagUid:           tag.GetMetadata().GetUid(),
					SourceVolumeName: volume,
				},
				Csi: &ateapi.CsiVolumeSnapshotStatus{
					DriverName: "pd.csi.storage.gke.io",
				},
				SourceExternalVolumeUid: "22222222-2222-4222-8222-222222222222",
			},
		}
	}

	invalidDriver := snapshot("invalid-driver")
	invalidDriver.Status.Csi.DriverName = "Bad Driver!"
	invalidStatus := snapshot("invalid-status")
	invalidStatus.Status.ReadyToUse = true
	for _, invalid := range []*ateapi.ExternalVolumeSnapshot{invalidDriver, invalidStatus} {
		name := invalid.GetMetadata().GetName()
		if _, err := svc.CreateExternalVolumeSnapshot(ctx, invalid); apierror.Code(err) != codes.Internal {
			t.Errorf("CreateExternalVolumeSnapshot(%s) = %v, want Internal", name, err)
		}
		if _, err := svc.GetExternalVolumeSnapshot(ctx, resources.ExternalVolumeSnapshotRefFromExternalVolumeSnapshot(invalid)); !errors.Is(err, store.ErrNotFound) {
			t.Errorf("GetExternalVolumeSnapshot(%s) after an invalid create = %v, want ErrNotFound", name, err)
		}
	}

	created, err := svc.CreateExternalVolumeSnapshot(ctx, snapshot("data"))
	if err != nil {
		t.Fatalf("CreateExternalVolumeSnapshot failed: %v", err)
	}
	ref := resources.ExternalVolumeSnapshotRefFromExternalVolumeSnapshot(created)
	if _, err := svc.UpdateExternalVolumeSnapshot(ctx, ref, store.PreconditionFrom(created), func(toUpdate *ateapi.ExternalVolumeSnapshot) error {
		toUpdate.Status.Csi.SnapshotId = "snap\x7f"
		return nil
	}); apierror.Code(err) != codes.Internal {
		t.Errorf("UpdateExternalVolumeSnapshot with a control character in snapshot_id = %v, want Internal", err)
	}
	if got, err := svc.GetExternalVolumeSnapshot(ctx, ref); err != nil || !proto.Equal(got, created) {
		t.Errorf("a rejected update wrote: GetExternalVolumeSnapshot = %v, %v; want %v", got, err, created)
	}
	ready, err := svc.UpdateExternalVolumeSnapshot(ctx, ref, store.PreconditionFrom(created), func(toUpdate *ateapi.ExternalVolumeSnapshot) error {
		toUpdate.Status.Csi.SnapshotId = "snap-handle"
		toUpdate.Status.ReadyToUse = true
		toUpdate.Status.RestoreSizeBytes = 1024
		return nil
	})
	if err != nil {
		t.Fatalf("UpdateExternalVolumeSnapshot to ready failed: %v", err)
	}
	if ready.GetStatus().GetCsi().GetSnapshotId() != "snap-handle" {
		t.Errorf("updated snapshot = %v, want the handle recorded", ready)
	}

	for _, tc := range []struct {
		name   string
		mutate func(*ateapi.ExternalVolumeSnapshot)
	}{
		{
			name:   "ready back to false",
			mutate: func(s *ateapi.ExternalVolumeSnapshot) { s.Status.ReadyToUse = false },
		},
		{
			name:   "changing the handle",
			mutate: func(s *ateapi.ExternalVolumeSnapshot) { s.Status.Csi.SnapshotId = "other-handle" },
		},
		{
			name:   "dropping the status",
			mutate: func(s *ateapi.ExternalVolumeSnapshot) { s.Status = nil },
		},
		{
			name:   "changing driver_name",
			mutate: func(s *ateapi.ExternalVolumeSnapshot) { s.Status.Csi.DriverName = "other.csi.io" },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := svc.UpdateExternalVolumeSnapshot(ctx, ref, store.PreconditionFrom(ready), func(toUpdate *ateapi.ExternalVolumeSnapshot) error {
				tc.mutate(toUpdate)
				return nil
			}); apierror.Code(err) != codes.Internal {
				t.Errorf("UpdateExternalVolumeSnapshot(%s) = %v, want Internal", tc.name, err)
			}
		})
	}
}
