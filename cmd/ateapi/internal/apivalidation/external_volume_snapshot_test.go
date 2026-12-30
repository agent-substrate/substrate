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

package apivalidation

import (
	"strings"
	"testing"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/preview"
	"google.golang.org/protobuf/proto"
)

func validManagedExternalVolumeSnapshot() *ateapi.ExternalVolumeSnapshot {
	return &ateapi.ExternalVolumeSnapshot{
		Metadata: &ateapi.ResourceMetadata{
			Atespace: "team-a",
			Name:     "substrate-snap-1",
		},
		SourceExternalVolume: &ateapi.ObjectRef{
			Atespace: "team-a",
			Name:     "substrate-vol-1",
		},
		Status: &ateapi.ExternalVolumeSnapshotStatus{
			ManagementMode: ateapi.ExternalVolumeManagementMode_EXTERNAL_VOLUME_MANAGEMENT_MODE_MANAGED,
			Owner: &ateapi.TagOwnerRef{
				Tag:              &ateapi.ObjectRef{Atespace: "team-a", Name: "v1"},
				TagUid:           "11111111-1111-4111-8111-111111111111",
				SourceVolumeName: "workspace",
			},
			Csi: &ateapi.CsiVolumeSnapshotStatus{
				DriverName: "pd.csi.storage.gke.io",
			},
			SourceExternalVolumeUid: "22222222-2222-4222-8222-222222222222",
		},
	}
}

func TestValidateGetExternalVolumeSnapshotRequest(t *testing.T) {
	tests := []struct {
		name    string
		req     *ateapi.GetExternalVolumeSnapshotRequest
		wantErr string
	}{
		{
			name: "valid",
			req: &ateapi.GetExternalVolumeSnapshotRequest{
				ExternalVolumeSnapshot: &ateapi.ObjectRef{Atespace: "team-a", Name: "snap-1"},
			},
		},
		{
			name:    "missing ref",
			req:     &ateapi.GetExternalVolumeSnapshotRequest{},
			wantErr: "external_volume_snapshot",
		},
		{
			name: "missing atespace",
			req: &ateapi.GetExternalVolumeSnapshotRequest{
				ExternalVolumeSnapshot: &ateapi.ObjectRef{Name: "snap-1"},
			},
			wantErr: "external_volume_snapshot.atespace",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			errs := ValidateGetExternalVolumeSnapshotRequest(t.Context(), preview.NewForTest(t), tc.req)
			if tc.wantErr == "" {
				if len(errs) > 0 {
					t.Fatalf("unexpected errors: %v", errs)
				}
				return
			}
			if !strings.Contains(errs.ToAggregate().Error(), tc.wantErr) {
				t.Fatalf("errors = %v, want substring %q", errs, tc.wantErr)
			}
		})
	}
}

func TestValidateListExternalVolumeSnapshotsRequest(t *testing.T) {
	tests := []struct {
		name    string
		req     *ateapi.ListExternalVolumeSnapshotsRequest
		wantErr string
	}{
		{name: "global list", req: &ateapi.ListExternalVolumeSnapshotsRequest{}},
		{name: "atespace list", req: &ateapi.ListExternalVolumeSnapshotsRequest{Atespace: "team-a"}},
		{name: "invalid atespace", req: &ateapi.ListExternalVolumeSnapshotsRequest{Atespace: "Team-A"}, wantErr: "atespace"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			errs := ValidateListExternalVolumeSnapshotsRequest(t.Context(), preview.NewForTest(t), tc.req)
			if tc.wantErr == "" {
				if len(errs) > 0 {
					t.Fatalf("unexpected errors: %v", errs)
				}
				return
			}
			if !strings.Contains(errs.ToAggregate().Error(), tc.wantErr) {
				t.Fatalf("errors = %v, want substring %q", errs, tc.wantErr)
			}
		})
	}
}

func TestValidateExternalVolumeSnapshot(t *testing.T) {
	tests := []struct {
		name    string
		mutate  func(*ateapi.ExternalVolumeSnapshot)
		wantErr string
	}{
		{name: "valid pending managed"},
		{
			name: "valid ready managed",
			mutate: func(s *ateapi.ExternalVolumeSnapshot) {
				s.Status.Csi.SnapshotId = "projects/p/global/snapshots/snap-1"
				s.Status.ReadyToUse = true
				s.Status.RestoreSizeBytes = 1024
			},
		},
		{
			name: "valid unmanaged",
			mutate: func(s *ateapi.ExternalVolumeSnapshot) {
				s.SourceExternalVolume = nil
				s.Status.ManagementMode = ateapi.ExternalVolumeManagementMode_EXTERNAL_VOLUME_MANAGEMENT_MODE_UNMANAGED
				s.Status.Owner = nil
				s.Status.SourceExternalVolumeUid = ""
				s.Status.Csi.SnapshotId = "snap-ext-1"
				s.Status.ReadyToUse = true
			},
		},
		{
			name:    "managed missing source_external_volume",
			mutate:  func(s *ateapi.ExternalVolumeSnapshot) { s.SourceExternalVolume = nil },
			wantErr: "source_external_volume",
		},
		{
			name:    "managed missing owner",
			mutate:  func(s *ateapi.ExternalVolumeSnapshot) { s.Status.Owner = nil },
			wantErr: "status.owner",
		},
		{
			name:    "managed missing source_external_volume_uid",
			mutate:  func(s *ateapi.ExternalVolumeSnapshot) { s.Status.SourceExternalVolumeUid = "" },
			wantErr: "status.source_external_volume_uid",
		},
		{
			name: "source_external_volume atespace mismatch",
			mutate: func(s *ateapi.ExternalVolumeSnapshot) {
				s.SourceExternalVolume.Atespace = "team-b"
			},
			wantErr: "source_external_volume.atespace",
		},
		{
			name: "owner tag atespace mismatch",
			mutate: func(s *ateapi.ExternalVolumeSnapshot) {
				s.Status.Owner.Tag.Atespace = "team-b"
			},
			wantErr: "status.owner.tag.atespace",
		},
		{
			name:    "ready_to_use without snapshot_id",
			mutate:  func(s *ateapi.ExternalVolumeSnapshot) { s.Status.ReadyToUse = true },
			wantErr: "status.ready_to_use",
		},
		{
			name:    "restore_size_bytes without snapshot_id",
			mutate:  func(s *ateapi.ExternalVolumeSnapshot) { s.Status.RestoreSizeBytes = 1024 },
			wantErr: "status.restore_size_bytes",
		},
		{
			name:    "control char in snapshot_id",
			mutate:  func(s *ateapi.ExternalVolumeSnapshot) { s.Status.Csi.SnapshotId = "snap\x00" },
			wantErr: "status.csi.snapshot_id",
		},
		{
			name:    "whitespace in snapshot_id",
			mutate:  func(s *ateapi.ExternalVolumeSnapshot) { s.Status.Csi.SnapshotId = " snap " },
			wantErr: "status.csi.snapshot_id",
		},
		{
			name:    "invalid driver_name",
			mutate:  func(s *ateapi.ExternalVolumeSnapshot) { s.Status.Csi.DriverName = "Bad Driver!" },
			wantErr: "status.csi.driver_name",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			snap := validManagedExternalVolumeSnapshot()
			if tc.mutate != nil {
				tc.mutate(snap)
			}
			errs := ValidateExternalVolumeSnapshot(t.Context(), preview.NewForTest(t), snap)
			if tc.wantErr == "" {
				if len(errs) > 0 {
					t.Fatalf("unexpected errors: %v", errs)
				}
				return
			}
			if len(errs) == 0 || !strings.Contains(errs.ToAggregate().Error(), tc.wantErr) {
				t.Fatalf("errors = %v, want substring %q", errs, tc.wantErr)
			}
		})
	}
}

func TestValidateExternalVolumeSnapshotUpdate(t *testing.T) {
	pending := validManagedExternalVolumeSnapshot()
	captured := proto.CloneOf(pending)
	captured.Status.Csi.SnapshotId = "snap-handle"
	ready := proto.CloneOf(captured)
	ready.Status.ReadyToUse = true
	ready.Status.RestoreSizeBytes = 4096

	tests := []struct {
		name    string
		oldVal  *ateapi.ExternalVolumeSnapshot
		mutate  func(*ateapi.ExternalVolumeSnapshot)
		wantErr string
	}{
		{
			name:   "record snapshot_id and ready_to_use",
			oldVal: pending,
			mutate: func(s *ateapi.ExternalVolumeSnapshot) {
				s.Status.Csi.SnapshotId = "snap-handle"
				s.Status.ReadyToUse = true
				s.Status.RestoreSizeBytes = 4096
			},
		},
		{
			name:   "mark captured ready",
			oldVal: captured,
			mutate: func(s *ateapi.ExternalVolumeSnapshot) {
				s.Status.ReadyToUse = true
				s.Status.RestoreSizeBytes = 4096
			},
		},
		{
			name:    "ready_to_use back to false",
			oldVal:  ready,
			mutate:  func(s *ateapi.ExternalVolumeSnapshot) { s.Status.ReadyToUse = false },
			wantErr: "status.ready_to_use",
		},
		{
			name:    "modify snapshot_id",
			oldVal:  ready,
			mutate:  func(s *ateapi.ExternalVolumeSnapshot) { s.Status.Csi.SnapshotId = "other" },
			wantErr: "status.csi.snapshot_id",
		},
		{
			name:    "modify driver_name",
			oldVal:  pending,
			mutate:  func(s *ateapi.ExternalVolumeSnapshot) { s.Status.Csi.DriverName = "other.csi.io" },
			wantErr: "status.csi.driver_name",
		},
		{
			name:    "modify source_external_volume",
			oldVal:  pending,
			mutate:  func(s *ateapi.ExternalVolumeSnapshot) { s.SourceExternalVolume.Name = "other-vol" },
			wantErr: "source_external_volume",
		},
		{
			name:    "drop status",
			oldVal:  ready,
			mutate:  func(s *ateapi.ExternalVolumeSnapshot) { s.Status = nil },
			wantErr: "status",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			newVal := proto.CloneOf(tc.oldVal)
			tc.mutate(newVal)
			errs := ValidateExternalVolumeSnapshotUpdate(t.Context(), preview.NewForTest(t), newVal, tc.oldVal)
			if tc.wantErr == "" {
				if len(errs) > 0 {
					t.Fatalf("unexpected errors: %v", errs)
				}
				return
			}
			if len(errs) == 0 || !strings.Contains(errs.ToAggregate().Error(), tc.wantErr) {
				t.Fatalf("errors = %v, want substring %q", errs, tc.wantErr)
			}
		})
	}
}
