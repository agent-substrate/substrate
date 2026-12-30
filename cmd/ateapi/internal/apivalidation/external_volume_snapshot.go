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
	"context"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/preview"
	"k8s.io/apimachinery/pkg/api/operation"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

func ValidateGetExternalVolumeSnapshotRequest(ctx context.Context, gates *preview.Gates, req *ateapi.GetExternalVolumeSnapshotRequest) field.ErrorList {
	op := MakeCreateOp(ctx, gates)
	return Validate_GetExternalVolumeSnapshotRequest(ctx, op, nil, req, nil)
}

func ValidateListExternalVolumeSnapshotsRequest(ctx context.Context, gates *preview.Gates, req *ateapi.ListExternalVolumeSnapshotsRequest) field.ErrorList {
	op := MakeCreateOp(ctx, gates)
	return Validate_ListExternalVolumeSnapshotsRequest(ctx, op, nil, req, nil)
}

// ValidateExternalVolumeSnapshot checks a snapshot the server is about to
// create.
func ValidateExternalVolumeSnapshot(ctx context.Context, gates *preview.Gates, snap *ateapi.ExternalVolumeSnapshot) field.ErrorList {
	op := MakeCreateOp(ctx, gates)
	return Validate_ExternalVolumeSnapshot(ctx, op, nil, snap, nil)
}

// ValidateExternalVolumeSnapshotUpdate checks newVal as an update of oldVal.
// Values that did not change are not re-validated.
func ValidateExternalVolumeSnapshotUpdate(ctx context.Context, gates *preview.Gates, newVal, oldVal *ateapi.ExternalVolumeSnapshot) field.ErrorList {
	op := MakeUpdateOp(ctx, gates)
	return Validate_ExternalVolumeSnapshot(ctx, op, nil, newVal, oldVal)
}

// ValidateCustom_ExternalVolumeSnapshot checks cross-field rules on
// ExternalVolumeSnapshot: source_external_volume is required for MANAGED
// snapshots (and forbidden for UNMANAGED), and atespaces on
// source_external_volume and status.owner.tag must match metadata.atespace.
func ValidateCustom_ExternalVolumeSnapshot(_ context.Context, op operation.Operation, fldPath *field.Path, snap, oldSnap *ateapi.ExternalVolumeSnapshot) field.ErrorList {
	update := op.Type == operation.Update
	atespace := snap.GetMetadata().GetAtespace()
	mode := snap.GetStatus().GetManagementMode()
	srcVol := snap.GetSourceExternalVolume()
	var errs field.ErrorList

	switch mode {
	case ateapi.ExternalVolumeManagementMode_EXTERNAL_VOLUME_MANAGEMENT_MODE_MANAGED:
		if srcVol == nil && !(update && oldSnap.GetSourceExternalVolume() == nil && oldSnap.GetStatus().GetManagementMode() == mode) {
			errs = append(errs, field.Required(fldPath.Child("source_external_volume"), "required for MANAGED snapshots"))
		}
	case ateapi.ExternalVolumeManagementMode_EXTERNAL_VOLUME_MANAGEMENT_MODE_UNMANAGED:
		if srcVol != nil && !(update && oldSnap.GetSourceExternalVolume() != nil && oldSnap.GetStatus().GetManagementMode() == mode) {
			errs = append(errs, field.Forbidden(fldPath.Child("source_external_volume"), "must not be set for UNMANAGED snapshots"))
		}
	}

	if atespace != "" && srcVol.GetAtespace() != "" && srcVol.GetAtespace() != atespace {
		if !(update && atespace == oldSnap.GetMetadata().GetAtespace() && srcVol.GetAtespace() == oldSnap.GetSourceExternalVolume().GetAtespace()) {
			errs = append(errs, field.Invalid(fldPath.Child("source_external_volume", "atespace"), srcVol.GetAtespace(), "must match metadata.atespace"))
		}
	}

	tagAtespace := snap.GetStatus().GetOwner().GetTag().GetAtespace()
	if atespace != "" && tagAtespace != "" && tagAtespace != atespace {
		if !(update && atespace == oldSnap.GetMetadata().GetAtespace() && tagAtespace == oldSnap.GetStatus().GetOwner().GetTag().GetAtespace()) {
			errs = append(errs, field.Invalid(fldPath.Child("status", "owner", "tag", "atespace"), tagAtespace, "must match metadata.atespace"))
		}
	}

	return errs
}

func ValidateCustom_CsiVolumeSnapshotStatus_SnapshotId(ctx context.Context, op operation.Operation, fldPath *field.Path, value, oldValue *string) field.ErrorList {
	if value == nil || *value == "" {
		return nil
	}
	return ValidateCSIVolumeID(ctx, op, fldPath, value, oldValue)
}

// ValidateCustom_ExternalVolumeSnapshotStatus checks cross-field rules on
// ExternalVolumeSnapshotStatus:
//   - MANAGED snapshots require owner and source_external_volume_uid;
//     UNMANAGED snapshots forbid them.
//   - ready_to_use and restore_size_bytes > 0 require csi.snapshot_id.
func ValidateCustom_ExternalVolumeSnapshotStatus(_ context.Context, op operation.Operation, fldPath *field.Path, status, oldStatus *ateapi.ExternalVolumeSnapshotStatus) field.ErrorList {
	update := op.Type == operation.Update
	mode := status.GetManagementMode()
	oldMode := oldStatus.GetManagementMode()
	var errs field.ErrorList

	switch mode {
	case ateapi.ExternalVolumeManagementMode_EXTERNAL_VOLUME_MANAGEMENT_MODE_MANAGED:
		if status.GetOwner() == nil && !(update && oldStatus.GetOwner() == nil && oldMode == mode) {
			errs = append(errs, field.Required(fldPath.Child("owner"), "required for MANAGED snapshots"))
		}
		if status.GetSourceExternalVolumeUid() == "" && !(update && oldStatus.GetSourceExternalVolumeUid() == "" && oldMode == mode) {
			errs = append(errs, field.Required(fldPath.Child("source_external_volume_uid"), "required for MANAGED snapshots"))
		}
	case ateapi.ExternalVolumeManagementMode_EXTERNAL_VOLUME_MANAGEMENT_MODE_UNMANAGED:
		if status.GetOwner() != nil && !(update && oldStatus.GetOwner() != nil && oldMode == mode) {
			errs = append(errs, field.Forbidden(fldPath.Child("owner"), "must not be set for UNMANAGED snapshots"))
		}
		if status.GetSourceExternalVolumeUid() != "" && !(update && oldStatus.GetSourceExternalVolumeUid() != "" && oldMode == mode) {
			errs = append(errs, field.Forbidden(fldPath.Child("source_external_volume_uid"), "must not be set for UNMANAGED snapshots"))
		}
	}

	id, oldID := status.GetCsi().GetSnapshotId(), oldStatus.GetCsi().GetSnapshotId()
	if id == "" && status.GetReadyToUse() && !(update && oldID == "" && oldStatus.GetReadyToUse()) {
		errs = append(errs, field.Forbidden(fldPath.Child("ready_to_use"), "may not be set without csi.snapshot_id"))
	}
	size := status.GetRestoreSizeBytes()
	if id == "" && size > 0 && !(update && oldID == "" && size == oldStatus.GetRestoreSizeBytes()) {
		errs = append(errs, field.Forbidden(fldPath.Child("restore_size_bytes"), "may not be set without csi.snapshot_id"))
	}
	return errs
}
