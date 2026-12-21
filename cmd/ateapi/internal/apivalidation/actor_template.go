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
	"go.ate.dev/substrate/internal/resources"
	"k8s.io/apimachinery/pkg/api/operation"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

func ValidateCreateActorTemplateRequest(ctx context.Context, gates *preview.Gates, req *ateapi.CreateActorTemplateRequest) field.ErrorList {
	// Call the generated validation.
	op := MakeCreateOp(ctx, gates)
	return Validate_CreateActorTemplateRequest(ctx, op, nil, req, nil)
}

func ValidateGetActorTemplateRequest(ctx context.Context, gates *preview.Gates, req *ateapi.GetActorTemplateRequest) field.ErrorList {
	// Call the generated validation.
	op := MakeCreateOp(ctx, gates)
	return Validate_GetActorTemplateRequest(ctx, op, nil, req, nil)
}

func ValidateListActorTemplatesRequest(ctx context.Context, gates *preview.Gates, req *ateapi.ListActorTemplatesRequest) field.ErrorList {
	// Call the generated validation.
	op := MakeCreateOp(ctx, gates)
	return Validate_ListActorTemplatesRequest(ctx, op, nil, req, nil)
}

func ValidateDeleteActorTemplateRequest(ctx context.Context, gates *preview.Gates, req *ateapi.DeleteActorTemplateRequest) field.ErrorList {
	// Call the generated validation.
	op := MakeCreateOp(ctx, gates)
	return Validate_DeleteActorTemplateRequest(ctx, op, nil, req, nil)
}

func ValidateActorTemplateUpdate(ctx context.Context, gates *preview.Gates, fldPath *field.Path, newVal, oldVal *ateapi.ActorTemplate) field.ErrorList {
	// Call the generated validation.
	op := MakeUpdateOp(ctx, gates)
	return Validate_ActorTemplate(ctx, op, fldPath, newVal, oldVal)
}

// ValidateCustom_CreateActorTemplateRequest_ActorTemplate holds the rules
// that span more than one field of a template.
func ValidateCustom_CreateActorTemplateRequest_ActorTemplate(_ context.Context, op operation.Operation, fldPath *field.Path, value, _ *ateapi.ActorTemplate) field.ErrorList {
	var errs field.ErrorList
	mode := value.GetSnapshotConfig().GetGoldenSnapshotConfig().GetMode()
	if mode == ateapi.GoldenSnapshotMode_GOLDEN_SNAPSHOT_MODE_RUNTIME {
		if enabled, _ := op.HasOption(string(preview.GateRuntimeGoldenSnapshots)); !enabled {
			errs = append(errs, field.Forbidden(fldPath.Child("snapshot_config", "golden_snapshot_config", "mode"),
				"requires the RuntimeGoldenSnapshots preview gate to be enabled on the server and the client to opt in to preview features (kubectl ate --preview, or the "+preview.Header+" header)"))
		}
		if fidelity := value.GetSnapshotConfig().GetPreferredFidelity(); fidelity != ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY && fidelity != ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_UNSPECIFIED {
			errs = append(errs, field.Invalid(fldPath.Child("snapshot_config", "preferred_fidelity"), fidelity.String(), "GOLDEN_SNAPSHOT_MODE_RUNTIME requires SNAPSHOT_FIDELITY_MEMORY"))
		}
	}
	if value.GetGoldenEgressPolicy() != nil && mode == ateapi.GoldenSnapshotMode_GOLDEN_SNAPSHOT_MODE_DISABLED {
		errs = append(errs, field.Forbidden(fldPath.Child("golden_egress_policy"), "requires golden snapshots to be enabled"))
	}
	declared := make(map[string]bool, len(value.GetVolumes()))
	for _, vol := range value.GetVolumes() {
		declared[vol.GetName()] = true
	}
	for i, ctr := range value.GetContainers() {
		for j, mount := range ctr.GetVolumeMounts() {
			name := mount.GetName()
			if name == "" {
				continue // required is enforced by tags
			}
			if !declared[name] {
				errs = append(errs, field.Invalid(
					fldPath.Child("containers").Index(i).Child("volume_mounts").Index(j).Child("name"),
					name, "must reference a volume declared in the template"))
			}
		}
	}
	return errs
}

func ValidateCustom_VolumeMount_MountPath(_ context.Context, _ operation.Operation, fldPath *field.Path, value, _ *string) field.ErrorList {
	return resources.ValidateMountPath(fldPath, *value)
}

// ValidateCustom_Container_VolumeMounts rejects mounts that nest under one
// another. Mount-path uniqueness is enforced by the list key.
func ValidateCustom_Container_VolumeMounts(_ context.Context, _ operation.Operation, fldPath *field.Path, value, _ []*ateapi.VolumeMount) field.ErrorList {
	paths := make([]string, len(value))
	for i, m := range value {
		paths[i] = m.GetMountPath()
	}
	return resources.ValidateNestedMountPaths(fldPath, paths)
}

// ValidateCustom_ActorMetadataItem_Field rejects ACTIVATION_UID unless the
// ActorActivationUIDMetadata preview gate is enabled for the request.
func ValidateCustom_ActorMetadataItem_Field(_ context.Context, op operation.Operation, fldPath *field.Path, value, _ *ateapi.ActorMetadataField) field.ErrorList {
	if *value != ateapi.ActorMetadataField_ACTOR_METADATA_FIELD_ACTIVATION_UID {
		return nil
	}
	if enabled, _ := op.HasOption(string(preview.GateActorActivationUIDMetadata)); enabled {
		return nil
	}
	return field.ErrorList{field.Forbidden(fldPath, "requires the "+string(preview.GateActorActivationUIDMetadata)+
		" preview gate and a client that opts in to preview features (kubectl ate --preview, or the "+preview.Header+" header)")}
}

func ValidateCustom_ActorMetadataItem_Path(_ context.Context, _ operation.Operation, fldPath *field.Path, value, _ *string) field.ErrorList {
	return resources.ValidateProjectedPath(fldPath, *value)
}

func ValidateCustom_TrustBundleDataSource_Path(_ context.Context, _ operation.Operation, fldPath *field.Path, value, _ *string) field.ErrorList {
	return resources.ValidateProjectedPath(fldPath, *value)
}

// ValidateCustom_SystemInfoVolumeSource_DataSources allows at most one
// actor_metadata entry and requires every projected file path to be unique
// across all data sources: atelet writes them in order into one tree, so a
// repeated path silently clobbers the earlier file.
func ValidateCustom_SystemInfoVolumeSource_DataSources(_ context.Context, _ operation.Operation, fldPath *field.Path, value, _ []*ateapi.SystemInfoDataSource) field.ErrorList {
	var errs field.ErrorList
	seen := sets.New[string]()
	sawMetadata := false
	for i, ds := range value {
		switch {
		case ds == nil:
		case ds.TrustBundle != nil:
			if seen.Has(ds.TrustBundle.Path) {
				errs = append(errs, field.Duplicate(fldPath.Index(i).Child("trust_bundle", "path"), ds.TrustBundle.Path))
			}
			seen.Insert(ds.TrustBundle.Path)
		case ds.ActorMetadata != nil:
			if sawMetadata {
				errs = append(errs, field.Forbidden(fldPath.Index(i).Child("actor_metadata"), "at most one actor_metadata entry may appear"))
			}
			sawMetadata = true
			for j, item := range ds.ActorMetadata.Items {
				if item == nil {
					continue
				}
				if seen.Has(item.Path) {
					errs = append(errs, field.Duplicate(fldPath.Index(i).Child("actor_metadata", "items").Index(j).Child("path"), item.Path))
				}
				seen.Insert(item.Path)
			}
		}
	}
	return errs
}

func ValidateCustom_ImageVolumeSource_Reference(_ context.Context, _ operation.Operation, fldPath *field.Path, value, _ *string) field.ErrorList {
	return resources.ValidatePinnedImage(fldPath, *value)
}

func ValidateCustom_Container_Image(_ context.Context, _ operation.Operation, fldPath *field.Path, value, _ *string) field.ErrorList {
	return resources.ValidatePinnedImage(fldPath, *value)
}

// ValidateCustom_SnapshotConfig_StorageLocation checks an ActorTemplate's
// snapshotConfig.storageLocation with resources.ValidateSnapshotLocation, so a
// bad location fails fast, and with resources.ValidateGCSLocationLength, so
// actors under it get locally minted tokens.
func ValidateCustom_SnapshotConfig_StorageLocation(_ context.Context, _ operation.Operation, fldPath *field.Path, value, _ *string) field.ErrorList {
	if err := resources.ValidateSnapshotLocation(*value); err != nil {
		return field.ErrorList{field.Invalid(fldPath, *value, err.Error())}
	}
	if err := resources.ValidateGCSLocationLength(*value); err != nil {
		return field.ErrorList{field.Invalid(fldPath, *value, err.Error())}
	}
	return nil
}

func ValidateCustom_Capabilities_Add(_ context.Context, _ operation.Operation, fldPath *field.Path, value, _ []string) field.ErrorList {
	return resources.ValidateAddCapabilities(fldPath, value)
}

func ValidateCustom_Capabilities_Drop(_ context.Context, _ operation.Operation, fldPath *field.Path, value, _ []string) field.ErrorList {
	return resources.ValidateDropCapabilities(fldPath, value)
}
