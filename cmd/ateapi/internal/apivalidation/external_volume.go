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
	"maps"
	"regexp"
	"slices"
	"strings"
	"unicode/utf8"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/preview"
	"go.ate.dev/substrate/internal/resources"
	"k8s.io/apimachinery/pkg/api/operation"
	validate "k8s.io/apimachinery/pkg/api/validate"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

// csiVolumeContextMaxBytes bounds a volume context, counting keys and values.
const csiVolumeContextMaxBytes = 1024

func ValidateCreateExternalVolumeRequest(ctx context.Context, gates *preview.Gates, req *ateapi.CreateExternalVolumeRequest) field.ErrorList {
	op := MakeCreateOp(ctx, gates)
	errs := Validate_CreateExternalVolumeRequest(ctx, op, nil, req, nil)
	if ev := req.GetExternalVolume(); ev != nil {
		if ev.GetTemplate() == nil {
			errs = append(errs, field.Required(field.NewPath("external_volume", "template"), "template is required when creating an ExternalVolume"))
		}
		if ev.GetAccessMode() == ateapi.ExternalVolumeAccessMode_EXTERNAL_VOLUME_ACCESS_MODE_READ_WRITE_MANY {
			errs = append(errs, field.Invalid(field.NewPath("external_volume", "access_mode"), ev.GetAccessMode().String(), "READ_WRITE_MANY is not yet supported"))
		}
	}
	return errs
}

func ValidateDeleteExternalVolumeRequest(ctx context.Context, gates *preview.Gates, req *ateapi.DeleteExternalVolumeRequest) field.ErrorList {
	op := MakeCreateOp(ctx, gates)
	return Validate_DeleteExternalVolumeRequest(ctx, op, nil, req, nil)
}

func ValidateGetExternalVolumeRequest(ctx context.Context, gates *preview.Gates, req *ateapi.GetExternalVolumeRequest) field.ErrorList {
	op := MakeCreateOp(ctx, gates)
	return Validate_GetExternalVolumeRequest(ctx, op, nil, req, nil)
}

func ValidateListExternalVolumesRequest(ctx context.Context, gates *preview.Gates, req *ateapi.ListExternalVolumesRequest) field.ErrorList {
	op := MakeCreateOp(ctx, gates)
	return Validate_ListExternalVolumesRequest(ctx, op, nil, req, nil)
}

func ValidateListUsableExternalVolumesRequest(ctx context.Context, gates *preview.Gates, req *ateapi.ListUsableExternalVolumesRequest) field.ErrorList {
	op := MakeCreateOp(ctx, gates)
	return Validate_ListUsableExternalVolumesRequest(ctx, op, nil, req, nil)
}

// csiVolumeIDPattern is the pattern of the ate-volume-storage-id format.
// validation-gen declares a format's pattern only for types it generates
// code for.
var csiVolumeIDPattern = regexp.MustCompile(`^[^\x00-\x08\x0B\x0C\x0E-\x1F\x7F-\x9F]*$`)

// ValidateCSIVolume checks a CsiVolumeStatus the server is about to store against
// the rules on the message.
//
// TODO: replace with the generated Validate_CsiVolume once a request carries
// a CsiVolumeStatus. validation-gen generates no code for the type until then.
func ValidateCSIVolume(ctx context.Context, fldPath *field.Path, csi *ateapi.CsiVolumeStatus) field.ErrorList {
	op := operation.Operation{Type: operation.Create}
	var errs field.ErrorList

	id, idPath := csi.GetVolumeId(), fldPath.Child("volume_id")
	switch {
	case id == "":
		errs = append(errs, field.Required(idPath, ""))
	case len(id) > 256:
		errs = append(errs, field.TooLong(idPath, nil, 256))
	case !csiVolumeIDPattern.MatchString(id):
		errs = append(errs, field.Invalid(idPath, id, "must not contain control characters"))
	default:
		errs = append(errs, ValidateCSIVolumeID(ctx, op, idPath, &id, nil)...)
	}

	driver, driverPath := csi.GetDriverName(), fldPath.Child("driver_name")
	switch {
	case driver == "":
		errs = append(errs, field.Required(driverPath, ""))
	case utf8.RuneCountInString(driver) > 63:
		errs = append(errs, field.TooLong(driverPath, nil, 63))
	default:
		errs = append(errs, validate.LongName(ctx, op, driverPath, &driver, nil)...)
	}

	volumeContext, contextPath := csi.GetVolumeContext(), fldPath.Child("volume_context")
	if len(volumeContext) > 16 {
		errs = append(errs, field.TooMany(contextPath, len(volumeContext), 16))
	}
	for _, k := range slices.Sorted(maps.Keys(volumeContext)) {
		switch {
		case k == "":
			errs = append(errs, field.Invalid(contextPath, k, "keys must not be empty"))
		case len(k) > 128:
			errs = append(errs, field.TooLong(contextPath, nil, 128))
		}
		if len(volumeContext[k]) > 256 {
			errs = append(errs, field.TooLong(contextPath.Key(k), nil, 256))
		}
	}
	errs = append(errs, ValidateCSIVolumeContext(ctx, op, contextPath, volumeContext, nil)...)

	mountOptions, mountPath := csi.GetMountOptions(), fldPath.Child("mount_options")
	if len(mountOptions) > 16 {
		errs = append(errs, field.TooMany(mountPath, len(mountOptions), 16))
	}
	for i, opt := range mountOptions {
		switch {
		case opt == "":
			errs = append(errs, field.TooShort(mountPath.Index(i), opt, 1))
		case len(opt) > 256:
			errs = append(errs, field.TooLong(mountPath.Index(i), nil, 256))
		}
	}
	return append(errs, resources.ValidateMountOptions(mountPath, mountOptions)...)
}

func ValidateCustom_CsiVolumeStatus_VolumeId(ctx context.Context, op operation.Operation, fldPath *field.Path, value, oldValue *string) field.ErrorList {
	return ValidateCSIVolumeID(ctx, op, fldPath, value, oldValue)
}

func ValidateCustom_CsiVolumeStatus_VolumeContext(ctx context.Context, op operation.Operation, fldPath *field.Path, value, oldValue map[string]string) field.ErrorList {
	return ValidateCSIVolumeContext(ctx, op, fldPath, value, oldValue)
}

func ValidateCustom_CsiVolumeStatus_MountOptions(_ context.Context, _ operation.Operation, fldPath *field.Path, value, _ []string) field.ErrorList {
	return resources.ValidateMountOptions(fldPath, value)
}

// ValidateCSIVolumeID is the custom validation of CsiVolumeStatus.volume_id. It
// rejects tabs, line breaks and surrounding whitespace, which the
// ate-volume-storage-id format allows.
//
// TODO: rename to ValidateCustom_CsiVolumeStatus_VolumeId once a request
// carries a CsiVolumeStatus. validation-gen generates no code for the type
// until then.
func ValidateCSIVolumeID(_ context.Context, _ operation.Operation, fldPath *field.Path, value, _ *string) field.ErrorList {
	if strings.ContainsAny(*value, "\t\n\r") {
		return field.ErrorList{field.Invalid(fldPath, *value, "must not contain tabs or line breaks")}
	}
	if strings.TrimSpace(*value) != *value {
		return field.ErrorList{field.Invalid(fldPath, *value, "must not start or end with whitespace")}
	}
	return nil
}

// ValidateCSIVolumeContext is the custom validation of
// CsiVolumeStatus.volume_context. Node plugins pass its entries to mount(2)
// as C strings, so a NUL byte would truncate an option. The total size is
// capped at 1 KiB.
//
// TODO: rename to ValidateCustom_CsiVolumeStatus_VolumeContext, as above.
func ValidateCSIVolumeContext(_ context.Context, _ operation.Operation, fldPath *field.Path, value, _ map[string]string) field.ErrorList {
	size := 0
	for _, k := range slices.Sorted(maps.Keys(value)) {
		size += len(k) + len(value[k])
		if strings.ContainsRune(k, 0) {
			return field.ErrorList{field.Invalid(fldPath, k, "keys must not contain NUL bytes")}
		}
		if strings.ContainsRune(value[k], 0) {
			return field.ErrorList{field.Invalid(fldPath.Key(k), value[k], "must not contain NUL bytes")}
		}
	}
	if size > csiVolumeContextMaxBytes {
		return field.ErrorList{field.TooLong(fldPath, nil, csiVolumeContextMaxBytes)}
	}
	return nil
}
