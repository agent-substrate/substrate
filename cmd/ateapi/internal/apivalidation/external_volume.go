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
	"slices"
	"strings"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/preview"
	"k8s.io/apimachinery/pkg/api/operation"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

// csiVolumeContextMaxBytes is the CSI spec's size limit for a map field,
// counting keys and values.
const csiVolumeContextMaxBytes = 4096

func ValidateGetExternalVolumeRequest(ctx context.Context, gates *preview.Gates, req *ateapi.GetExternalVolumeRequest) field.ErrorList {
	op := MakeCreateOp(ctx, gates)
	return Validate_GetExternalVolumeRequest(ctx, op, nil, req, nil)
}

func ValidateListExternalVolumesRequest(ctx context.Context, gates *preview.Gates, req *ateapi.ListExternalVolumesRequest) field.ErrorList {
	op := MakeCreateOp(ctx, gates)
	return Validate_ListExternalVolumesRequest(ctx, op, nil, req, nil)
}

// ValidateCSIVolumeID is the custom validation of CsiVolumeStatus.volume_id.
// It is stricter than ActorExternalVolumeStatus.storage_volume_id: tabs, line
// breaks and surrounding whitespace are rejected too.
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
// capped at the CSI spec's limit for map fields.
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
