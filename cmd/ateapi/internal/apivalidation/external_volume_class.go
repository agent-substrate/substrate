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
	"fmt"
	"strings"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/preview"
	"go.ate.dev/substrate/internal/resources"
	"go.ate.dev/substrate/internal/volume/csi"
	"k8s.io/apimachinery/pkg/api/operation"
	k8svalidation "k8s.io/apimachinery/pkg/api/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

func ValidateCreateExternalVolumeClassRequest(ctx context.Context, gates *preview.Gates, req *ateapi.CreateExternalVolumeClassRequest) field.ErrorList {
	return Validate_CreateExternalVolumeClassRequest(ctx, MakeCreateOp(ctx, gates), nil, req, nil)
}

func ValidateGetExternalVolumeClassRequest(ctx context.Context, gates *preview.Gates, req *ateapi.GetExternalVolumeClassRequest) field.ErrorList {
	return Validate_GetExternalVolumeClassRequest(ctx, MakeCreateOp(ctx, gates), nil, req, nil)
}

func ValidateListExternalVolumeClassesRequest(ctx context.Context, gates *preview.Gates, req *ateapi.ListExternalVolumeClassesRequest) field.ErrorList {
	return Validate_ListExternalVolumeClassesRequest(ctx, MakeCreateOp(ctx, gates), nil, req, nil)
}

func ValidateDeleteExternalVolumeClassRequest(ctx context.Context, gates *preview.Gates, req *ateapi.DeleteExternalVolumeClassRequest) field.ErrorList {
	return Validate_DeleteExternalVolumeClassRequest(ctx, MakeCreateOp(ctx, gates), nil, req, nil)
}

func ValidateCustom_CsiExternalVolumeClass_Parameters(_ context.Context, _ operation.Operation, fldPath *field.Path, value, _ map[string]string) field.ErrorList {
	errs := resources.ValidateCSIParameters(fldPath, value)
	// The actor's volume name is only known at provisioning.
	if _, err := ResolveNodePublishSecretRef(value, "volume"); err != nil {
		errs = append(errs, field.Invalid(fldPath, nil, err.Error()))
	}
	return errs
}

func ValidateCustom_CsiExternalVolumeClass_MountOptions(_ context.Context, _ operation.Operation, fldPath *field.Path, value, _ []string) field.ErrorList {
	return resources.ValidateMountOptions(fldPath, value)
}

// ResolveNodePublishSecretRef expands the class parameters for a provisioned volume.
func ResolveNodePublishSecretRef(params map[string]string, volumeName string) (*ateapi.NodePublishSecretRef, error) {
	name, hasName := params[csi.NodePublishSecretName]
	namespace, hasNamespace := params[csi.NodePublishSecretNamespace]
	if !hasName && !hasNamespace {
		return nil, nil
	}
	name = strings.ReplaceAll(name, "${pv.name}", volumeName)
	if len(k8svalidation.NameIsDNSSubdomain(name, false)) != 0 {
		return nil, fmt.Errorf("%s must resolve to a Kubernetes Secret name", csi.NodePublishSecretName)
	}
	if len(k8svalidation.ValidateNamespaceName(namespace, false)) != 0 {
		return nil, fmt.Errorf("%s must be a Kubernetes namespace name", csi.NodePublishSecretNamespace)
	}
	return &ateapi.NodePublishSecretRef{Namespace: namespace, Name: name}, nil
}
