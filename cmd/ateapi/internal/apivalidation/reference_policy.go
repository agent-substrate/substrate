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

func ValidateGetExternalVolumeReferencePolicyRequest(ctx context.Context, gates *preview.Gates, req *ateapi.GetExternalVolumeReferencePolicyRequest) field.ErrorList {
	op := MakeCreateOp(ctx, gates)
	return Validate_GetExternalVolumeReferencePolicyRequest(ctx, op, nil, req, nil)
}

func ValidateCreateExternalVolumeReferencePolicyRequest(ctx context.Context, gates *preview.Gates, req *ateapi.CreateExternalVolumeReferencePolicyRequest) field.ErrorList {
	op := MakeCreateOp(ctx, gates)
	return Validate_CreateExternalVolumeReferencePolicyRequest(ctx, op, nil, req, nil)
}

func ValidateUpdateExternalVolumeReferencePolicyRequest(ctx context.Context, gates *preview.Gates, req *ateapi.UpdateExternalVolumeReferencePolicyRequest) field.ErrorList {
	op := MakeCreateOp(ctx, gates)
	return Validate_UpdateExternalVolumeReferencePolicyRequest(ctx, op, nil, req, nil)
}

func ValidateDeleteExternalVolumeReferencePolicyRequest(ctx context.Context, gates *preview.Gates, req *ateapi.DeleteExternalVolumeReferencePolicyRequest) field.ErrorList {
	op := MakeCreateOp(ctx, gates)
	return Validate_DeleteExternalVolumeReferencePolicyRequest(ctx, op, nil, req, nil)
}

func ValidateReferencePolicyUpdate(ctx context.Context, gates *preview.Gates, p *field.Path, newVal, oldVal *ateapi.ReferencePolicy) field.ErrorList {
	op := MakeUpdateOp(ctx, gates)
	return Validate_ReferencePolicy(ctx, op, p, newVal, oldVal)
}

func ValidateCustom_CreateExternalVolumeReferencePolicyRequest(_ context.Context, _ operation.Operation, p *field.Path, req, _ *ateapi.CreateExternalVolumeReferencePolicyRequest) field.ErrorList {
	return validateReferencePolicyParentAtespace(req.GetExternalVolume(), req.GetReferencePolicy(), p)
}

func ValidateCustom_UpdateExternalVolumeReferencePolicyRequest(_ context.Context, _ operation.Operation, p *field.Path, req, _ *ateapi.UpdateExternalVolumeReferencePolicyRequest) field.ErrorList {
	return validateReferencePolicyParentAtespace(req.GetExternalVolume(), req.GetReferencePolicy(), p)
}

func validateReferencePolicyParentAtespace(parent *ateapi.ObjectRef, policy *ateapi.ReferencePolicy, p *field.Path) field.ErrorList {
	parentAtespace := parent.GetAtespace()
	policyAtespace := policy.GetMetadata().GetAtespace()
	// Regular DV reports a missing atespace.
	if parentAtespace != "" && policyAtespace != "" && parentAtespace != policyAtespace {
		return field.ErrorList{field.Invalid(p.Child("reference_policy", "metadata", "atespace"), policyAtespace, "must match external_volume.atespace")}
	}
	return nil
}

// ValidateCustom_ReferencePolicy rejects the policy's own atespace in
// atespaces, and atespaces together with all_atespaces.
func ValidateCustom_ReferencePolicy(_ context.Context, _ operation.Operation, p *field.Path, policy, _ *ateapi.ReferencePolicy) field.ErrorList {
	var errs field.ErrorList
	if policy.GetAllAtespaces() && len(policy.GetAtespaces()) > 0 {
		errs = append(errs, field.Forbidden(p.Child("atespaces"), "must be empty when all_atespaces is set"))
	}
	if own := policy.GetMetadata().GetAtespace(); own != "" {
		for i, ref := range policy.GetAtespaces() {
			if ref.GetName() == own {
				errs = append(errs, field.Invalid(p.Child("atespaces").Index(i).Child("name"), own, "must not be the parent's own atespace"))
			}
		}
	}
	return errs
}

// ValidateCustom_ReferencePolicy_Atespaces rejects an atespace field in each
// entry. Atespaces are global, so only name identifies one.
func ValidateCustom_ReferencePolicy_Atespaces(_ context.Context, _ operation.Operation, p *field.Path, refs, _ []*ateapi.ObjectRef) field.ErrorList {
	var errs field.ErrorList
	for i, ref := range refs {
		if ref.GetAtespace() != "" {
			errs = append(errs, field.Forbidden(p.Index(i).Child("atespace"), "must be empty"))
		}
	}
	return errs
}
