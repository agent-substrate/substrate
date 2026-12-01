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
	"net/netip"
	"strings"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/preview"
	"k8s.io/apimachinery/pkg/api/operation"
	"k8s.io/apimachinery/pkg/api/validate"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

func ValidateCreateCsiDriverConfigRequest(ctx context.Context, gates *preview.Gates, req *ateapi.CreateCsiDriverConfigRequest) field.ErrorList {
	return Validate_CreateCsiDriverConfigRequest(ctx, MakeCreateOp(ctx, gates), nil, req, nil)
}

func ValidateGetCsiDriverConfigRequest(ctx context.Context, gates *preview.Gates, req *ateapi.GetCsiDriverConfigRequest) field.ErrorList {
	return Validate_GetCsiDriverConfigRequest(ctx, MakeCreateOp(ctx, gates), nil, req, nil)
}

func ValidateListCsiDriverConfigsRequest(ctx context.Context, gates *preview.Gates, req *ateapi.ListCsiDriverConfigsRequest) field.ErrorList {
	return Validate_ListCsiDriverConfigsRequest(ctx, MakeCreateOp(ctx, gates), nil, req, nil)
}

func ValidateUpdateCsiDriverConfigRequest(ctx context.Context, gates *preview.Gates, req *ateapi.UpdateCsiDriverConfigRequest) field.ErrorList {
	return Validate_UpdateCsiDriverConfigRequest(ctx, MakeCreateOp(ctx, gates), nil, req, nil)
}

func ValidateDeleteCsiDriverConfigRequest(ctx context.Context, gates *preview.Gates, req *ateapi.DeleteCsiDriverConfigRequest) field.ErrorList {
	return Validate_DeleteCsiDriverConfigRequest(ctx, MakeCreateOp(ctx, gates), nil, req, nil)
}

func ValidateCsiDriverConfigUpdate(ctx context.Context, gates *preview.Gates, fldPath *field.Path, newVal, oldVal *ateapi.CsiDriverConfig) field.ErrorList {
	return Validate_CsiDriverConfig(ctx, MakeUpdateOp(ctx, gates), fldPath, newVal, oldVal)
}

func ValidateCustom_UpdateCsiDriverConfigRequest_CsiDriverConfig(ctx context.Context, op operation.Operation, fldPath *field.Path, cfg, _ *ateapi.CsiDriverConfig) field.ErrorList {
	if cfg == nil || cfg.Metadata == nil {
		return nil // handled by DV
	}
	errs := Validate_ResourceMetadata(ctx, op, fldPath.Child("metadata"), cfg.Metadata, nil)
	errs = append(errs, validate.ForbiddenValue(ctx, op, fldPath.Child("metadata", "atespace"), &cfg.Metadata.Atespace, nil)...)
	return errs
}

func ValidateCustom_CsiDriverEndpoint_Host(_ context.Context, _ operation.Operation, fldPath *field.Path, value, _ *string) field.ErrorList {
	host := *value
	if !isValidEndpointHost(host) {
		return field.ErrorList{field.Invalid(fldPath, host, "must be a DNS-1123 subdomain or IPv4/IPv6 address without a zone ID")}
	}
	return nil
}

func isValidEndpointHost(host string) bool {
	if host == "" {
		return false
	}
	if ip, err := netip.ParseAddr(host); err == nil {
		return ip.Zone() == ""
	}
	return len(validation.IsDNS1123Subdomain(strings.TrimSuffix(host, "."))) == 0
}

func ValidateCustom_CsiDriverTlsConfig(_ context.Context, _ operation.Operation, fldPath *field.Path, obj, _ *ateapi.CsiDriverTlsConfig) field.ErrorList {
	var errs field.ErrorList
	if !obj.GetEnabled() {
		if obj.GetUsePodIdentity() {
			errs = append(errs, field.Forbidden(fldPath.Child("use_pod_identity"), "may not be set when enabled is false"))
		}
		if obj.GetServerName() != "" {
			errs = append(errs, field.Forbidden(fldPath.Child("server_name"), "may not be set when enabled is false"))
		}
		return errs
	}
	if !obj.GetUsePodIdentity() {
		errs = append(errs, field.Invalid(fldPath.Child("use_pod_identity"), false, "must be true when enabled is true; manual certificates are not yet supported"))
	}
	if obj.GetServerName() == "" {
		errs = append(errs, field.Required(fldPath.Child("server_name"), "is required when enabled is true"))
	}
	return errs
}
