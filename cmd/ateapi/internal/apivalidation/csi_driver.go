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
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

func ValidateCreateCSIDriverRequest(ctx context.Context, gates *preview.Gates, req *ateapi.CreateCsiDriverRequest) field.ErrorList {
	return Validate_CreateCsiDriverRequest(ctx, MakeCreateOp(ctx, gates), nil, req, nil)
}

func ValidateGetCSIDriverRequest(ctx context.Context, gates *preview.Gates, req *ateapi.GetCsiDriverRequest) field.ErrorList {
	return Validate_GetCsiDriverRequest(ctx, MakeCreateOp(ctx, gates), nil, req, nil)
}

func ValidateListCSIDriversRequest(ctx context.Context, gates *preview.Gates, req *ateapi.ListCsiDriversRequest) field.ErrorList {
	return Validate_ListCsiDriversRequest(ctx, MakeCreateOp(ctx, gates), nil, req, nil)
}

func ValidateUpdateCSIDriverRequest(ctx context.Context, gates *preview.Gates, req *ateapi.UpdateCsiDriverRequest) field.ErrorList {
	return Validate_UpdateCsiDriverRequest(ctx, MakeCreateOp(ctx, gates), nil, req, nil)
}

func ValidateDeleteCSIDriverRequest(ctx context.Context, gates *preview.Gates, req *ateapi.DeleteCsiDriverRequest) field.ErrorList {
	return Validate_DeleteCsiDriverRequest(ctx, MakeCreateOp(ctx, gates), nil, req, nil)
}

func ValidateCSIDriverUpdate(ctx context.Context, gates *preview.Gates, fldPath *field.Path, newVal, oldVal *ateapi.CsiDriver) field.ErrorList {
	return Validate_CsiDriver(ctx, MakeUpdateOp(ctx, gates), fldPath, newVal, oldVal)
}

func ValidateCustom_UpdateCsiDriverRequest_CsiDriver(ctx context.Context, op operation.Operation, fldPath *field.Path, driver, _ *ateapi.CsiDriver) field.ErrorList {
	if driver == nil || driver.Metadata == nil {
		return nil // handled by DV
	}
	return Validate_ResourceMetadata(ctx, op, fldPath.Child("metadata"), driver.Metadata, nil)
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
