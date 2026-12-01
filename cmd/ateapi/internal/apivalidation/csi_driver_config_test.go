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
	"strings"
	"testing"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/preview"
	"google.golang.org/protobuf/types/known/timestamppb"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

func validCsiDriverConfig(mutate ...func(*ateapi.CsiDriverConfig)) *ateapi.CsiDriverConfig {
	cfg := &ateapi.CsiDriverConfig{
		Metadata:           &ateapi.ResourceMetadata{Name: "csi-nfs"},
		DriverName:         "nfs.csi.k8s.io",
		ControllerEndpoint: &ateapi.CsiDriverEndpoint{Host: "csi-nfs.ate-system.svc", Port: 9000},
	}
	for _, fn := range mutate {
		if fn != nil {
			fn(cfg)
		}
	}
	return cfg
}

func TestValidateCreateCsiDriverConfigRequest(t *testing.T) {
	cdc := field.NewPath("csi_driver_config")
	ep, tlsPath := cdc.Child("controller_endpoint"), cdc.Child("tls")
	tests := []struct {
		name string
		req  *ateapi.CreateCsiDriverConfigRequest
		want field.ErrorList
	}{
		{"missing csi_driver_config", &ateapi.CreateCsiDriverConfigRequest{}, field.ErrorList{field.Required(cdc, "")}},
		{"valid default", &ateapi.CreateCsiDriverConfigRequest{CsiDriverConfig: validCsiDriverConfig()}, nil},
		{"valid ipv4 + port 65535", &ateapi.CreateCsiDriverConfigRequest{CsiDriverConfig: validCsiDriverConfig(func(c *ateapi.CsiDriverConfig) {
			c.ControllerEndpoint = &ateapi.CsiDriverEndpoint{Host: "127.0.0.1", Port: 65535}
		})}, nil},
		{"valid ipv6 + tls", &ateapi.CreateCsiDriverConfigRequest{CsiDriverConfig: validCsiDriverConfig(func(c *ateapi.CsiDriverConfig) {
			c.DriverName = "pd.csi.storage.gke.io"
			c.ControllerEndpoint = &ateapi.CsiDriverEndpoint{Host: "::1", Port: 9000}
			c.Tls = &ateapi.CsiDriverTlsConfig{Enabled: true, UsePodIdentity: true, ServerName: "csi.ate-system.svc"}
		})}, nil},
		{"valid fqdn with trailing dot", &ateapi.CreateCsiDriverConfigRequest{CsiDriverConfig: validCsiDriverConfig(func(c *ateapi.CsiDriverConfig) {
			c.ControllerEndpoint = &ateapi.CsiDriverEndpoint{Host: "csi-nfs.ate-system.svc.cluster.local.", Port: 1}
		})}, nil},
		{"valid explicit disabled tls", &ateapi.CreateCsiDriverConfigRequest{CsiDriverConfig: validCsiDriverConfig(func(c *ateapi.CsiDriverConfig) { c.Tls = &ateapi.CsiDriverTlsConfig{} })}, nil},
		{"atespace forbidden", &ateapi.CreateCsiDriverConfigRequest{CsiDriverConfig: validCsiDriverConfig(func(c *ateapi.CsiDriverConfig) { c.Metadata.Atespace = "as" })}, field.ErrorList{field.Forbidden(cdc.Child("metadata", "atespace"), "")}},
		{"missing driver_name", &ateapi.CreateCsiDriverConfigRequest{CsiDriverConfig: validCsiDriverConfig(func(c *ateapi.CsiDriverConfig) { c.DriverName = "" })}, field.ErrorList{field.Required(cdc.Child("driver_name"), "")}},
		{"invalid driver_name", &ateapi.CreateCsiDriverConfigRequest{CsiDriverConfig: validCsiDriverConfig(func(c *ateapi.CsiDriverConfig) { c.DriverName = "Bad_Driver" })}, field.ErrorList{field.Invalid(cdc.Child("driver_name"), nil, "").WithOrigin("format=k8s-long-name")}},
		{"substrate.io prefix rejected", &ateapi.CreateCsiDriverConfigRequest{CsiDriverConfig: validCsiDriverConfig(func(c *ateapi.CsiDriverConfig) { c.DriverName = "substrate.io/mock" })}, field.ErrorList{field.Invalid(cdc.Child("driver_name"), nil, "").WithOrigin("format=k8s-long-name")}},
		{"too-long driver_name", &ateapi.CreateCsiDriverConfigRequest{CsiDriverConfig: validCsiDriverConfig(func(c *ateapi.CsiDriverConfig) { c.DriverName = "nfs.csi." + strings.Repeat("a", 56) })}, field.ErrorList{field.TooLong(cdc.Child("driver_name"), "", 63).WithOrigin("maxLength")}},
		{"missing controller_endpoint", &ateapi.CreateCsiDriverConfigRequest{CsiDriverConfig: validCsiDriverConfig(func(c *ateapi.CsiDriverConfig) { c.ControllerEndpoint = nil })}, field.ErrorList{field.Required(ep, "")}},
		{"missing endpoint host", &ateapi.CreateCsiDriverConfigRequest{CsiDriverConfig: validCsiDriverConfig(func(c *ateapi.CsiDriverConfig) { c.ControllerEndpoint.Host = "" })}, field.ErrorList{field.Required(ep.Child("host"), "")}},
		{"endpoint host with scheme rejected", &ateapi.CreateCsiDriverConfigRequest{CsiDriverConfig: validCsiDriverConfig(func(c *ateapi.CsiDriverConfig) { c.ControllerEndpoint.Host = "tcp://127.0.0.1" })}, field.ErrorList{field.Invalid(ep.Child("host"), nil, "")}},
		{"endpoint host with port rejected", &ateapi.CreateCsiDriverConfigRequest{CsiDriverConfig: validCsiDriverConfig(func(c *ateapi.CsiDriverConfig) { c.ControllerEndpoint.Host = "127.0.0.1:9000" })}, field.ErrorList{field.Invalid(ep.Child("host"), nil, "")}},
		{"endpoint host bracketed ipv6 rejected", &ateapi.CreateCsiDriverConfigRequest{CsiDriverConfig: validCsiDriverConfig(func(c *ateapi.CsiDriverConfig) { c.ControllerEndpoint.Host = "[::1]" })}, field.ErrorList{field.Invalid(ep.Child("host"), nil, "")}},
		{"endpoint host ipv6 with zone rejected", &ateapi.CreateCsiDriverConfigRequest{CsiDriverConfig: validCsiDriverConfig(func(c *ateapi.CsiDriverConfig) { c.ControllerEndpoint.Host = "fe80::1%eth0" })}, field.ErrorList{field.Invalid(ep.Child("host"), nil, "")}},
		{"endpoint host invalid dns", &ateapi.CreateCsiDriverConfigRequest{CsiDriverConfig: validCsiDriverConfig(func(c *ateapi.CsiDriverConfig) { c.ControllerEndpoint.Host = "Bad_Host" })}, field.ErrorList{field.Invalid(ep.Child("host"), nil, "")}},
		{"missing endpoint port", &ateapi.CreateCsiDriverConfigRequest{CsiDriverConfig: validCsiDriverConfig(func(c *ateapi.CsiDriverConfig) { c.ControllerEndpoint.Port = 0 })}, field.ErrorList{field.Required(ep.Child("port"), "")}},
		{"negative endpoint port", &ateapi.CreateCsiDriverConfigRequest{CsiDriverConfig: validCsiDriverConfig(func(c *ateapi.CsiDriverConfig) { c.ControllerEndpoint.Port = -1 })}, field.ErrorList{field.Invalid(ep.Child("port"), int32(-1), "").WithOrigin("minimum")}},
		{"too-large endpoint port", &ateapi.CreateCsiDriverConfigRequest{CsiDriverConfig: validCsiDriverConfig(func(c *ateapi.CsiDriverConfig) { c.ControllerEndpoint.Port = 65536 })}, field.ErrorList{field.Invalid(ep.Child("port"), int32(65536), "").WithOrigin("maximum")}},
		{"tls enabled missing pod identity and server_name", &ateapi.CreateCsiDriverConfigRequest{CsiDriverConfig: validCsiDriverConfig(func(c *ateapi.CsiDriverConfig) {
			c.Tls = &ateapi.CsiDriverTlsConfig{Enabled: true}
		})}, field.ErrorList{field.Invalid(tlsPath.Child("use_pod_identity"), nil, ""), field.Required(tlsPath.Child("server_name"), "")}},
		{"tls disabled rejects use_pod_identity and server_name", &ateapi.CreateCsiDriverConfigRequest{CsiDriverConfig: validCsiDriverConfig(func(c *ateapi.CsiDriverConfig) {
			c.Tls = &ateapi.CsiDriverTlsConfig{Enabled: false, UsePodIdentity: true, ServerName: "csi.ate-system.svc"}
		})}, field.ErrorList{field.Forbidden(tlsPath.Child("use_pod_identity"), ""), field.Forbidden(tlsPath.Child("server_name"), "")}},
		{"tls invalid server_name format", &ateapi.CreateCsiDriverConfigRequest{CsiDriverConfig: validCsiDriverConfig(func(c *ateapi.CsiDriverConfig) {
			c.Tls = &ateapi.CsiDriverTlsConfig{Enabled: true, UsePodIdentity: true, ServerName: "Bad_Host"}
		})}, field.ErrorList{field.Invalid(tlsPath.Child("server_name"), nil, "").WithOrigin("format=k8s-long-name")}},
	}
	gates := preview.NewForTest(t)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertValidateErr(t, ValidateCreateCsiDriverConfigRequest(context.Background(), gates, tt.req), tt.want)
		})
	}
}

func TestValidateGetCsiDriverConfigRequest(t *testing.T) {
	tests := []struct {
		name string
		ref  *ateapi.ObjectRef
		want field.ErrorList
	}{
		{"valid", &ateapi.ObjectRef{Name: "csi-nfs"}, nil},
		{"missing ref", nil, field.ErrorList{field.Required(field.NewPath("csi_driver_config"), "")}},
		{"atespace must be empty", &ateapi.ObjectRef{Atespace: "as", Name: "csi-nfs"}, field.ErrorList{field.Forbidden(field.NewPath("csi_driver_config", "atespace"), "")}},
		{"missing name", &ateapi.ObjectRef{}, field.ErrorList{field.Required(field.NewPath("csi_driver_config", "name"), "")}},
	}
	gates := preview.NewForTest(t)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertValidateErr(t, ValidateGetCsiDriverConfigRequest(context.Background(), gates, &ateapi.GetCsiDriverConfigRequest{CsiDriverConfig: tt.ref}), tt.want)
		})
	}
}

func TestValidateDeleteCsiDriverConfigRequest(t *testing.T) {
	tests := []struct {
		name string
		req  *ateapi.DeleteCsiDriverConfigRequest
		want field.ErrorList
	}{
		{"valid", &ateapi.DeleteCsiDriverConfigRequest{CsiDriverConfig: &ateapi.ObjectRef{Name: "csi-nfs"}}, nil},
		{"missing ref", &ateapi.DeleteCsiDriverConfigRequest{}, field.ErrorList{field.Required(field.NewPath("csi_driver_config"), "")}},
		{"atespace must be empty", &ateapi.DeleteCsiDriverConfigRequest{CsiDriverConfig: &ateapi.ObjectRef{Atespace: "as", Name: "csi-nfs"}}, field.ErrorList{field.Forbidden(field.NewPath("csi_driver_config", "atespace"), "")}},
		{"missing name", &ateapi.DeleteCsiDriverConfigRequest{CsiDriverConfig: &ateapi.ObjectRef{}}, field.ErrorList{field.Required(field.NewPath("csi_driver_config", "name"), "")}},
		{"invalid delete options uid", &ateapi.DeleteCsiDriverConfigRequest{
			CsiDriverConfig: &ateapi.ObjectRef{Name: "csi-nfs"},
			Options:         &ateapi.DeleteOptions{Uid: "not-a-uuid"},
		}, field.ErrorList{field.Invalid(field.NewPath("options", "uid"), nil, "").WithOrigin("format=k8s-uuid")}},
	}
	gates := preview.NewForTest(t)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertValidateErr(t, ValidateDeleteCsiDriverConfigRequest(context.Background(), gates, tt.req), tt.want)
		})
	}
}

func TestValidateListCsiDriverConfigsRequest(t *testing.T) {
	tests := []struct {
		name string
		req  *ateapi.ListCsiDriverConfigsRequest
		want field.ErrorList
	}{
		{"valid", &ateapi.ListCsiDriverConfigsRequest{}, nil},
		{"negative page_size", &ateapi.ListCsiDriverConfigsRequest{Options: &ateapi.ListOptions{PageSize: -1}}, field.ErrorList{field.Invalid(field.NewPath("options", "page_size"), int32(-1), "").WithOrigin("minimum")}},
	}
	gates := preview.NewForTest(t)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertValidateErr(t, ValidateListCsiDriverConfigsRequest(context.Background(), gates, tt.req), tt.want)
		})
	}
}

func TestValidateUpdateCsiDriverConfigRequest(t *testing.T) {
	cdc := field.NewPath("csi_driver_config")
	validReq := func(mutate ...func(*ateapi.CsiDriverConfig)) *ateapi.UpdateCsiDriverConfigRequest {
		cfg := validCsiDriverConfig(func(c *ateapi.CsiDriverConfig) {
			c.Metadata.Uid = someActorUID
			c.Metadata.Version = 3
		})
		for _, fn := range mutate {
			fn(cfg)
		}
		return &ateapi.UpdateCsiDriverConfigRequest{CsiDriverConfig: cfg}
	}
	tests := []struct {
		name string
		req  *ateapi.UpdateCsiDriverConfigRequest
		want field.ErrorList
	}{
		{"missing csi_driver_config", &ateapi.UpdateCsiDriverConfigRequest{}, field.ErrorList{field.Required(cdc, "")}},
		{"valid", validReq(), nil},
		{"missing uid and version pass request validation", validReq(func(c *ateapi.CsiDriverConfig) { c.Metadata.Uid = ""; c.Metadata.Version = 0 }), nil},
		{"missing metadata", validReq(func(c *ateapi.CsiDriverConfig) { c.Metadata = nil }), field.ErrorList{field.Required(cdc.Child("metadata"), "")}},
		{"missing metadata.name", validReq(func(c *ateapi.CsiDriverConfig) { c.Metadata.Name = "" }), field.ErrorList{field.Required(cdc.Child("metadata", "name"), "")}},
		{"invalid metadata.name", validReq(func(c *ateapi.CsiDriverConfig) { c.Metadata.Name = "Bad_Name" }), field.ErrorList{field.Invalid(cdc.Child("metadata", "name"), nil, "").WithOrigin("format=k8s-short-name")}},
		{"invalid metadata.uid", validReq(func(c *ateapi.CsiDriverConfig) { c.Metadata.Uid = "not-a-uuid" }), field.ErrorList{field.Invalid(cdc.Child("metadata", "uid"), nil, "").WithOrigin("format=k8s-uuid")}},
		{"metadata.atespace forbidden", validReq(func(c *ateapi.CsiDriverConfig) { c.Metadata.Atespace = "as" }), field.ErrorList{field.Forbidden(cdc.Child("metadata", "atespace"), "")}},
	}
	gates := preview.NewForTest(t)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertValidateErr(t, ValidateUpdateCsiDriverConfigRequest(context.Background(), gates, tt.req), tt.want)
		})
	}
}

func TestValidateCsiDriverConfigUpdate(t *testing.T) {
	stored := func(mutate ...func(*ateapi.CsiDriverConfig)) *ateapi.CsiDriverConfig {
		return validCsiDriverConfig(append([]func(*ateapi.CsiDriverConfig){func(c *ateapi.CsiDriverConfig) {
			c.Metadata.Uid = someActorUID
			c.Metadata.Version = 2
			c.Metadata.CreateTime = &timestamppb.Timestamp{Seconds: 100}
			c.Metadata.UpdateTime = &timestamppb.Timestamp{Seconds: 200}
		}}, mutate...)...)
	}
	cdc := field.NewPath("csi_driver_config")
	tests := []struct {
		name   string
		mutate func(*ateapi.CsiDriverConfig)
		want   field.ErrorList
	}{
		{"valid mutable fields changed", func(c *ateapi.CsiDriverConfig) {
			c.ControllerEndpoint = &ateapi.CsiDriverEndpoint{Host: "10.0.0.2", Port: 9000}
			c.Tls = &ateapi.CsiDriverTlsConfig{Enabled: true, UsePodIdentity: true, ServerName: "csi.ate-system.svc"}
		}, nil},
		{"driver_name immutable", func(c *ateapi.CsiDriverConfig) { c.DriverName = "other.csi.k8s.io" }, field.ErrorList{field.Invalid(cdc.Child("driver_name"), nil, "").WithOrigin("immutable")}},
		{"metadata.name immutable", func(c *ateapi.CsiDriverConfig) { c.Metadata.Name = "other" }, field.ErrorList{field.Invalid(cdc.Child("metadata", "name"), nil, "").WithOrigin("immutable")}},
		{"metadata.uid immutable", func(c *ateapi.CsiDriverConfig) { c.Metadata.Uid = "11111111-2222-3333-4444-555555555555" }, field.ErrorList{field.Invalid(cdc.Child("metadata", "uid"), nil, "").WithOrigin("immutable")}},
		{"metadata.create_time immutable", func(c *ateapi.CsiDriverConfig) { c.Metadata.CreateTime = &timestamppb.Timestamp{Seconds: 101} }, field.ErrorList{field.Invalid(cdc.Child("metadata", "create_time"), nil, "").WithOrigin("immutable")}},
		{"metadata.atespace forbidden and immutable", func(c *ateapi.CsiDriverConfig) { c.Metadata.Atespace = "as" }, field.ErrorList{
			field.Forbidden(cdc.Child("metadata", "atespace"), ""),
			field.Invalid(cdc.Child("metadata", "atespace"), nil, "").WithOrigin("immutable"),
		}},
	}
	gates := preview.NewForTest(t)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertValidateErr(t, ValidateCsiDriverConfigUpdate(context.Background(), gates, cdc, stored(tt.mutate), stored()), tt.want)
		})
	}
}
