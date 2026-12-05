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

func validCSIDriver(mutate ...func(*ateapi.CsiDriver)) *ateapi.CsiDriver {
	driver := &ateapi.CsiDriver{
		Metadata:           &ateapi.ResourceMetadata{Name: "csi-nfs"},
		DriverName:         "nfs.csi.k8s.io",
		ControllerEndpoint: &ateapi.CsiDriverEndpoint{Host: "csi-nfs.ate-system.svc", Port: 9000},
	}
	for _, fn := range mutate {
		if fn != nil {
			fn(driver)
		}
	}
	return driver
}

func TestValidateCreateCSIDriverRequest(t *testing.T) {
	cd := field.NewPath("csi_driver")
	ep, tlsPath := cd.Child("controller_endpoint"), cd.Child("tls")
	tests := []struct {
		name string
		req  *ateapi.CreateCsiDriverRequest
		want field.ErrorList
	}{
		{"missing csi_driver", &ateapi.CreateCsiDriverRequest{}, field.ErrorList{field.Required(cd, "")}},
		{"valid default", &ateapi.CreateCsiDriverRequest{CsiDriver: validCSIDriver()}, nil},
		{"valid ipv4 + port 65535", &ateapi.CreateCsiDriverRequest{CsiDriver: validCSIDriver(func(d *ateapi.CsiDriver) {
			d.ControllerEndpoint = &ateapi.CsiDriverEndpoint{Host: "127.0.0.1", Port: 65535}
		})}, nil},
		{"valid ipv6 + tls", &ateapi.CreateCsiDriverRequest{CsiDriver: validCSIDriver(func(d *ateapi.CsiDriver) {
			d.DriverName = "pd.csi.storage.gke.io"
			d.ControllerEndpoint = &ateapi.CsiDriverEndpoint{Host: "::1", Port: 9000}
			d.Tls = &ateapi.CsiDriverTlsConfig{ServerName: "csi.ate-system.svc"}
		})}, nil},
		{"valid fqdn with trailing dot", &ateapi.CreateCsiDriverRequest{CsiDriver: validCSIDriver(func(d *ateapi.CsiDriver) {
			d.ControllerEndpoint = &ateapi.CsiDriverEndpoint{Host: "csi-nfs.ate-system.svc.cluster.local.", Port: 1}
		})}, nil},
		{"atespace forbidden", &ateapi.CreateCsiDriverRequest{CsiDriver: validCSIDriver(func(d *ateapi.CsiDriver) { d.Metadata.Atespace = "as" })}, field.ErrorList{field.Forbidden(cd.Child("metadata", "atespace"), "")}},
		{"missing driver_name", &ateapi.CreateCsiDriverRequest{CsiDriver: validCSIDriver(func(d *ateapi.CsiDriver) { d.DriverName = "" })}, field.ErrorList{field.Required(cd.Child("driver_name"), "")}},
		{"invalid driver_name", &ateapi.CreateCsiDriverRequest{CsiDriver: validCSIDriver(func(d *ateapi.CsiDriver) { d.DriverName = "Bad_Driver" })}, field.ErrorList{field.Invalid(cd.Child("driver_name"), nil, "").WithOrigin("format=k8s-long-name")}},
		{"substrate.io prefix rejected", &ateapi.CreateCsiDriverRequest{CsiDriver: validCSIDriver(func(d *ateapi.CsiDriver) { d.DriverName = "substrate.io/mock" })}, field.ErrorList{field.Invalid(cd.Child("driver_name"), nil, "").WithOrigin("format=k8s-long-name")}},
		{"too-long driver_name", &ateapi.CreateCsiDriverRequest{CsiDriver: validCSIDriver(func(d *ateapi.CsiDriver) { d.DriverName = "nfs.csi." + strings.Repeat("a", 56) })}, field.ErrorList{field.TooLong(cd.Child("driver_name"), "", 63).WithOrigin("maxLength")}},
		{"missing controller_endpoint", &ateapi.CreateCsiDriverRequest{CsiDriver: validCSIDriver(func(d *ateapi.CsiDriver) { d.ControllerEndpoint = nil })}, field.ErrorList{field.Required(ep, "")}},
		{"missing endpoint host", &ateapi.CreateCsiDriverRequest{CsiDriver: validCSIDriver(func(d *ateapi.CsiDriver) { d.ControllerEndpoint.Host = "" })}, field.ErrorList{field.Required(ep.Child("host"), "")}},
		{"endpoint host with scheme rejected", &ateapi.CreateCsiDriverRequest{CsiDriver: validCSIDriver(func(d *ateapi.CsiDriver) { d.ControllerEndpoint.Host = "tcp://127.0.0.1" })}, field.ErrorList{field.Invalid(ep.Child("host"), nil, "")}},
		{"endpoint host with port rejected", &ateapi.CreateCsiDriverRequest{CsiDriver: validCSIDriver(func(d *ateapi.CsiDriver) { d.ControllerEndpoint.Host = "127.0.0.1:9000" })}, field.ErrorList{field.Invalid(ep.Child("host"), nil, "")}},
		{"endpoint host bracketed ipv6 rejected", &ateapi.CreateCsiDriverRequest{CsiDriver: validCSIDriver(func(d *ateapi.CsiDriver) { d.ControllerEndpoint.Host = "[::1]" })}, field.ErrorList{field.Invalid(ep.Child("host"), nil, "")}},
		{"endpoint host ipv6 with zone rejected", &ateapi.CreateCsiDriverRequest{CsiDriver: validCSIDriver(func(d *ateapi.CsiDriver) { d.ControllerEndpoint.Host = "fe80::1%eth0" })}, field.ErrorList{field.Invalid(ep.Child("host"), nil, "")}},
		{"endpoint host invalid dns", &ateapi.CreateCsiDriverRequest{CsiDriver: validCSIDriver(func(d *ateapi.CsiDriver) { d.ControllerEndpoint.Host = "Bad_Host" })}, field.ErrorList{field.Invalid(ep.Child("host"), nil, "")}},
		{"missing endpoint port", &ateapi.CreateCsiDriverRequest{CsiDriver: validCSIDriver(func(d *ateapi.CsiDriver) { d.ControllerEndpoint.Port = 0 })}, field.ErrorList{field.Required(ep.Child("port"), "")}},
		{"negative endpoint port", &ateapi.CreateCsiDriverRequest{CsiDriver: validCSIDriver(func(d *ateapi.CsiDriver) { d.ControllerEndpoint.Port = -1 })}, field.ErrorList{field.Invalid(ep.Child("port"), int32(-1), "").WithOrigin("minimum")}},
		{"too-large endpoint port", &ateapi.CreateCsiDriverRequest{CsiDriver: validCSIDriver(func(d *ateapi.CsiDriver) { d.ControllerEndpoint.Port = 65536 })}, field.ErrorList{field.Invalid(ep.Child("port"), int32(65536), "").WithOrigin("maximum")}},
		{"tls missing server_name", &ateapi.CreateCsiDriverRequest{CsiDriver: validCSIDriver(func(d *ateapi.CsiDriver) {
			d.Tls = &ateapi.CsiDriverTlsConfig{}
		})}, field.ErrorList{field.Required(tlsPath.Child("server_name"), "")}},
		{"tls invalid server_name format", &ateapi.CreateCsiDriverRequest{CsiDriver: validCSIDriver(func(d *ateapi.CsiDriver) {
			d.Tls = &ateapi.CsiDriverTlsConfig{ServerName: "Bad_Host"}
		})}, field.ErrorList{field.Invalid(tlsPath.Child("server_name"), nil, "").WithOrigin("format=k8s-long-name")}},
	}
	gates := preview.NewForTest(t)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertValidateErr(t, ValidateCreateCSIDriverRequest(context.Background(), gates, tt.req), tt.want)
		})
	}
}

func TestValidateGetCSIDriverRequest(t *testing.T) {
	tests := []struct {
		name string
		ref  *ateapi.ObjectRef
		want field.ErrorList
	}{
		{"valid", &ateapi.ObjectRef{Name: "csi-nfs"}, nil},
		{"missing ref", nil, field.ErrorList{field.Required(field.NewPath("csi_driver"), "")}},
		{"atespace must be empty", &ateapi.ObjectRef{Atespace: "as", Name: "csi-nfs"}, field.ErrorList{field.Forbidden(field.NewPath("csi_driver", "atespace"), "")}},
		{"missing name", &ateapi.ObjectRef{}, field.ErrorList{field.Required(field.NewPath("csi_driver", "name"), "")}},
	}
	gates := preview.NewForTest(t)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertValidateErr(t, ValidateGetCSIDriverRequest(context.Background(), gates, &ateapi.GetCsiDriverRequest{CsiDriver: tt.ref}), tt.want)
		})
	}
}

func TestValidateDeleteCSIDriverRequest(t *testing.T) {
	tests := []struct {
		name string
		req  *ateapi.DeleteCsiDriverRequest
		want field.ErrorList
	}{
		{"valid", &ateapi.DeleteCsiDriverRequest{CsiDriver: &ateapi.ObjectRef{Name: "csi-nfs"}}, nil},
		{"missing ref", &ateapi.DeleteCsiDriverRequest{}, field.ErrorList{field.Required(field.NewPath("csi_driver"), "")}},
		{"atespace must be empty", &ateapi.DeleteCsiDriverRequest{CsiDriver: &ateapi.ObjectRef{Atespace: "as", Name: "csi-nfs"}}, field.ErrorList{field.Forbidden(field.NewPath("csi_driver", "atespace"), "")}},
		{"missing name", &ateapi.DeleteCsiDriverRequest{CsiDriver: &ateapi.ObjectRef{}}, field.ErrorList{field.Required(field.NewPath("csi_driver", "name"), "")}},
		{"invalid delete options uid", &ateapi.DeleteCsiDriverRequest{
			CsiDriver: &ateapi.ObjectRef{Name: "csi-nfs"},
			Options:   &ateapi.DeleteOptions{Uid: "not-a-uuid"},
		}, field.ErrorList{field.Invalid(field.NewPath("options", "uid"), nil, "").WithOrigin("format=k8s-uuid")}},
	}
	gates := preview.NewForTest(t)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertValidateErr(t, ValidateDeleteCSIDriverRequest(context.Background(), gates, tt.req), tt.want)
		})
	}
}

func TestValidateListCSIDriversRequest(t *testing.T) {
	tests := []struct {
		name string
		req  *ateapi.ListCsiDriversRequest
		want field.ErrorList
	}{
		{"valid", &ateapi.ListCsiDriversRequest{}, nil},
		{"negative page_size", &ateapi.ListCsiDriversRequest{Options: &ateapi.ListOptions{PageSize: -1}}, field.ErrorList{field.Invalid(field.NewPath("options", "page_size"), int32(-1), "").WithOrigin("minimum")}},
	}
	gates := preview.NewForTest(t)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertValidateErr(t, ValidateListCSIDriversRequest(context.Background(), gates, tt.req), tt.want)
		})
	}
}

func TestValidateUpdateCSIDriverRequest(t *testing.T) {
	cd := field.NewPath("csi_driver")
	validReq := func(mutate ...func(*ateapi.CsiDriver)) *ateapi.UpdateCsiDriverRequest {
		driver := validCSIDriver(func(d *ateapi.CsiDriver) {
			d.Metadata.Uid = someActorUID
			d.Metadata.Version = 3
		})
		for _, fn := range mutate {
			fn(driver)
		}
		return &ateapi.UpdateCsiDriverRequest{CsiDriver: driver}
	}
	tests := []struct {
		name string
		req  *ateapi.UpdateCsiDriverRequest
		want field.ErrorList
	}{
		{"missing csi_driver", &ateapi.UpdateCsiDriverRequest{}, field.ErrorList{field.Required(cd, "")}},
		{"valid", validReq(), nil},
		{"missing uid and version pass request validation", validReq(func(d *ateapi.CsiDriver) { d.Metadata.Uid = ""; d.Metadata.Version = 0 }), nil},
		{"missing metadata", validReq(func(d *ateapi.CsiDriver) { d.Metadata = nil }), field.ErrorList{field.Required(cd.Child("metadata"), "")}},
		{"missing metadata.name", validReq(func(d *ateapi.CsiDriver) { d.Metadata.Name = "" }), field.ErrorList{field.Required(cd.Child("metadata", "name"), "")}},
		{"invalid metadata.name", validReq(func(d *ateapi.CsiDriver) { d.Metadata.Name = "Bad_Name" }), field.ErrorList{field.Invalid(cd.Child("metadata", "name"), nil, "").WithOrigin("format=k8s-short-name")}},
		{"invalid metadata.uid", validReq(func(d *ateapi.CsiDriver) { d.Metadata.Uid = "not-a-uuid" }), field.ErrorList{field.Invalid(cd.Child("metadata", "uid"), nil, "").WithOrigin("format=k8s-uuid")}},
		{"metadata.atespace forbidden", validReq(func(d *ateapi.CsiDriver) { d.Metadata.Atespace = "as" }), field.ErrorList{field.Forbidden(cd.Child("metadata", "atespace"), "")}},
	}
	gates := preview.NewForTest(t)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertValidateErr(t, ValidateUpdateCSIDriverRequest(context.Background(), gates, tt.req), tt.want)
		})
	}
}

func TestValidateCSIDriverUpdate(t *testing.T) {
	stored := func(mutate ...func(*ateapi.CsiDriver)) *ateapi.CsiDriver {
		return validCSIDriver(append([]func(*ateapi.CsiDriver){func(d *ateapi.CsiDriver) {
			d.Metadata.Uid = someActorUID
			d.Metadata.Version = 2
			d.Metadata.CreateTime = &timestamppb.Timestamp{Seconds: 100}
			d.Metadata.UpdateTime = &timestamppb.Timestamp{Seconds: 200}
		}}, mutate...)...)
	}
	cd := field.NewPath("csi_driver")
	tests := []struct {
		name   string
		mutate func(*ateapi.CsiDriver)
		want   field.ErrorList
	}{
		{"valid mutable fields changed", func(d *ateapi.CsiDriver) {
			d.ControllerEndpoint = &ateapi.CsiDriverEndpoint{Host: "10.0.0.2", Port: 9000}
			d.Tls = &ateapi.CsiDriverTlsConfig{ServerName: "csi.ate-system.svc"}
		}, nil},
		{"driver_name immutable", func(d *ateapi.CsiDriver) { d.DriverName = "other.csi.k8s.io" }, field.ErrorList{field.Invalid(cd.Child("driver_name"), nil, "").WithOrigin("immutable")}},
		{"metadata.name immutable", func(d *ateapi.CsiDriver) { d.Metadata.Name = "other" }, field.ErrorList{field.Invalid(cd.Child("metadata", "name"), nil, "").WithOrigin("immutable")}},
		{"metadata.uid immutable", func(d *ateapi.CsiDriver) { d.Metadata.Uid = "11111111-2222-3333-4444-555555555555" }, field.ErrorList{field.Invalid(cd.Child("metadata", "uid"), nil, "").WithOrigin("immutable")}},
		{"metadata.create_time immutable", func(d *ateapi.CsiDriver) { d.Metadata.CreateTime = &timestamppb.Timestamp{Seconds: 101} }, field.ErrorList{field.Invalid(cd.Child("metadata", "create_time"), nil, "").WithOrigin("immutable")}},
		{"metadata.atespace forbidden and immutable", func(d *ateapi.CsiDriver) { d.Metadata.Atespace = "as" }, field.ErrorList{
			field.Forbidden(cd.Child("metadata", "atespace"), ""),
			field.Invalid(cd.Child("metadata", "atespace"), nil, "").WithOrigin("immutable"),
		}},
	}
	gates := preview.NewForTest(t)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertValidateErr(t, ValidateCSIDriverUpdate(context.Background(), gates, cd, stored(tt.mutate), stored()), tt.want)
		})
	}
}
