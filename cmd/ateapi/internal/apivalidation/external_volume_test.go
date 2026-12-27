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
	"slices"
	"strconv"
	"strings"
	"testing"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/preview"
	"k8s.io/apimachinery/pkg/api/operation"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

func TestValidateCSIVolume(t *testing.T) {
	path := field.NewPath("csi")
	idPath, driverPath, contextPath, mountPath := path.Child("volume_id"), path.Child("driver_name"), path.Child("volume_context"), path.Child("mount_options")
	capacityPath := path.Child("capacity_bytes")
	valid := func(mutate func(*ateapi.CsiVolumeStatus)) *ateapi.CsiVolumeStatus {
		csi := &ateapi.CsiVolumeStatus{
			VolumeId:      "nfs-server#exports#ctx",
			DriverName:    "nfs.csi.k8s.io",
			VolumeContext: map[string]string{"server": "nfs-server"},
		}
		mutate(csi)
		return csi
	}
	manyEntries := map[string]string{}
	for i := range 17 {
		manyEntries[strconv.Itoa(i)] = ""
	}

	tests := []struct {
		name string
		csi  *ateapi.CsiVolumeStatus
		want field.ErrorList
	}{{
		name: "valid",
		csi:  valid(func(*ateapi.CsiVolumeStatus) {}),
	}, {
		name: "valid without a volume context",
		csi:  valid(func(c *ateapi.CsiVolumeStatus) { c.VolumeContext = nil }),
	}, {
		name: "driver name with a prefix",
		csi:  valid(func(c *ateapi.CsiVolumeStatus) { c.DriverName = "substrate.io/mock" }),
		want: field.ErrorList{field.Invalid(driverPath, nil, "").WithOrigin("format=k8s-long-name")},
	}, {
		name: "no volume ID",
		csi:  valid(func(c *ateapi.CsiVolumeStatus) { c.VolumeId = "" }),
		want: field.ErrorList{field.Required(idPath, "")},
	}, {
		name: "volume ID over 256 bytes",
		csi:  valid(func(c *ateapi.CsiVolumeStatus) { c.VolumeId = strings.Repeat("v", 257) }),
		want: field.ErrorList{field.TooLong(idPath, nil, 256)},
	}, {
		name: "volume ID with a control character",
		csi:  valid(func(c *ateapi.CsiVolumeStatus) { c.VolumeId = "vol\x01" }),
		want: field.ErrorList{field.Invalid(idPath, nil, "")},
	}, {
		name: "volume ID with a trailing space",
		csi:  valid(func(c *ateapi.CsiVolumeStatus) { c.VolumeId = "vol-1 " }),
		want: field.ErrorList{field.Invalid(idPath, nil, "")},
	}, {
		name: "no driver name",
		csi:  valid(func(c *ateapi.CsiVolumeStatus) { c.DriverName = "" }),
		want: field.ErrorList{field.Required(driverPath, "")},
	}, {
		name: "driver name over 63 characters",
		csi:  valid(func(c *ateapi.CsiVolumeStatus) { c.DriverName = strings.Repeat("x", 60) + ".csi" }),
		want: field.ErrorList{field.TooLong(driverPath, nil, 63)},
	}, {
		name: "driver name that is not a DNS subdomain",
		csi:  valid(func(c *ateapi.CsiVolumeStatus) { c.DriverName = "NFS_Driver" }),
		want: field.ErrorList{field.Invalid(driverPath, nil, "").WithOrigin("format=k8s-long-name")},
	}, {
		name: "volume context over 16 entries",
		csi:  valid(func(c *ateapi.CsiVolumeStatus) { c.VolumeContext = manyEntries }),
		want: field.ErrorList{field.TooMany(contextPath, 17, 16)},
	}, {
		name: "volume context with an empty key",
		csi:  valid(func(c *ateapi.CsiVolumeStatus) { c.VolumeContext = map[string]string{"": "v"} }),
		want: field.ErrorList{field.Invalid(contextPath, nil, "")},
	}, {
		name: "volume context key over 128 bytes",
		csi:  valid(func(c *ateapi.CsiVolumeStatus) { c.VolumeContext = map[string]string{strings.Repeat("k", 129): "v"} }),
		want: field.ErrorList{field.TooLong(contextPath, nil, 128)},
	}, {
		name: "volume context value over 256 bytes",
		csi:  valid(func(c *ateapi.CsiVolumeStatus) { c.VolumeContext = map[string]string{"k": strings.Repeat("v", 257)} }),
		want: field.ErrorList{field.TooLong(contextPath.Key("k"), nil, 256)},
	}, {
		name: "volume context value with a NUL byte",
		csi:  valid(func(c *ateapi.CsiVolumeStatus) { c.VolumeContext = map[string]string{"k": "v\x00"} }),
		want: field.ErrorList{field.Invalid(contextPath.Key("k"), nil, "")},
	}, {
		name: "volume context at the entry, key and value bounds",
		csi: valid(func(c *ateapi.CsiVolumeStatus) {
			c.VolumeContext = map[string]string{strings.Repeat("k", 128): strings.Repeat("v", 256)}
			for i := range 15 {
				c.VolumeContext[strconv.Itoa(i)] = ""
			}
		}),
	}, {
		name: "volume context over 1 KiB in total",
		csi: valid(func(c *ateapi.CsiVolumeStatus) {
			c.VolumeContext = map[string]string{}
			for _, k := range []string{"a", "b", "c", "d", "e"} {
				c.VolumeContext[k] = strings.Repeat("v", 204)
			}
		}),
		want: field.ErrorList{field.TooLong(contextPath, nil, 1024)},
	}, {
		name: "valid mount options",
		csi:  valid(func(c *ateapi.CsiVolumeStatus) { c.MountOptions = []string{"nfsvers=4.1", "noatime"} }),
	}, {
		name: "empty mount option",
		csi:  valid(func(c *ateapi.CsiVolumeStatus) { c.MountOptions = []string{""} }),
		want: field.ErrorList{field.TooShort(mountPath.Index(0), "", 1)},
	}, {
		name: "mount option at 256-byte bound",
		csi:  valid(func(c *ateapi.CsiVolumeStatus) { c.MountOptions = []string{strings.Repeat("a", 256)} }),
	}, {
		name: "mount option over 256 bytes",
		csi:  valid(func(c *ateapi.CsiVolumeStatus) { c.MountOptions = []string{strings.Repeat("a", 257)} }),
		want: field.ErrorList{field.TooLong(mountPath.Index(0), nil, 256)},
	}, {
		name: "16 mount options (at bound)",
		csi:  valid(func(c *ateapi.CsiVolumeStatus) { c.MountOptions = slices.Repeat([]string{"ro"}, 16) }),
	}, {
		name: "too many mount options",
		csi:  valid(func(c *ateapi.CsiVolumeStatus) { c.MountOptions = slices.Repeat([]string{"ro"}, 17) }),
		want: field.ErrorList{field.TooMany(mountPath, 17, 16)},
	}, {
		name: "mount options at 512-byte total bound",
		csi:  valid(func(c *ateapi.CsiVolumeStatus) { c.MountOptions = slices.Repeat([]string{strings.Repeat("a", 256)}, 2) }),
	}, {
		name: "mount options over 512-byte total",
		csi: valid(func(c *ateapi.CsiVolumeStatus) {
			c.MountOptions = append(slices.Repeat([]string{strings.Repeat("a", 256)}, 2), "x")
		}),
		want: field.ErrorList{field.TooLong(mountPath, nil, 512)},
	}, {
		name: "mount option with control character",
		csi:  valid(func(c *ateapi.CsiVolumeStatus) { c.MountOptions = []string{"ro\x00"} }),
		want: field.ErrorList{field.Invalid(mountPath.Index(0), nil, "")},
	}, {
		name: "mount option with surrounding whitespace",
		csi:  valid(func(c *ateapi.CsiVolumeStatus) { c.MountOptions = []string{"ro "} }),
		want: field.ErrorList{field.Invalid(mountPath.Index(0), nil, "")},
	}, {
		name: "zero capacity means the provisioned size is unknown",
		csi:  valid(func(c *ateapi.CsiVolumeStatus) { c.CapacityBytes = 0 }),
	}, {
		name: "positive provisioned capacity",
		csi:  valid(func(c *ateapi.CsiVolumeStatus) { c.CapacityBytes = 1 << 30 }),
	}, {
		name: "negative provisioned capacity",
		csi:  valid(func(c *ateapi.CsiVolumeStatus) { c.CapacityBytes = -1 }),
		want: field.ErrorList{field.Invalid(capacityPath, nil, "").WithOrigin("minimum")},
	}}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertValidateErr(t, ValidateCSIVolume(context.Background(), path, tt.csi), tt.want)
		})
	}
}

func TestValidateCSIVolumeID(t *testing.T) {
	path := field.NewPath("volume_id")
	invalid := field.ErrorList{field.Invalid(path, nil, "")}

	tests := []struct {
		name string
		id   string
		want field.ErrorList
	}{{
		name: "valid",
		id:   "nfs-server#exports#ctx",
	}, {
		name: "an interior space",
		id:   "vol 1",
	}, {
		name: "a leading space",
		id:   " vol-1",
		want: invalid,
	}, {
		name: "a trailing space",
		id:   "vol-1 ",
		want: invalid,
	}, {
		name: "a tab",
		id:   "vol\t1",
		want: invalid,
	}, {
		name: "a line break",
		id:   "vol-1\n",
		want: invalid,
	}}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertValidateErr(t, ValidateCSIVolumeID(context.Background(), operation.Operation{}, path, &tt.id, nil), tt.want)
		})
	}
}

func TestValidateCSIVolumeContext(t *testing.T) {
	path := field.NewPath("volume_context")

	tests := []struct {
		name string
		ctx  map[string]string
		want field.ErrorList
	}{{
		name: "valid",
		ctx:  map[string]string{"server": "nfs-server", "share": "/exports/ctx"},
	}, {
		name: "unset",
	}, {
		name: "a key with a NUL byte",
		ctx:  map[string]string{"k\x00ey": "v"},
		want: field.ErrorList{field.Invalid(path, nil, "")},
	}, {
		name: "a value with a NUL byte",
		ctx:  map[string]string{"k": "v\x00alue"},
		want: field.ErrorList{field.Invalid(path.Key("k"), nil, "")},
	}, {
		// A one-byte key and a 1023-byte value fill the 1024-byte total.
		name: "at the size bound",
		ctx:  map[string]string{"k": strings.Repeat("v", 1023)},
	}, {
		// Each entry is small; only the total is over.
		name: "over the size bound",
		ctx:  map[string]string{"a": strings.Repeat("v", 512), "b": strings.Repeat("v", 512)},
		want: field.ErrorList{field.TooLong(path, nil, 1024)},
	}}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertValidateErr(t, ValidateCSIVolumeContext(context.Background(), operation.Operation{}, path, tt.ctx, nil), tt.want)
		})
	}
}

func TestValidateGetExternalVolumeRequest(t *testing.T) {
	volumePath := field.NewPath("external_volume")

	tests := []struct {
		name string
		ref  *ateapi.ObjectRef
		want field.ErrorList
	}{{
		name: "valid",
		ref:  &ateapi.ObjectRef{Atespace: "as", Name: "nm"},
	}, {
		name: "missing external_volume",
		want: field.ErrorList{field.Required(volumePath, "")},
	}, {
		name: "missing external_volume.atespace",
		ref:  &ateapi.ObjectRef{Name: "nm"},
		want: field.ErrorList{field.Required(volumePath.Child("atespace"), "")},
	}, {
		name: "invalid external_volume.atespace",
		ref:  &ateapi.ObjectRef{Atespace: "AS", Name: "nm"},
		want: field.ErrorList{field.Invalid(volumePath.Child("atespace"), nil, "").WithOrigin("format=k8s-short-name")},
	}, {
		name: "missing external_volume.name",
		ref:  &ateapi.ObjectRef{Atespace: "as"},
		want: field.ErrorList{field.Required(volumePath.Child("name"), "")},
	}, {
		name: "invalid external_volume.name",
		ref:  &ateapi.ObjectRef{Atespace: "as", Name: "NM"},
		want: field.ErrorList{field.Invalid(volumePath.Child("name"), nil, "").WithOrigin("format=k8s-short-name")},
	}}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := &ateapi.GetExternalVolumeRequest{ExternalVolume: tt.ref}
			assertValidateErr(t, ValidateGetExternalVolumeRequest(context.Background(), preview.NewForTest(t), req), tt.want)
		})
	}
}

func TestValidateListExternalVolumesRequest(t *testing.T) {
	tests := []struct {
		name string
		req  *ateapi.ListExternalVolumesRequest
		want field.ErrorList
	}{{
		name: "valid across atespaces",
		req:  &ateapi.ListExternalVolumesRequest{},
	}, {
		name: "valid in one atespace",
		req:  &ateapi.ListExternalVolumesRequest{Atespace: "as", Options: &ateapi.ListOptions{PageSize: 10, PageToken: "tok"}},
	}, {
		name: "invalid atespace",
		req:  &ateapi.ListExternalVolumesRequest{Atespace: "AS"},
		want: field.ErrorList{field.Invalid(field.NewPath("atespace"), nil, "").WithOrigin("format=k8s-short-name")},
	}, {
		name: "negative page size",
		req:  &ateapi.ListExternalVolumesRequest{Options: &ateapi.ListOptions{PageSize: -1}},
		want: field.ErrorList{field.Invalid(field.NewPath("options", "page_size"), nil, "").WithOrigin("minimum")},
	}, {
		name: "page token too long",
		req:  &ateapi.ListExternalVolumesRequest{Options: &ateapi.ListOptions{PageToken: strings.Repeat("t", 513)}},
		want: field.ErrorList{field.TooLongCharacters(field.NewPath("options", "page_token"), "", 512).WithOrigin("maxLength")},
	}}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertValidateErr(t, ValidateListExternalVolumesRequest(context.Background(), preview.NewForTest(t), tt.req), tt.want)
		})
	}
}

func TestValidateListUsableExternalVolumesRequest(t *testing.T) {
	atespacePath := field.NewPath("atespace")
	tests := []struct {
		name string
		req  *ateapi.ListUsableExternalVolumesRequest
		want field.ErrorList
	}{{
		name: "valid",
		req:  &ateapi.ListUsableExternalVolumesRequest{Atespace: &ateapi.ObjectRef{Name: "team-b"}},
	}, {
		name: "missing atespace",
		req:  &ateapi.ListUsableExternalVolumesRequest{},
		want: field.ErrorList{field.Required(atespacePath, "")},
	}, {
		name: "atespace.atespace set",
		req:  &ateapi.ListUsableExternalVolumesRequest{Atespace: &ateapi.ObjectRef{Atespace: "team-a", Name: "team-b"}},
		want: field.ErrorList{field.Forbidden(atespacePath.Child("atespace"), "")},
	}, {
		name: "invalid atespace name",
		req:  &ateapi.ListUsableExternalVolumesRequest{Atespace: &ateapi.ObjectRef{Name: "Team B"}},
		want: field.ErrorList{field.Invalid(atespacePath.Child("name"), nil, "").WithOrigin("format=k8s-short-name")},
	}, {
		name: "negative page size",
		req: &ateapi.ListUsableExternalVolumesRequest{
			Atespace: &ateapi.ObjectRef{Name: "team-b"},
			Options:  &ateapi.ListOptions{PageSize: -1},
		},
		want: field.ErrorList{field.Invalid(field.NewPath("options", "page_size"), nil, "").WithOrigin("minimum")},
	}, {
		name: "page token too long",
		req: &ateapi.ListUsableExternalVolumesRequest{
			Atespace: &ateapi.ObjectRef{Name: "team-b"},
			Options:  &ateapi.ListOptions{PageToken: strings.Repeat("t", 513)},
		},
		want: field.ErrorList{field.TooLongCharacters(field.NewPath("options", "page_token"), "", 512).WithOrigin("maxLength")},
	}}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertValidateErr(t, ValidateListUsableExternalVolumesRequest(context.Background(), preview.NewForTest(t), tt.req), tt.want)
		})
	}
}
