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
	"strings"
	"testing"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/preview"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

func TestValidateCreateExternalVolumeClassRequest(t *testing.T) {
	evc := field.NewPath("external_volume_class")
	csi := evc.Child("csi")
	tests := []struct {
		name   string
		mutate func(*ateapi.ExternalVolumeClass)
		want   field.ErrorList
	}{{
		name: "valid",
	}, {
		name: "node publish Secret name template",
		mutate: func(c *ateapi.ExternalVolumeClass) {
			c.Csi.Parameters = map[string]string{"csi.storage.k8s.io/node-publish-secret-name": "mount-${pv.name}", "csi.storage.k8s.io/node-publish-secret-namespace": "storage"}
		},
	}, {
		name: "node publish Secret without namespace",
		mutate: func(c *ateapi.ExternalVolumeClass) {
			c.Csi.Parameters = map[string]string{"csi.storage.k8s.io/node-publish-secret-name": "mount"}
		},
		want: field.ErrorList{field.Invalid(csi.Child("parameters"), nil, "")},
	}, {
		name:   "missing csi backend",
		mutate: func(c *ateapi.ExternalVolumeClass) { c.Csi = nil },
		want:   field.ErrorList{field.Invalid(evc, "", "").WithOrigin("union")},
	}, {
		name:   "missing csi_driver",
		mutate: func(c *ateapi.ExternalVolumeClass) { c.Csi.CsiDriver = nil },
		want:   field.ErrorList{field.Required(csi.Child("csi_driver"), "")},
	}, {
		name:   "metadata.atespace must be empty",
		mutate: func(c *ateapi.ExternalVolumeClass) { c.Metadata.Atespace = "as" },
		want:   field.ErrorList{field.Forbidden(evc.Child("metadata", "atespace"), "")},
	}, {
		name:   "csi_driver.atespace must be empty",
		mutate: func(c *ateapi.ExternalVolumeClass) { c.Csi.CsiDriver.Atespace = "as" },
		want:   field.ErrorList{field.Forbidden(csi.Child("csi_driver", "atespace"), "")},
	}, {
		name:   "missing csi_driver.name",
		mutate: func(c *ateapi.ExternalVolumeClass) { c.Csi.CsiDriver.Name = "" },
		want:   field.ErrorList{field.Required(csi.Child("csi_driver", "name"), "")},
	}, {
		name:   "invalid csi_driver.name",
		mutate: func(c *ateapi.ExternalVolumeClass) { c.Csi.CsiDriver.Name = "Bad_Driver" },
		want:   field.ErrorList{field.Invalid(csi.Child("csi_driver", "name"), nil, "").WithOrigin("format=k8s-short-name")},
	}, {
		name:   "16 parameters (at bound)",
		mutate: func(c *ateapi.ExternalVolumeClass) { c.Csi.Parameters = selectorLabelsOfSize(16) },
	}, {
		name:   "too many parameters",
		mutate: func(c *ateapi.ExternalVolumeClass) { c.Csi.Parameters = selectorLabelsOfSize(17) },
		want:   field.ErrorList{field.TooMany(csi.Child("parameters"), 17, 16).WithOrigin("maxProperties")},
	}, {
		name:   "empty parameter key",
		mutate: func(c *ateapi.ExternalVolumeClass) { c.Csi.Parameters = map[string]string{"": "v"} },
		want:   field.ErrorList{field.TooShort(csi.Child("parameters"), "", 1).WithOrigin("minLength")},
	}, {
		name: "128-byte parameter key (at bound)",
		mutate: func(c *ateapi.ExternalVolumeClass) {
			c.Csi.Parameters = map[string]string{strings.Repeat("k", 128): "v"}
		},
	}, {
		name: "129-byte parameter key",
		mutate: func(c *ateapi.ExternalVolumeClass) {
			c.Csi.Parameters = map[string]string{strings.Repeat("k", 129): "v"}
		},
		want: field.ErrorList{field.TooLong(csi.Child("parameters"), "", 128).WithOrigin("maxBytes")},
	}, {
		name: "multi-byte parameter key over 128 bytes (65 runes, 130 bytes)",
		mutate: func(c *ateapi.ExternalVolumeClass) {
			c.Csi.Parameters = map[string]string{strings.Repeat("é", 65): "v"}
		},
		want: field.ErrorList{field.TooLong(csi.Child("parameters"), "", 128).WithOrigin("maxBytes")},
	}, {
		name: "256-byte parameter value (at bound)",
		mutate: func(c *ateapi.ExternalVolumeClass) {
			c.Csi.Parameters = map[string]string{"k": strings.Repeat("v", 256)}
		},
	}, {
		name: "257-byte parameter value",
		mutate: func(c *ateapi.ExternalVolumeClass) {
			c.Csi.Parameters = map[string]string{"k": strings.Repeat("v", 257)}
		},
		want: field.ErrorList{field.TooLong(csi.Child("parameters").Key("k"), "", 256).WithOrigin("maxBytes")},
	}, {
		name: "1024-byte parameters total (at bound)",
		mutate: func(c *ateapi.ExternalVolumeClass) {
			c.Csi.Parameters = make(map[string]string, 4)
			for i := range 4 {
				c.Csi.Parameters[strings.Repeat("a", 3)+string(rune('a'+i))] = strings.Repeat("v", 252)
			}
		},
	}, {
		name: "1025-byte parameters total",
		mutate: func(c *ateapi.ExternalVolumeClass) {
			c.Csi.Parameters = make(map[string]string, 5)
			for i := range 4 {
				c.Csi.Parameters[strings.Repeat("a", 3)+string(rune('a'+i))] = strings.Repeat("v", 252)
			}
			c.Csi.Parameters["z"] = ""
		},
		want: field.ErrorList{field.TooLong(csi.Child("parameters"), nil, 1024)},
	}, {
		name:   "parameter value with NUL byte",
		mutate: func(c *ateapi.ExternalVolumeClass) { c.Csi.Parameters = map[string]string{"k": "v\x00x"} },
		want:   field.ErrorList{field.Invalid(csi.Child("parameters").Key("k"), nil, "")},
	}, {
		name:   "valid mount_options",
		mutate: func(c *ateapi.ExternalVolumeClass) { c.Csi.MountOptions = []string{"nfsvers=4.1", "noatime"} },
	}, {
		name:   "empty mount_options item",
		mutate: func(c *ateapi.ExternalVolumeClass) { c.Csi.MountOptions = []string{""} },
		want:   field.ErrorList{field.TooShort(csi.Child("mount_options").Index(0), "", 1).WithOrigin("minLength")},
	}, {
		name:   "256-byte mount_options item (at bound)",
		mutate: func(c *ateapi.ExternalVolumeClass) { c.Csi.MountOptions = []string{strings.Repeat("a", 256)} },
	}, {
		name:   "257-byte mount_options item",
		mutate: func(c *ateapi.ExternalVolumeClass) { c.Csi.MountOptions = []string{strings.Repeat("a", 257)} },
		want:   field.ErrorList{field.TooLong(csi.Child("mount_options").Index(0), "", 256).WithOrigin("maxBytes")},
	}, {
		name:   "multi-byte mount_options item over 256 bytes",
		mutate: func(c *ateapi.ExternalVolumeClass) { c.Csi.MountOptions = []string{strings.Repeat("é", 129)} },
		want:   field.ErrorList{field.TooLong(csi.Child("mount_options").Index(0), "", 256).WithOrigin("maxBytes")},
	}, {
		name:   "16 mount_options (at bound)",
		mutate: func(c *ateapi.ExternalVolumeClass) { c.Csi.MountOptions = slices.Repeat([]string{"ro"}, 16) },
	}, {
		name:   "too many mount_options",
		mutate: func(c *ateapi.ExternalVolumeClass) { c.Csi.MountOptions = slices.Repeat([]string{"ro"}, 17) },
		want:   field.ErrorList{field.TooMany(csi.Child("mount_options"), 17, 16).WithOrigin("maxItems")},
	}, {
		name: "512-byte mount_options total (at bound)",
		mutate: func(c *ateapi.ExternalVolumeClass) {
			c.Csi.MountOptions = slices.Repeat([]string{strings.Repeat("a", 256)}, 2)
		},
	}, {
		name: "513-byte mount_options total",
		mutate: func(c *ateapi.ExternalVolumeClass) {
			c.Csi.MountOptions = append(slices.Repeat([]string{strings.Repeat("a", 256)}, 2), "x")
		},
		want: field.ErrorList{field.TooLong(csi.Child("mount_options"), nil, 512)},
	}, {
		name:   "mount_options with control character",
		mutate: func(c *ateapi.ExternalVolumeClass) { c.Csi.MountOptions = []string{"ro\x00"} },
		want:   field.ErrorList{field.Invalid(csi.Child("mount_options").Index(0), nil, "")},
	}, {
		name:   "mount_options with surrounding whitespace",
		mutate: func(c *ateapi.ExternalVolumeClass) { c.Csi.MountOptions = []string{" ro"} },
		want:   field.ErrorList{field.Invalid(csi.Child("mount_options").Index(0), nil, "")},
	}}
	gates := preview.NewForTest(t)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := &ateapi.ExternalVolumeClass{
				Metadata: &ateapi.ResourceMetadata{Name: "nfs"},
				Csi:      &ateapi.CsiExternalVolumeClass{CsiDriver: &ateapi.ObjectRef{Name: "csi-nfs"}},
			}
			if tt.mutate != nil {
				tt.mutate(c)
			}
			req := &ateapi.CreateExternalVolumeClassRequest{ExternalVolumeClass: c}
			assertValidateErr(t, ValidateCreateExternalVolumeClassRequest(context.Background(), gates, req), tt.want)
		})
	}
	t.Run("missing external_volume_class", func(t *testing.T) {
		assertValidateErr(t, ValidateCreateExternalVolumeClassRequest(context.Background(), gates, &ateapi.CreateExternalVolumeClassRequest{}),
			field.ErrorList{field.Required(evc, "")})
	})
}

var externalVolumeClassRefCases = []struct {
	name string
	ref  *ateapi.ObjectRef
	want field.ErrorList
}{
	{"valid", &ateapi.ObjectRef{Name: "nfs"}, nil},
	{"missing ref", nil, field.ErrorList{field.Required(field.NewPath("external_volume_class"), "")}},
	{"atespace must be empty", &ateapi.ObjectRef{Atespace: "as", Name: "nfs"}, field.ErrorList{field.Forbidden(field.NewPath("external_volume_class", "atespace"), "")}},
	{"missing name", &ateapi.ObjectRef{}, field.ErrorList{field.Required(field.NewPath("external_volume_class", "name"), "")}},
}

func TestValidateGetExternalVolumeClassRequest(t *testing.T) {
	gates := preview.NewForTest(t)
	for _, tt := range externalVolumeClassRefCases {
		t.Run(tt.name, func(t *testing.T) {
			req := &ateapi.GetExternalVolumeClassRequest{ExternalVolumeClass: tt.ref}
			assertValidateErr(t, ValidateGetExternalVolumeClassRequest(context.Background(), gates, req), tt.want)
		})
	}
}

func TestValidateDeleteExternalVolumeClassRequest(t *testing.T) {
	gates := preview.NewForTest(t)
	for _, tt := range externalVolumeClassRefCases {
		t.Run(tt.name, func(t *testing.T) {
			req := &ateapi.DeleteExternalVolumeClassRequest{ExternalVolumeClass: tt.ref}
			assertValidateErr(t, ValidateDeleteExternalVolumeClassRequest(context.Background(), gates, req), tt.want)
		})
	}
}

func TestValidateListExternalVolumeClassesRequest(t *testing.T) {
	gates := preview.NewForTest(t)
	tests := []struct {
		name string
		req  *ateapi.ListExternalVolumeClassesRequest
		want field.ErrorList
	}{
		{"valid", &ateapi.ListExternalVolumeClassesRequest{}, nil},
		{"negative page_size", &ateapi.ListExternalVolumeClassesRequest{Options: &ateapi.ListOptions{PageSize: -1}}, field.ErrorList{field.Invalid(field.NewPath("options", "page_size"), int32(-1), "").WithOrigin("minimum")}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertValidateErr(t, ValidateListExternalVolumeClassesRequest(context.Background(), gates, tt.req), tt.want)
		})
	}
}
