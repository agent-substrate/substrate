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

package lint_test

import (
	"testing"

	"github.com/google/go-cmp/cmp"
	"google.golang.org/protobuf/reflect/protoreflect"

	"go.ate.dev/substrate/tools/apitool/internal/lint"
	"go.ate.dev/substrate/tools/apitool/internal/model"
)

func nestedMsg(parent, name string, fields ...model.Field) model.Message {
	parentFull := protoreflect.FullName("test." + parent)
	return model.Message{
		FullName:       parentFull.Append(protoreflect.Name(name)),
		Name:           parent + "." + name,
		ParentFullName: parentFull,
		Fields:         fields,
	}
}

func TestCustomRequestOptions(t *testing.T) {
	widgetRef := model.Field{Name: "widget", Kind: protoreflect.MessageKind, TypeFullName: "substrate.ateapi.v1.ObjectRef"}
	nestedOptsField := model.Field{Name: "options", Kind: protoreflect.MessageKind, TypeFullName: "test.DrainWidgetRequest.Options"}
	version := model.Field{Name: "version", Kind: protoreflect.Int64Kind, TypeDisplay: "int64"}
	uid := model.Field{Name: "uid", Kind: protoreflect.StringKind, TypeDisplay: "string"}

	tests := []struct {
		name    string
		api     *model.API
		want    []lint.Finding
		wantErr bool
	}{
		{
			name: "no options field, with method-specific input",
			api: methodAPI(rpc("DrainWidget", "Widget", "DrainWidgetResponse"),
				resource("Widget", nil),
				msg("DrainWidgetRequest", widgetRef, model.Field{Name: "reason", Kind: protoreflect.StringKind, TypeDisplay: "string"})),
		},
		{
			name: "nested Options field",
			api: methodAPI(rpc("DrainWidget", "Widget", "DrainWidgetResponse"),
				resource("Widget", nil),
				msg("DrainWidgetRequest", widgetRef, nestedOptsField),
				nestedMsg("DrainWidgetRequest", "Options", version, uid)),
		},
		{
			name: "top-level options message instead of nested Options",
			api: methodAPI(rpc("DrainWidget", "Widget", "DrainWidgetResponse"),
				resource("Widget", nil),
				msg("DrainWidgetRequest", widgetRef, model.Field{Name: "options", Kind: protoreflect.MessageKind, TypeFullName: "test.DrainOptions"}),
				msg("DrainOptions", version, uid)),
			want: []lint.Finding{
				{Subject: "test.Control.DrainWidget", Message: `request field "options" is test.DrainOptions, want test.DrainWidgetRequest.Options`},
			},
		},
		{
			name: "options field is repeated",
			api: methodAPI(rpc("DrainWidget", "Widget", "DrainWidgetResponse"),
				resource("Widget", nil),
				msg("DrainWidgetRequest", widgetRef, model.Field{Name: "options", Repeated: true, Kind: protoreflect.MessageKind, TypeFullName: "test.DrainWidgetRequest.Options"}),
				nestedMsg("DrainWidgetRequest", "Options", version, uid)),
			want: []lint.Finding{
				{Subject: "test.Control.DrainWidget", Message: `request field "options" is repeated test.DrainWidgetRequest.Options, want test.DrainWidgetRequest.Options`},
			},
		},
		{
			name: "options field is a scalar",
			api: methodAPI(rpc("DrainWidget", "Widget", "DrainWidgetResponse"),
				resource("Widget", nil),
				msg("DrainWidgetRequest", widgetRef, model.Field{Name: "options", Kind: protoreflect.StringKind, TypeDisplay: "string"})),
			want: []lint.Finding{
				{Subject: "test.Control.DrainWidget", Message: `request field "options" is string, want test.DrainWidgetRequest.Options`},
			},
		},
		{
			name: "options field is a map",
			api: methodAPI(rpc("DrainWidget", "Widget", "DrainWidgetResponse"),
				resource("Widget", nil),
				msg("DrainWidgetRequest", widgetRef, model.Field{Name: "options", Kind: protoreflect.MessageKind, TypeDisplay: "map<string, string>", MapValueKind: protoreflect.StringKind})),
			want: []lint.Finding{
				{Subject: "test.Control.DrainWidget", Message: `request field "options" is map<string, string>, want test.DrainWidgetRequest.Options`},
			},
		},
		{
			name: "nested Options field misnamed",
			api: methodAPI(rpc("DrainWidget", "Widget", "DrainWidgetResponse"),
				resource("Widget", nil),
				msg("DrainWidgetRequest", widgetRef, model.Field{Name: "opts", Kind: protoreflect.MessageKind, TypeFullName: "test.DrainWidgetRequest.Options"}),
				nestedMsg("DrainWidgetRequest", "Options", version, uid)),
			want: []lint.Finding{
				{Subject: "test.Control.DrainWidget", Message: `request field "opts" is test.DrainWidgetRequest.Options, want it named "options"`},
			},
		},
		{
			name: "repeated misnamed nested Options field",
			api: methodAPI(rpc("DrainWidget", "Widget", "DrainWidgetResponse"),
				resource("Widget", nil),
				msg("DrainWidgetRequest", widgetRef, model.Field{Name: "opts", Repeated: true, Kind: protoreflect.MessageKind, TypeFullName: "test.DrainWidgetRequest.Options"}),
				nestedMsg("DrainWidgetRequest", "Options", version, uid)),
			want: []lint.Finding{
				{Subject: "test.Control.DrainWidget", Message: `request field "opts" is repeated test.DrainWidgetRequest.Options, want a singular test.DrainWidgetRequest.Options named "options"`},
			},
		},
		{
			name: "duplicate nested Options field alongside options",
			api: methodAPI(rpc("DrainWidget", "Widget", "DrainWidgetResponse"),
				resource("Widget", nil),
				msg("DrainWidgetRequest", widgetRef, nestedOptsField, model.Field{Name: "extra", Kind: protoreflect.MessageKind, TypeFullName: "test.DrainWidgetRequest.Options"}),
				nestedMsg("DrainWidgetRequest", "Options", version, uid)),
			want: []lint.Finding{
				{Subject: "test.Control.DrainWidget", Message: `request field "extra" is test.DrainWidgetRequest.Options, which already belongs in "options"`},
			},
		},
		{
			name: "loose top-level version and uid fields",
			api: methodAPI(rpc("DrainWidget", "Widget", "DrainWidgetResponse"),
				resource("Widget", nil),
				msg("DrainWidgetRequest", widgetRef, version, uid)),
			want: []lint.Finding{
				{Subject: "test.Control.DrainWidget", Message: `request field "version" belongs in "options", not at the top level of the request`},
				{Subject: "test.Control.DrainWidget", Message: `request field "uid" belongs in "options", not at the top level of the request`},
			},
		},
		{
			name: "standard method is not checked",
			api: methodAPI(rpc("DeleteWidget", "Widget", "Widget"),
				resource("Widget", nil),
				msg("DeleteWidgetRequest", widgetRef, model.Field{Name: "options", Kind: protoreflect.MessageKind, TypeFullName: "substrate.ateapi.v1.DeleteOptions"})),
		},
		{
			name: "method with no resource annotation",
			api: methodAPI(rpc("DrainWidget", "", "DrainWidgetResponse"),
				resource("Widget", nil),
				msg("DrainWidgetRequest", widgetRef)),
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			findings, err := lint.CustomRequestOptions.Check(tt.api)
			if (err != nil) != tt.wantErr {
				t.Fatalf("Check() error = %v, want an error: %v", err, tt.wantErr)
			}
			if diff := cmp.Diff(tt.want, findings); diff != "" {
				t.Errorf("Check() findings mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestCustomOptionsShape(t *testing.T) {
	widgetRef := model.Field{Name: "widget", Kind: protoreflect.MessageKind, TypeFullName: "substrate.ateapi.v1.ObjectRef"}
	nestedOptsField := model.Field{Name: "options", Kind: protoreflect.MessageKind, TypeFullName: "test.DrainWidgetRequest.Options"}
	version := model.Field{Name: "version", Kind: protoreflect.Int64Kind, TypeDisplay: "int64"}
	uid := model.Field{Name: "uid", Kind: protoreflect.StringKind, TypeDisplay: "string"}
	mode := model.Field{Name: "mode", Kind: protoreflect.EnumKind, TypeFullName: "test.DrainMode"}

	tests := []struct {
		name string
		api  *model.API
		want []lint.Finding
	}{
		{
			name: "no options field",
			api: methodAPI(rpc("DrainWidget", "Widget", "DrainWidgetResponse"),
				resource("Widget", nil),
				msg("DrainWidgetRequest", widgetRef)),
		},
		{
			name: "nested Options with version and uid",
			api: methodAPI(rpc("DrainWidget", "Widget", "DrainWidgetResponse"),
				resource("Widget", nil),
				msg("DrainWidgetRequest", widgetRef, nestedOptsField),
				nestedMsg("DrainWidgetRequest", "Options", version, uid)),
		},
		{
			name: "nested Options with uid alone",
			api: methodAPI(rpc("DrainWidget", "Widget", "DrainWidgetResponse"),
				resource("Widget", nil),
				msg("DrainWidgetRequest", widgetRef, nestedOptsField),
				nestedMsg("DrainWidgetRequest", "Options", uid)),
		},
		{
			name: "empty nested Options",
			api: methodAPI(rpc("DrainWidget", "Widget", "DrainWidgetResponse"),
				resource("Widget", nil),
				msg("DrainWidgetRequest", widgetRef, nestedOptsField),
				nestedMsg("DrainWidgetRequest", "Options")),
			want: []lint.Finding{
				{Subject: "test.DrainWidgetRequest.Options", Message: `Options has no "uid" string field`},
			},
		},
		{
			name: "extra field beyond version and uid",
			api: methodAPI(rpc("DrainWidget", "Widget", "DrainWidgetResponse"),
				resource("Widget", nil),
				msg("DrainWidgetRequest", widgetRef, nestedOptsField),
				nestedMsg("DrainWidgetRequest", "Options", mode, version, uid)),
			want: []lint.Finding{
				{Subject: "test.DrainWidgetRequest.Options", Message: `Options field "mode" is not allowed - want only "uid" string and optional "version" int64`},
			},
		},
		{
			name: "missing uid",
			api: methodAPI(rpc("DrainWidget", "Widget", "DrainWidgetResponse"),
				resource("Widget", nil),
				msg("DrainWidgetRequest", widgetRef, nestedOptsField),
				nestedMsg("DrainWidgetRequest", "Options", version)),
			want: []lint.Finding{
				{Subject: "test.DrainWidgetRequest.Options", Message: `Options has no "uid" string field`},
			},
		},
		{
			name: "extra field without uid or version",
			api: methodAPI(rpc("DrainWidget", "Widget", "DrainWidgetResponse"),
				resource("Widget", nil),
				msg("DrainWidgetRequest", widgetRef, nestedOptsField),
				nestedMsg("DrainWidgetRequest", "Options", mode)),
			want: []lint.Finding{
				{Subject: "test.DrainWidgetRequest.Options", Message: `Options field "mode" is not allowed - want only "uid" string and optional "version" int64`},
				{Subject: "test.DrainWidgetRequest.Options", Message: `Options has no "uid" string field`},
			},
		},
		{
			name: "version wrong type",
			api: methodAPI(rpc("DrainWidget", "Widget", "DrainWidgetResponse"),
				resource("Widget", nil),
				msg("DrainWidgetRequest", widgetRef, nestedOptsField),
				nestedMsg("DrainWidgetRequest", "Options", model.Field{Name: "version", Kind: protoreflect.Int32Kind, TypeDisplay: "int32"}, uid)),
			want: []lint.Finding{
				{Subject: "test.DrainWidgetRequest.Options", Message: `Options field "version" is int32, want int64`},
			},
		},
		{
			name: "uid wrong type",
			api: methodAPI(rpc("DrainWidget", "Widget", "DrainWidgetResponse"),
				resource("Widget", nil),
				msg("DrainWidgetRequest", widgetRef, nestedOptsField),
				nestedMsg("DrainWidgetRequest", "Options", version, model.Field{Name: "uid", Kind: protoreflect.Int64Kind, TypeDisplay: "int64"})),
			want: []lint.Finding{
				{Subject: "test.DrainWidgetRequest.Options", Message: `Options field "uid" is int64, want string`},
			},
		},
		{
			name: "repeated version and uid",
			api: methodAPI(rpc("DrainWidget", "Widget", "DrainWidgetResponse"),
				resource("Widget", nil),
				msg("DrainWidgetRequest", widgetRef, nestedOptsField),
				nestedMsg("DrainWidgetRequest", "Options",
					model.Field{Name: "version", Repeated: true, Kind: protoreflect.Int64Kind, TypeDisplay: "repeated int64"},
					model.Field{Name: "uid", Repeated: true, Kind: protoreflect.StringKind, TypeDisplay: "repeated string"})),
			want: []lint.Finding{
				{Subject: "test.DrainWidgetRequest.Options", Message: `Options field "version" is repeated int64, want int64`},
				{Subject: "test.DrainWidgetRequest.Options", Message: `Options field "uid" is repeated string, want string`},
			},
		},
		{
			name: "standard method is not checked",
			api: methodAPI(rpc("ListWidgets", "Widget", "ListWidgetsResponse"),
				resource("Widget", nil),
				msg("ListWidgetsRequest"),
				nestedMsg("ListWidgetsRequest", "Options")),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			findings, err := lint.CustomOptionsShape.Check(tt.api)
			if err != nil {
				t.Fatalf("Check() error = %v", err)
			}
			if diff := cmp.Diff(tt.want, findings); diff != "" {
				t.Errorf("Check() findings mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
