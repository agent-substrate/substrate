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
	"fmt"
	"testing"

	"github.com/google/go-cmp/cmp"
	"google.golang.org/protobuf/reflect/protoreflect"
	"k8s.io/gengo/v2/codetags"

	"go.ate.dev/substrate/internal/preview"
	"go.ate.dev/substrate/tools/apitool/internal/lint"
	"go.ate.dev/substrate/tools/apitool/internal/model"
)

func TestPreviewGates(t *testing.T) {
	gates := preview.NewForTest(t, preview.All).Enabled()
	if len(gates) < 2 {
		t.Fatal("need at least two real gates to test PreviewGates")
	}
	known, known2 := gates[0], gates[1]

	ifDisabledForbidden := func(gate string) codetags.Tag {
		return codetags.Tag{
			Name:      "k8s:ifDisabled",
			Args:      []codetags.Arg{{Value: gate, Type: codetags.ArgTypeString}},
			ValueType: codetags.ValueTypeTag,
			ValueTag:  &codetags.Tag{Name: "k8s:forbidden"},
		}
	}
	customValidation := codetags.Tag{Name: "k8s:customValidation"}
	gatedShape := model.Enum{
		FullName: "test.Shape",
		Values: []model.EnumValue{
			{Name: "SHAPE_UNSPECIFIED", Number: 0},
			{Name: "SHAPE_ROUND", Number: 1, PreviewGate: &model.EnumValuePreviewGate{Name: known}},
		},
	}
	multiGateShape := model.Enum{
		FullName: "test.Shape",
		Values: []model.EnumValue{
			{Name: "SHAPE_UNSPECIFIED", Number: 0},
			{Name: "SHAPE_ROUND", Number: 1, PreviewGate: &model.EnumValuePreviewGate{Name: known}},
			{Name: "SHAPE_SQUARE", Number: 2, PreviewGate: &model.EnumValuePreviewGate{Name: known2}},
		},
	}
	ungatedShape := model.Enum{
		FullName: "test.Shape",
		Values: []model.EnumValue{
			{Name: "SHAPE_UNSPECIFIED", Number: 0},
			{Name: "SHAPE_ROUND", Number: 1},
		},
	}
	shapeField := func(f model.Field) model.Field {
		f.Name = "shape"
		f.Kind = protoreflect.EnumKind
		f.TypeFullName = "test.Shape"
		return f
	}
	methodWithGate := func(name, gate string) model.Method {
		m := rpc(name, "Widget", "Widget")
		m.PreviewGate = gate
		return m
	}

	tests := []struct {
		name string
		api  *model.API
		want []lint.Finding
	}{
		{
			name: "ungated method",
			api:  methodAPI(methodWithGate("ResizeWidget", "")),
		},
		{
			name: "gated method",
			api:  methodAPI(methodWithGate("ResizeWidget", known)),
		},
		{
			name: "ungated field",
			api:  messagesAPI(msg("Widget", model.Field{Name: "size"})),
		},
		{
			name: "gated field with ifDisabled",
			api:  messagesAPI(msg("Widget", model.Field{Name: "size", PreviewGate: &model.FieldPreviewGate{Name: known}, Tags: []codetags.Tag{ifDisabledForbidden(known)}})),
		},
		{
			name: "gated field allowed when disabled",
			api:  messagesAPI(msg("Widget", model.Field{Name: "size", PreviewGate: &model.FieldPreviewGate{Name: known, AllowWhenDisabled: true}})),
		},
		{
			name: "gated enum value",
			api:  enumAPI([]model.Enum{gatedShape}),
		},
		{
			name: "field using ungated enum",
			api: &model.API{
				Enums:    []model.Enum{ungatedShape},
				Messages: []model.Message{msg("Widget", shapeField(model.Field{}))},
			},
		},
		{
			name: "field using gated enum with customValidation",
			api: &model.API{
				Enums:    []model.Enum{gatedShape},
				Messages: []model.Message{msg("Widget", shapeField(model.Field{Tags: []codetags.Tag{customValidation}}))},
			},
		},
		{
			name: "field using multi-gate enum with customValidation",
			api: &model.API{
				Enums:    []model.Enum{multiGateShape},
				Messages: []model.Message{msg("Widget", shapeField(model.Field{Tags: []codetags.Tag{customValidation}}))},
			},
		},
		{
			name: "field using gated enum covered by same field preview_gate",
			api: &model.API{
				Enums: []model.Enum{gatedShape},
				Messages: []model.Message{msg("Widget", shapeField(model.Field{
					PreviewGate: &model.FieldPreviewGate{Name: known},
					Tags:        []codetags.Tag{ifDisabledForbidden(known)},
				}))},
			},
		},
		{
			name: "field using gated enum covered by same field preview_gate allow_when_disabled",
			api: &model.API{
				Enums: []model.Enum{gatedShape},
				Messages: []model.Message{msg("Widget", shapeField(model.Field{
					PreviewGate: &model.FieldPreviewGate{Name: known, AllowWhenDisabled: true},
				}))},
			},
		},
		{
			name: "method with unknown gate",
			api:  methodAPI(methodWithGate("ResizeWidget", "Colors")),
			want: []lint.Finding{
				{Subject: "test.Control.ResizeWidget", Message: `preview_gate "Colors" is not a gate in internal/preview`},
			},
		},
		{
			name: "field gated by ALL",
			api:  messagesAPI(msg("Widget", model.Field{Name: "size", PreviewGate: &model.FieldPreviewGate{Name: "ALL"}, Tags: []codetags.Tag{ifDisabledForbidden("ALL")}})),
			want: []lint.Finding{
				{Subject: "test.Widget.size", Message: `preview_gate "ALL" is not a gate in internal/preview`},
			},
		},
		{
			name: "enum value with unknown gate",
			api:  enumAPI([]model.Enum{{FullName: "test.Shape", Values: []model.EnumValue{{Name: "SHAPE_ROUND", Number: 1, PreviewGate: &model.EnumValuePreviewGate{Name: "Shapes"}}}}}),
			want: []lint.Finding{
				{Subject: "test.Shape.SHAPE_ROUND", Message: `preview_gate "Shapes" is not a gate in internal/preview`},
			},
		},
		{
			name: "enum value gated by ALL",
			api:  enumAPI([]model.Enum{{FullName: "test.Shape", Values: []model.EnumValue{{Name: "SHAPE_ROUND", Number: 1, PreviewGate: &model.EnumValuePreviewGate{Name: "ALL"}}}}}),
			want: []lint.Finding{
				{Subject: "test.Shape.SHAPE_ROUND", Message: `preview_gate "ALL" is not a gate in internal/preview`},
			},
		},
		{
			name: "enum value with empty gate",
			api:  enumAPI([]model.Enum{{FullName: "test.Shape", Values: []model.EnumValue{{Name: "SHAPE_ROUND", Number: 1, PreviewGate: &model.EnumValuePreviewGate{}}}}}),
			want: []lint.Finding{
				{Subject: "test.Shape.SHAPE_ROUND", Message: `preview_gate "" is not a gate in internal/preview`},
			},
		},
		{
			name: "zero enum value with preview_gate",
			api:  enumAPI([]model.Enum{{FullName: "test.Shape", Values: []model.EnumValue{{Name: "SHAPE_UNSPECIFIED", Number: 0, PreviewGate: &model.EnumValuePreviewGate{Name: known}}}}}),
			want: []lint.Finding{
				{Subject: "test.Shape.SHAPE_UNSPECIFIED", Message: "zero value cannot have a preview_gate"},
			},
		},
		{
			name: "preview_gate without ifDisabled",
			api:  messagesAPI(msg("Widget", model.Field{Name: "size", PreviewGate: &model.FieldPreviewGate{Name: known}})),
			want: []lint.Finding{
				{Subject: "test.Widget.size", Message: fmt.Sprintf("has preview_gate %q, so it needs +k8s:ifDisabled(%s)=+k8s:forbidden or allow_when_disabled", known, known)},
			},
		},
		{
			name: "ifDisabled with allow_when_disabled",
			api:  messagesAPI(msg("Widget", model.Field{Name: "size", PreviewGate: &model.FieldPreviewGate{Name: known, AllowWhenDisabled: true}, Tags: []codetags.Tag{ifDisabledForbidden(known)}})),
			want: []lint.Finding{
				{Subject: "test.Widget.size", Message: fmt.Sprintf("has +k8s:ifDisabled(%s)=+k8s:forbidden, so it needs preview_gate %q without allow_when_disabled", known, known)},
			},
		},
		{
			name: "ifDisabled without preview_gate",
			api:  messagesAPI(msg("Widget", model.Field{Name: "size", Tags: []codetags.Tag{ifDisabledForbidden(known)}})),
			want: []lint.Finding{
				{Subject: "test.Widget.size", Message: fmt.Sprintf("has +k8s:ifDisabled(%s)=+k8s:forbidden, so it needs preview_gate %q without allow_when_disabled", known, known)},
			},
		},
		{
			name: "ifDisabled with another preview_gate",
			api:  messagesAPI(msg("Widget", model.Field{Name: "size", PreviewGate: &model.FieldPreviewGate{Name: known}, Tags: []codetags.Tag{ifDisabledForbidden("Colors")}})),
			want: []lint.Finding{
				{Subject: "test.Widget.size", Message: fmt.Sprintf("has preview_gate %q, so it needs +k8s:ifDisabled(%s)=+k8s:forbidden or allow_when_disabled", known, known)},
				{Subject: "test.Widget.size", Message: `has +k8s:ifDisabled(Colors)=+k8s:forbidden, so it needs preview_gate "Colors" without allow_when_disabled`},
			},
		},
		{
			name: "field using gated enum without customValidation",
			api: &model.API{
				Enums:    []model.Enum{gatedShape},
				Messages: []model.Message{msg("Widget", shapeField(model.Field{}))},
			},
			want: []lint.Finding{
				{Subject: "test.Widget.shape", Message: "uses enum test.Shape, which has preview-gated values, so it needs +k8s:customValidation"},
			},
		},
		{
			name: "field using gated enum with only message-level customValidation",
			api: &model.API{
				Enums: []model.Enum{gatedShape},
				Messages: []model.Message{{
					FullName: "test.Widget",
					Tags:     []codetags.Tag{customValidation},
					Fields:   []model.Field{shapeField(model.Field{})},
				}},
			},
			want: []lint.Finding{
				{Subject: "test.Widget.shape", Message: "uses enum test.Shape, which has preview-gated values, so it needs +k8s:customValidation"},
			},
		},
		{
			name: "repeated field using gated enum without customValidation",
			api: &model.API{
				Enums:    []model.Enum{gatedShape},
				Messages: []model.Message{msg("Widget", shapeField(model.Field{Repeated: true}))},
			},
			want: []lint.Finding{
				{Subject: "test.Widget.shape", Message: "uses enum test.Shape, which has preview-gated values, so it needs +k8s:customValidation"},
			},
		},
		{
			name: "map value using gated enum without customValidation",
			api: &model.API{
				Enums: []model.Enum{gatedShape},
				Messages: []model.Message{msg("Widget", model.Field{
					Name:             "shapes",
					Kind:             protoreflect.MessageKind,
					MapValueKind:     protoreflect.EnumKind,
					MapValueFullName: "test.Shape",
				})},
			},
			want: []lint.Finding{
				{Subject: "test.Widget.shapes", Message: "uses enum test.Shape, which has preview-gated values, so it needs +k8s:customValidation"},
			},
		},
		{
			name: "field using gated enum with different field preview_gate",
			api: &model.API{
				Enums: []model.Enum{gatedShape},
				Messages: []model.Message{msg("Widget", shapeField(model.Field{
					PreviewGate: &model.FieldPreviewGate{Name: known2},
					Tags:        []codetags.Tag{ifDisabledForbidden(known2)},
				}))},
			},
			want: []lint.Finding{
				{Subject: "test.Widget.shape", Message: "uses enum test.Shape, which has preview-gated values, so it needs +k8s:customValidation"},
			},
		},
		{
			name: "field using multi-gate enum with partial field preview_gate",
			api: &model.API{
				Enums: []model.Enum{multiGateShape},
				Messages: []model.Message{msg("Widget", shapeField(model.Field{
					PreviewGate: &model.FieldPreviewGate{Name: known},
					Tags:        []codetags.Tag{ifDisabledForbidden(known)},
				}))},
			},
			want: []lint.Finding{
				{Subject: "test.Widget.shape", Message: "uses enum test.Shape, which has preview-gated values, so it needs +k8s:customValidation"},
			},
		},
		{
			name: "field and enum value with empty preview_gate",
			api: &model.API{
				Enums: []model.Enum{{FullName: "test.Shape", Values: []model.EnumValue{
					{Name: "SHAPE_UNSPECIFIED", Number: 0},
					{Name: "SHAPE_ROUND", Number: 1, PreviewGate: &model.EnumValuePreviewGate{}},
				}}},
				Messages: []model.Message{msg("Widget", shapeField(model.Field{
					PreviewGate: &model.FieldPreviewGate{},
				}))},
			},
			want: []lint.Finding{
				{Subject: "test.Widget.shape", Message: `preview_gate "" is not a gate in internal/preview`},
				{Subject: "test.Shape.SHAPE_ROUND", Message: `preview_gate "" is not a gate in internal/preview`},
				{Subject: "test.Widget.shape", Message: "uses enum test.Shape, which has preview-gated values, so it needs +k8s:customValidation"},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			findings, err := lint.PreviewGates.Check(tt.api)
			if err != nil {
				t.Fatalf("Check() error = %v", err)
			}
			if diff := cmp.Diff(tt.want, findings); diff != "" {
				t.Errorf("Check() findings mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
