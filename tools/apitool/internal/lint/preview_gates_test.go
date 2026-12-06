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
	"k8s.io/gengo/v2/codetags"

	"go.ate.dev/substrate/internal/preview"
	"go.ate.dev/substrate/tools/apitool/internal/lint"
	"go.ate.dev/substrate/tools/apitool/internal/model"
)

func TestPreviewGates(t *testing.T) {
	gates := preview.NewForTest(t, preview.All).Enabled()
	if len(gates) == 0 {
		t.Fatal("need a real gate to test PreviewGates")
	}
	known := gates[0]

	ifDisabledForbidden := func(gate string) codetags.Tag {
		return codetags.Tag{
			Name:      "k8s:ifDisabled",
			Args:      []codetags.Arg{{Value: gate, Type: codetags.ArgTypeString}},
			ValueType: codetags.ValueTypeTag,
			ValueTag:  &codetags.Tag{Name: "k8s:forbidden"},
		}
	}
	methodWithPreview := func(name string, p *model.Preview) model.Method {
		m := rpc(name, "Widget", "Widget")
		m.Preview = p
		return m
	}

	tests := []struct {
		name string
		api  *model.API
		want []lint.Finding
	}{
		{
			name: "ungated method",
			api:  methodAPI(methodWithPreview("ResizeWidget", nil)),
		},
		{
			name: "preview method without require_gate",
			api:  methodAPI(methodWithPreview("GetWidget", &model.Preview{Features: []string{known}})),
		},
		{
			name: "gated method",
			api:  methodAPI(methodWithPreview("ResizeWidget", &model.Preview{Features: []string{known}, RequireGate: known})),
		},
		{
			name: "ungated field",
			api:  messagesAPI(msg("Widget", model.Field{Name: "size"})),
		},
		{
			name: "gated field with ifDisabled",
			api:  messagesAPI(msg("Widget", model.Field{Name: "size", Preview: &model.Preview{Features: []string{known}, RequireGate: known}, Tags: []codetags.Tag{ifDisabledForbidden(known)}})),
		},
		{
			name: "preview field without require_gate",
			api:  messagesAPI(msg("Widget", model.Field{Name: "size", Preview: &model.Preview{Features: []string{known}}})),
		},
		{
			name: "method with unknown gate",
			api:  methodAPI(methodWithPreview("ResizeWidget", &model.Preview{Features: []string{"Colors"}})),
			want: []lint.Finding{
				{Subject: "test.Control.ResizeWidget", Message: `preview gate "Colors" is not a gate in internal/preview`},
			},
		},
		{
			name: "message with unknown gate",
			api:  &model.API{Messages: []model.Message{{FullName: "test.Widget", Name: "Widget", Preview: &model.Preview{Features: []string{"Colors"}}}}},
			want: []lint.Finding{
				{Subject: "test.Widget", Message: `preview gate "Colors" is not a gate in internal/preview`},
			},
		},
		{
			name: "enum with unknown gate",
			api:  &model.API{Enums: []model.Enum{{FullName: "test.Color", Name: "Color", Preview: &model.Preview{Features: []string{"Colors"}}}}},
			want: []lint.Finding{
				{Subject: "test.Color", Message: `preview gate "Colors" is not a gate in internal/preview`},
			},
		},
		{
			name: "field gated by ALL",
			api:  messagesAPI(msg("Widget", model.Field{Name: "size", Preview: &model.Preview{Features: []string{"ALL"}, RequireGate: "ALL"}, Tags: []codetags.Tag{ifDisabledForbidden("ALL")}})),
			want: []lint.Finding{
				{Subject: "test.Widget.size", Message: `preview gate "ALL" is not a gate in internal/preview`},
				{Subject: "test.Widget.size", Message: `preview gate "ALL" is not a gate in internal/preview`},
			},
		},
		{
			name: "require_gate without ifDisabled",
			api:  messagesAPI(msg("Widget", model.Field{Name: "size", Preview: &model.Preview{Features: []string{known}, RequireGate: known}})),
			want: []lint.Finding{
				{Subject: "test.Widget.size", Message: fmt.Sprintf("has preview.require_gate %q, so it needs +k8s:ifDisabled(%s)=+k8s:forbidden", known, known)},
			},
		},
		{
			name: "ifDisabled without require_gate",
			api:  messagesAPI(msg("Widget", model.Field{Name: "size", Preview: &model.Preview{Features: []string{known}}, Tags: []codetags.Tag{ifDisabledForbidden(known)}})),
			want: []lint.Finding{
				{Subject: "test.Widget.size", Message: fmt.Sprintf("has +k8s:ifDisabled(%s)=+k8s:forbidden, so it needs preview.require_gate %q", known, known)},
			},
		},
		{
			name: "ifDisabled without preview",
			api:  messagesAPI(msg("Widget", model.Field{Name: "size", Tags: []codetags.Tag{ifDisabledForbidden(known)}})),
			want: []lint.Finding{
				{Subject: "test.Widget.size", Message: fmt.Sprintf("has +k8s:ifDisabled(%s)=+k8s:forbidden, so it needs preview.require_gate %q", known, known)},
			},
		},
		{
			name: "ifDisabled with another require_gate",
			api:  messagesAPI(msg("Widget", model.Field{Name: "size", Preview: &model.Preview{Features: []string{known}, RequireGate: known}, Tags: []codetags.Tag{ifDisabledForbidden("Colors")}})),
			want: []lint.Finding{
				{Subject: "test.Widget.size", Message: fmt.Sprintf("has preview.require_gate %q, so it needs +k8s:ifDisabled(%s)=+k8s:forbidden", known, known)},
				{Subject: "test.Widget.size", Message: `has +k8s:ifDisabled(Colors)=+k8s:forbidden, so it needs preview.require_gate "Colors"`},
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
