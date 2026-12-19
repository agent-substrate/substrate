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

package lint

import (
	"slices"

	"google.golang.org/protobuf/reflect/protoreflect"
	"k8s.io/gengo/v2/codetags"

	"go.ate.dev/substrate/internal/preview"
	"go.ate.dev/substrate/tools/apitool/internal/model"
)

var PreviewGates = Rule{
	Name:        "preview-gates",
	Description: "Every preview_gate on a method, field, or enum value names a gate in internal/preview, zero enum values are not gated, a field has preview_gate set to <Gate> without allow_when_disabled exactly when it has +k8s:ifDisabled(<Gate>)=+k8s:forbidden, and fields using an enum with preview-gated values have +k8s:customValidation or a covering field preview_gate.",
	Check: allOf(
		forEachMethod(checkMethodPreviewGate),
		forEachField(checkFieldPreviewGate),
		forEachEnum(checkEnumValuePreviewGates),
		checkEnumFieldPreviewGates,
	),
}

func checkMethodPreviewGate(rpc model.Method) []Finding {
	if rpc.PreviewGate == "" {
		return nil
	}
	return checkGateName(subjectOf(rpc), rpc.PreviewGate)
}

func checkEnumValuePreviewGates(e model.Enum) []Finding {
	var findings []Finding
	for _, v := range e.Values {
		if v.PreviewGate == nil {
			continue
		}
		subject := e.FullName.Append(v.Name)
		if v.Number == 0 {
			findings = append(findings, findingf(subject, "zero value cannot have a preview_gate"))
		}
		findings = append(findings, checkGateName(subject, v.PreviewGate.Name)...)
	}
	return findings
}

func checkEnumFieldPreviewGates(api *model.API) ([]Finding, error) {
	enumGates := map[protoreflect.FullName][]string{}
	for _, e := range api.Enums {
		for _, v := range e.Values {
			if v.PreviewGate == nil {
				continue
			}
			if !slices.Contains(enumGates[e.FullName], v.PreviewGate.Name) {
				enumGates[e.FullName] = append(enumGates[e.FullName], v.PreviewGate.Name)
			}
		}
	}

	var findings []Finding
	for _, m := range api.Messages {
		for _, f := range m.Fields {
			subject := m.FullName.Append(f.Name)
			enumName, ok := fieldEnumType(f)
			gates := enumGates[enumName]
			if !ok || len(gates) == 0 {
				continue
			}
			if !fieldCoversEnumGates(f, gates) {
				findings = append(findings, findingf(subject,
					"uses enum %s, which has preview-gated values, so it needs +k8s:customValidation", enumName))
			}
		}
	}
	return findings, nil
}

func fieldEnumType(f model.Field) (protoreflect.FullName, bool) {
	if f.Kind == protoreflect.EnumKind {
		return f.TypeFullName, true
	}
	if f.MapValueKind == protoreflect.EnumKind {
		return f.MapValueFullName, true
	}
	return "", false
}

func fieldCoversEnumGates(f model.Field, gates []string) bool {
	if hasTag(f.Tags, "k8s:customValidation") {
		return true
	}
	for _, gate := range gates {
		if gate == "" || f.PreviewGate == nil || f.PreviewGate.Name != gate {
			return false
		}
	}
	return true
}

func hasTag(tags []codetags.Tag, name string) bool {
	for _, tag := range tags {
		if tag.Name == name {
			return true
		}
	}
	return false
}

func checkFieldPreviewGate(m model.Message, f model.Field) []Finding {
	subject := m.FullName.Append(f.Name)
	tagGates := gatesFromTags(f.Tags)

	var findings []Finding
	// enforced is the gate the field's ifDisabled tag must name, if any.
	var enforced string
	if g := f.PreviewGate; g != nil {
		findings = append(findings, checkGateName(subject, g.Name)...)
		if !g.AllowWhenDisabled {
			enforced = g.Name
		}
	}
	if enforced != "" && !slices.Contains(tagGates, enforced) {
		findings = append(findings, findingf(subject, "has preview_gate %q, so it needs +k8s:ifDisabled(%s)=+k8s:forbidden or allow_when_disabled", enforced, enforced))
	}
	for _, gate := range tagGates {
		if gate != enforced {
			findings = append(findings, findingf(subject, "has +k8s:ifDisabled(%s)=+k8s:forbidden, so it needs preview_gate %q without allow_when_disabled", gate, gate))
		}
	}
	return findings
}

// gatesFromTags returns the gate name from each
// +k8s:ifDisabled(<Gate>)=+k8s:forbidden tag in tags.
func gatesFromTags(tags []codetags.Tag) []string {
	var gates []string
	for _, tag := range tags {
		if tag.Name != "k8s:ifDisabled" || tag.ValueTag == nil || tag.ValueTag.Name != "k8s:forbidden" {
			continue
		}
		if gate, ok := tag.PositionalArg(); ok {
			gates = append(gates, gate.Value)
		}
	}
	return gates
}

func checkGateName(subject protoreflect.FullName, gate string) []Finding {
	if gate == preview.All || preview.Verify(gate) != nil {
		return []Finding{findingf(subject, "preview_gate %q is not a gate in internal/preview", gate)}
	}
	return nil
}
