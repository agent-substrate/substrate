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
	Description: "Every preview gate names a gate in internal/preview, and a field has preview.require_gate set to <Gate> exactly when it has +k8s:ifDisabled(<Gate>)=+k8s:forbidden.",
	Check: allOf(
		forEachMethod(checkMethodPreview),
		forEachField(checkFieldPreview),
		forEachMessage(checkMessagePreview),
		forEachEnum(checkEnumPreview),
	),
}

func checkMethodPreview(rpc model.Method) []Finding {
	return checkPreviewGates(subjectOf(rpc), rpc.Preview)
}

func checkMessagePreview(m model.Message) []Finding {
	return checkPreviewGates(m.FullName, m.Preview)
}

func checkEnumPreview(e model.Enum) []Finding {
	return checkPreviewGates(e.FullName, e.Preview)
}

func checkFieldPreview(m model.Message, f model.Field) []Finding {
	subject := m.FullName.Append(f.Name)
	tagGates := gatesFromTags(f.Tags)

	findings := checkPreviewGates(subject, f.Preview)
	var enforced string
	if f.Preview != nil {
		enforced = f.Preview.RequireGate
	}
	if enforced != "" && !slices.Contains(tagGates, enforced) {
		findings = append(findings, findingf(subject, "has preview.require_gate %q, so it needs +k8s:ifDisabled(%s)=+k8s:forbidden", enforced, enforced))
	}
	for _, gate := range tagGates {
		if gate != enforced {
			findings = append(findings, findingf(subject, "has +k8s:ifDisabled(%s)=+k8s:forbidden, so it needs preview.require_gate %q", gate, gate))
		}
	}
	return findings
}

func checkPreviewGates(subject protoreflect.FullName, p *model.Preview) []Finding {
	if p == nil {
		return nil
	}
	var findings []Finding
	for _, gate := range p.Features {
		findings = append(findings, checkGateName(subject, gate)...)
	}
	if p.RequireGate != "" {
		findings = append(findings, checkGateName(subject, p.RequireGate)...)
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
		return []Finding{findingf(subject, "preview gate %q is not a gate in internal/preview", gate)}
	}
	return nil
}
