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
	"google.golang.org/protobuf/reflect/protoreflect"
)

var CustomRequestOptions = Rule{
	Name: "custom-request-options",
	Description: `A custom method's "options" field, if present, is typed "{RequestName}.Options" (nested inside the request), ` +
		`and "version" and "uid" belong in "options" rather than at the top level.`,
	Check: forEachCustomMethod(checkCustomRequestOptions),
}

func checkCustomRequestOptions(m customMethod) []Finding {
	want := m.request.FullName.Append("Options")
	hasOptions := findFieldByName(m.request, "options") != nil

	var findings []Finding
	for _, f := range m.request.Fields {
		switch {
		case f.Name == "options":
			if !isMessageOf(f, want) {
				findings = append(findings, m.findingf(`request field "options" is %s, want %s`, typeOf(f), want))
			}
		case f.Kind == protoreflect.MessageKind && f.TypeFullName == want:
			switch {
			case hasOptions:
				findings = append(findings, m.findingf(`request field %q is %s, which already belongs in "options"`, f.Name, typeOf(f)))
			case f.Repeated:
				findings = append(findings, m.findingf(`request field %q is %s, want a singular %s named "options"`, f.Name, typeOf(f), want))
			default:
				findings = append(findings, m.findingf(`request field %q is %s, want it named "options"`, f.Name, typeOf(f)))
			}
		case f.Name == "version" || f.Name == "uid":
			findings = append(findings, m.findingf(`request field %q belongs in "options", not at the top level of the request`, f.Name))
		}
	}
	return findings
}

var CustomOptionsShape = Rule{
	Name:        "custom-options-shape",
	Description: `A custom method's nested "{RequestName}.Options" message has a "uid" (string) field, plus an optional "version" (int64) field - nothing else.`,
	Check:       forEachCustomMethod(checkCustomOptionsShape),
}

func checkCustomOptionsShape(m customMethod) []Finding {
	if m.options == nil {
		return nil
	}
	return checkFields(m.options.FullName, "Options", *m.options,
		required("uid", scalar(protoreflect.StringKind)),
		optional("version", scalar(protoreflect.Int64Kind)),
	)
}
