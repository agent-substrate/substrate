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

package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/google/go-cmp/cmp"

	"go.ate.dev/substrate/internal/preview"
)

func TestRenderGates(t *testing.T) {
	gates := []preview.GateInfo{
		{
			Name:         "ClientGate",
			IntroducedIn: "v1.1",
			ClientOptIn:  true,
			Description:  "Client-gated feature.",
			Docs: []preview.DocLink{
				{Title: "Guide A", Path: "../guides/a.md"},
				{Title: "Guide B", Path: "b.md#sec"},
			},
		},
		{
			Name:         "GraduatedGate",
			IntroducedIn: "v1.1",
			GraduatedIn:  "v1.2",
			Description:  "Graduated feature.",
		},
		{
			Name:         "ServerGate",
			IntroducedIn: "v1.0",
			Description:  "Server-only feature.",
		},
	}

	got := renderGates(gates)
	want := "<!-- Do not edit this section by hand. Edit internal/preview/preview.go and run hack/update/codegen.sh. -->\n" +
		"\n### `ClientGate`\n\n" +
		"Client-gated feature.\n\n" +
		"- Enable: `--preview=ClientGate` on the server and client opt-in (`kubectl ate --preview` or `Ate-Preview-Allowed: true`).\n" +
		"- Version: introduced in v1.1 (off by default).\n" +
		"- Docs: [Guide A](../guides/a.md), [Guide B](b.md#sec)\n" +
		"\n### `GraduatedGate`\n\n" +
		"Graduated feature.\n\n" +
		"- Enable: on by default since v1.2 (`--preview=GraduatedGate` is still accepted for compatibility).\n" +
		"- Version: introduced in v1.1, graduated in v1.2.\n" +
		"\n### `ServerGate`\n\n" +
		"Server-only feature.\n\n" +
		"- Enable: `--preview=ServerGate` on the server (no client opt-in required).\n" +
		"- Version: introduced in v1.0 (off by default).\n"

	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("renderGates mismatch (-want +got):\n%s", diff)
	}
}

func TestReplaceSection(t *testing.T) {
	tests := []struct {
		name    string
		doc     string
		gen     string
		want    string
		wantErr bool
	}{
		{
			name: "replaces existing block",
			doc:  "header\n" + beginMarker + "\nold\n" + endMarker + "\nfooter\n",
			gen:  "new\n",
			want: "header\n" + beginMarker + "\nnew\n\n" + endMarker + "\nfooter\n",
		},
		{
			name:    "missing begin marker",
			doc:     "header\n" + endMarker + "\n",
			wantErr: true,
		},
		{
			name:    "missing end marker",
			doc:     "header\n" + beginMarker + "\n",
			wantErr: true,
		},
		{
			name:    "reversed markers",
			doc:     endMarker + "\n" + beginMarker + "\n",
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := replaceSection(tc.doc, tc.gen)
			if (err != nil) != tc.wantErr {
				t.Fatalf("replaceSection() err = %v, wantErr %v", err, tc.wantErr)
			}
			if tc.wantErr {
				return
			}
			if diff := cmp.Diff(tc.want, got); diff != "" {
				t.Errorf("replaceSection mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestPreviewGatesDocUpToDate(t *testing.T) {
	docPath := filepath.Join("..", "..", "docs", "reference", "preview-gates.md")
	gates := preview.KnownGates()
	if err := verifyDocLinks(filepath.Dir(docPath), gates); err != nil {
		t.Fatalf("invalid preview gate doc link: %v", err)
	}
	existing, err := os.ReadFile(docPath)
	if err != nil {
		t.Fatalf("reading %s: %v", docPath, err)
	}
	want, err := replaceSection(string(existing), renderGates(gates))
	if err != nil {
		t.Fatalf("rendering %s: %v", docPath, err)
	}
	if diff := cmp.Diff(want, string(existing)); diff != "" {
		t.Errorf("docs/reference/preview-gates.md is out of date (run hack/update/codegen.sh):\n%s", diff)
	}
}
