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

// Command preview-gate-docs updates the generated gate list in
// docs/reference/preview-gates.md from internal/preview.
package main

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"go.ate.dev/substrate/internal/preview"
)

const (
	beginMarker = "<!-- BEGIN GENERATED: preview-gates -->"
	endMarker   = "<!-- END GENERATED: preview-gates -->"
)

func main() {
	out := flag.String("out", "docs/reference/preview-gates.md", "path to preview-gates.md")
	flag.Parse()

	if err := run(*out, preview.KnownGates()); err != nil {
		fmt.Fprintf(os.Stderr, "preview-gate-docs: %v\n", err)
		os.Exit(1)
	}
}

func run(outPath string, gates []preview.GateInfo) error {
	if err := verifyDocLinks(filepath.Dir(outPath), gates); err != nil {
		return err
	}
	existing, err := os.ReadFile(outPath)
	if err != nil {
		return fmt.Errorf("reading %s: %w", outPath, err)
	}
	updated, err := replaceSection(string(existing), renderGates(gates))
	if err != nil {
		return fmt.Errorf("%s: %w", outPath, err)
	}
	if updated == string(existing) {
		return nil
	}
	if err := os.WriteFile(outPath, []byte(updated), 0o644); err != nil {
		return fmt.Errorf("writing %s: %w", outPath, err)
	}
	return nil
}

func verifyDocLinks(baseDir string, gates []preview.GateInfo) error {
	for _, g := range gates {
		for _, doc := range g.Docs {
			relPath, _, _ := strings.Cut(doc.Path, "#")
			if relPath == "" {
				return fmt.Errorf("gate %q has empty doc path", g.Name)
			}
			target := filepath.Join(baseDir, filepath.FromSlash(relPath))
			if _, err := os.Stat(target); err != nil {
				return fmt.Errorf("gate %q doc link %q does not resolve to %s: %w", g.Name, doc.Path, target, err)
			}
		}
	}
	return nil
}

func renderGates(gates []preview.GateInfo) string {
	var b strings.Builder
	b.WriteString("<!-- Do not edit this section by hand. Edit internal/preview/preview.go and run hack/update/codegen.sh. -->\n")
	for _, g := range gates {
		fmt.Fprintf(&b, "\n### `%s`\n\n", g.Name)
		fmt.Fprintf(&b, "%s\n\n", strings.TrimSpace(g.Description))
		if g.DefaultedIn != "" {
			fmt.Fprintf(&b, "- Enable: on by default since %s (`--preview=%s` is still accepted for compatibility).\n", g.DefaultedIn, g.Name)
			fmt.Fprintf(&b, "- Version: introduced in %s, default since %s.\n", g.IntroducedIn, g.DefaultedIn)
		} else {
			if g.ClientOptIn {
				fmt.Fprintf(&b, "- Enable: `--preview=%s` on the server and client opt-in (`kubectl ate --preview` or `Ate-Preview-Allowed: true`).\n", g.Name)
			} else {
				fmt.Fprintf(&b, "- Enable: `--preview=%s` on the server (no client opt-in required).\n", g.Name)
			}
			fmt.Fprintf(&b, "- Version: introduced in %s (off by default).\n", g.IntroducedIn)
		}
		if len(g.Docs) > 0 {
			links := make([]string, len(g.Docs))
			for i, d := range g.Docs {
				links[i] = fmt.Sprintf("[%s](%s)", d.Title, d.Path)
			}
			fmt.Fprintf(&b, "- Docs: %s\n", strings.Join(links, ", "))
		}
	}
	return b.String()
}

func replaceSection(doc, generated string) (string, error) {
	beginIdx := strings.Index(doc, beginMarker)
	if beginIdx < 0 {
		return "", fmt.Errorf("missing marker %q", beginMarker)
	}
	afterBegin := beginIdx + len(beginMarker)
	endIdx := strings.Index(doc[afterBegin:], endMarker)
	if endIdx < 0 {
		return "", fmt.Errorf("missing marker %q after %q", endMarker, beginMarker)
	}
	endIdx += afterBegin
	return doc[:afterBegin] + "\n" + generated + "\n" + doc[endIdx:], nil
}
