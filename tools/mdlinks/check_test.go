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
	"strings"
	"testing"
)

func writeFiles(t *testing.T, root string, files map[string]string) {
	t.Helper()
	for rel, content := range files {
		full := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", rel, err)
		}
		if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
			t.Fatalf("write %s: %v", rel, err)
		}
	}
}

func TestGithubSlug(t *testing.T) {
	tests := []struct {
		name  string
		input string
		want  string
	}{{
		name:  "plain words",
		input: "Quick Start",
		want:  "quick-start",
	}, {
		name:  "punctuation with spaces keeps double hyphen",
		input: "Optional: Prometheus + Grafana",
		want:  "optional-prometheus--grafana",
	}, {
		name:  "parentheses and numbers",
		input: "1. Quickstart (Development)",
		want:  "1-quickstart-development",
	}, {
		name:  "underscores preserved",
		input: "12. Sensitive fields (debug_redact)",
		want:  "12-sensitive-fields-debug_redact",
	}, {
		name:  "em-dash surrounded by spaces",
		input: "2.3 ObjectRef — reference type",
		want:  "23-objectref--reference-type",
	}, {
		name:  "apostrophe and question mark",
		input: "What's next?",
		want:  "whats-next",
	}}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := githubSlug(tc.input); got != tc.want {
				t.Errorf("githubSlug(%q) = %q, want %q", tc.input, got, tc.want)
			}
		})
	}
}

func TestCheckFile(t *testing.T) {
	baseFiles := map[string]string{
		"README.md": strings.Join([]string{
			"# Project",
			"",
			"## Quickstart (Development)",
			"",
			"## Settings",
			"",
			"## Settings",
			"",
			"Setext Heading",
			"==============",
			"",
			"## https://example.com",
			"",
			"## ![icon](assets/logo.svg) With Icon",
			"",
			`<a id="CustomAnchor"></a>`,
			`<a name="legacy-anchor"></a>`,
		}, "\n"),
		"docs/target.md": strings.Join([]string{
			"---",
			"title: Target",
			"---",
			"",
			"# Target Doc",
			"",
			"## Optional: Prometheus + Grafana",
			"",
			"### `debug_redact` & Friends",
			"",
			"### `a&amp;b`",
		}, "\n"),
		"docs/sub/README.md":            "# Subdir\n\n## Details\n",
		"docs/lower/readme.md":          "# Lower\n\n## Egress Policy\n",
		"docs/dirreadme/README.md/k.md": "# Nested\n",
		"docs/empty/keep.txt":           "keep\n",
		"docs/has space.md":             "# Spaced\n",
		"docs/foo(1).md":                "# Parens\n",
		"docs/a&b.md":                   "# Ampersand\n",
		"docs/anchors.md": strings.Join([]string{
			`<div id="block-anchor">`,
			`  <p>Block content</p>`,
			`</div>`,
			"",
			"<pre>",
			`<a id="closure-anchor"></a></pre>`,
			"",
			`<a name="overlap"></a>`,
			"",
			"## Overlap",
		}, "\n"),
		"assets/logo.svg": "<svg/>\n",
		"assets/dark.svg": "<svg/>\n",
		"cmd/main.go":     "package main\n",
	}

	tests := []struct {
		name    string
		srcPath string
		srcBody string
		want    []problem
	}{{
		name:    "valid links across syntax forms",
		srcPath: "docs/index.md",
		srcBody: strings.Join([]string{
			"---",
			"title: Index",
			"---",
			"",
			"# Index",
			"",
			"See [readme](../README.md#quickstart-development).",
			"Duplicate heading: [second](../README.md#settings-1).",
			"Setext heading: [setext](../README.md#setext-heading).",
			"Autolink heading: [auto](../README.md#httpsexamplecom).",
			"Image in heading skipped: [icon](../README.md#with-icon).",
			"HTML anchors: [id](../README.md#CustomAnchor) and [name](../README.md#legacy-anchor).",
			"HTML block and closure anchors: [block](anchors.md#block-anchor), [closure](anchors.md#closure-anchor), [overlap](anchors.md#overlap).",
			"Cross-file heading: [prom](target.md#optional-prometheus--grafana).",
			"Code in heading: [redact](target.md#debug_redact--friends) and [code entity](target.md#aampb).",
			"Escaped punctuation and entities: [p](foo\\(1\\).md), [u](target.md#debug\\_redact--friends), [e](a&amp;b.md), [num](a&#38;b.md).",
			"Angle-bracket path with spaces: [angle](<has space.md#spaced>).",
			"Same-file and top-of-page: [self](#index), [top](#).",
			"Root-relative: [root](/docs/target.md#target-doc) and [repo root](/#project).",
			"Directory with README: [sub](sub/#details) and [lower](lower/#egress-policy).",
			"Directory without fragment: [empty](empty/).",
			"Percent-encoded path and fragment: [spaced](has%20space.md#spaced), [pct frag](target.md#target%2Ddoc).",
			"Link with title: [titled](target.md \"Target\").",
			"Reference link: [ref link][t].",
			"Image: ![logo](../assets/logo.svg).",
			"HTML link: <a href=\"../README.md#project\">README</a>.",
			"<picture>",
			`  <source media="(prefers-color-scheme: dark)" srcset="../assets/dark.svg">`,
			`  <img src="../assets/logo.svg" srcset="../assets/logo.svg 1x, ../assets/dark.svg 2x" alt="logo">`,
			`  <source srcset="https://cdn.example.com/w_800,f_auto/hero.png 1x, https://example.com/img?a=1,2 2x, ../assets/logo.svg, ../assets/dark.svg 2x (w,h)">`,
			"</picture>",
			"Non-markdown fragment: [code](../cmd/main.go#L1).",
			"Query string: [q](target.md?plain=1#target-doc).",
			"External links: [web](https://example.com/404), [mail](mailto:a@b.c), [proto](//example.com/x), <https://example.com>, <user@example.com>.",
			"Inline code ignored: `[text](does-not-exist.md)` and `^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`.",
			"<!-- <a href=\"commented-out.md\">ignored</a> -->",
			"<div><script>var s = '<a href=\"ignored-in-script.md\">x</a>';</script></div>",
			"",
			"```markdown",
			"[fenced](missing-in-fence.md)",
			"<a href=\"missing-html-in-fence.md\">x</a>",
			"```",
			"",
			"[t]: target.md#target-doc",
		}, "\n"),
	}, {
		name:    "invalid missing relative file",
		srcPath: "docs/broken.md",
		srcBody: "# Broken\n\nSee [missing](nope.md).\n",
		want: []problem{{
			file:   "docs/broken.md",
			line:   3,
			target: "nope.md",
			reason: "file not found",
		}},
	}, {
		name:    "invalid missing same-file and cross-file anchors with CRLF front matter",
		srcPath: "docs/broken.md",
		srcBody: strings.Join([]string{
			"---",
			`note: "[ignored](nope.md)"`,
			"",
			"title: Broken",
			"---",
			"",
			"# Broken",
			"",
			"See [self](#absent), [fm](#title-broken), and [other](target.md#no-such-heading).",
		}, "\r\n"),
		want: []problem{{
			file:   "docs/broken.md",
			line:   9,
			target: "#absent",
			reason: "anchor #absent not found",
		}, {
			file:   "docs/broken.md",
			line:   9,
			target: "#title-broken",
			reason: "anchor #title-broken not found",
		}, {
			file:   "docs/broken.md",
			line:   9,
			target: "target.md#no-such-heading",
			reason: "anchor #no-such-heading not found",
		}},
	}, {
		name:    "invalid wrong-case anchor",
		srcPath: "docs/broken.md",
		srcBody: "# Broken\n\n[bad](target.md#Target-Doc) and [html](../README.md#customanchor)\n",
		want: []problem{{
			file:   "docs/broken.md",
			line:   3,
			target: "target.md#Target-Doc",
			reason: "anchor #Target-Doc not found",
		}, {
			file:   "docs/broken.md",
			line:   3,
			target: "../README.md#customanchor",
			reason: "anchor #customanchor not found",
		}},
	}, {
		name:    "invalid path escape, trailing slash, empty fragment, empty target, and file URL",
		srcPath: "docs/broken.md",
		srcBody: strings.Join([]string{
			"# Broken",
			"",
			"[escape](../../outside.md)",
			"[slash](target.md/)",
			"[dot](target.md/.)",
			"[dangling](target.md#)",
			"[empty]()",
			"[local](file:///etc/hosts)",
		}, "\n"),
		want: []problem{{
			file:   "docs/broken.md",
			line:   3,
			target: "../../outside.md",
			reason: "path escapes repository root",
		}, {
			file:   "docs/broken.md",
			line:   4,
			target: "target.md/",
			reason: "not a directory",
		}, {
			file:   "docs/broken.md",
			line:   5,
			target: "target.md/.",
			reason: "not a directory",
		}, {
			file:   "docs/broken.md",
			line:   6,
			target: "target.md#",
			reason: "empty anchor fragment",
		}, {
			file:   "docs/broken.md",
			line:   7,
			target: "",
			reason: "empty link target",
		}, {
			file:   "docs/broken.md",
			line:   8,
			target: "file:///etc/hosts",
			reason: "local file:// URL",
		}},
	}, {
		name:    "invalid HTML href, img src, and picture source srcset",
		srcPath: "docs/broken.md",
		srcBody: strings.Join([]string{
			"# Broken",
			"",
			`<a href="missing.md">link</a>`,
			`<img src="missing.svg" alt="missing">`,
			`<picture>`,
			`  <source srcset="../assets/logo.svg 1x, ../assets/missing-dark.svg 2x">`,
			`</picture>`,
		}, "\n"),
		want: []problem{{
			file:   "docs/broken.md",
			line:   3,
			target: "missing.md",
			reason: "file not found",
		}, {
			file:   "docs/broken.md",
			line:   4,
			target: "missing.svg",
			reason: "file not found",
		}, {
			file:   "docs/broken.md",
			line:   6,
			target: "../assets/missing-dark.svg",
			reason: "file not found",
		}},
	}, {
		name:    "invalid directory fragment without README",
		srcPath: "docs/broken.md",
		srcBody: "# Broken\n\n[empty dir](empty/#heading)\n[dir readme](dirreadme/#heading)\n",
		want: []problem{{
			file:   "docs/broken.md",
			line:   3,
			target: "empty/#heading",
			reason: "anchor #heading not found (directory has no README.md)",
		}, {
			file:   "docs/broken.md",
			line:   4,
			target: "dirreadme/#heading",
			reason: "anchor #heading not found (directory has no README.md)",
		}},
	}, {
		name:    "invalid markdown image, autolink file URL, and bad percent escapes",
		srcPath: "docs/broken.md",
		srcBody: strings.Join([]string{
			"# Broken",
			"",
			"![missing](../assets/missing.svg)",
			"<file:///etc/hosts>",
			"[bad path](target%ZZ.md)",
			"[bad frag](target.md#%ZZ)",
		}, "\n"),
		want: []problem{{
			file:   "docs/broken.md",
			line:   3,
			target: "../assets/missing.svg",
			reason: "file not found",
		}, {
			file:   "docs/broken.md",
			line:   4,
			target: "file:///etc/hosts",
			reason: "local file:// URL",
		}, {
			file:   "docs/broken.md",
			line:   5,
			target: "target%ZZ.md",
			reason: `invalid path escape: invalid URL escape "%ZZ"`,
		}, {
			file:   "docs/broken.md",
			line:   6,
			target: "target.md#%ZZ",
			reason: `invalid fragment escape: invalid URL escape "%ZZ"`,
		}},
	}, {
		name:    "invalid HTML block links, closure line, and srcset candidates",
		srcPath: "docs/broken.md",
		srcBody: strings.Join([]string{
			"# Broken",
			"",
			`<div class="hero">`,
			`  <a href="missing-in-div.md">missing</a>`,
			`</div>`,
			"",
			"<pre>",
			"example",
			`<a href="missing-on-closure.md">closure</a></pre>`,
			"",
			"<p>",
			`  <img srcset="https://cdn.example.com/w_800,f_auto/hero.png 1x, ../assets/missing-after-comma.svg 2x">`,
			`  <source srcset="../assets/logo.svg 1x,../assets/missing-nospace.svg 2x">`,
			`  <source srcset="../assets/logo.svg, ../assets/missing-nodesc.svg">`,
			`  <img srcset="">`,
			"</p>",
		}, "\n"),
		want: []problem{{
			file:   "docs/broken.md",
			line:   4,
			target: "missing-in-div.md",
			reason: "file not found",
		}, {
			file:   "docs/broken.md",
			line:   9,
			target: "missing-on-closure.md",
			reason: "file not found",
		}, {
			file:   "docs/broken.md",
			line:   12,
			target: "../assets/missing-after-comma.svg",
			reason: "file not found",
		}, {
			file:   "docs/broken.md",
			line:   13,
			target: "../assets/missing-nospace.svg",
			reason: "file not found",
		}, {
			file:   "docs/broken.md",
			line:   14,
			target: "../assets/missing-nodesc.svg",
			reason: "file not found",
		}, {
			file:   "docs/broken.md",
			line:   15,
			target: "",
			reason: "empty link target",
		}},
	}, {
		name:    "invalid HTML anchor does not increment heading slug",
		srcPath: "docs/broken.md",
		srcBody: "# Broken\n\n[spurious](anchors.md#overlap-1)\n",
		want: []problem{{
			file:   "docs/broken.md",
			line:   3,
			target: "anchors.md#overlap-1",
			reason: "anchor #overlap-1 not found",
		}},
	}}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			writeFiles(t, root, baseFiles)
			writeFiles(t, root, map[string]string{tc.srcPath: tc.srcBody})

			c, err := newChecker(root)
			if err != nil {
				t.Fatalf("newChecker: %v", err)
			}
			got, err := c.checkFile(tc.srcPath)
			if err != nil {
				t.Fatalf("checkFile: %v", err)
			}
			if len(got) != len(tc.want) {
				t.Fatalf("got %d problems %v, want %d %v", len(got), got, len(tc.want), tc.want)
			}
			for i := range tc.want {
				if got[i] != tc.want[i] {
					t.Errorf("problem[%d] = %+v, want %+v", i, got[i], tc.want[i])
				}
			}
		})
	}
}

func TestCheckFileSymlinks(t *testing.T) {
	t.Run("symlinked target escaping root is rejected", func(t *testing.T) {
		outside := t.TempDir()
		writeFiles(t, outside, map[string]string{
			"secret.md": "# Secret\n",
		})
		root := t.TempDir()
		writeFiles(t, root, map[string]string{
			"docs/index.md": strings.Join([]string{
				"# Index",
				"",
				"[file](escape.md)",
				"[anchor](escape.md#secret)",
				"[dir](escapedir/secret.md)",
			}, "\n"),
		})
		if err := os.Symlink(filepath.Join(outside, "secret.md"), filepath.Join(root, "docs", "escape.md")); err != nil {
			t.Fatalf("symlink file: %v", err)
		}
		if err := os.Symlink(outside, filepath.Join(root, "docs", "escapedir")); err != nil {
			t.Fatalf("symlink dir: %v", err)
		}

		c, err := newChecker(root)
		if err != nil {
			t.Fatalf("newChecker: %v", err)
		}
		got, err := c.checkFile("docs/index.md")
		if err != nil {
			t.Fatalf("checkFile: %v", err)
		}
		want := []problem{{
			file:   "docs/index.md",
			line:   3,
			target: "escape.md",
			reason: "path escapes repository root",
		}, {
			file:   "docs/index.md",
			line:   4,
			target: "escape.md#secret",
			reason: "path escapes repository root",
		}, {
			file:   "docs/index.md",
			line:   5,
			target: "escapedir/secret.md",
			reason: "path escapes repository root",
		}}
		if len(got) != len(want) {
			t.Fatalf("got %d problems %v, want %d %v", len(got), got, len(want), want)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Errorf("problem[%d] = %+v, want %+v", i, got[i], want[i])
			}
		}
	})

	t.Run("symlinked directory README escaping root is rejected", func(t *testing.T) {
		outside := t.TempDir()
		writeFiles(t, outside, map[string]string{
			"README.md": "# Secret\n",
		})
		root := t.TempDir()
		writeFiles(t, root, map[string]string{
			"docs/index.md":    "# Index\n\n[sub](sub/#secret)\n",
			"docs/sub/keep.go": "package sub\n",
		})
		if err := os.Symlink(filepath.Join(outside, "README.md"), filepath.Join(root, "docs", "sub", "README.md")); err != nil {
			t.Fatalf("symlink README: %v", err)
		}

		c, err := newChecker(root)
		if err != nil {
			t.Fatalf("newChecker: %v", err)
		}
		got, err := c.checkFile("docs/index.md")
		if err != nil {
			t.Fatalf("checkFile: %v", err)
		}
		want := []problem{{
			file:   "docs/index.md",
			line:   3,
			target: "sub/#secret",
			reason: "path escapes repository root",
		}}
		if len(got) != len(want) || got[0] != want[0] {
			t.Fatalf("got %v, want %v", got, want)
		}
	})

	t.Run("symlinked root with canonical file path succeeds", func(t *testing.T) {
		realRoot := t.TempDir()
		writeFiles(t, realRoot, map[string]string{
			"README.md":     "# Project\n",
			"docs/index.md": "# Index\n\n[self](#index) and [up](../README.md#project)\n",
		})
		linkDir := t.TempDir()
		linkRoot := filepath.Join(linkDir, "repo")
		if err := os.Symlink(realRoot, linkRoot); err != nil {
			t.Fatalf("symlink root: %v", err)
		}
		canonFile, err := filepath.EvalSymlinks(filepath.Join(realRoot, "docs", "index.md"))
		if err != nil {
			t.Fatalf("EvalSymlinks: %v", err)
		}

		c, err := newChecker(linkRoot)
		if err != nil {
			t.Fatalf("newChecker(linkRoot): %v", err)
		}
		got, err := c.checkFile(canonFile)
		if err != nil {
			t.Fatalf("checkFile(canonFile): %v", err)
		}
		if len(got) != 0 {
			t.Fatalf("got problems %v, want none", got)
		}

		cReal, err := newChecker(realRoot)
		if err != nil {
			t.Fatalf("newChecker(realRoot): %v", err)
		}
		got, err = cReal.checkFile(filepath.Join(linkRoot, "docs", "index.md"))
		if err != nil {
			t.Fatalf("checkFile(linkedFile): %v", err)
		}
		if len(got) != 0 {
			t.Fatalf("got problems %v, want none", got)
		}
	})

	t.Run("symlinked target inside root succeeds", func(t *testing.T) {
		root := t.TempDir()
		writeFiles(t, root, map[string]string{
			"docs/target.md": "# Target\n",
			"docs/index.md":  "# Index\n\n[alias](alias.md#target)\n",
		})
		if err := os.Symlink("target.md", filepath.Join(root, "docs", "alias.md")); err != nil {
			t.Fatalf("symlink target: %v", err)
		}

		c, err := newChecker(root)
		if err != nil {
			t.Fatalf("newChecker: %v", err)
		}
		got, err := c.checkFile("docs/index.md")
		if err != nil {
			t.Fatalf("checkFile: %v", err)
		}
		if len(got) != 0 {
			t.Fatalf("got problems %v, want none", got)
		}
	})

	t.Run("symlinked source file escaping root is rejected", func(t *testing.T) {
		outside := t.TempDir()
		writeFiles(t, outside, map[string]string{
			"outside.md": "# Outside\n",
		})
		root := t.TempDir()
		if err := os.MkdirAll(filepath.Join(root, "docs"), 0o755); err != nil {
			t.Fatalf("mkdir: %v", err)
		}
		if err := os.Symlink(filepath.Join(outside, "outside.md"), filepath.Join(root, "docs", "escape.md")); err != nil {
			t.Fatalf("symlink: %v", err)
		}

		c, err := newChecker(root)
		if err != nil {
			t.Fatalf("newChecker: %v", err)
		}
		if _, err := c.checkFile("docs/escape.md"); err == nil || !strings.Contains(err.Error(), "escapes repository root") {
			t.Fatalf("checkFile error = %v, want error containing %q", err, "escapes repository root")
		}
	})
}

func TestCheckFileEscapeAndReenterRoot(t *testing.T) {
	root := filepath.Join(t.TempDir(), "substrate")
	writeFiles(t, root, map[string]string{
		"README.md": "# Project\n",
		"docs/index.md": strings.Join([]string{
			"# Index",
			"",
			"[rel-reenter](../../substrate/README.md)",
			"[root-reenter](/../substrate/README.md)",
		}, "\n"),
	})

	c, err := newChecker(root)
	if err != nil {
		t.Fatalf("newChecker: %v", err)
	}
	got, err := c.checkFile("docs/index.md")
	if err != nil {
		t.Fatalf("checkFile: %v", err)
	}
	want := []problem{{
		file:   "docs/index.md",
		line:   3,
		target: "../../substrate/README.md",
		reason: "path escapes repository root",
	}, {
		file:   "docs/index.md",
		line:   4,
		target: "/../substrate/README.md",
		reason: "path escapes repository root",
	}}
	if len(got) != len(want) {
		t.Fatalf("got %d problems %v, want %d %v", len(got), got, len(want), want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("problem[%d] = %+v, want %+v", i, got[i], want[i])
		}
	}
}

func TestCheckFileDirectoryREADMEStatErrors(t *testing.T) {
	t.Run("symlink loop README reports stat error instead of missing README", func(t *testing.T) {
		root := t.TempDir()
		writeFiles(t, root, map[string]string{
			"docs/index.md":     "# Index\n\n[loop](loop/#heading)\n",
			"docs/loop/keep.go": "package loop\n",
		})
		if err := os.Symlink("README.md", filepath.Join(root, "docs", "loop", "README.md")); err != nil {
			t.Fatalf("symlink loop: %v", err)
		}

		c, err := newChecker(root)
		if err != nil {
			t.Fatalf("newChecker: %v", err)
		}
		got, err := c.checkFile("docs/index.md")
		if err != nil {
			t.Fatalf("checkFile: %v", err)
		}
		if len(got) != 1 {
			t.Fatalf("got %d problems %v, want 1", len(got), got)
		}
		if got[0].file != "docs/index.md" || got[0].line != 3 || got[0].target != "loop/#heading" {
			t.Errorf("problem = %+v, want file=docs/index.md line=3 target=loop/#heading", got[0])
		}
		if !strings.HasPrefix(got[0].reason, "read target anchors: ") {
			t.Errorf("reason = %q, want prefix %q", got[0].reason, "read target anchors: ")
		}
	})

	t.Run("unreadable directory reports error instead of missing README", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("root ignores directory permissions")
		}
		root := t.TempDir()
		writeFiles(t, root, map[string]string{
			"docs/index.md":         "# Index\n\n[locked](locked/#heading)\n",
			"docs/locked/README.md": "# Locked\n",
		})
		lockedDir := filepath.Join(root, "docs", "locked")
		if err := os.Chmod(lockedDir, 0o000); err != nil {
			t.Fatalf("chmod: %v", err)
		}
		t.Cleanup(func() {
			_ = os.Chmod(lockedDir, 0o755)
		})

		c, err := newChecker(root)
		if err != nil {
			t.Fatalf("newChecker: %v", err)
		}
		got, err := c.checkFile("docs/index.md")
		if err != nil {
			t.Fatalf("checkFile: %v", err)
		}
		if len(got) != 1 {
			t.Fatalf("got %d problems %v, want 1", len(got), got)
		}
		if got[0].file != "docs/index.md" || got[0].line != 3 || got[0].target != "locked/#heading" {
			t.Errorf("problem = %+v, want file=docs/index.md line=3 target=locked/#heading", got[0])
		}
		if !strings.HasPrefix(got[0].reason, "read target anchors: ") {
			t.Errorf("reason = %q, want prefix %q", got[0].reason, "read target anchors: ")
		}
	})
}
