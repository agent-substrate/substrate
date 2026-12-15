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

package cmd

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestLoadObjectRefFromManifest(t *testing.T) {
	t.Run("yaml file", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "template.yaml")
		if err := os.WriteFile(path, []byte("metadata:\n  atespace: team-a\n  name: base\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		ref, err := loadObjectRefFromManifest(nil, path)
		if err != nil {
			t.Fatalf("loadObjectRefFromManifest: %v", err)
		}
		if ref.GetAtespace() != "team-a" || ref.GetName() != "base" {
			t.Fatalf("got %s/%s, want team-a/base", ref.GetAtespace(), ref.GetName())
		}
	})

	t.Run("json stdin", func(t *testing.T) {
		ref, err := loadObjectRefFromManifest(strings.NewReader(`{"metadata":{"atespace":"team-a","name":"base"}}`), "-")
		if err != nil {
			t.Fatalf("loadObjectRefFromManifest(-): %v", err)
		}
		if ref.GetAtespace() != "team-a" || ref.GetName() != "base" {
			t.Fatalf("got %s/%s, want team-a/base", ref.GetAtespace(), ref.GetName())
		}
	})

	for _, tc := range []struct {
		name    string
		input   string
		wantErr string
	}{
		{name: "empty", input: "", wantErr: "manifest is empty"},
		{name: "multi document", input: "metadata:\n  name: a\n---\nmetadata:\n  name: b\n", wantErr: "more than one document"},
		{name: "missing name", input: "metadata:\n  atespace: team-a\n", wantErr: "metadata.name is required"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := loadObjectRefFromManifest(strings.NewReader(tc.input), "-"); err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("error = %v, want substring %q", err, tc.wantErr)
			}
		})
	}
}

func TestResolveAtespaceScopedGetTarget(t *testing.T) {
	for _, tc := range []struct {
		name         string
		stdin        string
		args         []string
		atespace     string
		allAtespaces bool
		filename     string
		wantAtespace string
		wantName     string
		wantErr      string
		wantUsageErr bool
	}{
		{
			name:         "manifest provides atespace and name",
			stdin:        "metadata:\n  atespace: team-a\n  name: base\n",
			filename:     "-",
			wantAtespace: "team-a",
			wantName:     "base",
		},
		{
			name:         "flag fills omitted manifest atespace",
			stdin:        "metadata:\n  name: base\n",
			atespace:     "team-a",
			filename:     "-",
			wantAtespace: "team-a",
			wantName:     "base",
		},
		{
			name:         "flag matches manifest atespace",
			stdin:        "metadata:\n  atespace: team-a\n  name: base\n",
			atespace:     "team-a",
			filename:     "-",
			wantAtespace: "team-a",
			wantName:     "base",
		},
		{
			name:     "flag conflicts with manifest atespace",
			stdin:    "metadata:\n  atespace: team-a\n  name: base\n",
			atespace: "team-b",
			filename: "-",
			wantErr:  `does not match --atespace "team-b"`,
		},
		{
			name:         "missing atespace in both manifest and flag",
			stdin:        "metadata:\n  name: base\n",
			filename:     "-",
			wantErr:      "-a/--atespace is required when manifest omits metadata.atespace",
			wantUsageErr: true,
		},
		{
			name:         "positional args conflict with filename",
			stdin:        "metadata:\n  atespace: team-a\n  name: base\n",
			args:         []string{"other"},
			filename:     "-",
			wantErr:      "-f/--filename cannot be used with positional resource names",
			wantUsageErr: true,
		},
		{
			name:         "all-atespaces conflicts with filename",
			stdin:        "metadata:\n  atespace: team-a\n  name: base\n",
			allAtespaces: true,
			filename:     "-",
			wantErr:      "-A/--all-atespaces cannot be used with -f/--filename",
			wantUsageErr: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gotAtespace, gotNames, err := resolveAtespaceScopedGetTarget(
				strings.NewReader(tc.stdin),
				"actor templates",
				tc.args,
				tc.atespace,
				tc.allAtespaces,
				tc.filename,
			)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("error = %v, want substring %q", err, tc.wantErr)
				}
				var uerr *usageError
				if tc.wantUsageErr && !errors.As(err, &uerr) {
					t.Fatalf("error %v is not a usageError", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if gotAtespace != tc.wantAtespace || len(gotNames) != 1 || gotNames[0] != tc.wantName {
				t.Fatalf("got (%q, %v), want (%q, [%q])", gotAtespace, gotNames, tc.wantAtespace, tc.wantName)
			}
		})
	}
}

func TestResolveGlobalGetTarget(t *testing.T) {
	for _, tc := range []struct {
		name         string
		stdin        string
		args         []string
		filename     string
		wantName     string
		wantErr      string
		wantUsageErr bool
	}{
		{
			name:     "manifest provides name",
			stdin:    "metadata:\n  name: fast-ssd\n",
			filename: "-",
			wantName: "fast-ssd",
		},
		{
			name:     "manifest with atespace is rejected",
			stdin:    "metadata:\n  atespace: team-a\n  name: fast-ssd\n",
			filename: "-",
			wantErr:  "global-scoped: manifest metadata.atespace must be empty",
		},
		{
			name:         "positional args conflict with filename",
			stdin:        "metadata:\n  name: fast-ssd\n",
			args:         []string{"other"},
			filename:     "-",
			wantErr:      "-f/--filename cannot be used with positional resource names",
			wantUsageErr: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gotNames, err := resolveGlobalGetTarget(strings.NewReader(tc.stdin), "external volume class", tc.args, tc.filename)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("error = %v, want substring %q", err, tc.wantErr)
				}
				var uerr *usageError
				if tc.wantUsageErr && !errors.As(err, &uerr) {
					t.Fatalf("error %v is not a usageError", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if len(gotNames) != 1 || gotNames[0] != tc.wantName {
				t.Fatalf("got %v, want [%q]", gotNames, tc.wantName)
			}
		})
	}
}
