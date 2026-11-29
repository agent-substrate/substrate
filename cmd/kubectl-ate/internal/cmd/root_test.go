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
	"bytes"
	"context"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
	"go.ate.dev/substrate/internal/preview"
	"google.golang.org/grpc/metadata"
)

func resetRootFlags(t *testing.T) {
	t.Helper()
	rootCmd.SetArgs(nil)
	rootCmd.SetOut(nil)
	rootCmd.SetErr(nil)
	if f := rootCmd.Flags().Lookup("version"); f != nil {
		_ = f.Value.Set("false")
		f.Changed = false
	}
	if f := rootCmd.PersistentFlags().Lookup("verbose"); f != nil {
		_ = f.Value.Set("0")
		f.Changed = false
	}
	verbosity = 0
}

func TestVersionFlag(t *testing.T) {
	t.Cleanup(func() { resetRootFlags(t) })

	var out, errOut bytes.Buffer
	rootCmd.SetOut(&out)
	rootCmd.SetErr(&errOut)
	rootCmd.SetArgs([]string{"--version"})

	if err := rootCmd.Execute(); err != nil {
		t.Fatalf("Execute(--version) unexpected error: %v", err)
	}
	if !strings.HasPrefix(out.String(), "kubectl-ate version ") {
		t.Errorf("Execute(--version) output = %q, want prefix %q", out.String(), "kubectl-ate version ")
	}

	if f := rootCmd.Flags().Lookup("version"); f != nil && f.Shorthand != "" {
		t.Errorf("--version shorthand = %q, want empty", f.Shorthand)
	}
}

func TestVerboseFlagCounting(t *testing.T) {
	t.Cleanup(func() { resetRootFlags(t) })

	tests := []struct {
		name string
		args []string
		want int
	}{
		{name: "default", args: nil, want: 0},
		{name: "single short", args: []string{"-v"}, want: 1},
		{name: "stacked short 2", args: []string{"-vv"}, want: 2},
		{name: "stacked short 3", args: []string{"-vvv"}, want: 3},
		{name: "stacked short 5", args: []string{"-vvvvv"}, want: 5},
		{name: "repeated short", args: []string{"-v", "-v", "-v"}, want: 3},
		{name: "single long", args: []string{"--verbose"}, want: 1},
		{name: "repeated long", args: []string{"--verbose", "--verbose"}, want: 2},
		{name: "mixed short and long", args: []string{"-vv", "--verbose"}, want: 3},
		{name: "explicit value", args: []string{"--verbose=4"}, want: 4},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			resetRootFlags(t)
			if err := rootCmd.PersistentFlags().Parse(tc.args); err != nil {
				t.Fatalf("Parse(%v) unexpected error: %v", tc.args, err)
			}
			if verbosity != tc.want {
				t.Errorf("verbosity = %d, want %d", verbosity, tc.want)
			}
		})
	}
}

func TestPreviewFlag(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
		want []string
	}{
		{name: "unset", args: nil, want: nil},
		{name: "set", args: []string{"--preview"}, want: []string{"true"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var got []string
			probe := &cobra.Command{
				Use: "probe",
				RunE: func(cmd *cobra.Command, _ []string) error {
					md, _ := metadata.FromOutgoingContext(cmd.Context())
					got = md.Get(preview.Header)
					return nil
				},
			}
			rootCmd.AddCommand(probe)
			t.Cleanup(func() {
				rootCmd.RemoveCommand(probe)
				usePreview = false
			})

			rootCmd.SetArgs(append([]string{"probe"}, tc.args...))
			if err := rootCmd.ExecuteContext(context.Background()); err != nil {
				t.Fatal(err)
			}
			if !cmp.Equal(got, tc.want) {
				t.Errorf("outgoing %s = %q, want %q", preview.Header, got, tc.want)
			}
		})
	}
}

func TestCompactFlagSummary(t *testing.T) {
	t.Parallel()

	type flagDef struct {
		name, short string
		hidden      bool
	}
	newFlagSet := func(defs ...flagDef) *pflag.FlagSet {
		fs := pflag.NewFlagSet("test", pflag.ContinueOnError)
		for _, d := range defs {
			fs.BoolP(d.name, d.short, false, "")
			if d.hidden {
				_ = fs.MarkHidden(d.name)
			}
		}
		return fs
	}

	tests := []struct {
		name string
		defs []flagDef
		want string
	}{
		{
			name: "empty and ignored flags",
			defs: []flagDef{
				{name: "help", short: "h"},
				{name: "secret", hidden: true},
			},
			want: "",
		},
		{
			name: "single line with shorthands",
			defs: []flagDef{
				{name: "alpha"},
				{name: "output", short: "o"},
			},
			want: "Flags: --alpha, -o/--output",
		},
		{
			name: "exact 80-column boundary with trailing comma stays on first line",
			// "Flags: " (7) + "--" + 30 (32) + ", " (2) + "--" + 36 (38) + "," (1) = 80
			defs: []flagDef{
				{name: "a" + strings.Repeat("1", 29)},
				{name: "b" + strings.Repeat("2", 35)},
				{name: "c"},
			},
			want: "Flags: --a" + strings.Repeat("1", 29) + ", --b" + strings.Repeat("2", 35) + ",\n  --c",
		},
		{
			name: "81 columns with trailing comma wraps before second flag",
			// "Flags: " (7) + "--" + 30 (32) + ", " (2) + "--" + 37 (39) + "," (1) = 81
			defs: []flagDef{
				{name: "a" + strings.Repeat("1", 29)},
				{name: "b" + strings.Repeat("2", 36)},
				{name: "c"},
			},
			want: "Flags: --a" + strings.Repeat("1", 29) + ",\n  --b" + strings.Repeat("2", 36) + ", --c",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := compactFlagSummary(newFlagSet(tc.defs...))
			if diff := cmp.Diff(tc.want, got); diff != "" {
				t.Errorf("compactFlagSummary() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestRootHelpCompactFlags(t *testing.T) {
	stdout, stderr, err := runRootCLI(t, "-h")
	if err != nil {
		t.Fatalf("runRootCLI(-h) error = %v (stderr: %s)", err, stderr)
	}
	if stderr != "" {
		t.Errorf("stderr = %q, want empty", stderr)
	}
	if strings.Contains(stdout, "path to the kubeconfig file") {
		t.Errorf("root -h must omit verbose flag descriptions:\n%s", stdout)
	}
	for _, want := range []string{"create", "\nFlags: ", "--kubeconfig", "--token-file", "--version", "for command and flag details."} {
		if !strings.Contains(stdout, want) {
			t.Errorf("root -h missing %q:\n%s", want, stdout)
		}
	}
	_, flagsBlock, ok := strings.Cut(stdout, "\nFlags: ")
	if !ok {
		t.Fatalf("root -h missing compact Flags block:\n%s", stdout)
	}
	for _, line := range strings.Split("Flags: "+flagsBlock, "\n") {
		if strings.HasPrefix(line, "Use ") || line == "" {
			break
		}
		if len(line) > 80 {
			t.Errorf("root -h Flags line exceeds 80 columns (%d): %q", len(line), line)
		}
	}

	// Subcommand help keeps full Global Flags descriptions.
	subOut, subErr, err := runRootCLI(t, "get", "--help")
	if err != nil {
		t.Fatalf("runRootCLI(get --help) error = %v (stderr: %s)", err, subErr)
	}
	if subErr != "" || !strings.Contains(subOut, "Global Flags:") || !strings.Contains(subOut, "path to the kubeconfig file") {
		t.Errorf("get --help missing Global Flags descriptions (stderr=%q):\n%s", subErr, subOut)
	}
}
