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

package ko

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/util/wait"
)

// Without --base-import-paths ko publishes cmd/atelet as "atelet-<md5>", and
// images.ImageName -- which is how an --image-repo install addresses the same
// component -- would be naming something that was never pushed. Nothing in an
// install from source fails when the flag goes missing, because ko writes the
// digests it just published straight into the manifest.
func TestArgsAlwaysRequestBaseImportPaths(t *testing.T) {
	// Keep the version stamp off git, so the flags are comparable.
	t.Setenv("VERSION", "v0.0.0-test")
	r := &Runner{Root: t.TempDir()}

	for _, tc := range []struct {
		name string
		args []string
	}{
		{"resolve", r.args("resolve", "-f", "manifests/ate-install")},
		{"resolve from stdin", r.args("resolve", "-f", "-")},
		{"build", r.args("build", "go.ate.dev/substrate/cmd/ateworker-gvisor")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if !slices.Contains(tc.args, "--base-import-paths") {
				t.Errorf("args = %v, want --base-import-paths", tc.args)
			}
			if !slices.Contains(tc.args, "--ldflags=-X=go.ate.dev/substrate/internal/version.Version=v0.0.0-test") {
				t.Errorf("args = %v, want the version stamp", tc.args)
			}
		})
	}
}

// The subcommand has to stay first, and its target has to stay with it: ko
// takes the import path as a positional argument.
func TestArgsKeepTheSubcommandAndTargetInFront(t *testing.T) {
	r := &Runner{Root: t.TempDir()}

	args := r.args("resolve", "-f", "-")
	if got := args[:3]; !slices.Equal(got, []string{"resolve", "-f", "-"}) {
		t.Errorf("args[:3] = %v, want [resolve -f -]", got)
	}
}

func TestBuildVersionPrefersTheEnvironment(t *testing.T) {
	t.Setenv("VERSION", "v1.2.3")
	if got := BuildVersion(t.TempDir()); got != "v1.2.3" {
		t.Errorf("BuildVersion() = %q, want v1.2.3", got)
	}
}

// A source tarball has no git metadata, so BuildVersion falls back to "dev"
// there rather than stamping an empty version.
func TestBuildVersionFallsBackToDev(t *testing.T) {
	t.Setenv("VERSION", "")
	if got := BuildVersion(t.TempDir()); got != "dev" {
		t.Errorf("BuildVersion() = %q, want dev", got)
	}
}

// The nightly workflow moves a lightweight "nightly" tag along main. It is
// closer to HEAD than main's vX.Y.0-dev tag, so describe has to skip it, or
// every build from main would be stamped nightly-<N>-g<sha>.
func TestBuildVersionIgnoresNonReleaseTags(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git not found")
	}
	t.Setenv("VERSION", "")
	root := t.TempDir()
	git := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-c", "user.name=t", "-c", "user.email=t@example.com"}, args...)...)
		cmd.Dir = root
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
	}
	git("init", "-q")
	git("commit", "-q", "--allow-empty", "-m", "one")
	git("tag", "-a", "v1.2.0-dev", "-m", "v1.2.0-dev")
	git("commit", "-q", "--allow-empty", "-m", "two")
	git("tag", "nightly")
	git("commit", "-q", "--allow-empty", "-m", "three")

	if got := BuildVersion(root); !strings.HasPrefix(got, "v1.2.0-dev-2-g") {
		t.Errorf("BuildVersion() = %q, want prefix v1.2.0-dev-2-g", got)
	}
}

// internal/version discards a stamped Version unless Commit is stamped too, so
// a checkout with a commit stamps the commit and its time beside the version.
// Without a commit only the version can be stamped.
func TestLdflagsStampTheCommit(t *testing.T) {
	t.Setenv("VERSION", "v1.2.3")
	dir := t.TempDir()
	for _, args := range [][]string{
		{"init", "-q"},
		{"-c", "user.name=test", "-c", "user.email=test@example.com", "-c", "commit.gpgsign=false", "commit", "-q", "--allow-empty", "-m", "test"},
	} {
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
	}
	commit, date, ok := CommitStamp(dir)
	if !ok || len(commit) != 40 || date == "" {
		t.Fatalf("CommitStamp() = %q, %q, %v; want a commit and its date", commit, date, ok)
	}

	want := []string{
		"-X=go.ate.dev/substrate/internal/version.Version=v1.2.3",
		"-X=go.ate.dev/substrate/internal/version.Commit=" + commit,
		"-X=go.ate.dev/substrate/internal/version.BuildDate=" + date,
	}
	got := Ldflags(dir)
	if !slices.Equal(got, want) {
		t.Errorf("Ldflags() = %v, want %v", got, want)
	}
	// ko splits --ldflags on commas, so no stamp may contain one.
	for _, flag := range got {
		if strings.Contains(flag, ",") {
			t.Errorf("%s contains a comma, which ko would split", flag)
		}
	}

	if got := Ldflags(t.TempDir()); len(got) != 1 {
		t.Errorf("Ldflags() without a commit = %v, want only the version", got)
	}
}

// testdataScript returns the absolute path of a ko stand-in in testdata/.
func testdataScript(t *testing.T, name string) string {
	t.Helper()
	path, err := filepath.Abs(filepath.Join("testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	return path
}

// fakeKo returns testdata/fake-ko.sh and the environment it needs to record
// its arguments, one per line, in argsFile and print stdout.
func fakeKo(t *testing.T, stdout string) (binary string, env []string, argsFile string) {
	t.Helper()
	argsFile = filepath.Join(t.TempDir(), "args")
	env = []string{"FAKE_KO_ARGS=" + argsFile, "FAKE_KO_STDOUT=" + stdout}
	return testdataScript(t, "fake-ko.sh"), env, argsFile
}

// A release is only installable if every image carries the tag and the
// --base-import-paths name that --image-repo looks it up by.
func TestBuildTagged(t *testing.T) {
	t.Setenv("VERSION", "v1.2.3")
	binary, env, argsFile := fakeKo(t, "repo/ateapi:v1.2.3@sha256:a\nrepo/atelet:v1.2.3@sha256:b\n")
	r := &Runner{Root: t.TempDir(), Env: env, Stderr: os.Stderr, binary: binary}

	refs, err := r.BuildTagged(t.Context(), "v1.2.3", []string{"org.example/source=https://example.com"}, "./cmd/ateapi", "./cmd/atelet")
	if err != nil {
		t.Fatalf("BuildTagged() error = %v", err)
	}
	if want := []string{"repo/ateapi:v1.2.3@sha256:a", "repo/atelet:v1.2.3@sha256:b"}; !slices.Equal(refs, want) {
		t.Errorf("BuildTagged() = %q, want %q", refs, want)
	}
	raw, err := os.ReadFile(argsFile)
	if err != nil {
		t.Fatal(err)
	}
	args := strings.Fields(string(raw))
	if got := args[:3]; !slices.Equal(got, []string{"build", "./cmd/ateapi", "./cmd/atelet"}) {
		t.Errorf("args[:3] = %v, want [build ./cmd/ateapi ./cmd/atelet]", got)
	}
	for _, want := range []string{"--tags=v1.2.3", "--base-import-paths", "--image-label=org.example/source=https://example.com"} {
		if !slices.Contains(args, want) {
			t.Errorf("args = %v, want %s", args, want)
		}
	}
}

// A ref missing from ko's output would leave a release short an image, so it
// fails the build rather than printing an incomplete list.
func TestBuildTaggedRejectsMissingRefs(t *testing.T) {
	binary, env, _ := fakeKo(t, "repo/ateapi:v1@sha256:a\n")
	r := &Runner{Root: t.TempDir(), Env: env, Stderr: os.Stderr, binary: binary}

	if _, err := r.BuildTagged(t.Context(), "v1", nil, "./cmd/ateapi", "./cmd/atelet"); err == nil {
		t.Error("BuildTagged() error = nil, want one for 1 ref from 2 packages")
	}
}

// flakyKo returns testdata/flaky-ko.sh and the environment it needs to fail
// the first failures builds of each package, printing stderr, then print a ref
// for it. It returns the directory where the script counts builds per package.
func flakyKo(t *testing.T, failures int, stderr string) (binary string, env []string, dir string) {
	t.Helper()
	dir = t.TempDir()
	env = []string{
		"FLAKY_KO_DIR=" + dir,
		"FLAKY_KO_FAILURES=" + strconv.Itoa(failures),
		"FLAKY_KO_STDERR=" + stderr,
	}
	return testdataScript(t, "flaky-ko.sh"), env, dir
}

// koRuns returns how many times flakyKo built pkg.
func koRuns(t *testing.T, dir, pkg string) int {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(dir, "runs-"+pkg))
	if errors.Is(err, os.ErrNotExist) {
		return 0
	}
	if err != nil {
		t.Fatal(err)
	}
	return strings.Count(string(raw), "run")
}

// fastBackoff shortens buildBackoff for the test.
func fastBackoff(t *testing.T) {
	t.Helper()
	original := buildBackoff
	buildBackoff = wait.Backoff{Steps: original.Steps, Duration: time.Millisecond, Factor: 1}
	t.Cleanup(func() { buildBackoff = original })
}

const deniedStderr = "PATCH https://ghcr.io/v2/agent-substrate/substrate/ateapi/blobs/upload/1: DENIED: permission_denied: write_package"

func TestBuildEachRetriesEachImage(t *testing.T) {
	fastBackoff(t)
	binary, env, dir := flakyKo(t, 2, deniedStderr)
	r := &Runner{Root: t.TempDir(), Env: env, binary: binary}

	refs, err := r.BuildEach(t.Context(), "v1", nil, "./cmd/ateapi", "./cmd/atelet")
	if err != nil {
		t.Fatalf("BuildEach() error = %v", err)
	}
	if want := []string{"repo/ateapi:v1@sha256:a", "repo/atelet:v1@sha256:a"}; !slices.Equal(refs, want) {
		t.Errorf("BuildEach() = %q, want %q", refs, want)
	}
	for _, pkg := range []string{"ateapi", "atelet"} {
		if got := koRuns(t, dir, pkg); got != 3 {
			t.Errorf("ko built %s %d times, want 3", pkg, got)
		}
	}
}

func TestBuildEachStopsAfterAttempts(t *testing.T) {
	fastBackoff(t)
	binary, env, dir := flakyKo(t, 100, deniedStderr)
	r := &Runner{Root: t.TempDir(), Env: env, binary: binary}

	_, err := r.BuildEach(t.Context(), "v1", nil, "./cmd/ateapi", "./cmd/atelet")
	if err == nil {
		t.Error("BuildEach() error = nil, want one after 3 failed attempts")
	}
	if got := koRuns(t, dir, "ateapi"); got != 3 {
		t.Errorf("ko built ateapi %d times, want 3", got)
	}
	if got := koRuns(t, dir, "atelet"); got != 0 {
		t.Errorf("ko built atelet %d times, want 0", got)
	}
}
