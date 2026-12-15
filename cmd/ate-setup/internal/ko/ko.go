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

// Package ko builds and publishes images referenced by manifests, replacing
// the run_ko helper in the shell installer.
//
// ko stays an external binary. It is pinned as a Go tool in hack/tools/ko and
// located the same way hack/run-tool.sh locates it, so ate-setup and the
// remaining shell scripts build with identical ko versions. Only `ko resolve`
// is ever invoked: the resolved manifest is applied through client-go, which
// removes the need for ko's kubectl delegation and the `-- --context=` special
// case that run_ko carried.
package ko

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/util/retry"

	"go.ate.dev/substrate/cmd/ate-setup/internal/log"
)

// versionPkg is the package whose Version variable receives the build stamp.
const versionPkg = "go.ate.dev/substrate/internal/version"

// baseImportPaths publishes each image as the last element of its import path,
// so cmd/atelet becomes $KO_DOCKER_REPO/atelet.
//
// ko's default instead appends an md5 of the full import path, which nothing
// outside ko can predict. images.ImageName is the other half of this: it is
// how `--image-repo` addresses a published image, and it can only be right if
// the images were published under this naming.
const baseImportPaths = "--base-import-paths"

// Runner invokes ko with a fixed repository root and environment.
type Runner struct {
	// Root is the repository root; ko runs with this as its working directory.
	Root string
	// Env holds extra environment entries such as KO_DOCKER_REPO.
	Env []string
	// Stderr receives ko's build progress output.
	Stderr *os.File

	binary string
}

// New returns a Runner, resolving the ko binary once up front so a missing
// tool fails before any cluster mutation happens.
func New(root string, env []string) (*Runner, error) {
	binary, err := findBinary(root)
	if err != nil {
		return nil, err
	}
	return &Runner{Root: root, Env: env, Stderr: os.Stderr, binary: binary}, nil
}

// findBinary resolves the pinned ko tool binary, mirroring hack/run-tool.sh.
func findBinary(root string) (string, error) {
	toolDir := filepath.Join(root, "hack", "tools", "ko")
	cmd := exec.Command("go", "tool", "-n", "ko")
	cmd.Dir = toolDir

	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("while locating the ko tool in %s: %w: %s",
			toolDir, err, strings.TrimSpace(stderr.String()))
	}

	binary := strings.TrimSpace(stdout.String())
	if binary == "" {
		return "", fmt.Errorf("go tool -n ko produced no path in %s", toolDir)
	}
	return binary, nil
}

// resolveBackoff paces retries of ko resolve on transient failures: 3
// attempts, 2s then 4s apart.
var resolveBackoff = wait.Backoff{Steps: 3, Duration: 2 * time.Second, Factor: 2}

// transientResolveSignatures identify stderr messages from transient registry
// or transport errors during ko resolve.
var transientResolveSignatures = []string{
	"stream error:",
	"connection reset by peer",
	"TLS handshake timeout",
	"500 Internal Server Error",
	"502 Bad Gateway",
	"503 Service Unavailable",
	"504 Gateway Timeout",
	"429 Too Many Requests",
	"TOOMANYREQUESTS",
}

// isRetryableResolveError reports whether err and stderr indicate a transient
// ko runtime crash or registry transport error while ctx is still active.
func isRetryableResolveError(ctx context.Context, err error, stderr []byte) bool {
	if ctx.Err() != nil {
		return false
	}
	// ko v0.19.1 appends to a shared remote.Option slice concurrently across
	// base images and panics with exit code 2:
	// https://github.com/ko-build/ko/blob/v0.19.1/pkg/commands/config.go#L78
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) && exitErr.ExitCode() == 2 &&
		(bytes.Contains(stderr, []byte("panic:")) || bytes.Contains(stderr, []byte("fatal error:"))) {
		return true
	}
	text := string(stderr)
	for _, sig := range transientResolveSignatures {
		if strings.Contains(text, sig) {
			return true
		}
	}
	return false
}

// Resolve builds and publishes the images referenced by the manifest read from
// path (or from stdinManifest when path is "-") and returns the manifest with
// image references replaced by digests.
func (r *Runner) Resolve(ctx context.Context, path string, stdinManifest []byte) ([]byte, error) {
	defer log.Elapsed(time.Now(), "ko resolve -f "+path)
	var out []byte
	var lastStderr []byte
	attempt := 0
	retryable := func(err error) bool {
		if !isRetryableResolveError(ctx, err, lastStderr) {
			return false
		}
		if attempt < resolveBackoff.Steps {
			log.Warnf("ko resolve -f %s failed with a retryable error; retrying: %v", path, err)
		}
		return true
	}
	err := retry.OnError(resolveBackoff, retryable, func() error {
		attempt++
		cmd := exec.CommandContext(ctx, r.binary, r.args("resolve", "-f", path)...)
		cmd.Dir = r.Root
		cmd.Env = append(os.Environ(), r.Env...)
		if path == "-" {
			cmd.Stdin = bytes.NewReader(stdinManifest)
		}

		var stdout, stderrBuf bytes.Buffer
		cmd.Stdout = &stdout
		// ko writes build progress to stderr; pass it through so a slow first
		// build does not look like a hang while capturing it for retry checks.
		if r.Stderr != nil {
			cmd.Stderr = io.MultiWriter(r.Stderr, &stderrBuf)
		} else {
			cmd.Stderr = &stderrBuf
		}

		if err := cmd.Run(); err != nil {
			lastStderr = stderrBuf.Bytes()
			return fmt.Errorf("while running ko resolve -f %s: %w", path, err)
		}
		out = stdout.Bytes()
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// Build builds and publishes one Go binary's image and returns its pushed
// reference (the last line ko prints). Resolve covers everything a manifest
// references; Build is for the images with no manifest names, such as the worker
// worker images a WorkerPool points at through workerImage.
func (r *Runner) Build(ctx context.Context, importPath string) (string, error) {
	defer log.Elapsed(time.Now(), "ko build "+importPath)
	cmd := exec.CommandContext(ctx, r.binary, r.args("build", importPath)...)
	cmd.Dir = r.Root
	cmd.Env = append(os.Environ(), r.Env...)
	var stdout bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = r.Stderr
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("while running ko build %s: %w", importPath, err)
	}
	lines := strings.Fields(stdout.String())
	if len(lines) == 0 {
		return "", fmt.Errorf("ko build %s printed no image reference", importPath)
	}
	return lines[len(lines)-1], nil
}

// BuildTagged builds and publishes the images for importPaths in one ko
// invocation, tagging each with tag and setting each "key=value" in labels as
// an image label, and returns their pushed references.
func (r *Runner) BuildTagged(ctx context.Context, tag string, labels []string, importPaths ...string) ([]string, error) {
	defer log.Elapsed(time.Now(), "ko build --tags="+tag)
	args := append(r.args("build", importPaths...), "--tags="+tag)
	for _, label := range labels {
		args = append(args, "--image-label="+label)
	}
	cmd := exec.CommandContext(ctx, r.binary, args...)
	cmd.Dir = r.Root
	cmd.Env = append(os.Environ(), r.Env...)
	var stdout bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = r.Stderr
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("while running ko build --tags=%s: %w", tag, err)
	}
	refs := strings.Fields(stdout.String())
	if len(refs) != len(importPaths) {
		return nil, fmt.Errorf("ko build printed %d image references for %d packages", len(refs), len(importPaths))
	}
	return refs, nil
}

// buildBackoff paces the retries of an image that fails to build or push: 3
// attempts, 10s then 20s apart. ghcr.io can briefly deny pushes to a package it
// has just created.
var buildBackoff = wait.Backoff{Steps: 3, Duration: 10 * time.Second, Factor: 2}

// BuildEach runs BuildTagged once per import path, retrying each failure per
// buildBackoff. It returns the refs in importPaths order.
func (r *Runner) BuildEach(ctx context.Context, tag string, labels []string, importPaths ...string) ([]string, error) {
	refs := make([]string, 0, len(importPaths))
	for _, path := range importPaths {
		var ref string
		logAndRetry := func(err error) bool {
			log.Warnf("%s: %v", path, err)
			return true
		}
		err := retry.OnError(buildBackoff, logAndRetry, func() error {
			built, err := r.BuildTagged(ctx, tag, labels, path)
			if err != nil {
				return err
			}
			ref = built[0]
			return nil
		})
		if err != nil {
			return nil, err
		}
		refs = append(refs, ref)
	}
	return refs, nil
}

// ResolveBytes resolves an in-memory manifest, such as kustomize output.
func (r *Runner) ResolveBytes(ctx context.Context, manifest []byte) ([]byte, error) {
	return r.Resolve(ctx, "-", manifest)
}

// args builds a ko command line: the subcommand and its target, then the flags
// every invocation carries.
func (r *Runner) args(subcommand string, target ...string) []string {
	args := append([]string{subcommand}, target...)
	args = append(args, baseImportPaths)
	for _, flag := range r.ldflags() {
		args = append(args, "--ldflags="+flag)
	}
	return args
}

// ldflags returns the version stamp ko should bake into binaries.
func (r *Runner) ldflags() []string {
	return Ldflags(r.Root)
}

// Ldflags returns the -X flags that stamp a binary built from root with
// internal/version's Version, and with Commit and BuildDate when root has a
// commit checked out. internal/version replaces a stamped Version with the
// module's build info unless Commit is stamped too. BuildDate is the commit's
// time, so rebuilding one commit gives the same binary.
func Ldflags(root string) []string {
	flags := []string{fmt.Sprintf("-X=%s.Version=%s", versionPkg, BuildVersion(root))}
	if commit, date, ok := CommitStamp(root); ok {
		flags = append(flags,
			fmt.Sprintf("-X=%s.Commit=%s", versionPkg, commit),
			fmt.Sprintf("-X=%s.BuildDate=%s", versionPkg, date))
	}
	return flags
}

// CommitStamp returns the commit checked out at root and its committer date in
// RFC 3339 form. ok is false when root has no commit, as in a source tarball.
func CommitStamp(root string) (commit, date string, ok bool) {
	cmd := exec.Command("git", "show", "-s", "--format=%H %cI", "HEAD")
	cmd.Dir = root
	out, err := cmd.Output()
	if err != nil {
		return "", "", false
	}
	fields := strings.Fields(string(out))
	if len(fields) != 2 {
		return "", "", false
	}
	return fields[0], fields[1], true
}

// BuildVersion is the VERSION environment variable, else `git describe`, or
// "dev" when git has nothing to say. It is what ko stamps into the binaries.
func BuildVersion(root string) string {
	if v := os.Getenv("VERSION"); v != "" {
		return v
	}
	cmd := exec.Command("git", "describe", "--tags", "--always", "--dirty")
	cmd.Dir = root
	out, err := cmd.Output()
	if err != nil {
		return "dev"
	}
	if v := strings.TrimSpace(string(out)); v != "" {
		return v
	}
	return "dev"
}
