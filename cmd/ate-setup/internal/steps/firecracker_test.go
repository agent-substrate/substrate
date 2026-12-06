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

package steps

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"

	atev1 "go.ate.dev/substrate/api/infra/k8s/ate/v1"
	"go.ate.dev/substrate/cmd/ate-setup/internal/config"
	"go.ate.dev/substrate/cmd/ate-setup/internal/kube"
	"go.ate.dev/substrate/cmd/ate-setup/internal/render"
	"k8s.io/client-go/kubernetes/fake"
)

func TestFirecrackerArches(t *testing.T) {
	kindEnv := &Env{Cfg: &config.Config{Kind: true}}
	if got, want := kindEnv.firecrackerArches(), []string{runtime.GOARCH}; !reflect.DeepEqual(got, want) {
		t.Errorf("Kind firecrackerArches() = %v, want %v", got, want)
	}
	nonKindEnv := &Env{Cfg: &config.Config{Kind: false}}
	if got, want := nonKindEnv.firecrackerArches(), firecrackerSupportedArches; !reflect.DeepEqual(got, want) {
		t.Errorf("non-Kind firecrackerArches() = %v, want %v", got, want)
	}
}

// TestFirecrackerSandboxConfigTemplate checks loadFirecrackerAssetDigests
// against the real checked-in template, the same way
// TestMicroVMSandboxConfigTemplate checks microVM's: every pinned digest is a
// real 64-char sha256 hex string, amd64 and arm64 pin different digests, and
// rendering with either bucket scheme leaves no unexpanded placeholder and
// decodes to a single SandboxConfig naming "firecracker".
func TestFirecrackerSandboxConfigTemplate(t *testing.T) {
	tmplPath := filepath.Join(repoRoot(t), firecrackerSandboxConfigTemplate)
	digests, err := loadFirecrackerAssetDigests(tmplPath)
	if err != nil {
		t.Fatalf("loadFirecrackerAssetDigests(%s) = %v", tmplPath, err)
	}
	for _, arch := range firecrackerSupportedArches {
		d := digests[arch]
		if len(d) != 64 {
			t.Errorf("digests[%s] = %q, want 64-char sha256 hex", arch, d)
		}
	}
	if digests["amd64"] == digests["arm64"] {
		t.Errorf("amd64 and arm64 share the same digest: %s", digests["amd64"])
	}

	for _, tc := range []struct {
		scheme string
		bucket string
	}{
		{scheme: "gs", bucket: "my-test-bucket"},
		{scheme: "s3", bucket: defaultKindMicroVMBucket},
	} {
		t.Run(tc.scheme, func(t *testing.T) {
			rendered, err := render.Template(tmplPath, map[string]string{
				"BUCKET_SCHEME":     tc.scheme,
				"ASSET_BUCKET_NAME": tc.bucket,
			}, nil)
			if err != nil {
				t.Fatalf("render.Template(%s) = %v", tmplPath, err)
			}
			if strings.Contains(string(rendered), "${") {
				t.Errorf("rendered manifest still contains unexpanded placeholder:\n%s", rendered)
			}
			for _, arch := range firecrackerSupportedArches {
				wantDigest := digests[arch]
				wantURL := tc.scheme + "://" + tc.bucket + "/" + firecrackerAssetsPrefix + "/" + arch + "/" + wantDigest
				if !strings.Contains(string(rendered), wantURL) {
					t.Errorf("rendered manifest missing expected bucket URL %q:\n%s", wantURL, rendered)
				}
			}
			objs, err := kube.DecodeManifestBytes(rendered)
			if err != nil {
				t.Fatalf("DecodeManifestBytes() = %v", err)
			}
			wantGVK := atev1.GroupVersion.WithKind("SandboxConfig")
			if len(objs) != 1 || objs[0].GroupVersionKind() != wantGVK || objs[0].GetName() != "firecracker" {
				t.Errorf("decoded objects = %v, want single %v/firecracker", objs, wantGVK)
			}
		})
	}
}

// TestPrepareFirecrackerVMDepsRequiresBucketOnNonKind mirrors
// TestPrepareMicroVMDepsRequiresBucketOnNonKind: the shared microVMBucket()
// preflight has to fail, and fail first, before any file or cluster access
// is attempted.
func TestPrepareFirecrackerVMDepsRequiresBucketOnNonKind(t *testing.T) {
	silenceStepLog(t)

	cs := fake.NewClientset()
	env := &Env{
		Cfg:  &config.Config{Root: t.TempDir(), Kind: false},
		Kube: kube.NewFromClients(nil, cs, nil, cs.Discovery()),
	}
	if _, err := env.PrepareFirecrackerVMDeps(t.Context()); err == nil || !strings.Contains(err.Error(), "BUCKET_NAME") {
		t.Fatalf("PrepareFirecrackerVMDeps() on non-Kind without BucketName = %v, want BUCKET_NAME error", err)
	}
	if got := len(cs.Actions()); got != 0 {
		t.Errorf("PrepareFirecrackerVMDeps() made %d API calls before preflight failed, want 0", got)
	}
}

// firecrackerTestTemplate writes a sandboxconfig-firecracker.yaml.tmpl under
// root with the given per-arch digests (every entry in firecrackerArches
// must be present, matching loadFirecrackerAssetDigests, which reads every
// supported arch unconditionally regardless of Kind or host arch).
func firecrackerTestTemplate(t *testing.T, root string, digestByArch map[string]string) {
	t.Helper()
	manifestsDir := filepath.Join(root, "manifests", "ate-install")
	if err := os.MkdirAll(manifestsDir, 0o755); err != nil {
		t.Fatal(err)
	}
	var assets strings.Builder
	for _, arch := range firecrackerSupportedArches {
		sha := digestByArch[arch]
		assets.WriteString("      " + arch + ":\n")
		assets.WriteString("        firecracker:\n")
		assets.WriteString(`          url: "${BUCKET_SCHEME}://${ASSET_BUCKET_NAME}/firecracker-assets/` + arch + `/` + sha + "\"\n")
		assets.WriteString(`          sha256: "` + sha + "\"\n")
	}
	tmpl := `apiVersion: ate.dev/v1
kind: SandboxConfig
metadata:
  name: firecracker
  annotations:
    sandboxconfig.ate.dev/is-class-default: "true"
spec:
  sandboxClass: firecracker
  defaultVersion: v1
  versions:
  - name: v1
    state: Enabled
    assets:
` + assets.String()
	if err := os.WriteFile(filepath.Join(manifestsDir, "sandboxconfig-firecracker.yaml.tmpl"), []byte(tmpl), 0o644); err != nil {
		t.Fatal(err)
	}
}

// TestPrepareFirecrackerVMDepsOnNonHostArch checks that, on a non-Kind
// config, PrepareFirecrackerVMDeps fails clearly for an architecture other
// than the host's rather than attempting to verify a binary this checkout
// does not have, since only one arch's binary is ever checked in.
func TestPrepareFirecrackerVMDepsOnNonHostArch(t *testing.T) {
	silenceStepLog(t)

	root := t.TempDir()
	firecrackerTestTemplate(t, root, map[string]string{
		"amd64": sha256HexString("amd64-bytes"),
		"arm64": sha256HexString("arm64-bytes"),
	})
	env := &Env{Cfg: &config.Config{Root: root, Kind: false, BucketName: "test-bucket"}}
	_, err := env.PrepareFirecrackerVMDeps(t.Context())
	if err == nil {
		t.Fatal("PrepareFirecrackerVMDeps() on non-Kind = nil, want an error (binary not staged for both arches)")
	}
	if !strings.Contains(err.Error(), "is not staged in this checkout") {
		t.Errorf("PrepareFirecrackerVMDeps() error = %v, want it to name the unstaged arch", err)
	}
}

// TestPrepareFirecrackerVMDepsOnKind exercises the full Kind success and
// digest-mismatch paths against a synthetic checkout (not the real repo), so
// a tampered binary is actually caught rather than only ever exercising the
// happy path against files that are already known-good.
func TestPrepareFirecrackerVMDepsOnKind(t *testing.T) {
	silenceStepLog(t)

	const goodBytes = "pretend-firecracker-elf-bytes"
	goodSHA := sha256HexString(goodBytes)

	newCheckout := func(t *testing.T, binaryBytes string) string {
		t.Helper()
		root := t.TempDir()
		binDir := filepath.Join(root, "manifests", "ate-install", "firecracker")
		if err := os.MkdirAll(binDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(binDir, "firecracker"), []byte(binaryBytes), 0o644); err != nil {
			t.Fatal(err)
		}
		// Every supported arch needs an entry (loadFirecrackerAssetDigests
		// reads all of them unconditionally); only runtime.GOARCH's is ever
		// actually checked against a file when Kind is true, so the other
		// arch's digest can be a placeholder.
		digestByArch := map[string]string{"amd64": sha256HexString("other-arch-placeholder"), "arm64": sha256HexString("other-arch-placeholder")}
		digestByArch[runtime.GOARCH] = goodSHA
		firecrackerTestTemplate(t, root, digestByArch)
		return root
	}

	t.Run("matching digest succeeds", func(t *testing.T) {
		root := newCheckout(t, goodBytes)
		env := &Env{Cfg: &config.Config{Root: root, Kind: true}}
		prep, err := env.PrepareFirecrackerVMDeps(t.Context())
		if err != nil {
			t.Fatalf("PrepareFirecrackerVMDeps() = %v, want nil", err)
		}
		if prep.bucket != defaultKindMicroVMBucket {
			t.Errorf("PrepareFirecrackerVMDeps() bucket = %q, want %q", prep.bucket, defaultKindMicroVMBucket)
		}
		if prep.digests[runtime.GOARCH] != goodSHA {
			t.Errorf("PrepareFirecrackerVMDeps() digest[%s] = %q, want %q", runtime.GOARCH, prep.digests[runtime.GOARCH], goodSHA)
		}
	})

	t.Run("tampered binary is rejected", func(t *testing.T) {
		root := newCheckout(t, "this-is-not-the-pinned-binary")
		env := &Env{Cfg: &config.Config{Root: root, Kind: true}}
		_, err := env.PrepareFirecrackerVMDeps(t.Context())
		if err == nil {
			t.Fatal("PrepareFirecrackerVMDeps() with a tampered binary = nil, want a sha256 mismatch error")
		}
		if !strings.Contains(err.Error(), "sha256 mismatch") {
			t.Errorf("PrepareFirecrackerVMDeps() error = %v, want a sha256 mismatch error", err)
		}
	})
}

// TestFirecrackerDepsStepsAreSeparableFromContext mirrors
// TestMicroVMDepsStepsAreSeparableFromContext: a cancelled context fails
// immediately rather than running any step.
func TestFirecrackerDepsStepsAreSeparableFromContext(t *testing.T) {
	silenceStepLog(t)

	env := &Env{Cfg: &config.Config{Root: t.TempDir(), Kind: true}}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	if _, err := env.PrepareFirecrackerVMDeps(ctx); err == nil {
		t.Error("PrepareFirecrackerVMDeps() with a cancelled context = nil, want an error")
	}
	if err := env.applyFirecrackerSandboxConfig(ctx, &FirecrackerPrepared{}); err == nil {
		t.Error("applyFirecrackerSandboxConfig() with a cancelled context = nil, want an error")
	}
}
