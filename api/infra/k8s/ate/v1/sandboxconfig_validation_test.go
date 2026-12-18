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

package v1

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"
)

const validSHA256 = "a397be1abc2420d26bce6c70e6e2ff96c73aaaab929756c56f5e2089ea842b63"

// gvisorAssetMsg is part of the policy's message for a gvisor version without
// the release-tarball asset.
const gvisorAssetMsg = "'gvisor' (release tarball) asset"

// vapManifestPath is the SandboxConfig ValidatingAdmissionPolicy shipped with
// the install — loaded here so the test guards the policy we actually ship.
const vapManifestPath = "../../../../../manifests/ate-install/sandboxconfig-validation.yaml"

// sandboxVersion returns a version with the given name and assets.
func sandboxVersion(name string, assets map[string]map[string]AssetFile) SandboxVersionConfig {
	return SandboxVersionConfig{Name: name, Assets: assets}
}

// sandboxConfig returns a config with a single default version "v1".
func sandboxConfig(name string, class SandboxClass, assets map[string]map[string]AssetFile) *SandboxConfig {
	return &SandboxConfig{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: SandboxConfigSpec{
			SandboxClass:   class,
			DefaultVersion: "v1",
			Versions:       []SandboxVersionConfig{sandboxVersion("v1", assets)},
		},
	}
}

// withVersions appends versions to a config.
func withVersions(sc *SandboxConfig, versions ...SandboxVersionConfig) *SandboxConfig {
	sc.Spec.Versions = append(sc.Spec.Versions, versions...)
	return sc
}

// withDefaultVersion overrides the default version of a config.
func withDefaultVersion(sc *SandboxConfig, name string) *SandboxConfig {
	sc.Spec.DefaultVersion = name
	return sc
}

// gvisorAssets returns a valid gVisor asset set for amd64.
func gvisorAssets() map[string]map[string]AssetFile {
	return map[string]map[string]AssetFile{"amd64": {"gvisor": gvisorAsset()}}
}

// otherAsset is a valid asset that is not the one a gvisor config needs.
func otherAsset() AssetFile { return AssetFile{URL: "gs://bucket/other", SHA256: validSHA256} }

func gvisorAsset() AssetFile {
	return AssetFile{URL: "gs://bucket/gvisor.tar.bz2", SHA256: validSHA256}
}

// microVMAssets returns a full, valid micro-VM asset set for one architecture:
// the four assets the policy requires. The overlay rootfs serves the OCI image
// over virtio-fs, so virtiofsd is part of the set.
func microVMAssets() map[string]AssetFile {
	a := AssetFile{URL: "gs://bucket/asset", SHA256: validSHA256}
	return map[string]AssetFile{
		"cloud-hypervisor": a,
		"virtiofsd":        a,
		"kata-kernel":      a,
		"kata-image":       a,
	}
}

// applyVAP installs the shipped ValidatingAdmissionPolicy + binding into the
// envtest API server and waits for the apiserver to actually enforce it (policy
// activation is asynchronous), confirmed by a sentinel that must be denied.
func applyVAP(t *testing.T, ctx context.Context) {
	t.Helper()
	raw, err := os.ReadFile(vapManifestPath)
	if err != nil {
		t.Fatalf("read VAP manifest: %v", err)
	}
	for _, doc := range strings.Split(string(raw), "\n---") {
		obj := map[string]any{}
		if err := yaml.Unmarshal([]byte(doc), &obj); err != nil {
			t.Fatalf("decode VAP doc: %v", err)
		}
		if len(obj) == 0 {
			continue // comment-only / empty document
		}
		u := &unstructured.Unstructured{Object: obj}
		if err := k8sClient.Create(ctx, u); err != nil && !strings.Contains(err.Error(), "already exists") {
			t.Fatalf("create %s %q: %v", u.GetKind(), u.GetName(), err)
		}
	}

	// Wait until the policy is enforced: a gvisor config missing the gvisor
	// asset (valid per the CRD schema) must be denied.
	i := 0
	err = wait.PollUntilContextTimeout(ctx, 200*time.Millisecond, 30*time.Second, true, func(ctx context.Context) (bool, error) {
		i++
		sc := sandboxConfig(fmt.Sprintf("vap-warmup-%d", i), SandboxClassGvisor,
			map[string]map[string]AssetFile{"amd64": {"other": otherAsset()}})
		createErr := k8sClient.Create(ctx, sc)
		if createErr == nil {
			_ = k8sClient.Delete(ctx, sc) // policy not active yet; clean up and retry
			return false, nil
		}
		return strings.Contains(createErr.Error(), gvisorAssetMsg), nil
	})
	if err != nil {
		t.Fatalf("VAP did not become active: %v", err)
	}
}

func TestSandboxConfigValidation(t *testing.T) {
	ctx := t.Context()
	applyVAP(t, ctx)

	tests := []struct {
		name    string
		sc      *SandboxConfig
		wantErr bool
		errMsg  string
	}{{
		name:    "valid gvisor with release tarball",
		sc:      sandboxConfig("ok-gvisor-tarball", SandboxClassGvisor, map[string]map[string]AssetFile{"amd64": {"gvisor": gvisorAsset()}, "arm64": {"gvisor": gvisorAsset()}}),
		wantErr: false,
	}, {
		name:    "valid microvm with full asset set",
		sc:      sandboxConfig("ok-microvm", "microvm", map[string]map[string]AssetFile{"amd64": microVMAssets()}),
		wantErr: false,
	}, {
		name:    "valid microvm arm64 asset set",
		sc:      sandboxConfig("ok-microvm-arm64", "microvm", map[string]map[string]AssetFile{"arm64": microVMAssets()}),
		wantErr: false,
	}, {
		name: "microvm missing an asset",
		sc: sandboxConfig("bad-microvm", "microvm", map[string]map[string]AssetFile{"amd64": func() map[string]AssetFile {
			m := microVMAssets()
			delete(m, "kata-image")
			return m
		}()}),
		wantErr: true,
		errMsg:  "microvm SandboxConfig must define",
	}, {
		name: "microvm missing virtiofsd",
		sc: sandboxConfig("bad-microvm-novfsd", "microvm", map[string]map[string]AssetFile{"amd64": func() map[string]AssetFile {
			m := microVMAssets()
			delete(m, "virtiofsd")
			return m
		}()}),
		wantErr: true,
		errMsg:  "microvm SandboxConfig must define",
	}, {
		name:    "gvisor arch missing the gvisor asset",
		sc:      sandboxConfig("bad-no-gvisor", SandboxClassGvisor, map[string]map[string]AssetFile{"amd64": {"other": otherAsset()}}),
		wantErr: true,
		errMsg:  gvisorAssetMsg,
	}, {
		name:    "gvisor with only a bare runsc asset",
		sc:      sandboxConfig("bad-bare-runsc", SandboxClassGvisor, map[string]map[string]AssetFile{"amd64": {"runsc": otherAsset()}}),
		wantErr: true,
		errMsg:  gvisorAssetMsg,
	}, {
		name:    "gvisor one arch missing the gvisor asset",
		sc:      sandboxConfig("bad-mixed-arch", SandboxClassGvisor, map[string]map[string]AssetFile{"amd64": {"gvisor": gvisorAsset()}, "arm64": {"other": otherAsset()}}),
		wantErr: true,
		errMsg:  gvisorAssetMsg,
	}, {
		name:    "gvisor with no assets",
		sc:      sandboxConfig("bad-empty", SandboxClassGvisor, nil),
		wantErr: true,
		errMsg:  gvisorAssetMsg,
	}, {
		name:    "asset missing url",
		sc:      sandboxConfig("bad-no-url", SandboxClassGvisor, map[string]map[string]AssetFile{"amd64": {"gvisor": {SHA256: validSHA256}}}),
		wantErr: true,
		errMsg:  "url",
	}, {
		name:    "asset missing sha256",
		sc:      sandboxConfig("bad-no-sha", SandboxClassGvisor, map[string]map[string]AssetFile{"amd64": {"gvisor": {URL: "gs://bucket/gvisor.tar.bz2"}}}),
		wantErr: true,
		errMsg:  "sha256",
	}, {
		name:    "asset sha256 not 64 hex",
		sc:      sandboxConfig("bad-sha", SandboxClassGvisor, map[string]map[string]AssetFile{"amd64": {"gvisor": {URL: "gs://bucket/gvisor.tar.bz2", SHA256: "deadbeef"}}}),
		wantErr: true,
		errMsg:  "sha256",
	}, {
		name: "asset valid archivePath",
		sc: sandboxConfig("ok-archive-path", SandboxClassMicroVM, map[string]map[string]AssetFile{"amd64": func() map[string]AssetFile {
			m := microVMAssets()
			a := m["virtiofsd"]
			a.URL = "https://example.com/kata-static.tar.zst"
			a.ArchivePath = ptr.To("opt/kata/libexec/virtiofsd")
			m["virtiofsd"] = a
			return m
		}()}),
		wantErr: false,
	}, {
		name: "asset valid archivePath with query string",
		sc: sandboxConfig("ok-archive-path-query", SandboxClassMicroVM, map[string]map[string]AssetFile{"amd64": func() map[string]AssetFile {
			m := microVMAssets()
			a := m["virtiofsd"]
			a.URL = "https://example.com/kata.tar.zst?sig=1"
			a.ArchivePath = ptr.To("opt/kata/libexec/virtiofsd")
			m["virtiofsd"] = a
			return m
		}()}),
		wantErr: false,
	}, {
		name: "asset valid archivePath with gs url and @ in path",
		sc: sandboxConfig("ok-archive-path-gs", SandboxClassMicroVM, map[string]map[string]AssetFile{"amd64": func() map[string]AssetFile {
			m := microVMAssets()
			a := m["virtiofsd"]
			a.URL = "gs://bucket/releases/v1@rc1/kata.tar.zst"
			a.ArchivePath = ptr.To("opt/kata/libexec/virtiofsd")
			m["virtiofsd"] = a
			return m
		}()}),
		wantErr: false,
	}, {
		name: "asset archivePath unsupported s3 scheme",
		sc: sandboxConfig("bad-archive-s3", SandboxClassMicroVM, map[string]map[string]AssetFile{"amd64": func() map[string]AssetFile {
			m := microVMAssets()
			a := m["virtiofsd"]
			a.URL = "s3://bucket/kata-static.tar.zst"
			a.ArchivePath = ptr.To("opt/kata/libexec/virtiofsd")
			m["virtiofsd"] = a
			return m
		}()}),
		wantErr: true,
		errMsg:  "anonymous gs://, http://, or https:// url without userinfo",
	}, {
		name: "asset archivePath url with userinfo",
		sc: sandboxConfig("bad-archive-userinfo", SandboxClassMicroVM, map[string]map[string]AssetFile{"amd64": func() map[string]AssetFile {
			m := microVMAssets()
			a := m["virtiofsd"]
			a.URL = "https://user:pass@example.com/kata-static.tar.zst"
			a.ArchivePath = ptr.To("opt/kata/libexec/virtiofsd")
			m["virtiofsd"] = a
			return m
		}()}),
		wantErr: true,
		errMsg:  "anonymous gs://, http://, or https:// url without userinfo",
	}, {
		name: "gvisor asset with archivePath",
		sc: sandboxConfig("bad-gvisor-archive-path", SandboxClassGvisor, map[string]map[string]AssetFile{"amd64": {
			"gvisor": {URL: "gs://bucket/gvisor.tar.bz2", SHA256: validSHA256, ArchivePath: ptr.To("runsc")},
		}}),
		wantErr: true,
		errMsg:  "must not set archivePath on the 'gvisor' asset",
	}, {
		name: "asset archivePath non-tar url",
		sc: sandboxConfig("bad-archive-non-tar", SandboxClassMicroVM, map[string]map[string]AssetFile{"amd64": func() map[string]AssetFile {
			m := microVMAssets()
			a := m["virtiofsd"]
			a.URL = "https://example.com/bin"
			a.ArchivePath = ptr.To("opt/kata/libexec/virtiofsd")
			m["virtiofsd"] = a
			return m
		}()}),
		wantErr: true,
		errMsg:  "url whose path ends with",
	}, {
		name: "asset archivePath tar suffix in query",
		sc: sandboxConfig("bad-archive-query-suffix", SandboxClassMicroVM, map[string]map[string]AssetFile{"amd64": func() map[string]AssetFile {
			m := microVMAssets()
			a := m["virtiofsd"]
			a.URL = "https://example.com/bin?x=.tar.zst"
			a.ArchivePath = ptr.To("opt/kata/libexec/virtiofsd")
			m["virtiofsd"] = a
			return m
		}()}),
		wantErr: true,
		errMsg:  "url whose path ends with",
	}, {
		name: "asset archivePath tar suffix in fragment",
		sc: sandboxConfig("bad-archive-fragment-suffix", SandboxClassMicroVM, map[string]map[string]AssetFile{"amd64": func() map[string]AssetFile {
			m := microVMAssets()
			a := m["virtiofsd"]
			a.URL = "https://example.com/bin#x=.tar.zst"
			a.ArchivePath = ptr.To("opt/kata/libexec/virtiofsd")
			m["virtiofsd"] = a
			return m
		}()}),
		wantErr: true,
		errMsg:  "url whose path ends with",
	}, {
		name: "asset archivePath leading slash",
		sc: sandboxConfig("bad-archive-abs", SandboxClassMicroVM, map[string]map[string]AssetFile{"amd64": func() map[string]AssetFile {
			m := microVMAssets()
			a := m["virtiofsd"]
			a.ArchivePath = ptr.To("/opt/kata/libexec/virtiofsd")
			m["virtiofsd"] = a
			return m
		}()}),
		wantErr: true,
		errMsg:  "archivePath",
	}, {
		name: "asset archivePath dotdot",
		sc: sandboxConfig("bad-archive-dotdot", SandboxClassMicroVM, map[string]map[string]AssetFile{"amd64": func() map[string]AssetFile {
			m := microVMAssets()
			a := m["virtiofsd"]
			a.ArchivePath = ptr.To("opt/../etc/passwd")
			m["virtiofsd"] = a
			return m
		}()}),
		wantErr: true,
		errMsg:  "archivePath",
	}, {
		name: "asset archivePath trailing slash",
		sc: sandboxConfig("bad-archive-trailing", SandboxClassMicroVM, map[string]map[string]AssetFile{"amd64": func() map[string]AssetFile {
			m := microVMAssets()
			a := m["virtiofsd"]
			a.ArchivePath = ptr.To("opt/kata/")
			m["virtiofsd"] = a
			return m
		}()}),
		wantErr: true,
		errMsg:  "archivePath",
	}, {
		name: "asset archivePath backslash",
		sc: sandboxConfig("bad-archive-backslash", SandboxClassMicroVM, map[string]map[string]AssetFile{"amd64": func() map[string]AssetFile {
			m := microVMAssets()
			a := m["virtiofsd"]
			a.ArchivePath = ptr.To(`opt\kata\virtiofsd`)
			m["virtiofsd"] = a
			return m
		}()}),
		wantErr: true,
		errMsg:  "archivePath",
	}, {
		name:    "valid gvisor with two versions",
		sc:      withVersions(sandboxConfig("ok-two-versions", SandboxClassGvisor, gvisorAssets()), sandboxVersion("v2", gvisorAssets())),
		wantErr: false,
	}, {
		name: "valid non-default disabled version",
		sc: withVersions(sandboxConfig("ok-disabled-old", SandboxClassGvisor, gvisorAssets()), func() SandboxVersionConfig {
			v := sandboxVersion("v0", gvisorAssets())
			v.State = ptr.To(SandboxVersionStateDisabled)
			return v
		}()),
		wantErr: false,
	}, {
		name:    "defaultVersion not in versions",
		sc:      withDefaultVersion(sandboxConfig("bad-default-missing", SandboxClassGvisor, gvisorAssets()), "v9"),
		wantErr: true,
		errMsg:  "defaultVersion must name an entry in versions",
	}, {
		name: "defaultVersion disabled",
		sc: func() *SandboxConfig {
			sc := sandboxConfig("bad-default-disabled", SandboxClassGvisor, gvisorAssets())
			sc.Spec.Versions[0].State = ptr.To(SandboxVersionStateDisabled)
			return sc
		}(),
		wantErr: true,
		errMsg:  "must not be Disabled",
	}, {
		name:    "no versions",
		sc:      &SandboxConfig{ObjectMeta: metav1.ObjectMeta{Name: "bad-no-versions"}, Spec: SandboxConfigSpec{SandboxClass: SandboxClassGvisor, DefaultVersion: "v1", Versions: []SandboxVersionConfig{}}},
		wantErr: true,
		errMsg:  "spec.versions",
	}, {
		name:    "duplicate version names",
		sc:      withVersions(sandboxConfig("bad-dup-versions", SandboxClassGvisor, gvisorAssets()), sandboxVersion("v1", gvisorAssets())),
		wantErr: true,
		errMsg:  "Duplicate value",
	}, {
		name: "too many versions",
		sc: func() *SandboxConfig {
			sc := sandboxConfig("bad-many-versions", SandboxClassGvisor, gvisorAssets())
			for i := range 16 {
				sc.Spec.Versions = append(sc.Spec.Versions, sandboxVersion(fmt.Sprintf("extra-%d", i), gvisorAssets()))
			}
			return sc
		}(),
		wantErr: true,
		errMsg:  "spec.versions",
	}, {
		name: "version name not a DNS label",
		sc: func() *SandboxConfig {
			sc := sandboxConfig("bad-version-name", SandboxClassGvisor, gvisorAssets())
			sc.Spec.Versions[0].Name = "V_1"
			sc.Spec.DefaultVersion = "V_1"
			return sc
		}(),
		wantErr: true,
		errMsg:  "spec.versions[0].name",
	}, {
		name:    "gvisor second version missing the gvisor asset",
		sc:      withVersions(sandboxConfig("bad-v2-no-gvisor", SandboxClassGvisor, gvisorAssets()), sandboxVersion("v2", map[string]map[string]AssetFile{"amd64": {"other": otherAsset()}})),
		wantErr: true,
		errMsg:  gvisorAssetMsg,
	}, {
		name: "microvm second version missing an asset",
		sc: withVersions(sandboxConfig("bad-microvm-v2", SandboxClassMicroVM, map[string]map[string]AssetFile{"amd64": microVMAssets()}), sandboxVersion("v2", map[string]map[string]AssetFile{"amd64": func() map[string]AssetFile {
			m := microVMAssets()
			delete(m, "kata-kernel")
			return m
		}()})),
		wantErr: true,
		errMsg:  "microvm SandboxConfig must define",
	}}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := k8sClient.Create(ctx, tt.sc)
			if !tt.wantErr {
				if err != nil {
					t.Fatalf("Create() unexpected error: %v", err)
				}
				t.Cleanup(func() { _ = k8sClient.Delete(ctx, tt.sc, &client.DeleteOptions{}) })
				return
			}
			if err == nil {
				_ = k8sClient.Delete(ctx, tt.sc)
				t.Fatalf("Create() succeeded, want denied")
			}
			if tt.errMsg != "" && !strings.Contains(err.Error(), tt.errMsg) {
				t.Errorf("Create() error = %q, want it to contain %q", err.Error(), tt.errMsg)
			}
		})
	}
}

// An omitted sandboxClass is defaulted to gvisor, not rejected.
func TestSandboxConfigSandboxClassDefault(t *testing.T) {
	ctx := t.Context()
	sc := sandboxConfig("default-class", SandboxClassGvisor, gvisorAssets())
	sc.Spec.SandboxClass = ""
	if err := k8sClient.Create(ctx, sc); err != nil {
		t.Fatalf("Create() unexpected error: %v", err)
	}
	t.Cleanup(func() { _ = k8sClient.Delete(ctx, sc) })

	if sc.Spec.SandboxClass != SandboxClassGvisor {
		t.Errorf("SandboxClass = %q, want %q", sc.Spec.SandboxClass, SandboxClassGvisor)
	}
}

func TestSandboxConfigUpdateRemovingDefaultVersion(t *testing.T) {
	ctx := t.Context()
	sc := withVersions(sandboxConfig("update-remove-default", SandboxClassGvisor, gvisorAssets()), sandboxVersion("v2", gvisorAssets()))
	if err := k8sClient.Create(ctx, sc); err != nil {
		t.Fatalf("Create() unexpected error: %v", err)
	}
	t.Cleanup(func() { _ = k8sClient.Delete(ctx, sc) })

	// Dropping the version defaultVersion names must be denied.
	sc.Spec.Versions = sc.Spec.Versions[1:]
	err := k8sClient.Update(ctx, sc)
	if err == nil {
		t.Fatalf("Update() removing the default version succeeded, want denied")
	}
	if !strings.Contains(err.Error(), "defaultVersion must name an entry in versions") {
		t.Errorf("Update() error = %q, want it to mention defaultVersion", err.Error())
	}

	// Repointing defaultVersion in the same update is allowed.
	sc.Spec.DefaultVersion = "v2"
	if err := k8sClient.Update(ctx, sc); err != nil {
		t.Fatalf("Update() repointing defaultVersion: %v", err)
	}
}

// TestShippedSandboxConfigManifests guards the SandboxConfigs the install ships
// against the CRD schema and the shipped ValidatingAdmissionPolicy.
func TestShippedSandboxConfigManifests(t *testing.T) {
	ctx := t.Context()
	applyVAP(t, ctx)

	for _, path := range []string{
		"../../../../../manifests/ate-install/sandboxconfig-gvisor.yaml",
		"../../../../../manifests/ate-install/sandboxconfig-microvm.yaml.tmpl",
	} {
		t.Run(path, func(t *testing.T) {
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("read manifest: %v", err)
			}
			raw = []byte(strings.NewReplacer("${BUCKET_SCHEME}", "s3", "${BUCKET_NAME}", "test-bucket", "${ASSET_BUCKET_NAME}", "test-bucket").Replace(string(raw)))
			sc := &SandboxConfig{}
			if err := yaml.UnmarshalStrict(raw, sc); err != nil {
				t.Fatalf("decode manifest: %v", err)
			}
			if sc.Annotations[SandboxConfigClassDefaultAnnotation] != "true" {
				t.Errorf("manifest is not annotated %s=true", SandboxConfigClassDefaultAnnotation)
			}
			if err := k8sClient.Create(ctx, sc); err != nil {
				t.Fatalf("Create() unexpected error: %v", err)
			}
			// No controller runs here, so the object never gains the
			// protection finalizer and a plain delete completes. t.Context()
			// is already canceled when cleanups run, hence a fresh one.
			t.Cleanup(func() {
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()
				if err := client.IgnoreNotFound(k8sClient.Delete(ctx, sc)); err != nil {
					t.Errorf("cleanup: delete SandboxConfig %s: %v", sc.Name, err)
				}
			})
		})
	}
}
