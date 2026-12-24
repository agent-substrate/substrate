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
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	atev1 "go.ate.dev/substrate/api/infra/k8s/ate/v1"
	"go.ate.dev/substrate/cmd/atelet/internal/filecache"
	"go.ate.dev/substrate/internal/hardware"
	"go.ate.dev/substrate/internal/sandboxruntimes"
)

// multiVersionConfig is a gVisor config whose default version "v2" is listed
// after an Enabled "v1", a Disabled "v0", and an Enabled "other-arch" with no
// assets for this node.
func multiVersionConfig() *atev1.SandboxConfig {
	version := func(name, sha string, state *atev1.SandboxVersionState) atev1.SandboxVersionConfig {
		return atev1.SandboxVersionConfig{
			Name:  name,
			State: state,
			Assets: map[string]map[string]atev1.AssetFile{
				runtime.GOARCH: {gvisorAssetName: {URL: "gs://bucket/" + name, SHA256: sha}},
			},
		}
	}
	otherArch := version("other-arch", "sha-other", nil)
	otherArch.Assets = map[string]map[string]atev1.AssetFile{"other-arch": otherArch.Assets[runtime.GOARCH]}
	return &atev1.SandboxConfig{
		ObjectMeta: metav1.ObjectMeta{Name: "gvisor-release"},
		Spec: atev1.SandboxConfigSpec{
			SandboxClass:   atev1.SandboxClassGvisor,
			DefaultVersion: "v2",
			Versions: []atev1.SandboxVersionConfig{
				version("v0", "sha-v0", ptr.To(atev1.SandboxVersionStateDisabled)),
				version("v1", "sha-v1", ptr.To(atev1.SandboxVersionStateEnabled)),
				otherArch,
				version("v2", "sha-v2", nil),
			},
		},
	}
}

// singleVersionConfig builds a SandboxConfig with one default version "v1"
// holding a single asset for this node's architecture.
func singleVersionConfig(class atev1.SandboxClass, name, assetName, url, sha string) *atev1.SandboxConfig {
	return &atev1.SandboxConfig{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: atev1.SandboxConfigSpec{
			SandboxClass:   class,
			DefaultVersion: "v1",
			Versions: []atev1.SandboxVersionConfig{{
				Name: "v1",
				Assets: map[string]map[string]atev1.AssetFile{
					runtime.GOARCH: {
						assetName: {URL: url, SHA256: sha},
					},
				},
			}},
		},
	}
}

// gvisorConfig is a gVisor config with one version, "v1", the default, whose
// gvisor asset is at url with the given sha256.
func gvisorConfig(name, url, sha string) *atev1.SandboxConfig {
	return singleVersionConfig(atev1.SandboxClassGvisor, name, gvisorAssetName, url, sha)
}

func TestRecordForArch(t *testing.T) {
	sha := fmt.Sprintf("%x", sha256.Sum256([]byte("gvisor release")))
	tests := []struct {
		name   string
		assets map[string]map[string]atev1.AssetFile
		want   *sandboxAssetsRecord
	}{{
		name:   "assets for this architecture",
		assets: map[string]map[string]atev1.AssetFile{runtime.GOARCH: {gvisorAssetName: {URL: "gs://bucket/gvisor", SHA256: sha}}},
		want: &sandboxAssetsRecord{
			SandboxClass: string(atev1.SandboxClassGvisor),
			Assets:       map[string]assetEntry{gvisorAssetName: {URL: "gs://bucket/gvisor", SHA256: sha}},
		},
	}, {
		name:   "assets for another architecture only",
		assets: map[string]map[string]atev1.AssetFile{"other-arch": {gvisorAssetName: {URL: "gs://bucket/gvisor", SHA256: sha}}},
	}}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := gvisorConfig("gvisor-default", "", "")
			cfg.Spec.Versions[0].Assets = tt.assets
			got, ok := recordForArch(cfg, &cfg.Spec.Versions[0])
			if ok != (tt.want != nil) {
				t.Fatalf("recordForArch() ok = %v, want %v", ok, tt.want != nil)
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("recordForArch() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestBundleHash(t *testing.T) {
	gvisor := map[string]assetEntry{gvisorAssetName: {URL: "gs://bucket/gvisor", SHA256: "d547d81401461fd1c679c5c4fa0a6c2b8ef7dc3c22ce23c9e25dcc4c69cfd06f"}}

	// Snapshots record the hash, so a change to any of these values strands
	// every snapshot taken before it.
	tests := []struct {
		name string
		rec  *sandboxAssetsRecord
		want string
	}{{
		name: "gvisor asset",
		rec:  &sandboxAssetsRecord{SandboxClass: "gvisor", Assets: gvisor},
		want: "sha256:f86e6f2bd8e25ac31a22e51e6e57e0eb6741eb0b0df77082989cc1e40f906fe1",
	}, {
		// Only the digests count, not the version's other fields.
		name: "another URL and class",
		rec:  &sandboxAssetsRecord{SandboxClass: "microvm", Assets: map[string]assetEntry{gvisorAssetName: {URL: "gs://other/gvisor", SHA256: gvisor[gvisorAssetName].SHA256}}},
		want: "sha256:f86e6f2bd8e25ac31a22e51e6e57e0eb6741eb0b0df77082989cc1e40f906fe1",
	}, {
		name: "the asset under another name",
		rec:  &sandboxAssetsRecord{SandboxClass: "gvisor", Assets: map[string]assetEntry{"renamed": gvisor[gvisorAssetName]}},
		want: "sha256:510948cc43e084528a7c76c1627c5bfb2d140be0b620f33282c03fc2debd65af",
	}, {
		name: "several assets",
		rec: &sandboxAssetsRecord{SandboxClass: "microvm", Assets: map[string]assetEntry{
			"kernel": {SHA256: "aaaa"},
			"rootfs": {SHA256: "bbbb"},
		}},
		want: "sha256:fc253c8ca0d24c485ef86a377c0cd2cf97fbf922e9cabf290971c55f051158ba",
	}}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := bundleHash(tt.rec); got != tt.want {
				t.Errorf("bundleHash() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestWorkerSandboxResolverResolve(t *testing.T) {
	cfg := gvisorConfig("gvisor-default", "gs://bucket/gvisor", "abc")

	tests := []struct {
		name       string
		objs       []any
		pod        *corev1.Pod
		wantConfig string
		wantErr    bool
		// wantPermanent and wantUnresolved are the error's class, which
		// decides whether finish drops it, caps its retries, or retries it
		// without a cap.
		wantPermanent  bool
		wantUnresolved bool
	}{{
		name:       "the config the pool resolved for the pool's class",
		objs:       []any{resolvedPool("pool", "gvisor-default"), cfg},
		pod:        workerPod("pod-a", "pool"),
		wantConfig: "gvisor-default",
	}, {
		name:          "pod belongs to no pool",
		objs:          []any{resolvedPool("pool", "gvisor-default"), cfg},
		pod:           workerPod("pod-a", ""),
		wantErr:       true,
		wantPermanent: true,
	}, {
		name:           "pool not found",
		objs:           []any{cfg},
		pod:            workerPod("pod-a", "pool"),
		wantErr:        true,
		wantUnresolved: true,
	}, {
		name:           "pool has not resolved a config",
		objs:           []any{resolvedPool("pool", ""), cfg},
		pod:            workerPod("pod-a", "pool"),
		wantErr:        true,
		wantUnresolved: true,
	}, {
		// A pending config is one the atecontroller has claimed but not yet
		// confirmed exists and is not being deleted.
		name: "pool is only switching to a config",
		objs: []any{func() *atev1.WorkerPool {
			pool := resolvedPool("pool", "")
			pool.Status.SandboxClasses[0].PendingConfigRef = &atev1.SandboxConfigReference{Name: "gvisor-default"}
			return pool
		}(), cfg},
		pod:            workerPod("pod-a", "pool"),
		wantErr:        true,
		wantUnresolved: true,
	}, {
		// The class comes from the pool's spec, not from the status entry.
		name: "status resolved another class than the pool's",
		objs: []any{func() *atev1.WorkerPool {
			pool := resolvedPool("pool", "gvisor-default")
			pool.Spec.SandboxClasses[0].Name = atev1.SandboxClassMicroVM
			return pool
		}(), cfg},
		pod:            workerPod("pod-a", "pool"),
		wantErr:        true,
		wantUnresolved: true,
	}, {
		name:           "config not found",
		objs:           []any{resolvedPool("pool", "gvisor-missing"), cfg},
		pod:            workerPod("pod-a", "pool"),
		wantErr:        true,
		wantUnresolved: true,
	}}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := newTestSyncer(t, tt.objs...)
			got, err := s.resolver.resolve(tt.pod)
			if (err != nil) != tt.wantErr {
				t.Fatalf("resolve() error = %v, want error %v", err, tt.wantErr)
			}
			if errors.Is(err, errPermanent) != tt.wantPermanent {
				t.Errorf("resolve() error = %v, want permanent %v", err, tt.wantPermanent)
			}
			if errors.Is(err, errUnresolved) != tt.wantUnresolved {
				t.Errorf("resolve() error = %v, want unresolved %v", err, tt.wantUnresolved)
			}
			if err != nil {
				return
			}
			if got.Name != tt.wantConfig {
				t.Errorf("resolve() = %q, want %q", got.Name, tt.wantConfig)
			}
		})
	}
}

// wantRuntime is the runtime buildFile builds from multiVersionConfig's
// version with the given name when the probe reports testCPUFeaturesMask.
func wantRuntime(name string) sandboxruntimes.Attributes {
	return wantRuntimeWithFeatures(name, testCPUFeaturesMask)
}

func wantRuntimeWithFeatures(name, cpuFeatures string) sandboxruntimes.Attributes {
	rec := &sandboxAssetsRecord{Assets: map[string]assetEntry{gvisorAssetName: {SHA256: "sha-" + name}}}
	return sandboxruntimes.Attributes{
		hardware.AttrArchitecture:      runtime.GOARCH,
		hardware.AttrCPUFeatures:       cpuFeatures,
		hardware.AttrSandboxBundleHash: bundleHash(rec),
	}
}

// classFile is the file content of a worker in a pool of the given class:
// one entry, with the given default and restorable runtimes.
func classFile(class atev1.SandboxClass, def sandboxruntimes.Attributes, restorable ...sandboxruntimes.Attributes) *sandboxruntimes.File {
	c := sandboxruntimes.Class{SandboxClass: string(class), DefaultRuntime: sandboxruntimes.Runtime{Version: def}}
	for _, r := range restorable {
		c.RestorableRuntimes = append(c.RestorableRuntimes, sandboxruntimes.Runtime{Version: r})
	}
	return &sandboxruntimes.File{SandboxClasses: []sandboxruntimes.Class{c}}
}

// gvisorFile is classFile for a gVisor pool.
func gvisorFile(def sandboxruntimes.Attributes, restorable ...sandboxruntimes.Attributes) *sandboxruntimes.File {
	return classFile(atev1.SandboxClassGvisor, def, restorable...)
}

// wantVersions is the file content for multiVersionConfig.
func wantVersions() *sandboxruntimes.File {
	return gvisorFile(wantRuntime("v2"), wantRuntime("v1"))
}

// planAndBuild runs the plan and build steps of syncPod for pod.
func planAndBuild(s *workerSandboxSyncer, pod *corev1.Pod) (*sandboxruntimes.File, error) {
	plan, _, err := s.resolver.plan(pod)
	if err != nil {
		return nil, err
	}
	want, _, err := s.buildFile(context.Background(), string(pod.UID), plan, hashVersions(plan))
	return want, err
}

func TestPlanAndBuild(t *testing.T) {
	defaultNoArch := multiVersionConfig()
	defaultNoArch.Spec.Versions[3].Assets = map[string]map[string]atev1.AssetFile{"other-arch": defaultNoArch.Spec.Versions[3].Assets[runtime.GOARCH]}

	onlyDefault := gvisorFile(wantRuntime("v2"))

	// sameAsDefault has v1 run the default version's binaries.
	sameAsDefault := multiVersionConfig()
	sameAsDefault.Spec.Versions[1].Assets = sameAsDefault.Spec.Versions[3].Assets

	// v1Twice adds an Enabled "v3" running v1's binaries.
	v1Twice := multiVersionConfig()
	v3 := *v1Twice.Spec.Versions[1].DeepCopy()
	v3.Name = "v3"
	v1Twice.Spec.Versions = append(v1Twice.Spec.Versions, v3)

	unsupportedClass := multiVersionConfig()
	unsupportedClass.Spec.SandboxClass = "unknown"

	noGVisorAsset := multiVersionConfig()
	noGVisorAsset.Spec.Versions[3].Assets = map[string]map[string]atev1.AssetFile{
		runtime.GOARCH: {"other": {URL: "gs://bucket/other", SHA256: "sha-other"}},
	}

	tests := []struct {
		name          string
		cfg           *atev1.SandboxConfig
		want          *sandboxruntimes.File
		wantErr       bool
		wantPermanent bool
	}{{
		// Disabled versions and versions with nothing for this node's
		// architecture are left out; the default leads.
		name: "default first, then the other enabled versions",
		cfg:  multiVersionConfig(),
		want: wantVersions(),
	}, {
		// The proto keeps default_runtime out of restorable_runtimes.
		name: "a version with the default's binaries is left out",
		cfg:  sameAsDefault,
		want: onlyDefault,
	}, {
		name: "versions with equal binaries are listed once",
		cfg:  v1Twice,
		want: wantVersions(),
	}, {
		name:          "default version has no assets for this architecture",
		cfg:           defaultNoArch,
		wantErr:       true,
		wantPermanent: true,
	}, {
		name:          "unsupported sandbox class",
		cfg:           unsupportedClass,
		wantErr:       true,
		wantPermanent: true,
	}, {
		name:          "gvisor version has no gvisor asset",
		cfg:           noGVisorAsset,
		wantErr:       true,
		wantPermanent: true,
	}, {
		name:    "surfaces an unresolved config",
		wantErr: true,
	}}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			objs := []any{resolvedPool("pool", "gvisor-release")}
			if tt.cfg != nil {
				objs = append(objs, tt.cfg)
			}
			s := newTestSyncer(t, objs...)

			got, err := planAndBuild(s, workerPod("pod-a", "pool"))
			if (err != nil) != tt.wantErr {
				t.Fatalf("planAndBuild() error = %v, want error %v", err, tt.wantErr)
			}
			if errors.Is(err, errPermanent) != tt.wantPermanent {
				t.Errorf("planAndBuild() error = %v, want permanent %v", err, tt.wantPermanent)
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("planAndBuild() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestPlanAndBuildMicroVM(t *testing.T) {
	pool := resolvedPoolOf(atev1.SandboxClassMicroVM, "microvm-pool", "microvm-release")
	version := func(name, sha string) atev1.SandboxVersionConfig {
		return atev1.SandboxVersionConfig{
			Name: name,
			Assets: map[string]map[string]atev1.AssetFile{
				runtime.GOARCH: {"kernel": {URL: "gs://bucket/kernel-" + name, SHA256: sha}},
			},
		}
	}
	cfg := &atev1.SandboxConfig{
		ObjectMeta: metav1.ObjectMeta{Name: "microvm-release"},
		Spec: atev1.SandboxConfigSpec{
			SandboxClass:   atev1.SandboxClassMicroVM,
			DefaultVersion: "v2",
			Versions: []atev1.SandboxVersionConfig{
				version("v1", "sha-v1"),
				version("v2", "sha-v2"),
			},
		},
	}
	wantMicroVM := func(sha string) sandboxruntimes.Attributes {
		rec := &sandboxAssetsRecord{Assets: map[string]assetEntry{"kernel": {SHA256: sha}}}
		return sandboxruntimes.Attributes{
			hardware.AttrArchitecture:      runtime.GOARCH,
			hardware.AttrCPUVendor:         testCPUVendor,
			hardware.AttrCPUModel:          testCPUModel,
			hardware.AttrSandboxBundleHash: bundleHash(rec),
		}
	}

	s := newTestSyncer(t, pool, cfg)
	var fetched []string
	var failSHA string
	s.assets = &fakeAssetFetcher{
		fn: func(ctx context.Context, rec *sandboxAssetsRecord) (map[string]string, error) {
			sha := rec.Assets["kernel"].SHA256
			fetched = append(fetched, sha)
			if sha == failSHA {
				return nil, fmt.Errorf("bad sha256 for %s", sha)
			}
			return newTestAssetFetcher().ensureSandboxAssets(ctx, rec, "")
		},
	}
	probeCalls := 0
	probeErr := errors.New("broken /proc/cpuinfo")
	s.probeCPUIdentity = func() (string, string, error) {
		probeCalls++
		if probeErr != nil {
			return "", "", probeErr
		}
		return testCPUVendor, testCPUModel, nil
	}

	// A failed probe is not cached: the sync fails with a retryable error and
	// the next one probes again.
	if _, err := planAndBuild(s, workerPod("pod-a", "microvm-pool")); !errors.Is(err, probeErr) || errors.Is(err, errPermanent) {
		t.Fatalf("planAndBuild() on probe failure = %v, want %v and not permanent", err, probeErr)
	}

	// A failed fetch on the default version fails the build without writing.
	probeErr = nil
	failSHA = "sha-v2"
	if _, err := planAndBuild(s, workerPod("pod-a", "microvm-pool")); err == nil || errors.Is(err, errPermanent) || errors.Is(err, errIncomplete) {
		t.Fatalf("planAndBuild() on default asset fetch failure = %v, want retryable error", err)
	}

	// A failed fetch on a restorable version returns the default runtime
	// alongside errIncomplete, leaving the unverified restorable version out.
	failSHA = "sha-v1"
	partial, err := planAndBuild(s, workerPod("pod-a", "microvm-pool"))
	if !errors.Is(err, errIncomplete) || errors.Is(err, errPermanent) {
		t.Fatalf("planAndBuild() on restorable asset fetch failure = %v, want errIncomplete", err)
	}
	if diff := cmp.Diff(classFile(atev1.SandboxClassMicroVM, wantMicroVM("sha-v2")), partial); diff != "" {
		t.Errorf("planAndBuild() partial file mismatch (-want +got):\n%s", diff)
	}

	// Once a restorable version's assets are verified, the check is memoized
	// by bundle hash alongside the host CPU identity probe.
	failSHA = ""
	want := classFile(atev1.SandboxClassMicroVM, wantMicroVM("sha-v2"), wantMicroVM("sha-v1"))
	got, err := planAndBuild(s, workerPod("pod-a", "microvm-pool"))
	if err != nil {
		t.Fatalf("planAndBuild(pod-a) error = %v", err)
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("planAndBuild(pod-a) mismatch (-want +got):\n%s", diff)
	}

	// Syncing pod-b stages the default (v2) again and reuses the memoized check
	// for the restorable version (v1) without fetching v1 again.
	failSHA = "sha-v1"
	got, err = planAndBuild(s, workerPod("pod-b", "microvm-pool"))
	if err != nil {
		t.Fatalf("planAndBuild(pod-b) error = %v", err)
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("planAndBuild(pod-b) mismatch (-want +got):\n%s", diff)
	}
	if probeCalls != 2 {
		t.Errorf("probe calls = %d, want 2: one that failed, one that succeeded and was reused", probeCalls)
	}
	// The probe-failure build fetches nothing. The default-failure build
	// fetches v2, the restorable-failure build fetches v2 then fails on v1,
	// pod-a fetches v2 and v1 (memoizing v1), and pod-b fetches only the
	// default v2.
	wantFetched := []string{"sha-v2", "sha-v2", "sha-v1", "sha-v2", "sha-v1", "sha-v2"}
	if diff := cmp.Diff(wantFetched, fetched); diff != "" {
		t.Errorf("fetched assets mismatch (-want +got):\n%s", diff)
	}
}

// TestSyncPodAssetCacheAndEviction runs syncPod for microVM and gVisor pools
// against the real sandboxAssetCache, with no min age, so a directory's link
// is all that keeps an entry:
//   - the build links the default under the worker's default-runtime
//     directory and stages a restorable version in scratchDir, which it
//     cleans up, so EvictUnused reclaims the restorable version alone;
//   - once memoized, syncing a new worker pod does not re-download the
//     evicted restorable version, and re-syncing while the bucket is failing
//     keeps the restorable version in sandbox-runtimes.json;
//   - promoting the evicted restorable version to default while the bucket
//     is failing fails the sync and leaves the file and the old default's
//     directory as they were;
//   - once the bucket serves the version again, the promotion links it under
//     the worker before the file names it, without re-running the probes,
//     and removes the retired default's directory: a pass right after the
//     sync keeps the new default, and takes the old one once no pod links it;
//   - a default's directory emptied under the syncer, as an older atelet
//     leaves it, is filled from the cache again without a download, and a new
//     atelet process finds the directory filled and probes a scratch link.
func TestSyncPodAssetCacheAndEviction(t *testing.T) {
	for _, tc := range []struct {
		class     atev1.SandboxClass
		assetName string
		urlSuffix string
		// binary is the file under the staged asset the syncer runs, for a
		// gVisor release tree; the asset itself for a single-file asset.
		binary    string
		v1Bytes   []byte
		v2Bytes   []byte
		wantAttrs func(rec *sandboxAssetsRecord) sandboxruntimes.Attributes
	}{
		{
			class:     atev1.SandboxClassMicroVM,
			assetName: "kernel",
			v1Bytes:   []byte("kernel v1"),
			v2Bytes:   []byte("kernel v2"),
			wantAttrs: func(rec *sandboxAssetsRecord) sandboxruntimes.Attributes {
				return sandboxruntimes.Attributes{
					hardware.AttrArchitecture:      runtime.GOARCH,
					hardware.AttrCPUVendor:         testCPUVendor,
					hardware.AttrCPUModel:          testCPUModel,
					hardware.AttrSandboxBundleHash: bundleHash(rec),
				}
			},
		},
		{
			class:     atev1.SandboxClassGvisor,
			assetName: gvisorAssetName,
			urlSuffix: ".tar",
			binary:    "runsc",
			v1Bytes:   gvisorReleaseTarballWith(t, "runsc v1"),
			v2Bytes:   gvisorReleaseTarballWith(t, "runsc v2"),
			wantAttrs: func(rec *sandboxAssetsRecord) sandboxruntimes.Attributes {
				return sandboxruntimes.Attributes{
					hardware.AttrArchitecture:      runtime.GOARCH,
					hardware.AttrCPUFeatures:       "3",
					hardware.AttrSandboxBundleHash: bundleHash(rec),
				}
			},
		},
	} {
		t.Run(string(tc.class), func(t *testing.T) {
			ctx := context.Background()
			v1SHA := fmt.Sprintf("%x", sha256.Sum256(tc.v1Bytes))
			v2SHA := fmt.Sprintf("%x", sha256.Sum256(tc.v2Bytes))

			poolName := string(tc.class) + "-pool"
			cfgName := string(tc.class) + "-release"
			pool := resolvedPoolOf(tc.class, poolName, cfgName)
			objKey := func(name string) string {
				return "assets/" + tc.assetName + "-" + name + tc.urlSuffix
			}
			version := func(name, sha string) atev1.SandboxVersionConfig {
				return atev1.SandboxVersionConfig{
					Name: name,
					Assets: map[string]map[string]atev1.AssetFile{
						runtime.GOARCH: {tc.assetName: {URL: "gs://" + objKey(name), SHA256: sha}},
					},
				}
			}
			cfg := &atev1.SandboxConfig{
				ObjectMeta: metav1.ObjectMeta{Name: cfgName},
				Spec: atev1.SandboxConfigSpec{
					SandboxClass:   tc.class,
					DefaultVersion: "v2",
					Versions: []atev1.SandboxVersionConfig{
						version("v1", v1SHA),
						version("v2", v2SHA),
					},
				},
			}
			wantVersion := func(sha string) sandboxruntimes.Attributes {
				return tc.wantAttrs(&sandboxAssetsRecord{Assets: map[string]assetEntry{tc.assetName: {SHA256: sha}}})
			}
			hashOf := func(sha string) string { return wantVersion(sha)[hardware.AttrSandboxBundleHash] }
			want := classFile(tc.class, wantVersion(v2SHA), wantVersion(v1SHA))

			root := t.TempDir()
			storage := &bucketStorage{
				objects: map[string][]byte{
					objKey("v1"): tc.v1Bytes,
					objKey("v2"): tc.v2Bytes,
				},
			}
			herder := &Atelet{
				sandboxAssetCache: newTestAssetCacheAt(t, root, filecache.WithMinAge(0)),
				anonGCSClient:     storage,
			}
			// newSyncer is a syncer as a new atelet process would start it:
			// the same directories, nothing memoized.
			newSyncer := func() *workerSandboxSyncer {
				s := newTestSyncer(t, pool, cfg)
				s.assets = herder
				s.workersDir = filepath.Join(root, "workers")
				s.scratchDir = filepath.Join(root, "scratch")
				if err := os.MkdirAll(s.scratchDir, 0o700); err != nil {
					t.Fatal(err)
				}
				return s
			}
			s := newSyncer()
			// staged is the asset the build stages for the version with the
			// given sha under the pod's default-runtime directory; linked is
			// the binary in it, a hard link into the cache.
			staged := func(uid, sha string) string {
				return filepath.Join(s.defaultRuntimeDir(uid, hashOf(sha)), tc.assetName)
			}
			linked := func(uid, sha string) string { return filepath.Join(staged(uid, sha), tc.binary) }
			defaultDirs := func(uid string) []string {
				entries, err := os.ReadDir(filepath.Join(s.podDir(uid), defaultRuntimeDirsName))
				if err != nil {
					t.Fatal(err)
				}
				names := make([]string, 0, len(entries))
				for _, e := range entries {
					names = append(names, e.Name())
				}
				return names
			}
			evict := func() filecache.EvictStats {
				t.Helper()
				stats, err := herder.sandboxAssetCache.EvictUnused(ctx, 1<<40, false)
				if err != nil {
					t.Fatalf("EvictUnused: %v", err)
				}
				return stats
			}
			readFile := func(uid string) *sandboxruntimes.File {
				t.Helper()
				got, err := sandboxruntimes.Read(s.runtimesFile(uid))
				if err != nil {
					t.Fatalf("sandboxruntimes.Read(%s): %v", uid, err)
				}
				return got
			}

			if _, err := s.syncPod(ctx, workerPod("pod-a", poolName)); err != nil {
				t.Fatalf("syncPod(pod-a): %v", err)
			}
			if left, err := os.ReadDir(s.scratchDir); err != nil || len(left) != 0 {
				t.Errorf("scratchDir entries after syncPod = %v, %v; want empty", left, err)
			}
			if got := storage.gets.Load(); got != 2 {
				t.Fatalf("bucket gets after first sync = %d, want 2", got)
			}
			if n := cachedAssets(t, root); n != 2 {
				t.Fatalf("cached assets after first sync = %d, want 2", n)
			}
			if !exists(linked("pod-a", v2SHA)) {
				t.Fatalf("the default is not linked under pod-a's directory after its first sync")
			}
			if got, want := defaultDirs("pod-a"), []string{filepath.Base(s.defaultRuntimeDir("pod-a", hashOf(v2SHA)))}; !slices.Equal(got, want) {
				t.Errorf("pod-a's default-runtime directories = %v, want %v", got, want)
			}

			// The restorable version (v1) is unlinked, so a pass takes it and
			// keeps the linked default (v2).
			if stats := evict(); stats.Retired != 1 || stats.SkippedLinked != 1 || cachedAssets(t, root) != 1 {
				t.Fatalf("after EvictUnused: stats=%+v, cached=%d; want 1 retired (v1) and 1 linked kept (v2)", stats, cachedAssets(t, root))
			}

			// Take the bucket offline and verify that syncing a new pod (pod-b) and
			// re-syncing pod-a neither re-download v1 nor drop it from the written file.
			storage.mu.Lock()
			clear(storage.objects)
			storage.mu.Unlock()

			for _, uid := range []string{"pod-b", "pod-a"} {
				if _, err := s.syncPod(ctx, workerPod(uid, poolName)); err != nil {
					t.Fatalf("syncPod(%s) after eviction with bucket offline: %v", uid, err)
				}
				if diff := cmp.Diff(want, readFile(uid)); diff != "" {
					t.Errorf("sandbox-runtimes.json for %s mismatch (-want +got):\n%s", uid, diff)
				}
			}
			if got := storage.gets.Load(); got != 2 {
				t.Errorf("bucket gets after syncing pod-b and re-syncing pod-a = %d, want 2 (no re-downloads)", got)
			}
			if !exists(linked("pod-b", v2SHA)) {
				t.Error("the default is not linked under pod-b's directory after its first sync")
			}

			// Promoting the evicted v1 to default while the bucket is offline must fail
			// the sync and keep pod-a's previous file and default-runtime link in place.
			cfg.Spec.DefaultVersion = "v1"
			if _, err := s.syncPod(ctx, workerPod("pod-a", poolName)); err == nil {
				t.Fatal("syncPod(pod-a) after promoting evicted v1 to default with bucket offline = nil, want error")
			}
			if diff := cmp.Diff(want, readFile("pod-a")); diff != "" {
				t.Errorf("sandbox-runtimes.json for pod-a after failed default promotion (-want +got):\n%s", diff)
			}
			if !exists(linked("pod-a", v2SHA)) {
				t.Error("a failed sync removed pod-a's link to the previous default")
			}
			if n := cachedAssets(t, root); n != 1 {
				t.Errorf("cached assets after failed default promotion = %d, want 1 (v2 still linked)", n)
			}
			if got := storage.gets.Load(); got != 3 {
				t.Errorf("bucket gets after promoting evicted v1 to default = %d, want 3 (the default is checked, not memoized)", got)
			}

			// Once the bucket serves v1 again, the promotion links v1 under
			// pod-a before the file names it, without re-running the probes,
			// and removes pod-a's v2 directory. A pass right after the sync
			// keeps v1 by pod-a's link and v2 by pod-b's, until pod-b follows.
			storage.mu.Lock()
			storage.objects[objKey("v1")] = tc.v1Bytes
			storage.mu.Unlock()
			s.probeCPUIdentity = func() (string, string, error) {
				return "", "", errors.New("re-probed memoized host CPU identity")
			}
			s.runCPUFeatures = func(context.Context, string) (string, error) {
				return "", errors.New("re-ran runsc cpu-features for a memoized digest")
			}
			if _, err := s.syncPod(ctx, workerPod("pod-a", poolName)); err != nil {
				t.Fatalf("syncPod(pod-a) after bucket recovery: %v", err)
			}
			wantPromoted := classFile(tc.class, wantVersion(v1SHA), wantVersion(v2SHA))
			if diff := cmp.Diff(wantPromoted, readFile("pod-a")); diff != "" {
				t.Errorf("sandbox-runtimes.json for pod-a after default promotion (-want +got):\n%s", diff)
			}
			if !exists(linked("pod-a", v1SHA)) {
				t.Error("the promoted default is not linked under pod-a's directory")
			}
			if got, want := defaultDirs("pod-a"), []string{filepath.Base(s.defaultRuntimeDir("pod-a", hashOf(v1SHA)))}; !slices.Equal(got, want) {
				t.Errorf("pod-a's default-runtime directories after promotion = %v, want %v", got, want)
			}
			if stats := evict(); stats.Retired != 0 || stats.SkippedLinked != 2 {
				t.Errorf("EvictUnused right after the promotion: %+v; want both defaults kept by their links", stats)
			}
			if _, err := s.syncPod(ctx, workerPod("pod-b", poolName)); err != nil {
				t.Fatalf("syncPod(pod-b) after default promotion: %v", err)
			}
			if stats := evict(); stats.Retired != 1 || stats.SkippedLinked != 1 || cachedAssets(t, root) != 1 {
				t.Errorf("EvictUnused once pod-b followed: stats=%+v, cached=%d; want the retired default (v2) taken and v1 kept", stats, cachedAssets(t, root))
			}
			if got := storage.gets.Load(); got != 4 {
				t.Errorf("bucket gets after the promotion = %d, want 4 (v1 once)", got)
			}

			// A directory emptied under the syncer, as an older atelet leaves
			// one it created before linking into it, is filled from the
			// cache again without a download.
			if err := os.RemoveAll(staged("pod-a", v1SHA)); err != nil {
				t.Fatal(err)
			}
			if _, err := s.syncPod(ctx, workerPod("pod-a", poolName)); err != nil {
				t.Fatalf("syncPod(pod-a) with its default's directory emptied: %v", err)
			}
			if !exists(linked("pod-a", v1SHA)) {
				t.Error("a re-sync did not link the default into its emptied directory")
			}
			if got := storage.gets.Load(); got != 4 {
				t.Errorf("bucket gets after filling an emptied directory = %d, want 4 (a cache hit)", got)
			}

			// A new atelet process has nothing memoized. The default's
			// directory is filled, so the default is a stat per asset and,
			// for gVisor, one probe of a scratch link to it; the evicted
			// restorable version is downloaded again.
			storage.mu.Lock()
			storage.objects[objKey("v2")] = tc.v2Bytes
			storage.mu.Unlock()
			s = newSyncer()
			var probed []string
			s.probeCPUIdentity = func() (string, string, error) {
				probed = append(probed, "host")
				return testCPUVendor, testCPUModel, nil
			}
			s.runCPUFeatures = func(_ context.Context, runscPath string) (string, error) {
				probed = append(probed, runscPath)
				return testCPUFeaturesMask, nil
			}
			if _, err := s.syncPod(ctx, workerPod("pod-a", poolName)); err != nil {
				t.Fatalf("syncPod(pod-a) in a new process: %v", err)
			}
			if got := storage.gets.Load(); got != 5 {
				t.Errorf("bucket gets after a sync in a new process = %d, want 5 (the evicted v2 only)", got)
			}
			switch tc.class {
			case atev1.SandboxClassMicroVM:
				if want := []string{"host"}; !slices.Equal(probed, want) {
					t.Errorf("probes in a new process = %v, want %v", probed, want)
				}
			case atev1.SandboxClassGvisor:
				// One probe per digest, each on a runsc linked into scratch
				// for it, never on the one under the worker's directory.
				if len(probed) != 2 {
					t.Fatalf("probes in a new process = %v, want one per version", probed)
				}
				for _, p := range probed {
					if !strings.HasPrefix(p, s.scratchDir) || p == linked("pod-a", v1SHA) {
						t.Errorf("probe ran %s, want a runsc linked into %s", p, s.scratchDir)
					}
				}
				if left, err := os.ReadDir(s.scratchDir); err != nil || len(left) != 0 {
					t.Errorf("scratchDir entries after the probes = %v, %v; want empty", left, err)
				}
			}
		})
	}
}

// TestSyncPodPinsDefaultRuntime pins the default-runtime directory lifecycle
// around a faked fetch: once a worker's file is written, its default-runtime
// directory holds the directory the build staged the default into and
// nothing else, so a retired default's directory goes and the current one
// stays as it is. A build that fails on the default's probe writes nothing
// and leaves the previous default's directory, and the pod's removal takes
// them all.
func TestSyncPodPinsDefaultRuntime(t *testing.T) {
	pod := workerPod("pod-a", "pool")
	s := newTestSyncer(t, pod, resolvedPool("pool", "gvisor-release"), multiVersionConfig())
	dirs := filepath.Join(s.podDir("pod-a"), defaultRuntimeDirsName)
	// Left by an earlier sync: a default the pool no longer runs, which must
	// go.
	stale := filepath.Join(dirs, "sha256-stale")
	if err := os.MkdirAll(stale, 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := s.syncPod(context.Background(), pod); err != nil {
		t.Fatalf("syncPod: %v", err)
	}
	wr, ok := s.index.worker("pod-a")
	if !ok {
		t.Fatal("pod-a not indexed")
	}
	cr, _ := wr.class(atev1.SandboxClassGvisor)
	def := s.defaultRuntimeDir("pod-a", cr.defaultHash)
	if !exists(def) {
		t.Error("the default's directory was not created")
	}
	if exists(stale) {
		t.Error("a retired default's directory survived the sync")
	}
	if len(cr.hashes) < 2 {
		t.Fatalf("config advertises %d runtimes, want several so the test proves only the default gets a directory", len(cr.hashes))
	}
	if entries, err := os.ReadDir(dirs); err != nil || len(entries) != 1 {
		t.Errorf("default-runtime directories = %v, %v; want the default's alone", entries, err)
	}

	// A re-sync with the same default: the directory, and what is in it,
	// stays.
	marker := filepath.Join(def, "staged")
	if err := os.WriteFile(marker, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := s.syncPod(context.Background(), pod); err != nil {
		t.Fatalf("syncPod again: %v", err)
	}
	if !exists(marker) {
		t.Error("a re-sync with the same default emptied its directory")
	}
	if err := s.removeDir(context.Background(), "pod-a"); err != nil {
		t.Fatal(err)
	}
	if exists(dirs) {
		t.Error("the default runtime directories survived the pod's removal")
	}

	// A build that fails on the default's probe writes nothing and leaves
	// the previous default's directory as it was.
	s = newTestSyncer(t, pod, resolvedPool("pool", "gvisor-release"), multiVersionConfig())
	s.runCPUFeatures = func(context.Context, string) (string, error) { return "", errors.New("runsc failed") }
	previous := s.defaultRuntimeDir("pod-a", "sha256:previous")
	if err := os.MkdirAll(previous, 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := s.syncPod(context.Background(), pod); err == nil {
		t.Fatal("syncPod with the default's probe failing = nil, want an error")
	}
	if !exists(previous) {
		t.Error("a failed build removed the previous default's directory")
	}
	if exists(s.runtimesFile("pod-a")) {
		t.Error("a failed build wrote the worker's file")
	}
	if _, ok := s.index.worker("pod-a"); ok {
		t.Error("a failed build registered the worker")
	}
}

func TestGVisorCPUFeaturesMemoizationAndErrors(t *testing.T) {
	t.Run("a version with an earlier version's binaries in another bucket is neither fetched nor probed", func(t *testing.T) {
		// bundleHash leaves URLs out, so v3 is v1's runtime. The syncer must
		// see that from the spec alone, before touching v3's bucket.
		cfg := multiVersionConfig()
		v3 := *cfg.Spec.Versions[1].DeepCopy()
		v3.Name = "v3"
		v3.Assets[runtime.GOARCH][gvisorAssetName] = atev1.AssetFile{URL: "gs://other-bucket/v1", SHA256: "sha-v1"}
		cfg.Spec.Versions = append(cfg.Spec.Versions, v3)

		s := newTestSyncer(t, resolvedPool("pool", "gvisor-release"), cfg)
		s.assets = &fakeAssetFetcher{
			fn: func(ctx context.Context, rec *sandboxAssetsRecord) (map[string]string, error) {
				if url := rec.Assets[gvisorAssetName].URL; strings.HasPrefix(url, "gs://other-bucket/") {
					return nil, fmt.Errorf("fetched a duplicate runtime from %s", url)
				}
				return newTestAssetFetcher().ensureSandboxAssets(ctx, rec, "")
			},
		}
		got, err := planAndBuild(s, workerPod("pod-a", "pool"))
		if err != nil {
			t.Fatalf("planAndBuild() error = %v", err)
		}
		if diff := cmp.Diff(wantVersions(), got); diff != "" {
			t.Errorf("planAndBuild() mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("memoizes runsc cpu-features by asset digest and verification by bundle", func(t *testing.T) {
		cfg := multiVersionConfig()
		// Add a third version "v3" that shares v1's gvisor asset digest ("sha-v1")
		// but has one more asset, so it has a distinct bundle hash while it
		// uses the same runsc binary.
		v3 := *cfg.Spec.Versions[1].DeepCopy()
		v3.Name = "v3"
		v3.Assets[runtime.GOARCH]["extra"] = atev1.AssetFile{URL: "gs://bucket/extra", SHA256: "sha-extra"}
		cfg.Spec.Versions = append(cfg.Spec.Versions, v3)
		v3Rec := &sandboxAssetsRecord{Assets: map[string]assetEntry{gvisorAssetName: {SHA256: "sha-v1"}, "extra": {SHA256: "sha-extra"}}}
		hashOf := func(name string) string { return wantRuntime(name)[hardware.AttrSandboxBundleHash] }

		s := newTestSyncer(t, resolvedPool("pool", "gvisor-release"), cfg)
		var staged []string
		s.assets = &fakeAssetFetcher{
			fn: func(_ context.Context, rec *sandboxAssetsRecord) (map[string]string, error) {
				staged = append(staged, bundleHash(rec))
				return map[string]string{gvisorAssetName: "/cache/" + rec.Assets[gvisorAssetName].SHA256 + "/runsc"}, nil
			},
		}
		execCalls := make(map[string]int)
		s.runCPUFeatures = func(_ context.Context, runscPath string) (string, error) {
			execCalls[runscPath]++
			if runscPath == "/cache/sha-v2/runsc" {
				return testCPUFeaturesMask, nil // bits 0 and 1
			}
			return "1", nil // bit 0 only
		}

		got, err := planAndBuild(s, workerPod("pod-a", "pool"))
		if err != nil {
			t.Fatalf("first planAndBuild() error = %v", err)
		}
		want := gvisorFile(
			wantRuntimeWithFeatures("v2", testCPUFeaturesMask),
			wantRuntimeWithFeatures("v1", "1"),
			sandboxruntimes.Attributes{
				hardware.AttrArchitecture:      runtime.GOARCH,
				hardware.AttrCPUFeatures:       "1",
				hardware.AttrSandboxBundleHash: bundleHash(v3Rec),
			},
		)
		if diff := cmp.Diff(want, got); diff != "" {
			t.Errorf("planAndBuild() mismatch (-want +got):\n%s", diff)
		}
		// The default is staged into the pod's directory and then into
		// scratch for its probe; each restorable bundle once, v3 for the
		// asset it adds beside a runsc already probed for v1.
		if diff := cmp.Diff([]string{hashOf("v2"), hashOf("v2"), hashOf("v1"), bundleHash(v3Rec)}, staged); diff != "" {
			t.Errorf("bundles staged by the first build (-want +got):\n%s", diff)
		}

		// Syncing another pod stages the default again, into that pod's
		// directory, and answers the restorable versions from the memo
		// alone: no fetch, no runsc.
		staged = nil
		if _, err := planAndBuild(s, workerPod("pod-b", "pool")); err != nil {
			t.Fatalf("second planAndBuild() error = %v", err)
		}
		if diff := cmp.Diff([]string{hashOf("v2")}, staged); diff != "" {
			t.Errorf("bundles staged by the second build (-want +got):\n%s", diff)
		}
		wantCalls := map[string]int{
			"/cache/sha-v2/runsc": 1,
			"/cache/sha-v1/runsc": 1,
		}
		if diff := cmp.Diff(wantCalls, execCalls); diff != "" {
			t.Errorf("runCPUFeatures call counts mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("transient asset fetch or runsc execution error is retriable", func(t *testing.T) {
		s := newTestSyncer(t, resolvedPool("pool", "gvisor-release"), multiVersionConfig())
		s.assets = &fakeAssetFetcher{
			fn: func(context.Context, *sandboxAssetsRecord) (map[string]string, error) {
				return nil, errors.New("temporary download failure")
			},
		}
		if _, err := planAndBuild(s, workerPod("pod-a", "pool")); err == nil || errors.Is(err, errPermanent) {
			t.Errorf("planAndBuild() on asset fetch error = %v, want non-permanent error", err)
		}

		s = newTestSyncer(t, resolvedPool("pool", "gvisor-release"), multiVersionConfig())
		s.runCPUFeatures = func(context.Context, string) (string, error) {
			return "", errors.New("runsc failed")
		}
		if _, err := planAndBuild(s, workerPod("pod-a", "pool")); err == nil || errors.Is(err, errPermanent) {
			t.Errorf("planAndBuild() on runCPUFeatures error = %v, want non-permanent error", err)
		}

		// On a restorable version alone, buildFile returns the default runtime
		// alongside errIncomplete so syncPod writes the partial file right away
		// and requeues for the rest.
		s = newTestSyncer(t, resolvedPool("pool", "gvisor-release"), multiVersionConfig())
		s.assets = &fakeAssetFetcher{
			fn: func(_ context.Context, rec *sandboxAssetsRecord) (map[string]string, error) {
				if sha := rec.Assets[gvisorAssetName].SHA256; sha != "sha-v2" {
					return nil, fmt.Errorf("temporary download failure for %s", sha)
				}
				return map[string]string{gvisorAssetName: "sha-v2"}, nil
			},
		}
		s.runCPUFeatures = func(context.Context, string) (string, error) { return testCPUFeaturesMask, nil }
		got, err := planAndBuild(s, workerPod("pod-a", "pool"))
		if !errors.Is(err, errIncomplete) || errors.Is(err, errPermanent) {
			t.Errorf("planAndBuild() on a restorable version's fetch error = %v, want errIncomplete and not errPermanent", err)
		}
		want := gvisorFile(wantRuntime("v2"))
		if diff := cmp.Diff(want, got); diff != "" {
			t.Errorf("planAndBuild() partial file mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("permanent probe failure on default version fails the build, on non-default is skipped", func(t *testing.T) {
		// What runRunscCPUFeatures returns for a runsc that prints what does
		// not encode.
		probeErr := fmt.Errorf("%w: runsc cpu-features --bitmask: not a bitmask", errPermanent)
		s := newTestSyncer(t, resolvedPool("pool", "gvisor-release"), multiVersionConfig())
		s.runCPUFeatures = func(context.Context, string) (string, error) { return "", probeErr }
		if _, err := planAndBuild(s, workerPod("pod-a", "pool")); !errors.Is(err, errPermanent) {
			t.Errorf("planAndBuild() with the default's probe failing permanently = %v, want errPermanent", err)
		}

		s = newTestSyncer(t, resolvedPool("pool", "gvisor-release"), multiVersionConfig())
		s.assets = &fakeAssetFetcher{
			fn: func(_ context.Context, rec *sandboxAssetsRecord) (map[string]string, error) {
				return map[string]string{gvisorAssetName: rec.Assets[gvisorAssetName].SHA256}, nil
			},
		}
		s.runCPUFeatures = func(_ context.Context, runscPath string) (string, error) {
			if runscPath == "sha-v2" {
				return testCPUFeaturesMask, nil
			}
			return "", probeErr
		}
		got, err := planAndBuild(s, workerPod("pod-a", "pool"))
		if err != nil {
			t.Fatalf("planAndBuild() with a restorable version's probe failing permanently error = %v", err)
		}
		want := gvisorFile(wantRuntime("v2"))
		if diff := cmp.Diff(want, got); diff != "" {
			t.Errorf("planAndBuild() mismatch (-want +got):\n%s", diff)
		}
	})
}

func TestRunRunscCPUFeatures(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	script := func(name, body string) string {
		t.Helper()
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte("#!/bin/sh\n"+body), 0o755); err != nil {
			t.Fatal(err)
		}
		return p
	}
	got, err := runRunscCPUFeatures(ctx, script("bitmask", "[ \"$*\" = \"cpu-features --bitmask\" ] || { echo \"unexpected args: $*\" >&2; exit 1; }\necho "+testCPUFeaturesBlock+"\n"))
	if err != nil || got != testCPUFeaturesMask {
		t.Errorf("runRunscCPUFeatures() = (%q, %v), want (%q, nil)", got, err, testCPUFeaturesMask)
	}

	// A binary that runs and fails, prints nothing, reports no features, or
	// prints what does not encode will do so again: permanent, with its stderr
	// in the error. A runsc from before --bitmask is the first kind.
	_, err = runRunscCPUFeatures(ctx, script("old", "echo 'flag provided but not defined: -bitmask' >&2\nexit 128\n"))
	if !errors.Is(err, errPermanent) || !strings.Contains(err.Error(), "not defined: -bitmask") {
		t.Errorf("runRunscCPUFeatures() on a runsc without --bitmask = %v, want permanent error quoting its stderr", err)
	}
	if _, err := runRunscCPUFeatures(ctx, script("empty", "exit 0\n")); !errors.Is(err, errPermanent) {
		t.Errorf("runRunscCPUFeatures() on empty output = %v, want permanent error", err)
	}
	if _, err := runRunscCPUFeatures(ctx, script("zero", "echo 0x00000000,0x00000000\n")); !errors.Is(err, errPermanent) {
		t.Errorf("runRunscCPUFeatures() on all-zero bitmask = %v, want permanent error", err)
	}
	if _, err := runRunscCPUFeatures(ctx, script("names", "echo fpu,sse2\n")); !errors.Is(err, errPermanent) {
		t.Errorf("runRunscCPUFeatures() on names instead of blocks = %v, want permanent error", err)
	}

	// A binary that cannot be started, or is cut off, is retried.
	if _, err := runRunscCPUFeatures(ctx, filepath.Join(dir, "missing")); err == nil || errors.Is(err, errPermanent) {
		t.Errorf("runRunscCPUFeatures() on a missing binary = %v, want non-permanent error", err)
	}
	origTimeout := cpuFeaturesTimeout
	cpuFeaturesTimeout = 50 * time.Millisecond
	t.Cleanup(func() { cpuFeaturesTimeout = origTimeout })
	// exec, so the kill reaches the process holding stdout.
	_, err = runRunscCPUFeatures(ctx, script("hang", "exec sleep 10\n"))
	if !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, errPermanent) {
		t.Errorf("runRunscCPUFeatures() on a hanging binary = %v, want context.DeadlineExceeded", err)
	}
}

// TestSyncPodAdvertisesWhatItWrote pins when a worker's index entry changes:
// with its file. A sync that fails before the write leaves the entry of the
// file still on disk, and one that writes a partial file names only the
// runtimes in it, while every hashed runtime resolves either way.
func TestSyncPodAdvertisesWhatItWrote(t *testing.T) {
	ctx := context.Background()
	pod := workerPod("pod-a", "pool")
	hashOf := func(name string) string { return wantRuntime(name)[hardware.AttrSandboxBundleHash] }
	advertised := func(t *testing.T, s *workerSandboxSyncer) *classRuntime {
		t.Helper()
		wr, ok := s.index.worker("pod-a")
		if !ok {
			t.Fatal("pod-a has no index entry")
		}
		cr, ok := wr.class(atev1.SandboxClassGvisor)
		if !ok {
			t.Fatal("pod-a advertises nothing for gvisor")
		}
		return cr
	}

	t.Run("a failed sync keeps the entry of the file on disk", func(t *testing.T) {
		s := newTestSyncer(t, resolvedPool("pool", "gvisor-release"), multiVersionConfig())
		if _, err := s.syncPod(ctx, pod); err != nil {
			t.Fatalf("syncPod: %v", err)
		}
		before := advertised(t, s)
		if before.defaultHash != hashOf("v2") || !slices.Equal(before.hashes, []string{hashOf("v2"), hashOf("v1")}) {
			t.Fatalf("after a full sync pod-a advertises default %s, hashes %v; want v2 and [v2 v1]", before.defaultHash, before.hashes)
		}

		// The default's probe now fails permanently: nothing is written.
		s.mu.Lock()
		s.cpuFeatures = map[string]string{}
		s.mu.Unlock()
		s.runCPUFeatures = func(context.Context, string) (string, error) {
			return "", fmt.Errorf("%w: runsc cpu-features --bitmask: not a bitmask", errPermanent)
		}
		if _, err := s.syncPod(ctx, pod); !errors.Is(err, errPermanent) {
			t.Fatalf("syncPod with the default's probe failing = %v, want errPermanent", err)
		}
		if after := advertised(t, s); after.defaultHash != before.defaultHash || !slices.Equal(after.hashes, before.hashes) {
			t.Errorf("a sync that wrote nothing changed pod-a's entry: default %s, hashes %v", after.defaultHash, after.hashes)
		}
	})

	t.Run("a partial file advertises only its runtimes", func(t *testing.T) {
		s := newTestSyncer(t, resolvedPool("pool", "gvisor-release"), multiVersionConfig())
		s.assets = &fakeAssetFetcher{
			fn: func(_ context.Context, rec *sandboxAssetsRecord) (map[string]string, error) {
				if sha := rec.Assets[gvisorAssetName].SHA256; sha != "sha-v2" {
					return nil, fmt.Errorf("temporary download failure for %s", sha)
				}
				return map[string]string{gvisorAssetName: "sha-v2"}, nil
			},
		}
		if _, err := s.syncPod(ctx, pod); !errors.Is(err, errIncomplete) {
			t.Fatalf("syncPod with a restorable version failing = %v, want errIncomplete", err)
		}
		if cr := advertised(t, s); cr.defaultHash != hashOf("v2") || !slices.Equal(cr.hashes, []string{hashOf("v2")}) {
			t.Errorf("pod-a advertises default %s, hashes %v; want only the written v2", cr.defaultHash, cr.hashes)
		}
		if _, ok := s.index.lookup(hashOf("v1")); !ok {
			t.Error("the runtime left out of the partial file does not resolve; it must, before the retry writes it")
		}
	})

	t.Run("broken mirror on a second pool keeps the working pool record", func(t *testing.T) {
		goodCfg := multiVersionConfig()
		goodCfg.Name = "good-cfg"
		badCfg := multiVersionConfig()
		badCfg.Name = "bad-cfg"
		for i := range badCfg.Spec.Versions {
			for arch, assets := range badCfg.Spec.Versions[i].Assets {
				for k, f := range assets {
					f.URL = "https://broken.example/" + k
					assets[k] = f
				}
				badCfg.Spec.Versions[i].Assets[arch] = assets
			}
		}

		s := newTestSyncer(t,
			resolvedPool("good-pool", "good-cfg"),
			resolvedPool("bad-pool", "bad-cfg"),
			goodCfg,
			badCfg,
		)
		s.assets = &fakeAssetFetcher{
			fn: func(_ context.Context, rec *sandboxAssetsRecord) (map[string]string, error) {
				if strings.HasPrefix(rec.Assets[gvisorAssetName].URL, "https://broken.example/") {
					return nil, errors.New("broken mirror")
				}
				return map[string]string{gvisorAssetName: rec.Assets[gvisorAssetName].SHA256}, nil
			},
		}

		goodPod := workerPod("pod-good", "good-pool")
		badPod := workerPod("pod-bad", "bad-pool")
		if _, err := s.syncPod(ctx, goodPod); err != nil {
			t.Fatalf("syncPod(goodPod): %v", err)
		}
		if _, err := s.syncPod(ctx, badPod); err == nil {
			t.Fatal("syncPod(badPod) = nil, want error")
		}

		for _, ver := range []string{"v2", "v1"} {
			rt, ok := s.index.lookup(hashOf(ver))
			if !ok {
				t.Fatalf("runtime %s missing from index", ver)
			}
			if got := rt.rec.Assets[gvisorAssetName].URL; strings.HasPrefix(got, "https://broken.example/") {
				t.Errorf("runtime %s URL = %q, want working mirror kept", ver, got)
			}
		}
	})

	t.Run("second same-hash version succeeds after first fails and updates index", func(t *testing.T) {
		cfg := multiVersionConfig()
		// Add a second restorable version sharing v1's digest with a working URL,
		// and point v1 at a broken URL.
		v1Copy := *cfg.Spec.Versions[1].DeepCopy()
		v1Copy.Name = "v1-mirror"
		cfg.Spec.Versions[1].Assets[runtime.GOARCH][gvisorAssetName] = atev1.AssetFile{
			URL:    "https://broken.example/v1",
			SHA256: cfg.Spec.Versions[1].Assets[runtime.GOARCH][gvisorAssetName].SHA256,
		}
		cfg.Spec.Versions = append(cfg.Spec.Versions, v1Copy)

		s := newTestSyncer(t, resolvedPool("pool", "gvisor-release"), cfg)
		s.assets = &fakeAssetFetcher{
			fn: func(_ context.Context, rec *sandboxAssetsRecord) (map[string]string, error) {
				if rec.Assets[gvisorAssetName].URL == "https://broken.example/v1" {
					return nil, errors.New("broken mirror")
				}
				return map[string]string{gvisorAssetName: rec.Assets[gvisorAssetName].SHA256}, nil
			},
		}

		if _, err := s.syncPod(ctx, pod); !errors.Is(err, errIncomplete) {
			t.Fatalf("syncPod = %v, want errIncomplete from broken v1", err)
		}
		rt, ok := s.index.lookup(hashOf("v1"))
		if !ok {
			t.Fatal("v1 hash missing from index")
		}
		wantURL := v1Copy.Assets[runtime.GOARCH][gvisorAssetName].URL
		if got := rt.rec.Assets[gvisorAssetName].URL; got != wantURL {
			t.Errorf("index URL for v1 hash = %q, want working fallback %q", got, wantURL)
		}
	})
}
