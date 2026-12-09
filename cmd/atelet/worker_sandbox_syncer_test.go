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
	"io"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
	"unicode/utf8"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	kubeinformers "k8s.io/client-go/informers"
	kubefake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/events"
	"k8s.io/client-go/tools/reference"
	"k8s.io/client-go/util/workqueue"

	atev1 "go.ate.dev/substrate/api/infra/k8s/ate/v1"
	"go.ate.dev/substrate/cmd/atelet/internal/filecache"
	"go.ate.dev/substrate/internal/hardware"
	"go.ate.dev/substrate/internal/sandboxruntimes"
	atefake "go.ate.dev/substrate/pkg/client/clientset/versioned/fake"
	"go.ate.dev/substrate/pkg/client/informers/externalversions"
	atelisters "go.ate.dev/substrate/pkg/client/listers/ate/v1"
)

const (
	testCPUVendor = "GenuineIntel"
	testCPUModel  = "6:143"
)

// testCPUFeaturesBlock is what the faked runsc prints for `cpu-features
// --bitmask`: bits 0 and 1, which encode to testCPUFeaturesMask.
const (
	testCPUFeaturesBlock = "0x00000003"
	testCPUFeaturesMask  = "3"
)

// fakeAssetFetcher answers ensureSandboxAssets from fn. It creates dstDir as
// the real fetcher does, but the paths it returns are not under it: the
// syncer only runs what it is handed, so where the fake says a binary is
// does not matter.
type fakeAssetFetcher struct {
	fn func(ctx context.Context, rec *sandboxAssetsRecord) (map[string]string, error)
}

func (f *fakeAssetFetcher) ensureSandboxAssets(ctx context.Context, rec *sandboxAssetsRecord, dstDir string) (map[string]string, error) {
	if dstDir != "" {
		if err := os.MkdirAll(dstDir, 0o700); err != nil {
			return nil, err
		}
	}
	return f.fn(ctx, rec)
}

// newTestAssetFetcher returns a sandboxAssetFetcher that maps every asset of
// a record to a path under its digest without fetching anything.
func newTestAssetFetcher() sandboxAssetFetcher {
	return &fakeAssetFetcher{
		fn: func(_ context.Context, rec *sandboxAssetsRecord) (map[string]string, error) {
			paths := make(map[string]string, len(rec.Assets))
			for name, a := range rec.Assets {
				paths[name] = "/cache/" + a.SHA256 + "/" + name
			}
			return paths, nil
		},
	}
}

// newScriptAssetFetcher returns a sandboxAssetFetcher that backs every asset
// with an executable script printing testCPUFeaturesBlock, for a syncer that
// runs the real runsc probe.
func newScriptAssetFetcher(t *testing.T) sandboxAssetFetcher {
	t.Helper()
	script := filepath.Join(t.TempDir(), "runsc")
	body := "#!/bin/sh\n[ \"$*\" = \"cpu-features --bitmask\" ] || { echo \"unexpected args: $*\" >&2; exit 1; }\necho " + testCPUFeaturesBlock + "\n"
	if err := os.WriteFile(script, []byte(body), 0o755); err != nil {
		t.Fatal(err)
	}
	return &fakeAssetFetcher{
		fn: func(_ context.Context, rec *sandboxAssetsRecord) (map[string]string, error) {
			paths := make(map[string]string, len(rec.Assets))
			for name := range rec.Assets {
				paths[name] = script
			}
			return paths, nil
		},
	}
}

// workerPod is a worker pod on this node with the given UID, in pool when
// pool is not "".
func workerPod(uid, pool string) *corev1.Pod {
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "workers", Name: "worker-" + uid, UID: types.UID(uid)}}
	if pool != "" {
		pod.Labels = map[string]string{workerPoolLabel: pool}
	}
	return pod
}

// resolvedPool is a gVisor WorkerPool whose class resolved to config, or has
// not resolved when config is "".
func resolvedPool(name, config string) *atev1.WorkerPool {
	return resolvedPoolOf(atev1.SandboxClassGvisor, name, config)
}

// resolvedPoolOf is a WorkerPool of the given sandbox class whose class
// resolved to config, or has not resolved when config is "".
func resolvedPoolOf(class atev1.SandboxClass, name, config string) *atev1.WorkerPool {
	pool := &atev1.WorkerPool{ObjectMeta: metav1.ObjectMeta{Namespace: "workers", Name: name}}
	pool.Spec.SandboxClasses = []atev1.WorkerPoolSandboxClass{{Name: class}}
	status := atev1.WorkerPoolSandboxClassStatus{Name: class}
	if config != "" {
		status.ConfigRef = &atev1.SandboxConfigReference{Name: config}
	}
	pool.Status.SandboxClasses = []atev1.WorkerPoolSandboxClassStatus{status}
	return pool
}

// newTestSyncer serves objs from synced caches and keeps worker directories
// under a temp dir. Its probes are faked: the host CPU is
// testCPUVendor/testCPUModel and every runsc reports testCPUFeaturesMask;
// TestRunRunscCPUFeatures covers the real probe.
func newTestSyncer(t *testing.T, objs ...any) *workerSandboxSyncer {
	t.Helper()
	s, _ := newTestSyncerWithConfigs(t, objs...)
	return s
}

func newTestSyncerWithConfigs(t *testing.T, objs ...any) (*workerSandboxSyncer, cache.Indexer) {
	t.Helper()
	newIndexer := func() cache.Indexer {
		return cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	}
	pods := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{
		cache.NamespaceIndex: cache.MetaNamespaceIndexFunc,
		podUIDIndex:          func(obj any) ([]string, error) { return []string{string(obj.(*corev1.Pod).UID)}, nil },
	})
	pools, configs := newIndexer(), newIndexer()
	for _, obj := range objs {
		var err error
		switch obj.(type) {
		case *corev1.Pod:
			err = pods.Add(obj)
		case *atev1.WorkerPool:
			err = pools.Add(obj)
		case *atev1.SandboxConfig:
			err = configs.Add(obj)
		default:
			t.Fatalf("unexpected object %T", obj)
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	s := newWorkerSandboxSyncer(&workerSandboxResolver{
		workerPools: atelisters.NewWorkerPoolLister(pools),
		configs:     atelisters.NewSandboxConfigLister(configs),
	}, pods, newTestAssetFetcher(), t.TempDir(), newRuntimeIndex(), events.NewFakeRecorder(64))
	s.scratchDir = t.TempDir() // buildFile stages assets there
	// Register after scratchDir so LIFO cleanup waits for probes before
	// TempDir removes scratchDir.
	t.Cleanup(func() {
		s.cancelStop()
		s.queue.ShutDown()
		s.probeWG.Wait()
	})
	s.probeCPUIdentity = func() (string, string, error) { return testCPUVendor, testCPUModel, nil }
	s.runCPUFeatures = func(context.Context, string) (string, error) { return testCPUFeaturesMask, nil }
	// Tests that check the jitter set it.
	s.maxJitter = 0
	return s, configs
}

// drain returns the UIDs waiting in the syncer's queue, sorted.
func drain(s *workerSandboxSyncer) []string {
	var got []string
	for s.queue.Len() > 0 {
		uid, _ := s.queue.Get()
		got = append(got, uid)
		s.queue.Done(uid)
	}
	slices.Sort(got)
	return got
}

func TestWorkerSandboxSyncerEvents(t *testing.T) {
	otherNSPod := workerPod("pod-other-ns", "pool")
	otherNSPod.Namespace = "other"
	// Every test runs over these pods: two of "pool", one of "pool-b", and
	// one of a same-named pool in another namespace.
	pods := []any{workerPod("pod-a", "pool"), workerPod("pod-b", "pool"), workerPod("pod-c", "pool-b"), otherNSPod}
	pools := []any{resolvedPool("pool", "gvisor-release"), resolvedPool("pool-b", "gvisor-other")}
	withConfig := func(pool *atev1.WorkerPool, config string) *atev1.WorkerPool {
		pool = pool.DeepCopy()
		pool.Status.SandboxClasses[0].ConfigRef = &atev1.SandboxConfigReference{Name: config}
		return pool
	}
	withGeneration := func(cfg *atev1.SandboxConfig, gen int64) *atev1.SandboxConfig {
		cfg = cfg.DeepCopy()
		cfg.Generation = gen
		return cfg
	}

	tests := []struct {
		name  string
		event func(s *workerSandboxSyncer)
		want  []string
	}{{
		name:  "pod added",
		event: func(s *workerSandboxSyncer) { s.podHandler().OnAdd(workerPod("pod-new", "pool"), false) },
		want:  []string{"pod-new"},
	}, {
		name:  "pod deleted",
		event: func(s *workerSandboxSyncer) { s.podHandler().OnDelete(workerPod("pod-gone", "pool")) },
		want:  []string{"pod-gone"},
	}, {
		name: "pod deleted with a tombstone",
		event: func(s *workerSandboxSyncer) {
			s.podHandler().OnDelete(cache.DeletedFinalStateUnknown{Key: "workers/worker-pod-gone", Obj: workerPod("pod-gone", "pool")})
		},
		want: []string{"pod-gone"},
	}, {
		name: "pod updated",
		event: func(s *workerSandboxSyncer) {
			s.podHandler().OnUpdate(workerPod("pod-a", "pool"), workerPod("pod-a", "pool"))
		},
	}, {
		name: "pool added",
		event: func(s *workerSandboxSyncer) {
			s.workerPoolHandler().OnAdd(resolvedPool("pool", "gvisor-release"), false)
		},
		want: []string{"pod-a", "pod-b"},
	}, {
		name: "pool configRef changed",
		event: func(s *workerSandboxSyncer) {
			s.workerPoolHandler().OnUpdate(resolvedPool("pool", "gvisor-release"), withConfig(resolvedPool("pool", ""), "gvisor-next"))
		},
		want: []string{"pod-a", "pod-b"},
	}, {
		name: "pool configRef resolved",
		event: func(s *workerSandboxSyncer) {
			s.workerPoolHandler().OnUpdate(resolvedPool("pool", ""), resolvedPool("pool", "gvisor-release"))
		},
		want: []string{"pod-a", "pod-b"},
	}, {
		name: "pool changed elsewhere",
		event: func(s *workerSandboxSyncer) {
			changed := resolvedPool("pool", "gvisor-release")
			changed.Status.Replicas = 3
			changed.Status.SandboxClasses[0].PendingConfigRef = &atev1.SandboxConfigReference{Name: "gvisor-next"}
			s.workerPoolHandler().OnUpdate(resolvedPool("pool", "gvisor-release"), changed)
		},
	}, {
		// Pods are namespaced; a same-named pool elsewhere is another pool.
		name: "same-named pool in another namespace",
		event: func(s *workerSandboxSyncer) {
			other := resolvedPool("pool", "")
			other.Namespace = "other"
			s.workerPoolHandler().OnUpdate(other, withConfig(other, "gvisor-release"))
		},
		want: []string{"pod-other-ns"},
	}, {
		name:  "config added",
		event: func(s *workerSandboxSyncer) { s.sandboxConfigHandler().OnAdd(multiVersionConfig(), false) },
		want:  []string{"pod-a", "pod-b"},
	}, {
		name: "config spec changed",
		event: func(s *workerSandboxSyncer) {
			s.sandboxConfigHandler().OnUpdate(withGeneration(multiVersionConfig(), 1), withGeneration(multiVersionConfig(), 2))
		},
		want: []string{"pod-a", "pod-b"},
	}, {
		name: "config update without a spec change",
		event: func(s *workerSandboxSyncer) {
			s.sandboxConfigHandler().OnUpdate(withGeneration(multiVersionConfig(), 1), withGeneration(multiVersionConfig(), 1))
		},
	}, {
		name: "config no pool uses",
		event: func(s *workerSandboxSyncer) {
			cfg := multiVersionConfig()
			cfg.Name = "gvisor-unused"
			s.sandboxConfigHandler().OnAdd(cfg, false)
		},
	}}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := newTestSyncer(t, append(pods, pools...)...)
			tt.event(s)
			if diff := cmp.Diff(tt.want, drain(s)); diff != "" {
				t.Errorf("enqueued pods mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

// TestWorkerSandboxSyncerJitter verifies that pool and config changes, which
// every node sees at once, enqueue pods after a random delay, and that events
// only this node acts on do not.
func TestWorkerSandboxSyncerJitter(t *testing.T) {
	pods := []any{workerPod("pod-a", "pool"), workerPod("pod-b", "pool")}
	pool := resolvedPool("pool", "gvisor-release")
	withGeneration := func(gen int64) *atev1.SandboxConfig {
		cfg := multiVersionConfig()
		cfg.Generation = gen
		return cfg
	}

	tests := []struct {
		name  string
		event func(s *workerSandboxSyncer)
		// want is enqueued right away, wantLater once the jitter has passed.
		want      []string
		wantLater []string
	}{{
		name:  "pod added",
		event: func(s *workerSandboxSyncer) { s.podHandler().OnAdd(workerPod("pod-new", "pool"), false) },
		want:  []string{"pod-new"},
	}, {
		name:  "pod deleted",
		event: func(s *workerSandboxSyncer) { s.podHandler().OnDelete(workerPod("pod-gone", "pool")) },
		want:  []string{"pod-gone"},
	}, {
		// A pool usually reaches the cache when atelet starts.
		name:  "pool added",
		event: func(s *workerSandboxSyncer) { s.workerPoolHandler().OnAdd(pool, false) },
		want:  []string{"pod-a", "pod-b"},
	}, {
		name: "pool configRef changed",
		event: func(s *workerSandboxSyncer) {
			s.workerPoolHandler().OnUpdate(resolvedPool("pool", ""), pool)
		},
		wantLater: []string{"pod-a", "pod-b"},
	}, {
		name:      "config added",
		event:     func(s *workerSandboxSyncer) { s.sandboxConfigHandler().OnAdd(multiVersionConfig(), false) },
		wantLater: []string{"pod-a", "pod-b"},
	}, {
		name: "config spec changed",
		event: func(s *workerSandboxSyncer) {
			s.sandboxConfigHandler().OnUpdate(withGeneration(1), withGeneration(2))
		},
		wantLater: []string{"pod-a", "pod-b"},
	}}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// On the bubble's clock the sleep fires every delay at once.
			synctest.Test(t, func(t *testing.T) {
				s := newTestSyncer(t, append(pods, pool)...)
				s.maxJitter = syncMaxJitter
				tt.event(s)
				synctest.Wait()
				if diff := cmp.Diff(tt.want, drain(s)); diff != "" {
					t.Errorf("UIDs enqueued right away mismatch (-want +got):\n%s", diff)
				}
				time.Sleep(s.maxJitter)
				synctest.Wait()
				if diff := cmp.Diff(tt.wantLater, drain(s)); diff != "" {
					t.Errorf("UIDs enqueued after the jitter mismatch (-want +got):\n%s", diff)
				}
			})
		})
	}
}

// TestWorkerSandboxSyncerRegistersAheadOfJitter pins what closes the window
// between a SandboxConfig change and the jittered sync: the config's
// runtimes resolve as soon as the event is handled, while the file, and
// with it what the worker advertises, waits for the sync.
func TestWorkerSandboxSyncerRegistersAheadOfJitter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Two pods of one pool: the pool is planned once, both pods are delayed.
		pod := workerPod("pod-a", "pool")
		s := newTestSyncer(t, pod, workerPod("pod-b", "pool"), resolvedPool("pool", "gvisor-release"), multiVersionConfig())
		s.maxJitter = syncMaxJitter

		cfg := multiVersionConfig()
		cfg.Generation = 2
		s.sandboxConfigHandler().OnUpdate(multiVersionConfig(), cfg)
		synctest.Wait()

		plan, _, err := s.resolver.plan(pod)
		if err != nil {
			t.Fatal(err)
		}
		for _, v := range hashVersions(plan) {
			if _, ok := s.index.lookup(v.hash); !ok {
				t.Errorf("runtime %s (%s) does not resolve before the jittered sync", v.name, v.hash)
			}
		}
		for _, uid := range []string{"pod-a", "pod-b"} {
			if _, ok := s.index.worker(uid); ok {
				t.Errorf("%s advertises runtimes before its file is written", uid)
			}
		}
		if got := drain(s); len(got) != 0 {
			t.Errorf("enqueued %v right away, want the jittered delay", got)
		}
		time.Sleep(s.maxJitter)
		synctest.Wait()
		if diff := cmp.Diff([]string{"pod-a", "pod-b"}, drain(s)); diff != "" {
			t.Errorf("UIDs enqueued after the jitter mismatch (-want +got):\n%s", diff)
		}
	})
}

// testEventRecorder wraps FakeRecorder to capture the related object passed to
// Eventf alongside the formatted event string.
type testEventRecorder struct {
	*events.FakeRecorder
	related k8sruntime.Object
}

func (r *testEventRecorder) Eventf(regarding, related k8sruntime.Object, eventtype, reason, action, note string, args ...any) {
	r.related = related
	r.FakeRecorder.Eventf(regarding, related, eventtype, reason, action, note, args...)
}

func TestWorkerSandboxSyncerProcess(t *testing.T) {
	ctx := context.Background()
	deleting := workerPod("pod-a", "pool")
	deleting.DeletionTimestamp = &metav1.Time{Time: time.Now()}
	stale := wantVersions()
	stale.SandboxClasses[0].DefaultRuntime = sandboxruntimes.Runtime{Version: wantRuntime("v0")}

	tests := []struct {
		name string
		objs []any
		// existing is written to pod-a's file before processing, when set.
		existing *sandboxruntimes.File
		// assets overrides s.assets when set.
		assets sandboxAssetFetcher
		// priorRetries is how often pod-a has been retried before.
		priorRetries int
		// want is the file afterwards; nil means no file.
		want    *sandboxruntimes.File
		wantDir bool
		// wantUntouched is whether the existing file must not be rewritten.
		wantUntouched bool
		wantRetries   int
		// indexed registers pod-a in the index before processing, as an
		// earlier sync would have; wantIndexed is whether it is there after.
		indexed, wantIndexed bool
		// wantEvent is a substring of the Warning event emitted on pod-a, or ""
		// when no event should be emitted. wantRelated is the secondary object
		// attached to that event.
		wantEvent   string
		wantRelated k8sruntime.Object
	}{{
		name:        "writes the file",
		wantIndexed: true,
		objs:        []any{workerPod("pod-a", "pool"), resolvedPool("pool", "gvisor-release"), multiVersionConfig()},
		want:        wantVersions(),
		wantDir:     true,
	}, {
		name:        "replaces a stale file",
		wantIndexed: true,
		objs:        []any{workerPod("pod-a", "pool"), resolvedPool("pool", "gvisor-release"), multiVersionConfig()},
		existing:    stale,
		want:        wantVersions(),
		wantDir:     true,
	}, {
		name:          "leaves an equal file alone",
		wantIndexed:   true,
		objs:          []any{workerPod("pod-a", "pool"), resolvedPool("pool", "gvisor-release"), multiVersionConfig()},
		existing:      wantVersions(),
		want:          wantVersions(),
		wantDir:       true,
		wantUntouched: true,
	}, {
		// The Delete event removes the directory, and the index entry with it.
		name:        "pod being deleted",
		objs:        []any{deleting, resolvedPool("pool", "gvisor-release"), multiVersionConfig()},
		existing:    stale,
		indexed:     true,
		want:        stale,
		wantDir:     true,
		wantIndexed: true,
	}, {
		name:     "pod gone",
		objs:     []any{resolvedPool("pool", "gvisor-release"), multiVersionConfig()},
		existing: stale,
		indexed:  true,
	}, {
		name:    "pod gone, no directory",
		objs:    []any{resolvedPool("pool", "gvisor-release"), multiVersionConfig()},
		indexed: true,
	}, {
		// A sync that fails before the write leaves the index entry as it
		// left the file.
		name:        "unresolved pool keeps the existing file",
		objs:        []any{workerPod("pod-a", "pool"), multiVersionConfig()},
		existing:    stale,
		indexed:     true,
		want:        stale,
		wantDir:     true,
		wantRetries: 1,
		wantIndexed: true,
	}, {
		name:         "unresolved pool retries up to syncMaxRetries",
		objs:         []any{workerPod("pod-a", "pool"), multiVersionConfig()},
		priorRetries: syncMaxRetries - 1,
		wantRetries:  syncMaxRetries,
	}, {
		name:         "unresolved pool gives up after syncMaxRetries",
		objs:         []any{workerPod("pod-a", "pool"), multiVersionConfig()},
		priorRetries: syncMaxRetries,
		wantEvent:    "Warning SandboxRuntimeSyncFailed",
	}, {
		name:         "unresolved pool config gives up after syncMaxRetries",
		objs:         []any{workerPod("pod-a", "pool"), resolvedPool("pool", "")},
		priorRetries: syncMaxRetries,
		wantEvent:    "Warning SandboxRuntimeSyncFailed",
		wantRelated:  resolvedPool("pool", ""),
	}, {
		// A transient failure on the default version leaves the existing file
		// in place and requeues without the syncMaxRetries cap, since no
		// informer event enqueues the pod when an asset fetch recovers.
		name:     "transient failure on default version keeps existing file and requeues past syncMaxRetries",
		objs:     []any{workerPod("pod-a", "pool"), resolvedPool("pool", "gvisor-release"), multiVersionConfig()},
		existing: stale,
		assets: &fakeAssetFetcher{
			fn: func(context.Context, *sandboxAssetsRecord) (map[string]string, error) {
				return nil, errors.New("temporary download failure on default version")
			},
		},
		priorRetries:  syncMaxRetries,
		want:          stale,
		wantDir:       true,
		wantUntouched: true,
		wantRetries:   syncMaxRetries + 1,
		wantEvent:     "temporary download failure on default version",
		wantRelated:   multiVersionConfig(),
	}, {
		// A transient failure on a restorable version writes the default
		// runtime right away and requeues without the syncMaxRetries cap.
		name:        "incomplete restorable version writes partial file and requeues past syncMaxRetries",
		wantIndexed: true,
		objs:        []any{workerPod("pod-a", "pool"), resolvedPool("pool", "gvisor-release"), multiVersionConfig()},
		assets: &fakeAssetFetcher{
			fn: func(ctx context.Context, rec *sandboxAssetsRecord) (map[string]string, error) {
				if rec.Assets[gvisorAssetName].SHA256 != "sha-v2" {
					return nil, errors.New("temporary download failure on restorable version")
				}
				return newTestAssetFetcher().ensureSandboxAssets(ctx, rec, "")
			},
		},
		priorRetries: syncMaxRetries,
		want:         gvisorFile(wantRuntime("v2")),
		wantDir:      true,
		wantRetries:  syncMaxRetries + 1,
		wantEvent:    "temporary download failure on restorable version",
		wantRelated:  multiVersionConfig(),
	}, {
		name:      "pod of no pool is not retried",
		objs:      []any{workerPod("pod-a", ""), resolvedPool("pool", "gvisor-release"), multiVersionConfig()},
		wantEvent: "Warning SandboxRuntimeSyncFailed",
	}, {
		name:     "long sync error is truncated on a UTF-8 rune boundary to the Event note limit",
		objs:     []any{workerPod("pod-a", "pool"), resolvedPool("pool", "gvisor-release"), multiVersionConfig()},
		existing: stale,
		assets: &fakeAssetFetcher{
			fn: func(context.Context, *sandboxAssetsRecord) (map[string]string, error) {
				// Prefix "SandboxConfig \"gvisor-release\", version \"v2\": " is 46
				// bytes, so 2-byte "é" runes start at even offsets and the
				// 1021-byte cut point lands on a continuation byte.
				return nil, errors.New(strings.Repeat("é", 1000))
			},
		},
		want:          stale,
		wantDir:       true,
		wantUntouched: true,
		wantRetries:   1,
		wantEvent:     strings.Repeat("é", 487) + "...",
		wantRelated:   multiVersionConfig(),
	}}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := newTestSyncer(t, tt.objs...)
			recorder := &testEventRecorder{FakeRecorder: s.recorder.(*events.FakeRecorder)}
			s.recorder = recorder
			if tt.assets != nil {
				s.assets = tt.assets
			}
			if tt.indexed {
				s.index.register("pod-a")
			}
			limiter := workqueue.NewTypedItemExponentialFailureRateLimiter[string](time.Second, 5*time.Minute)
			for range tt.priorRetries {
				limiter.When("pod-a")
			}
			s.queue = workqueue.NewTypedRateLimitingQueue(limiter)
			dir := s.podDir("pod-a")
			if tt.existing != nil {
				if err := os.MkdirAll(dir, 0o700); err != nil {
					t.Fatal(err)
				}
				if _, err := sandboxruntimes.Write(s.runtimesFile("pod-a"), tt.existing); err != nil {
					t.Fatal(err)
				}
			}
			var fileBefore time.Time
			if _, err := os.Stat(dir); err == nil {
				file, err := os.Stat(s.runtimesFile("pod-a"))
				if err != nil {
					t.Fatal(err)
				}
				fileBefore = file.ModTime()
				// A rewrite must land on a later mtime to be told apart.
				time.Sleep(10 * time.Millisecond)
			}
			s.queue.Add("pod-a")
			uid, _ := s.queue.Get()

			s.process(ctx, uid)

			var gotEvent string
			select {
			case gotEvent = <-recorder.Events:
			default:
			}
			if tt.wantEvent == "" && gotEvent != "" {
				t.Errorf("unexpected event %q", gotEvent)
			}
			if tt.wantEvent != "" && !strings.Contains(gotEvent, tt.wantEvent) {
				t.Errorf("event = %q, want substring %q", gotEvent, tt.wantEvent)
			}
			if gotEvent != "" {
				note := strings.TrimPrefix(gotEvent, "Warning SandboxRuntimeSyncFailed ")
				if len(note) > maxEventNoteBytes || !utf8.ValidString(note) {
					t.Errorf("event note len = %d (max %d), valid UTF-8 = %v", len(note), maxEventNoteBytes, utf8.ValidString(note))
				}
			}
			if diff := cmp.Diff(tt.wantRelated, recorder.related); diff != "" {
				t.Errorf("event related mismatch (-want +got):\n%s", diff)
			}
			if recorder.related != nil {
				if _, err := reference.GetReference(newEventScheme(), recorder.related); err != nil {
					t.Errorf("reference.GetReference(%T) error = %v", recorder.related, err)
				}
			}
			select {
			case extra := <-recorder.Events:
				t.Errorf("unexpected second event %q", extra)
			default:
			}

			if _, err := os.Stat(dir); (err == nil) != tt.wantDir {
				t.Errorf("directory exists = %v (%v), want %v", err == nil, err, tt.wantDir)
			}
			got, err := sandboxruntimes.Read(s.runtimesFile("pod-a"))
			if err != nil && !errors.Is(err, os.ErrNotExist) {
				t.Fatal(err)
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("file mismatch (-want +got):\n%s", diff)
			}
			if tt.wantUntouched {
				if after, err := os.Stat(s.runtimesFile("pod-a")); err != nil || !after.ModTime().Equal(fileBefore) {
					t.Errorf("an equal file was rewritten (mtime %v -> %v, %v)", fileBefore, after.ModTime(), err)
				}
			}
			if got := s.queue.NumRequeues("pod-a"); got != tt.wantRetries {
				t.Errorf("NumRequeues = %d, want %d", got, tt.wantRetries)
			}
			if _, ok := s.index.worker("pod-a"); ok != tt.wantIndexed {
				t.Errorf("pod-a in the index = %v, want %v", ok, tt.wantIndexed)
			}
			requeued := make(chan struct{})
			go func() {
				defer close(requeued)
				if uid, shutdown := s.queue.Get(); !shutdown {
					s.queue.Done(uid)
				}
			}()
			select {
			case <-requeued:
				if tt.wantRetries == 0 {
					t.Error("item was requeued")
				}
			case <-time.After(500 * time.Millisecond):
			}
			s.queue.ShutDown()
			<-requeued
		})
	}
}

func TestWorkerSandboxSyncerExistingDirs(t *testing.T) {
	const (
		oldDir   = "old dir"
		youngDir = "young dir"
		file     = "file"
	)
	tests := []struct {
		name    string
		entries map[string]string // name -> oldDir, youngDir or file
		// want is enqueued right away, wantLater once minAge has passed.
		want      []string
		wantLater []string
	}{{
		name:    "worker directories",
		entries: map[string]string{"pod-a": oldDir, "pod-b": oldDir},
		want:    []string{"pod-a", "pod-b"},
	}, {
		// Its worker may have made it before the pod reached the cache.
		name:      "a young directory waits for minAge",
		entries:   map[string]string{"pod-a": oldDir, "pod-b": youngDir},
		want:      []string{"pod-a"},
		wantLater: []string{"pod-b"},
	}, {
		name:    "names that are no pod UID and files are skipped",
		entries: map[string]string{"pod-a": oldDir, "Not_A_UID": oldDir, "stray": file},
		want:    []string{"pod-a"},
	}, {
		name: "no directory yet",
	}}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// On the bubble's clock the sleep fires the delayed enqueue at
			// once. Directory ages are stamped from that clock too.
			synctest.Test(t, func(t *testing.T) {
				s := newTestSyncer(t)
				if tt.entries == nil {
					s.workersDir = filepath.Join(s.workersDir, "missing")
				}
				now := time.Now()
				for name, kind := range tt.entries {
					path := filepath.Join(s.workersDir, name)
					var err error
					switch kind {
					case file:
						err = os.WriteFile(path, nil, 0o600)
					case youngDir:
						if err = os.Mkdir(path, 0o700); err == nil {
							err = os.Chtimes(path, now, now)
						}
					case oldDir:
						if err = os.Mkdir(path, 0o700); err == nil {
							old := now.Add(-2 * s.minAge)
							err = os.Chtimes(path, old, old)
						}
					}
					if err != nil {
						t.Fatal(err)
					}
				}
				s.enqueueExistingDirs(context.Background())
				synctest.Wait()
				if diff := cmp.Diff(tt.want, drain(s)); diff != "" {
					t.Errorf("enqueued UIDs mismatch (-want +got):\n%s", diff)
				}
				time.Sleep(s.minAge)
				synctest.Wait()
				if diff := cmp.Diff(tt.wantLater, drain(s)); diff != "" {
					t.Errorf("UIDs enqueued after minAge mismatch (-want +got):\n%s", diff)
				}
			})
		})
	}
}

// waitFor fails t unless cond holds within 10 seconds.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// exists reports whether path exists.
func exists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

// mkOldDir creates a worker directory old enough for the syncer to judge.
func mkOldDir(t *testing.T, path string) {
	t.Helper()
	if err := os.Mkdir(path, 0o700); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-2 * orphanMinAge)
	if err := os.Chtimes(path, old, old); err != nil {
		t.Fatal(err)
	}
}

// TestWorkerSandboxSyncerRun verifies that run drains the queue only once
// every cache has synced: before the pod cache syncs every pod looks gone, and
// before the WorkerPool cache syncs no pod resolves. It also verifies that run
// stops when ctx ends.
func TestWorkerSandboxSyncerRun(t *testing.T) {
	tests := []struct {
		name        string
		podsSynced  bool
		poolsSynced bool
		// wantOrphan is whether the directory of a pod that is gone remains.
		wantOrphan bool
		// wantFile is whether the directory of a live pod gets its file.
		wantFile bool
	}{{
		name:       "no cache synced",
		wantOrphan: true,
	}, {
		name:       "only the pod cache synced",
		podsSynced: true,
		wantOrphan: true,
	}, {
		name:        "every cache synced",
		podsSynced:  true,
		poolsSynced: true,
		wantFile:    true,
	}}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := newTestSyncer(t, workerPod("pod-live", "pool"), resolvedPool("pool", "gvisor-release"), multiVersionConfig())
			mkOldDir(t, s.podDir("pod-live"))
			mkOldDir(t, s.podDir("pod-gone"))
			// A pod Add event queued before the caches sync.
			s.queue.Add("pod-live")
			matches := func() bool {
				return exists(s.podDir("pod-gone")) == tt.wantOrphan && exists(s.runtimesFile("pod-live")) == tt.wantFile
			}

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			stopped := make(chan struct{})
			go func() {
				defer close(stopped)
				s.run(ctx, func() bool { return tt.podsSynced }, func() bool { return tt.poolsSynced })
			}()
			if tt.podsSynced && tt.poolsSynced {
				waitFor(t, "the directories to be synced", matches)
			} else {
				// cache.WaitForCacheSync polls every 100ms.
				time.Sleep(300 * time.Millisecond)
				if !matches() {
					t.Errorf("before every cache synced: pod-gone directory exists = %v, pod-live file exists = %v; want %v, %v",
						exists(s.podDir("pod-gone")), exists(s.runtimesFile("pod-live")), tt.wantOrphan, tt.wantFile)
				}
			}

			cancel()
			select {
			case <-stopped:
			case <-time.After(10 * time.Second):
				t.Fatal("run did not stop when ctx ended")
			}
		})
	}
}

// TestStartWorkerSandboxSyncer runs the syncer against fake API servers
// through the informer wiring main uses: the pod UID index, the event
// handlers and the cache sync checks.
func TestStartWorkerSandboxSyncer(t *testing.T) {
	tests := []struct {
		name string
		// pods exist before the informers start.
		pods []*corev1.Pod
		// orphans are directories left by pods that are gone.
		orphans []string
		// change runs once the files of pods are written.
		change     func(ctx context.Context, kube *kubefake.Clientset) error
		wantFiles  []string
		wantNoDirs []string
	}{{
		name:      "writes the file of a pod already on the node",
		pods:      []*corev1.Pod{workerPod("pod-a", "pool")},
		wantFiles: []string{"pod-a"},
	}, {
		name: "writes the file of a pod bound later",
		change: func(ctx context.Context, kube *kubefake.Clientset) error {
			_, err := kube.CoreV1().Pods("workers").Create(ctx, workerPod("pod-b", "pool"), metav1.CreateOptions{})
			return err
		},
		wantFiles: []string{"pod-b"},
	}, {
		name: "removes the directory of a deleted pod",
		pods: []*corev1.Pod{workerPod("pod-a", "pool")},
		change: func(ctx context.Context, kube *kubefake.Clientset) error {
			return kube.CoreV1().Pods("workers").Delete(ctx, "worker-pod-a", metav1.DeleteOptions{})
		},
		wantNoDirs: []string{"pod-a"},
	}, {
		name:       "removes a directory left by a pod that went away while atelet was down",
		pods:       []*corev1.Pod{workerPod("pod-a", "pool")},
		orphans:    []string{"pod-gone"},
		wantFiles:  []string{"pod-a"},
		wantNoDirs: []string{"pod-gone"},
	}}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			for _, uid := range tt.orphans {
				mkOldDir(t, filepath.Join(dir, uid))
			}
			var podObjs []k8sruntime.Object
			for _, pod := range tt.pods {
				podObjs = append(podObjs, pod)
			}
			kube := kubefake.NewClientset(podObjs...)
			ate := atefake.NewSimpleClientset(resolvedPool("pool", "gvisor-release"), multiVersionConfig())
			podFactory := kubeinformers.NewSharedInformerFactory(kube, 0)
			ateFactory := externalversions.NewSharedInformerFactory(ate, 0)
			ctx, cancel := context.WithCancel(context.Background())
			t.Cleanup(func() {
				cancel()
				podFactory.Shutdown()
				ateFactory.Shutdown()
			})

			useTempAssetScratch(t)
			s, err := startWorkerSandboxSyncer(ctx,
				podFactory.Core().V1().Pods(),
				ateFactory.Ate().V1().WorkerPools(),
				ateFactory.Ate().V1().SandboxConfigs(),
				newScriptAssetFetcher(t),
				dir, newRuntimeIndex(), &events.FakeRecorder{})
			if err != nil {
				t.Fatalf("startWorkerSandboxSyncer() error = %v", err)
			}
			ateFactory.Start(ctx.Done())
			podFactory.Start(ctx.Done())

			for _, pod := range tt.pods {
				waitFor(t, "the file of "+string(pod.UID), func() bool { return exists(s.runtimesFile(string(pod.UID))) })
			}
			if tt.change != nil {
				if err := tt.change(ctx, kube); err != nil {
					t.Fatal(err)
				}
			}
			for _, uid := range tt.wantFiles {
				waitFor(t, "the file of "+uid, func() bool { return exists(s.runtimesFile(uid)) })
			}
			for _, uid := range tt.wantNoDirs {
				waitFor(t, "the directory of "+uid+" to be removed", func() bool { return !exists(s.podDir(uid)) })
			}
		})
	}
}

// TestWorkerSandboxSyncerRunIndexesExistingPods pins what run does with the
// pods already on the node: each is processed once the caches synced, so a
// pod that resolves is indexed, and one whose pool does not exist is not
// and is retried in the background without holding anything else.
func TestWorkerSandboxSyncerRunIndexesExistingPods(t *testing.T) {
	s := newTestSyncer(t, workerPod("pod-live", "pool"), workerPod("pod-orphan", "missing-pool"), resolvedPool("pool", "gvisor-release"), multiVersionConfig())
	// The initial list replays each pod as an Add before the caches sync.
	s.queue.Add("pod-live")
	s.queue.Add("pod-orphan")
	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		s.run(ctx, func() bool { return true })
	}()
	t.Cleanup(func() {
		cancel()
		<-stopped
	})

	waitFor(t, "pod-live to be indexed", func() bool { _, ok := s.index.worker("pod-live"); return ok })
	wr, _ := s.index.worker("pod-live")
	cr, ok := wr.class(atev1.SandboxClassGvisor)
	if !ok || cr.config != "gvisor-release" || cr.defaultHash == "" {
		t.Errorf("index.worker(pod-live).class(gvisor) = %+v, %v; want gvisor-release with a default runtime", cr, ok)
	}
	if _, ok := s.index.lookup(cr.defaultHash); !ok {
		t.Error("pod-live's default runtime is not resolvable")
	}
	waitFor(t, "pod-orphan to be retried", func() bool { return s.queue.NumRequeues("pod-orphan") > 0 })
	if _, ok := s.index.worker("pod-orphan"); ok {
		t.Error("a pod whose pool does not exist was indexed")
	}
}

func newGate(t *testing.T) (<-chan struct{}, func()) {
	t.Helper()
	ch := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(ch) })
	t.Cleanup(unblock)
	return ch, unblock
}

func startSyncerForTest(t *testing.T, s *workerSandboxSyncer) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		s.run(ctx, func() bool { return true })
	}()
	t.Cleanup(func() {
		cancel()
		<-stopped
	})
}

func assertNoEvent(t *testing.T, recorder *events.FakeRecorder) {
	t.Helper()
	select {
	case ev := <-recorder.Events:
		t.Errorf("unexpected event %q", ev)
	default:
	}
}

func assertRuntimesFile(t *testing.T, s *workerSandboxSyncer, uid string, want *sandboxruntimes.File) {
	t.Helper()
	got, err := sandboxruntimes.Read(s.runtimesFile(uid))
	if err != nil {
		t.Fatalf("sandboxruntimes.Read(%s) error = %v", uid, err)
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("sandbox-runtimes.json for %s mismatch (-want +got):\n%s", uid, diff)
	}
}

func gvisorAttrsFor(assets map[string]string) sandboxruntimes.Attributes {
	rec := &sandboxAssetsRecord{Assets: make(map[string]assetEntry, len(assets))}
	for name, sha := range assets {
		rec.Assets[name] = assetEntry{SHA256: sha}
	}
	return sandboxruntimes.Attributes{
		hardware.AttrArchitecture:      runtime.GOARCH,
		hardware.AttrCPUFeatures:       testCPUFeaturesMask,
		hardware.AttrSandboxBundleHash: bundleHash(rec),
	}
}

func microVMConfig(name, url, sha string) *atev1.SandboxConfig {
	return &atev1.SandboxConfig{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: atev1.SandboxConfigSpec{
			SandboxClass:   atev1.SandboxClassMicroVM,
			DefaultVersion: "v1",
			Versions: []atev1.SandboxVersionConfig{{
				Name: "v1",
				Assets: map[string]map[string]atev1.AssetFile{
					runtime.GOARCH: {
						"kernel": {URL: url, SHA256: sha},
					},
				},
			}},
		},
	}
}

// TestWorkerSandboxSyncerDoesNotStarveOnSlowFetches verifies that more than
// two pods blocked on slow downloads do not starve cached gVisor pods, cached
// microVM pods, or deleted-pod directory removals.
func TestWorkerSandboxSyncerDoesNotStarveOnSlowFetches(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		slowCfg := gvisorConfig("gvisor-slow", "gs://bucket/slow", "sha-slow")
		fastGVisor := gvisorConfig("gvisor-fast", "gs://bucket/fast", "sha-fast")
		fastMicroVM := microVMConfig("microvm-fast", "gs://bucket/kernel", "sha-kernel")
		s := newTestSyncer(t,
			workerPod("pod-slow-1", "pool-slow"),
			workerPod("pod-slow-2", "pool-slow"),
			workerPod("pod-slow-3", "pool-slow"),
			workerPod("pod-fast-gvisor", "pool-fast-gvisor"),
			workerPod("pod-fast-microvm", "pool-fast-microvm"),
			resolvedPool("pool-slow", slowCfg.Name),
			resolvedPool("pool-fast-gvisor", fastGVisor.Name),
			resolvedPoolOf(atev1.SandboxClassMicroVM, "pool-fast-microvm", fastMicroVM.Name),
			slowCfg, fastGVisor, fastMicroVM,
		)
		deletedDir := s.podDir("pod-deleted")
		if err := os.MkdirAll(deletedDir, 0o700); err != nil {
			t.Fatal(err)
		}

		releaseSlow, unblockSlow := newGate(t)
		baseFetcher := newTestAssetFetcher()
		s.assets = &fakeAssetFetcher{
			fn: func(ctx context.Context, rec *sandboxAssetsRecord) (map[string]string, error) {
				if rec.Assets[gvisorAssetName].SHA256 == "sha-slow" {
					select {
					case <-releaseSlow:
					case <-ctx.Done():
						return nil, ctx.Err()
					}
				}
				return baseFetcher.ensureSandboxAssets(ctx, rec, "")
			},
		}
		startSyncerForTest(t, s)

		for _, uid := range []string{"pod-slow-1", "pod-slow-2", "pod-slow-3", "pod-fast-gvisor", "pod-fast-microvm", "pod-deleted"} {
			s.queue.Add(uid)
		}
		synctest.Wait()

		if !exists(s.runtimesFile("pod-fast-gvisor")) {
			t.Error("cached gVisor pod was starved while slow pods downloaded")
		}
		if !exists(s.runtimesFile("pod-fast-microvm")) {
			t.Error("cached microVM pod was starved while slow pods downloaded")
		}
		if exists(deletedDir) {
			t.Error("deleted pod directory removal was starved while slow pods downloaded")
		}
		for _, uid := range []string{"pod-slow-1", "pod-slow-2", "pod-slow-3"} {
			if exists(s.runtimesFile(uid)) {
				t.Errorf("%s wrote its file before its slow download finished", uid)
			}
		}

		unblockSlow()
		synctest.Wait()

		for _, uid := range []string{"pod-slow-1", "pod-slow-2", "pod-slow-3"} {
			if !exists(s.runtimesFile(uid)) {
				t.Errorf("%s did not write its file after slow download finished", uid)
			}
		}
	})
}

// TestWorkerSandboxSyncerCancelsInFlightSync checks per-pod sync cancellation
// on pod delete, termination, and SandboxConfig updates.
func TestWorkerSandboxSyncerCancelsInFlightSync(t *testing.T) {
	for _, tc := range []struct {
		name        string
		wantRemoved bool
		trigger     func(t *testing.T, s *workerSandboxSyncer, pod *corev1.Pod)
	}{
		{
			name:        "pod deleted",
			wantRemoved: true,
			trigger: func(t *testing.T, s *workerSandboxSyncer, pod *corev1.Pod) {
				if err := s.pods.Delete(pod); err != nil {
					t.Fatal(err)
				}
				s.podHandler().OnDelete(pod)
			},
		},
		{
			name: "pod terminating",
			trigger: func(t *testing.T, s *workerSandboxSyncer, pod *corev1.Pod) {
				now := metav1.Now()
				terminating := pod.DeepCopy()
				terminating.DeletionTimestamp = &now
				if err := s.pods.Update(terminating); err != nil {
					t.Fatal(err)
				}
				s.podHandler().OnUpdate(pod, terminating)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				pod := workerPod("pod-a", "pool")
				cfg := gvisorConfig("gvisor-slow", "gs://bucket/slow", "sha-slow")
				s := newTestSyncer(t, pod, resolvedPool("pool", cfg.Name), cfg)
				recorder := s.recorder.(*events.FakeRecorder)
				if err := os.MkdirAll(s.podDir("pod-a"), 0o700); err != nil {
					t.Fatal(err)
				}

				fetchStarted := make(chan struct{})
				fetchCanceled := make(chan struct{})
				s.assets = &fakeAssetFetcher{
					fn: func(ctx context.Context, _ *sandboxAssetsRecord) (map[string]string, error) {
						close(fetchStarted)
						<-ctx.Done()
						close(fetchCanceled)
						return nil, ctx.Err()
					},
				}
				startSyncerForTest(t, s)

				s.queue.Add("pod-a")
				<-fetchStarted

				tc.trigger(t, s, pod)
				synctest.Wait()

				select {
				case <-fetchCanceled:
				default:
					t.Fatalf("in-flight fetch was not canceled on %s", tc.name)
				}
				if got := !exists(s.podDir("pod-a")); got != tc.wantRemoved {
					t.Errorf("pod directory removed = %v, want %v", got, tc.wantRemoved)
				}
				if got := s.queue.NumRequeues("pod-a"); got != 0 {
					t.Errorf("NumRequeues(pod-a) = %d, want 0", got)
				}
				assertNoEvent(t, recorder)
			})
		})
	}

	t.Run("sandbox config updated", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			jitter time.Duration
		}{
			{name: "no jitter", jitter: 0},
			{name: "with jitter", jitter: syncMaxJitter},
		} {
			t.Run(tc.name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					pod := workerPod("pod-a", "pool")
					oldCfg := gvisorConfig("gvisor-release", "gs://bucket/slow", "sha-slow")
					oldCfg.Generation = 1
					s, configs := newTestSyncerWithConfigs(t, pod, resolvedPool("pool", oldCfg.Name), oldCfg)
					s.maxJitter = tc.jitter
					recorder := s.recorder.(*events.FakeRecorder)

					slowStarted := make(chan struct{})
					slowCanceled := make(chan struct{})
					s.assets = &fakeAssetFetcher{
						fn: func(ctx context.Context, rec *sandboxAssetsRecord) (map[string]string, error) {
							sha := rec.Assets[gvisorAssetName].SHA256
							if sha == "sha-slow" {
								close(slowStarted)
								<-ctx.Done()
								close(slowCanceled)
								return nil, ctx.Err()
							}
							return map[string]string{gvisorAssetName: "/cache/" + sha + "/runsc"}, nil
						},
					}
					startSyncerForTest(t, s)

					s.queue.Add("pod-a")
					<-slowStarted

					newCfg := gvisorConfig("gvisor-release", "gs://bucket/fast", "sha-fast")
					newCfg.Generation = 2
					if err := configs.Update(newCfg); err != nil {
						t.Fatal(err)
					}
					s.sandboxConfigHandler().OnUpdate(oldCfg, newCfg)
					synctest.Wait()

					select {
					case <-slowCanceled:
					default:
						t.Fatal("in-flight fetch on old config was not canceled on SandboxConfig update")
					}
					if tc.jitter > 0 {
						time.Sleep(tc.jitter)
						synctest.Wait()
					}
					assertRuntimesFile(t, s, "pod-a", gvisorFile(gvisorAttrsFor(map[string]string{gvisorAssetName: "sha-fast"})))
					if got := s.queue.NumRequeues("pod-a"); got != 0 {
						t.Errorf("NumRequeues(pod-a) = %d, want 0", got)
					}
					assertNoEvent(t, recorder)
				})
			})
		}
	})

	t.Run("sandbox config update resets stale backoff with jitter", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			pod := workerPod("pod-a", "pool")
			oldCfg := gvisorConfig("gvisor-release", "gs://bucket/bad", "sha-bad")
			oldCfg.Generation = 1
			s, configs := newTestSyncerWithConfigs(t, pod, resolvedPool("pool", oldCfg.Name), oldCfg)
			s.maxJitter = syncMaxJitter

			var newAttempts atomic.Int32
			firstNewFailed := make(chan struct{})
			s.assets = &fakeAssetFetcher{
				fn: func(_ context.Context, rec *sandboxAssetsRecord) (map[string]string, error) {
					sha := rec.Assets[gvisorAssetName].SHA256
					if sha == "sha-bad" {
						return nil, errors.New("broken old URL")
					}
					if newAttempts.Add(1) == 1 {
						close(firstNewFailed)
						return nil, errors.New("transient new error")
					}
					return map[string]string{gvisorAssetName: "/cache/" + sha + "/runsc"}, nil
				},
			}
			startSyncerForTest(t, s)

			// Drive oldCfg past syncMaxJitter (1+2+4+8+16 = 31s -> 6th failure queues 32s backoff).
			s.queue.Add("pod-a")
			synctest.Wait()
			for _, d := range []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second} {
				time.Sleep(d)
				synctest.Wait()
			}
			if got := s.queue.NumRequeues("pod-a"); got < 6 {
				t.Fatalf("NumRequeues(pod-a) before config update = %d, want >= 6", got)
			}

			// Update SandboxConfig: stale 32s backoff must be forgotten and
			// the new config must sync inside the jitter window with retry count 1.
			newCfg := gvisorConfig("gvisor-release", "gs://bucket/good", "sha-good")
			newCfg.Generation = 2
			if err := configs.Update(newCfg); err != nil {
				t.Fatal(err)
			}
			updateTime := time.Now()
			s.sandboxConfigHandler().OnUpdate(oldCfg, newCfg)
			<-firstNewFailed
			synctest.Wait()

			if elapsed := time.Since(updateTime); elapsed >= s.maxJitter {
				t.Errorf("new config ran after %v, want < %v", elapsed, s.maxJitter)
			}
			if got := s.queue.NumRequeues("pod-a"); got != 1 {
				t.Errorf("NumRequeues(pod-a) after first new-config failure = %d, want 1", got)
			}
			// The retry fires after the initial 1s backoff.
			time.Sleep(time.Second)
			synctest.Wait()
			if !exists(s.runtimesFile("pod-a")) {
				t.Error("pod-a did not recover after initial 1s retry on updated config")
			}
		})
	})

	t.Run("enqueuePool on idle pod does not cancel newly dispatched sync", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			pod := workerPod("pod-a", "pool")
			pool := resolvedPool("pool", "gvisor-release")
			cfg := gvisorConfig("gvisor-release", "gs://bucket/v1", "sha-v1")
			s := newTestSyncer(t, pod, pool, cfg)
			recorder := s.recorder.(*events.FakeRecorder)

			releaseFetch, unblockFetch := newGate(t)
			fetchStarted, markStarted := newGate(t)
			// Wait for the newly dispatched sync to enter ensureSandboxAssets
			// before Add returns, so a reversed Add-before-cancelPod order
			// cancels it deterministically.
			s.queue = &addHookQueue{
				TypedRateLimitingInterface: s.queue,
				onAdd:                      func(string) { <-fetchStarted },
			}
			var canceled atomic.Bool
			baseFetcher := newTestAssetFetcher()
			s.assets = &fakeAssetFetcher{
				fn: func(ctx context.Context, rec *sandboxAssetsRecord) (map[string]string, error) {
					markStarted()
					select {
					case <-releaseFetch:
					case <-ctx.Done():
						canceled.Store(true)
						return nil, ctx.Err()
					}
					return baseFetcher.ensureSandboxAssets(ctx, rec, "")
				},
			}
			startSyncerForTest(t, s)

			// WorkerPool Add calls enqueuePool(pool, 0) while pod-a is idle.
			s.workerPoolHandler().OnAdd(pool, false)
			synctest.Wait()
			if canceled.Load() {
				t.Fatal("enqueuePool canceled the sync it just dispatched for an idle pod")
			}

			unblockFetch()
			synctest.Wait()
			assertRuntimesFile(t, s, "pod-a", gvisorFile(wantRuntime("v1")))
			assertNoEvent(t, recorder)
		})
	})

	t.Run("cancel during restorable version preserves existing file", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			pod := workerPod("pod-a", "pool")
			cfg := multiVersionConfig()
			s := newTestSyncer(t, pod, resolvedPool("pool", cfg.Name), cfg)
			recorder := s.recorder.(*events.FakeRecorder)
			if err := os.MkdirAll(s.podDir("pod-a"), 0o700); err != nil {
				t.Fatal(err)
			}
			if _, err := sandboxruntimes.Write(s.runtimesFile("pod-a"), wantVersions()); err != nil {
				t.Fatal(err)
			}

			v1Blocked := make(chan struct{})
			s.assets = &fakeAssetFetcher{
				fn: func(ctx context.Context, rec *sandboxAssetsRecord) (map[string]string, error) {
					sha := rec.Assets[gvisorAssetName].SHA256
					if sha == "sha-v1" {
						close(v1Blocked)
						<-ctx.Done()
						return nil, ctx.Err()
					}
					return map[string]string{gvisorAssetName: "/cache/" + sha + "/runsc"}, nil
				},
			}
			startSyncerForTest(t, s)

			s.queue.Add("pod-a")
			<-v1Blocked

			// Cancel via per-pod terminating update (syncer stays running).
			now := metav1.Now()
			terminating := pod.DeepCopy()
			terminating.DeletionTimestamp = &now
			if err := s.pods.Update(terminating); err != nil {
				t.Fatal(err)
			}
			s.podHandler().OnUpdate(pod, terminating)
			synctest.Wait()

			assertRuntimesFile(t, s, "pod-a", wantVersions())
			if got := s.queue.NumRequeues("pod-a"); got != 0 {
				t.Errorf("NumRequeues(pod-a) = %d, want 0", got)
			}
			assertNoEvent(t, recorder)
		})
	})
}

// TestWorkerSandboxSyncerDeduplicatesGVisorProbe checks singleflight probing
// of gVisor runsc digests, extra-asset isolation, and shutdown scratch cleanup.
func TestWorkerSandboxSyncerDeduplicatesGVisorProbe(t *testing.T) {
	t.Run("shared digest survives leader deletion", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			pod1 := workerPod("pod-probe-1", "pool-gvisor")
			pod2 := workerPod("pod-probe-2", "pool-gvisor")
			gvCfg := gvisorConfig("gvisor-release", "gs://bucket/v1", "sha-v1")
			mvCfg := microVMConfig("microvm-release", "gs://bucket/kernel", "sha-k")
			s := newTestSyncer(t,
				pod1, pod2,
				workerPod("pod-other", "pool-microvm"),
				resolvedPool("pool-gvisor", gvCfg.Name),
				resolvedPoolOf(atev1.SandboxClassMicroVM, "pool-microvm", mvCfg.Name),
				gvCfg, mvCfg,
			)
			recorder := s.recorder.(*events.FakeRecorder)
			deletedDir := s.podDir("pod-deleted")
			if err := os.MkdirAll(deletedDir, 0o700); err != nil {
				t.Fatal(err)
			}

			var probeCalls atomic.Int32
			probeEntered := make(chan struct{})
			releaseProbe, unblockProbe := newGate(t)
			var probedScratchDir atomic.Value
			s.runCPUFeatures = func(ctx context.Context, _ string) (string, error) {
				if probeCalls.Add(1) == 1 {
					if entries, err := os.ReadDir(s.scratchDir); err == nil && len(entries) > 0 {
						probedScratchDir.Store(filepath.Join(s.scratchDir, entries[0].Name()))
					}
					close(probeEntered)
				}
				select {
				case <-releaseProbe:
				case <-ctx.Done():
					return "", ctx.Err()
				}
				return testCPUFeaturesMask, nil
			}
			startSyncerForTest(t, s)

			s.queue.Add("pod-probe-1")
			<-probeEntered
			s.queue.Add("pod-probe-2")
			s.queue.Add("pod-other")
			s.queue.Add("pod-deleted")
			synctest.Wait()

			if got := probeCalls.Load(); got != 1 {
				t.Errorf("runCPUFeatures calls while probe in flight = %d, want 1", got)
			}
			if !exists(s.runtimesFile("pod-other")) {
				t.Error("microVM pod was starved while gVisor probe ran")
			}
			if exists(deletedDir) {
				t.Error("deleted pod directory removal was starved while gVisor probe ran")
			}

			// Delete the leader pod mid-probe: its directory must be removed
			// right away while the shared probe keeps its scratch directory
			// alive for pod-probe-2.
			if err := s.pods.Delete(pod1); err != nil {
				t.Fatal(err)
			}
			s.podHandler().OnDelete(pod1)
			synctest.Wait()

			if exists(s.podDir("pod-probe-1")) {
				t.Error("leader pod directory was not removed while shared probe ran")
			}
			scratchPath, _ := probedScratchDir.Load().(string)
			if scratchPath == "" || !exists(scratchPath) {
				t.Errorf("shared probe scratch dir %q disappeared when leader pod was deleted", scratchPath)
			}

			unblockProbe()
			synctest.Wait()

			if got := probeCalls.Load(); got != 1 {
				t.Errorf("total runCPUFeatures calls = %d, want 1", got)
			}
			assertRuntimesFile(t, s, "pod-probe-2", gvisorFile(wantRuntime("v1")))
			if left, err := os.ReadDir(s.scratchDir); err != nil || len(left) != 0 {
				t.Errorf("scratchDir entries after probe = %v, %v; want empty", left, err)
			}
			assertNoEvent(t, recorder)
		})
	})

	t.Run("restorable bundle with extra asset verified post-probe and isolated from peers", func(t *testing.T) {
		v0Attr := gvisorAttrsFor(map[string]string{gvisorAssetName: "sha-v0"})
		v3Attr := gvisorAttrsFor(map[string]string{gvisorAssetName: "sha-v1", "extra": "sha-extra"})
		for _, tc := range []struct {
			name      string
			extraErr  error
			leadExtra bool
			wantV3    *sandboxruntimes.File
		}{
			{
				name:   "single-asset leads, restorable extra asset verified after probe",
				wantV3: gvisorFile(v0Attr, v3Attr),
			},
			{
				name:      "multi-asset leads with failing extra asset, single-asset peer unaffected",
				extraErr:  errors.New("extra asset unreachable"),
				leadExtra: true,
				wantV3:    gvisorFile(v0Attr),
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					cfgV1 := gvisorConfig("gvisor-v1", "gs://bucket/v1", "sha-v1")
					cfgV3 := gvisorConfig("gvisor-v3", "gs://bucket/v0", "sha-v0")
					cfgV3.Spec.DefaultVersion = "v0"
					cfgV3.Spec.Versions[0].Name = "v0"
					cfgV3.Spec.Versions = append(cfgV3.Spec.Versions, atev1.SandboxVersionConfig{
						Name: "v3",
						Assets: map[string]map[string]atev1.AssetFile{
							runtime.GOARCH: {
								gvisorAssetName: {URL: "gs://bucket/v1", SHA256: "sha-v1"},
								"extra":         {URL: "gs://bucket/extra", SHA256: "sha-extra"},
							},
						},
					})
					s := newTestSyncer(t,
						workerPod("pod-v1", "pool-v1"),
						workerPod("pod-v3", "pool-v3"),
						resolvedPool("pool-v1", cfgV1.Name),
						resolvedPool("pool-v3", cfgV3.Name),
						cfgV1, cfgV3,
					)

					var extraStaged atomic.Int32
					baseFetcher := newTestAssetFetcher()
					s.assets = &fakeAssetFetcher{
						fn: func(ctx context.Context, rec *sandboxAssetsRecord) (map[string]string, error) {
							if _, ok := rec.Assets["extra"]; ok {
								extraStaged.Add(1)
								if tc.extraErr != nil {
									return nil, tc.extraErr
								}
							}
							return baseFetcher.ensureSandboxAssets(ctx, rec, "")
						},
					}

					var v1ProbeCalls atomic.Int32
					probeEntered := make(chan struct{})
					releaseProbe, unblockProbe := newGate(t)
					s.runCPUFeatures = func(ctx context.Context, runscPath string) (string, error) {
						if strings.Contains(runscPath, "sha-v1") {
							if v1ProbeCalls.Add(1) == 1 {
								close(probeEntered)
							}
							select {
							case <-releaseProbe:
							case <-ctx.Done():
								return "", ctx.Err()
							}
						}
						return testCPUFeaturesMask, nil
					}
					startSyncerForTest(t, s)

					first, second := "pod-v1", "pod-v3"
					if tc.leadExtra {
						first, second = "pod-v3", "pod-v1"
					}
					s.queue.Add(first)
					<-probeEntered
					s.queue.Add(second)
					synctest.Wait()

					unblockProbe()
					synctest.Wait()

					if got := v1ProbeCalls.Load(); got != 1 {
						t.Errorf("runCPUFeatures calls for sha-v1 = %d, want 1", got)
					}
					if got := extraStaged.Load(); got == 0 {
						t.Error("restorable bundle extra asset was never staged post-probe")
					}
					assertRuntimesFile(t, s, "pod-v1", gvisorFile(wantRuntime("v1")))
					assertRuntimesFile(t, s, "pod-v3", tc.wantV3)
				})
			})
		}
	})

	t.Run("shutdown waits for detached probe scratch cleanup", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			pod := workerPod("pod-a", "pool")
			cfg := gvisorConfig("gvisor-release", "gs://bucket/v1", "sha-v1")
			s := newTestSyncer(t, pod, resolvedPool("pool", cfg.Name), cfg)

			probeEntered := make(chan struct{})
			probeCtxCanceled := make(chan struct{})
			releaseProbe, unblockProbe := newGate(t)
			s.runCPUFeatures = func(ctx context.Context, _ string) (string, error) {
				close(probeEntered)
				<-ctx.Done()
				close(probeCtxCanceled)
				<-releaseProbe
				return "", ctx.Err()
			}
			ctx, cancel := context.WithCancel(context.Background())
			stopped := make(chan struct{})
			go func() {
				defer close(stopped)
				s.run(ctx, func() bool { return true })
			}()
			t.Cleanup(func() {
				cancel()
				unblockProbe()
				<-stopped
			})

			s.queue.Add("pod-a")
			<-probeEntered

			// Delete pod-a so the probe is detached from any pod goroutine.
			if err := s.pods.Delete(pod); err != nil {
				t.Fatal(err)
			}
			s.podHandler().OnDelete(pod)
			synctest.Wait()

			// Cancel run's ctx: the detached probe's stopCtx cancels, and run
			// must wait for the probe to exit and remove its scratch dir.
			cancel()
			<-probeCtxCanceled
			synctest.Wait()

			select {
			case <-stopped:
				t.Fatal("run returned before detached probe finished cleaning up scratch")
			default:
			}

			unblockProbe()
			<-stopped

			if left, err := os.ReadDir(s.scratchDir); err != nil || len(left) != 0 {
				t.Errorf("scratchDir entries after shutdown = %v, %v; want empty", left, err)
			}
		})
	})
}

type addHookQueue struct {
	workqueue.TypedRateLimitingInterface[string]
	onAdd func(string)
}

func (q *addHookQueue) Add(item string) {
	q.TypedRateLimitingInterface.Add(item)
	if q.onAdd != nil {
		q.onAdd(item)
	}
}

type gatedBucketStorage struct {
	*bucketStorage
	blockedKey string
	started    chan struct{}
	startOnce  sync.Once
	release    <-chan struct{}
	attempts   atomic.Int64
}

func (g *gatedBucketStorage) GetObject(ctx context.Context, bucket, object string) (io.ReadCloser, error) {
	g.attempts.Add(1)
	if bucket+"/"+object == g.blockedKey {
		g.startOnce.Do(func() { close(g.started) })
		select {
		case <-g.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return g.bucketStorage.GetObject(ctx, bucket, object)
}

// TestWorkerSandboxSyncerRealFileCacheDeduplicatesAndUnblocksDelete runs the
// syncer against a real filecache.Store for microVM and gVisor. Two pods
// sharing a slow asset trigger one download, another pod proceeds, and
// deleting one waiting pod removes its directory while the surviving pod
// finishes.
func TestWorkerSandboxSyncerRealFileCacheDeduplicatesAndUnblocksDelete(t *testing.T) {
	for _, tc := range []struct {
		class     atev1.SandboxClass
		assetName string
		urlSuffix string
		slowBytes []byte
		fastBytes []byte
	}{
		{
			class:     atev1.SandboxClassMicroVM,
			assetName: "kernel",
			slowBytes: []byte("slow kernel bytes"),
			fastBytes: []byte("fast kernel bytes"),
		},
		{
			class:     atev1.SandboxClassGvisor,
			assetName: gvisorAssetName,
			urlSuffix: ".tar",
			slowBytes: gvisorReleaseTarballWith(t, "runsc slow"),
			fastBytes: gvisorReleaseTarballWith(t, "runsc fast"),
		},
	} {
		t.Run(string(tc.class), func(t *testing.T) {
			root := t.TempDir()
			synctest.Test(t, func(t *testing.T) {
				slowSHA := fmt.Sprintf("%x", sha256.Sum256(tc.slowBytes))
				fastSHA := fmt.Sprintf("%x", sha256.Sum256(tc.fastBytes))
				slowKey := "assets/slow" + tc.urlSuffix
				fastKey := "assets/fast" + tc.urlSuffix

				makeCfg := func(name, key, sha string) *atev1.SandboxConfig {
					return &atev1.SandboxConfig{
						ObjectMeta: metav1.ObjectMeta{Name: name},
						Spec: atev1.SandboxConfigSpec{
							SandboxClass:   tc.class,
							DefaultVersion: "v1",
							Versions: []atev1.SandboxVersionConfig{{
								Name: "v1",
								Assets: map[string]map[string]atev1.AssetFile{
									runtime.GOARCH: {tc.assetName: {URL: "gs://" + key, SHA256: sha}},
								},
							}},
						},
					}
				}
				slowCfg := makeCfg("slow-cfg", slowKey, slowSHA)
				fastCfg := makeCfg("fast-cfg", fastKey, fastSHA)
				podSlow1 := workerPod("pod-slow-1", "pool-slow")
				podSlow2 := workerPod("pod-slow-2", "pool-slow")
				podFast := workerPod("pod-fast", "pool-fast")

				started := make(chan struct{})
				release, unblock := newGate(t)

				storage := &gatedBucketStorage{
					bucketStorage: &bucketStorage{
						objects: map[string][]byte{
							slowKey: tc.slowBytes,
							fastKey: tc.fastBytes,
						},
					},
					blockedKey: slowKey,
					started:    started,
					release:    release,
				}
				herder := &Atelet{
					sandboxAssetCache: newTestAssetCacheAt(t, root, filecache.WithMinAge(0)),
					anonGCSClient:     storage,
				}

				s := newTestSyncer(t,
					podSlow1, podSlow2, podFast,
					resolvedPoolOf(tc.class, "pool-slow", slowCfg.Name),
					resolvedPoolOf(tc.class, "pool-fast", fastCfg.Name),
					slowCfg, fastCfg,
				)
				s.assets = herder
				s.workersDir = filepath.Join(root, "workers")
				s.scratchDir = filepath.Join(root, "scratch")
				if err := os.MkdirAll(s.scratchDir, 0o700); err != nil {
					t.Fatal(err)
				}
				recorder := s.recorder.(*events.FakeRecorder)
				startSyncerForTest(t, s)

				s.queue.Add("pod-slow-1")
				<-started
				s.queue.Add("pod-slow-2")
				s.queue.Add("pod-fast")
				synctest.Wait()

				if !exists(s.runtimesFile("pod-fast")) {
					t.Fatal("pod-fast was starved while slow download was blocked")
				}
				if !exists(s.podDir("pod-slow-1")) || !exists(s.podDir("pod-slow-2")) {
					t.Fatal("expected both slow pods to be waiting in stageDefault before delete")
				}

				// Delete pod-slow-1 while its download is blocked: its
				// fetchFlight wait must cancel and remove its directory while
				// pod-slow-2 stays parked on the shared flight.
				if err := s.pods.Delete(podSlow1); err != nil {
					t.Fatal(err)
				}
				s.podHandler().OnDelete(podSlow1)
				synctest.Wait()

				if exists(s.podDir("pod-slow-1")) {
					t.Fatal("pod-slow-1 directory was not removed while slow download was blocked")
				}
				if exists(s.runtimesFile("pod-slow-2")) {
					t.Fatal("pod-slow-2 finished before slow download unblocked")
				}

				unblock()
				synctest.Wait()

				if !exists(s.runtimesFile("pod-slow-2")) {
					t.Fatal("pod-slow-2 file was not written after slow download completed")
				}
				// One GetObject for fastKey and one deduplicated GetObject for slowKey.
				if got := storage.attempts.Load(); got != 2 {
					t.Errorf("total bucket GetObject attempts = %d, want 2 (one fast, one deduplicated slow)", got)
				}
				assertNoEvent(t, recorder)
			})
		})
	}
}
