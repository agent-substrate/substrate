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
	"errors"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	imageprovider "go.ate.dev/substrate/api/imageprovider/v1preview"
	providerclient "go.ate.dev/substrate/internal/imageprovider/client"
	providermock "go.ate.dev/substrate/internal/imageprovider/client/mock"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/testing/protocmp"
	clocktesting "k8s.io/utils/clock/testing"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/ateattr"
	"go.ate.dev/substrate/internal/imagecache"
	"go.ate.dev/substrate/internal/nodepath"
	"go.ate.dev/substrate/internal/preview"
	"go.ate.dev/substrate/internal/proto/ateworkerpb"
)

// writeTestBundle writes spec as the overlay spec of actorUID's container
// bundle under actorsDir.
func writeTestBundle(t *testing.T, actorsDir, actorUID, container string, spec *imagecache.OverlaySpec) {
	t.Helper()
	dir := filepath.Join(actorsDir, actorUID, "bundles", container)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := imagecache.WriteSpec(dir, spec); err != nil {
		t.Fatal(err)
	}
}

// The plugin learns every holder the bundles record with a snapshot
// sequence, and nothing about images from the cache. atelet records the lost
// holders that a spec records and that did not change during the call, and
// asks again to suspend their actors. A failed reconcile changes none of that.
func TestReconcileProviderHolders(t *testing.T) {
	const app, tools, local = "registry.example/app:1", "registry.example/tools:1", "registry.example/local:1"
	lostActor2 := &providerclient.ReconcileResult{LostHolders: []providerclient.LostHolder{{HolderID: "actor-2/main", Message: "image gone"}}}
	for _, tc := range []struct {
		name   string
		result *providerclient.ReconcileResult
		err    error
		// during runs while ReconcileImages is in flight.
		during   func(t *providerHolderTracker)
		wantLost map[string]bool
	}{{
		name:   "plugin restores every holder",
		result: &providerclient.ReconcileResult{},
	}, {
		name: "lost holders",
		result: &providerclient.ReconcileResult{LostHolders: []providerclient.LostHolder{
			{HolderID: "actor-2/main", Message: "image gone"},
			// No spec records it, so it is a holder being added.
			{HolderID: "actor-9/main", Message: "no record"},
		}},
		wantLost: map[string]bool{"actor-2/main": true},
	}, {
		name:   "holder removed during the call",
		result: lostActor2,
		during: func(t *providerHolderTracker) { t.forget("actor-2/main") },
	}, {
		name:   "holder added again during the call",
		result: lostActor2,
		during: func(t *providerHolderTracker) { t.take("actor-2/main") },
	}, {
		name:     "plugin cannot tell yet",
		err:      status.Error(codes.Unavailable, "remount failed"),
		wantLost: map[string]bool{"actor-1/main": true},
	}} {
		t.Run(tc.name, func(t *testing.T) {
			actorsDir := t.TempDir()
			writeTestBundle(t, actorsDir, "actor-1", "main", &imagecache.OverlaySpec{
				ImageRef: app, ImageDigest: "sha256:aaa", HolderID: "actor-1/main", LowerDirs: []string{"/plugin/app/0"},
				ImageVolumes: []imagecache.ImageVolumeOverlay{{
					Name: "tools", ImageRef: tools, ImageDigest: "sha256:bbb", HolderID: "actor-1/main/tools", LowerDirs: []string{"/plugin/tools/0"},
				}},
			})
			writeTestBundle(t, actorsDir, "actor-2", "main", &imagecache.OverlaySpec{
				ImageRef: app, ImageDigest: "sha256:aaa", HolderID: "actor-2/main", LowerDirs: []string{"/plugin/app/0"},
			})
			writeTestBundle(t, actorsDir, "actor-3", "main", &imagecache.OverlaySpec{
				ImageRef: local, ImageDigest: "sha256:ccc", StoreLayers: []string{"/cache/ccc"},
			})

			provider := providermock.New("nydus")
			s := &Atelet{imageProvider: provider, drain: newDrainSuspender(newFakeDrainWorkers(), clocktesting.NewFakePassiveClock(time.Unix(0, 0)), nil)}
			provider.ReconcileFunc = func(context.Context, []string, int64) (*providerclient.ReconcileResult, error) {
				if tc.during != nil {
					tc.during(&s.providerHolders)
				}
				return tc.result, tc.err
			}
			// actor-2 was asked to suspend before.
			s.drain.actors["actor-2"] = &drainSuspend{asked: true}
			// An earlier reconcile reported actor-1/main lost.
			s.providerHolders.lost = map[string]bool{"actor-1/main": true}
			err := s.reconcileProviderHolders(t.Context(), actorsDir)
			if (err != nil) != (tc.err != nil) {
				t.Fatalf("reconcileProviderHolders error = %v, want %v", err, tc.err)
			}
			want := []providermock.ReconcileCall{{HolderIDs: []string{"actor-1/main", "actor-1/main/tools", "actor-2/main"}, SnapshotSequence: 1}}
			if diff := cmp.Diff(want, provider.ReconcileCalls); diff != "" {
				t.Errorf("ReconcileImages calls mismatch (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(tc.wantLost, s.providerHolders.lostHolders(), cmpopts.EquateEmpty()); diff != "" {
				t.Errorf("lost holders mismatch (-want +got):\n%s", diff)
			}
			if asked := s.drain.actors["actor-2"].asked; asked == tc.wantLost["actor-2/main"] {
				t.Errorf("actor-2 asked = %v after the reconcile, want %v", asked, !tc.wantLost["actor-2/main"])
			}
		})
	}
}

// atelet needs the plugin client with the gate on, or to remove the holders
// that specs record from when the gate was on. An unreadable spec may record
// one.
func TestImageProviderNeeded(t *testing.T) {
	for _, tc := range []struct {
		name     string
		gateOn   bool
		hasSock  bool
		specs    map[string]*imagecache.OverlaySpec
		corrupt  bool
		trashDir bool
		want     bool
		wantErr  bool
	}{{
		name:   "gate on",
		gateOn: true,
		want:   true,
	}, {
		name: "gate off without specs or socket",
	}, {
		name:    "gate off with plugin socket present",
		hasSock: true,
		want:    true,
	}, {
		name:  "gate off with cache-only specs",
		specs: map[string]*imagecache.OverlaySpec{"actor-1": {ImageRef: "registry.example/app:1", StoreLayers: []string{"/cache/aaa"}}},
	}, {
		name:     "gate off skips dot-dirs like .trash",
		trashDir: true,
	}, {
		name:  "gate off with a holder left",
		specs: map[string]*imagecache.OverlaySpec{"actor-1": {ImageRef: "registry.example/app:1", HolderID: "actor-1/main", LowerDirs: []string{"/plugin/app/0"}}},
		want:  true,
	}, {
		name:    "gate off with an unreadable spec",
		corrupt: true,
		want:    true,
		wantErr: true,
	}} {
		t.Run(tc.name, func(t *testing.T) {
			actorsDir := t.TempDir()
			for uid, spec := range tc.specs {
				writeTestBundle(t, actorsDir, uid, "main", spec)
			}
			if tc.trashDir {
				writeTestBundle(t, actorsDir, ".trash", "main", &imagecache.OverlaySpec{
					ImageRef: "registry.example/trash:1", HolderID: "trash/main", LowerDirs: []string{"/plugin/trash/0"},
				})
			}
			if tc.corrupt {
				bad := filepath.Join(actorsDir, "actor-2", "bundles", "main")
				if err := os.MkdirAll(bad, 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(bad, imagecache.OverlaySpecFileName), []byte("{"), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			sock := filepath.Join(t.TempDir(), "missing.sock")
			if tc.hasSock {
				sockDir, err := os.MkdirTemp("", "ipp-")
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
				sock = filepath.Join(sockDir, "p.sock")
				lis, err := net.Listen("unix", sock)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = lis.Close() })
			}
			got, err := imageProviderNeeded(tc.gateOn, sock, actorsDir)
			if got != tc.want || (err != nil) != tc.wantErr {
				t.Errorf("imageProviderNeeded = %v, %v; want %v, error %v", got, err, tc.want, tc.wantErr)
			}
		})
	}
}

// A reconcile replaces the plugin's whole holder set, so an unreadable spec
// must stop it rather than drop the holders that spec records.
func TestReconcileProviderHoldersUnreadableSpec(t *testing.T) {
	actorsDir := t.TempDir()
	writeTestBundle(t, actorsDir, "actor-1", "main", &imagecache.OverlaySpec{
		ImageRef: "registry.example/app:1", ImageDigest: "sha256:aaa", HolderID: "actor-1/main", LowerDirs: []string{"/plugin/app/0"},
	})
	bad := filepath.Join(actorsDir, "actor-2", "bundles", "main")
	if err := os.MkdirAll(bad, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(bad, imagecache.OverlaySpecFileName), []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}

	provider := providermock.New("riptide")
	s := &Atelet{imageProvider: provider}
	if err := s.reconcileProviderHolders(t.Context(), actorsDir); err == nil {
		t.Fatal("reconcileProviderHolders succeeded with an unreadable spec")
	}
	if len(provider.ReconcileCalls) != 0 {
		t.Errorf("ReconcileImages calls = %v, want none", provider.ReconcileCalls)
	}
}

// A reconcile sends the holder a bundle is adding without waiting for the
// pull, the spec's holder once the bundle records it, and nothing once the
// bundle removes it, even if the release fails.
func TestReconcileProviderHoldersWithBundles(t *testing.T) {
	useTempNodeDirs(t)
	const ref = "registry.example/app:1"
	provider := providermock.New("nydus")
	s := &Atelet{imageProvider: provider, imageCache: newImageVolumeStore(t), previewGates: preview.NewForTest(t, string(preview.GateImageProviderPlugin))}
	rootfs := streamedRootfs(t)
	provider.PrepareImageFunc = func(ctx context.Context, _ *providerclient.PrepareRequest) (*providerclient.PrepareResult, error) {
		if err := s.reconcileProviderHolders(ctx, nodepath.ActorsDir); err != nil {
			return nil, err
		}
		return streamedResult(rootfs), nil
	}
	provider.ReleaseImageFunc = func(context.Context, *providerclient.ReleaseRequest) error {
		return errors.New("plugin unavailable")
	}

	if _, _, err := prepareOCIDirectory(t.Context(), s.imageSource(), "actor-1", "app", ref, nil, nil); err != nil {
		t.Fatalf("prepareOCIDirectory: %v", err)
	}
	if err := s.reconcileProviderHolders(t.Context(), nodepath.ActorsDir); err != nil {
		t.Fatalf("reconcileProviderHolders: %v", err)
	}
	s.releaseProviderHolders(t.Context(), "actor-1")
	if err := s.reconcileProviderHolders(t.Context(), nodepath.ActorsDir); err != nil {
		t.Fatalf("reconcileProviderHolders: %v", err)
	}

	var got [][]string
	for _, c := range provider.ReconcileCalls {
		got = append(got, c.HolderIDs)
	}
	want := [][]string{{"actor-1/app"}, {"actor-1/app"}, nil}
	if diff := cmp.Diff(want, got, cmpopts.EquateEmpty()); diff != "" {
		t.Errorf("ReconcileImages calls mismatch (-want +got):\n%s", diff)
	}
}

// A bundle adds a holder while ReconcileImages runs. Its PrepareImage gets a
// sequence above the reconcile's snapshot, so the plugin keeps the holder.
func TestReconcileProviderHoldersDuringPrepare(t *testing.T) {
	useTempNodeDirs(t)
	provider := providermock.New("nydus")
	s := &Atelet{imageProvider: provider, imageCache: newImageVolumeStore(t), previewGates: preview.NewForTest(t, string(preview.GateImageProviderPlugin))}
	rootfs := streamedRootfs(t)
	var prepareSeq int64
	provider.PrepareImageFunc = func(_ context.Context, req *providerclient.PrepareRequest) (*providerclient.PrepareResult, error) {
		// atelet leaves the sequence to GRPCClient, which stamps a zero one
		// with Sequence().
		if req.Sequence != 0 {
			t.Errorf("PrepareImage sequence = %d, want 0", req.Sequence)
		}
		prepareSeq = provider.Sequence()
		return streamedResult(rootfs), nil
	}
	reconciling, prepared := make(chan struct{}), make(chan struct{})
	provider.ReconcileFunc = func(ctx context.Context, _ []string, _ int64) (*providerclient.ReconcileResult, error) {
		close(reconciling)
		select {
		case <-prepared:
		case <-ctx.Done():
			return nil, errors.New("PrepareImage did not run while ReconcileImages was in flight")
		}
		return &providerclient.ReconcileResult{}, nil
	}
	reconciled := make(chan error)
	go func() { reconciled <- s.reconcileProviderHolders(t.Context(), nodepath.ActorsDir) }()
	<-reconciling
	if _, _, err := prepareOCIDirectory(t.Context(), s.imageSource(), "actor-1", "app", "registry.example/app:1", nil, nil); err != nil {
		t.Fatalf("prepareOCIDirectory: %v", err)
	}
	close(prepared)
	if err := <-reconciled; err != nil {
		t.Fatalf("reconcileProviderHolders: %v", err)
	}
	call := provider.ReconcileCalls[0]
	if len(call.HolderIDs) != 0 {
		t.Errorf("ReconcileImages holders = %v, want none", call.HolderIDs)
	}
	if call.SnapshotSequence <= 0 || prepareSeq <= call.SnapshotSequence {
		t.Errorf("snapshot sequence %d, PrepareImage sequence %d; want 0 < snapshot < PrepareImage", call.SnapshotSequence, prepareSeq)
	}
}

// atelet reconciles when the plugin reports a new instance_id, retries a
// failed reconcile on the next check, and reconciles the same instance every
// providerReconcilePeriod. A new instance_id clears the auth keys whose
// credentials atelet set. Auth keys that need credentials kick a refresh. The
// check reports whether the plugin drains.
func TestCheckImageProvider(t *testing.T) {
	provider := providermock.New("nydus")
	var info *providerclient.PluginInfo
	var infoErr, reconcileErr error
	provider.InfoFunc = func(context.Context) (*providerclient.PluginInfo, error) { return info, infoErr }
	provider.ReconcileFunc = func(context.Context, []string, int64) (*providerclient.ReconcileResult, error) {
		if reconcileErr != nil {
			return nil, reconcileErr
		}
		return &providerclient.ReconcileResult{}, nil
	}
	s := &Atelet{imageProvider: provider, drain: newDrainSuspender(newFakeDrainWorkers(), clocktesting.NewFakePassiveClock(time.Unix(0, 0)), nil)}
	inst, reader := newTestInstruments(t)
	s.instruments = inst
	var c providerCheck
	now := time.Now()
	unavailable := status.Error(codes.Unavailable, "provider down")
	refreshNow := make(chan struct{}, 1)
	const serving, draining = imageprovider.PluginState_PLUGIN_STATE_SERVING, imageprovider.PluginState_PLUGIN_STATE_DRAINING

	for _, step := range []struct {
		name         string
		after        time.Duration
		instanceID   string
		state        imageprovider.PluginState
		infoErr      error
		reconcileErr error
		authKeys     []string
		wantCalls    int
		wantKick     bool
		wantDraining bool
		// wantCredsReset says the check forgets the auth keys with
		// credentials set.
		wantCredsReset bool
	}{
		{name: "no plugin", wantCalls: 0, wantCredsReset: true},
		{name: "plugin starts", instanceID: "a", state: serving, wantCalls: 1, wantCredsReset: true},
		{name: "same instance", after: imageProviderMonitorPeriod, instanceID: "a", state: serving, wantCalls: 1},
		{name: "plugin drains", after: imageProviderMonitorPeriod, instanceID: "a", state: draining, wantCalls: 1, wantDraining: true},
		{name: "info fails", after: imageProviderMonitorPeriod, infoErr: errors.New("timeout"), wantCalls: 1},
		{name: "reconcile period", after: providerReconcilePeriod, instanceID: "a", state: serving, wantCalls: 2},
		{name: "plugin restarts, reconcile unavailable", after: imageProviderMonitorPeriod, instanceID: "b", state: serving, reconcileErr: unavailable, authKeys: []string{"registry.example/app"}, wantCalls: 3, wantKick: true, wantCredsReset: true},
		{name: "retry", after: imageProviderMonitorPeriod, instanceID: "b", state: serving, wantCalls: 4},
		{name: "plugin needs credentials", after: imageProviderMonitorPeriod, instanceID: "b", state: serving, authKeys: []string{"registry.example/app"}, wantCalls: 4, wantKick: true},
		{name: "same auth keys again", after: imageProviderMonitorPeriod, instanceID: "b", state: serving, authKeys: []string{"registry.example/app"}, wantCalls: 4},
		{name: "same instance after retry", after: imageProviderMonitorPeriod, instanceID: "b", state: serving, wantCalls: 4},
		{name: "periodic reconcile fails", after: providerReconcilePeriod, instanceID: "b", state: serving, reconcileErr: unavailable, wantCalls: 5},
		{name: "retry fails", after: providerReconcileRetryMin, instanceID: "b", state: serving, reconcileErr: unavailable, wantCalls: 6},
		{name: "backing off", after: providerReconcileRetryMin, instanceID: "b", state: serving, wantCalls: 6},
		{name: "new instance skips old backoff", after: time.Second, instanceID: "c", state: serving, wantCalls: 7, wantCredsReset: true},
		{name: "same instance after success", after: providerReconcileRetryMin, instanceID: "c", state: serving, wantCalls: 7},
		{name: "plugin gone resets creds", after: imageProviderMonitorPeriod, wantCalls: 7, wantCredsReset: true},
	} {
		now = now.Add(step.after)
		info = &providerclient.PluginInfo{}
		if step.instanceID != "" {
			info = &providerclient.PluginInfo{ProviderName: "nydus", State: step.state, InstanceID: step.instanceID, AuthKeysNeedingCredentials: step.authKeys}
		}
		infoErr, reconcileErr = step.infoErr, step.reconcileErr
		const otherKey = "registry.example/other"
		s.providerCreds.add(otherKey)
		gotDraining, gotOK := s.checkImageProvider(t.Context(), t.TempDir(), &c, now, refreshNow)
		if wantOK := step.infoErr == nil; gotOK != wantOK {
			t.Errorf("%s: ok = %v, want %v", step.name, gotOK, wantOK)
		}
		if gotOK && s.providerDraining.Load() != step.wantDraining {
			t.Errorf("%s: providerDraining = %v, want %v", step.name, s.providerDraining.Load(), step.wantDraining)
		}
		if got := !s.providerCreds.has(otherKey); got != step.wantCredsReset {
			t.Errorf("%s: credentials reset = %v, want %v", step.name, got, step.wantCredsReset)
		}
		if got := len(provider.ReconcileCalls); got != step.wantCalls {
			t.Fatalf("%s: %d ReconcileImages calls, want %d", step.name, got, step.wantCalls)
		}
		if gotDraining != step.wantDraining {
			t.Errorf("%s: draining = %v, want %v", step.name, gotDraining, step.wantDraining)
		}
		kicked := false
		select {
		case <-refreshNow:
			kicked = true
		default:
		}
		if kicked != step.wantKick {
			t.Errorf("%s: refresh kicked = %v, want %v", step.name, kicked, step.wantKick)
		}
	}
	// The restart, the periodic pass and the first retry failed.
	failures, ok := collectHistogram(t, reader, imageProviderReconcileFailuresMetric).Data.(metricdata.Sum[int64])
	want := attribute.NewSet(ateattr.ImageProviderKey.String("nydus"), ateattr.ErrorTypeKey.String("Unavailable"))
	if !ok || len(failures.DataPoints) != 1 || failures.DataPoints[0].Value != 3 || !failures.DataPoints[0].Attributes.Equals(&want) {
		t.Errorf("%s = %+v, want 3 with %v", imageProviderReconcileFailuresMetric, failures, want.ToSlice())
	}
}

type fakeStatsWorkerServer struct {
	ateworkerpb.UnimplementedWorkerServer
	samples []*ateworkerpb.WorkloadStatsSample
	// calls counts the GetActiveWorkloadStats calls.
	calls atomic.Int32
}

func (f *fakeStatsWorkerServer) GetActiveWorkloadStats(context.Context, *ateworkerpb.GetActiveWorkloadStatsRequest) (*ateworkerpb.GetActiveWorkloadStatsResponse, error) {
	f.calls.Add(1)
	return &ateworkerpb.GetActiveWorkloadStatsResponse{Samples: f.samples}, nil
}

// While the plugin drains, only running actors with a holder are asked to
// suspend, once each. Otherwise only those whose holders the plugin lost are.
// atelet lists the workers' actors only when a suspend is due, and counts
// each suspend by reason and result.
func TestStartProviderSuspends(t *testing.T) {
	actorsDir, workersDir := t.TempDir(), t.TempDir()
	writeTestBundle(t, actorsDir, "actor-streamed", "main", &imagecache.OverlaySpec{
		ImageRef: "registry.example/app:1", StoreLayers: []string{"/cache/aaa"},
		ImageVolumes: []imagecache.ImageVolumeOverlay{{Name: "tools", ImageRef: "registry.example/tools:1", HolderID: "actor-streamed/main/tools", LowerDirs: []string{"/plugin/0"}}},
	})
	writeTestBundle(t, actorsDir, "actor-other", "main", &imagecache.OverlaySpec{
		ImageRef: "registry.example/app:1", HolderID: "actor-other/main", LowerDirs: []string{"/plugin/1"},
	})
	writeTestBundle(t, actorsDir, "actor-local", "main", &imagecache.OverlaySpec{
		ImageRef: "registry.example/local:1", StoreLayers: []string{"/cache/ccc"},
	})
	// No worker runs actor-gone, so a drain backs it off instead of listing
	// the workers again on the next call.
	writeTestBundle(t, actorsDir, "actor-gone", "main", &imagecache.OverlaySpec{
		ImageRef: "registry.example/app:1", HolderID: "actor-gone/main", LowerDirs: []string{"/plugin/2"},
	})

	const podUID = "worker-pod-1"
	if err := os.MkdirAll(filepath.Join(workersDir, podUID), 0o700); err != nil {
		t.Fatal(err)
	}
	// Unix socket paths are short, so the socket goes in its own temp dir.
	sockDir, err := os.MkdirTemp("", "worker-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(sockDir) })
	sock := filepath.Join(sockDir, "w.sock")
	lis, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	stats := &fakeStatsWorkerServer{samples: []*ateworkerpb.WorkloadStatsSample{
		{Atespace: "ns", ActorName: "streamed", ActorUid: "actor-streamed"},
		{Atespace: "ns", ActorName: "other", ActorUid: "actor-other"},
		{Atespace: "ns", ActorName: "local", ActorUid: "actor-local"},
	}}
	ateworkerpb.RegisterWorkerServer(srv, stats)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	origSocketPath := workerSocketPath
	workerSocketPath = func(string) string { return sock }
	t.Cleanup(func() { workerSocketPath = origSocketPath })

	request := func(name string) *ateapi.RequestActorSuspendRequest {
		return &ateapi.RequestActorSuspendRequest{
			Worker:   &ateapi.ObjectRef{Name: podUID},
			Actor:    &ateapi.ObjectRef{Atespace: "ns", Name: name},
			ActorUid: "actor-" + name,
		}
	}
	for _, tc := range []struct {
		name     string
		draining bool
		lost     []string
		want     []*ateapi.RequestActorSuspendRequest
		// wantReason is the reason the suspends are counted under.
		wantReason string
	}{{
		name: "serving plugin with every holder",
	}, {
		name:       "draining plugin",
		draining:   true,
		want:       []*ateapi.RequestActorSuspendRequest{request("other"), request("streamed")},
		wantReason: ateattr.ImageProviderSuspendReasonDraining,
	}, {
		name:       "lost holder",
		lost:       []string{"actor-streamed/main/tools"},
		want:       []*ateapi.RequestActorSuspendRequest{request("streamed")},
		wantReason: ateattr.ImageProviderSuspendReasonLost,
	}} {
		t.Run(tc.name, func(t *testing.T) {
			workers := newFakeDrainWorkers()
			inst, reader := newTestInstruments(t)
			s := &Atelet{workerDialer: newWorkerDialer(1), drain: newDrainSuspender(workers, clocktesting.NewFakePassiveClock(time.Unix(0, 0)), inst)}
			walksBefore := stats.calls.Load()
			if len(tc.lost) > 0 {
				s.providerHolders.lost = map[string]bool{}
				for _, id := range tc.lost {
					s.providerHolders.lost[id] = true
				}
			}
			for i, want := range []int{len(tc.want), 0} {
				got, wait := s.startProviderSuspends(t.Context(), actorsDir, workersDir, tc.draining)
				wait()
				if got != want {
					t.Errorf("startProviderSuspends call %d started %d, want %d", i, got, want)
				}
			}
			slices.SortFunc(workers.requests, func(a, b *ateapi.RequestActorSuspendRequest) int {
				return strings.Compare(a.GetActorUid(), b.GetActorUid())
			})
			if diff := cmp.Diff(tc.want, workers.requests, protocmp.Transform(), cmpopts.EquateEmpty()); diff != "" {
				t.Errorf("RequestActorSuspend calls mismatch (-want +got):\n%s", diff)
			}
			// The second call has every actor asked already, so it lists no
			// workers.
			wantWalks := int32(0)
			if len(tc.want) > 0 {
				wantWalks = 1
			}
			if got := stats.calls.Load() - walksBefore; got != wantWalks {
				t.Errorf("listed the worker's actors %d times, want %d", got, wantWalks)
			}
			if len(tc.want) == 0 {
				return
			}
			suspends, ok := collectHistogram(t, reader, imageProviderSuspendsMetric).Data.(metricdata.Sum[int64])
			want := attribute.NewSet(
				ateattr.ImageProviderSuspendReasonKey.String(tc.wantReason),
				ateattr.ImageProviderSuspendResultKey.String(ateattr.ImageProviderSuspendResultAccepted))
			if !ok || len(suspends.DataPoints) != 1 || suspends.DataPoints[0].Value != int64(len(tc.want)) || !suspends.DataPoints[0].Attributes.Equals(&want) {
				t.Errorf("%s = %+v, want %d with %v", imageProviderSuspendsMetric, suspends, len(tc.want), want.ToSlice())
			}
		})
	}
	t.Run("drains actor suspended earlier for a lost holder", func(t *testing.T) {
		workers := newFakeDrainWorkers()
		s := &Atelet{workerDialer: newWorkerDialer(1), drain: newDrainSuspender(workers, clocktesting.NewFakePassiveClock(time.Unix(0, 0)), nil)}
		s.providerHolders.lost = map[string]bool{"actor-streamed/main/tools": true}
		got, wait := s.startProviderSuspends(t.Context(), actorsDir, workersDir, false)
		wait()
		if got != 1 {
			t.Fatalf("lost suspend started %d, want 1", got)
		}
		// Clearing the lost holder without draining forgets actor-streamed so
		// a later drain on the same plugin instance suspends it again.
		s.providerHolders.forget("actor-streamed/main/tools")
		got, wait = s.startProviderSuspends(t.Context(), actorsDir, workersDir, false)
		wait()
		if got != 0 {
			t.Fatalf("idle tick started %d, want 0", got)
		}
		got, wait = s.startProviderSuspends(t.Context(), actorsDir, workersDir, true)
		wait()
		if got != 2 {
			t.Errorf("drain after lost suspend started %d, want 2", got)
		}
	})
}
