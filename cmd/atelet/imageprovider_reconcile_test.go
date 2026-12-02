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
	"os"
	"path/filepath"
	"testing"
	"time"

	imageprovider "github.com/ai-on-gke/image-provider-plugin/api/imageprovider/v1alpha1"
	providerclient "github.com/ai-on-gke/image-provider-plugin/client"
	providermock "github.com/ai-on-gke/image-provider-plugin/client/mock"
	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.ate.dev/substrate/internal/ateattr"
	"go.ate.dev/substrate/internal/imagecache"
	"go.ate.dev/substrate/internal/nodepath"
	"go.ate.dev/substrate/internal/preview"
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
// sequence, and nothing about images from the cache.
func TestReconcileProviderHolders(t *testing.T) {
	const app, tools, local = "registry.example/app:1", "registry.example/tools:1", "registry.example/local:1"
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
	s := &Atelet{imageProvider: provider}
	if err := s.reconcileProviderHolders(t.Context(), actorsDir); err != nil {
		t.Fatalf("reconcileProviderHolders: %v", err)
	}
	want := []providermock.ReconcileCall{{HolderIDs: []string{"actor-1/main", "actor-1/main/tools", "actor-2/main"}, SnapshotSequence: 1}}
	if diff := cmp.Diff(want, provider.ReconcileCalls); diff != "" {
		t.Errorf("ReconcileImages calls mismatch (-want +got):\n%s", diff)
	}
}

// atelet needs the plugin client with the gate on, or to remove the holders
// that specs record from when the gate was on. An unreadable spec may record
// one.
func TestImageProviderNeeded(t *testing.T) {
	for _, tc := range []struct {
		name    string
		gateOn  bool
		specs   map[string]*imagecache.OverlaySpec
		corrupt bool
		want    bool
		wantErr bool
	}{{
		name:   "gate on",
		gateOn: true,
		want:   true,
	}, {
		name: "gate off without specs",
	}, {
		name:  "gate off with cache-only specs",
		specs: map[string]*imagecache.OverlaySpec{"actor-1": {ImageRef: "registry.example/app:1", StoreLayers: []string{"/cache/aaa"}}},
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
			if tc.corrupt {
				bad := filepath.Join(actorsDir, "actor-2", "bundles", "main")
				if err := os.MkdirAll(bad, 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(bad, imagecache.OverlaySpecFileName), []byte("{"), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			got, err := imageProviderNeeded(tc.gateOn, actorsDir)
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
// credentials atelet set. Auth keys that need credentials kick a refresh.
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
	s := &Atelet{imageProvider: provider}
	inst, reader := newTestInstruments(t)
	s.instruments = inst
	var c providerCheck
	now := time.Now()
	unavailable := status.Error(codes.Unavailable, "provider down")
	refreshNow := make(chan struct{}, 1)

	for _, step := range []struct {
		name         string
		after        time.Duration
		instanceID   string
		infoErr      error
		reconcileErr error
		authKeys     []string
		wantCalls    int
		wantKick     bool
		// wantCredsReset says the check forgets the auth keys with
		// credentials set.
		wantCredsReset bool
	}{
		{name: "no plugin", wantCalls: 0},
		{name: "plugin starts", instanceID: "a", wantCalls: 1, wantCredsReset: true},
		{name: "same instance", after: imageProviderMonitorPeriod, instanceID: "a", wantCalls: 1},
		{name: "info fails", after: imageProviderMonitorPeriod, infoErr: errors.New("timeout"), wantCalls: 1},
		{name: "reconcile period", after: providerReconcilePeriod, instanceID: "a", wantCalls: 2},
		{name: "plugin restarts, reconcile unavailable", after: imageProviderMonitorPeriod, instanceID: "b", reconcileErr: unavailable, authKeys: []string{"registry.example/app"}, wantCalls: 3, wantKick: true, wantCredsReset: true},
		{name: "retry", after: imageProviderMonitorPeriod, instanceID: "b", wantCalls: 4},
		{name: "plugin needs credentials", after: imageProviderMonitorPeriod, instanceID: "b", authKeys: []string{"registry.example/app"}, wantCalls: 4, wantKick: true},
		{name: "same auth keys again", after: imageProviderMonitorPeriod, instanceID: "b", authKeys: []string{"registry.example/app"}, wantCalls: 4},
		{name: "same instance after retry", after: imageProviderMonitorPeriod, instanceID: "b", wantCalls: 4},
		{name: "periodic reconcile fails", after: providerReconcilePeriod, instanceID: "b", reconcileErr: unavailable, wantCalls: 5},
		{name: "retry fails", after: providerReconcileRetryMin, instanceID: "b", reconcileErr: unavailable, wantCalls: 6},
		{name: "backing off", after: providerReconcileRetryMin, instanceID: "b", wantCalls: 6},
		{name: "retry after backoff", after: providerReconcileRetryMin, instanceID: "b", wantCalls: 7},
		{name: "same instance after success", after: providerReconcileRetryMin, instanceID: "b", wantCalls: 7},
		{name: "plugin gone", after: imageProviderMonitorPeriod, wantCalls: 7},
	} {
		now = now.Add(step.after)
		info = &providerclient.PluginInfo{}
		if step.instanceID != "" {
			info = &providerclient.PluginInfo{ProviderName: "nydus", State: imageprovider.PluginState_PLUGIN_STATE_SERVING, InstanceID: step.instanceID, AuthKeysNeedingCredentials: step.authKeys}
		}
		infoErr, reconcileErr = step.infoErr, step.reconcileErr
		const otherKey = "registry.example/other"
		s.providerCreds.add(otherKey)
		s.checkImageProvider(t.Context(), t.TempDir(), &c, now, refreshNow)
		if got := !s.providerCreds.has(otherKey); got != step.wantCredsReset {
			t.Errorf("%s: credentials reset = %v, want %v", step.name, got, step.wantCredsReset)
		}
		if got := len(provider.ReconcileCalls); got != step.wantCalls {
			t.Fatalf("%s: %d ReconcileImages calls, want %d", step.name, got, step.wantCalls)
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
