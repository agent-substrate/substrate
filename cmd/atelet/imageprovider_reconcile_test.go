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
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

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

// The plugin learns every lease the bundles record, and nothing about images
// from the cache. atelet marks the auth keys the plugin asks to refresh.
func TestReconcileProviderLeases(t *testing.T) {
	const app, tools, local = "registry.example/app:1", "registry.example/tools:1", "registry.example/local:1"
	const appKey, toolsKey = "registry.example/app", "registry.example/tools"
	for _, tc := range []struct {
		name        string
		result      *providerclient.ReconcileResult
		wantRefresh bool
		// wantNeedsRefresh lists the auth keys that need a refresh after
		// the reconcile. Both start as AUTH_REFRESH_NOT_NEEDED.
		wantNeedsRefresh []string
	}{{
		name:   "plugin restores every lease",
		result: &providerclient.ReconcileResult{},
	}, {
		name:             "auth refresh required",
		result:           &providerclient.ReconcileResult{AuthRefreshRequired: []string{toolsKey}},
		wantRefresh:      true,
		wantNeedsRefresh: []string{toolsKey},
	}} {
		t.Run(tc.name, func(t *testing.T) {
			actorsDir := t.TempDir()
			writeTestBundle(t, actorsDir, "actor-1", "main", &imagecache.OverlaySpec{
				ImageRef: app, ImageDigest: "sha256:aaa", LeaseID: "actor-1/main", LowerDirs: []string{"/plugin/app/0"},
				ImageVolumes: []imagecache.ImageVolumeOverlay{{
					Name: "tools", ImageRef: tools, ImageDigest: "sha256:bbb", LeaseID: "actor-1/main/tools", LowerDirs: []string{"/plugin/tools/0"},
				}},
			})
			writeTestBundle(t, actorsDir, "actor-2", "main", &imagecache.OverlaySpec{
				ImageRef: app, ImageDigest: "sha256:aaa", LeaseID: "actor-2/main", LowerDirs: []string{"/plugin/app/0"},
			})
			writeTestBundle(t, actorsDir, "actor-3", "main", &imagecache.OverlaySpec{
				ImageRef: local, ImageDigest: "sha256:ccc", StoreLayers: []string{"/cache/ccc"},
			})

			provider := providermock.New("nydus")
			provider.ReconcileFunc = func(context.Context, []string) (*providerclient.ReconcileResult, error) {
				return tc.result, nil
			}
			s := &Atelet{imageProvider: provider}
			s.providerAuth.prepared(appKey, imageprovider.AuthRefresh_AUTH_REFRESH_NOT_NEEDED)
			s.providerAuth.prepared(toolsKey, imageprovider.AuthRefresh_AUTH_REFRESH_NOT_NEEDED)
			refresh, err := s.reconcileProviderLeases(t.Context(), actorsDir)
			if err != nil {
				t.Fatalf("reconcileProviderLeases: %v", err)
			}
			want := [][]string{{"actor-1/main", "actor-1/main/tools", "actor-2/main"}}
			if diff := cmp.Diff(want, provider.ReconcileCalls); diff != "" {
				t.Errorf("ReconcileImages calls mismatch (-want +got):\n%s", diff)
			}
			if refresh != tc.wantRefresh {
				t.Errorf("reconcileProviderLeases refresh = %v, want %v", refresh, tc.wantRefresh)
			}
			var needs []string
			for _, k := range []string{appKey, toolsKey} {
				if need, _ := s.providerAuth.needsRefresh(k); need {
					needs = append(needs, k)
				}
			}
			if diff := cmp.Diff(tc.wantNeedsRefresh, needs); diff != "" {
				t.Errorf("auth keys that need a refresh mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

// A reconcile replaces the plugin's whole lease set, so an unreadable spec
// must stop it rather than drop the leases that spec records.
func TestReconcileProviderLeasesUnreadableSpec(t *testing.T) {
	actorsDir := t.TempDir()
	writeTestBundle(t, actorsDir, "actor-1", "main", &imagecache.OverlaySpec{
		ImageRef: "registry.example/app:1", ImageDigest: "sha256:aaa", LeaseID: "actor-1/main", LowerDirs: []string{"/plugin/app/0"},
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
	if _, err := s.reconcileProviderLeases(t.Context(), actorsDir); err == nil {
		t.Fatal("reconcileProviderLeases succeeded with an unreadable spec")
	}
	if len(provider.ReconcileCalls) != 0 {
		t.Errorf("ReconcileImages calls = %v, want none", provider.ReconcileCalls)
	}
}

// A reconcile sends the lease a bundle is taking without waiting for the
// pull, the spec's lease once the bundle records it, and nothing once the
// bundle releases it, even if the release fails.
func TestReconcileProviderLeasesWithBundles(t *testing.T) {
	useTempNodeDirs(t)
	const ref = "registry.example/app:1"
	provider := providermock.New("nydus")
	s := &Atelet{imageProvider: provider, imageCache: newImageVolumeStore(t), previewGates: preview.NewForTest(t, string(preview.GateImageProviderPlugin))}
	rootfs := streamedRootfs(t)
	provider.PrepareImageFunc = func(ctx context.Context, _ *providerclient.PrepareRequest) (*providerclient.PrepareResult, error) {
		if _, err := s.reconcileProviderLeases(ctx, nodepath.ActorsDir); err != nil {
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
	if _, err := s.reconcileProviderLeases(t.Context(), nodepath.ActorsDir); err != nil {
		t.Fatalf("reconcileProviderLeases: %v", err)
	}
	s.releaseProviderLeases(t.Context(), "actor-1")
	if _, err := s.reconcileProviderLeases(t.Context(), nodepath.ActorsDir); err != nil {
		t.Fatalf("reconcileProviderLeases: %v", err)
	}

	want := [][]string{{"actor-1/app"}, {"actor-1/app"}, nil}
	if diff := cmp.Diff(want, provider.ReconcileCalls, cmpopts.EquateEmpty()); diff != "" {
		t.Errorf("ReconcileImages calls mismatch (-want +got):\n%s", diff)
	}
}

// atelet reconciles when the plugin reports a new instance_id, retries a
// failed reconcile on the next check, and reconciles the same instance every
// providerReconcilePeriod. A reconcile that reports auth keys without
// credentials kicks a refresh.
func TestCheckImageProvider(t *testing.T) {
	provider := providermock.New("nydus")
	var info *providerclient.PluginInfo
	var infoErr, reconcileErr error
	var authRefresh []string
	provider.InfoFunc = func(context.Context) (*providerclient.PluginInfo, error) { return info, infoErr }
	provider.ReconcileFunc = func(context.Context, []string) (*providerclient.ReconcileResult, error) {
		if reconcileErr != nil {
			return nil, reconcileErr
		}
		return &providerclient.ReconcileResult{AuthRefreshRequired: authRefresh}, nil
	}
	s := &Atelet{imageProvider: provider}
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
		authRefresh  []string
		wantCalls    int
		wantKick     bool
	}{
		{name: "no plugin", wantCalls: 0},
		{name: "plugin starts", instanceID: "a", wantCalls: 1},
		{name: "same instance", after: imageProviderMonitorPeriod, instanceID: "a", wantCalls: 1},
		{name: "info fails", after: imageProviderMonitorPeriod, infoErr: errors.New("timeout"), wantCalls: 1},
		{name: "reconcile period", after: providerReconcilePeriod, instanceID: "a", wantCalls: 2},
		{name: "plugin restarts, reconcile unavailable", after: imageProviderMonitorPeriod, instanceID: "b", reconcileErr: unavailable, authRefresh: []string{"registry.example/app"}, wantCalls: 3},
		{name: "retry", after: imageProviderMonitorPeriod, instanceID: "b", authRefresh: []string{"registry.example/app"}, wantCalls: 4, wantKick: true},
		{name: "same instance after retry", after: imageProviderMonitorPeriod, instanceID: "b", wantCalls: 4},
		{name: "plugin gone", after: imageProviderMonitorPeriod, wantCalls: 4},
	} {
		now = now.Add(step.after)
		info = &providerclient.PluginInfo{}
		if step.instanceID != "" {
			info = &providerclient.PluginInfo{ProviderName: "nydus", State: imageprovider.PluginState_PLUGIN_STATE_SERVING, InstanceID: step.instanceID}
		}
		infoErr, reconcileErr, authRefresh = step.infoErr, step.reconcileErr, step.authRefresh
		s.checkImageProvider(t.Context(), t.TempDir(), &c, now, refreshNow)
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
}
