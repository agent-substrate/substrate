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
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	v1 "github.com/google/go-containerregistry/pkg/v1"
	providerclient "go.ate.dev/substrate/internal/imageprovider/client"
	providermock "go.ate.dev/substrate/internal/imageprovider/client/mock"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/utils/clock"

	"go.ate.dev/substrate/cmd/atelet/internal/ateletpath"
	"go.ate.dev/substrate/cmd/atelet/internal/snapshottracker"
	"go.ate.dev/substrate/internal/ateattr"
	"go.ate.dev/substrate/internal/imagecache"
	"go.ate.dev/substrate/internal/preview"
	"go.ate.dev/substrate/internal/proto/ateletpb"
)

const testStreamedDigest = "sha256:1111111111111111111111111111111111111111111111111111111111111111"

// streamedRootfs makes a rootfs as a plugin returns it.
func streamedRootfs(t *testing.T) string {
	t.Helper()
	return t.TempDir()
}

func streamedResult(rootfs string) *providerclient.PrepareResult {
	var r *providerclient.Rootfs
	if rootfs != "" {
		r = &providerclient.Rootfs{Dir: rootfs}
	}
	return &providerclient.PrepareResult{
		ImageDigest:  testStreamedDigest,
		Config:       &v1.Config{Entrypoint: []string{"/bin/streamed"}},
		Rootfs:       r,
		ProviderName: "nydus",
	}
}

// providerOutcome returns the outcome and error.type ate.imageprovider.requests
// recorded, or "" if it recorded nothing.
func providerOutcome(t *testing.T, reader *sdkmetric.ManualReader) (outcome, errorType string) {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatal(err)
	}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != imageProviderRequestsMetric {
				continue
			}
			sum := m.Data.(metricdata.Sum[int64])
			if len(sum.DataPoints) != 1 {
				t.Fatalf("%s has %d datapoints, want 1", m.Name, len(sum.DataPoints))
			}
			attrs := sum.DataPoints[0].Attributes
			v, _ := attrs.Value(ateattr.ImageProviderOutcomeKey)
			e, _ := attrs.Value(ateattr.ErrorTypeKey)
			return v.AsString(), e.AsString()
		}
	}
	return "", ""
}

func TestImageSourceEnsure(t *testing.T) {
	host := imageVolumeTestRegistry(t)
	ref := pushTestImage(t, host+"/app:v1", singleFileLayer(t, "app-bin", "hello"))
	_, refDigest, _ := strings.Cut(ref, "@")
	// pinnedResult is the provider's result for ref.
	pinnedResult := func(rootfs string) *providerclient.PrepareResult {
		res := streamedResult(rootfs)
		res.ImageDigest = refDigest
		return res
	}

	for _, tc := range []struct {
		name string
		// noProvider leaves imageSource.provider nil.
		noProvider bool
		// gateOff leaves the ImageProviderPlugin preview gate off.
		gateOff bool
		// cached pulls ref into the cache first.
		cached bool
		// cancelled cancels the caller's ctx during SetCredentials.
		cancelled bool
		// credsSet records the auth key's credentials as set already.
		credsSet bool
		// credsUnsupported records that the plugin does not implement
		// SetCredentials.
		credsUnsupported bool
		// setErr is what SetCredentials returns.
		setErr  error
		prepare func(context.Context, *providerclient.PrepareRequest) (*providerclient.PrepareResult, error)
		// prepareErrs are what the first PrepareImage calls return when
		// prepare is nil.
		prepareErrs []error
		// result is what prepare returns when it is nil.
		result func(rootfs string) *providerclient.PrepareResult
		// anonymous expects PrepareImage calls with an empty auth key.
		anonymous     bool
		wantStreamed  bool
		wantOutcome   string
		wantErrorType string
		wantSets      int
		// wantUnset expects the auth key not recorded as set.
		wantUnset    bool
		wantPrepares int
		wantReleases int
	}{{
		name:       "no provider",
		noProvider: true,
	}, {
		name:    "gate off",
		gateOff: true,
		result:  pinnedResult,
	}, {
		name:         "provider serves the image",
		result:       pinnedResult,
		wantStreamed: true,
		wantOutcome:  ateattr.ImageProviderOutcomeSuccess,
		wantSets:     1,
		wantPrepares: 1,
	}, {
		name:         "credentials set already",
		credsSet:     true,
		result:       pinnedResult,
		wantStreamed: true,
		wantOutcome:  ateattr.ImageProviderOutcomeSuccess,
		wantPrepares: 1,
	}, {
		name:         "no credentials sends an empty auth key",
		setErr:       providerclient.ErrNoCredentials,
		result:       pinnedResult,
		anonymous:    true,
		wantStreamed: true,
		wantOutcome:  ateattr.ImageProviderOutcomeSuccess,
		wantSets:     1,
		wantPrepares: 1,
	}, {
		name:        "SetCredentials not supported",
		setErr:      fmt.Errorf("%w: mount root not served", providerclient.ErrNotSupported),
		result:      pinnedResult,
		wantOutcome: ateattr.ImageProviderOutcomeDeclined,
		wantSets:    1,
	}, {
		name:          "SetCredentials fails",
		setErr:        fmt.Errorf("calling SetCredentials on image provider: %w", status.Error(codes.Internal, "boom")),
		result:        pinnedResult,
		wantOutcome:   ateattr.ImageProviderOutcomeError,
		wantErrorType: "Internal",
		wantSets:      1,
	}, {
		name:         "SetCredentials unavailable still prepares",
		setErr:       fmt.Errorf("calling SetCredentials on image provider: %w", status.Error(codes.Unavailable, "provider not ready")),
		result:       pinnedResult,
		wantStreamed: true,
		wantOutcome:  ateattr.ImageProviderOutcomeSuccess,
		wantSets:     1,
		wantPrepares: 1,
		wantUnset:    true,
	}, {
		name:             "public image after SetCredentials unsupported",
		credsUnsupported: true,
		result:           pinnedResult,
		anonymous:        true,
		wantStreamed:     true,
		wantOutcome:      ateattr.ImageProviderOutcomeSuccess,
		wantPrepares:     1,
		wantUnset:        true,
	}, {
		name:             "private image after SetCredentials unsupported",
		credsUnsupported: true,
		prepareErrs:      []error{fmt.Errorf("%w: no credentials", providerclient.ErrCredentialsRequired)},
		result:           pinnedResult,
		anonymous:        true,
		wantOutcome:      ateattr.ImageProviderOutcomeDeclined,
		wantPrepares:     1,
		wantReleases:     1,
		wantUnset:        true,
	}, {
		name:          "credentials required without fresh ones falls back",
		credsSet:      true,
		setErr:        providerclient.ErrNoCredentials,
		prepareErrs:   []error{fmt.Errorf("%w: no credentials", providerclient.ErrCredentialsRequired)},
		result:        pinnedResult,
		wantOutcome:   ateattr.ImageProviderOutcomeError,
		wantErrorType: "FailedPrecondition",
		wantSets:      1,
		wantPrepares:  1,
		wantReleases:  1,
		wantUnset:     true,
	}, {
		name:          "credential lookup fails",
		setErr:        errors.New("resolving credentials for registry.example/app: credential provider failed"),
		result:        pinnedResult,
		wantOutcome:   ateattr.ImageProviderOutcomeError,
		wantErrorType: "keychain",
		wantSets:      1,
		wantUnset:     true,
	}, {
		name:          "anonymous image needing credentials is not retried",
		setErr:        providerclient.ErrNoCredentials,
		prepareErrs:   []error{fmt.Errorf("%w: no credentials", providerclient.ErrCredentialsRequired)},
		result:        pinnedResult,
		anonymous:     true,
		wantOutcome:   ateattr.ImageProviderOutcomeError,
		wantErrorType: "FailedPrecondition",
		wantSets:      2,
		wantPrepares:  1,
		wantReleases:  1,
		wantUnset:     true,
	}, {
		name:         "credentials required sets them and retries",
		credsSet:     true,
		prepareErrs:  []error{fmt.Errorf("%w: no credentials", providerclient.ErrCredentialsRequired)},
		result:       pinnedResult,
		wantStreamed: true,
		wantOutcome:  ateattr.ImageProviderOutcomeSuccess,
		wantSets:     1,
		wantPrepares: 2,
		wantReleases: 1,
	}, {
		name: "credentials rejected again falls back",
		prepareErrs: []error{
			fmt.Errorf("%w: unauthorized", providerclient.ErrCredentialsRejected),
			fmt.Errorf("%w: unauthorized", providerclient.ErrCredentialsRejected),
		},
		result:        pinnedResult,
		wantOutcome:   ateattr.ImageProviderOutcomeError,
		wantErrorType: "FailedPrecondition",
		wantSets:      2,
		wantPrepares:  2,
		wantReleases:  2,
	}, {
		name:   "digest ref already cached",
		cached: true,
		result: pinnedResult,
	}, {
		name:     "no plugin socket is not a request",
		setErr:   providerclient.ErrNoPlugin,
		wantSets: 1,
	}, {
		name:      "caller gives up is not a plugin failure",
		cancelled: true,
		wantSets:  1,
	}, {
		name: "PrepareImage not supported",
		prepare: func(context.Context, *providerclient.PrepareRequest) (*providerclient.PrepareResult, error) {
			return nil, providerclient.ErrNotSupported
		},
		wantOutcome:  ateattr.ImageProviderOutcomeDeclined,
		wantSets:     1,
		wantPrepares: 1,
		wantReleases: 1,
	}, {
		name: "PrepareImage fails",
		prepare: func(context.Context, *providerclient.PrepareRequest) (*providerclient.PrepareResult, error) {
			return nil, fmt.Errorf("calling PrepareImage on image provider: %w", status.Error(codes.Internal, "boom"))
		},
		wantOutcome:   ateattr.ImageProviderOutcomeError,
		wantErrorType: "Internal",
		wantSets:      1,
		wantPrepares:  1,
		wantReleases:  1,
	}, {
		name: "result without config is released",
		result: func(rootfs string) *providerclient.PrepareResult {
			res := pinnedResult(rootfs)
			res.Config = nil
			return res
		},
		wantOutcome:   ateattr.ImageProviderOutcomeError,
		wantErrorType: "invalid_result",
		wantSets:      1,
		wantPrepares:  1,
		wantReleases:  1,
	}, {
		name:          "digest that ref does not pin is released",
		result:        streamedResult,
		wantOutcome:   ateattr.ImageProviderOutcomeError,
		wantErrorType: "invalid_result",
		wantSets:      1,
		wantPrepares:  1,
		wantReleases:  1,
	}} {
		t.Run(tc.name, func(t *testing.T) {
			gates := preview.NewForTest(t, string(preview.GateImageProviderPlugin))
			if tc.gateOff {
				gates = preview.NewForTest(t)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			inst, reader := newTestInstruments(t)
			images := imageSource{cache: newImageVolumeStore(t), gates: gates, holders: &providerHolderTracker{}, creds: &providerCredentials{}, authModes: &providerAuthModes{}, instruments: inst}
			wantAuthKey, err := providerclient.AuthKey(ref)
			if err != nil {
				t.Fatal(err)
			}
			if tc.credsSet {
				images.creds.add(wantAuthKey)
			}
			if tc.credsUnsupported {
				images.creds.setUnsupported()
			}
			if tc.cached {
				if _, err := images.cache.EnsureImage(ctx, ref); err != nil {
					t.Fatal(err)
				}
			}
			provider := providermock.New("nydus")
			provider.SetCredentialsFunc = func(ctx context.Context, _ *providerclient.SetCredentialsRequest) (*providerclient.SetCredentialsResult, error) {
				if _, ok := ctx.Deadline(); !ok {
					t.Error("SetCredentials got no deadline")
				}
				if tc.cancelled {
					cancel()
					return nil, fmt.Errorf("calling SetCredentials on image provider: %w", status.FromContextError(ctx.Err()).Err())
				}
				if tc.setErr != nil {
					return nil, tc.setErr
				}
				return &providerclient.SetCredentialsResult{Generation: 1}, nil
			}
			rootfs := streamedRootfs(t)
			provider.PrepareImageFunc = tc.prepare
			if tc.prepare == nil && tc.result != nil {
				provider.PrepareImageFunc = func(ctx context.Context, _ *providerclient.PrepareRequest) (*providerclient.PrepareResult, error) {
					if _, ok := ctx.Deadline(); !ok {
						t.Error("PrepareImage got no deadline")
					}
					// The mock records each call before it calls this.
					if n := len(provider.PrepareCalls); n <= len(tc.prepareErrs) {
						return nil, tc.prepareErrs[n-1]
					}
					return tc.result(rootfs), nil
				}
			}
			if !tc.noProvider {
				images.provider = provider
			}

			const holderID = "actor-1/app"
			img, err := images.ensure(ctx, ref, holderID)
			if tc.cancelled {
				if !errors.Is(err, context.Canceled) {
					t.Errorf("ensure error = %v, want context.Canceled", err)
				}
				if outcome, errorType := providerOutcome(t, reader); outcome != "" {
					t.Errorf("recorded outcome %q error.type %q, want nothing", outcome, errorType)
				}
				return
			}
			if err != nil {
				t.Fatalf("ensure: %v", err)
			}
			wantHolder := ""
			if tc.wantStreamed {
				wantHolder = holderID
			}
			if img.HolderID != wantHolder {
				t.Errorf("HolderID = %q, want %q", img.HolderID, wantHolder)
			}
			for _, r := range provider.SetCredentialsCalls {
				if r.AuthKey != wantAuthKey || r.ImageRef != ref || r.AuthConfig != nil || r.Generation != 0 {
					t.Errorf("SetCredentials request = %+v, want auth key %q and image %q for the client keychain", r, wantAuthKey, ref)
				}
			}
			wantPrepareKey := wantAuthKey
			if tc.anonymous {
				wantPrepareKey = ""
			}
			for _, r := range provider.PrepareCalls {
				if r.HolderID != holderID || r.AuthKey != wantPrepareKey || r.Sequence != 0 {
					t.Errorf("PrepareImage request = %+v, want holder %q auth key %q and no sequence", r, holderID, wantPrepareKey)
				}
			}
			for _, r := range provider.ReleaseCalls {
				if r.HolderID != holderID {
					t.Errorf("released %+v, want holder %q", r, holderID)
				}
			}
			if tc.wantStreamed {
				if img.ProviderRootfs != rootfs || len(img.LayerDirs) != 0 || img.Digest.String() != refDigest {
					t.Errorf("image = %+v, want the provider's rootfs and digest", img)
				}
			} else if _, err := os.Stat(filepath.Join(img.LayerDirs[0], "fs", "app-bin")); err != nil {
				t.Errorf("image is not from the cache: %v", err)
			}
			if tc.wantUnset && images.creds.has(wantAuthKey) {
				t.Errorf("auth key %q recorded as set, want unset", wantAuthKey)
			}
			if got := len(provider.SetCredentialsCalls); got != tc.wantSets {
				t.Errorf("SetCredentials calls = %d, want %d", got, tc.wantSets)
			}
			if got := len(provider.PrepareCalls); got != tc.wantPrepares {
				t.Errorf("PrepareImage calls = %d, want %d", got, tc.wantPrepares)
			}
			if got := len(provider.ReleaseCalls); got != tc.wantReleases {
				t.Errorf("ReleaseImage calls = %d, want %d", got, tc.wantReleases)
			}
			if outcome, errorType := providerOutcome(t, reader); outcome != tc.wantOutcome || errorType != tc.wantErrorType {
				t.Errorf("recorded outcome = %q error.type %q, want %q %q", outcome, errorType, tc.wantOutcome, tc.wantErrorType)
			}
		})
	}
}

// prepareOCIDirectory records the provider's holders in the overlay spec, and
// removes them when it fails. It sets the credentials of each auth key once.
func TestPrepareOCIDirectoryProviderHolders(t *testing.T) {
	useTempNodeDirs(t)
	// The provider serves every image, so none needs to be in a registry. Tag
	// refs pin no digest for the provider's result to match.
	const ref, volRef, badRef = "registry.example/app:v1", "registry.example/models:v1", "registry.example/bad:v1"
	volumes := []*ateletpb.Volume{{Name: "models", Image: &ateletpb.ImageVolumeSource{Reference: volRef}}}
	mounts := []*ateletpb.VolumeMount{{Name: "models", MountPath: "/models"}}

	rootfs := streamedRootfs(t)
	provider := providermock.New("nydus")
	provider.PrepareImageFunc = func(context.Context, *providerclient.PrepareRequest) (*providerclient.PrepareResult, error) {
		return streamedResult(rootfs), nil
	}
	images := imageSource{cache: newImageVolumeStore(t), provider: provider, gates: preview.NewForTest(t, string(preview.GateImageProviderPlugin)), holders: &providerHolderTracker{}, creds: &providerCredentials{}, authModes: &providerAuthModes{}}

	// Two containers of one actor add a holder each on the same images.
	for _, ctr := range []string{"app", "sidecar"} {
		if _, _, err := prepareOCIDirectory(t.Context(), images, "actor-1", ctr, ref, volumes, mounts); err != nil {
			t.Fatalf("prepareOCIDirectory(%s): %v", ctr, err)
		}
		spec, err := imagecache.ReadSpec(ateletpath.OCIBundlePath("actor-1", ctr))
		if err != nil {
			t.Fatal(err)
		}
		if want := "actor-1/" + ctr; spec.ImageRef != ref || spec.HolderID != want {
			t.Errorf("spec image = %q holder %q, want %q holder %q", spec.ImageRef, spec.HolderID, ref, want)
		}
		if !slices.Equal(spec.LowerDirs, []string{rootfs}) {
			t.Errorf("spec lowerdirs = %v, want [%s]", spec.LowerDirs, rootfs)
		}
		if want := "actor-1/" + ctr + "/models"; len(spec.ImageVolumes) != 1 || spec.ImageVolumes[0].ImageRef != volRef || spec.ImageVolumes[0].HolderID != want {
			t.Errorf("spec image volumes = %+v, want %q holder %q", spec.ImageVolumes, volRef, want)
		}
	}
	if len(provider.ReleaseCalls) != 0 {
		t.Errorf("ReleaseImage calls = %d after success, want 0", len(provider.ReleaseCalls))
	}
	var set []string
	for _, r := range provider.SetCredentialsCalls {
		set = append(set, r.AuthKey)
	}
	slices.Sort(set)
	if want := []string{"registry.example/app", "registry.example/models"}; !slices.Equal(set, want) {
		t.Errorf("SetCredentials auth keys = %v, want %v", set, want)
	}

	// A WORKDIR that is not absolute fails the container after both images
	// were prepared, so both holders are removed.
	provider.PrepareImageFunc = func(_ context.Context, req *providerclient.PrepareRequest) (*providerclient.PrepareResult, error) {
		res := streamedResult(rootfs)
		if req.ImageRef == badRef {
			res.Config = &v1.Config{WorkingDir: "relative"}
		}
		return res, nil
	}
	if _, _, err := prepareOCIDirectory(t.Context(), images, "actor-2", "app", badRef, volumes, mounts); err == nil {
		t.Fatal("prepareOCIDirectory with a relative WORKDIR succeeded, want an error")
	}
	var released []string
	for _, r := range provider.ReleaseCalls {
		released = append(released, r.HolderID)
	}
	slices.Sort(released)
	if want := []string{"actor-2/app", "actor-2/app/models"}; !slices.Equal(released, want) {
		t.Errorf("released %v, want %v", released, want)
	}
}

// releaseProviderHolders removes the holders the actor's overlay specs record,
// once.
func TestReleaseProviderHolders(t *testing.T) {
	useTempNodeDirs(t)
	const actorUID = "actor-1"
	for name, spec := range map[string]*imagecache.OverlaySpec{
		"app": {
			ImageRef:    "registry.example/app:1",
			ImageDigest: "sha256:aaa",
			HolderID:    "actor-1/app",
			LowerDirs:   []string{"/plugin/layer-0"},
			ImageVolumes: []imagecache.ImageVolumeOverlay{
				{Name: "models", ImageRef: "registry.example/models:1", ImageDigest: "sha256:bbb", HolderID: "actor-1/app/models", LowerDirs: []string{"/plugin/layer-1"}},
				{Name: "tools", ImageRef: "registry.example/tools:1", StoreLayers: []string{"/cache/layer-2"}},
			},
		},
		"sidecar": {ImageRef: "registry.example/sidecar:1", StoreLayers: []string{"/cache/layer-3"}},
	} {
		bundle := ateletpath.OCIBundlePath(actorUID, name)
		if err := os.MkdirAll(bundle, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := imagecache.WriteSpec(bundle, spec); err != nil {
			t.Fatal(err)
		}
	}
	provider := providermock.New("nydus")
	s := &Atelet{imageProvider: provider}

	s.releaseProviderHolders(t.Context(), actorUID)
	var released []string
	for _, r := range provider.ReleaseCalls {
		released = append(released, r.HolderID)
	}
	slices.Sort(released)
	if want := []string{"actor-1/app", "actor-1/app/models"}; !slices.Equal(released, want) {
		t.Errorf("released %v, want %v", released, want)
	}

	s.drain = newDrainSuspender(nil, nil, nil)
	s.drain.actors[actorUID] = &drainSuspend{asked: true}
	s.releaseProviderHolders(t.Context(), actorUID)
	if got := len(provider.ReleaseCalls); got != 2 {
		t.Errorf("ReleaseImage calls = %d after a second release, want 2", got)
	}
	if _, ok := s.drain.actors[actorUID]; ok {
		t.Errorf("releaseProviderHolders kept drain state for %s", actorUID)
	}

	// The spec with holders is gone. The cache-only spec still roots its
	// layers.
	for name, want := range map[string]bool{"app": false, "sidecar": true} {
		spec, err := imagecache.ReadSpec(ateletpath.OCIBundlePath(actorUID, name))
		if err != nil {
			t.Fatal(err)
		}
		if got := spec != nil; got != want {
			t.Errorf("%s spec present = %v, want %v", name, got, want)
		}
	}
}

// A Run or Restore whose worker call fails keeps its provider holders and
// specs, since the sandbox may have started. Terminate or the next reset
// releases them.
func TestActivationFailureAfterWorkerCallKeepsProviderHolders(t *testing.T) {
	for _, rpc := range []string{"RunWorkload", "RestoreWorkload"} {
		t.Run(rpc, func(t *testing.T) {
			useTempNodeDirs(t)
			const (
				actorUID     = "0f6c2b0e-1b7e-4b3f-9a6a-1d2c3e4f5a64"
				workerPodUID = "5f1c0d2e-3a4b-4c5d-8e9f-0a1b2c3d4e5f"
				snapshotName = "pause-snap-1"
			)
			worker := &fakeWorker{
				runErr:     status.Error(codes.DeadlineExceeded, "run timed out"),
				restoreErr: status.Error(codes.DeadlineExceeded, "restore timed out"),
			}
			serveFakeWorker(t, worker)
			release := newGVisorTestRelease(t)
			rootfs := streamedRootfs(t)
			provider := providermock.New("nydus")
			provider.PrepareImageFunc = func(context.Context, *providerclient.PrepareRequest) (*providerclient.PrepareResult, error) {
				return streamedResult(rootfs), nil
			}
			s := &Atelet{
				workerDialer:      newWorkerDialer(1),
				imageCache:        newImageVolumeStore(t),
				imageProvider:     provider,
				previewGates:      preview.NewForTest(t, string(preview.GateImageProviderPlugin)),
				sandboxAssetCache: newTestAssetCache(t),
				anonGCSClient:     fakeObjectStorage{data: release.tarball},
				systemInfoVolumes: newSystemInfoVolumeRefresher(nil, nil),
				snapshots:         snapshottracker.New(t.Context(), nil, clock.RealClock{}),
			}
			rec := testSandboxRecord(release)
			advertiseRuntime(t, s, rec)
			spec := &ateletpb.WorkloadSpec{
				Containers: []*ateletpb.Container{{Name: "app", Image: "registry.example/app@" + testStreamedDigest}},
			}

			var err error
			if rpc == "RunWorkload" {
				_, err = s.Run(t.Context(), &ateletpb.RunRequest{
					Atespace:       "team-a",
					ActorName:      "actor-a",
					ActorUid:       actorUID,
					WorkerPodUid:   workerPodUID,
					SandboxRuntime: runtimeFor(t, rec),
					Spec:           spec,
				})
			} else {
				writeLocalSnapshot(t, ateletpath.LocalSnapshotDir(actorUID, snapshotName), sandboxAssetsRecord{
					SandboxClass:  "gvisor",
					Assets:        map[string]assetEntry{gvisorAssetName: release.entry},
					SnapshotFiles: []string{"checkpoint.img"},
				}, map[string]string{"checkpoint.img": "guest-memory"})
				_, err = s.Restore(t.Context(), &ateletpb.RestoreRequest{
					Atespace:       "team-a",
					ActorName:      "actor-a",
					ActorUid:       actorUID,
					WorkerPodUid:   workerPodUID,
					SandboxRuntime: runtimeFor(t, rec),
					Spec:           spec,
					Snapshot:       lifecycleSnapshot(actorUID, snapshotName, 1, ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY),
				})
			}
			if err == nil {
				t.Fatalf("%s failed but the activation succeeded", rpc)
			}
			if worker.actorDirs[rpc] == nil {
				t.Fatalf("activation failed before %s: %v", rpc, err)
			}
			if len(provider.ReleaseCalls) != 0 {
				t.Errorf("ReleaseImage calls = %d, want 0", len(provider.ReleaseCalls))
			}
			got, err := imagecache.ReadSpec(ateletpath.OCIBundlePath(actorUID, "app"))
			if err != nil {
				t.Fatal(err)
			}
			if want := actorUID + "/app"; got == nil || got.HolderID != want {
				t.Errorf("overlay spec = %+v, want one recording holder %q", got, want)
			}
		})
	}
}

// A plugin that answers SetCredentials with ErrNotSupported gets no more
// SetCredentials until it reports a new instance_id. atelet then sends an
// empty auth key, and declines when the plugin needs credentials.
func TestImageSourceSetCredentialsUnsupported(t *testing.T) {
	provider := providermock.New("nydus")
	provider.SetCredentialsFunc = func(context.Context, *providerclient.SetCredentialsRequest) (*providerclient.SetCredentialsResult, error) {
		return nil, fmt.Errorf("%w: unimplemented", providerclient.ErrNotSupported)
	}
	images := imageSource{provider: provider, creds: &providerCredentials{}}
	const ref = "registry.example/app:1"
	if _, err := images.setCredentials(t.Context(), ref, false); !errors.Is(err, providerclient.ErrNotSupported) {
		t.Errorf("first setCredentials error = %v, want ErrNotSupported", err)
	}
	if key, err := images.setCredentials(t.Context(), "registry.example/tools:1", false); key != "" || err != nil {
		t.Errorf("setCredentials after ErrNotSupported = %q, %v; want an empty auth key", key, err)
	}
	if _, err := images.setCredentials(t.Context(), ref, true); !errors.Is(err, providerclient.ErrNotSupported) {
		t.Errorf("fresh setCredentials after ErrNotSupported error = %v, want ErrNotSupported", err)
	}
	if got := len(provider.SetCredentialsCalls); got != 1 {
		t.Errorf("SetCredentials calls = %d, want 1", got)
	}
	images.creds.reset()
	if _, err := images.setCredentials(t.Context(), ref, false); !errors.Is(err, providerclient.ErrNotSupported) {
		t.Errorf("setCredentials after reset error = %v, want ErrNotSupported", err)
	}
	if got := len(provider.SetCredentialsCalls); got != 2 {
		t.Errorf("SetCredentials calls after reset = %d, want 2", got)
	}
}

// ensure rewrites localhost refs with --localhost-registry-replacement before
// calling the image provider plugin, and keeps the original ref on fallback so
// imagecache still permits plain HTTP for the replaced registry.
func TestImageSourceEnsureRewritesLocalhostRegistry(t *testing.T) {
	host := imageVolumeTestRegistry(t)
	pushedRef := pushTestImage(t, host+"/app:v1", singleFileLayer(t, "app-bin", "hello"))
	_, digest, _ := strings.Cut(pushedRef, "@")
	origRef := "localhost:5001/app@" + digest
	wantPluginRef := host + "/app@" + digest
	wantAuthKey := host + "/app"

	for _, tc := range []struct {
		name    string
		decline bool
	}{
		{name: "plugin serves"},
		{name: "plugin declines and cache falls back", decline: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, err := imagecache.New(t.TempDir(), imagecache.WithLocalhostRegistryReplacement(host))
			if err != nil {
				t.Fatal(err)
			}
			rootfs := streamedRootfs(t)
			provider := providermock.New("nydus")
			provider.PrepareImageFunc = func(_ context.Context, _ *providerclient.PrepareRequest) (*providerclient.PrepareResult, error) {
				if tc.decline {
					return nil, providerclient.ErrNotSupported
				}
				res := streamedResult(rootfs)
				res.ImageDigest = digest
				return res, nil
			}

			images := imageSource{
				cache:     store,
				provider:  provider,
				gates:     preview.NewForTest(t, string(preview.GateImageProviderPlugin)),
				holders:   &providerHolderTracker{},
				creds:     &providerCredentials{},
				authModes: &providerAuthModes{},
			}
			img, err := images.ensure(t.Context(), origRef, "actor-1/app")
			if err != nil {
				t.Fatalf("ensure: %v", err)
			}
			if len(provider.SetCredentialsCalls) != 1 || provider.SetCredentialsCalls[0].ImageRef != wantPluginRef || provider.SetCredentialsCalls[0].AuthKey != wantAuthKey {
				t.Errorf("SetCredentials calls = %+v, want image %q authKey %q", provider.SetCredentialsCalls, wantPluginRef, wantAuthKey)
			}
			if len(provider.PrepareCalls) != 1 || provider.PrepareCalls[0].ImageRef != wantPluginRef || provider.PrepareCalls[0].AuthKey != wantAuthKey {
				t.Errorf("PrepareImage calls = %+v, want image %q authKey %q", provider.PrepareCalls, wantPluginRef, wantAuthKey)
			}
			if tc.decline {
				if img.ProviderRootfs != "" || len(img.LayerDirs) == 0 {
					t.Errorf("fallback image = %+v, want cache layers", img)
				}
			} else if img.ProviderRootfs != rootfs {
				t.Errorf("ProviderRootfs = %q, want %q", img.ProviderRootfs, rootfs)
			}
		})
	}
}

// PrepareImage failures where the plugin definitely did not create our holder
// (ALREADY_EXISTS, InvalidArgument, ErrNoPlugin) must not call ReleaseImage,
// while uncertain failures (such as DeadlineExceeded) still release.
func TestPrepareImageNoReleaseOnConflictInvalidOrNoPlugin(t *testing.T) {
	for _, tc := range []struct {
		name        string
		err         error
		wantRelease bool
	}{
		{name: "holder conflict", err: providerclient.ErrHolderConflict, wantRelease: false},
		{name: "invalid argument", err: status.Error(codes.InvalidArgument, "bad ref"), wantRelease: false},
		{name: "no plugin", err: providerclient.ErrNoPlugin, wantRelease: false},
		{name: "deadline exceeded", err: status.Error(codes.DeadlineExceeded, "timed out"), wantRelease: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			provider := providermock.New("nydus")
			provider.PrepareImageFunc = func(context.Context, *providerclient.PrepareRequest) (*providerclient.PrepareResult, error) {
				return nil, tc.err
			}
			images := imageSource{
				provider: provider,
				holders:  &providerHolderTracker{},
				creds:    &providerCredentials{},
			}
			_, err := images.prepareImage(t.Context(), "registry.example/app:1", "actor-1/app", "registry.example/app")
			if err == nil {
				t.Fatal("prepareImage succeeded, want error")
			}
			if got := len(provider.ReleaseCalls) > 0; got != tc.wantRelease {
				t.Errorf("ReleaseImage called = %v (calls=%d), want %v", got, len(provider.ReleaseCalls), tc.wantRelease)
			}
		})
	}
}

// When the monitor observed PLUGIN_STATE_DRAINING, imageSource skips
// SetCredentials and PrepareImage and falls back directly to imagecache.
func TestImageSourceSkipsPluginWhenDraining(t *testing.T) {
	host := imageVolumeTestRegistry(t)
	ref := pushTestImage(t, host+"/app:v1", singleFileLayer(t, "app-bin", "hello"))
	store, err := imagecache.New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	provider := providermock.New("nydus")
	var draining atomic.Bool
	draining.Store(true)
	images := imageSource{
		cache:     store,
		provider:  provider,
		gates:     preview.NewForTest(t, string(preview.GateImageProviderPlugin)),
		holders:   &providerHolderTracker{},
		creds:     &providerCredentials{},
		authModes: &providerAuthModes{},
		draining:  &draining,
	}
	img, err := images.ensure(t.Context(), ref, "actor-1/app")
	if err != nil {
		t.Fatalf("ensure while draining: %v", err)
	}
	if len(provider.SetCredentialsCalls) != 0 || len(provider.PrepareCalls) != 0 {
		t.Errorf("draining plugin received SetCredentials=%d PrepareImage=%d, want 0",
			len(provider.SetCredentialsCalls), len(provider.PrepareCalls))
	}
	if img.ProviderRootfs != "" || len(img.LayerDirs) == 0 {
		t.Errorf("ensure while draining = %+v, want cache fallback", img)
	}
}

// handleActorCrashed releases the actor's image provider holders only once the
// control plane accepts the crash report.
func TestHandleActorCrashedReleasesProviderHolders(t *testing.T) {
	useTempNodeDirs(t)
	const actorUID = "actor-crash-1"
	bundle := ateletpath.OCIBundlePath(actorUID, "app")
	if err := os.MkdirAll(bundle, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := imagecache.WriteSpec(bundle, &imagecache.OverlaySpec{
		ImageRef:    "registry.example/app:1",
		ImageDigest: "sha256:aaa",
		HolderID:    actorUID + "/app",
		AuthKey:     "registry.example/app",
		LowerDirs:   []string{"/plugin/0"},
	}); err != nil {
		t.Fatal(err)
	}
	provider := providermock.New("nydus")
	s := &Atelet{imageProvider: provider}

	// Rejected crash report must not release holders.
	if err := s.handleActorCrashed(t.Context(), actorUID, func() error {
		return status.Error(codes.FailedPrecondition, "stale activation")
	}); err == nil {
		t.Fatal("handleActorCrashed with error = nil, want error")
	}
	if len(provider.ReleaseCalls) != 0 {
		t.Fatalf("rejected crash report released %d holders, want 0", len(provider.ReleaseCalls))
	}

	// Accepted crash report must not hold lockActor across forward(). If a
	// newer Run/Restore bumps the actor generation while forward() runs,
	// handleActorCrashed keeps the newer activation's holder.
	if err := s.handleActorCrashed(t.Context(), actorUID, func() error {
		unlock, err := s.lockActor(t.Context(), actorUID)
		if err != nil {
			return err
		}
		s.bumpActorGen(actorUID)
		unlock()
		return nil
	}); err != nil {
		t.Fatalf("handleActorCrashed during concurrent activation: %v", err)
	}
	if len(provider.ReleaseCalls) != 0 {
		t.Fatalf("crash report released %d holders after newer activation started, want 0", len(provider.ReleaseCalls))
	}

	// Accepted crash report with unchanged generation removes spec and releases holder.
	if err := s.handleActorCrashed(t.Context(), actorUID, func() error { return nil }); err != nil {
		t.Fatalf("handleActorCrashed: %v", err)
	}
	if len(provider.ReleaseCalls) != 1 || provider.ReleaseCalls[0].HolderID != actorUID+"/app" {
		t.Errorf("ReleaseCalls = %+v, want [%s/app]", provider.ReleaseCalls, actorUID)
	}
	if spec, err := imagecache.ReadSpec(bundle); err != nil || spec != nil {
		t.Errorf("spec after crash = %+v, %v; want nil", spec, err)
	}
}

// When CheckpointWorkload succeeds but snapshot upload fails afterwards,
// Checkpoint still releases the actor's image provider holders immediately.
func TestFailedCheckpointReleasesProviderHoldersEarly(t *testing.T) {
	a := runPluginActor(t)
	provider := providermock.New("nydus")
	a.s.imageProvider = provider

	bundle := ateletpath.OCIBundlePath(pluginActorUID, "app")
	if err := os.MkdirAll(bundle, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := imagecache.WriteSpec(bundle, &imagecache.OverlaySpec{
		ImageRef:    "registry.example/app:1",
		ImageDigest: "sha256:aaa",
		HolderID:    pluginActorUID + "/app",
		AuthKey:     "registry.example/app",
		LowerDirs:   []string{"/plugin/0"},
	}); err != nil {
		t.Fatal(err)
	}

	a.store.putErr = errors.New("object store unavailable")
	if _, err := a.checkpoint(t, a.snapshot("failed-upload-snap", 1), ateletpb.UploadMode_UPLOAD_MODE_IMMEDIATE); err == nil {
		t.Fatal("Checkpoint succeeded despite upload error, want error")
	}
	if len(provider.ReleaseCalls) != 1 || provider.ReleaseCalls[0].HolderID != pluginActorUID+"/app" {
		t.Errorf("ReleaseCalls = %+v, want [%s/app]", provider.ReleaseCalls, pluginActorUID)
	}
	if spec, err := imagecache.ReadSpec(bundle); err != nil || spec != nil {
		t.Errorf("spec after failed checkpoint = %+v, %v; want nil", spec, err)
	}
}
