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

package snapshotter

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	snapshotsapi "github.com/containerd/containerd/api/services/snapshots/v1"
	"github.com/google/go-containerregistry/pkg/authn"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	imageprovider "go.ate.dev/substrate/api/imageprovider/v1preview"
	"go.ate.dev/substrate/internal/imageprovider/client"
	"go.ate.dev/substrate/internal/imageprovider/plugin"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

var testDiffIDs = []string{
	"sha256:1111111111111111111111111111111111111111111111111111111111111111",
	"sha256:2222222222222222222222222222222222222222222222222222222222222222",
}

type nopMounter struct{}

func (nopMounter) MountOverlay([]string, string) error { return nil }
func (nopMounter) BindReadOnly(string, string) error   { return nil }
func (nopMounter) Unmount(string) error                { return nil }

func TestNewBackendValidation(t *testing.T) {
	if _, err := New("/run/snap.sock", ""); err == nil {
		t.Error("New with empty snapshotter name succeeded, want error")
	}
	if _, err := New("", "snap"); err == nil {
		t.Error("New with empty socket and no client succeeded, want error")
	}
	if _, err := New("", "snap", WithSnapshotsClient(nil)); err == nil {
		t.Error("New with empty socket and nil client succeeded, want error")
	}
	if _, err := New("relative/snap.sock", "snap"); err == nil {
		t.Error("New with relative socket succeeded, want error")
	}
	if _, err := New("unix://relative/snap.sock", "snap"); err == nil {
		t.Error("New with relative unix:// socket succeeded, want error")
	}
	b, err := New("unix:///run//snap.sock", "snap", WithNamespace("k8s.io"))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if b.socket != "/run/snap.sock" {
		t.Errorf("socket = %q, want /run/snap.sock", b.socket)
	}
	if b.Snapshotter() != "snap" {
		t.Errorf("Snapshotter() = %q, want snap", b.Snapshotter())
	}

	// WithNamespaceContext does not duplicate the namespace header.
	ctx := b.WithNamespaceContext(b.WithNamespaceContext(t.Context()))
	md, _ := metadata.FromOutgoingContext(ctx)
	if got := md.Get(containerdNamespaceHeader); len(got) != 1 || got[0] != "k8s.io" {
		t.Errorf("namespace metadata = %v, want single [k8s.io]", got)
	}
}

func TestBackendClientAfterClose(t *testing.T) {
	dir := t.TempDir()
	b, err := New(filepath.Join(dir, "snap.sock"), "test-snap")
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := b.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := b.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if _, err := b.Client(); !errors.Is(err, plugin.ErrClosed) {
		t.Fatalf("Client after Close = %v, want plugin.ErrClosed", err)
	}
}

type cancelPrepareClient struct {
	*fakeSnapshotsClient
	cancel context.CancelFunc
}

func (c *cancelPrepareClient) Prepare(_ context.Context, _ *snapshotsapi.PrepareSnapshotRequest, _ ...grpc.CallOption) (*snapshotsapi.PrepareSnapshotResponse, error) {
	c.cancel()
	return nil, status.Error(codes.Canceled, "canceled")
}

// A canceled Prepare still cleans up its prepKey with an uncanceled context,
// and an AlreadyExists view failure does not add the pre-existing view key to
// ProviderState.
func TestBackendMountLayersCleanup(t *testing.T) {
	base := newFakeSnapshotsClient(t, testDiffIDs[:1])
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	snap := &cancelPrepareClient{fakeSnapshotsClient: base, cancel: cancel}
	b, err := New("", "test-snap", WithSnapshotsClient(snap))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	env := &plugin.MountEnv{
		ImageRef:     "example.com/app:v1",
		CanonicalRef: "example.com/app@sha256:1111",
		ImageDigest:  "sha256:1111",
		ChainInfos:   plugin.ComputeChainIDs(testDiffIDs[:1]),
		LayerDigests: testDiffIDs[:1],
	}
	if _, err := b.MountLayers(ctx, env); err == nil {
		t.Fatal("MountLayers succeeded on canceled Prepare, want error")
	}
	if got := base.removed(); len(got) != 1 || !strings.HasSuffix(got[0], "-prep") {
		t.Errorf("removed keys = %v, want prepKey cleaned up", got)
	}
	if !strings.Contains(base.removed()[0], "-"+mountRunPrefix+"-") {
		t.Errorf("prepKey = %q, want run prefix %q", base.removed()[0], mountRunPrefix)
	}

	// AlreadyExists on View must not return the viewKey for caller rollback.
	f2 := newFakeSnapshotsClient(t, testDiffIDs[:1])
	f2.viewErr = status.Error(codes.AlreadyExists, "existing view")
	b2, err := New("", "test-snap", WithSnapshotsClient(f2))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	mounted, err := b2.MountLayers(t.Context(), env)
	if err == nil {
		t.Fatal("MountLayers succeeded on AlreadyExists View, want error")
	}
	if mounted != nil && len(mounted.ProviderState) != 0 {
		t.Errorf("ProviderState = %s on AlreadyExists View, want empty", mounted.ProviderState)
	}
}

// A remote snapshotter that returns OK from Prepare declines the image with
// client.ErrNotSupported and has its prep snapshot removed.
func TestBackendMountLayersDecline(t *testing.T) {
	snap := newFakeSnapshotsClient(t, testDiffIDs[:1])
	snap.declinePrep = true
	b, err := New("", "test-snap", WithSnapshotsClient(snap))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	env := &plugin.MountEnv{
		ImageRef:     "example.com/app:v1",
		CanonicalRef: "example.com/app@sha256:1111",
		ImageDigest:  "sha256:1111",
		ChainInfos:   plugin.ComputeChainIDs(testDiffIDs[:1]),
		LayerDigests: testDiffIDs[:1],
	}
	if _, err := b.MountLayers(t.Context(), env); !errors.Is(err, client.ErrNotSupported) {
		t.Fatalf("MountLayers on decline = %v, want ErrNotSupported", err)
	}
	if got := snap.removed(); len(got) != 1 || !strings.HasSuffix(got[0], "-prep") {
		t.Errorf("removed keys = %v, want prepKey cleaned up", got)
	}
}

func TestBackendDriverIntegration(t *testing.T) {
	snap := newFakeSnapshotsClient(t, testDiffIDs)
	b, err := New("", "test-snap", WithSnapshotsClient(snap))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	dir := t.TempDir()
	root := filepath.Join(dir, "root-a")
	opts := append(b.Options(),
		plugin.WithWorkDir(filepath.Join(dir, "work")),
		plugin.WithMountRoots(root),
		plugin.WithMounter(nopMounter{}),
		plugin.WithIdleTTL(0),
		plugin.WithAuthRefresh(imageprovider.AuthRefresh_AUTH_REFRESH_NOT_NEEDED),
		plugin.WithImageResolver(func(context.Context, string, authn.Keychain, *client.AuthConfig) (string, *v1.Config, []string, []string, error) {
			return "sha256:deadbeef", &v1.Config{Entrypoint: []string{"/bin/app"}}, testDiffIDs, testDiffIDs, nil
		}),
	)
	d, err := plugin.NewDriver("test-provider", opts...)
	if err != nil {
		t.Fatalf("NewDriver: %v", err)
	}
	defer func() { _ = d.Close() }()

	if _, err := d.PrepareImage(t.Context(), root, &client.PrepareRequest{ImageRef: "example.com/app:v1", HolderID: "h1"}); err != nil {
		t.Fatalf("PrepareImage: %v", err)
	}
	snap.mu.Lock()
	views := len(snap.viewReqs)
	snap.mu.Unlock()
	if views != 2 {
		t.Fatalf("View calls = %d, want 2", views)
	}

	if err := d.ReleaseImage(t.Context(), root, &client.ReleaseRequest{HolderID: "h1"}); err != nil {
		t.Fatalf("ReleaseImage: %v", err)
	}
	if got := snap.removed(); len(got) != 2 {
		t.Errorf("removed keys = %v, want 2 views removed on teardown", got)
	}

	// MarshalState / Cleanup round-trip and defensive empty/invalid state handling.
	b.Cleanup(t.Context(), nil)
	b.Cleanup(t.Context(), json.RawMessage(`not-json`))
	b.Cleanup(t.Context(), MarshalState([]string{"v-extra"}))
	if got := snap.removed(); !slices.Contains(got, "v-extra") {
		t.Errorf("removed keys = %v, want v-extra", got)
	}

	// Closing the driver closes the backend.
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := b.Client(); !errors.Is(err, plugin.ErrClosed) {
		t.Errorf("Backend.Client after Driver.Close = %v, want ErrClosed", err)
	}
	if err := b.Probe(t.Context()); !errors.Is(err, plugin.ErrClosed) {
		t.Errorf("Backend.Probe after Close = %v, want ErrClosed", err)
	}
}

func TestBackendProbeNeedsSocket(t *testing.T) {
	b, err := New(filepath.Join(t.TempDir(), "missing.sock"), "test-snap")
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	root := t.TempDir()
	opts := append(b.Options(),
		plugin.WithWorkDir(t.TempDir()),
		plugin.WithMountRoots(root),
		plugin.WithAuthRefresh(imageprovider.AuthRefresh_AUTH_REFRESH_NOT_NEEDED),
	)
	d, err := plugin.NewDriver("test-provider", opts...)
	if err != nil {
		t.Fatalf("NewDriver: %v", err)
	}
	defer func() { _ = d.Close() }()
	ok, err := d.CanProvide(t.Context(), root, &client.CanProvideRequest{ImageRef: "example.com/app:v1"})
	if err != nil || ok {
		t.Errorf("CanProvide without snapshotter socket = (%v, %v), want (false, nil)", ok, err)
	}
}

type statErrSnapshotsClient struct {
	snapshotsapi.SnapshotsClient
	err error
}

func (c statErrSnapshotsClient) Stat(context.Context, *snapshotsapi.StatSnapshotRequest, ...grpc.CallOption) (*snapshotsapi.StatSnapshotResponse, error) {
	if c.err != nil {
		return nil, c.err
	}
	return &snapshotsapi.StatSnapshotResponse{}, nil
}

func TestBackendProbeRPC(t *testing.T) {
	for _, tc := range []struct {
		name    string
		statErr error
		wantErr bool
	}{
		{name: "ok"},
		{name: "not found", statErr: status.Error(codes.NotFound, "not found")},
		{name: "unavailable", statErr: status.Error(codes.Unavailable, "down"), wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, err := New("", "test-snap", WithSnapshotsClient(statErrSnapshotsClient{err: tc.statErr}))
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			err = b.Probe(t.Context())
			if (err != nil) != tc.wantErr {
				t.Errorf("Probe() = %v, wantErr %v", err, tc.wantErr)
			}
		})
	}
}
