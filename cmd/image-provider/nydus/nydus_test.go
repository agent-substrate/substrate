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
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	snapshotsapi "github.com/containerd/containerd/api/services/snapshots/v1"
	"github.com/containerd/containerd/api/types"
	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	"github.com/google/go-containerregistry/pkg/registry"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/empty"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/remote/transport"
	"github.com/google/go-containerregistry/pkg/v1/tarball"
	imageproviderpb "go.ate.dev/substrate/api/imageprovider/v1preview"
	"go.ate.dev/substrate/internal/imageprovider/client"
	"go.ate.dev/substrate/internal/imageprovider/plugin"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

const testImageRef = "registry.example.com/sandbox:nydus"

var (
	testBootstrapTar = mustLayerTar(map[string]string{"image/image.boot": "bootstrap"})
	testDiffIDs      = []string{
		"sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		tarSHA256(testBootstrapTar),
	}
	testLayerDigests = []string{
		"sha256:1111111111111111111111111111111111111111111111111111111111111111",
		"sha256:2222222222222222222222222222222222222222222222222222222222222222",
	}
)

func tarSHA256(b []byte) string {
	sum := sha256.Sum256(b)
	return "sha256:" + hex.EncodeToString(sum[:])
}

func mustLayerTar(files map[string]string) []byte {
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	keys := make([]string, 0, len(files))
	for k := range files {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, name := range keys {
		content := files[name]
		if err := tw.WriteHeader(&tar.Header{Name: name, Mode: 0o644, Size: int64(len(content))}); err != nil {
			panic(err)
		}
		if _, err := tw.Write([]byte(content)); err != nil {
			panic(err)
		}
	}
	if err := tw.Close(); err != nil {
		panic(err)
	}
	return buf.Bytes()
}

// fakeNydusSnapshots acts like containerd-nydus-grpc in fusedev mode: Prepare
// registers a data blob layer itself and returns AlreadyExists, and leaves any
// other layer for the plugin to fill in activeDir.
type fakeNydusSnapshots struct {
	snapshotsapi.SnapshotsClient

	activeDir           string
	viewMounts          []*types.Mount
	commitAlreadyExists bool

	mu         sync.Mutex
	committed  map[string]bool
	prepReqs   []*snapshotsapi.PrepareSnapshotRequest
	commitReqs []*snapshotsapi.CommitSnapshotRequest
	removed    []string
}

func (f *fakeNydusSnapshots) Prepare(_ context.Context, in *snapshotsapi.PrepareSnapshotRequest, _ ...grpc.CallOption) (*snapshotsapi.PrepareSnapshotResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.prepReqs = append(f.prepReqs, in)
	if in.GetLabels()[labelNydusBlob] == "true" {
		f.committed[in.GetLabels()["containerd.io/snapshot.ref"]] = true
		return nil, status.Error(codes.AlreadyExists, "already exists")
	}
	return &snapshotsapi.PrepareSnapshotResponse{
		Mounts: []*types.Mount{{Type: "bind", Source: f.activeDir, Options: []string{"rw", "rbind"}}},
	}, nil
}

func (f *fakeNydusSnapshots) Commit(_ context.Context, in *snapshotsapi.CommitSnapshotRequest, _ ...grpc.CallOption) (*emptypb.Empty, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.commitReqs = append(f.commitReqs, in)
	f.committed[in.GetName()] = true
	if f.commitAlreadyExists {
		return nil, status.Error(codes.AlreadyExists, "already committed")
	}
	return &emptypb.Empty{}, nil
}

func (f *fakeNydusSnapshots) View(_ context.Context, _ *snapshotsapi.ViewSnapshotRequest, _ ...grpc.CallOption) (*snapshotsapi.ViewSnapshotResponse, error) {
	return &snapshotsapi.ViewSnapshotResponse{Mounts: f.viewMounts}, nil
}

func (f *fakeNydusSnapshots) Remove(_ context.Context, in *snapshotsapi.RemoveSnapshotRequest, _ ...grpc.CallOption) (*emptypb.Empty, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.removed = append(f.removed, in.GetKey())
	return &emptypb.Empty{}, nil
}

func (f *fakeNydusSnapshots) Stat(_ context.Context, in *snapshotsapi.StatSnapshotRequest, _ ...grpc.CallOption) (*snapshotsapi.StatSnapshotResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.committed[in.GetKey()] {
		return &snapshotsapi.StatSnapshotResponse{
			Info: &snapshotsapi.Info{Name: in.GetKey(), Kind: snapshotsapi.Kind_COMMITTED},
		}, nil
	}
	return nil, status.Error(codes.NotFound, "not found")
}

// newTestDriver returns a nydusDriver backed by snaps and a fake mounter,
// together with its mountRoot and fakeMounter.
func newTestDriver(t *testing.T, cfg config, snaps snapshotsapi.SnapshotsClient, opts ...plugin.Option) (*nydusDriver, string, *fakeMounter) {
	t.Helper()
	mountRoot := filepath.Join(t.TempDir(), "mounts")
	if err := os.MkdirAll(mountRoot, 0o755); err != nil {
		t.Fatal(err)
	}
	mounter := newFakeMounter()
	if cfg.FuseDevPath == "" {
		cfg.FuseDevPath = "/dev/null"
	}
	if cfg.DockerConfigPath == "" {
		cfg.DockerConfigPath = filepath.Join(t.TempDir(), "config.json")
	}
	cfg.SnapshotsClient = snaps
	baseOpts := []plugin.Option{
		plugin.WithWorkDir(filepath.Join(t.TempDir(), "work")),
		plugin.WithMountRoots(mountRoot),
		plugin.WithMounter(mounter),
	}
	if !cfg.InsecureRegistry {
		baseOpts = append(baseOpts, plugin.WithImageResolver(func(context.Context, string, authn.Keychain, *client.AuthConfig) (*plugin.ResolvedImage, error) {
			return &plugin.ResolvedImage{Digest: "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc", Config: &v1.Config{}, DiffIDs: testDiffIDs, LayerDigests: testLayerDigests}, nil
		}))
	}
	cfg.DriverOpts = append(baseOpts, opts...)
	d, err := newNydusDriver(cfg)
	if err != nil {
		t.Fatalf("newNydusDriver: %v", err)
	}
	t.Cleanup(func() { _ = d.Close() })
	return d, mountRoot, mounter
}

// serve serves d on a Unix socket and returns a client scoped to mountRoot.
func serve(t *testing.T, d *nydusDriver, mountRoot string) *client.GRPCClient {
	t.Helper()
	dir, err := os.MkdirTemp("", "ipp-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	sock := filepath.Join(dir, "p.sock")
	lis, err := plugin.ListenUnixSocket(sock)
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	imageproviderpb.RegisterImageProviderPluginServer(srv, plugin.NewServer(d.Driver))
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	c, err := client.NewGRPCClient(sock, mountRoot)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func layerTar(t *testing.T, files map[string]string) []byte {
	t.Helper()
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	for name, content := range files {
		if err := tw.WriteHeader(&tar.Header{Name: name, Mode: 0o644, Size: int64(len(content))}); err != nil {
			t.Fatal(err)
		}
		if _, err := tw.Write([]byte(content)); err != nil {
			t.Fatal(err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestVerifyFuseDevice(t *testing.T) {
	regFile := filepath.Join(t.TempDir(), "not-a-char-dev")
	if err := os.WriteFile(regFile, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name          string
		path          string
		wantErrSubstr string
	}{
		{name: "char_device", path: "/dev/null"},
		{name: "regular_file", path: regFile, wantErrSubstr: "not a character device"},
		{name: "missing", path: filepath.Join(t.TempDir(), "missing"), wantErrSubstr: "FUSE device unavailable"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := verifyFuseDevice(tc.path)
			if tc.wantErrSubstr == "" {
				if err != nil {
					t.Fatalf("verifyFuseDevice: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErrSubstr) {
				t.Fatalf("verifyFuseDevice = %v, want error containing %q", err, tc.wantErrSubstr)
			}
		})
	}
}

func TestPrepareImageMountsBootstrap(t *testing.T) {
	activeDir := t.TempDir()
	fuseDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(fuseDir, "hello.txt"), []byte("fusedev"), 0o644); err != nil {
		t.Fatal(err)
	}
	snaps := &fakeNydusSnapshots{
		committed:  make(map[string]bool),
		activeDir:  activeDir,
		viewMounts: []*types.Mount{{Type: "bind", Source: fuseDir, Options: []string{"ro", "rbind"}}},
	}
	bootstrap := layerTar(t, map[string]string{"image/image.boot": "bootstrap"})

	d, mountRoot, mounter := newTestDriver(t, config{
		LayerAnnotations: func(context.Context, string, authn.Keychain, *client.AuthConfig) ([]map[string]string, error) {
			return []map[string]string{
				{labelNydusBlob: "true"},
				{labelNydusBootstrap: "true", labelNydusFSVersion: "6"},
			}, nil
		},
		LayerReader: func(_ context.Context, _ string, _ authn.Keychain, _ *client.AuthConfig, i int, layerDigest string) (io.ReadCloser, error) {
			if i != 1 || layerDigest != testLayerDigests[1] {
				return nil, errors.New("read a layer other than the bootstrap")
			}
			return io.NopCloser(bytes.NewReader(bootstrap)), nil
		},
	}, snaps, plugin.WithIdleTTL(0))
	c := serve(t, d, mountRoot)

	res, err := c.PrepareImage(t.Context(), &client.PrepareRequest{
		ImageRef: testImageRef,
		Form:     imageproviderpb.ImageForm_IMAGE_FORM_ROOTFS,
		HolderID: "actor-1/app",
	})
	if err != nil {
		t.Fatalf("PrepareImage: %v", err)
	}
	if res.ProviderName != providerName {
		t.Errorf("ProviderName = %q, want %q", res.ProviderName, providerName)
	}
	if res.AuthRefresh != imageproviderpb.AuthRefresh_AUTH_REFRESH_NOT_NEEDED {
		t.Errorf("AuthRefresh for anonymous holder = %v, want AUTH_REFRESH_NOT_NEEDED", res.AuthRefresh)
	}
	if res.Rootfs == nil || !strings.HasPrefix(res.Rootfs.Dir, mountRoot+string(filepath.Separator)) {
		t.Fatalf("Rootfs = %+v, want Dir under %q", res.Rootfs, mountRoot)
	}
	if got := mounter.snapshot()[res.Rootfs.Dir]; got != fuseDir {
		t.Errorf("bind source for %s = %q, want %q", res.Rootfs.Dir, got, fuseDir)
	}
	if got, err := os.ReadFile(filepath.Join(activeDir, "image", "image.boot")); err != nil || string(got) != "bootstrap" {
		t.Errorf("reading unpacked bootstrap = (%q, %v), want bootstrap", got, err)
	}
	chains := plugin.ComputeChainIDs(testDiffIDs)
	snaps.mu.Lock()
	var committed []string
	for _, r := range snaps.commitReqs {
		committed = append(committed, r.GetName())
	}
	snaps.mu.Unlock()
	if !slices.Equal(committed, []string{chains[1].ChainID}) {
		t.Errorf("committed %v, want bootstrap chain [%s]", committed, chains[1].ChainID)
	}

	if err := c.ReleaseImage(t.Context(), &client.ReleaseRequest{HolderID: "actor-1/app"}); err != nil {
		t.Fatalf("ReleaseImage: %v", err)
	}
	if got := mounter.snapshot(); len(got) != 0 {
		t.Errorf("mounts remaining after ReleaseImage = %v, want empty", got)
	}
	snaps.mu.Lock()
	removedCount := len(snaps.removed)
	snaps.mu.Unlock()
	if removedCount == 0 {
		t.Error("snapshotter Remove was not called on teardown")
	}
}

func TestPrepareImageDeclinesNonNydusImages(t *testing.T) {
	for _, tc := range []struct {
		name        string
		annotations []map[string]string
	}{
		{name: "oci_image", annotations: []map[string]string{{}, {}}},
		{name: "rafs_v5", annotations: []map[string]string{{labelNydusBlob: "true"}, {labelNydusBootstrap: "true", labelNydusFSVersion: "5"}}},
		{name: "rafs_missing_version", annotations: []map[string]string{{labelNydusBlob: "true"}, {labelNydusBootstrap: "true"}}},
		{name: "mixed_oci_and_nydus", annotations: []map[string]string{{}, {labelNydusBootstrap: "true", labelNydusFSVersion: "6"}}},
		{name: "multiple_bootstraps", annotations: []map[string]string{{labelNydusBootstrap: "true", labelNydusFSVersion: "6"}, {labelNydusBootstrap: "true", labelNydusFSVersion: "6"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			snaps := &fakeNydusSnapshots{committed: make(map[string]bool), activeDir: t.TempDir()}
			d, mountRoot, _ := newTestDriver(t, config{
				LayerAnnotations: func(context.Context, string, authn.Keychain, *client.AuthConfig) ([]map[string]string, error) {
					return tc.annotations, nil
				},
			}, snaps)
			c := serve(t, d, mountRoot)
			_, err := c.PrepareImage(t.Context(), &client.PrepareRequest{
				ImageRef: testImageRef,
				Form:     imageproviderpb.ImageForm_IMAGE_FORM_ROOTFS,
				HolderID: "actor-1/app",
			})
			if !errors.Is(err, client.ErrNotSupported) {
				t.Fatalf("PrepareImage = %v, want ErrNotSupported", err)
			}
		})
	}
}

func TestPrepareImageManifestLayerCountMismatch(t *testing.T) {
	snaps := &fakeNydusSnapshots{committed: make(map[string]bool), activeDir: t.TempDir()}
	d, mountRoot, _ := newTestDriver(t, config{
		LayerAnnotations: func(context.Context, string, authn.Keychain, *client.AuthConfig) ([]map[string]string, error) {
			return []map[string]string{
				{labelNydusBlob: "true"},
				{labelNydusBlob: "true"},
				{labelNydusBootstrap: "true", labelNydusFSVersion: "6"},
			}, nil
		},
	}, snaps)
	c := serve(t, d, mountRoot)
	if _, err := c.PrepareImage(t.Context(), &client.PrepareRequest{
		ImageRef: testImageRef,
		Form:     imageproviderpb.ImageForm_IMAGE_FORM_ROOTFS,
		HolderID: "actor-1/app",
	}); err == nil {
		t.Fatal("PrepareImage succeeded with 3 manifest annotations for 2 ChainInfos, want error")
	}
}

func TestMountLayersFailsOnSyncError(t *testing.T) {
	nydusAnns := func(context.Context, string, authn.Keychain, *client.AuthConfig) ([]map[string]string, error) {
		return []map[string]string{
			{labelNydusBlob: "true"},
			{labelNydusBootstrap: "true", labelNydusFSVersion: "6"},
		}, nil
	}

	t.Run("client_write_error", func(t *testing.T) {
		snaps := &fakeNydusSnapshots{committed: make(map[string]bool), activeDir: t.TempDir()}
		d, mountRoot, _ := newTestDriver(t, config{
			// Passing a directory as config path forces dockerSyncer.Sync to fail.
			DockerConfigPath: t.TempDir(),
			LayerAnnotations: nydusAnns,
		}, snaps)
		c := serve(t, d, mountRoot)
		if _, err := c.SetCredentials(t.Context(), &client.SetCredentialsRequest{
			AuthKey:    "k1",
			ImageRef:   testImageRef,
			AuthConfig: &client.AuthConfig{Username: "u", Password: "p"},
		}); err != nil {
			t.Fatalf("SetCredentials: %v", err)
		}
		if _, err := c.PrepareImage(t.Context(), &client.PrepareRequest{
			ImageRef: testImageRef,
			Form:     imageproviderpb.ImageForm_IMAGE_FORM_ROOTFS,
			HolderID: "h1",
			AuthKey:  "k1",
		}); err == nil {
			t.Fatal("PrepareImage succeeded despite failed docker config write")
		}
	})

	t.Run("self_renewal_write_error", func(t *testing.T) {
		snaps := &fakeNydusSnapshots{committed: make(map[string]bool), activeDir: t.TempDir()}
		renewalOpts, err := plugin.CredentialRenewalOptions(plugin.CredentialRenewalSelf)
		if err != nil {
			t.Fatal(err)
		}
		opts := append(renewalOpts, plugin.WithKeychain(staticKeychain{username: "u", password: "p"}))
		d, mountRoot, _ := newTestDriver(t, config{
			// Passing a directory as config path forces dockerSyncer.Sync to fail.
			DockerConfigPath: t.TempDir(),
			UseKeychain:      true,
			LayerAnnotations: nydusAnns,
		}, snaps, opts...)
		c := serve(t, d, mountRoot)
		if _, err := c.SetCredentials(t.Context(), &client.SetCredentialsRequest{
			AuthKey:    "k1",
			ImageRef:   testImageRef,
			AuthConfig: &client.AuthConfig{Username: "u", Password: "p"},
		}); err != nil {
			t.Fatalf("SetCredentials: %v", err)
		}
		if _, err := c.PrepareImage(t.Context(), &client.PrepareRequest{
			ImageRef: testImageRef,
			Form:     imageproviderpb.ImageForm_IMAGE_FORM_ROOTFS,
			HolderID: "h1",
			AuthKey:  "k1",
		}); err == nil {
			t.Fatal("PrepareImage succeeded despite failed docker config write in self-renewal mode")
		}
	})

	t.Run("token_only_declined", func(t *testing.T) {
		snaps := &fakeNydusSnapshots{committed: make(map[string]bool), activeDir: t.TempDir()}
		d, mountRoot, _ := newTestDriver(t, config{LayerAnnotations: nydusAnns}, snaps)
		c := serve(t, d, mountRoot)
		if _, err := c.SetCredentials(t.Context(), &client.SetCredentialsRequest{
			AuthKey:    "k1",
			ImageRef:   testImageRef,
			AuthConfig: &client.AuthConfig{IdentityToken: "id-tok"},
		}); err != nil {
			t.Fatalf("SetCredentials: %v", err)
		}
		_, err := c.PrepareImage(t.Context(), &client.PrepareRequest{
			ImageRef: testImageRef,
			Form:     imageproviderpb.ImageForm_IMAGE_FORM_ROOTFS,
			HolderID: "h1",
			AuthKey:  "k1",
		})
		if !errors.Is(err, client.ErrNotSupported) {
			t.Fatalf("PrepareImage err = %v, want client.ErrNotSupported", err)
		}
	})
}

func TestCommitAlreadyExistsCleansPrepKey(t *testing.T) {
	activeDir := t.TempDir()
	fuseDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(fuseDir, "ok"), []byte("ok"), 0o644); err != nil {
		t.Fatal(err)
	}
	snaps := &fakeNydusSnapshots{
		committed:           make(map[string]bool),
		activeDir:           activeDir,
		viewMounts:          []*types.Mount{{Type: "bind", Source: fuseDir, Options: []string{"ro", "rbind"}}},
		commitAlreadyExists: true,
	}
	bootstrap := layerTar(t, map[string]string{"image/image.boot": "bootstrap"})
	d, mountRoot, _ := newTestDriver(t, config{
		LayerAnnotations: func(context.Context, string, authn.Keychain, *client.AuthConfig) ([]map[string]string, error) {
			return []map[string]string{
				{labelNydusBlob: "true"},
				{labelNydusBootstrap: "true", labelNydusFSVersion: "6"},
			}, nil
		},
		LayerReader: func(context.Context, string, authn.Keychain, *client.AuthConfig, int, string) (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader(bootstrap)), nil
		},
	}, snaps)
	c := serve(t, d, mountRoot)
	if _, err := c.PrepareImage(t.Context(), &client.PrepareRequest{
		ImageRef: testImageRef,
		Form:     imageproviderpb.ImageForm_IMAGE_FORM_ROOTFS,
		HolderID: "h1",
	}); err != nil {
		t.Fatalf("PrepareImage: %v", err)
	}
	snaps.mu.Lock()
	defer snaps.mu.Unlock()
	if len(snaps.removed) != 1 || !strings.HasSuffix(snaps.removed[0], "-l1-prep") {
		t.Errorf("removed snapshots = %v, want the unconsumed -l1-prep key", snaps.removed)
	}
}

func TestProbeDetectsGenerationChange(t *testing.T) {
	genPath := filepath.Join(t.TempDir(), "generation")
	writeGenFile(t, genPath, "gen-1\n")
	snaps := &fakeNydusSnapshots{committed: make(map[string]bool)}
	d, _, _ := newTestDriver(t, config{
		GenerationFile: genPath,
		Generation:     "gen-1",
	}, snaps)
	if err := d.probe(t.Context()); err != nil {
		t.Fatalf("probe with matching generation: %v", err)
	}
	writeGenFile(t, genPath, "gen-2\n")
	if err := d.probe(t.Context()); err == nil {
		t.Error("probe passed after generation changed")
	}
}

func TestExtractViewMountDirRejectsEROFS(t *testing.T) {
	for _, tc := range []struct {
		name          string
		mounts        []*types.Mount
		wantDir       string
		wantErrSubstr string
	}{
		{
			name:    "bind_mount",
			mounts:  []*types.Mount{{Type: "bind", Source: "/var/lib/ate/nydus/mnt", Options: []string{"ro", "rbind"}}},
			wantDir: "/var/lib/ate/nydus/mnt",
		},
		{
			name:          "erofs_mount_rejected",
			mounts:        []*types.Mount{{Type: "erofs", Source: "erofs", Options: []string{"ro", "fsid=f1"}}},
			wantErrSubstr: "--fs-driver=fusedev",
		},
		{
			name:          "empty_mounts",
			wantErrSubstr: "no mount directory",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := extractViewMountDir(tc.mounts)
			if tc.wantErrSubstr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErrSubstr) {
					t.Fatalf("extractViewMountDir = (%q, %v), want error containing %q", got, err, tc.wantErrSubstr)
				}
				return
			}
			if err != nil || got != tc.wantDir {
				t.Fatalf("extractViewMountDir = (%q, %v), want (%q, nil)", got, err, tc.wantDir)
			}
		})
	}
}

func TestSetCredentialsRefreshesDockerConfig(t *testing.T) {
	activeDir := t.TempDir()
	fuseDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(fuseDir, "hello.txt"), []byte("ok"), 0o644); err != nil {
		t.Fatal(err)
	}
	dockerCfgPath := filepath.Join(t.TempDir(), "docker", "config.json")
	snaps := &fakeNydusSnapshots{
		committed:  make(map[string]bool),
		activeDir:  activeDir,
		viewMounts: []*types.Mount{{Type: "bind", Source: fuseDir, Options: []string{"ro", "rbind"}}},
	}
	bootstrap := layerTar(t, map[string]string{"image/image.boot": "bootstrap"})

	d, mountRoot, _ := newTestDriver(t, config{
		DockerConfigPath: dockerCfgPath,
		LayerAnnotations: func(context.Context, string, authn.Keychain, *client.AuthConfig) ([]map[string]string, error) {
			return []map[string]string{
				{labelNydusBlob: "true"},
				{labelNydusBootstrap: "true", labelNydusFSVersion: "6"},
			}, nil
		},
		LayerReader: func(context.Context, string, authn.Keychain, *client.AuthConfig, int, string) (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader(bootstrap)), nil
		},
	}, snaps)
	c := serve(t, d, mountRoot)

	if _, err := c.SetCredentials(t.Context(), &client.SetCredentialsRequest{
		AuthKey:    "k1",
		ImageRef:   testImageRef,
		AuthConfig: &client.AuthConfig{Username: "u1", Password: "p1"},
	}); err != nil {
		t.Fatalf("SetCredentials initial: %v", err)
	}
	prepRes, err := c.PrepareImage(t.Context(), &client.PrepareRequest{
		ImageRef: testImageRef,
		Form:     imageproviderpb.ImageForm_IMAGE_FORM_ROOTFS,
		HolderID: "actor-1/app",
		AuthKey:  "k1",
	})
	if err != nil {
		t.Fatalf("PrepareImage: %v", err)
	}
	if prepRes.AuthRefresh != imageproviderpb.AuthRefresh_AUTH_REFRESH_REQUIRED {
		t.Errorf("AuthRefresh for authenticated holder = %v, want AUTH_REFRESH_REQUIRED", prepRes.AuthRefresh)
	}
	if got := readDockerConfig(t, dockerCfgPath).Auths["registry.example.com"]; got.Username != "u1" || got.Password != "p1" {
		t.Fatalf("initial docker config = %+v, want u1/p1", got)
	}

	if _, err := c.SetCredentials(t.Context(), &client.SetCredentialsRequest{
		AuthKey:    "k1",
		ImageRef:   testImageRef,
		AuthConfig: &client.AuthConfig{Username: "u2", Password: "p2"},
	}); err != nil {
		t.Fatalf("SetCredentials refresh: %v", err)
	}
	if got := readDockerConfig(t, dockerCfgPath).Auths["registry.example.com"]; got.Username != "u2" || got.Password != "p2" {
		t.Fatalf("refreshed docker config = %+v, want u2/p2", got)
	}

	// Re-sending identical credentials within dockerCredsCacheTTL still writes
	// config.json in case it was reset.
	if err := os.WriteFile(dockerCfgPath, []byte(`{"auths":{}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := c.SetCredentials(t.Context(), &client.SetCredentialsRequest{
		AuthKey:    "k1",
		ImageRef:   testImageRef,
		AuthConfig: &client.AuthConfig{Username: "u2", Password: "p2"},
	}); err != nil {
		t.Fatalf("SetCredentials retry: %v", err)
	}
	if got := readDockerConfig(t, dockerCfgPath).Auths["registry.example.com"]; got.Username != "u2" || got.Password != "p2" {
		t.Fatalf("retried docker config = %+v, want u2/p2 rewritten", got)
	}
}

func TestInsecureRegistryReadsPlainHTTPAndCachesManifest(t *testing.T) {
	var manifestGets atomic.Int32
	base := registry.New()
	reg := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/manifests/") {
			manifestGets.Add(1)
		}
		base.ServeHTTP(w, r)
	}))
	defer reg.Close()
	host := strings.TrimPrefix(reg.URL, "http://")
	tag, err := name.NewTag(host+"/sandbox:v1", name.Insecure)
	if err != nil {
		t.Fatal(err)
	}
	wantBoot := layerTar(t, map[string]string{"image/image.boot": "bootstrap"})
	bootLayer, err := tarball.LayerFromOpener(func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(wantBoot)), nil
	})
	if err != nil {
		t.Fatal(err)
	}
	img, err := mutate.Append(empty.Image, mutate.Addendum{
		Layer: bootLayer,
		Annotations: map[string]string{
			labelNydusBootstrap: "true",
			labelNydusFSVersion: "6",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := remote.Write(tag, img); err != nil {
		t.Fatal(err)
	}

	activeDir := t.TempDir()
	fuseDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(fuseDir, "ok"), []byte("ok"), 0o644); err != nil {
		t.Fatal(err)
	}
	snaps := &fakeNydusSnapshots{
		committed:  make(map[string]bool),
		activeDir:  activeDir,
		viewMounts: []*types.Mount{{Type: "bind", Source: fuseDir, Options: []string{"ro", "rbind"}}},
	}
	d, mountRoot, _ := newTestDriver(t, config{InsecureRegistry: true}, snaps)
	c := serve(t, d, mountRoot)

	if _, err := c.PrepareImage(t.Context(), &client.PrepareRequest{
		ImageRef: tag.String(),
		Form:     imageproviderpb.ImageForm_IMAGE_FORM_ROOTFS,
		HolderID: "h1",
	}); err != nil {
		t.Fatalf("PrepareImage: %v", err)
	}
	if got := manifestGets.Load(); got != 1 {
		t.Errorf("manifest GET count = %d, want 1 (cached from resolveImage)", got)
	}
	if got, err := os.ReadFile(filepath.Join(activeDir, "image", "image.boot")); err != nil || string(got) != "bootstrap" {
		t.Errorf("unpacked bootstrap = (%q, %v), want bootstrap", got, err)
	}
}

func TestUntrustedManifestAnnotationsStripped(t *testing.T) {
	activeDir := t.TempDir()
	fuseDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(fuseDir, "ok"), []byte("ok"), 0o644); err != nil {
		t.Fatal(err)
	}
	snaps := &fakeNydusSnapshots{
		committed:  make(map[string]bool),
		activeDir:  activeDir,
		viewMounts: []*types.Mount{{Type: "bind", Source: fuseDir, Options: []string{"ro", "rbind"}}},
	}
	bootstrap := layerTar(t, map[string]string{"image/image.boot": "bootstrap"})
	d, mountRoot, _ := newTestDriver(t, config{
		LayerAnnotations: func(context.Context, string, authn.Keychain, *client.AuthConfig) ([]map[string]string, error) {
			return []map[string]string{
				{
					labelNydusBlob:                                "true",
					"containerd.io/snapshot.ref":                  "victim-chain",
					"containerd.io/snapshot/cri.manifest-digest":  "sha256:spoofed",
					"containerd.io/snapshot/nydus-proxy-mode":     "true",
					"containerd.io/snapshot/nydus-image-pulluser": "evil",
				},
				{
					labelNydusBootstrap:          "true",
					labelNydusFSVersion:          "6",
					"containerd.io/snapshot.ref": "victim-bootstrap",
				},
			}, nil
		},
		LayerReader: func(context.Context, string, authn.Keychain, *client.AuthConfig, int, string) (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader(bootstrap)), nil
		},
	}, snaps)
	c := serve(t, d, mountRoot)

	if _, err := c.PrepareImage(t.Context(), &client.PrepareRequest{
		ImageRef: testImageRef,
		Form:     imageproviderpb.ImageForm_IMAGE_FORM_ROOTFS,
		HolderID: "h1",
	}); err != nil {
		t.Fatalf("PrepareImage: %v", err)
	}
	chains := plugin.ComputeChainIDs(testDiffIDs)
	snaps.mu.Lock()
	defer snaps.mu.Unlock()
	if len(snaps.prepReqs) != 2 {
		t.Fatalf("Prepare calls = %d, want 2", len(snaps.prepReqs))
	}
	for i, req := range snaps.prepReqs {
		labels := req.GetLabels()
		if got := labels["containerd.io/snapshot.ref"]; got != chains[i].ChainID {
			t.Errorf("layer %d snapshot.ref = %q, want %q", i, got, chains[i].ChainID)
		}
		for _, forbidden := range []string{"containerd.io/snapshot/nydus-proxy-mode", "containerd.io/snapshot/nydus-image-pulluser"} {
			if _, ok := labels[forbidden]; ok {
				t.Errorf("layer %d forwarded disallowed annotation %q", i, forbidden)
			}
		}
		if got := labels["containerd.io/snapshot/cri.manifest-digest"]; got == "sha256:spoofed" {
			t.Errorf("layer %d cri.manifest-digest was overwritten by manifest annotation", i)
		}
	}
}

func TestAnonymousPrepareDoesNotLeakKeychainCredentials(t *testing.T) {
	activeDir := t.TempDir()
	fuseDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(fuseDir, "ok"), []byte("ok"), 0o644); err != nil {
		t.Fatal(err)
	}
	dockerCfgPath := filepath.Join(t.TempDir(), "docker", "config.json")
	snaps := &fakeNydusSnapshots{
		committed:  make(map[string]bool),
		activeDir:  activeDir,
		viewMounts: []*types.Mount{{Type: "bind", Source: fuseDir, Options: []string{"ro", "rbind"}}},
	}
	bootstrap := layerTar(t, map[string]string{"image/image.boot": "bootstrap"})
	d, mountRoot, _ := newTestDriver(t, config{
		DockerConfigPath: dockerCfgPath,
		UseKeychain:      true,
		LayerAnnotations: func(_ context.Context, _ string, kc authn.Keychain, _ *client.AuthConfig) ([]map[string]string, error) {
			if kc != nil {
				return nil, errors.New("anonymous prepare received non-nil keychain")
			}
			return []map[string]string{
				{labelNydusBlob: "true"},
				{labelNydusBootstrap: "true", labelNydusFSVersion: "6"},
			}, nil
		},
		LayerReader: func(_ context.Context, _ string, kc authn.Keychain, _ *client.AuthConfig, _ int, _ string) (io.ReadCloser, error) {
			if kc != nil {
				return nil, errors.New("anonymous prepare received non-nil keychain")
			}
			return io.NopCloser(bytes.NewReader(bootstrap)), nil
		},
	}, snaps, plugin.WithKeychain(staticKeychain{username: "ambient-user", password: "ambient-secret"}))
	c := serve(t, d, mountRoot)

	if _, err := c.PrepareImage(t.Context(), &client.PrepareRequest{
		ImageRef: testImageRef,
		Form:     imageproviderpb.ImageForm_IMAGE_FORM_ROOTFS,
		HolderID: "anon-1",
	}); err != nil {
		t.Fatalf("PrepareImage: %v", err)
	}
	if _, err := os.Stat(dockerCfgPath); !os.IsNotExist(err) {
		t.Errorf("anonymous prepare wrote ambient credentials to %s (err=%v)", dockerCfgPath, err)
	}
}

func TestWrapRegistryAuthError(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		auth   *client.AuthConfig
		want   error
	}{
		{name: "401_with_auth", status: http.StatusUnauthorized, auth: &client.AuthConfig{Username: "u"}, want: client.ErrCredentialsRejected},
		{name: "403_with_auth", status: http.StatusForbidden, auth: &client.AuthConfig{Username: "u"}, want: client.ErrCredentialsRejected},
		{name: "401_anonymous", status: http.StatusUnauthorized, want: plugin.ErrCredentialsNotSupported},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := wrapRegistryAuthError(&transport.Error{StatusCode: tc.status}, tc.auth)
			if !errors.Is(err, tc.want) {
				t.Errorf("wrapRegistryAuthError = %v, want %v", err, tc.want)
			}
		})
	}
}

func TestCommitLayerRejectsBootstrapDiffIDMismatch(t *testing.T) {
	activeDir := t.TempDir()
	fuseDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(fuseDir, "ok"), []byte("ok"), 0o644); err != nil {
		t.Fatal(err)
	}
	snaps := &fakeNydusSnapshots{
		committed:  make(map[string]bool),
		activeDir:  activeDir,
		viewMounts: []*types.Mount{{Type: "bind", Source: fuseDir, Options: []string{"ro", "rbind"}}},
	}
	poisoned := layerTar(t, map[string]string{"image/image.boot": "poisoned-bootstrap"})
	d, mountRoot, _ := newTestDriver(t, config{
		LayerAnnotations: func(context.Context, string, authn.Keychain, *client.AuthConfig) ([]map[string]string, error) {
			return []map[string]string{
				{labelNydusBlob: "true"},
				{labelNydusBootstrap: "true", labelNydusFSVersion: "6"},
			}, nil
		},
		LayerReader: func(context.Context, string, authn.Keychain, *client.AuthConfig, int, string) (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader(poisoned)), nil
		},
	}, snaps)
	c := serve(t, d, mountRoot)

	_, err := c.PrepareImage(t.Context(), &client.PrepareRequest{
		ImageRef: testImageRef,
		Form:     imageproviderpb.ImageForm_IMAGE_FORM_ROOTFS,
		HolderID: "h1",
	})
	if err == nil || !strings.Contains(err.Error(), "chain ID mismatch") {
		t.Fatalf("PrepareImage err = %v, want chain ID mismatch", err)
	}
	snaps.mu.Lock()
	defer snaps.mu.Unlock()
	if len(snaps.commitReqs) != 0 {
		t.Errorf("Commit was called %d times on mismatched bootstrap, want 0", len(snaps.commitReqs))
	}
	if len(snaps.removed) != 1 || !strings.HasSuffix(snaps.removed[0], "-l1-prep") {
		t.Errorf("removed snapshots = %v, want failed -l1-prep cleaned up", snaps.removed)
	}
}

func TestDualFormatIndexPrefersNydusManifest(t *testing.T) {
	for _, tc := range []struct {
		name           string
		nydusOSFeature bool
	}{
		{name: "without_index_hint", nydusOSFeature: false},
		{name: "with_os_feature_hint", nydusOSFeature: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reg := httptest.NewServer(registry.New())
			defer reg.Close()
			host := strings.TrimPrefix(reg.URL, "http://")

			plainTar := layerTar(t, map[string]string{"etc/hello": "plain"})
			plainLayer, err := tarball.LayerFromOpener(func() (io.ReadCloser, error) {
				return io.NopCloser(bytes.NewReader(plainTar)), nil
			})
			if err != nil {
				t.Fatal(err)
			}
			plainImg, err := mutate.AppendLayers(empty.Image, plainLayer)
			if err != nil {
				t.Fatal(err)
			}

			bootTar := layerTar(t, map[string]string{"image/image.boot": "dual-bootstrap"})
			bootLayer, err := tarball.LayerFromOpener(func() (io.ReadCloser, error) {
				return io.NopCloser(bytes.NewReader(bootTar)), nil
			})
			if err != nil {
				t.Fatal(err)
			}
			nydusImg, err := mutate.Append(empty.Image, mutate.Addendum{
				Layer: bootLayer,
				Annotations: map[string]string{
					labelNydusBootstrap: "true",
					labelNydusFSVersion: "6",
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			nydusManifestDigest, err := nydusImg.Digest()
			if err != nil {
				t.Fatal(err)
			}

			hostPlat := v1.Platform{OS: runtime.GOOS, Architecture: runtime.GOARCH}
			nydusPlat := hostPlat
			if tc.nydusOSFeature {
				nydusPlat.OSFeatures = []string{nydusOSFeature}
			}
			// Put plain OCI first, matching nydusify convert --merge-manifest.
			idx := mutate.AppendManifests(empty.Index,
				mutate.IndexAddendum{Add: plainImg, Descriptor: v1.Descriptor{Platform: &hostPlat}},
				mutate.IndexAddendum{Add: nydusImg, Descriptor: v1.Descriptor{Platform: &nydusPlat}},
			)
			idxDigest, err := idx.Digest()
			if err != nil {
				t.Fatal(err)
			}
			tag, err := name.NewTag(host+"/sandbox:dual", name.Insecure)
			if err != nil {
				t.Fatal(err)
			}
			if err := remote.WriteIndex(tag, idx); err != nil {
				t.Fatal(err)
			}

			activeDir := t.TempDir()
			fuseDir := t.TempDir()
			if err := os.WriteFile(filepath.Join(fuseDir, "ok"), []byte("ok"), 0o644); err != nil {
				t.Fatal(err)
			}
			snaps := &fakeNydusSnapshots{
				committed:  make(map[string]bool),
				activeDir:  activeDir,
				viewMounts: []*types.Mount{{Type: "bind", Source: fuseDir, Options: []string{"ro", "rbind"}}},
			}
			d, mountRoot, _ := newTestDriver(t, config{InsecureRegistry: true}, snaps)
			c := serve(t, d, mountRoot)

			res, err := c.PrepareImage(t.Context(), &client.PrepareRequest{
				ImageRef: tag.String(),
				Form:     imageproviderpb.ImageForm_IMAGE_FORM_ROOTFS,
				HolderID: "h1",
			})
			if err != nil {
				t.Fatalf("PrepareImage on dual-format index: %v", err)
			}
			if res.ImageDigest != idxDigest.String() {
				t.Errorf("ImageDigest = %q, want top-level index digest %q", res.ImageDigest, idxDigest.String())
			}
			snaps.mu.Lock()
			defer snaps.mu.Unlock()
			if len(snaps.prepReqs) != 1 {
				t.Fatalf("Prepare calls = %d, want 1", len(snaps.prepReqs))
			}
			if got := snaps.prepReqs[0].GetLabels()["containerd.io/snapshot/cri.manifest-digest"]; got != nydusManifestDigest.String() {
				t.Errorf("cri.manifest-digest = %q, want Nydus platform manifest digest %q", got, nydusManifestDigest.String())
			}
			if got, err := os.ReadFile(filepath.Join(activeDir, "image", "image.boot")); err != nil || string(got) != "dual-bootstrap" {
				t.Errorf("unpacked bootstrap = (%q, %v), want dual-bootstrap", got, err)
			}
		})
	}
}
