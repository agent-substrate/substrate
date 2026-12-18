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

package plugin

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	imageprovider "go.ate.dev/substrate/api/imageprovider/v1preview"
	"go.ate.dev/substrate/internal/imageprovider/client"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/local"
	"google.golang.org/grpc/status"
)

// socketDir returns a directory short enough for Unix socket paths.
func socketDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "ipp-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

// startServer serves d on a new socket until the returned cancel is called.
// It returns a client for it, and a channel that is closed when serve
// returns, with serve's result in *serveErr.
func startServer(t *testing.T, d *Driver) (c *client.GRPCClient, cancel context.CancelFunc, done <-chan struct{}, serveErr *error) {
	t.Helper()
	sock := filepath.Join(socketDir(t), "p.sock")
	lis, err := ListenUnixSocket(sock)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	stopped := make(chan struct{})
	serveErr = new(error)
	go func() {
		*serveErr = serve(ctx, lis, d)
		close(stopped)
	}()
	t.Cleanup(func() {
		cancel()
		<-stopped
	})
	c, err = client.NewGRPCClient(sock, rootA(d))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c, cancel, stopped, serveErr
}

func TestServerHolderLifecycle(t *testing.T) {
	d, snap := newTestDriver(t, WithIdleTTL(0), WithDrainTimeout(time.Second))
	c, _, _, _ := startServer(t, d)
	ctx := t.Context()
	const ref = "example.com/app:v1"

	// The fake snapshotter streams no layer while it declines, and every
	// layer once one image streamed, so the decline comes first.
	snap.mu.Lock()
	snap.declinePrep = true
	snap.mu.Unlock()
	if _, err := c.PrepareImage(ctx, &client.PrepareRequest{ImageRef: "example.com/plain:v1", Form: imageprovider.ImageForm_IMAGE_FORM_ROOTFS, HolderID: "a"}); !errors.Is(err, client.ErrNotSupported) {
		t.Errorf("PrepareImage of a declined image = %v, want ErrNotSupported", err)
	}
	snap.mu.Lock()
	snap.declinePrep = false
	snap.mu.Unlock()

	ok, err := c.CanProvide(ctx, &client.CanProvideRequest{ImageRef: ref, Form: imageprovider.ImageForm_IMAGE_FORM_ROOTFS})
	if err != nil || !ok {
		t.Fatalf("CanProvide = %v, %v; want true", ok, err)
	}
	if info, err := c.Info(ctx); err != nil || info.State != imageprovider.PluginState_PLUGIN_STATE_SERVING || info.InstanceID == "" || c.Name() != "test-provider" {
		t.Errorf("Info = %+v, %v from %q; want SERVING with an instance ID from test-provider", info, err, c.Name())
	}
	// The ErrorInfo of a credential error reaches the client.
	if _, err := c.PrepareImage(ctx, &client.PrepareRequest{ImageRef: ref, Form: imageprovider.ImageForm_IMAGE_FORM_ROOTFS, HolderID: "a", AuthKey: "unset"}); !errors.Is(err, client.ErrCredentialsRequired) {
		t.Errorf("PrepareImage with an auth key without credentials = %v, want ErrCredentialsRequired", err)
	}
	if _, err := c.SetCredentials(ctx, &client.SetCredentialsRequest{AuthKey: "pod", AuthConfig: &client.AuthConfig{Username: "u", Password: "p"}}); err != nil {
		t.Fatalf("SetCredentials: %v", err)
	}
	res, err := c.PrepareImage(ctx, &client.PrepareRequest{ImageRef: ref, Form: imageprovider.ImageForm_IMAGE_FORM_ROOTFS, HolderID: "a", AuthKey: "pod"})
	if err != nil {
		t.Fatalf("PrepareImage: %v", err)
	}
	if res.Form != imageprovider.ImageForm_IMAGE_FORM_ROOTFS || res.ImageDigest != digestOf(ref) || res.Config == nil || res.Config.Entrypoint[0] != "/bin/agent" || res.Rootfs == nil || res.Rootfs.Dir != d.bindDir(rootA(d), workDirOf(d, ref)) {
		t.Errorf("PrepareImage = %+v, want the prepared image", res)
	}
	if _, err := c.PrepareImage(ctx, &client.PrepareRequest{ImageRef: "example.com/other:v1", Form: imageprovider.ImageForm_IMAGE_FORM_ROOTFS, HolderID: "a", AuthKey: "pod"}); !errors.Is(err, client.ErrHolderConflict) {
		t.Errorf("PrepareImage holder conflict = %v, want ErrHolderConflict", err)
	}
	if res.AuthRefresh != imageprovider.AuthRefresh_AUTH_REFRESH_NOT_NEEDED {
		t.Errorf("PrepareImage AuthRefresh = %v, want the driver's AUTH_REFRESH_NOT_NEEDED", res.AuthRefresh)
	}
	set := &client.SetCredentialsRequest{AuthKey: "pod", AuthConfig: &client.AuthConfig{Username: "u", Password: "fresh"}}
	if got, err := c.SetCredentials(ctx, set); err != nil || got.AuthRefresh != imageprovider.AuthRefresh_AUTH_REFRESH_NOT_NEEDED {
		t.Errorf("SetCredentials = %+v, %v; want AUTH_REFRESH_NOT_NEEDED", got, err)
	}
	if err := c.ReleaseImage(ctx, &client.ReleaseRequest{HolderID: "a"}); err != nil {
		t.Fatalf("ReleaseImage: %v", err)
	}
	if exists(workDirOf(d, ref)) {
		t.Error("image still mounted after its last holder was released")
	}
	// SetCredentials never adds a holder.
	if _, err := c.SetCredentials(ctx, set); err != nil {
		t.Errorf("SetCredentials after release = %v, want nil", err)
	}
	if d.hasHolder(rootA(d), "a") {
		t.Error("SetCredentials added a holder")
	}
}

func TestServerReconcileImages(t *testing.T) {
	d, _ := newTestDriver(t, WithDrainTimeout(time.Second))
	c, _, _, _ := startServer(t, d)
	const used, unused = "example.com/used:v1", "example.com/unused:v1"
	usedRes := prepare(t, d, used, "u")
	prepare(t, d, unused, "x")

	res, err := c.ReconcileImages(t.Context(), []string{"u", "gone"}, c.Sequence())
	if err != nil {
		t.Fatalf("ReconcileImages: %v", err)
	}
	if len(res.LostHolders) != 1 || res.LostHolders[0].HolderID != "gone" || res.LostHolders[0].Message == "" {
		t.Errorf("lost holders = %+v, want gone with a message", res.LostHolders)
	}
	if exists(workDirOf(d, unused)) {
		t.Error("an image no workload uses is still mounted after ReconcileImages")
	}
	if !exists(usedRes.Rootfs.Dir) || !d.hasHolder(rootA(d), "u") {
		t.Error("the image a workload uses lost its layers or holder after ReconcileImages")
	}
}

func TestServerHolderErrors(t *testing.T) {
	var statFails atomic.Bool
	d, _ := newTestDriver(t, withStat(func(name string) (os.FileInfo, error) {
		if statFails.Load() {
			return nil, syscall.EIO
		}
		return os.Stat(name)
	}))
	s := NewServer(d)
	const ref = "example.com/app:v1"
	prepare(t, d, ref, "a")

	rootfs := imageprovider.ImageForm_IMAGE_FORM_ROOTFS
	otherForm := imageprovider.ImageForm(99)
	root := rootA(d)
	auth := &imageprovider.RegistryAuth{Username: "u", Password: "p"}
	prep := func(req *imageprovider.PrepareImageRequest) func(context.Context) error {
		return func(ctx context.Context) error {
			_, err := s.PrepareImage(ctx, req)
			return err
		}
	}
	for _, tc := range []struct {
		name string
		call func(context.Context) error
		want codes.Code
	}{
		{name: "prepare without an image ref", call: prep(&imageprovider.PrepareImageRequest{HolderId: "b", MountRoot: root, AuthKey: testAuthKey, Form: rootfs, Sequence: 1}), want: codes.InvalidArgument},
		{name: "prepare without a holder ID", call: prep(&imageprovider.PrepareImageRequest{ImageRef: ref, MountRoot: root, AuthKey: testAuthKey, Form: rootfs, Sequence: 1}), want: codes.InvalidArgument},
		{name: "prepare without a mount root", call: prep(&imageprovider.PrepareImageRequest{ImageRef: ref, HolderId: "b", AuthKey: testAuthKey, Form: rootfs, Sequence: 1}), want: codes.InvalidArgument},
		{name: "prepare without a sequence", call: prep(&imageprovider.PrepareImageRequest{ImageRef: ref, HolderId: "b", MountRoot: root, AuthKey: testAuthKey, Form: rootfs}), want: codes.InvalidArgument},
		{name: "prepare with an auth key without credentials", call: prep(&imageprovider.PrepareImageRequest{ImageRef: ref, HolderId: "b", MountRoot: root, AuthKey: "unset", Form: rootfs, Sequence: 1}), want: codes.FailedPrecondition},
		{name: "prepare without a form", call: prep(&imageprovider.PrepareImageRequest{ImageRef: ref, HolderId: "b", MountRoot: root, AuthKey: testAuthKey, Sequence: 1}), want: codes.InvalidArgument},
		{name: "prepare a holder in another form", call: prep(&imageprovider.PrepareImageRequest{ImageRef: ref, HolderId: "a", MountRoot: root, AuthKey: testAuthKey, Form: otherForm, Sequence: 1}), want: codes.AlreadyExists},
		{name: "prepare a new holder in another form", call: prep(&imageprovider.PrepareImageRequest{ImageRef: ref, HolderId: "b", MountRoot: root, AuthKey: testAuthKey, Form: otherForm, Sequence: 1}), want: codes.FailedPrecondition},
		{name: "prepare under a mount root the driver does not serve", call: prep(&imageprovider.PrepareImageRequest{ImageRef: ref, HolderId: "b", MountRoot: "/not/served", AuthKey: testAuthKey, Form: rootfs, Sequence: 1}), want: codes.FailedPrecondition},
		{name: "prepare another image with a holder", call: prep(&imageprovider.PrepareImageRequest{ImageRef: "example.com/other:v1", HolderId: "a", MountRoot: root, AuthKey: testAuthKey, Form: rootfs, Sequence: 1}), want: codes.AlreadyExists},
		{name: "prepare a holder with another auth key", call: prep(&imageprovider.PrepareImageRequest{ImageRef: ref, HolderId: "a", MountRoot: root, AuthKey: "other", Form: rootfs, Sequence: 1}), want: codes.AlreadyExists},
		{
			name: "release without a holder ID",
			call: func(ctx context.Context) error {
				_, err := s.ReleaseImage(ctx, &imageprovider.ReleaseImageRequest{MountRoot: root})
				return err
			},
			want: codes.InvalidArgument,
		},
		{
			name: "release without a mount root",
			call: func(ctx context.Context) error {
				_, err := s.ReleaseImage(ctx, &imageprovider.ReleaseImageRequest{HolderId: "a"})
				return err
			},
			want: codes.InvalidArgument,
		},
		{
			name: "release an unknown holder",
			call: func(ctx context.Context) error {
				_, err := s.ReleaseImage(ctx, &imageprovider.ReleaseImageRequest{HolderId: "b", MountRoot: root})
				return err
			},
			want: codes.OK,
		},
		{
			name: "release the holder ID under another mount root",
			call: func(ctx context.Context) error {
				_, err := s.ReleaseImage(ctx, &imageprovider.ReleaseImageRequest{HolderId: "a", MountRoot: rootB(d)})
				return err
			},
			want: codes.OK,
		},
		{
			name: "reconcile without a mount root",
			call: func(ctx context.Context) error {
				_, err := s.ReconcileImages(ctx, &imageprovider.ReconcileImagesRequest{})
				return err
			},
			want: codes.InvalidArgument,
		},
		{
			name: "reconcile without a snapshot sequence",
			call: func(ctx context.Context) error {
				_, err := s.ReconcileImages(ctx, &imageprovider.ReconcileImagesRequest{MountRoot: root, ActiveHolders: []*imageprovider.ActiveHolder{{HolderId: "a"}}})
				return err
			},
			want: codes.InvalidArgument,
		},
		{
			name: "reconcile a holder without an ID",
			call: func(ctx context.Context) error {
				_, err := s.ReconcileImages(ctx, &imageprovider.ReconcileImagesRequest{MountRoot: root, ActiveHolders: []*imageprovider.ActiveHolder{{}}, SnapshotSequence: 1})
				return err
			},
			want: codes.InvalidArgument,
		},
		{
			name: "reconcile a mount root the driver does not serve",
			call: func(ctx context.Context) error {
				_, err := s.ReconcileImages(ctx, &imageprovider.ReconcileImagesRequest{MountRoot: "/not/served", SnapshotSequence: 1})
				return err
			},
			want: codes.FailedPrecondition,
		},
		{
			name: "reconcile when a layer stat fails",
			call: func(ctx context.Context) error {
				statFails.Store(true)
				defer statFails.Store(false)
				_, err := s.ReconcileImages(ctx, &imageprovider.ReconcileImagesRequest{MountRoot: root, ActiveHolders: []*imageprovider.ActiveHolder{{HolderId: "a"}}, SnapshotSequence: 1})
				return err
			},
			want: codes.Unavailable,
		},
		{
			name: "set credentials without an auth key",
			call: func(ctx context.Context) error {
				_, err := s.SetCredentials(ctx, &imageprovider.SetCredentialsRequest{MountRoot: root, Auth: auth, Generation: 1})
				return err
			},
			want: codes.InvalidArgument,
		},
		{
			name: "set credentials without a mount root",
			call: func(ctx context.Context) error {
				_, err := s.SetCredentials(ctx, &imageprovider.SetCredentialsRequest{AuthKey: testAuthKey, Auth: auth, Generation: 1})
				return err
			},
			want: codes.InvalidArgument,
		},
		{
			name: "set credentials without credentials",
			call: func(ctx context.Context) error {
				_, err := s.SetCredentials(ctx, &imageprovider.SetCredentialsRequest{AuthKey: testAuthKey, MountRoot: root, Auth: &imageprovider.RegistryAuth{ServerAddress: "example.com"}, Generation: 1})
				return err
			},
			want: codes.InvalidArgument,
		},
		{
			name: "set credentials without a generation",
			call: func(ctx context.Context) error {
				_, err := s.SetCredentials(ctx, &imageprovider.SetCredentialsRequest{AuthKey: testAuthKey, MountRoot: root, Auth: auth})
				return err
			},
			want: codes.InvalidArgument,
		},
		{
			name: "set credentials under a mount root the driver does not serve",
			call: func(ctx context.Context) error {
				_, err := s.SetCredentials(ctx, &imageprovider.SetCredentialsRequest{AuthKey: testAuthKey, MountRoot: "/not/served", Auth: auth, Generation: 1})
				return err
			},
			want: codes.FailedPrecondition,
		},
		{
			name: "set credentials for an auth key no holder has",
			call: func(ctx context.Context) error {
				_, err := s.SetCredentials(ctx, &imageprovider.SetCredentialsRequest{AuthKey: "other", MountRoot: root, Auth: auth, Generation: 1})
				return err
			},
			want: codes.OK,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := status.Code(tc.call(t.Context())); got != tc.want {
				t.Errorf("code = %v, want %v", got, tc.want)
			}
		})
	}
	if !d.hasHolder(rootA(d), "a") {
		t.Error("holder released by a failed call")
	}
}

func TestServerCanProvide(t *testing.T) {
	d, _ := newTestDriver(t)
	s := NewServer(d)
	for _, tc := range []struct {
		name      string
		mountRoot string
		form      imageprovider.ImageForm
		want      bool
		wantCode  codes.Code
	}{
		{name: "rootfs", mountRoot: rootA(d), form: imageprovider.ImageForm_IMAGE_FORM_ROOTFS, want: true},
		{name: "unknown form", mountRoot: rootA(d), form: imageprovider.ImageForm(99)},
		{name: "mount root not served", mountRoot: "/not/served", form: imageprovider.ImageForm_IMAGE_FORM_ROOTFS},
		{name: "unspecified form", mountRoot: rootA(d), wantCode: codes.InvalidArgument},
		{name: "no mount root", form: imageprovider.ImageForm_IMAGE_FORM_ROOTFS, wantCode: codes.InvalidArgument},
	} {
		t.Run(tc.name, func(t *testing.T) {
			res, err := s.CanProvide(t.Context(), &imageprovider.CanProvideRequest{ImageRef: "example.com/app:v1", MountRoot: tc.mountRoot, Form: tc.form})
			if got := status.Code(err); got != tc.wantCode {
				t.Fatalf("CanProvide code = %v, want %v", got, tc.wantCode)
			}
			if err == nil && res.GetCanProvide() != tc.want {
				t.Errorf("CanProvide = %v, want %v", res.GetCanProvide(), tc.want)
			}
		})
	}
}

// Each Server has its own instance ID, which stays the same across calls.
func TestServerInstanceID(t *testing.T) {
	d, _ := newTestDriver(t)
	id := func(s *Server) string {
		res, err := s.GetPluginInfo(t.Context(), &imageprovider.GetPluginInfoRequest{})
		if err != nil {
			t.Fatalf("GetPluginInfo: %v", err)
		}
		return res.GetInstanceId()
	}
	s := NewServer(d)
	first := id(s)
	if len(first) != 32 {
		t.Errorf("instance ID = %q, want 32 hex digits", first)
	}
	if again := id(s); again != first {
		t.Errorf("instance ID changed from %q to %q", first, again)
	}
	if other := id(NewServer(d)); other == first {
		t.Errorf("two servers have instance ID %q", first)
	}
}

// When the server's context ends, it reports DRAINING and serves releases
// until the last holder goes, then stops.
func TestServerDrainsOnShutdown(t *testing.T) {
	d, _ := newTestDriver(t, WithDrainTimeout(time.Hour))
	c, cancel, done, serveErr := startServer(t, d)
	ctx := t.Context()
	const ref, idle = "example.com/app:v1", "example.com/idle:v1"
	if _, err := c.PrepareImage(ctx, &client.PrepareRequest{ImageRef: ref, Form: imageprovider.ImageForm_IMAGE_FORM_ROOTFS, HolderID: "a"}); err != nil {
		t.Fatalf("PrepareImage: %v", err)
	}
	if info, err := c.Info(ctx); err != nil || info.State != imageprovider.PluginState_PLUGIN_STATE_SERVING {
		t.Fatalf("Info = %+v, %v; want SERVING", info, err)
	}
	// The drain unmounts the idle image after it starts draining.
	prepare(t, d, idle, "i")
	release(t, d, "i")
	draining := make(chan struct{})
	mounts(d).unmountHook = func(target string) {
		if target == filepath.Join(workDirOf(d, idle), rootfsDir) {
			close(draining)
		}
	}

	cancel()
	<-draining
	if info, err := c.Info(ctx); err != nil || info.State != imageprovider.PluginState_PLUGIN_STATE_DRAINING {
		t.Errorf("Info = %+v, %v; want DRAINING", info, err)
	}
	if ok, err := c.CanProvide(ctx, &client.CanProvideRequest{ImageRef: ref, Form: imageprovider.ImageForm_IMAGE_FORM_ROOTFS}); err != nil || ok {
		t.Errorf("CanProvide while draining = %v, %v; want false", ok, err)
	}
	// A draining plugin still takes credentials for the holders it has.
	if _, err := c.SetCredentials(ctx, &client.SetCredentialsRequest{AuthKey: testAuthKey, AuthConfig: testAuth}); err != nil {
		t.Errorf("SetCredentials while draining = %v, want nil", err)
	}
	select {
	case <-done:
		t.Fatal("server stopped with a holder")
	default:
	}
	if err := c.ReleaseImage(ctx, &client.ReleaseRequest{HolderID: "a"}); err != nil {
		t.Fatalf("ReleaseImage while draining: %v", err)
	}
	<-done
	if *serveErr != nil {
		t.Errorf("serve = %v, want nil", *serveErr)
	}
}

// waitServing blocks until a plugin answers on sock.
func waitServing(t *testing.T, sock string) {
	t.Helper()
	conn, err := grpc.NewClient("unix://"+sock, grpc.WithTransportCredentials(local.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	if _, err := imageprovider.NewImageProviderPluginClient(conn).GetPluginInfo(t.Context(), &imageprovider.GetPluginInfoRequest{}, grpc.WaitForReady(true)); err != nil {
		t.Fatalf("GetPluginInfo: %v", err)
	}
}

func TestServeUnixSocket(t *testing.T) {
	dir := socketDir(t)
	sock := filepath.Join(dir, "p.sock")
	drainComplete := filepath.Join(dir, "drain-complete")
	if err := os.WriteFile(drainComplete, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	d, _ := newTestDriver(t)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- ServeUnixSocket(ctx, sock, drainComplete, d) }()

	waitServing(t, sock)
	if err := ProbeUnixSocket(t.Context(), sock, rootA(d)); err != nil {
		t.Errorf("ProbeUnixSocket = %v, want nil", err)
	}
	if exists(drainComplete) {
		t.Error("a stale drain-complete file survived startup")
	}
	if !exists(filepath.Join(d.workDir, workDirVersionFile)) {
		t.Error("ServeUnixSocket did not prepare the work dir")
	}
	if !exists(rootA(d)) || !exists(rootB(d)) {
		t.Error("ServeUnixSocket did not create the mount roots")
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("ServeUnixSocket = %v, want nil", err)
	}
	if !exists(drainComplete) {
		t.Error("ServeUnixSocket did not write the drain-complete file")
	}
	if exists(sock) {
		t.Error("the socket file survived shutdown")
	}
	if err := ProbeUnixSocket(t.Context(), sock, rootA(d)); !errors.Is(err, client.ErrNoPlugin) {
		t.Errorf("ProbeUnixSocket after shutdown = %v, want ErrNoPlugin", err)
	}
}

func TestServeUnixSocketWaitsForProvider(t *testing.T) {
	d, _ := newTestDriver(t, WithStartupTimeout(50*time.Millisecond), WithProbeHook(func(context.Context) error {
		return errors.New("not ready")
	}))
	sock := filepath.Join(socketDir(t), "p.sock")
	if err := ServeUnixSocket(t.Context(), sock, "", d); err == nil {
		t.Fatal("ServeUnixSocket with a provider that is never ready = nil, want an error")
	}
	if exists(sock) {
		t.Error("ServeUnixSocket listened before the provider was ready")
	}
}

// A second plugin on the same socket fails before it touches the work dir,
// so it cannot remove the images of the plugin that serves.
func TestServeUnixSocketLocksBeforeWorkDir(t *testing.T) {
	d, snap := newTestDriver(t)
	const ref = "example.com/app:v1"
	prepare(t, d, ref, "a")
	sock := filepath.Join(socketDir(t), "p.sock")
	lis, err := ListenUnixSocket(sock)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = lis.Close() })
	second, err := NewDriver(d.name, append(snap.options(),
		WithWorkDir(d.workDir),
		WithMountRoots(d.mountRoots...),
		WithMountInfoFile(d.mountInfoFile),
		WithMounter(d.mounter),
		WithAuthRefresh(imageprovider.AuthRefresh_AUTH_REFRESH_NOT_NEEDED),
		WithWorkDirGeneration("other"))...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = second.Close() })
	if err := ServeUnixSocket(t.Context(), sock, "", second); err == nil {
		t.Fatal("ServeUnixSocket on a locked socket = nil, want an error")
	}
	if !exists(workDirOf(d, ref)) {
		t.Error("a second plugin removed the images of the plugin that serves")
	}
}

// A restarted plugin serves the holders it recorded over gRPC before any
// ReconcileImages.
func TestServerServesRestoredHolders(t *testing.T) {
	d, snap := newTestDriver(t, WithIdleTTL(0))
	const ref = "example.com/app:v1"
	res := prepare(t, d, ref, "a")
	nd := restartDriver(t, d, snap, WithIdleTTL(0), WithDrainTimeout(time.Second))
	c, _, _, _ := startServer(t, nd)

	got, err := c.PrepareImage(t.Context(), &client.PrepareRequest{ImageRef: ref, Form: imageprovider.ImageForm_IMAGE_FORM_ROOTFS, HolderID: "a", AuthKey: testAuthKey})
	if err != nil || got.Rootfs == nil || got.Rootfs.Dir != res.Rootfs.Dir {
		t.Fatalf("retry of a restored holder = %+v, %v; want rootfs %s", got, err, res.Rootfs.Dir)
	}
	reconciled, err := c.ReconcileImages(t.Context(), []string{"a"}, c.Sequence())
	if err != nil || len(reconciled.LostHolders) != 0 {
		t.Errorf("ReconcileImages = %+v, %v; want no lost holders", reconciled, err)
	}
	if err := c.ReleaseImage(t.Context(), &client.ReleaseRequest{HolderID: "a"}); err != nil {
		t.Fatal(err)
	}
	if exists(workDirOf(nd, ref)) || slices.Contains(mounts(nd).mountPoints(), res.Rootfs.Dir) {
		t.Error("image still mounted after its restored holder was released")
	}
}

// A credential error carries an ErrorInfo with the reason, domain and auth
// key, and an anonymous holder needs no credential refresh.
func TestServerCredentialErrorsAndRefresh(t *testing.T) {
	d, _ := newTestDriver(t,
		WithAuthRefresh(imageprovider.AuthRefresh_AUTH_REFRESH_REQUIRED),
		WithAuthRefreshHook(func(context.Context, string, string, *client.AuthConfig) error { return nil }))
	s := NewServer(d)
	ctx := t.Context()
	req := func(holderID, authKey string) *imageprovider.PrepareImageRequest {
		return &imageprovider.PrepareImageRequest{ImageRef: "example.com/app:v1", HolderId: holderID, MountRoot: rootA(d), AuthKey: authKey, Form: imageprovider.ImageForm_IMAGE_FORM_ROOTFS, Sequence: 1}
	}
	_, err := s.PrepareImage(ctx, req("a", "unset"))
	st := status.Convert(err)
	var info *errdetails.ErrorInfo
	for _, det := range st.Details() {
		if i, ok := det.(*errdetails.ErrorInfo); ok {
			info = i
		}
	}
	if st.Code() != codes.FailedPrecondition || info.GetReason() != "ERROR_REASON_CREDENTIALS_REQUIRED" || info.GetDomain() != client.ErrorDomain || info.GetMetadata()["auth_key"] != "unset" {
		t.Errorf("PrepareImage without credentials = %v with %v, want FailedPrecondition and an ErrorInfo for auth key unset", st, info)
	}
	for _, tc := range []struct {
		authKey string
		want    imageprovider.AuthRefresh
	}{
		{authKey: testAuthKey, want: imageprovider.AuthRefresh_AUTH_REFRESH_REQUIRED},
		{authKey: "", want: imageprovider.AuthRefresh_AUTH_REFRESH_NOT_NEEDED},
	} {
		res, err := s.PrepareImage(ctx, req("holder-"+tc.authKey, tc.authKey))
		if err != nil || res.GetAuthRefresh() != tc.want {
			t.Errorf("PrepareImage with auth key %q = %v, %v; want auth_refresh %v", tc.authKey, res.GetAuthRefresh(), err, tc.want)
		}
	}
}

// GetPluginInfo lists the auth keys under the client's mount root whose
// holders need credentials, for example after a restart.
func TestServerInfoListsAuthKeys(t *testing.T) {
	required := []Option{
		WithAuthRefresh(imageprovider.AuthRefresh_AUTH_REFRESH_REQUIRED),
		WithAuthRefreshHook(func(context.Context, string, string, *client.AuthConfig) error { return nil }),
	}
	d, snap := newTestDriver(t, required...)
	setCreds(t, d, rootA(d), "pod", testAuth, 1)
	if _, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: "example.com/app:v1", HolderID: "a", AuthKey: "pod"}); err != nil {
		t.Fatal(err)
	}
	nd := restartDriver(t, d, snap, append(required, WithDrainTimeout(time.Second))...)
	c, _, _, _ := startServer(t, nd)
	info, err := c.Info(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"pod"}; !slices.Equal(info.AuthKeysNeedingCredentials, want) {
		t.Errorf("auth keys needing credentials = %q, want %q", info.AuthKeysNeedingCredentials, want)
	}
	if _, err := c.SetCredentials(t.Context(), &client.SetCredentialsRequest{AuthKey: "pod", AuthConfig: testAuth}); err != nil {
		t.Fatal(err)
	}
	if info, err := c.Info(t.Context()); err != nil || len(info.AuthKeysNeedingCredentials) != 0 {
		t.Errorf("Info after SetCredentials = %+v, %v; want no auth keys", info, err)
	}
}

// The socket is for its owner only, and a second listener on the path fails
// while the first one serves, without removing its socket. Close removes the
// socket. A private socket directory a crashed plugin left is removed.
func TestListenUnixSocket(t *testing.T) {
	sock := filepath.Join(socketDir(t), "p.sock")
	// A crashed plugin left its private socket directory.
	if err := os.MkdirAll(filepath.Join(sock+".d", "stale"), 0o700); err != nil {
		t.Fatal(err)
	}
	lis, err := ListenUnixSocket(sock)
	if err != nil {
		t.Fatal(err)
	}
	if got := lis.Addr().String(); got != sock {
		t.Errorf("listener address = %s, want %s", got, sock)
	}
	if entries, err := os.ReadDir(filepath.Dir(sock)); err != nil || len(entries) != 2 {
		t.Errorf("socket directory has %v, %v; want only the socket and the lock", entries, err)
	}
	if info, err := os.Stat(sock); err != nil || info.Mode().Perm() != 0o600 {
		t.Errorf("socket mode = %v, %v; want 0600", info.Mode().Perm(), err)
	}
	if second, err := ListenUnixSocket(sock); err == nil {
		_ = second.Close()
		t.Error("a second listener on the same path succeeded")
	}
	if _, err := os.Stat(sock); err != nil {
		t.Errorf("socket after the second listener failed: %v", err)
	}
	if err := lis.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(sock); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("socket after Close: %v, want it removed", err)
	}
	if entries, err := os.ReadDir(filepath.Dir(sock)); err != nil || len(entries) != 1 {
		t.Errorf("socket directory has %v, %v; want only the lock", entries, err)
	}
	again, err := ListenUnixSocket(sock)
	if err != nil {
		t.Fatalf("ListenUnixSocket after the first listener closed: %v", err)
	}
	_ = again.Close()
}

func TestInternalError(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want codes.Code
	}{
		{err: fmt.Errorf("waiting: %w", context.Canceled), want: codes.Canceled},
		{err: fmt.Errorf("waiting: %w", context.DeadlineExceeded), want: codes.DeadlineExceeded},
		{err: ErrClosed, want: codes.Unavailable},
		{err: errors.New("boom"), want: codes.Internal},
	} {
		if got := status.Code(internalError(tc.err)); got != tc.want {
			t.Errorf("internalError(%v) code = %v, want %v", tc.err, got, tc.want)
		}
	}
}

// ServeUnixSocket keeps the socket lock held while GracefulStop waits for
// active RPCs and until drainCompleteFile is written, and forwards gRPC server
// options.
func TestServeUnixSocketHoldsLockDuringGracefulStop(t *testing.T) {
	dir := socketDir(t)
	sock := filepath.Join(dir, "p.sock")
	drainComplete := filepath.Join(dir, "drain-complete")
	d, _ := newTestDriver(t)

	enteredRPC := make(chan struct{})
	releaseRPC := make(chan struct{})
	var blockOnce atomic.Bool
	interceptor := grpc.UnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if info.FullMethod == imageprovider.ImageProviderPlugin_GetPluginInfo_FullMethodName && blockOnce.CompareAndSwap(true, false) {
			close(enteredRPC)
			<-releaseRPC
		}
		return handler(ctx, req)
	})

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- ServeUnixSocket(ctx, sock, drainComplete, d, interceptor) }()
	waitServing(t, sock)

	// Start an in-flight RPC that blocks inside GracefulStop.
	blockOnce.Store(true)
	c, err := client.NewGRPCClient(sock, rootA(d))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	rpcDone := make(chan error, 1)
	go func() {
		_, err := c.Info(t.Context())
		rpcDone <- err
	}()
	<-enteredRPC

	// Cancel ServeUnixSocket; Drain finishes (0 holders) and GracefulStop closes
	// the listener, so wait until the socket file is removed before probing lock.
	cancel()
	deadline := time.Now().Add(2 * time.Second)
	for exists(sock) && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if exists(sock) {
		t.Fatal("socket file was not removed when GracefulStop started")
	}
	if lock, err := lockUnixSocket(sock); err == nil {
		_ = lock.Close()
		t.Error("socket lock was released while an RPC was still active during GracefulStop")
	}

	close(releaseRPC)
	if err := <-rpcDone; err != nil {
		t.Errorf("in-flight GetPluginInfo = %v, want nil", err)
	}
	if err := <-done; err != nil {
		t.Fatalf("ServeUnixSocket = %v, want nil", err)
	}
	if !exists(drainComplete) {
		t.Error("drain-complete file was not written")
	}
	lock, err := lockUnixSocket(sock)
	if err != nil {
		t.Fatalf("lockUnixSocket after ServeUnixSocket returned: %v", err)
	}
	_ = lock.Close()
}

// ServeUnixSocket validates mount root propagation before preparing/sweeping
// workDir, so a misconfigured mount root cannot wipe workDir.
func TestServeUnixSocketChecksMountRootsBeforeWorkDir(t *testing.T) {
	d, snap := newTestDriver(t)
	const ref = "example.com/app:v1"
	prepare(t, d, ref, "a")

	privateMountInfo := filepath.Join(t.TempDir(), "mountinfo")
	if err := os.WriteFile(privateMountInfo, []byte("1 0 0:1 / / rw - ext4 /dev/root rw\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	bad, err := NewDriver(d.name, append(snap.options(),
		WithWorkDir(d.workDir),
		WithMountRoots(d.mountRoots...),
		WithMountInfoFile(privateMountInfo),
		WithMounter(d.mounter),
		WithAuthRefresh(imageprovider.AuthRefresh_AUTH_REFRESH_NOT_NEEDED),
		WithWorkDirGeneration("other"))...)
	if err != nil {
		t.Fatal(err)
	}
	defer bad.Close()

	sock := filepath.Join(socketDir(t), "p.sock")
	if err := ServeUnixSocket(t.Context(), sock, "", bad); err == nil {
		t.Fatal("ServeUnixSocket with non-shared mount root succeeded, want error")
	}
	if !exists(workDirOf(d, ref)) {
		t.Error("ServeUnixSocket swept workDir before checking mount root propagation")
	}
}

// ListenUnixSocket strips unix:// and rejects empty or relative paths.
func TestListenUnixSocketValidation(t *testing.T) {
	for _, bad := range []string{"", "unix://", "relative.sock", "unix://relative.sock"} {
		if lis, err := ListenUnixSocket(bad); err == nil {
			_ = lis.Close()
			t.Errorf("ListenUnixSocket(%q) succeeded, want error", bad)
		}
	}
	sock := filepath.Join(socketDir(t), "prefixed.sock")
	lis, err := ListenUnixSocket("unix://" + sock)
	if err != nil {
		t.Fatalf("ListenUnixSocket(unix://...): %v", err)
	}
	defer func() { _ = lis.Close() }()
	if got := lis.Addr().String(); got != sock {
		t.Errorf("Addr = %q, want %q", got, sock)
	}
}

// Closed driver maps to codes.Unavailable across Server RPCs.
func TestServerClosedReturnsUnavailable(t *testing.T) {
	d, _ := newTestDriver(t)
	s := NewServer(d)
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	root := rootA(d)
	ctx := t.Context()
	for _, tc := range []struct {
		name string
		call func() error
	}{
		{
			name: "PrepareImage",
			call: func() error {
				_, err := s.PrepareImage(ctx, &imageprovider.PrepareImageRequest{
					ImageRef:  "example.com/app:v1",
					MountRoot: root,
					HolderId:  "a",
					AuthKey:   testAuthKey,
					Form:      imageprovider.ImageForm_IMAGE_FORM_ROOTFS,
					Sequence:  1,
				})
				return err
			},
		},
		{
			name: "PrepareImage unsupported form",
			call: func() error {
				_, err := s.PrepareImage(ctx, &imageprovider.PrepareImageRequest{
					ImageRef:  "example.com/app:v1",
					MountRoot: root,
					HolderId:  "a",
					AuthKey:   testAuthKey,
					Form:      imageprovider.ImageForm(99),
					Sequence:  1,
				})
				return err
			},
		},
		{
			name: "ReleaseImage",
			call: func() error {
				_, err := s.ReleaseImage(ctx, &imageprovider.ReleaseImageRequest{MountRoot: root, HolderId: "a"})
				return err
			},
		},
		{
			name: "ReconcileImages",
			call: func() error {
				_, err := s.ReconcileImages(ctx, &imageprovider.ReconcileImagesRequest{MountRoot: root, SnapshotSequence: 1})
				return err
			},
		},
		{
			name: "SetCredentials",
			call: func() error {
				_, err := s.SetCredentials(ctx, &imageprovider.SetCredentialsRequest{
					MountRoot:  root,
					AuthKey:    testAuthKey,
					Auth:       &imageprovider.RegistryAuth{Username: "u", Password: "p"},
					Generation: 2,
				})
				return err
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := status.Code(tc.call()); got != codes.Unavailable {
				t.Errorf("%s after Close = %v, want Unavailable", tc.name, got)
			}
		})
	}
}

func TestCredentialsAndRenewalReviewFixes(t *testing.T) {
	t.Run("warm PrepareImage syncs rotated idle creds and higher-gen scope", func(t *testing.T) {
		var mu sync.Mutex
		var pushed []string
		var failNext atomic.Bool
		d, _ := newTestDriver(t,
			WithIdleTTL(time.Hour),
			WithAuthRefreshHook(func(_ context.Context, _, _ string, auth *client.AuthConfig) error {
				if failNext.Swap(false) {
					return errors.New("hook down")
				}
				mu.Lock()
				pushed = append(pushed, auth.Password)
				mu.Unlock()
				return nil
			}),
		)
		const ref = "example.com/app:v1"
		prepare(t, d, ref, "h1")
		if err := d.ReleaseImage(t.Context(), rootA(d), &client.ReleaseRequest{HolderID: "h1"}); err != nil {
			t.Fatal(err)
		}
		// Rotate while image is idle (0 holders), then reuse warmly.
		setCreds(t, d, rootA(d), testAuthKey, &client.AuthConfig{Username: "u", Password: "p2"}, 2)
		failNext.Store(true)
		if _, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: ref, HolderID: "h2", AuthKey: testAuthKey}); !errors.Is(err, ErrUnavailable) {
			t.Fatalf("warm PrepareImage on hook failure = %v, want ErrUnavailable", err)
		}
		prepare(t, d, ref, "h2")
		// Add a higher-generation scope on the already-mounted image.
		setCreds(t, d, rootA(d), "high-key", &client.AuthConfig{Username: "u", Password: "p5"}, 5)
		if _, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: ref, HolderID: "h3", AuthKey: "high-key"}); err != nil {
			t.Fatalf("warm PrepareImage high-key: %v", err)
		}
		// Reusing the same winning (scope, generation) skips the hook.
		if _, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: ref, HolderID: "h4", AuthKey: "high-key"}); err != nil {
			t.Fatalf("warm PrepareImage same high-key: %v", err)
		}
		mu.Lock()
		got := slices.Clone(pushed)
		mu.Unlock()
		want := []string{"p2", "p5"}
		if !slices.Equal(got, want) {
			t.Errorf("pushed passwords = %v, want %v", got, want)
		}
	})

	t.Run("superseded SetCredentials does not push newer generation", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var mu sync.Mutex
			var pushed []string
			d, _ := newTestDriver(t, WithAuthRefreshHook(func(_ context.Context, _, _ string, auth *client.AuthConfig) error {
				mu.Lock()
				pushed = append(pushed, auth.Password)
				mu.Unlock()
				return nil
			}))
			const ref = "example.com/app:v1"
			prepare(t, d, ref, "h1")
			imageKey := CanonicalImageRef(ref, digestOf(ref))
			scope := authScope{mountRoot: rootA(d), authKey: testAuthKey}

			if err := d.acquirePushLocks(t.Context(), []string{imageKey}); err != nil {
				t.Fatal(err)
			}
			c2 := &storedCreds{auth: &client.AuthConfig{Username: "u", Password: "p2"}, generation: 2}
			d.mu.Lock()
			d.creds[scope] = c2
			d.mu.Unlock()
			err2Ch := make(chan error, 1)
			go func() {
				err2Ch <- d.pushCreds(t.Context(), scope, c2)
			}()
			synctest.Wait()
			// Supersede c2 with c3 before c2 wakes up from acquirePushLocks.
			c3 := &storedCreds{auth: &client.AuthConfig{Username: "u", Password: "p3"}, generation: 3}
			d.mu.Lock()
			d.creds[scope] = c3
			d.mu.Unlock()
			d.releasePushLocks([]string{imageKey})
			if err := <-err2Ch; err != nil {
				t.Fatalf("superseded pushCreds returned %v, want nil", err)
			}
			if err := d.pushCreds(t.Context(), scope, c3); err != nil {
				t.Fatalf("pushCreds gen=3: %v", err)
			}
			d.mu.Lock()
			failed3 := c3.failed
			d.mu.Unlock()
			if failed3 {
				t.Error("superseded SetCredentials marked gen=3 failed")
			}
			mu.Lock()
			got := slices.Clone(pushed)
			mu.Unlock()
			if !slices.Equal(got, []string{"p3"}) {
				t.Errorf("pushed passwords = %v, want [p3]", got)
			}
		})
	})

	t.Run("restored key stays needing credentials while first push blocks", func(t *testing.T) {
		entered := make(chan struct{})
		release := make(chan struct{})
		d, snap := newTestDriver(t)
		prepare(t, d, "example.com/app:v1", "h1")
		_ = d.Close()
		d2, err := NewDriver(d.name, append(snap.options(),
			WithWorkDir(d.workDir),
			WithMountRoots(d.mountRoots...),
			WithMounter(d.mounter),
			WithImageResolver(staticResolver(testDiffIDs)),
			WithAuthRefresh(imageprovider.AuthRefresh_AUTH_REFRESH_REQUIRED),
			WithAuthRefreshHook(func(ctx context.Context, _, _ string, _ *client.AuthConfig) error {
				close(entered)
				select {
				case <-release:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			}),
		)...)
		if err != nil {
			t.Fatalf("NewDriver: %v", err)
		}
		t.Cleanup(func() { _ = d2.Close() })
		if err := d2.prepareWorkDir(t.Context()); err != nil {
			t.Fatalf("prepareWorkDir: %v", err)
		}
		done := make(chan error, 1)
		go func() {
			_, err := d2.SetCredentials(t.Context(), rootA(d2), &client.SetCredentialsRequest{
				AuthKey:    testAuthKey,
				AuthConfig: testAuth,
				Generation: 2,
			})
			done <- err
		}()
		<-entered
		if got := d2.AuthKeysNeedingCredentials(); len(got) != 1 || got[0].GetAuthKey() != testAuthKey {
			t.Errorf("AuthKeysNeedingCredentials during initial push = %v, want [%s]", got, testAuthKey)
		}
		close(release)
		if err := <-done; err != nil {
			t.Fatalf("SetCredentials: %v", err)
		}
		if got := d2.AuthKeysNeedingCredentials(); len(got) != 0 {
			t.Errorf("AuthKeysNeedingCredentials after initial push = %v, want empty", got)
		}
	})

	t.Run("canceled SetCredentials preserves context error and gRPC code", func(t *testing.T) {
		d, _ := newTestDriver(t, WithAuthRefreshHook(func(ctx context.Context, _, _ string, _ *client.AuthConfig) error {
			return ctx.Err()
		}))
		prepare(t, d, "example.com/app:v1", "h1")
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		_, err := d.SetCredentials(ctx, rootA(d), &client.SetCredentialsRequest{
			AuthKey:    testAuthKey,
			AuthConfig: &client.AuthConfig{Username: "u", Password: "p2"},
			Generation: 2,
		})
		if !errors.Is(err, context.Canceled) {
			t.Errorf("Driver.SetCredentials error = %v, want context.Canceled", err)
		}
		s := NewServer(d)
		_, err = s.SetCredentials(ctx, &imageprovider.SetCredentialsRequest{
			MountRoot:  rootA(d),
			AuthKey:    testAuthKey,
			Auth:       &imageprovider.RegistryAuth{Username: "u", Password: "p3"},
			Generation: 3,
		})
		if got := status.Code(err); got != codes.Canceled {
			t.Errorf("Server.SetCredentials code = %v, want Canceled", got)
		}
	})

	t.Run("renewCredentials stops when context is canceled", func(t *testing.T) {
		var calls atomic.Int32
		ctx, cancel := context.WithCancel(t.Context())
		d, _ := newTestDriver(t, WithSelfRenewal(time.Hour), WithAuthRefreshHook(func(context.Context, string, string, *client.AuthConfig) error {
			calls.Add(1)
			cancel()
			return context.Canceled
		}))
		prepare(t, d, "example.com/a:v1", "h1")
		prepare(t, d, "example.com/b:v1", "h2")
		d.renewCredentials(ctx)
		if got := calls.Load(); got != 1 {
			t.Errorf("renewCredentials hook calls = %d, want 1", got)
		}
	})
}
