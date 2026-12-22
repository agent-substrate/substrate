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

package client_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/go-containerregistry/pkg/authn"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	imageprovider "go.ate.dev/substrate/api/imageprovider/v1preview"
	"go.ate.dev/substrate/internal/imageprovider/client"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const testMountRoot = "/var/lib/ate/image-provider"

type fakeServer struct {
	imageprovider.UnimplementedImageProviderPluginServer

	infoResp      *imageprovider.GetPluginInfoResponse
	prepareResp   *imageprovider.PrepareImageResponse
	prepareErr    error
	releaseErr    error
	reconcileResp *imageprovider.ReconcileImagesResponse
	setCredsResp  *imageprovider.SetCredentialsResponse
	setCredsErr   error

	mu                  sync.Mutex
	lastInfo            *imageprovider.GetPluginInfoRequest
	lastPrepare         *imageprovider.PrepareImageRequest
	lastRelease         *imageprovider.ReleaseImageRequest
	lastReleaseDeadline time.Time
	lastReleaseCtxErr   error
	lastReconcile       *imageprovider.ReconcileImagesRequest
	lastSetCreds        *imageprovider.SetCredentialsRequest
	setCredsLog         []*imageprovider.SetCredentialsRequest
}

func (s *fakeServer) GetPluginInfo(_ context.Context, req *imageprovider.GetPluginInfoRequest) (*imageprovider.GetPluginInfoResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastInfo = req
	return s.infoResp, nil
}

func (s *fakeServer) PrepareImage(_ context.Context, req *imageprovider.PrepareImageRequest) (*imageprovider.PrepareImageResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastPrepare = req
	if s.prepareErr != nil {
		return nil, s.prepareErr
	}
	return s.prepareResp, nil
}

func (s *fakeServer) SetCredentials(_ context.Context, req *imageprovider.SetCredentialsRequest) (*imageprovider.SetCredentialsResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastSetCreds = req
	s.setCredsLog = append(s.setCredsLog, req)
	if s.setCredsErr != nil {
		return nil, s.setCredsErr
	}
	return s.setCredsResp, nil
}

func (s *fakeServer) ReleaseImage(ctx context.Context, req *imageprovider.ReleaseImageRequest) (*imageprovider.ReleaseImageResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastRelease = req
	s.lastReleaseCtxErr = ctx.Err()
	if dl, ok := ctx.Deadline(); ok {
		s.lastReleaseDeadline = dl
	}
	if s.releaseErr != nil {
		return nil, s.releaseErr
	}
	return &imageprovider.ReleaseImageResponse{}, nil
}

func (s *fakeServer) ReconcileImages(_ context.Context, req *imageprovider.ReconcileImagesRequest) (*imageprovider.ReconcileImagesResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastReconcile = req
	return s.reconcileResp, nil
}

type staticKeychain struct {
	username string
	password string
}

func (k staticKeychain) Resolve(_ authn.Resource) (authn.Authenticator, error) {
	return authn.FromConfig(authn.AuthConfig{
		Username: k.username,
		Password: k.password,
	}), nil
}

// socketDir returns a directory short enough for Unix socket paths on both
// Linux (108-byte sun_path) and macOS (104-byte sun_path).
func socketDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "ipp-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

// startFakeServer serves srv on a temporary socket and returns a client for it.
func startFakeServer(t *testing.T, srv *fakeServer, opts ...client.Option) *client.GRPCClient {
	t.Helper()
	sock := filepath.Join(socketDir(t), "p.sock")
	lis, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatalf("listen unix %s: %v", sock, err)
	}
	grpcSrv := grpc.NewServer()
	imageprovider.RegisterImageProviderPluginServer(grpcSrv, srv)
	go func() {
		_ = grpcSrv.Serve(lis)
	}()
	t.Cleanup(grpcSrv.Stop)

	c, err := client.NewGRPCClient(sock, testMountRoot, opts...)
	if err != nil {
		t.Fatalf("NewGRPCClient: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func TestGRPCClientInfo(t *testing.T) {
	for _, state := range []imageprovider.PluginState{
		imageprovider.PluginState_PLUGIN_STATE_SERVING,
		imageprovider.PluginState_PLUGIN_STATE_DRAINING,
		imageprovider.PluginState_PLUGIN_STATE_UNSPECIFIED,
		imageprovider.PluginState(99),
	} {
		t.Run(state.String(), func(t *testing.T) {
			c := startFakeServer(t, &fakeServer{infoResp: &imageprovider.GetPluginInfoResponse{
				ProviderName: "test-provider",
				State:        state,
				InstanceId:   "instance-1",
				AuthKeysNeedingCredentials: []string{
					"gcr.io/proj/a",
					"",
					"gcr.io/proj/a",
					"gcr.io/proj/c",
				},
			}})
			if c.Name() != "unknown" {
				t.Errorf("Name before GetPluginInfo = %q, want unknown", c.Name())
			}
			got, err := c.Info(t.Context())
			if err != nil {
				t.Fatalf("Info: %v", err)
			}
			// Only deduplicated auth keys under the client's mount root.
			want := client.PluginInfo{
				ProviderName:               "test-provider",
				State:                      state,
				InstanceID:                 "instance-1",
				AuthKeysNeedingCredentials: []string{"gcr.io/proj/a", "gcr.io/proj/c"},
			}
			if !reflect.DeepEqual(*got, want) {
				t.Errorf("Info = %+v, want %+v", *got, want)
			}
			if c.Name() != "test-provider" {
				t.Errorf("Name = %q, want test-provider", c.Name())
			}
		})
	}
}

func TestNewGRPCClientMountRoot(t *testing.T) {
	for _, tc := range []struct {
		mountRoot string
		wantErr   bool
	}{
		{mountRoot: testMountRoot},
		{mountRoot: "", wantErr: true},
		{mountRoot: "/", wantErr: true},
		{mountRoot: "var/lib/ate/image-provider", wantErr: true},
		{mountRoot: testMountRoot + "/", wantErr: true},
		{mountRoot: "/var/lib/ate/../ate/image-provider", wantErr: true},
	} {
		t.Run(tc.mountRoot, func(t *testing.T) {
			c, err := client.NewGRPCClient(client.DefaultSocketPath, tc.mountRoot)
			if err == nil {
				_ = c.Close()
			}
			if gotErr := err != nil; gotErr != tc.wantErr {
				t.Errorf("NewGRPCClient(%q) error = %v, want error %v", tc.mountRoot, err, tc.wantErr)
			}
		})
	}
}

func TestNewGRPCClientSocketPath(t *testing.T) {
	for _, tc := range []struct {
		socket  string
		wantErr bool
	}{
		{socket: client.DefaultSocketPath},
		{socket: "unix://" + client.DefaultSocketPath},
		{socket: "", wantErr: true},
		{socket: "p.sock", wantErr: true},
		{socket: "unix://p.sock", wantErr: true},
	} {
		t.Run(tc.socket, func(t *testing.T) {
			c, err := client.NewGRPCClient(tc.socket, testMountRoot)
			if err == nil {
				_ = c.Close()
			}
			if gotErr := err != nil; gotErr != tc.wantErr {
				t.Errorf("NewGRPCClient(%q) error = %v, want error %v", tc.socket, err, tc.wantErr)
			}
		})
	}
}

func TestGRPCClientNoSocket(t *testing.T) {
	c, err := client.NewGRPCClient(filepath.Join(t.TempDir(), "missing.sock"), testMountRoot)
	if err != nil {
		t.Fatalf("NewGRPCClient: %v", err)
	}
	defer c.Close()

	_, err = c.PrepareImage(t.Context(), &client.PrepareRequest{ImageRef: "example.com/app:v1", Form: imageprovider.ImageForm_IMAGE_FORM_ROOTFS, HolderID: "h1"})
	if !errors.Is(err, client.ErrNoPlugin) {
		t.Errorf("PrepareImage = %v, want ErrNoPlugin", err)
	}
	info, err := c.Info(t.Context())
	if err != nil || !reflect.DeepEqual(*info, client.PluginInfo{}) {
		t.Errorf("Info = (%+v, %v), want (zero, nil)", info, err)
	}
}

func TestGRPCClientPrepareImage(t *testing.T) {
	cfgJSON, err := json.Marshal(v1.Config{
		Entrypoint: []string{"/bin/sh"},
		Env:        []string{"FOO=bar"},
	})
	if err != nil {
		t.Fatal(err)
	}
	fake := &fakeServer{
		prepareResp: &imageprovider.PrepareImageResponse{
			ImageDigest:  "sha256:abc123",
			ConfigJson:   cfgJSON,
			ProviderName: "riptide",
			Rootfs:       &imageprovider.Rootfs{Dir: testMountRoot + "/riptide/./img/"},
			AuthRefresh:  imageprovider.AuthRefresh_AUTH_REFRESH_REQUIRED,
		},
	}
	// The keychain is only for SetCredentials. PrepareImage sends no
	// credentials.
	c := startFakeServer(t, fake, client.WithKeychain(staticKeychain{
		username: "_token",
		password: "secretpassword",
	}))
	ctx := t.Context()
	res, err := c.PrepareImage(ctx, &client.PrepareRequest{
		ImageRef: "gcr.io/proj/image:v1",
		Form:     imageprovider.ImageForm_IMAGE_FORM_ROOTFS,
		HolderID: "actor-1/app",
		AuthKey:  "gcr.io/proj/image",
		Sequence: 42,
	})
	if err != nil {
		t.Fatalf("PrepareImage: %v", err)
	}
	wantReq := &imageprovider.PrepareImageRequest{
		ImageRef:  "gcr.io/proj/image:v1",
		Form:      imageprovider.ImageForm_IMAGE_FORM_ROOTFS,
		HolderId:  "actor-1/app",
		MountRoot: testMountRoot,
		AuthKey:   "gcr.io/proj/image",
		Sequence:  42,
	}
	if !proto.Equal(fake.lastPrepare, wantReq) {
		t.Errorf("PrepareImage sent %v, want %v", fake.lastPrepare, wantReq)
	}
	if res.Form != imageprovider.ImageForm_IMAGE_FORM_ROOTFS {
		t.Errorf("Form = %v, want IMAGE_FORM_ROOTFS", res.Form)
	}
	if res.ImageDigest != "sha256:abc123" {
		t.Errorf("ImageDigest = %q, want sha256:abc123", res.ImageDigest)
	}
	if want := testMountRoot + "/riptide/img"; res.Rootfs == nil || res.Rootfs.Dir != want {
		t.Errorf("Rootfs = %+v, want Dir %q", res.Rootfs, want)
	}
	if res.Config == nil || len(res.Config.Entrypoint) != 1 || res.Config.Entrypoint[0] != "/bin/sh" {
		t.Errorf("Config = %+v, want entrypoint /bin/sh", res.Config)
	}
	if res.ProviderName != "riptide" {
		t.Errorf("ProviderName = %q, want riptide", res.ProviderName)
	}
	if res.AuthRefresh != imageprovider.AuthRefresh_AUTH_REFRESH_REQUIRED {
		t.Errorf("AuthRefresh = %v, want AUTH_REFRESH_REQUIRED", res.AuthRefresh)
	}
	if c.Name() != "riptide" {
		t.Errorf("Name = %q, want riptide", c.Name())
	}
}

func TestGRPCClientPrepareImageRequest(t *testing.T) {
	rootfs := imageprovider.ImageForm_IMAGE_FORM_ROOTFS
	for _, tc := range []struct {
		name        string
		req         *client.PrepareRequest
		wantAuthKey string
		wantErr     bool
	}{
		{name: "auth key", req: &client.PrepareRequest{ImageRef: "gcr.io/proj/image:v1", Form: rootfs, HolderID: "actor-1/app", AuthKey: "pod-1"}, wantAuthKey: "pod-1"},
		// An empty auth key reads the image anonymously. It does not
		// default to the repository.
		{name: "anonymous", req: &client.PrepareRequest{ImageRef: "gcr.io/proj/image:v1", Form: rootfs, HolderID: "actor-1/app"}},
		{name: "nil request", req: nil, wantErr: true},
		{name: "no image ref", req: &client.PrepareRequest{Form: rootfs, HolderID: "actor-1/app"}, wantErr: true},
		{name: "unspecified form", req: &client.PrepareRequest{ImageRef: "gcr.io/proj/image:v1", HolderID: "actor-1/app"}, wantErr: true},
		{name: "unsupported form", req: &client.PrepareRequest{ImageRef: "gcr.io/proj/image:v1", Form: imageprovider.ImageForm(99), HolderID: "actor-1/app"}, wantErr: true},
		{name: "no holder ID", req: &client.PrepareRequest{ImageRef: "gcr.io/proj/image:v1", Form: rootfs}, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake := &fakeServer{prepareResp: rootfsResp(testMountRoot + "/img")}
			c := startFakeServer(t, fake)
			_, err := c.PrepareImage(t.Context(), tc.req)
			if gotErr := err != nil; gotErr != tc.wantErr {
				t.Fatalf("PrepareImage error = %v, want error %v", err, tc.wantErr)
			}
			if tc.wantErr {
				if status.Code(err) != codes.InvalidArgument {
					t.Errorf("PrepareImage validation error code = %v (%v), want InvalidArgument", status.Code(err), err)
				}
				if fake.lastPrepare != nil {
					t.Errorf("PrepareImage sent %v, want no call", fake.lastPrepare)
				}
				return
			}
			if got := fake.lastPrepare.GetAuthKey(); got != tc.wantAuthKey {
				t.Errorf("PrepareImage sent auth key %q, want %q", got, tc.wantAuthKey)
			}
		})
	}
}

// PrepareImage and ReconcileImages without a sequence use Sequence(), which
// only increases.
func TestGRPCClientSequence(t *testing.T) {
	fake := &fakeServer{prepareResp: rootfsResp(testMountRoot + "/img"), reconcileResp: &imageprovider.ReconcileImagesResponse{}}
	c := startFakeServer(t, fake)
	ctx := t.Context()
	snapshot := c.Sequence()
	if _, err := c.PrepareImage(ctx, &client.PrepareRequest{ImageRef: "gcr.io/proj/image:v1", Form: imageprovider.ImageForm_IMAGE_FORM_ROOTFS, HolderID: "actor-1/app"}); err != nil {
		t.Fatalf("PrepareImage: %v", err)
	}
	first := fake.lastPrepare.GetSequence()
	if first <= snapshot {
		t.Errorf("PrepareImage sequence %d, want above the earlier Sequence() %d", first, snapshot)
	}
	if _, err := c.PrepareImage(ctx, &client.PrepareRequest{ImageRef: "gcr.io/proj/image:v1", Form: imageprovider.ImageForm_IMAGE_FORM_ROOTFS, HolderID: "actor-1/app"}); err != nil {
		t.Fatalf("PrepareImage: %v", err)
	}
	if second := fake.lastPrepare.GetSequence(); second <= first {
		t.Errorf("retried PrepareImage sequence %d, want above %d", second, first)
	}
	for _, seq := range []int64{0, -1} {
		if _, err := c.ReconcileImages(ctx, nil, seq); err == nil {
			t.Errorf("ReconcileImages with snapshot sequence %d succeeded, want error", seq)
		}
	}
	if fake.lastReconcile != nil {
		t.Errorf("ReconcileImages sent %v, want no call", fake.lastReconcile)
	}
}

func rootfsResp(dir string) *imageprovider.PrepareImageResponse {
	return &imageprovider.PrepareImageResponse{
		ImageDigest: "sha256:abc123",
		Rootfs:      &imageprovider.Rootfs{Dir: dir},
	}
}

func TestGRPCClientPrepareImageErrors(t *testing.T) {
	tests := []struct {
		name string
		resp *imageprovider.PrepareImageResponse
		err  error
		// wantIs is the sentinel the error wraps, if any.
		wantIs error
		// wantRelease is set when the plugin added the holder but the
		// answer is unusable.
		wantRelease bool
	}{
		{name: "failed precondition", err: status.Error(codes.FailedPrecondition, "no streaming index"), wantIs: client.ErrNotSupported},
		{name: "unimplemented", err: status.Error(codes.Unimplemented, "not served"), wantIs: client.ErrNotSupported},
		{name: "already exists", err: status.Error(codes.AlreadyExists, "holder exists"), wantIs: client.ErrHolderConflict},
		{name: "credentials required", err: credentialError(t, imageprovider.ErrorReason_ERROR_REASON_CREDENTIALS_REQUIRED, client.ErrorDomain), wantIs: client.ErrCredentialsRequired},
		{name: "credentials rejected", err: credentialError(t, imageprovider.ErrorReason_ERROR_REASON_CREDENTIALS_REJECTED, client.ErrorDomain), wantIs: client.ErrCredentialsRejected},
		// A reason from another domain is an ordinary decline.
		{name: "reason in another domain", err: credentialError(t, imageprovider.ErrorReason_ERROR_REASON_CREDENTIALS_REQUIRED, "other.example.com"), wantIs: client.ErrNotSupported},
		{name: "internal", err: status.Error(codes.Internal, "boom")},
		{name: "bad config", resp: &imageprovider.PrepareImageResponse{ConfigJson: []byte("{")}, wantRelease: true},
		{name: "no image", resp: &imageprovider.PrepareImageResponse{ImageDigest: "sha256:abc123"}, wantRelease: true},
		{name: "rootfs outside the mount root", resp: rootfsResp("/var/lib/other/img"), wantRelease: true},
		{name: "rootfs is the mount root", resp: rootfsResp(testMountRoot + "/"), wantRelease: true},
		{name: "rootfs escapes the mount root", resp: rootfsResp(testMountRoot + "/../other/img"), wantRelease: true},
		{name: "rootfs in a sibling with the same prefix", resp: rootfsResp(testMountRoot + "-other/img"), wantRelease: true},
		{name: "relative rootfs", resp: rootfsResp("img"), wantRelease: true},
		{name: "empty rootfs", resp: rootfsResp(""), wantRelease: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			fake := &fakeServer{prepareResp: tc.resp, prepareErr: tc.err}
			c := startFakeServer(t, fake)
			_, err := c.PrepareImage(t.Context(), &client.PrepareRequest{ImageRef: "docker.io/library/alpine:latest", Form: imageprovider.ImageForm_IMAGE_FORM_ROOTFS, HolderID: "actor-1/app"})
			if err == nil {
				t.Fatal("PrepareImage succeeded, want error")
			}
			for _, sentinel := range []error{client.ErrNotSupported, client.ErrCredentialsRequired, client.ErrCredentialsRejected, client.ErrHolderConflict} {
				if got, want := errors.Is(err, sentinel), sentinel == tc.wantIs; got != want {
					t.Errorf("errors.Is(%v, %v) = %v, want %v", err, sentinel, got, want)
				}
			}
			if tc.wantIs == client.ErrHolderConflict && status.Code(err) != codes.AlreadyExists {
				t.Errorf("status.Code(%v) = %v, want AlreadyExists", err, status.Code(err))
			}
			if released := fake.lastRelease.GetHolderId() == "actor-1/app"; released != tc.wantRelease {
				t.Errorf("released the holder = %v, want %v", released, tc.wantRelease)
			}
			if tc.wantRelease && fake.lastReleaseDeadline.IsZero() {
				t.Error("rollback ReleaseImage had no deadline")
			}
		})
	}
}

// credentialError returns a FailedPrecondition error with an ErrorInfo of
// reason in domain.
func credentialError(t *testing.T, reason imageprovider.ErrorReason, domain string) error {
	t.Helper()
	st, err := status.New(codes.FailedPrecondition, "credentials").WithDetails(&errdetails.ErrorInfo{
		Reason:   reason.String(),
		Domain:   domain,
		Metadata: map[string]string{"auth_key": "gcr.io/proj/image"},
	})
	if err != nil {
		t.Fatal(err)
	}
	return st.Err()
}

func TestGRPCClientReleaseImage(t *testing.T) {
	fake := &fakeServer{}
	c := startFakeServer(t, fake)

	if err := c.ReleaseImage(t.Context(), &client.ReleaseRequest{HolderID: "actor-1/app"}); err != nil {
		t.Fatalf("ReleaseImage: %v", err)
	}
	want := &imageprovider.ReleaseImageRequest{HolderId: "actor-1/app", MountRoot: testMountRoot}
	if !proto.Equal(fake.lastRelease, want) {
		t.Errorf("released %v, want %v", fake.lastRelease, want)
	}
	if err := c.ReleaseImage(t.Context(), nil); err == nil {
		t.Error("ReleaseImage(nil) succeeded, want error")
	}
	if err := c.ReleaseImage(t.Context(), &client.ReleaseRequest{}); err == nil {
		t.Error("ReleaseImage with empty HolderID succeeded, want error")
	}
}

func TestGRPCClientReconcileImages(t *testing.T) {
	fake := &fakeServer{reconcileResp: &imageprovider.ReconcileImagesResponse{
		LostHolders: []*imageprovider.LostHolder{{HolderId: "actor-2/app", Message: "no record"}},
	}}
	c := startFakeServer(t, fake)

	got, err := c.ReconcileImages(t.Context(), []string{"actor-1/app", "actor-2/app"}, 42)
	if err != nil {
		t.Fatalf("ReconcileImages: %v", err)
	}
	wantReq := &imageprovider.ReconcileImagesRequest{
		ActiveHolders:    []*imageprovider.ActiveHolder{{HolderId: "actor-1/app"}, {HolderId: "actor-2/app"}},
		MountRoot:        testMountRoot,
		SnapshotSequence: 42,
	}
	if !proto.Equal(fake.lastReconcile, wantReq) {
		t.Errorf("reconciled %v, want %v", fake.lastReconcile, wantReq)
	}
	want := &client.ReconcileResult{
		LostHolders: []client.LostHolder{{HolderID: "actor-2/app", Message: "no record"}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("ReconcileImages = %+v, want %+v", got, want)
	}
	fake.lastReconcile = nil
	if _, err := c.ReconcileImages(t.Context(), []string{"actor-1/app", ""}, 42); err == nil {
		t.Error("ReconcileImages with empty holder ID succeeded, want error")
	}
	if fake.lastReconcile != nil {
		t.Errorf("ReconcileImages with empty holder ID sent %v, want no call", fake.lastReconcile)
	}
}

var errKeychain = errors.New("credential provider failed")

type failingKeychain struct{}

func (failingKeychain) Resolve(authn.Resource) (authn.Authenticator, error) {
	return nil, errKeychain
}

type nilAuthKeychain struct{}

func (nilAuthKeychain) Resolve(authn.Resource) (authn.Authenticator, error) {
	return nil, nil
}

type nilConfigAuth struct{}

func (nilConfigAuth) Authorization() (*authn.AuthConfig, error) {
	return nil, nil
}

type nilConfigKeychain struct{}

func (nilConfigKeychain) Resolve(authn.Resource) (authn.Authenticator, error) {
	return nilConfigAuth{}, nil
}

func TestGRPCClientSetCredentials(t *testing.T) {
	creds := staticKeychain{username: "_token", password: "fresh"}
	sent := &imageprovider.SetCredentialsRequest{
		MountRoot:  testMountRoot,
		AuthKey:    "gcr.io/proj/image",
		Auth:       &imageprovider.RegistryAuth{Username: "_token", Password: "fresh", ServerAddress: "gcr.io"},
		Generation: 7,
	}
	for _, tc := range []struct {
		name     string
		keychain authn.Keychain
		req      *client.SetCredentialsRequest
		resp     *imageprovider.SetCredentialsResponse
		err      error
		want     *client.SetCredentialsResult
		wantErr  error
		wantSent *imageprovider.SetCredentialsRequest
	}{
		{
			name:     "keychain credentials",
			keychain: creds,
			req:      &client.SetCredentialsRequest{AuthKey: "gcr.io/proj/image", ImageRef: "gcr.io/proj/image:v1", Generation: 7},
			resp:     &imageprovider.SetCredentialsResponse{Generation: 9, AuthRefresh: imageprovider.AuthRefresh_AUTH_REFRESH_REQUIRED},
			want:     &client.SetCredentialsResult{Generation: 9, AuthRefresh: imageprovider.AuthRefresh_AUTH_REFRESH_REQUIRED},
			wantSent: sent,
		},
		{
			name:     "explicit credentials",
			keychain: failingKeychain{},
			req:      &client.SetCredentialsRequest{AuthKey: "pod-1", AuthConfig: &client.AuthConfig{Username: "u", Password: "p", ServerAddress: "gcr.io"}, Generation: 3},
			resp:     &imageprovider.SetCredentialsResponse{Generation: 3, AuthRefresh: imageprovider.AuthRefresh_AUTH_REFRESH_NOT_NEEDED},
			want:     &client.SetCredentialsResult{Generation: 3, AuthRefresh: imageprovider.AuthRefresh_AUTH_REFRESH_NOT_NEEDED},
			wantSent: &imageprovider.SetCredentialsRequest{
				MountRoot:  testMountRoot,
				AuthKey:    "pod-1",
				Auth:       &imageprovider.RegistryAuth{Username: "u", Password: "p", ServerAddress: "gcr.io"},
				Generation: 3,
			},
		},
		{
			name:     "plugin without SetCredentials",
			keychain: creds,
			req:      &client.SetCredentialsRequest{AuthKey: "gcr.io/proj/image", ImageRef: "gcr.io/proj/image:v1", Generation: 7},
			err:      status.Error(codes.Unimplemented, "unknown method"),
			wantErr:  client.ErrNotSupported,
			wantSent: sent,
		},
		{
			name:     "mount root not served",
			keychain: creds,
			req:      &client.SetCredentialsRequest{AuthKey: "gcr.io/proj/image", ImageRef: "gcr.io/proj/image:v1", Generation: 7},
			err:      status.Error(codes.FailedPrecondition, "mount root not served"),
			wantErr:  client.ErrNotSupported,
			wantSent: sent,
		},
		{
			name:     "provider unavailable",
			keychain: creds,
			req:      &client.SetCredentialsRequest{AuthKey: "gcr.io/proj/image", ImageRef: "gcr.io/proj/image:v1", Generation: 7},
			err:      status.Error(codes.Unavailable, "provider down"),
			wantErr:  errAny,
			wantSent: sent,
		},
		{
			// A failed lookup must not send the plugin empty credentials.
			name:     "keychain fails",
			keychain: failingKeychain{},
			req:      &client.SetCredentialsRequest{AuthKey: "gcr.io/proj/image", ImageRef: "gcr.io/proj/image:v1"},
			wantErr:  errKeychain,
		},
		{
			name:     "anonymous keychain",
			keychain: staticKeychain{},
			req:      &client.SetCredentialsRequest{AuthKey: "gcr.io/proj/image", ImageRef: "gcr.io/proj/image:v1"},
			wantErr:  client.ErrNoCredentials,
		},
		{
			name:     "nil authenticator from keychain",
			keychain: nilAuthKeychain{},
			req:      &client.SetCredentialsRequest{AuthKey: "gcr.io/proj/image", ImageRef: "gcr.io/proj/image:v1"},
			wantErr:  client.ErrNoCredentials,
		},
		{
			name:     "nil auth config from authenticator",
			keychain: nilConfigKeychain{},
			req:      &client.SetCredentialsRequest{AuthKey: "gcr.io/proj/image", ImageRef: "gcr.io/proj/image:v1"},
			wantErr:  client.ErrNoCredentials,
		},
		{
			// Explicit empty AuthConfig must not fall back to the node keychain.
			name:     "explicit empty auth config skips keychain",
			keychain: creds,
			req:      &client.SetCredentialsRequest{AuthKey: "pod-1", ImageRef: "gcr.io/proj/image:v1", AuthConfig: &client.AuthConfig{}},
			wantErr:  client.ErrNoCredentials,
		},
		{
			name:     "explicit server-address-only auth config skips keychain",
			keychain: failingKeychain{},
			req:      &client.SetCredentialsRequest{AuthKey: "pod-1", ImageRef: "gcr.io/proj/image:v1", AuthConfig: &client.AuthConfig{ServerAddress: "gcr.io"}},
			wantErr:  client.ErrNoCredentials,
		},
		{
			name:    "no keychain",
			req:     &client.SetCredentialsRequest{AuthKey: "gcr.io/proj/image", ImageRef: "gcr.io/proj/image:v1"},
			wantErr: client.ErrNoCredentials,
		},
		{
			name:    "nil request",
			req:     nil,
			wantErr: errAny,
		},
		{
			name:     "no auth config and no image ref with keychain",
			keychain: creds,
			req:      &client.SetCredentialsRequest{AuthKey: "gcr.io/proj/image"},
			wantErr:  errAny,
		},
		{
			name:    "no auth config and no image ref without keychain",
			req:     &client.SetCredentialsRequest{AuthKey: "gcr.io/proj/image"},
			wantErr: errAny,
		},
		{
			name:     "no auth key",
			keychain: creds,
			req:      &client.SetCredentialsRequest{ImageRef: "gcr.io/proj/image:v1"},
			wantErr:  errAny,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake := &fakeServer{setCredsResp: tc.resp, setCredsErr: tc.err}
			c := startFakeServer(t, fake, client.WithKeychain(tc.keychain))
			got, err := c.SetCredentials(t.Context(), tc.req)
			if tc.wantErr == errAny {
				if err == nil {
					t.Fatal("SetCredentials succeeded, want error")
				}
			} else if !errors.Is(err, tc.wantErr) {
				t.Fatalf("SetCredentials error = %v, want %v", err, tc.wantErr)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("SetCredentials = %+v, want %+v", got, tc.want)
			}
			if !proto.Equal(fake.lastSetCreds, tc.wantSent) {
				t.Errorf("SetCredentials sent %v, want %v", fake.lastSetCreds, tc.wantSent)
			}
		})
	}
}

// SetCredentials without a generation uses Sequence().
func TestGRPCClientSetCredentialsGeneration(t *testing.T) {
	fake := &fakeServer{setCredsResp: &imageprovider.SetCredentialsResponse{}}
	c := startFakeServer(t, fake)
	before := c.Sequence()
	if _, err := c.SetCredentials(t.Context(), &client.SetCredentialsRequest{AuthKey: "k", AuthConfig: &client.AuthConfig{Username: "u"}}); err != nil {
		t.Fatalf("SetCredentials: %v", err)
	}
	if got := fake.lastSetCreds.GetGeneration(); got <= before {
		t.Errorf("SetCredentials generation %d, want above %d", got, before)
	}
}

// errAny marks a test case that wants some error.
var errAny = errors.New("any error")

func TestAuthConfigRedactsSecrets(t *testing.T) {
	cfg := &client.AuthConfig{
		Username:      "user1",
		Password:      "secret-pass",
		Auth:          "secret-auth",
		ServerAddress: "gcr.io",
		IdentityToken: "secret-id",
		RegistryToken: "secret-reg",
	}
	var logBuf, jsonLogBuf bytes.Buffer
	req := client.SetCredentialsRequest{AuthKey: "k", AuthConfig: cfg}
	slog.New(slog.NewTextHandler(&logBuf, nil)).Info("creds", "ptr", cfg, "val", *cfg, "nil", (*client.AuthConfig)(nil), "req", req)
	slog.New(slog.NewJSONHandler(&jsonLogBuf, nil)).Info("creds", "ptr", cfg, "val", *cfg, "nil", (*client.AuthConfig)(nil), "req", req)
	for _, buf := range []string{logBuf.String(), jsonLogBuf.String()} {
		if strings.Contains(buf, "panicked") {
			t.Errorf("slog panicked on AuthConfig: %s", buf)
		}
	}
	ptrJSON, err := json.Marshal(cfg)
	if err != nil {
		t.Fatalf("json.Marshal(ptr): %v", err)
	}
	valJSON, err := json.Marshal(*cfg)
	if err != nil {
		t.Fatalf("json.Marshal(val): %v", err)
	}
	nilJSON, err := json.Marshal((*client.AuthConfig)(nil))
	if err != nil || string(nilJSON) != "null" {
		t.Fatalf("json.Marshal(nil) = %q, %v; want null", nilJSON, err)
	}
	var decoded client.AuthConfig
	if err := json.Unmarshal([]byte(`{"username":"user1","password":"secret-pass"}`), &decoded); err != nil {
		t.Fatalf("json.Unmarshal: %v", err)
	}
	if decoded.Password != "secret-pass" {
		t.Errorf("json.Unmarshal password = %q, want secret-pass", decoded.Password)
	}

	outputs := []string{
		fmt.Sprintf("%v", cfg),
		fmt.Sprintf("%+v", cfg),
		fmt.Sprintf("%#v", cfg),
		fmt.Sprintf("%+v", *cfg),
		logBuf.String(),
		jsonLogBuf.String(),
		string(ptrJSON),
		string(valJSON),
	}
	for _, out := range outputs {
		for _, secret := range []string{"secret-pass", "secret-auth", "secret-id", "secret-reg"} {
			if strings.Contains(out, secret) {
				t.Errorf("output leaked %q: %s", secret, out)
			}
		}
		if !strings.Contains(out, "user1") || !strings.Contains(out, "gcr.io") {
			t.Errorf("output missing non-secret fields: %s", out)
		}
	}
}

type contextKeychain struct {
	resolveErr bool
}

func (contextKeychain) Resolve(authn.Resource) (authn.Authenticator, error) {
	return nil, errors.New("non-context Resolve called")
}

func (k contextKeychain) ResolveContext(ctx context.Context, _ authn.Resource) (authn.Authenticator, error) {
	if k.resolveErr {
		return nil, ctx.Err()
	}
	return contextAuth{}, nil
}

type contextAuth struct{}

func (contextAuth) Authorization() (*authn.AuthConfig, error) {
	return nil, errors.New("non-context Authorization called")
}

func (contextAuth) AuthorizationContext(ctx context.Context) (*authn.AuthConfig, error) {
	return nil, ctx.Err()
}

func TestGRPCClientSetCredentialsContextKeychain(t *testing.T) {
	for _, resolveErr := range []bool{true, false} {
		c := startFakeServer(t, &fakeServer{}, client.WithKeychain(contextKeychain{resolveErr: resolveErr}))
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		_, err := c.SetCredentials(ctx, &client.SetCredentialsRequest{AuthKey: "k", ImageRef: "gcr.io/proj/img:v1"})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("resolveErr=%v: SetCredentials error = %v, want context.Canceled", resolveErr, err)
		}
	}
}

func TestGRPCClientAuthRefreshAndNegativeCounters(t *testing.T) {
	fake := &fakeServer{
		prepareResp: &imageprovider.PrepareImageResponse{
			Rootfs: &imageprovider.Rootfs{Dir: filepath.Join(testMountRoot, "img")},
		},
		setCredsResp: &imageprovider.SetCredentialsResponse{Generation: 1},
	}
	c := startFakeServer(t, fake)

	prep, err := c.PrepareImage(t.Context(), &client.PrepareRequest{ImageRef: "gcr.io/proj/img:v1", Form: imageprovider.ImageForm_IMAGE_FORM_ROOTFS, HolderID: "h1"})
	if err != nil {
		t.Fatalf("PrepareImage: %v", err)
	}
	if prep.AuthRefresh != imageprovider.AuthRefresh_AUTH_REFRESH_REQUIRED {
		t.Errorf("PrepareImage AuthRefresh = %v, want REQUIRED", prep.AuthRefresh)
	}
	set, err := c.SetCredentials(t.Context(), &client.SetCredentialsRequest{AuthKey: "k", AuthConfig: &client.AuthConfig{Username: "u"}})
	if err != nil {
		t.Fatalf("SetCredentials: %v", err)
	}
	if set.AuthRefresh != imageprovider.AuthRefresh_AUTH_REFRESH_REQUIRED {
		t.Errorf("SetCredentials AuthRefresh = %v, want REQUIRED", set.AuthRefresh)
	}
	if _, err := c.PrepareImage(t.Context(), &client.PrepareRequest{ImageRef: "gcr.io/proj/img:v1", Form: imageprovider.ImageForm_IMAGE_FORM_ROOTFS, HolderID: "h1", Sequence: -1}); err == nil {
		t.Error("PrepareImage with negative Sequence succeeded, want error")
	}
	if _, err := c.SetCredentials(t.Context(), &client.SetCredentialsRequest{AuthKey: "k", AuthConfig: &client.AuthConfig{Username: "u"}, Generation: -1}); err == nil {
		t.Error("SetCredentials with negative Generation succeeded, want error")
	}
}

func TestGRPCClientRollbackCanceledContextAndErrorJoin(t *testing.T) {
	t.Run("canceled caller context still releases holder", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		fake := &fakeServer{
			prepareResp: rootfsResp("/var/lib/other/img"),
		}
		// Cancel the caller's context as soon as PrepareImage returns, before
		// GRPCClient validates the response and runs rollback ReleaseImage.
		cancelAfterPrepare := func(callCtx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
			err := invoker(callCtx, method, req, reply, cc, opts...)
			if strings.HasSuffix(method, "/PrepareImage") {
				cancel()
			}
			return err
		}
		c := startFakeServer(t, fake, client.WithDialOptions(grpc.WithChainUnaryInterceptor(cancelAfterPrepare)))
		_, err := c.PrepareImage(ctx, &client.PrepareRequest{
			ImageRef: "gcr.io/proj/img:v1",
			Form:     imageprovider.ImageForm_IMAGE_FORM_ROOTFS,
			HolderID: "actor-1/app",
		})
		if err == nil {
			t.Fatal("PrepareImage succeeded, want error")
		}
		if fake.lastRelease == nil || fake.lastRelease.GetHolderId() != "actor-1/app" {
			t.Fatalf("rollback ReleaseImage = %v, want holder actor-1/app", fake.lastRelease)
		}
		if fake.lastReleaseCtxErr != nil {
			t.Errorf("rollback ReleaseImage ctx.Err() = %v, want nil", fake.lastReleaseCtxErr)
		}
		if fake.lastReleaseDeadline.IsZero() {
			t.Error("rollback ReleaseImage had no deadline")
		}
	})

	t.Run("joins rollback ReleaseImage error", func(t *testing.T) {
		fake := &fakeServer{
			prepareResp: rootfsResp("/var/lib/other/img"),
			releaseErr:  status.Error(codes.Internal, "release failed"),
		}
		c := startFakeServer(t, fake)
		_, err := c.PrepareImage(t.Context(), &client.PrepareRequest{
			ImageRef: "gcr.io/proj/img:v1",
			Form:     imageprovider.ImageForm_IMAGE_FORM_ROOTFS,
			HolderID: "actor-1/app",
		})
		if err == nil {
			t.Fatal("PrepareImage succeeded, want error")
		}
		if !strings.Contains(err.Error(), "want a directory under") {
			t.Errorf("error %q missing rootfs validation error", err)
		}
		if status.Code(err) != codes.Internal {
			t.Errorf("status.Code(%v) = %v, want Internal from joined rollback error", err, status.Code(err))
		}
	})
}

func TestGRPCClientProviderNameHygiene(t *testing.T) {
	fake := &fakeServer{
		infoResp: &imageprovider.GetPluginInfoResponse{ProviderName: "riptide"},
		prepareResp: &imageprovider.PrepareImageResponse{
			ProviderName: "bad-plugin",
			Rootfs:       &imageprovider.Rootfs{Dir: "/var/lib/other/img"},
		},
	}
	c := startFakeServer(t, fake)
	if _, err := c.Info(t.Context()); err != nil {
		t.Fatalf("Info: %v", err)
	}
	if c.Name() != "riptide" {
		t.Fatalf("Name = %q, want riptide", c.Name())
	}

	// Rejected PrepareImage must not mutate cached Name().
	if _, err := c.PrepareImage(t.Context(), &client.PrepareRequest{
		ImageRef: "gcr.io/proj/img:v1",
		Form:     imageprovider.ImageForm_IMAGE_FORM_ROOTFS,
		HolderID: "h1",
	}); err == nil {
		t.Fatal("PrepareImage with bad rootfs succeeded, want error")
	}
	if c.Name() != "riptide" {
		t.Errorf("Name after rejected PrepareImage = %q, want riptide", c.Name())
	}

	// Valid PrepareImage with empty provider_name must report "" in PrepareResult
	// instead of inheriting cached Name().
	fake.prepareResp = rootfsResp(testMountRoot + "/img")
	res, err := c.PrepareImage(t.Context(), &client.PrepareRequest{
		ImageRef: "gcr.io/proj/img:v1",
		Form:     imageprovider.ImageForm_IMAGE_FORM_ROOTFS,
		HolderID: "h1",
	})
	if err != nil {
		t.Fatalf("PrepareImage: %v", err)
	}
	if res.ProviderName != "" {
		t.Errorf("PrepareResult.ProviderName = %q, want empty", res.ProviderName)
	}
	if c.Name() != "riptide" {
		t.Errorf("Name after empty provider_name response = %q, want riptide", c.Name())
	}

	// PrepareImage before any Info still syncs lastSocketInfo so a
	// following Info does not wipe Name().
	fake2 := &fakeServer{
		infoResp: &imageprovider.GetPluginInfoResponse{State: imageprovider.PluginState_PLUGIN_STATE_SERVING},
		prepareResp: &imageprovider.PrepareImageResponse{
			ProviderName: "nydus",
			Rootfs:       &imageprovider.Rootfs{Dir: testMountRoot + "/img"},
		},
	}
	c2 := startFakeServer(t, fake2)
	if _, err := c2.PrepareImage(t.Context(), &client.PrepareRequest{
		ImageRef: "gcr.io/proj/img:v1",
		Form:     imageprovider.ImageForm_IMAGE_FORM_ROOTFS,
		HolderID: "h1",
	}); err != nil {
		t.Fatalf("PrepareImage: %v", err)
	}
	if c2.Name() != "nydus" {
		t.Fatalf("Name after PrepareImage = %q, want nydus", c2.Name())
	}
	if _, err := c2.Info(t.Context()); err != nil {
		t.Fatalf("Info = %v, want nil", err)
	}
	if c2.Name() != "nydus" {
		t.Errorf("Name after Info = %q, want nydus", c2.Name())
	}

	// A stale GetPluginInfo response finishing after the socket disappears must
	// not resurrect the old provider name.
	sock := filepath.Join(socketDir(t), "p.sock")
	inRPC := make(chan struct{})
	releaseRPC := make(chan struct{})
	slowSrv := &fakeServer{infoResp: &imageprovider.GetPluginInfoResponse{ProviderName: "old"}}
	var stopSlow func()
	{
		lis, err := net.Listen("unix", sock)
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		grpcSrv := grpc.NewServer(grpc.UnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
			close(inRPC)
			<-releaseRPC
			return handler(ctx, req)
		}))
		imageprovider.RegisterImageProviderPluginServer(grpcSrv, slowSrv)
		done := make(chan struct{})
		go func() {
			defer close(done)
			_ = grpcSrv.Serve(lis)
		}()
		stopSlow = func() {
			grpcSrv.Stop()
			<-done
		}
		t.Cleanup(stopSlow)
	}
	c3, err := client.NewGRPCClient(sock, testMountRoot)
	if err != nil {
		t.Fatalf("NewGRPCClient: %v", err)
	}
	defer c3.Close()

	infoDone := make(chan error, 1)
	go func() {
		_, err := c3.Info(t.Context())
		infoDone <- err
	}()
	<-inRPC
	// Remove the socket while GetPluginInfo is in flight and let a concurrent
	// Info observe the absence and bump socketGen.
	if err := os.Remove(sock); err != nil {
		t.Fatalf("remove socket: %v", err)
	}
	if got, err := c3.Info(t.Context()); err != nil || !reflect.DeepEqual(*got, client.PluginInfo{}) {
		t.Fatalf("Info while absent = (%+v, %v), want zero", got, err)
	}
	close(releaseRPC)
	if err := <-infoDone; err != nil {
		t.Fatalf("in-flight Info: %v", err)
	}
	if c3.Name() != "unknown" {
		t.Errorf("Name after stale Info returned = %q, want unknown", c3.Name())
	}
}

func TestGRPCClientWithDialOptions(t *testing.T) {
	var calls atomic.Int32
	interceptor := func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		calls.Add(1)
		return invoker(ctx, method, req, reply, cc, opts...)
	}
	c := startFakeServer(t, &fakeServer{
		infoResp: &imageprovider.GetPluginInfoResponse{ProviderName: "p1"},
	}, client.WithDialOptions(nil, grpc.WithChainUnaryInterceptor(interceptor)))

	if _, err := c.Info(t.Context()); err != nil {
		t.Fatalf("Info: %v", err)
	}
	if got := calls.Load(); got != 1 {
		t.Errorf("interceptor calls = %d, want 1", got)
	}
}

func TestIsSocketAvailableAndErrors(t *testing.T) {
	dir := t.TempDir()

	for _, empty := range []string{"", "unix://"} {
		ok, err := client.IsSocketAvailable(empty)
		if ok || err != nil {
			t.Errorf("IsSocketAvailable(%q) = (%v, %v), want (false, nil)", empty, ok, err)
		}
	}

	missing := filepath.Join(dir, "missing.sock")
	if ok, err := client.IsSocketAvailable(missing); ok || err != nil {
		t.Errorf("IsSocketAvailable(missing) = (%v, %v), want (false, nil)", ok, err)
	}

	// Regular file, directory, and ENOTDIR paths must return errors, not ErrNoPlugin.
	regFile := filepath.Join(dir, "not-a-sock")
	if err := os.WriteFile(regFile, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	subDir := filepath.Join(dir, "dir-as-sock")
	if err := os.Mkdir(subDir, 0o700); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		path string
	}{
		{name: "regular file", path: regFile},
		{name: "directory", path: subDir},
		{name: "not a directory parent (ENOTDIR)", path: filepath.Join(regFile, "plugin.sock")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ok, err := client.IsSocketAvailable(tc.path)
			if ok || err == nil {
				t.Fatalf("IsSocketAvailable(%s) = (%v, %v), want (false, error)", tc.path, ok, err)
			}
			c, err := client.NewGRPCClient(tc.path, testMountRoot)
			if err != nil {
				t.Fatalf("NewGRPCClient: %v", err)
			}
			defer c.Close()
			if _, err := c.PrepareImage(t.Context(), &client.PrepareRequest{ImageRef: "example.com/a:v1", Form: imageprovider.ImageForm_IMAGE_FORM_ROOTFS, HolderID: "h1"}); err == nil || errors.Is(err, client.ErrNoPlugin) {
				t.Errorf("PrepareImage error = %v, want non-ErrNoPlugin error", err)
			}
			if _, err := c.Info(t.Context()); err == nil {
				t.Error("Info succeeded, want error")
			}
		})
	}

	// Permission denied on parent directory must surface as an error, not ErrNoPlugin.
	t.Run("permission denied", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("root bypasses directory permission checks")
		}
		noAccessDir := filepath.Join(dir, "no-access")
		if err := os.Mkdir(noAccessDir, 0o700); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(noAccessDir, 0o700) })
		if err := os.Chmod(noAccessDir, 0o000); err != nil {
			t.Fatal(err)
		}
		sock := filepath.Join(noAccessDir, "plugin.sock")
		ok, err := client.IsSocketAvailable(sock)
		if ok || !errors.Is(err, os.ErrPermission) {
			t.Fatalf("IsSocketAvailable = (%v, %v), want (false, ErrPermission)", ok, err)
		}
		c, err := client.NewGRPCClient(sock, testMountRoot)
		if err != nil {
			t.Fatalf("NewGRPCClient: %v", err)
		}
		defer c.Close()
		if _, err := c.PrepareImage(t.Context(), &client.PrepareRequest{ImageRef: "example.com/a:v1", Form: imageprovider.ImageForm_IMAGE_FORM_ROOTFS, HolderID: "h1"}); !errors.Is(err, os.ErrPermission) || errors.Is(err, client.ErrNoPlugin) {
			t.Errorf("PrepareImage error = %v, want ErrPermission (not ErrNoPlugin)", err)
		}
		if _, err := c.Info(t.Context()); !errors.Is(err, os.ErrPermission) {
			t.Errorf("Info error = %v, want ErrPermission", err)
		}
	})
}

func TestGRPCClientStaleSocket(t *testing.T) {
	sock := filepath.Join(socketDir(t), "stale.sock")
	lis, err := net.ListenUnix("unix", &net.UnixAddr{Name: sock, Net: "unix"})
	if err != nil {
		t.Fatalf("ListenUnix: %v", err)
	}
	lis.SetUnlinkOnClose(false)
	if err := lis.Close(); err != nil {
		t.Fatalf("Close listener: %v", err)
	}

	ok, err := client.IsSocketAvailable(sock)
	if !ok || err != nil {
		t.Fatalf("IsSocketAvailable(stale) = (%v, %v), want (true, nil)", ok, err)
	}
	c, err := client.NewGRPCClient(sock, testMountRoot)
	if err != nil {
		t.Fatalf("NewGRPCClient: %v", err)
	}
	defer c.Close()

	_, err = c.PrepareImage(t.Context(), &client.PrepareRequest{ImageRef: "example.com/a:v1", Form: imageprovider.ImageForm_IMAGE_FORM_ROOTFS, HolderID: "h1"})
	if err == nil || errors.Is(err, client.ErrNoPlugin) || status.Code(err) != codes.Unavailable {
		t.Errorf("PrepareImage(stale) = %v, want codes.Unavailable", err)
	}
	info, err := c.Info(t.Context())
	if info != nil || err == nil || status.Code(err) != codes.Unavailable {
		t.Errorf("Info(stale) = (%+v, %v), want (nil, codes.Unavailable)", info, err)
	}
}

// startServerOnSocket serves srv on sock and returns a stop function.
func startServerOnSocket(t *testing.T, sock string, srv *fakeServer) func() {
	t.Helper()
	lis, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatalf("listen unix %s: %v", sock, err)
	}
	grpcSrv := grpc.NewServer()
	imageprovider.RegisterImageProviderPluginServer(grpcSrv, srv)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = grpcSrv.Serve(lis)
	}()
	var once sync.Once
	stop := func() {
		once.Do(func() {
			grpcSrv.Stop()
			<-done
		})
	}
	t.Cleanup(stop)
	return stop
}

func waitForInfo(t *testing.T, c *client.GRPCClient, wantProvider string) *client.PluginInfo {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	var lastErr error
	for {
		info, err := c.Info(ctx)
		if err == nil && info.ProviderName == wantProvider {
			return info
		}
		lastErr = err
		select {
		case <-ctx.Done():
			t.Fatalf("Info did not recover with provider %q before timeout (last err: %v)", wantProvider, lastErr)
		case <-ticker.C:
		}
	}
}

func TestGRPCClientSocketRestartAndRenameRecovery(t *testing.T) {
	// Configure an hour-long backoff so recovery only succeeds if
	// checkSocket calls ResetConnectBackoff on socket recreate / rename.
	longBackoff := client.WithDialOptions(grpc.WithConnectParams(grpc.ConnectParams{
		Backoff: backoff.Config{
			BaseDelay:  time.Hour,
			Multiplier: 1.6,
			MaxDelay:   time.Hour,
		},
		MinConnectTimeout: 5 * time.Second,
	}))

	t.Run("disappear and recreate", func(t *testing.T) {
		sock := filepath.Join(socketDir(t), "p.sock")
		stop1 := startServerOnSocket(t, sock, &fakeServer{
			infoResp: &imageprovider.GetPluginInfoResponse{ProviderName: "p1", InstanceId: "id-1"},
		})
		c, err := client.NewGRPCClient(sock, testMountRoot, longBackoff)
		if err != nil {
			t.Fatalf("NewGRPCClient: %v", err)
		}
		defer c.Close()

		info, err := c.Info(t.Context())
		if err != nil || info.ProviderName != "p1" || c.Name() != "p1" {
			t.Fatalf("initial Info = (%+v, %v), Name = %q", info, err, c.Name())
		}

		// Stop server (unlinks socket), verify Name resets to "unknown".
		stop1()
		info, err = c.Info(t.Context())
		if err != nil || !reflect.DeepEqual(*info, client.PluginInfo{}) {
			t.Fatalf("Info without socket = (%+v, %v), want zero", info, err)
		}
		if c.Name() != "unknown" {
			t.Errorf("Name after socket removed = %q, want unknown", c.Name())
		}

		// Force a dial attempt against the missing socket so the subchannel
		// enters the 1h TRANSIENT_FAILURE backoff (the first call may see EOF
		// from the closing transport and move READY->IDLE instead of dialing).
		enteredBackoff := false
		for range 5 {
			err := c.ReleaseImage(t.Context(), &client.ReleaseRequest{HolderID: "h1"})
			if err != nil && strings.Contains(err.Error(), "no such file or directory") {
				enteredBackoff = true
				break
			}
		}
		if !enteredBackoff {
			t.Fatal("ReleaseImage did not dial the missing socket to enter backoff")
		}

		// Recreate socket with a new server and verify rapid recovery.
		startServerOnSocket(t, sock, &fakeServer{
			infoResp: &imageprovider.GetPluginInfoResponse{ProviderName: "p2", InstanceId: "id-2"},
		})
		got := waitForInfo(t, c, "p2")
		if got.InstanceID != "id-2" || c.Name() != "p2" {
			t.Errorf("recovered Info = %+v, Name = %q; want id-2 / p2", got, c.Name())
		}

		// Replacing the socket with a regular file (stat error) must clear Name().
		_ = os.Remove(sock)
		if err := os.WriteFile(sock, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := c.Info(t.Context()); err == nil {
			t.Fatal("Info on regular file succeeded, want error")
		}
		if c.Name() != "unknown" {
			t.Errorf("Name after stat error = %q, want unknown", c.Name())
		}
	})

	t.Run("atomic rename over stale socket", func(t *testing.T) {
		dir := socketDir(t)
		sock := filepath.Join(dir, "p.sock")

		// Leave a stale socket behind.
		staleLis, err := net.ListenUnix("unix", &net.UnixAddr{Name: sock, Net: "unix"})
		if err != nil {
			t.Fatalf("ListenUnix stale: %v", err)
		}
		staleLis.SetUnlinkOnClose(false)
		_ = staleLis.Close()

		c, err := client.NewGRPCClient(sock, testMountRoot, longBackoff)
		if err != nil {
			t.Fatalf("NewGRPCClient: %v", err)
		}
		defer c.Close()

		// Hit the stale socket to enter 1h TRANSIENT_FAILURE backoff.
		if _, err := c.Info(t.Context()); err == nil {
			t.Fatal("Info on stale socket succeeded, want error")
		}

		// Atomically replace stale socket via os.Rename (same path, new inode).
		tmpSock := filepath.Join(dir, "t.sock")
		lis, err := net.ListenUnix("unix", &net.UnixAddr{Name: tmpSock, Net: "unix"})
		if err != nil {
			t.Fatalf("ListenUnix tmp: %v", err)
		}
		lis.SetUnlinkOnClose(false)
		if err := os.Rename(tmpSock, sock); err != nil {
			_ = lis.Close()
			t.Fatalf("Rename socket: %v", err)
		}
		grpcSrv := grpc.NewServer()
		imageprovider.RegisterImageProviderPluginServer(grpcSrv, &fakeServer{
			infoResp: &imageprovider.GetPluginInfoResponse{ProviderName: "p3", InstanceId: "id-3"},
		})
		done := make(chan struct{})
		go func() {
			defer close(done)
			_ = grpcSrv.Serve(lis)
		}()
		t.Cleanup(func() {
			grpcSrv.Stop()
			<-done
			_ = os.Remove(sock)
		})

		got := waitForInfo(t, c, "p3")
		if got.InstanceID != "id-3" || c.Name() != "p3" {
			t.Errorf("recovered Info = %+v, Name = %q; want id-3 / p3", got, c.Name())
		}
	})

	for _, tc := range []struct {
		name string
		call func(context.Context, *client.GRPCClient) error
	}{
		{
			name: "ReleaseImage",
			call: func(ctx context.Context, c *client.GRPCClient) error {
				return c.ReleaseImage(ctx, &client.ReleaseRequest{HolderID: "h1"})
			},
		},
		{
			name: "ReconcileImages",
			call: func(ctx context.Context, c *client.GRPCClient) error {
				_, err := c.ReconcileImages(ctx, []string{"h1"}, c.Sequence())
				return err
			},
		},
		{
			name: "SetCredentials",
			call: func(ctx context.Context, c *client.GRPCClient) error {
				_, err := c.SetCredentials(ctx, &client.SetCredentialsRequest{
					AuthKey:    "k1",
					AuthConfig: &client.AuthConfig{Username: "u", Password: "p"},
				})
				return err
			},
		},
	} {
		t.Run("restart recovery via "+tc.name, func(t *testing.T) {
			sock := filepath.Join(socketDir(t), "p.sock")
			stop1 := startServerOnSocket(t, sock, &fakeServer{
				infoResp: &imageprovider.GetPluginInfoResponse{ProviderName: "p1", InstanceId: "id-1"},
			})
			c, err := client.NewGRPCClient(sock, testMountRoot, longBackoff)
			if err != nil {
				t.Fatalf("NewGRPCClient: %v", err)
			}
			defer c.Close()

			if _, err := c.Info(t.Context()); err != nil || c.Name() != "p1" {
				t.Fatalf("initial Info err = %v, Name = %q", err, c.Name())
			}

			// Stop server and dial the missing socket using only tc.call so
			// it resets Name() and enters the 1h TRANSIENT_FAILURE backoff.
			stop1()
			enteredBackoff := false
			for range 5 {
				err := tc.call(t.Context(), c)
				if err != nil && (strings.Contains(err.Error(), "no such file or directory") || errors.Is(err, client.ErrNoPlugin)) {
					enteredBackoff = true
					break
				}
			}
			if !enteredBackoff {
				t.Fatalf("%s did not dial the missing socket to enter backoff", tc.name)
			}
			if c.Name() != "unknown" {
				t.Errorf("Name after %s on missing socket = %q, want unknown", tc.name, c.Name())
			}

			// Start a new server on the same path and recover using only tc.call.
			startServerOnSocket(t, sock, &fakeServer{
				infoResp: &imageprovider.GetPluginInfoResponse{ProviderName: "p2", InstanceId: "id-2"},
			})
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			ticker := time.NewTicker(10 * time.Millisecond)
			defer ticker.Stop()
			var lastErr error
			for {
				if err := tc.call(ctx, c); err == nil {
					break
				} else {
					lastErr = err
				}
				select {
				case <-ctx.Done():
					t.Fatalf("%s did not recover before timeout (last err: %v)", tc.name, lastErr)
				case <-ticker.C:
				}
			}
		})
	}
}

type blockingKeychain struct {
	mu       sync.Mutex
	calls    int
	started1 chan struct{}
	unblock1 chan struct{}
}

func (k *blockingKeychain) Resolve(_ authn.Resource) (authn.Authenticator, error) {
	k.mu.Lock()
	k.calls++
	n := k.calls
	k.mu.Unlock()
	if n == 1 {
		close(k.started1)
		<-k.unblock1
		return authn.FromConfig(authn.AuthConfig{Username: "u", Password: "older"}), nil
	}
	return authn.FromConfig(authn.AuthConfig{Username: "u", Password: "newer"}), nil
}

func TestGRPCClientSetCredentialsSequenceAndValidation(t *testing.T) {
	t.Run("validates missing AuthConfig and ImageRef before checking socket", func(t *testing.T) {
		sock := filepath.Join(socketDir(t), "missing.sock")
		c, err := client.NewGRPCClient(sock, testMountRoot)
		if err != nil {
			t.Fatalf("NewGRPCClient: %v", err)
		}
		defer c.Close()
		_, err = c.SetCredentials(t.Context(), &client.SetCredentialsRequest{AuthKey: "k"})
		if got := status.Code(err); got != codes.InvalidArgument {
			t.Fatalf("SetCredentials without AuthConfig/ImageRef = %v (code %v), want InvalidArgument", err, got)
		}
	})

	t.Run("advances sequence floor from response generation, Info, and Reconcile", func(t *testing.T) {
		farFuture := time.Now().Add(24 * time.Hour).UnixNano()
		fake := &fakeServer{
			setCredsResp:  &imageprovider.SetCredentialsResponse{Generation: farFuture},
			infoResp:      &imageprovider.GetPluginInfoResponse{MaxSequence: farFuture + 100},
			reconcileResp: &imageprovider.ReconcileImagesResponse{MaxSequence: farFuture + 200},
		}
		c := startFakeServer(t, fake)

		if _, err := c.SetCredentials(t.Context(), &client.SetCredentialsRequest{
			AuthKey:    "k",
			AuthConfig: &client.AuthConfig{Username: "u", Password: "p"},
		}); err != nil {
			t.Fatalf("SetCredentials: %v", err)
		}
		if seq := c.Sequence(); seq <= farFuture {
			t.Errorf("Sequence after SetCredentials = %d, want > %d", seq, farFuture)
		}
		if _, err := c.Info(t.Context()); err != nil {
			t.Fatalf("Info: %v", err)
		}
		if seq := c.Sequence(); seq <= farFuture+100 {
			t.Errorf("Sequence after Info = %d, want > %d", seq, farFuture+100)
		}
		if _, err := c.ReconcileImages(t.Context(), nil, c.Sequence()); err != nil {
			t.Fatalf("ReconcileImages: %v", err)
		}
		if seq := c.Sequence(); seq <= farFuture+200 {
			t.Errorf("Sequence after ReconcileImages = %d, want > %d", seq, farFuture+200)
		}
	})

	t.Run("stamps generation before keychain lookup", func(t *testing.T) {
		kc := &blockingKeychain{
			started1: make(chan struct{}),
			unblock1: make(chan struct{}),
		}
		fake := &fakeServer{
			setCredsResp: &imageprovider.SetCredentialsResponse{Generation: 1},
		}
		c := startFakeServer(t, fake, client.WithKeychain(kc))

		done1 := make(chan error, 1)
		go func() {
			_, err := c.SetCredentials(t.Context(), &client.SetCredentialsRequest{
				AuthKey:  "k",
				ImageRef: "gcr.io/proj/img:v1",
			})
			done1 <- err
		}()
		<-kc.started1
		if _, err := c.SetCredentials(t.Context(), &client.SetCredentialsRequest{
			AuthKey:  "k",
			ImageRef: "gcr.io/proj/img:v1",
		}); err != nil {
			t.Fatalf("second SetCredentials: %v", err)
		}
		close(kc.unblock1)
		if err := <-done1; err != nil {
			t.Fatalf("first SetCredentials: %v", err)
		}

		fake.mu.Lock()
		log := append([]*imageprovider.SetCredentialsRequest(nil), fake.setCredsLog...)
		fake.mu.Unlock()
		if len(log) != 2 {
			t.Fatalf("recorded %d SetCredentials RPCs, want 2", len(log))
		}
		var olderGen, newerGen int64
		for _, r := range log {
			switch r.GetAuth().GetPassword() {
			case "older":
				olderGen = r.GetGeneration()
			case "newer":
				newerGen = r.GetGeneration()
			}
		}
		if olderGen <= 0 || newerGen <= 0 || olderGen >= newerGen {
			t.Errorf("olderGen=%d, newerGen=%d; want 0 < olderGen < newerGen", olderGen, newerGen)
		}
	})
}
