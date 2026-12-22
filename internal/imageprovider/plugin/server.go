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
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	imageprovider "go.ate.dev/substrate/api/imageprovider/v1preview"
	"go.ate.dev/substrate/internal/imageprovider/client"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	// DefaultListenSocket is the Unix socket a plugin listens on, where
	// clients look for it.
	DefaultListenSocket = client.DefaultSocketPath

	// DefaultDrainCompleteFile is the file ServeUnixSocket writes when it
	// stops, for a preStop hook to wait on.
	DefaultDrainCompleteFile = "/run/ate/drain-complete"

	// gracefulStopTimeout bounds how long ServeUnixSocket waits for open RPCs
	// after draining.
	gracefulStopTimeout = 5 * time.Second
)

// Server implements the ImageProviderPlugin service on a Driver. It serves
// only IMAGE_FORM_ROOTFS.
type Server struct {
	imageprovider.UnimplementedImageProviderPluginServer
	driver *Driver
	// instanceID is a random 128-bit hex value, new for every Server.
	instanceID string
}

// NewServer returns a Server for driver.
func NewServer(driver *Driver) *Server {
	var id [16]byte
	// crypto/rand.Read never fails.
	_, _ = rand.Read(id[:])
	return &Server{driver: driver, instanceID: hex.EncodeToString(id[:])}
}

func isCleanMountRoot(mountRoot string) bool {
	return filepath.IsAbs(mountRoot) && filepath.Clean(mountRoot) == mountRoot && mountRoot != "/"
}

// GetPluginInfo returns the provider name, the instance ID, supported image
// forms, PLUGIN_STATE_DRAINING once the driver drains (or
// PLUGIN_STATE_UNSPECIFIED if the provider health check fails), and (when
// mount_root is set) mount_root-scoped auth keys needing credentials and
// high-water sequence.
func (s *Server) GetPluginInfo(ctx context.Context, req *imageprovider.GetPluginInfoRequest) (*imageprovider.GetPluginInfoResponse, error) {
	mountRoot := req.GetMountRoot()
	if mountRoot != "" {
		if !isCleanMountRoot(mountRoot) {
			return nil, status.Errorf(codes.InvalidArgument, "mount_root %q must be a cleaned absolute path", mountRoot)
		}
		if !s.driver.ServesMountRoot(mountRoot) {
			return nil, status.Errorf(codes.FailedPrecondition, "mount root %s is not served", mountRoot)
		}
	}
	state := imageprovider.PluginState_PLUGIN_STATE_SERVING
	if s.driver.Draining() {
		state = imageprovider.PluginState_PLUGIN_STATE_DRAINING
	} else if err := s.driver.probeCached(ctx); err != nil {
		state = imageprovider.PluginState_PLUGIN_STATE_UNSPECIFIED
	}
	resp := &imageprovider.GetPluginInfoResponse{
		ProviderName:   s.driver.Name(),
		State:          state,
		InstanceId:     s.instanceID,
		SupportedForms: []imageprovider.ImageForm{imageprovider.ImageForm_IMAGE_FORM_ROOTFS},
	}
	if mountRoot != "" {
		resp.AuthKeysNeedingCredentials, resp.MaxSequence = s.driver.MountRootInfo(mountRoot)
	}
	return resp, nil
}

// PrepareImage prepares the image and adds the holder on it. It returns
// InvalidArgument for a request without an image, holder, cleaned mount root,
// form or positive sequence, FailedPrecondition when the driver declines the
// image or does not serve the mount root or form, FailedPrecondition with an
// ErrorInfo when the driver holds no credentials for the auth key or the
// registry rejects them, and AlreadyExists when the holder exists for
// another image, auth key or form.
func (s *Server) PrepareImage(ctx context.Context, req *imageprovider.PrepareImageRequest) (*imageprovider.PrepareImageResponse, error) {
	if req.GetImageRef() == "" || req.GetHolderId() == "" || req.GetMountRoot() == "" {
		return nil, status.Error(codes.InvalidArgument, "image_ref, holder_id and mount_root are required")
	}
	if !isCleanMountRoot(req.GetMountRoot()) {
		return nil, status.Errorf(codes.InvalidArgument, "mount_root %q must be a cleaned absolute path", req.GetMountRoot())
	}
	if req.GetSequence() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "sequence must be positive")
	}
	if req.GetForm() == imageprovider.ImageForm_IMAGE_FORM_UNSPECIFIED {
		return nil, status.Error(codes.InvalidArgument, "form is required")
	}
	res, err := s.driver.PrepareImage(ctx, req.GetMountRoot(), &client.PrepareRequest{
		ImageRef: req.GetImageRef(),
		Form:     req.GetForm(),
		HolderID: req.GetHolderId(),
		AuthKey:  req.GetAuthKey(),
		Sequence: req.GetSequence(),
	})
	if errors.Is(err, client.ErrCredentialsRequired) {
		return nil, credentialError(err, imageprovider.ErrorReason_ERROR_REASON_CREDENTIALS_REQUIRED, req.GetAuthKey())
	}
	if errors.Is(err, client.ErrCredentialsRejected) {
		return nil, credentialError(err, imageprovider.ErrorReason_ERROR_REASON_CREDENTIALS_REJECTED, req.GetAuthKey())
	}
	if errors.Is(err, client.ErrNotSupported) {
		return nil, status.Errorf(codes.FailedPrecondition, "%v", err)
	}
	if errors.Is(err, ErrHolderConflict) {
		return nil, status.Errorf(codes.AlreadyExists, "%v", err)
	}
	if err != nil {
		return nil, internalError(err)
	}
	if res.Rootfs == nil {
		return nil, status.Error(codes.Internal, "driver returned no rootfs")
	}
	cfg, err := json.Marshal(res.Config)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "encoding image config: %v", err)
	}
	return &imageprovider.PrepareImageResponse{
		ImageDigest:  res.ImageDigest,
		ConfigJson:   cfg,
		ProviderName: res.ProviderName,
		Rootfs:       &imageprovider.Rootfs{Dir: res.Rootfs.Dir},
		AuthRefresh:  res.AuthRefresh,
	}, nil
}

// ReleaseImage releases a holder. It returns InvalidArgument for a request
// without a holder or cleaned mount root. Removing a holder the driver does
// not have succeeds.
func (s *Server) ReleaseImage(ctx context.Context, req *imageprovider.ReleaseImageRequest) (*imageprovider.ReleaseImageResponse, error) {
	if req.GetHolderId() == "" || req.GetMountRoot() == "" {
		return nil, status.Error(codes.InvalidArgument, "holder_id and mount_root are required")
	}
	if !isCleanMountRoot(req.GetMountRoot()) {
		return nil, status.Errorf(codes.InvalidArgument, "mount_root %q must be a cleaned absolute path", req.GetMountRoot())
	}
	if !s.driver.ServesMountRoot(req.GetMountRoot()) {
		return nil, status.Errorf(codes.FailedPrecondition, "mount root %s is not served", req.GetMountRoot())
	}
	if err := s.driver.ReleaseImage(ctx, req.GetMountRoot(), &client.ReleaseRequest{HolderID: req.GetHolderId()}); err != nil {
		return nil, internalError(err)
	}
	return &imageprovider.ReleaseImageResponse{}, nil
}

// ReconcileImages replaces the driver's holders under the mount root with the
// active holders. It returns InvalidArgument for a request without a cleaned
// mount root or positive snapshot sequence, or with an empty holder ID,
// FailedPrecondition for a mount root the driver does not serve, and
// Unavailable when the driver cannot check the holders now.
func (s *Server) ReconcileImages(ctx context.Context, req *imageprovider.ReconcileImagesRequest) (*imageprovider.ReconcileImagesResponse, error) {
	if req.GetMountRoot() == "" {
		return nil, status.Error(codes.InvalidArgument, "mount_root is required")
	}
	if !isCleanMountRoot(req.GetMountRoot()) {
		return nil, status.Errorf(codes.InvalidArgument, "mount_root %q must be a cleaned absolute path", req.GetMountRoot())
	}
	if req.GetSnapshotSequence() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "snapshot_sequence must be positive")
	}
	ids := make([]string, 0, len(req.GetActiveHolders()))
	for _, h := range req.GetActiveHolders() {
		if h.GetHolderId() == "" {
			return nil, status.Error(codes.InvalidArgument, "active holder without a holder_id")
		}
		ids = append(ids, h.GetHolderId())
	}
	res, err := s.driver.ReconcileImages(ctx, req.GetMountRoot(), ids, req.GetSnapshotSequence())
	if errors.Is(err, client.ErrNotSupported) {
		return nil, status.Errorf(codes.FailedPrecondition, "%v", err)
	}
	if err != nil {
		return nil, internalError(err)
	}
	out := &imageprovider.ReconcileImagesResponse{
		MaxSequence: res.MaxSequence,
	}
	for _, h := range res.LostHolders {
		out.LostHolders = append(out.LostHolders, &imageprovider.LostHolder{HolderId: h.HolderID, Message: h.Message})
	}
	return out, nil
}

// SetCredentials creates or replaces the credentials of an auth key. It
// returns InvalidArgument for a request without a cleaned mount root, auth
// key, credentials or positive generation, FailedPrecondition for a mount root
// the driver does not serve, and Unavailable when the driver stored the
// credentials but could not give them to its provider.
func (s *Server) SetCredentials(ctx context.Context, req *imageprovider.SetCredentialsRequest) (*imageprovider.SetCredentialsResponse, error) {
	if req.GetMountRoot() == "" || req.GetAuthKey() == "" {
		return nil, status.Error(codes.InvalidArgument, "mount_root and auth_key are required")
	}
	if !isCleanMountRoot(req.GetMountRoot()) {
		return nil, status.Errorf(codes.InvalidArgument, "mount_root %q must be a cleaned absolute path", req.GetMountRoot())
	}
	auth := authConfig(req.GetAuth())
	if auth.Empty() {
		return nil, status.Error(codes.InvalidArgument, "auth is required")
	}
	if req.GetGeneration() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "generation must be positive")
	}
	res, err := s.driver.SetCredentials(ctx, req.GetMountRoot(), &client.SetCredentialsRequest{
		AuthKey:    req.GetAuthKey(),
		AuthConfig: auth,
		Generation: req.GetGeneration(),
	})
	if errors.Is(err, client.ErrNotSupported) {
		return nil, status.Errorf(codes.FailedPrecondition, "%v", err)
	}
	if err != nil {
		return nil, internalError(err)
	}
	return &imageprovider.SetCredentialsResponse{Generation: res.Generation, AuthRefresh: res.AuthRefresh}, nil
}

// credentialError returns a FailedPrecondition error with a
// google.rpc.ErrorInfo of reason for authKey.
func credentialError(err error, reason imageprovider.ErrorReason, authKey string) error {
	st, detailErr := status.New(codes.FailedPrecondition, err.Error()).WithDetails(&errdetails.ErrorInfo{
		Reason:   reason.String(),
		Domain:   client.ErrorDomain,
		Metadata: map[string]string{"auth_key": authKey},
	})
	if detailErr != nil {
		return internalError(errors.Join(err, detailErr))
	}
	return st.Err()
}

// authConfig converts request credentials. It returns nil for nil.
func authConfig(a *imageprovider.RegistryAuth) *client.AuthConfig {
	if a == nil {
		return nil
	}
	return &client.AuthConfig{
		Username:      a.GetUsername(),
		Password:      a.GetPassword(),
		Auth:          a.GetAuth(),
		ServerAddress: a.GetServerAddress(),
		IdentityToken: a.GetIdentityToken(),
		RegistryToken: a.GetRegistryToken(),
	}
}

// cleanUnixSocketPath strips any unix:// prefix and validates that the socket
// path is non-empty and absolute.
func cleanUnixSocketPath(listenSocket string) (string, error) {
	sockPath := strings.TrimPrefix(listenSocket, "unix://")
	if sockPath == "" {
		return "", errors.New("socket path is required")
	}
	if !filepath.IsAbs(sockPath) {
		return "", fmt.Errorf("socket path %q must be absolute", listenSocket)
	}
	return filepath.Clean(sockPath), nil
}

// ServeUnixSocket serves driver on the Unix socket listenSocket until ctx
// ends. It first locks the socket, so a second plugin on the same path fails
// before it touches the work dir, and holds the lock until active RPCs finish
// and drainCompleteFile is written. Before it listens, it creates the mount
// roots and checks that each is under a mount with shared propagation, waits
// for the provider to pass its health check, and prepares the work dir and
// restores the recorded holders. When ctx ends, it drains the driver while
// still serving, so workloads can release their holders, then stops and writes
// drainCompleteFile, if set.
func ServeUnixSocket(ctx context.Context, listenSocket, drainCompleteFile string, driver *Driver, opts ...grpc.ServerOption) error {
	sockPath, err := cleanUnixSocketPath(listenSocket)
	if err != nil {
		return err
	}
	lock, err := lockUnixSocket(sockPath)
	if err != nil {
		return err
	}
	defer func() { _ = lock.Close() }()
	if drainCompleteFile != "" {
		if err := os.Remove(drainCompleteFile); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("removing stale drain-complete file: %w", err)
		}
	}
	if err := driver.prepareMountRoots(); err != nil {
		return err
	}
	if err := driver.waitReady(ctx); err != nil {
		return err
	}
	if err := driver.prepareWorkDir(ctx); err != nil {
		return err
	}
	// Keep lock owned by ServeUnixSocket across GracefulStop and writing
	// drainCompleteFile, so a surging replacement plugin cannot touch workDir
	// while active RPCs still run.
	lis, err := listenUnixSocketLocked(sockPath, nil)
	if err != nil {
		return err
	}
	if err := serve(ctx, lis, driver, opts...); err != nil {
		return err
	}
	if drainCompleteFile != "" {
		if err := writeFileAtomic(drainCompleteFile, []byte(time.Now().UTC().Format(time.RFC3339)+"\n"), 0o644); err != nil {
			return fmt.Errorf("writing drain-complete file: %w", err)
		}
	}
	return nil
}

// ListenUnixSocket listens on sockPath, replacing a stale socket file, and
// limits the socket to its owner. It holds a lock on sockPath.lock while it
// listens, so a second plugin on the same path fails instead of taking the
// socket over. It creates the socket in the private directory sockPath.d
// and moves it to sockPath. The listener removes the socket and releases
// the lock when it closes.
func ListenUnixSocket(sockPath string) (net.Listener, error) {
	clean, err := cleanUnixSocketPath(sockPath)
	if err != nil {
		return nil, err
	}
	lock, err := lockUnixSocket(clean)
	if err != nil {
		return nil, err
	}
	lis, err := listenUnixSocketLocked(clean, lock)
	if err != nil {
		_ = lock.Close()
		return nil, err
	}
	return lis, nil
}

// lockUnixSocket creates the directory of sockPath and locks sockPath.lock.
// It fails if another plugin holds the lock.
func lockUnixSocket(sockPath string) (*os.File, error) {
	if err := os.MkdirAll(filepath.Dir(sockPath), 0o755); err != nil {
		return nil, fmt.Errorf("creating socket directory: %w", err)
	}
	lock, err := os.OpenFile(sockPath+".lock", os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, fmt.Errorf("opening socket lock: %w", err)
	}
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = lock.Close()
		return nil, fmt.Errorf("locking %s for %s, which another plugin may serve: %w", lock.Name(), sockPath, err)
	}
	return lock, nil
}

// listenUnixSocketLocked listens on sockPath while the caller holds lock
// from lockUnixSocket. The listener releases lock when it closes.
func listenUnixSocketLocked(sockPath string, lock *os.File) (net.Listener, error) {
	// Listen in a private directory, and move the socket to sockPath once
	// it is limited to its owner, so no one else can connect before. The
	// lock guards the directory too, so one a crashed plugin left is removed.
	tmpDir := sockPath + ".d"
	err := os.RemoveAll(tmpDir)
	if err == nil {
		err = os.Mkdir(tmpDir, 0o700)
	}
	if err != nil {
		return nil, fmt.Errorf("creating a private socket directory: %w", err)
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()
	tmpSock := filepath.Join(tmpDir, "s")
	lis, err := net.ListenUnix("unix", &net.UnixAddr{Name: tmpSock, Net: "unix"})
	if err != nil {
		return nil, fmt.Errorf("listening on %s: %w", sockPath, err)
	}
	// lockedListener removes the socket at sockPath instead.
	lis.SetUnlinkOnClose(false)
	if err := os.Chmod(tmpSock, 0o600); err != nil {
		_ = lis.Close()
		return nil, fmt.Errorf("limiting socket %s to its owner: %w", sockPath, err)
	}
	if err := os.Rename(tmpSock, sockPath); err != nil {
		_ = lis.Close()
		return nil, fmt.Errorf("moving socket to %s: %w", sockPath, err)
	}
	return &lockedListener{Listener: lis, path: sockPath, lock: lock}, nil
}

// lockedListener removes its socket and releases the socket lock when it
// closes.
type lockedListener struct {
	net.Listener
	path string
	lock *os.File
	once sync.Once
	err  error
}

// Addr returns the socket path, not the path the listener was created at.
func (l *lockedListener) Addr() net.Addr {
	return &net.UnixAddr{Name: l.path, Net: "unix"}
}

func (l *lockedListener) Close() error {
	l.once.Do(func() {
		listenerErr := l.Listener.Close()
		err := os.Remove(l.path)
		if errors.Is(err, os.ErrNotExist) {
			err = nil
		}
		var lockErr error
		if l.lock != nil {
			lockErr = l.lock.Close()
		}
		l.err = errors.Join(listenerErr, err, lockErr)
	})
	return l.err
}

// internalError returns err as a gRPC status: the context's code for a
// canceled call, Unavailable for ErrClosed or ErrUnavailable, and Internal
// otherwise.
func internalError(err error) error {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return status.FromContextError(err).Err()
	}
	if errors.Is(err, ErrClosed) || errors.Is(err, ErrUnavailable) {
		return status.Errorf(codes.Unavailable, "%v", err)
	}
	return status.Errorf(codes.Internal, "%v", err)
}

// serve serves driver on lis until ctx ends, then drains the driver and
// stops.
func serve(ctx context.Context, lis net.Listener, driver *Driver, opts ...grpc.ServerOption) error {
	srv := grpc.NewServer(opts...)
	imageprovider.RegisterImageProviderPluginServer(srv, NewServer(driver))
	stopped := make(chan struct{})
	// drainCtx ends when Serve fails.
	drainCtx, stopDrain := context.WithCancel(context.WithoutCancel(ctx))
	defer stopDrain()
	go func() {
		defer close(stopped)
		select {
		case <-ctx.Done():
		case <-drainCtx.Done():
			return
		}
		slog.Info("Shutting down; draining holders", slog.String("provider", driver.Name()))
		driver.Drain(drainCtx)
		done := make(chan struct{})
		go func() {
			srv.GracefulStop()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(gracefulStopTimeout):
			srv.Stop()
			<-done
		}
	}()
	slog.Info("Image provider plugin listening",
		slog.String("provider", driver.Name()),
		slog.String("socket", lis.Addr().String()))
	if err := srv.Serve(lis); err != nil {
		stopDrain()
		srv.Stop()
		<-stopped
		return fmt.Errorf("serving: %w", err)
	}
	<-stopped
	return nil
}

// ProbeUnixSocket reports an error unless the plugin on listenSocket says it
// can serve images under mountRoot. A readiness probe can run it.
func ProbeUnixSocket(ctx context.Context, listenSocket, mountRoot string) error {
	sockPath, err := cleanUnixSocketPath(listenSocket)
	if err != nil {
		return err
	}
	c, err := client.NewGRPCClient(sockPath, mountRoot)
	if err != nil {
		return err
	}
	defer func() { _ = c.Close() }()
	ctx, cancel := context.WithTimeout(ctx, 2*DefaultProbeTimeout)
	defer cancel()
	info, err := c.Info(ctx)
	if err != nil {
		return err
	}
	if info.State == imageprovider.PluginState_PLUGIN_STATE_UNSPECIFIED && info.ProviderName == "" && info.InstanceID == "" {
		return fmt.Errorf("plugin on %s: %w", sockPath, client.ErrNoPlugin)
	}
	if info.State != imageprovider.PluginState_PLUGIN_STATE_SERVING || !slices.Contains(info.SupportedForms, imageprovider.ImageForm_IMAGE_FORM_ROOTFS) {
		return fmt.Errorf("plugin on %s cannot serve images under %s (state=%v)", sockPath, mountRoot, info.State)
	}
	return nil
}
