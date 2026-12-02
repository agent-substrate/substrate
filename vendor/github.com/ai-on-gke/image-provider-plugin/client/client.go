// Copyright 2026 Google LLC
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

// Package client is a client for an ImageProviderPlugin served on a Unix
// domain socket. It is independent of the provider behind the plugin.
package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	imageprovider "github.com/ai-on-gke/image-provider-plugin/api/imageprovider/v1alpha1"
	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/local"
	"google.golang.org/grpc/status"
)

// DefaultSocketPath is the Unix domain socket an image provider plugin
// listens on. It has a directory of its own, so a client can mount only that
// directory, read-only.
const DefaultSocketPath = "/run/ate/image-provider/plugin.sock"

// ErrorDomain is the google.rpc.ErrorInfo domain of the plugin's credential
// errors.
const ErrorDomain = "imageprovider.v1alpha1"

// ErrNotSupported reports that the plugin declined to serve an image. Callers
// should pull the image themselves.
var ErrNotSupported = errors.New("image not supported by the image provider plugin")

// ErrCredentialsRequired reports that the plugin holds no credentials for the
// auth key. The caller calls SetCredentials and retries.
var ErrCredentialsRequired = errors.New("the image provider plugin holds no credentials for the auth key")

// ErrCredentialsRejected reports that the registry rejected the credentials
// that the auth key names. The caller sets fresh credentials and retries, or
// pulls the image itself.
var ErrCredentialsRejected = errors.New("the registry rejected the credentials of the auth key")

// ErrNoPlugin reports that no plugin socket exists. Callers pull the image
// themselves, and do not count it as a request to a plugin.
var ErrNoPlugin = errors.New("no image provider plugin socket")

// ErrNoCredentials reports that SetCredentials found no credentials to send.
var ErrNoCredentials = errors.New("no registry credentials to set")

// Option configures a GRPCClient.
type Option func(*GRPCClient)

// WithKeychain makes SetCredentials resolve credentials with k for requests
// without AuthConfig. Without a keychain, such requests have no credentials.
func WithKeychain(k authn.Keychain) Option {
	return func(c *GRPCClient) { c.keychain = k }
}

// AuthConfig contains resolved registry credentials for one auth key.
type AuthConfig struct {
	Username      string `json:"username,omitempty"`
	Password      string `json:"password,omitempty"`
	Auth          string `json:"auth,omitempty"`
	ServerAddress string `json:"serveraddress,omitempty"`
	IdentityToken string `json:"identitytoken,omitempty"`
	RegistryToken string `json:"registrytoken,omitempty"`
}

// Empty reports whether a is nil or has no credentials. ServerAddress alone
// is not a credential.
func (a *AuthConfig) Empty() bool {
	return a == nil || (a.Username == "" && a.Password == "" && a.Auth == "" && a.IdentityToken == "" && a.RegistryToken == "")
}

// PrepareRequest holds the parameters for CanProvide and PrepareImage.
type PrepareRequest struct {
	// ImageRef is the OCI image reference.
	ImageRef string

	// HolderID names the holder PrepareImage adds. PrepareImage requires it,
	// and CanProvide ignores it.
	HolderID string

	// AuthKey names the credentials, set with SetCredentials, that the
	// plugin uses for the image. Empty means the image needs no
	// credentials. CanProvide ignores it.
	AuthKey string

	// Sequence orders PrepareImage against ReconcileImages. GRPCClient sets
	// it to Sequence() when it is zero. CanProvide ignores it.
	Sequence int64
}

// PrepareResult holds the prepared read-only root filesystem of an OCI
// image.
type PrepareResult struct {
	// ImageDigest is the resolved manifest digest ("sha256:<hex>").
	ImageDigest string

	// Config is the image configuration (entrypoint, cmd, env and so on).
	Config *v1.Config

	// Rootfs is the host directory of the image's read-only root
	// filesystem, with all layers applied. It is under the mount root.
	Rootfs string

	// ProviderName is the provider name the plugin reported.
	ProviderName string

	// AuthRefresh says whether the caller must keep calling SetCredentials
	// on the holder's auth key.
	AuthRefresh imageprovider.AuthRefresh
}

// SetCredentialsRequest holds the parameters for SetCredentials.
type SetCredentialsRequest struct {
	// AuthKey names the credentials. It must not be empty.
	AuthKey string

	// ImageRef is an image that AuthKey's holders use. When AuthConfig is
	// nil, GRPCClient resolves credentials for it with its keychain.
	ImageRef string

	// AuthConfig holds explicit credentials, for example from
	// imagePullSecrets.
	AuthConfig *AuthConfig

	// Generation orders the writes for AuthKey. GRPCClient sets it to
	// Sequence() when it is zero. A caller that retries an Unavailable
	// error with the same generation sets it itself. A retry with a new
	// generation also gives the plugin the credentials again.
	Generation int64
}

// SetCredentialsResult is what SetCredentials returns.
type SetCredentialsResult struct {
	// Generation is the generation the plugin holds after the call. It is
	// higher than the request's when a newer write landed first.
	Generation int64

	// AuthRefresh says whether the caller must keep calling SetCredentials
	// on the auth key.
	AuthRefresh imageprovider.AuthRefresh
}

// ReleaseRequest holds the parameters for ReleaseImage.
type ReleaseRequest struct {
	// HolderID is the HolderID passed to PrepareImage.
	HolderID string
}

// LostHolder is an active holder that the plugin lost for good.
type LostHolder struct {
	HolderID string

	// Message says why the plugin lost the holder.
	Message string
}

// ReconcileResult is what ReconcileImages returns.
type ReconcileResult struct {
	// LostHolders are the active holders the plugin lost for good. The
	// caller stops the workloads they belong to.
	LostHolders []LostHolder
}

// PluginInfo is the plugin's GetPluginInfo answer.
type PluginInfo struct {
	// ProviderName identifies the image provider.
	ProviderName string

	// State is the plugin's lifecycle state.
	State imageprovider.PluginState

	// InstanceID changes every time the plugin starts. The caller calls
	// ReconcileImages when it changes.
	InstanceID string

	// AuthKeysNeedingCredentials are the auth keys under the client's mount
	// root whose holders need credentials now. The caller calls
	// SetCredentials on each.
	AuthKeysNeedingCredentials []string
}

// AuthKey returns the default auth key of imageRef: its repository, for
// example "us-docker.pkg.dev/project/repo/image".
func AuthKey(imageRef string) (string, error) {
	ref, err := name.ParseReference(imageRef)
	if err != nil {
		return "", fmt.Errorf("parsing image reference %q: %w", imageRef, err)
	}
	return ref.Context().Name(), nil
}

// Client talks to an image provider plugin.
type Client interface {
	Name() string
	CanProvide(ctx context.Context, req *PrepareRequest) (bool, error)
	Info(ctx context.Context) (*PluginInfo, error)
	PrepareImage(ctx context.Context, req *PrepareRequest) (*PrepareResult, error)
	ReleaseImage(ctx context.Context, req *ReleaseRequest) error
	ReconcileImages(ctx context.Context, holderIDs []string, snapshotSequence int64) (*ReconcileResult, error)
	SetCredentials(ctx context.Context, req *SetCredentialsRequest) (*SetCredentialsResult, error)
	// Sequence returns a value higher than any it returned before, for
	// PrepareRequest.Sequence, ReconcileImages' snapshotSequence and
	// SetCredentialsRequest.Generation.
	Sequence() int64
	Close() error
}

// GRPCClient implements Client over a Unix domain socket. It always asks for
// IMAGE_FORM_ROOTFS, and sends its mount root in every request.
type GRPCClient struct {
	mu           sync.RWMutex
	socketPath   string
	mountRoot    string
	conn         *grpc.ClientConn
	client       imageprovider.ImageProviderPluginClient
	providerName string
	keychain     authn.Keychain

	seqMu   sync.Mutex
	lastSeq int64
}

var _ Client = (*GRPCClient)(nil)

// NewGRPCClient creates a client for the plugin at socketPath, an absolute
// path with an optional unix:// prefix. mountRoot is the host directory the
// plugin mounts this client's images under. It must be a clean absolute path
// that no other client uses. The client does not connect until the first
// call.
func NewGRPCClient(socketPath, mountRoot string, opts ...Option) (*GRPCClient, error) {
	if !filepath.IsAbs(strings.TrimPrefix(socketPath, "unix://")) {
		return nil, fmt.Errorf("image provider socket path %q must be absolute", socketPath)
	}
	if !filepath.IsAbs(mountRoot) || filepath.Clean(mountRoot) != mountRoot {
		return nil, fmt.Errorf("mount root %q must be a clean absolute path", mountRoot)
	}
	target := "unix://" + strings.TrimPrefix(socketPath, "unix://")
	conn, err := grpc.NewClient(
		target,
		grpc.WithTransportCredentials(local.NewCredentials()),
	)
	if err != nil {
		return nil, fmt.Errorf("creating client for image provider socket %s: %w", socketPath, err)
	}
	c := &GRPCClient{
		socketPath:   socketPath,
		mountRoot:    mountRoot,
		conn:         conn,
		client:       imageprovider.NewImageProviderPluginClient(conn),
		providerName: "unknown",
	}
	for _, opt := range opts {
		opt(c)
	}
	return c, nil
}

// Name returns the provider name the plugin last reported, or "unknown" before
// the plugin first answers.
func (c *GRPCClient) Name() string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.providerName
}

func (c *GRPCClient) setName(name string) {
	if name == "" {
		return
	}
	c.mu.Lock()
	c.providerName = name
	c.mu.Unlock()
}

// Sequence returns the wall-clock time in nanoseconds, or one more than the
// last value it returned if the clock did not move forward.
func (c *GRPCClient) Sequence() int64 {
	now := time.Now().UnixNano()
	c.seqMu.Lock()
	defer c.seqMu.Unlock()
	if now <= c.lastSeq {
		now = c.lastSeq + 1
	}
	c.lastSeq = now
	return now
}

// registryAuth converts a to its wire form.
func registryAuth(a *AuthConfig) *imageprovider.RegistryAuth {
	return &imageprovider.RegistryAuth{
		Username:      a.Username,
		Password:      a.Password,
		Auth:          a.Auth,
		ServerAddress: a.ServerAddress,
		IdentityToken: a.IdentityToken,
		RegistryToken: a.RegistryToken,
	}
}

// keychainAuth returns the credentials for imageRef from the client's
// keychain. It returns nil for anonymous access or without a keychain.
func (c *GRPCClient) keychainAuth(imageRef string) (*AuthConfig, error) {
	k := c.keychain
	if k == nil {
		return nil, nil
	}
	ref, err := name.ParseReference(imageRef)
	if err != nil {
		return nil, fmt.Errorf("parsing image reference %q: %w", imageRef, err)
	}
	auth, err := k.Resolve(ref.Context())
	if err != nil {
		return nil, fmt.Errorf("resolving credentials for %s: %w", ref.Context(), err)
	}
	cfg, err := auth.Authorization()
	if err != nil {
		return nil, fmt.Errorf("reading credentials for %s: %w", ref.Context(), err)
	}
	out := &AuthConfig{
		Username:      cfg.Username,
		Password:      cfg.Password,
		Auth:          cfg.Auth,
		ServerAddress: ref.Context().RegistryStr(),
		IdentityToken: cfg.IdentityToken,
		RegistryToken: cfg.RegistryToken,
	}
	if out.Empty() {
		return nil, nil
	}
	return out, nil
}

// CanProvide reports whether the plugin serves the image. It returns
// ErrNoPlugin when the plugin socket does not exist, so callers notice when a
// plugin is installed or removed. A draining plugin returns false.
func (c *GRPCClient) CanProvide(ctx context.Context, req *PrepareRequest) (bool, error) {
	if req == nil {
		return false, errors.New("prepare request cannot be nil")
	}
	if !IsSocketAvailable(c.socketPath) {
		return false, ErrNoPlugin
	}
	res, err := c.client.CanProvide(ctx, &imageprovider.CanProvideRequest{
		ImageRef:  req.ImageRef,
		Form:      imageprovider.ImageForm_IMAGE_FORM_ROOTFS,
		MountRoot: c.mountRoot,
	})
	if err != nil {
		return false, fmt.Errorf("calling CanProvide on image provider: %w", err)
	}
	return res.GetCanProvide(), nil
}

// Info returns the plugin's GetPluginInfo answer, the plugin's heartbeat. It
// returns a zero PluginInfo, with PLUGIN_STATE_UNSPECIFIED, when the plugin
// socket does not exist. AuthKeysNeedingCredentials lists only the auth keys
// under the client's mount root.
func (c *GRPCClient) Info(ctx context.Context) (*PluginInfo, error) {
	if !IsSocketAvailable(c.socketPath) {
		return &PluginInfo{}, nil
	}
	res, err := c.client.GetPluginInfo(ctx, &imageprovider.GetPluginInfoRequest{})
	if err != nil {
		return nil, fmt.Errorf("calling GetPluginInfo on image provider: %w", err)
	}
	c.setName(res.GetProviderName())
	info := &PluginInfo{
		ProviderName: res.GetProviderName(),
		State:        res.GetState(),
		InstanceID:   res.GetInstanceId(),
	}
	for _, k := range res.GetAuthKeysNeedingCredentials() {
		if k.GetMountRoot() == c.mountRoot && k.GetAuthKey() != "" {
			info.AuthKeysNeedingCredentials = append(info.AuthKeysNeedingCredentials, k.GetAuthKey())
		}
	}
	return info, nil
}

// PrepareImage prepares the image, adds the holder req.HolderID, and returns
// its root filesystem. It sends no credentials: the caller sets them for
// req.AuthKey with SetCredentials first. It returns an error wrapping
// ErrCredentialsRequired or ErrCredentialsRejected when the plugin reports
// that reason, and ErrNotSupported when the plugin declines the image for
// another reason. When the plugin's answer is unusable, for example a rootfs
// outside the mount root, PrepareImage releases the holder itself. After any
// other error, including the ones above, the plugin may have added the
// holder, so the caller calls ReleaseImage.
func (c *GRPCClient) PrepareImage(ctx context.Context, req *PrepareRequest) (*PrepareResult, error) {
	if req == nil {
		return nil, errors.New("prepare request cannot be nil")
	}
	if req.HolderID == "" {
		return nil, errors.New("prepare request needs a HolderID")
	}
	seq := req.Sequence
	if seq == 0 {
		seq = c.Sequence()
	}
	res, err := c.client.PrepareImage(ctx, &imageprovider.PrepareImageRequest{
		ImageRef:  req.ImageRef,
		Form:      imageprovider.ImageForm_IMAGE_FORM_ROOTFS,
		HolderId:  req.HolderID,
		MountRoot: c.mountRoot,
		AuthKey:   req.AuthKey,
		Sequence:  seq,
	})
	if err != nil {
		return nil, prepareError(err)
	}
	c.setName(res.GetProviderName())

	out, err := c.prepareResult(req.ImageRef, res)
	if err != nil {
		// The plugin added the holder, but the caller cannot use the image.
		if relErr := c.ReleaseImage(context.WithoutCancel(ctx), &ReleaseRequest{HolderID: req.HolderID}); relErr != nil {
			err = errors.Join(err, relErr)
		}
		return nil, err
	}
	return out, nil
}

// prepareError maps a PrepareImage error to the client's sentinels.
func prepareError(err error) error {
	st, ok := status.FromError(err)
	if !ok {
		return fmt.Errorf("calling PrepareImage on image provider: %w", err)
	}
	switch st.Code() {
	case codes.FailedPrecondition:
		switch errorReason(st) {
		case imageprovider.ErrorReason_ERROR_REASON_CREDENTIALS_REQUIRED:
			return fmt.Errorf("%w: %s", ErrCredentialsRequired, st.Message())
		case imageprovider.ErrorReason_ERROR_REASON_CREDENTIALS_REJECTED:
			return fmt.Errorf("%w: %s", ErrCredentialsRejected, st.Message())
		}
		return fmt.Errorf("%w: %s", ErrNotSupported, st.Message())
	case codes.Unimplemented:
		return fmt.Errorf("%w: %s", ErrNotSupported, st.Message())
	}
	return fmt.Errorf("calling PrepareImage on image provider: %w", err)
}

// errorReason returns the ErrorReason in st's google.rpc.ErrorInfo, or
// ERROR_REASON_UNSPECIFIED.
func errorReason(st *status.Status) imageprovider.ErrorReason {
	for _, d := range st.Details() {
		info, ok := d.(*errdetails.ErrorInfo)
		if !ok || info.GetDomain() != ErrorDomain {
			continue
		}
		if v, ok := imageprovider.ErrorReason_value[info.GetReason()]; ok {
			return imageprovider.ErrorReason(v)
		}
	}
	return imageprovider.ErrorReason_ERROR_REASON_UNSPECIFIED
}

// prepareResult checks res and converts it.
func (c *GRPCClient) prepareResult(imageRef string, res *imageprovider.PrepareImageResponse) (*PrepareResult, error) {
	var cfg *v1.Config
	if len(res.GetConfigJson()) > 0 {
		cfg = &v1.Config{}
		if err := json.Unmarshal(res.GetConfigJson(), cfg); err != nil {
			return nil, fmt.Errorf("decoding image config for %s: %w", imageRef, err)
		}
	}
	rootfs := res.GetRootfs()
	if rootfs == nil {
		return nil, fmt.Errorf("image provider returned %T for %s, want a rootfs", res.GetImage(), imageRef)
	}
	dir := filepath.Clean(rootfs.GetDir())
	if !isUnder(c.mountRoot, dir) {
		return nil, fmt.Errorf("image provider returned rootfs %q for %s, want a directory under %s", rootfs.GetDir(), imageRef, c.mountRoot)
	}
	return &PrepareResult{
		ImageDigest:  res.GetImageDigest(),
		Config:       cfg,
		Rootfs:       dir,
		ProviderName: c.Name(),
		AuthRefresh:  res.GetAuthRefresh(),
	}, nil
}

// ReleaseImage removes the holder req.HolderID.
func (c *GRPCClient) ReleaseImage(ctx context.Context, req *ReleaseRequest) error {
	if req == nil {
		return errors.New("release request cannot be nil")
	}
	if _, err := c.client.ReleaseImage(ctx, &imageprovider.ReleaseImageRequest{
		HolderId:  req.HolderID,
		MountRoot: c.mountRoot,
	}); err != nil {
		return fmt.Errorf("calling ReleaseImage on image provider: %w", err)
	}
	return nil
}

// ReconcileImages replaces the plugin's holders under the mount root with
// holderIDs. snapshotSequence is a Sequence() value the caller took before it
// listed holderIDs, so the plugin keeps the holders that PrepareImage calls
// started after it added. If the plugin cannot tell yet whether a holder
// survived, it fails with codes.Unavailable, and the caller retries.
func (c *GRPCClient) ReconcileImages(ctx context.Context, holderIDs []string, snapshotSequence int64) (*ReconcileResult, error) {
	if snapshotSequence <= 0 {
		return nil, fmt.Errorf("snapshot sequence %d must be positive", snapshotSequence)
	}
	req := &imageprovider.ReconcileImagesRequest{
		ActiveHolders:    make([]*imageprovider.ActiveHolder, 0, len(holderIDs)),
		MountRoot:        c.mountRoot,
		SnapshotSequence: snapshotSequence,
	}
	for _, id := range holderIDs {
		req.ActiveHolders = append(req.ActiveHolders, &imageprovider.ActiveHolder{HolderId: id})
	}
	res, err := c.client.ReconcileImages(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("calling ReconcileImages on image provider: %w", err)
	}
	out := &ReconcileResult{}
	for _, h := range res.GetLostHolders() {
		out.LostHolders = append(out.LostHolders, LostHolder{HolderID: h.GetHolderId(), Message: h.GetMessage()})
	}
	return out, nil
}

// SetCredentials creates or replaces the credentials that req.AuthKey names
// under the mount root. It sends req.AuthConfig, or credentials for
// req.ImageRef from the client's keychain, and fails if the keychain fails.
// It returns ErrNoCredentials without calling the plugin when that gives no
// credentials, for example for a public repository. It returns an error
// wrapping ErrNotSupported when the plugin does not implement SetCredentials
// or does not serve the mount root.
func (c *GRPCClient) SetCredentials(ctx context.Context, req *SetCredentialsRequest) (*SetCredentialsResult, error) {
	if req == nil {
		return nil, errors.New("set credentials request cannot be nil")
	}
	if req.AuthKey == "" {
		return nil, errors.New("set credentials request needs an AuthKey")
	}
	auth := req.AuthConfig
	if auth == nil {
		var err error
		if auth, err = c.keychainAuth(req.ImageRef); err != nil {
			return nil, err
		}
	}
	if auth.Empty() {
		return nil, ErrNoCredentials
	}
	gen := req.Generation
	if gen == 0 {
		gen = c.Sequence()
	}
	res, err := c.client.SetCredentials(ctx, &imageprovider.SetCredentialsRequest{
		MountRoot:  c.mountRoot,
		AuthKey:    req.AuthKey,
		Auth:       registryAuth(auth),
		Generation: gen,
	})
	if err != nil {
		switch status.Code(err) {
		case codes.Unimplemented, codes.FailedPrecondition:
			return nil, fmt.Errorf("%w: %s", ErrNotSupported, status.Convert(err).Message())
		}
		return nil, fmt.Errorf("calling SetCredentials on image provider: %w", err)
	}
	return &SetCredentialsResult{Generation: res.GetGeneration(), AuthRefresh: res.GetAuthRefresh()}, nil
}

// Close closes the gRPC connection.
func (c *GRPCClient) Close() error {
	return c.conn.Close()
}

// isUnder reports whether the clean path dir is strictly under root.
func isUnder(root, dir string) bool {
	if !filepath.IsAbs(dir) {
		return false
	}
	rel, err := filepath.Rel(root, dir)
	return err == nil && rel != "." && rel != ".." && !strings.HasPrefix(rel, "../")
}

// IsSocketAvailable reports whether socketPath, with an optional unix://
// prefix, is a Unix socket.
func IsSocketAvailable(socketPath string) bool {
	if socketPath == "" {
		return false
	}
	info, err := os.Stat(strings.TrimPrefix(socketPath, "unix://"))
	if err != nil {
		return false
	}
	return info.Mode()&os.ModeSocket != 0
}
