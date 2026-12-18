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

// Package client is a client for an ImageProviderPlugin served on a Unix
// domain socket. It is independent of the provider behind the plugin.
package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	imageprovider "go.ate.dev/substrate/api/imageprovider/v1preview"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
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
const ErrorDomain = "substrate.imageprovider.v1preview"

// rollbackReleaseTimeout bounds the rollback ReleaseImage call when
// PrepareImage rejects an unusable response.
const rollbackReleaseTimeout = 10 * time.Second

// defaultConnectParams caps reconnect backoff on the node-local Unix socket
// to a couple of seconds instead of gRPC's 120s default, while preserving
// gRPC's 20s MinConnectTimeout for dial and handshake.
var defaultConnectParams = grpc.ConnectParams{
	Backoff: backoff.Config{
		BaseDelay:  250 * time.Millisecond,
		Multiplier: 1.6,
		Jitter:     0.2,
		MaxDelay:   2 * time.Second,
	},
	MinConnectTimeout: 20 * time.Second,
}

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

// ErrHolderConflict reports that HolderID already exists on the plugin for
// another image, form or auth key. Do not call ReleaseImage on this error,
// because that would release the existing holder.
var ErrHolderConflict = errors.New("holder ID already exists for another image, form or auth key")

// ErrNoPlugin reports that no plugin socket exists on disk (fs.ErrNotExist).
// A stale socket that refuses connections or a permission error is returned
// as an error rather than ErrNoPlugin. Callers pull the image themselves,
// and do not count it as a request to a plugin.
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

// WithDialOptions appends gRPC dial options passed to grpc.NewClient after the
// client's defaults (local credentials and reconnect backoff parameters).
// Callers can use this to attach interceptors, keepalive parameters, or custom
// connect parameters.
func WithDialOptions(opts ...grpc.DialOption) Option {
	return func(c *GRPCClient) {
		for _, opt := range opts {
			if opt != nil {
				c.dialOpts = append(c.dialOpts, opt)
			}
		}
	}
}

// AuthConfig contains resolved registry credentials for one auth key.
// Formatting, slog logging and json.Marshal redact secret fields;
// json.Unmarshal reads them as usual.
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

func redactSecret(s string) string {
	if s == "" {
		return ""
	}
	return "[REDACTED]"
}

// String redacts secret fields so formatting never logs raw credentials.
func (a AuthConfig) String() string {
	return fmt.Sprintf("{Username:%q Password:%q Auth:%q ServerAddress:%q IdentityToken:%q RegistryToken:%q}",
		a.Username, redactSecret(a.Password), redactSecret(a.Auth), a.ServerAddress, redactSecret(a.IdentityToken), redactSecret(a.RegistryToken))
}

// GoString redacts secret fields in %#v formatting.
func (a AuthConfig) GoString() string {
	return "client.AuthConfig" + a.String()
}

// LogValue redacts secret fields when logged with log/slog.
func (a *AuthConfig) LogValue() slog.Value {
	if a == nil {
		return slog.StringValue("<nil>")
	}
	return slog.GroupValue(
		slog.String("username", a.Username),
		slog.String("password", redactSecret(a.Password)),
		slog.String("auth", redactSecret(a.Auth)),
		slog.String("serveraddress", a.ServerAddress),
		slog.String("identitytoken", redactSecret(a.IdentityToken)),
		slog.String("registrytoken", redactSecret(a.RegistryToken)),
	)
}

// MarshalJSON redacts secret fields so JSON encoding never emits raw credentials.
func (a AuthConfig) MarshalJSON() ([]byte, error) {
	type redacted AuthConfig
	r := redacted(a)
	r.Password = redactSecret(r.Password)
	r.Auth = redactSecret(r.Auth)
	r.IdentityToken = redactSecret(r.IdentityToken)
	r.RegistryToken = redactSecret(r.RegistryToken)
	return json.Marshal(r)
}

func normalizeAuthRefresh(v imageprovider.AuthRefresh) imageprovider.AuthRefresh {
	if v == imageprovider.AuthRefresh_AUTH_REFRESH_UNSPECIFIED {
		return imageprovider.AuthRefresh_AUTH_REFRESH_REQUIRED
	}
	return v
}

// CanProvideRequest holds the parameters for CanProvide.
type CanProvideRequest struct {
	// ImageRef is the OCI image reference. An empty ImageRef probes whether
	// the plugin is healthy and serves Form under the client's mount root,
	// for example in a readiness check.
	ImageRef string

	// Form is the requested image form. It must not be IMAGE_FORM_UNSPECIFIED.
	Form imageprovider.ImageForm
}

// PrepareRequest holds the parameters for PrepareImage.
type PrepareRequest struct {
	// ImageRef is the OCI image reference. It must not be empty.
	ImageRef string

	// Form is the requested image form. It must not be IMAGE_FORM_UNSPECIFIED.
	Form imageprovider.ImageForm

	// HolderID names the holder PrepareImage adds. It must not be empty.
	HolderID string

	// AuthKey names the credentials, set with SetCredentials, that the
	// plugin uses for the image. Empty means the image needs no credentials;
	// pass an empty AuthKey when SetCredentials returns ErrNoCredentials.
	AuthKey string

	// Sequence orders PrepareImage against ReconcileImages. GRPCClient sets
	// it to Sequence() when it is zero.
	Sequence int64
}

// Rootfs holds the prepared read-only root filesystem of an OCI image.
type Rootfs struct {
	// Dir is the host directory of the image's read-only root filesystem,
	// with all layers applied. It is under the mount root.
	Dir string
}

// PrepareResult holds the prepared image returned by PrepareImage.
type PrepareResult struct {
	// Form is the image form that PrepareImage prepared.
	Form imageprovider.ImageForm

	// ImageDigest is the resolved manifest digest ("sha256:<hex>").
	ImageDigest string

	// Config is the image configuration (entrypoint, cmd, env and so on).
	Config *v1.Config

	// Rootfs is set when Form is IMAGE_FORM_ROOTFS.
	Rootfs *Rootfs

	// ProviderName is the provider name the plugin reported in this response.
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
	// nil, ImageRef must not be empty and GRPCClient resolves credentials
	// for it with its keychain.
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
	CanProvide(ctx context.Context, req *CanProvideRequest) (bool, error)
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

// GRPCClient implements Client over a Unix domain socket, sending its mount
// root in every request. It sets no per-RPC deadlines of its own (beyond the
// internal rollback ReleaseImage timeout) and enables no HTTP/2 keepalive by
// default, so callers should pass contexts with deadlines and can pass custom
// keepalive or interceptors via WithDialOptions.
type GRPCClient struct {
	mu             sync.RWMutex
	socketPath     string
	mountRoot      string
	conn           *grpc.ClientConn
	client         imageprovider.ImageProviderPluginClient
	providerName   string
	lastSocketInfo os.FileInfo
	socketGen      uint64
	keychain       authn.Keychain
	dialOpts       []grpc.DialOption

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
	if !filepath.IsAbs(mountRoot) || filepath.Clean(mountRoot) != mountRoot || mountRoot == "/" {
		return nil, fmt.Errorf("mount root %q must be a clean absolute path below /", mountRoot)
	}
	c := &GRPCClient{
		socketPath:   socketPath,
		mountRoot:    mountRoot,
		providerName: "unknown",
	}
	for _, opt := range opts {
		if opt != nil {
			opt(c)
		}
	}
	dialOpts := make([]grpc.DialOption, 0, 2+len(c.dialOpts))
	dialOpts = append(dialOpts,
		grpc.WithTransportCredentials(local.NewCredentials()),
		grpc.WithConnectParams(defaultConnectParams),
	)
	dialOpts = append(dialOpts, c.dialOpts...)
	c.dialOpts = nil

	target := "unix://" + strings.TrimPrefix(socketPath, "unix://")
	conn, err := grpc.NewClient(target, dialOpts...)
	if err != nil {
		return nil, fmt.Errorf("creating client for image provider socket %s: %w", socketPath, err)
	}
	c.conn = conn
	c.client = imageprovider.NewImageProviderPluginClient(conn)
	return c, nil
}

// Name returns the provider name the plugin last reported, or "unknown" before
// the plugin first answers or after the socket disappears, is replaced, or
// fails stat.
func (c *GRPCClient) Name() string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.providerName
}

// setName records name unless the socket generation changed while the RPC was
// in flight.
func (c *GRPCClient) setName(gen uint64, name string) {
	if name == "" {
		return
	}
	c.mu.Lock()
	if c.socketGen == gen {
		c.providerName = name
	}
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
func (c *GRPCClient) keychainAuth(ctx context.Context, imageRef string) (*AuthConfig, error) {
	k := c.keychain
	if k == nil {
		return nil, nil
	}
	ref, err := name.ParseReference(imageRef)
	if err != nil {
		return nil, fmt.Errorf("parsing image reference %q: %w", imageRef, err)
	}
	auth, err := authn.Resolve(ctx, k, ref.Context())
	if err != nil {
		return nil, fmt.Errorf("resolving credentials for %s: %w", ref.Context(), err)
	}
	if auth == nil {
		return nil, nil
	}
	cfg, err := authn.Authorization(ctx, auth)
	if err != nil {
		return nil, fmt.Errorf("reading credentials for %s: %w", ref.Context(), err)
	}
	if cfg == nil {
		return nil, nil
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

// sameSocketFile reports whether a and b refer to the same unchanged socket
// file. Checking ModTime alongside os.SameFile guards against inode reuse
// across a remove-and-recreate between polls.
func sameSocketFile(a, b os.FileInfo) bool {
	return a != nil && b != nil && os.SameFile(a, b) && a.ModTime().Equal(b.ModTime())
}

// checkSocket stats the plugin socket under c.mu so concurrent calls cannot
// reorder state transitions. It clears cached state when the socket disappears,
// fails stat, or is replaced, returns the current socket generation, and
// resets gRPC reconnect backoff when a new socket file appears.
func (c *GRPCClient) checkSocket() (bool, uint64, error) {
	c.mu.Lock()
	info, err := statUnixSocket(c.socketPath)
	if err != nil || info == nil {
		if c.lastSocketInfo != nil || c.providerName != "unknown" {
			c.lastSocketInfo = nil
			c.providerName = "unknown"
			c.socketGen++
		}
		gen := c.socketGen
		c.mu.Unlock()
		return false, gen, err
	}
	changed := !sameSocketFile(c.lastSocketInfo, info)
	if changed {
		c.lastSocketInfo = info
		c.providerName = "unknown"
		c.socketGen++
	}
	gen := c.socketGen
	c.mu.Unlock()
	if changed {
		c.conn.ResetConnectBackoff()
	}
	return true, gen, nil
}

// supportedPrepareForm reports whether this client knows how to decode
// PrepareImage responses for form.
func supportedPrepareForm(form imageprovider.ImageForm) bool {
	return form == imageprovider.ImageForm_IMAGE_FORM_ROOTFS
}

// CanProvide reports whether the plugin serves the image in req.Form. An empty
// req.ImageRef probes whether the plugin is healthy and serves req.Form under
// the client's mount root (for example, in a readiness check). It returns
// ErrNoPlugin when the plugin socket does not exist (fs.ErrNotExist), so
// callers notice when a plugin is installed or removed; stat errors (such as
// permission denied) and stale sockets refusing connections are returned as
// errors. A draining plugin returns false.
func (c *GRPCClient) CanProvide(ctx context.Context, req *CanProvideRequest) (bool, error) {
	if req == nil {
		return false, status.Error(codes.InvalidArgument, "can provide request cannot be nil")
	}
	if req.Form == imageprovider.ImageForm_IMAGE_FORM_UNSPECIFIED {
		return false, status.Error(codes.InvalidArgument, "can provide request needs a Form")
	}
	ok, _, err := c.checkSocket()
	if err != nil {
		return false, err
	}
	if !ok {
		return false, ErrNoPlugin
	}
	res, err := c.client.CanProvide(ctx, &imageprovider.CanProvideRequest{
		ImageRef:  req.ImageRef,
		Form:      req.Form,
		MountRoot: c.mountRoot,
	})
	if err != nil {
		return false, fmt.Errorf("calling CanProvide on image provider: %w", err)
	}
	return res.GetCanProvide(), nil
}

// Info returns the plugin's GetPluginInfo answer, the plugin's heartbeat. It
// returns a zero PluginInfo, with PLUGIN_STATE_UNSPECIFIED, when the plugin
// socket does not exist (fs.ErrNotExist); stat errors (such as permission
// denied) and stale sockets refusing connections are returned as errors.
// AuthKeysNeedingCredentials lists the deduplicated auth keys under the
// client's mount root.
func (c *GRPCClient) Info(ctx context.Context) (*PluginInfo, error) {
	ok, gen, err := c.checkSocket()
	if err != nil {
		return nil, err
	}
	if !ok {
		return &PluginInfo{}, nil
	}
	res, err := c.client.GetPluginInfo(ctx, &imageprovider.GetPluginInfoRequest{})
	if err != nil {
		return nil, fmt.Errorf("calling GetPluginInfo on image provider: %w", err)
	}
	c.setName(gen, res.GetProviderName())
	info := &PluginInfo{
		ProviderName: res.GetProviderName(),
		State:        res.GetState(),
		InstanceID:   res.GetInstanceId(),
	}
	seen := make(map[string]struct{})
	for _, k := range res.GetAuthKeysNeedingCredentials() {
		if k.GetMountRoot() != c.mountRoot || k.GetAuthKey() == "" {
			continue
		}
		if _, dup := seen[k.GetAuthKey()]; dup {
			continue
		}
		seen[k.GetAuthKey()] = struct{}{}
		info.AuthKeysNeedingCredentials = append(info.AuthKeysNeedingCredentials, k.GetAuthKey())
	}
	return info, nil
}

// PrepareImage prepares the image in req.Form, adds the holder req.HolderID,
// and returns the prepared image. It sends no credentials: the caller sets
// them for req.AuthKey with SetCredentials first. It returns an error wrapping
// ErrCredentialsRequired or ErrCredentialsRejected when the plugin reports
// that reason, ErrHolderConflict when HolderID already exists for another
// image, form or auth key, and ErrNotSupported when the plugin declines the
// image for another reason. Local request validation failures return
// codes.InvalidArgument. When the plugin's answer is unusable, for example a
// rootfs outside the mount root or a mismatched form, PrepareImage releases
// the holder itself. Do not call ReleaseImage after ErrHolderConflict
// (codes.AlreadyExists) or codes.InvalidArgument: the holder may belong to
// another live workload. After any other error, including
// ErrCredentialsRequired, ErrCredentialsRejected and ErrNotSupported, the
// plugin may have added the holder, so the caller calls ReleaseImage.
func (c *GRPCClient) PrepareImage(ctx context.Context, req *PrepareRequest) (*PrepareResult, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "prepare request cannot be nil")
	}
	if req.ImageRef == "" {
		return nil, status.Error(codes.InvalidArgument, "prepare request needs an ImageRef")
	}
	if req.Form == imageprovider.ImageForm_IMAGE_FORM_UNSPECIFIED {
		return nil, status.Error(codes.InvalidArgument, "prepare request needs a Form")
	}
	if !supportedPrepareForm(req.Form) {
		return nil, status.Errorf(codes.InvalidArgument, "unsupported image form %v", req.Form)
	}
	if req.HolderID == "" {
		return nil, status.Error(codes.InvalidArgument, "prepare request needs a HolderID")
	}
	seq := req.Sequence
	if seq < 0 {
		return nil, status.Errorf(codes.InvalidArgument, "prepare sequence %d must not be negative", seq)
	}
	if seq == 0 {
		seq = c.Sequence()
	}
	_, gen, _ := c.checkSocket()
	res, err := c.client.PrepareImage(ctx, &imageprovider.PrepareImageRequest{
		ImageRef:  req.ImageRef,
		Form:      req.Form,
		HolderId:  req.HolderID,
		MountRoot: c.mountRoot,
		AuthKey:   req.AuthKey,
		Sequence:  seq,
	})
	if err != nil {
		return nil, prepareError(err)
	}

	out, err := c.prepareResult(req.ImageRef, req.Form, res)
	if err != nil {
		// The plugin added the holder, but the caller cannot use the image.
		relCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), rollbackReleaseTimeout)
		relErr := c.ReleaseImage(relCtx, &ReleaseRequest{HolderID: req.HolderID})
		cancel()
		if relErr != nil {
			err = errors.Join(err, relErr)
		}
		return nil, err
	}
	c.setName(gen, res.GetProviderName())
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
	case codes.AlreadyExists:
		return fmt.Errorf("%w: %w", ErrHolderConflict, err)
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

// prepareResult checks res against the requested form and converts it.
func (c *GRPCClient) prepareResult(imageRef string, form imageprovider.ImageForm, res *imageprovider.PrepareImageResponse) (*PrepareResult, error) {
	var cfg *v1.Config
	if len(res.GetConfigJson()) > 0 {
		cfg = &v1.Config{}
		if err := json.Unmarshal(res.GetConfigJson(), cfg); err != nil {
			return nil, fmt.Errorf("decoding image config for %s: %w", imageRef, err)
		}
	}
	out := &PrepareResult{
		Form:         form,
		ImageDigest:  res.GetImageDigest(),
		Config:       cfg,
		ProviderName: res.GetProviderName(),
		AuthRefresh:  normalizeAuthRefresh(res.GetAuthRefresh()),
	}
	switch form {
	case imageprovider.ImageForm_IMAGE_FORM_ROOTFS:
		rootfs := res.GetRootfs()
		if rootfs == nil {
			return nil, fmt.Errorf("image provider returned %T for %s, want a rootfs", res.GetImage(), imageRef)
		}
		dir := filepath.Clean(rootfs.GetDir())
		if !isUnder(c.mountRoot, dir) {
			return nil, fmt.Errorf("image provider returned rootfs %q for %s, want a directory under %s", rootfs.GetDir(), imageRef, c.mountRoot)
		}
		out.Rootfs = &Rootfs{Dir: dir}
	default:
		return nil, fmt.Errorf("unsupported image form %v", form)
	}
	return out, nil
}

// ReleaseImage removes the holder req.HolderID.
func (c *GRPCClient) ReleaseImage(ctx context.Context, req *ReleaseRequest) error {
	if req == nil {
		return status.Error(codes.InvalidArgument, "release request cannot be nil")
	}
	if req.HolderID == "" {
		return status.Error(codes.InvalidArgument, "release request needs a HolderID")
	}
	_, _, _ = c.checkSocket()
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
		return nil, status.Errorf(codes.InvalidArgument, "snapshot sequence %d must be positive", snapshotSequence)
	}
	req := &imageprovider.ReconcileImagesRequest{
		ActiveHolders:    make([]*imageprovider.ActiveHolder, 0, len(holderIDs)),
		MountRoot:        c.mountRoot,
		SnapshotSequence: snapshotSequence,
	}
	for _, id := range holderIDs {
		if id == "" {
			return nil, status.Error(codes.InvalidArgument, "reconcile holder ID cannot be empty")
		}
		req.ActiveHolders = append(req.ActiveHolders, &imageprovider.ActiveHolder{HolderId: id})
	}
	_, _, _ = c.checkSocket()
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
// credentials, for example for a public repository; in that case pass an
// empty AuthKey to PrepareImage so the plugin reads the image anonymously. It
// returns an error wrapping ErrNotSupported when the plugin does not implement
// SetCredentials or does not serve the mount root.
func (c *GRPCClient) SetCredentials(ctx context.Context, req *SetCredentialsRequest) (*SetCredentialsResult, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "set credentials request cannot be nil")
	}
	if req.AuthKey == "" {
		return nil, status.Error(codes.InvalidArgument, "set credentials request needs an AuthKey")
	}
	gen := req.Generation
	if gen < 0 {
		return nil, status.Errorf(codes.InvalidArgument, "credential generation %d must not be negative", gen)
	}
	auth := req.AuthConfig
	if auth == nil {
		if req.ImageRef == "" {
			return nil, status.Error(codes.InvalidArgument, "set credentials request needs AuthConfig or ImageRef")
		}
		var err error
		if auth, err = c.keychainAuth(ctx, req.ImageRef); err != nil {
			return nil, err
		}
	}
	if auth.Empty() {
		return nil, ErrNoCredentials
	}
	if gen == 0 {
		gen = c.Sequence()
	}
	_, _, _ = c.checkSocket()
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
	return &SetCredentialsResult{Generation: res.GetGeneration(), AuthRefresh: normalizeAuthRefresh(res.GetAuthRefresh())}, nil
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

// statUnixSocket stats socketPath, with an optional unix:// prefix. It returns
// (nil, nil) when socketPath is empty or does not exist, (info, nil) when it
// is a Unix domain socket, and a non-nil error on other stat failures or when
// the path exists but is not a socket.
func statUnixSocket(socketPath string) (os.FileInfo, error) {
	path := strings.TrimPrefix(socketPath, "unix://")
	if path == "" {
		return nil, nil
	}
	info, err := os.Stat(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("stat image provider socket %s: %w", path, err)
	}
	if info.Mode()&os.ModeSocket == 0 {
		return nil, fmt.Errorf("image provider socket path %s is not a unix socket (mode %s)", path, info.Mode().Type())
	}
	return info, nil
}

// IsSocketAvailable reports whether socketPath, with an optional unix://
// prefix, is a Unix domain socket. It returns (false, nil) when socketPath is
// empty or does not exist (fs.ErrNotExist), and an error on other stat
// failures (such as permission denied) or when the path exists but is not a
// socket. It does not connect to the socket, so a stale socket left by a
// crashed plugin reports (true, nil).
func IsSocketAvailable(socketPath string) (bool, error) {
	info, err := statUnixSocket(socketPath)
	if err != nil {
		return false, err
	}
	return info != nil, nil
}
