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
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"go.ate.dev/substrate/internal/imageprovider/client"
	"github.com/google/go-containerregistry/pkg/name"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/remote"
)

const (
	// DefaultBaseWorkDir is the parent of each provider's default work dir,
	// which holds the per-image work dirs.
	DefaultBaseWorkDir = "/var/lib/ate/image-provider-cache"

	// DefaultListableTimeout is how long PrepareImage waits for a layer view
	// to become listable.
	DefaultListableTimeout = 10 * time.Second

	// DefaultIdleTTL is how long the driver keeps an image's layer views
	// mounted after its last holder is released.
	DefaultIdleTTL = 10 * time.Minute

	// DefaultCredentialGracePeriod is how long the driver keeps credentials
	// that no holder uses.
	DefaultCredentialGracePeriod = 5 * time.Minute
)

// ErrCredentialsNotSupported reports that the provider cannot use the
// holder's credentials, for example an unsupported credential format. It wraps
// client.ErrNotSupported so callers fall back, without marking the image
// declined for other auth keys.
var ErrCredentialsNotSupported = fmt.Errorf("credentials not supported: %w", client.ErrNotSupported)

// MountEnv is what a LayerMounterFunc gets to prepare an image.
type MountEnv struct {
	ImageRef     string
	CanonicalRef string
	ImageDigest  string
	// ImageWorkDir is the image's private work dir. The driver keeps
	// rootfs in it.
	ImageWorkDir string
	// AuthConfig is the credentials of the holder's auth key, or nil when
	// the holder reads the image anonymously.
	AuthConfig   *client.AuthConfig
	ChainInfos   []ChainInfo
	LayerDigests []string
}

// MountedLayers is what a LayerMounterFunc returns.
type MountedLayers struct {
	// MountDirs are the read-only host directories of the layers, bottom
	// first, with whiteouts in overlayfs format. A single directory is the
	// image's root filesystem. The driver stacks several in a read-only
	// overlayfs.
	MountDirs []string

	// ProviderState is opaque valid JSON owned by the provider. The driver
	// passes it to the CleanupHook when the image is torn down or preparation
	// rolls back.
	ProviderState json.RawMessage

	// OnAbort is an optional in-memory callback run only when a cold mount
	// rolls back, after unmounting and running CleanupHook. It is never
	// called on normal teardown.
	OnAbort func(context.Context)
}

// LayerMounterFunc prepares and mounts an image's layers. A mounter whose
// provider reads the registry passes env.AuthConfig to the provider. On error,
// the mounter must clean up any resources it created and return (nil, err).
type LayerMounterFunc func(ctx context.Context, env *MountEnv) (*MountedLayers, error)

// CleanupHookFunc releases provider-owned resources recorded in state when an
// image is torn down or preparation rolls back.
type CleanupHookFunc func(ctx context.Context, state json.RawMessage)

// CloseHookFunc releases provider-owned resources when Driver.Close runs.
type CloseHookFunc func() error

// ImageResolverFunc resolves an image reference to its manifest digest,
// config, layer DiffIDs and layer digests. A nil auth reads the image
// anonymously.
type ImageResolverFunc func(ctx context.Context, ref string, auth *client.AuthConfig) (digest string, cfg *v1.Config, diffIDs, layerDigests []string, err error)

// Option configures a Driver.
type Option func(*Driver)

// WithWorkDir sets the directory for the per-image work dirs. Clients do not
// read it.
func WithWorkDir(dir string) Option {
	return func(d *Driver) { d.workDir = dir }
}

// WithListableTimeout sets how long PrepareImage waits for a layer view to
// become listable. Zero skips the check.
func WithListableTimeout(timeout time.Duration) Option {
	return func(d *Driver) { d.listableTimeout = timeout }
}

// WithIdleTTL sets how long an image stays mounted after its last
// holder is released. Zero unmounts it right away.
func WithIdleTTL(ttl time.Duration) Option {
	return func(d *Driver) { d.idleTTL = ttl }
}

// WithCredentialGracePeriod sets how long the driver keeps credentials that
// no holder uses, after the last SetCredentials or removal of a holder with
// them. It must be positive, so credentials set before the first
// PrepareImage stay.
func WithCredentialGracePeriod(grace time.Duration) Option {
	return func(d *Driver) { d.credentialGrace = grace }
}

// WithMountRoots adds mount roots the driver serves. A client passes its
// mount root in every request, and the driver mounts the client's images
// under it. A driver needs at least one. Each must be a clean absolute path.
func WithMountRoots(roots ...string) Option {
	return func(d *Driver) { d.mountRoots = append(d.mountRoots, roots...) }
}

// WithMounter replaces the default Mounter.
func WithMounter(m Mounter) Option {
	return func(d *Driver) { d.mounter = m }
}

// withStat replaces os.Stat for the layers' mount dirs.
func withStat(fn func(name string) (os.FileInfo, error)) Option {
	return func(d *Driver) { d.stat = fn }
}

// WithImageResolver replaces the default resolver, which reads the image
// from its registry.
func WithImageResolver(fn ImageResolverFunc) Option {
	return func(d *Driver) { d.imageResolver = fn }
}

// WithLayerMounter sets the LayerMounterFunc that prepares each image's
// layers. Every driver must set it.
func WithLayerMounter(fn LayerMounterFunc) Option {
	return func(d *Driver) { d.layerMounter = fn }
}

// WithCleanupHook sets the hook that releases provider-owned resources
// recorded in MountedLayers.ProviderState.
func WithCleanupHook(fn CleanupHookFunc) Option {
	return func(d *Driver) { d.cleanupHook = fn }
}

// WithCloseHook adds a hook that Driver.Close runs. Multiple calls append
// hooks in registration order.
func WithCloseHook(fn CloseHookFunc) Option {
	return func(d *Driver) {
		if fn != nil {
			d.closeHooks = append(d.closeHooks, fn)
		}
	}
}

// mountedImage is an image the driver mounted, keyed by canonical reference
// (<repo>@<digest>). Every holder on the same repository and digest shares it.
type mountedImage struct {
	// key is CanonicalImageRef(imageRef, meta.digest), the key in Driver.images.
	key string
	// imageRef is the reference the image was first prepared with.
	imageRef      string
	meta          *resolvedImageMeta
	providerState json.RawMessage
	layers        []string
	workDir       string
	// rootfs is the image's root filesystem: its only layer, or an overlay
	// of its layers in the work dir.
	rootfs string
	// bindRoots are the mount roots that rootfs is bind-mounted under.
	bindRoots map[string]bool
	idleTimer *time.Timer
	evicted   bool
}

// holderKey names a holder. Each client has its own mount root, which scopes
// its holder IDs.
type holderKey struct {
	mountRoot string
	holderID  string
}

// holderInfo is what the driver records about a holder.
type holderInfo struct {
	// imageRef and authKey are what the holder was added with.
	imageRef string
	authKey  string
	// sequence is the highest PrepareImage sequence for the holder.
	sequence int64
	// imageKey names the held image in Driver.images.
	imageKey string
}

// accessKey names an auth key under a mount root and an image key.
type accessKey struct {
	mountRoot string
	authKey   string
	imageKey  string
}

type resolvedImageMeta struct {
	digest       string
	config       *v1.Config
	diffIDs      []string
	layerDigests []string
}

// imageOp serializes per-image operations (cold prepare, warm bind, unbind,
// and teardown) for one image key. Other calls for the image wait on done.
type imageOp struct {
	done chan struct{}
	err  error
	// mountRoot, authKey, and authGen name the credentials a preparation used.
	// A caller with other credentials retries a failed preparation.
	mountRoot string
	authKey   string
	authGen   int64
}

// Driver implements the image holder lifecycle on top of a provider's
// LayerMounterFunc. It coalesces concurrent PrepareImage calls, tracks the
// holders on each image by mount root and holder ID, and keeps idle images
// mounted for an idle TTL. It mounts each image once in its work dir, and
// bind-mounts it read-only under each mount root that has a holder on it.
// The driver serves only IMAGE_FORM_ROOTFS, so its holders and bind mount
// paths do not carry a form.
type Driver struct {
	name        string
	workDir     string
	mountRoots  []string
	servedRoots map[string]bool
	mounter     Mounter
	// stat stats the layers' mount dirs. Tests replace it with withStat.
	stat            func(name string) (os.FileInfo, error)
	listableTimeout time.Duration
	idleTTL         time.Duration
	credentialGrace time.Duration
	imageResolver   ImageResolverFunc
	layerMounter    LayerMounterFunc
	cleanupHook     CleanupHookFunc
	closeHooks      []CloseHookFunc

	mu     sync.Mutex
	closed bool
	// images maps each canonical image key (<repo>@<digest>) to the mounted
	// image.
	images  map[string]*mountedImage
	holders map[holderKey]holderInfo
	// creds holds the credentials that callers set, by auth scope.
	creds         map[authScope]*storedCreds
	credsTimer    *time.Timer
	credsTimerGen uint64
	// resolvedMeta caches image resolution by ref, so preparing an image
	// again after its holder ended skips the registry. A tag resolves again
	// once the driver removes its image.
	resolvedMeta map[string]*resolvedImageMeta
	// checked holds the verified credential generation for each access key
	// (0 for anonymous). PrepareImage checks a new auth key or rotated
	// credentials before serving a cached image.
	checked map[accessKey]int64
	// ops maps image keys to their in-flight operation barrier.
	ops map[string]*imageOp
}

// NewDriver returns a Driver for the provider name. Callers must supply at
// least one mount root via WithMountRoots and a layer mounter via
// WithLayerMounter.
func NewDriver(name string, opts ...Option) (*Driver, error) {
	d := &Driver{
		name:            name,
		workDir:         filepath.Join(DefaultBaseWorkDir, name),
		stat:            os.Stat,
		listableTimeout: DefaultListableTimeout,
		idleTTL:         DefaultIdleTTL,
		credentialGrace: DefaultCredentialGracePeriod,
		images:          make(map[string]*mountedImage),
		holders:         make(map[holderKey]holderInfo),
		servedRoots:     make(map[string]bool),
		creds:           make(map[authScope]*storedCreds),
		resolvedMeta:    make(map[string]*resolvedImageMeta),
		checked:         make(map[accessKey]int64),
		ops:             make(map[string]*imageOp),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(d)
		}
	}
	if d.name == "" || d.name == "." || d.name == ".." || strings.ContainsAny(d.name, `/\`) {
		return nil, fmt.Errorf("provider name %q must be a single path segment", d.name)
	}
	if d.workDir == "" {
		return nil, errors.New("work dir is required")
	}
	if len(d.mountRoots) == 0 {
		return nil, errors.New("at least one mount root is required")
	}
	if d.credentialGrace <= 0 {
		return nil, fmt.Errorf("credential grace period %s must be positive", d.credentialGrace)
	}
	for _, r := range d.mountRoots {
		if !filepath.IsAbs(r) || filepath.Clean(r) != r || r == "/" {
			return nil, fmt.Errorf("mount root %q must be a clean absolute path below /", r)
		}
		d.servedRoots[r] = true
	}
	if d.layerMounter == nil {
		return nil, errors.New("a layer mounter is required")
	}
	if d.imageResolver == nil {
		d.imageResolver = d.defaultImageResolver
	}
	if d.mounter == nil {
		d.mounter = systemMounter{}
	}
	return d, nil
}

// Name returns the provider name.
func (d *Driver) Name() string {
	return d.name
}

func (d *Driver) defaultImageResolver(ctx context.Context, refStr string, authConfig *client.AuthConfig) (string, *v1.Config, []string, []string, error) {
	ref, err := name.ParseReference(refStr)
	if err != nil {
		return "", nil, nil, nil, fmt.Errorf("parsing reference %q: %w", refStr, err)
	}
	opts := RemoteOptions(ctx, nil, authConfig)
	img, err := remote.Image(ref, opts...)
	if err != nil {
		return "", nil, nil, nil, fmt.Errorf("fetching image: %w", err)
	}
	digest, err := img.Digest()
	if err != nil {
		return "", nil, nil, nil, fmt.Errorf("reading image digest: %w", err)
	}
	cfg, err := img.ConfigFile()
	if err != nil {
		return "", nil, nil, nil, fmt.Errorf("reading image config: %w", err)
	}
	manifest, err := img.Manifest()
	if err != nil {
		return "", nil, nil, nil, fmt.Errorf("reading image manifest: %w", err)
	}
	layerDigests := make([]string, len(manifest.Layers))
	for i, l := range manifest.Layers {
		layerDigests[i] = l.Digest.String()
	}
	diffIDs := make([]string, len(cfg.RootFS.DiffIDs))
	for i, diff := range cfg.RootFS.DiffIDs {
		diffIDs[i] = diff.String()
	}
	return digest.String(), &cfg.Config, diffIDs, layerDigests, nil
}
