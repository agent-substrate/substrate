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
	"hash/fnv"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	imageprovider "go.ate.dev/substrate/api/imageprovider/v1preview"
	"go.ate.dev/substrate/internal/imageprovider/client"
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

	// DefaultDeclineTTL is how long the driver remembers that the provider
	// declined an image.
	DefaultDeclineTTL = 10 * time.Minute

	// DefaultProbeTimeout bounds one health check of the provider, so a hung
	// provider fails GetPluginInfo readiness probes quickly.
	DefaultProbeTimeout = 500 * time.Millisecond

	// defaultProbeCacheTTL bounds how long GetPluginInfo reuses a probe result
	// before invoking probe hooks again.
	defaultProbeCacheTTL = 2 * time.Second

	// DefaultStartupTimeout is how long the plugin waits at startup for the
	// provider to pass its health check.
	DefaultStartupTimeout = 2 * time.Minute

	// DefaultDrainTimeout is how long Drain waits for the holders to be
	// released.
	DefaultDrainTimeout = 30 * time.Minute
)

// startupPollInterval is the time between health checks at startup.
const startupPollInterval = 200 * time.Millisecond

// persistLockStripes is the number of striped mutexes serializing workDir disk
// operations per image key.
const persistLockStripes = 256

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
	// ManifestDigest is the host-platform image manifest digest (distinct from
	// ImageDigest when the image is a multi-arch OCI Image Index). Remote
	// snapshotters use it for containerd.io/snapshot/cri.manifest-digest.
	ManifestDigest string
	// ImageWorkDir is the image's private work dir. The driver keeps
	// image.json, holders.json and rootfs in it.
	ImageWorkDir string
	// AuthConfig is the credentials of the holder's auth key, or nil when
	// the holder reads the image anonymously or under self renewal.
	AuthConfig *client.AuthConfig
	// Keychain is the driver's keychain when self renewal is enabled and the
	// holder has a non-empty auth key, or nil otherwise (including for
	// anonymous holders).
	Keychain     authn.Keychain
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

// ResolvedImage holds the registry metadata resolved for an image reference.
type ResolvedImage struct {
	// Digest is the top-level descriptor digest (the OCI Image Index digest
	// for multi-arch images, or the manifest digest for single-arch images).
	Digest string
	// ManifestDigest is the host-platform image manifest digest. When empty,
	// it defaults to Digest.
	ManifestDigest string
	Config         *v1.Config
	DiffIDs        []string
	LayerDigests   []string
}

// ImageResolverFunc resolves an image reference to its top-level digest,
// host-platform manifest digest, config, layer DiffIDs, and layer digests. It
// reads the image with auth if set, else with keychain if set, and otherwise
// anonymously.
type ImageResolverFunc func(ctx context.Context, ref string, keychain authn.Keychain, auth *client.AuthConfig) (*ResolvedImage, error)

// Option configures a Driver.
type Option func(*Driver)

// WithWorkDir sets the directory for the per-image work dirs. Clients do not
// read it.
func WithWorkDir(dir string) Option {
	return func(d *Driver) { d.workDir = dir }
}

// WithWorkDirGeneration sets a generation that the driver records next to
// the layout version of the work dir. When it changes, the driver removes
// the image work dirs and their mounts at startup, as for a new layout.
// Empty records only the layout version. It must not contain white space.
func WithWorkDirGeneration(gen string) Option {
	return func(d *Driver) { d.workDirGeneration = gen }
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

// AuthRefreshHookFunc gives a provider fresh credentials for a held image.
// SetCredentials passes the caller's credentials as auth, with imageRef set
// to the reference of a holder on the image with the auth key. In self
// renewal, auth is nil, imageRef is the reference of an authenticated holder
// on the image, and the provider resolves credentials with its keychain.
type AuthRefreshHookFunc func(ctx context.Context, canonicalRef, imageRef string, auth *client.AuthConfig) error

// WithAuthRefresh sets what PrepareImage and SetCredentials report in
// auth_refresh while a holder uses the auth key. Every driver must set it.
func WithAuthRefresh(r imageprovider.AuthRefresh) Option {
	return func(d *Driver) { d.authRefresh = r }
}

// WithAuthRefreshHook sets the hook that applies fresh credentials. A driver
// that reports AUTH_REFRESH_REQUIRED or renews credentials itself must set
// it.
func WithAuthRefreshHook(fn AuthRefreshHookFunc) Option {
	return func(d *Driver) { d.authRefreshHook = fn }
}

// WithSelfRenewal makes the driver keep registry credentials fresh with its
// own keychain instead of the caller's. It ignores the credentials callers
// set, resolves images for holders with an auth key with the keychain, and
// calls the auth refresh hook with no credentials for each held image every
// interval. It requires AUTH_REFRESH_NOT_NEEDED and an auth refresh hook.
func WithSelfRenewal(interval time.Duration) Option {
	return func(d *Driver) { d.selfRenewal = interval }
}

// WithKeychain sets the keychain that Keychain returns. Without it, Keychain
// defaults to authn.DefaultKeychain.
func WithKeychain(k authn.Keychain) Option {
	return func(d *Driver) { d.keychain = k }
}

// ProbeHookFunc is a health check for the provider, for example of a backing
// snapshotter or local P2P proxy.
type ProbeHookFunc func(ctx context.Context) error

// WithProbeHook adds a health check for the provider. Multiple calls append
// hooks in registration order; when none are set, probes succeed immediately.
func WithProbeHook(fn ProbeHookFunc) Option {
	return func(d *Driver) {
		if fn != nil {
			d.probeHooks = append(d.probeHooks, fn)
		}
	}
}

// WithDeclineTTL sets how long the driver remembers that the provider
// declined an image. Zero turns this off.
func WithDeclineTTL(ttl time.Duration) Option {
	return func(d *Driver) { d.declineTTL = ttl }
}

// WithStartupTimeout sets how long the plugin waits at startup for the
// provider to pass its health check. Zero skips the wait.
func WithStartupTimeout(timeout time.Duration) Option {
	return func(d *Driver) { d.startupTimeout = timeout }
}

// WithDrainTimeout sets how long Drain waits for the holders to be
// released.
func WithDrainTimeout(timeout time.Duration) Option {
	return func(d *Driver) { d.drainTimeout = timeout }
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
	// pushedScope and pushedGen identify the credentials last delivered to the
	// provider via cold mount or authRefreshHook when hasPushed is true.
	pushedScope authScope
	pushedGen   int64
	hasPushed   bool
	// rootfs is the image's root filesystem: its only layer, or an overlay
	// of its layers in the work dir.
	rootfs string
	// remount is set on an image with an overlay that the driver restored
	// after a restart, until the overlay is mounted again.
	remount bool
	// bindRoots are the mount roots that rootfs is bind-mounted under.
	bindRoots map[string]bool
	// staleRoots are the bindRoots that a restored image's image.json
	// listed. The driver bind-mounts the image again on the first
	// PrepareImage under each, since the bind mount may be gone.
	staleRoots map[string]bool
	// unknownRoots are the mount roots of a restored image whose holders the
	// driver could not read. It keeps the image, bound under them, until a
	// ReconcileImages under each. image.json records them.
	unknownRoots map[string]bool
	// pendingUnbinds holds mount roots that ReconcileImages marked for unbind
	// while an operation on this image was in flight. The in-flight operation
	// drains them before releasing d.ops[key].
	pendingUnbinds     map[string]bool
	pendingUnknownSave bool
	idleTimer          *time.Timer
	idleTimerGen       uint64
	evicted            bool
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
	digest         string
	manifestDigest string
	config         *v1.Config
	diffIDs        []string
	layerDigests   []string
}

// pushLock serializes auth refresh hook calls for one image key.
type pushLock struct {
	ch   chan struct{}
	refs int
}

// imageOp serializes per-image operations (cold prepare, warm bind, unbind,
// and teardown) for one image key. Other calls for the image wait on done.
type imageOp struct {
	done chan struct{}
	err  error
	// mountRoot, authKey, and authGen name the credentials a preparation used.
	// A caller with other credentials retries a failed preparation.
	mountRoot   string
	authKey     string
	authGen     int64
	repreparing bool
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
	mountInfoFile   string
	listableTimeout time.Duration
	idleTTL         time.Duration
	credentialGrace time.Duration
	imageResolver   ImageResolverFunc
	keychain        authn.Keychain
	layerMounter    LayerMounterFunc
	cleanupHook     CleanupHookFunc
	closeHooks      []CloseHookFunc
	authRefresh     imageprovider.AuthRefresh
	authRefreshHook AuthRefreshHookFunc
	selfRenewal     time.Duration
	probeHooks      []ProbeHookFunc
	declineTTL      time.Duration
	startupTimeout  time.Duration
	drainTimeout    time.Duration

	// workDirGeneration is recorded with workDirLayoutVersion.
	workDirGeneration string

	mu     sync.Mutex
	closed bool
	// closedCh is closed when Close runs, waking an in-progress Drain.
	closedCh chan struct{}
	// draining is read without mu, so GetPluginInfo answers while mu is busy.
	draining atomic.Bool
	// drained is closed once the driver is draining and no holder is in use.
	drained       chan struct{}
	drainedClosed bool
	// images maps each canonical image key (<repo>@<digest>) to the mounted
	// image.
	images  map[string]*mountedImage
	holders map[holderKey]holderInfo
	// creds holds the credentials that callers set, by auth scope.
	creds         map[authScope]*storedCreds
	credsTimer    *time.Timer
	credsTimerGen uint64
	// pending counts the PrepareImage calls for each holder that have not
	// added it yet.
	pending map[holderKey]int
	// pushLocks holds a refcounted per-image turn lock while SetCredentials
	// or holder-release failover calls authRefreshHook, so slower calls cannot
	// overwrite newer credentials without blocking unrelated images.
	pushLocks map[string]*pushLock
	// resolvedMeta caches image resolution by ref, so preparing an image
	// again after its holder ended skips the registry. A tag resolves again
	// once the driver removes its image.
	resolvedMeta map[string]*resolvedImageMeta
	// checked holds the verified credential generation for each access key
	// (0 for anonymous). PrepareImage checks a new auth key or rotated
	// credentials before serving a cached image.
	checked map[accessKey]int64
	// declined maps the image keys the provider declined to when the driver
	// tries them again.
	declined map[string]time.Time
	// ops maps image keys to their in-flight operation barrier.
	ops          map[string]*imageOp
	persistLocks [persistLockStripes]sync.Mutex

	// stopRenewal stops the self renewal loop, renewNow triggers an immediate
	// pass (for example after restoreImages), and renewalDone is closed when
	// the loop returns. All are nil without self renewal.
	stopRenewal context.CancelFunc
	renewNow    chan struct{}
	renewalDone chan struct{}

	// Cached live probe state for GetPluginInfo.
	probeMu       sync.Mutex
	probeCacheTTL time.Duration
	probeAt       time.Time
	probeErr      error
	probeInFlight chan struct{}
}

// NewDriver returns a Driver for the provider name. Callers must supply at
// least one mount root via WithMountRoots and a layer mounter via
// WithLayerMounter.
func NewDriver(name string, opts ...Option) (*Driver, error) {
	d := &Driver{
		name:            name,
		workDir:         filepath.Join(DefaultBaseWorkDir, name),
		mountInfoFile:   DefaultMountInfoFile,
		stat:            os.Stat,
		listableTimeout: DefaultListableTimeout,
		idleTTL:         DefaultIdleTTL,
		credentialGrace: DefaultCredentialGracePeriod,
		declineTTL:      DefaultDeclineTTL,
		startupTimeout:  DefaultStartupTimeout,
		drainTimeout:    DefaultDrainTimeout,
		probeCacheTTL:   defaultProbeCacheTTL,
		closedCh:        make(chan struct{}),
		drained:         make(chan struct{}),
		images:          make(map[string]*mountedImage),
		holders:         make(map[holderKey]holderInfo),
		pending:         make(map[holderKey]int),
		pushLocks:       make(map[string]*pushLock),
		servedRoots:     make(map[string]bool),
		creds:           make(map[authScope]*storedCreds),
		resolvedMeta:    make(map[string]*resolvedImageMeta),
		checked:         make(map[accessKey]int64),
		declined:        make(map[string]time.Time),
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
	if strings.ContainsFunc(d.workDirGeneration, unicode.IsSpace) {
		return nil, fmt.Errorf("work dir generation %q must not contain white space", d.workDirGeneration)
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
	switch d.authRefresh {
	case imageprovider.AuthRefresh_AUTH_REFRESH_NOT_NEEDED:
	case imageprovider.AuthRefresh_AUTH_REFRESH_REQUIRED:
		if d.authRefreshHook == nil {
			return nil, errors.New("an auth refresh hook is required with AUTH_REFRESH_REQUIRED")
		}
	default:
		return nil, fmt.Errorf("auth refresh must be NOT_NEEDED or REQUIRED, got %v", d.authRefresh)
	}
	if d.selfRenewal < 0 {
		return nil, fmt.Errorf("self renewal interval must not be negative, got %v", d.selfRenewal)
	}
	if d.selfRenewal > 0 {
		if d.authRefresh != imageprovider.AuthRefresh_AUTH_REFRESH_NOT_NEEDED {
			return nil, errors.New("self renewal requires AUTH_REFRESH_NOT_NEEDED")
		}
		if d.authRefreshHook == nil {
			return nil, errors.New("self renewal requires an auth refresh hook")
		}
	}
	if d.layerMounter == nil {
		return nil, errors.New("a layer mounter is required")
	}
	if d.imageResolver == nil {
		d.imageResolver = defaultImageResolver
	}
	if d.mounter == nil {
		d.mounter = systemMounter{}
	}
	if d.selfRenewal > 0 {
		d.startSelfRenewal()
	}
	return d, nil
}

// Name returns the provider name.
func (d *Driver) Name() string {
	return d.name
}

// Keychain returns the keychain set with WithKeychain, or authn.DefaultKeychain.
func (d *Driver) Keychain() authn.Keychain {
	if d.keychain != nil {
		return d.keychain
	}
	return authn.DefaultKeychain
}

// persistLock returns the mutex serializing workDir disk operations for
// imageKey across image replacements.
func (d *Driver) persistLock(imageKey string) *sync.Mutex {
	h := fnv.New32a()
	_, _ = h.Write([]byte(imageKey))
	return &d.persistLocks[h.Sum32()%persistLockStripes]
}

func defaultImageResolver(ctx context.Context, refStr string, keychain authn.Keychain, authConfig *client.AuthConfig) (*ResolvedImage, error) {
	ref, err := name.ParseReference(refStr)
	if err != nil {
		return nil, fmt.Errorf("parsing reference %q: %w", refStr, err)
	}
	desc, err := remote.Get(ref, RemoteOptions(ctx, keychain, authConfig)...)
	if err != nil {
		return nil, fmt.Errorf("fetching image: %w", err)
	}
	img, err := desc.Image()
	if err != nil {
		return nil, fmt.Errorf("resolving host-platform image: %w", err)
	}
	imgDigest, err := img.Digest()
	if err != nil {
		return nil, fmt.Errorf("reading host-platform image digest: %w", err)
	}
	cfg, err := img.ConfigFile()
	if err != nil {
		return nil, fmt.Errorf("reading image config: %w", err)
	}
	manifest, err := img.Manifest()
	if err != nil {
		return nil, fmt.Errorf("reading image manifest: %w", err)
	}
	layerDigests := make([]string, len(manifest.Layers))
	for i, l := range manifest.Layers {
		layerDigests[i] = l.Digest.String()
	}
	diffIDs := make([]string, len(cfg.RootFS.DiffIDs))
	for i, diff := range cfg.RootFS.DiffIDs {
		diffIDs[i] = diff.String()
	}
	return &ResolvedImage{
		Digest:         desc.Digest.String(),
		ManifestDigest: imgDigest.String(),
		Config:         &cfg.Config,
		DiffIDs:        diffIDs,
		LayerDigests:   layerDigests,
	}, nil
}

// ServesMountRoot reports whether mountRoot is configured on the driver.
func (d *Driver) ServesMountRoot(mountRoot string) bool {
	return d.servedRoots[mountRoot]
}

// MaxSequence returns the highest holder sequence or credential generation
// recorded under mountRoot.
func (d *Driver) MaxSequence(mountRoot string) int64 {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.maxSequenceLocked(mountRoot)
}

func (d *Driver) maxSequenceLocked(mountRoot string) int64 {
	var maxSeq int64
	for key, h := range d.holders {
		if key.mountRoot == mountRoot && h.sequence > maxSeq {
			maxSeq = h.sequence
		}
	}
	for scope, c := range d.creds {
		if scope.mountRoot == mountRoot && c != nil && c.generation > maxSeq {
			maxSeq = c.generation
		}
	}
	return maxSeq
}
