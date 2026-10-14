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

// Package imagecache implements the node-local OCI image cache: a
// content-addressed pool of unpacked image layers shared by every actor on
// the node, plus the per-bundle overlay spec that tells the worker runtimes
// how to compose an actor rootfs from cached layers.
//
// The work is split along the existing atelet/worker privilege boundary:
//
//   - atelet (root with the capabilities manifests/ate-install/atelet.yaml
//     grants it) pulls layers and unpacks them into the pool with the
//     owners their tars record (Store.EnsureImage), and writes a
//     rootfs-overlay.json into each bundle (WriteSpec). Whiteout entries
//     are recorded in per-layer metadata rather than materialized, because
//     opaque directories need trusted.* xattrs (CAP_SYS_ADMIN). The 0:0 char
//     devices used as whiteouts have a separate kernel permission check and
//     can be created without CAP_MKNOD since Linux 5.8.
//   - worker finalizes fs/ layers, materializing the recorded whiteout state
//     once per layer, and mounts the overlay rootfs (SetupBundleRootfs) just
//     before `runsc create` or staging the default microVM virtio-fs lower.
//     With the RootfsErofs preview gate, the microVM worker mounts nothing on
//     the host and attaches layer.erofs images to the guest.
//
// On-disk layout under the cache root (a directory on the BasePath hostPath,
// so the same absolute paths resolve in atelet and every worker pod):
//
//	version                          layout version marker
//	layers/sha256/<diffid-hex>/
//	    fs/                          the unpacked layer tree (Form{} consumers)
//	    layer.erofs                  the layer as an EROFS image (Form{EROFS: true}
//	    layer.erofs.sha256           consumers) and its digest; a layer holds the
//	                                 forms its consumers asked for, one or both
//	    whiteouts.json               whiteout and implicit-dir metadata recorded at unpack
//	    finalized                    marker written by FinalizeLayer (worker)
//	manifests/sha256/<digest-hex>.json
//	                                 image config + ordered diffID list
//
// Layers land in the pool via unpack-into-tempdir + atomic rename, so a
// layer directory that exists is always complete; startup recovery only has
// to sweep orphaned temp dirs.
package imagecache

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"go.opentelemetry.io/otel/metric"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/singleflight"

	"go.ate.dev/substrate/internal/ateattr"
)

const (
	// Version 1 layers may not have been hashed against their diffID, and
	// version 2 layers are root-owned without setuid, setgid or sticky bits,
	// so both pools are refused.
	layoutVersion   = "3"
	versionFileName = "version"

	layerFSDirName           = "fs"
	layerWhiteoutsFileName   = "whiteouts.json"
	layerFinalizedMarkerName = "finalized"
	// layerSizeFileName holds the layer's byte count, recorded at unpack so
	// sizing the pool never walks a tree. Absent for layers unpacked by
	// older atelets (backfilled lazily, see layerSize). An estimate: the
	// value is the tar-stream length when written at unpack, or the summed
	// file sizes when backfilled, so it may differ from disk usage and
	// across nodes.
	layerSizeFileName = "size"

	// defaultMinAge is the default eviction minimum age (see WithMinAge).
	defaultMinAge = 2 * time.Minute

	// layerPullConcurrency bounds concurrent layer download+unpack streams per
	// image pull. Memory use is O(stream buffers) per slot, independent of
	// layer size.
	layerPullConcurrency = 4

	// erofsBuildConcurrency bounds concurrent in-memory go-erofs layer builds
	// across all pulls on the node.
	erofsBuildConcurrency = 4

	// defaultPullTimeout is the default per-pull bound (see WithPullTimeout).
	// Generous enough for multi-GiB images on a busy node.
	defaultPullTimeout = 10 * time.Minute
)

// Pull retry backoffs, chosen per registry by retryBackoffFor. Both replace
// go-containerregistry's default (3 attempts over ~4s, jitter 0.1), which is
// tuned for a single flaky client, and both apply to every request of a pull,
// including the /v2/ auth ping. The retryable status codes stay at the
// library default, which already includes 429. Vars so tests can shrink the
// waits.
//
// The backoff applies per request, so under a sustained throttle a
// multi-layer pull can accumulate far more wall clock than one request's
// worst case (~14s shared). The caller's ctx still bounds the total: every
// request carries it (remote.WithContext in remoteOpts), a canceled ctx
// fails the next attempt immediately and is never retried, so retrying
// overshoots a deadline by at most one backoff sleep. Production pulls run
// under the Run/Restore RPC ctx, which ateapi's resume path caps at its
// server-wide max RPC deadline — a throttled shared-registry pull surfaces
// as that RPC's deadline error, not a hang.
var (
	// dedicatedRegistryBackoff covers registries where the deployment has
	// its own quota (Artifact Registry, ECR, Harbor, self-hosted, …): the
	// server absorbs retry bursts and nobody else competes for the limit,
	// and pulls sit on the Run/Restore critical path, so retries start fast
	// and come often — more attempts in less total wall clock, still quick
	// enough to surface a real outage to the RPC-level retry.
	dedicatedRegistryBackoff = remote.Backoff{
		Duration: 200 * time.Millisecond,
		Factor:   2.0,
		Jitter:   1.0,
		Steps:    4,
		Cap:      2 * time.Second,
	}
	// sharedRegistryBackoff covers communal registries (registry.k8s.io,
	// Docker Hub, …), where pulls are anonymous and rate limits are shared:
	// a whole fleet can be throttled at once, so retries must outlast the
	// throttling wave and full jitter must de-synchronize the herd rather
	// than replay it.
	sharedRegistryBackoff = remote.Backoff{
		Duration: 1 * time.Second,
		Factor:   2.0,
		Jitter:   1.0,
		Steps:    4,
		Cap:      10 * time.Second,
	}
)

// sharedRegistries are the well-known communal registries whose rate limits
// are shared across all anonymous clients. Everything not listed here is
// assumed dedicated: fleet-scale pulls realistically hit the customer's own
// registry, and enumerating the small stable set of communal hosts beats
// guessing at every private registry vendor.
var sharedRegistries = map[string]bool{
	"registry.k8s.io": true,
	// Pulls only ever present index.docker.io here: name.ParseReference
	// normalizes docker.io (and bare refs like "ubuntu") to it before
	// retryBackoffFor runs. The docker.io entry is kept so a lookup by the
	// canonical name classifies the same way.
	"docker.io":            true,
	"index.docker.io":      true,
	"registry-1.docker.io": true,
	"quay.io":              true,
	"ghcr.io":              true,
	"public.ecr.aws":       true,
	"mcr.microsoft.com":    true,
	"registry.gitlab.com":  true,
	"cgr.dev":              true,
}

// retryBackoffFor picks the pull retry backoff for a registry host.
func retryBackoffFor(registry string) remote.Backoff {
	if sharedRegistries[registry] {
		return sharedRegistryBackoff
	}
	return dedicatedRegistryBackoff
}

// Store is atelet's handle to the on-disk layer pool. It is safe for
// concurrent use; concurrent pulls of the same image or layer are collapsed.
// The store assumes it is the only writer on the node (one atelet per node).
type Store struct {
	root string

	// keychain, when set, supplies credentials for pulls. See withCredentials.
	keychain authn.Keychain

	localhostRegistryReplacement string

	// platform overrides the default pull platform (linux/GOARCH), for
	// callers pulling on a different architecture than the images' target.
	platform *v1.Platform

	// actorsDir is scanned by InUse for bundle overlay specs; empty disables
	// the scan (the root set is then empty).
	actorsDir string

	// minAge vetoes eviction of any layer or image record younger than this,
	// covering the window between a pull (or cache-hit stat) and the bundle
	// spec write / worker mount that roots it.
	minAge time.Duration

	// pullTimeout bounds each pull. Pulls run detached from the contexts of
	// the callers waiting on them (see EnsureImage), so this is the only
	// bound on how long one can run.
	pullTimeout time.Duration

	// meter, when set, is the meter the store reports on. See WithMeter.
	meter metric.Meter

	// requests counts EnsureImage lookups by outcome. Nil without a meter,
	// which recordRequest treats as a no-op.
	requests metric.Int64Counter

	imageSF singleflight.Group
	layerSF singleflight.Group

	// evictMu serializes EvictUnused passes (concurrent passes would fight
	// over the same candidates for no benefit).
	evictMu sync.Mutex

	// hitMu closes the hit-vs-evict window: held shared by the hit path
	// (cachedImageHit), exclusive by eviction's record removal
	// (removeStaleRecord), so a hit's last-use touch and eviction's final
	// re-check can never interleave. Uncontended except during a pass.
	hitMu sync.RWMutex

	// pins counts the in-flight pulls using each layer, by diffID hex;
	// retireLayer never retires a pinned layer. Held only across a pin, an
	// unpin, or a retirement's stat and rename. Entries are deleted at
	// zero, so the map holds only layers pulls are using right now.
	pinMu sync.Mutex
	pins  map[string]int

	// erofsBuildSem caps concurrent go-erofs builds across all pulls on the node.
	erofsBuildSem chan struct{}
}

// Option configures a Store.
type Option func(*Store)

// CandidateKeychain returns several credentials to try in order.
type CandidateKeychain interface {
	authn.Keychain
	Candidates(ctx context.Context, target authn.Resource) ([]authn.Authenticator, error)
}

// WithKeychain attaches a keychain consulted for every pull, whatever the
// registry — the keychain itself decides which registries it has credentials
// for. A nil keychain is ignored.
func WithKeychain(k authn.Keychain) Option {
	return func(s *Store) { s.keychain = k }
}

// WithLocalhostRegistryReplacement rewrites localhost/loopback registry refs
// to the given endpoint, mirroring the containerd mirror config used by kind
// local registries (https://kind.sigs.k8s.io/docs/user/local-registry/).
func WithLocalhostRegistryReplacement(replacement string) Option {
	return func(s *Store) { s.localhostRegistryReplacement = replacement }
}

// WithPlatform overrides the pull platform (default: linux/GOARCH).
func WithPlatform(p v1.Platform) Option {
	return func(s *Store) { s.platform = &p }
}

// WithActorsDir points the eviction root-set scan at the node's actors
// directory (the per-actor state dirs under nodepath.BasePath). Each
// <actorsDir>/<actorUID>/bundles/<container>/rootfs-overlay.json roots its
// image and layers against eviction. Empty disables the scan.
func WithActorsDir(dir string) Option {
	return func(s *Store) { s.actorsDir = dir }
}

// WithMinAge overrides the eviction minimum age (default 2m): layers and
// image records younger than this are never evicted.
func WithMinAge(d time.Duration) Option {
	return func(s *Store) { s.minAge = d }
}

// WithPullTimeout overrides the per-pull timeout (default 10m).
func WithPullTimeout(d time.Duration) Option {
	return func(s *Store) { s.pullTimeout = d }
}

// WithMeter attaches the meter the store reports ate.imagecache.requests on.
// Without it the store records nothing, so a caller with no metrics pipeline
// needs no meter provider.
func WithMeter(m metric.Meter) Option {
	return func(s *Store) { s.meter = m }
}

// Form is how a consumer wants an image's layers stored. A layer directory
// holds every form asked for on this node: a pull in a missing form
// downloads the layer blob again and builds that form beside the other.
type Form struct {
	// EROFS asks for a layer.erofs image per layer, for a guest to mount
	// over virtio-pmem with DAX. Otherwise each layer is an unpacked fs/ tree.
	EROFS bool
}

// Image describes one cached, ready-to-compose image.
type Image struct {
	// Digest is the manifest digest the caller's ref resolved to (for a
	// multi-arch ref, the index digest as requested, not the per-platform
	// child).
	Digest v1.Hash
	// Config is the OCI image config (entrypoint, env, ...).
	Config v1.Config
	// LayerDirs are the absolute cached layer directories, bottom-most layer
	// first.
	LayerDirs []string
	// EROFS reports that every LayerDir holds a layer.erofs image, the Form
	// the image was pulled in.
	EROFS bool
}

// imageRecord is the persisted form of a cached image, stored under
// manifests/<algorithm>/<hex>.json.
type imageRecord struct {
	Version int       `json:"version"`
	Config  v1.Config `json:"config"`
	DiffIDs []string  `json:"diffIDs"`
}

// New opens (creating if needed) the layer pool rooted at root and runs
// startup recovery: verifying the layout version and sweeping temp dirs left
// by unpacks that were in flight when a previous atelet died.
func New(root string, opts ...Option) (*Store, error) {
	s := &Store{
		root:          root,
		minAge:        defaultMinAge,
		pullTimeout:   defaultPullTimeout,
		pins:          map[string]int{},
		erofsBuildSem: make(chan struct{}, erofsBuildConcurrency),
	}
	for _, o := range opts {
		o(s)
	}

	if s.meter != nil {
		requests, err := newRequestsCounter(s.meter)
		if err != nil {
			return nil, err
		}
		s.requests = requests
	}

	for _, d := range []string{s.layersDir(), s.manifestsDir()} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			return nil, fmt.Errorf("while creating image cache dir %q: %w", d, err)
		}
	}

	versionPath := filepath.Join(root, versionFileName)
	switch b, err := os.ReadFile(versionPath); {
	case err == nil:
		if got := strings.TrimSpace(string(b)); got != layoutVersion {
			// Fail loudly instead of silently mixing layouts; an operator can
			// delete the cache dir to rebuild it (it holds no unique state).
			return nil, fmt.Errorf("image cache at %q has layout version %q and this atelet supports %q, so delete it once no actor runs on this node", root, got, layoutVersion)
		}
	case errors.Is(err, os.ErrNotExist):
		if err := os.WriteFile(versionPath, []byte(layoutVersion+"\n"), 0o600); err != nil {
			return nil, fmt.Errorf("while writing image cache version marker: %w", err)
		}
	default:
		return nil, fmt.Errorf("while reading image cache version marker: %w", err)
	}

	if os.Geteuid() != 0 {
		slog.Warn("Image cache is not running as root: unpacked layers belong to this user instead of the owners the image records", slog.String("root", root))
	}

	if err := s.sweepTempDirs(); err != nil {
		return nil, err
	}
	// Startup-only orphan recovery (see RecoverOrphans for why it must not
	// run during normal operation). Never fatal: a corrupt record must not
	// keep atelet from serving actors. Gated means nothing was attempted
	// (orphans persist until the named file is repaired and the next
	// restart); per-item errors mean the scan ran and reclaimed what it
	// could.
	if _, err := s.RecoverOrphans(context.Background()); err != nil {
		if errors.Is(err, ErrIncompleteEnumeration) {
			slog.Error("Image cache startup orphan scan skipped", slog.Any("err", err))
		} else {
			slog.Warn("Image cache startup orphan recovery incomplete", slog.Any("err", err))
		}
	}
	return s, nil
}

func (s *Store) layersDir() string    { return filepath.Join(s.root, "layers", "sha256") }
func (s *Store) manifestsDir() string { return filepath.Join(s.root, "manifests", "sha256") }

func (s *Store) layerDir(diffID v1.Hash) string {
	return filepath.Join(s.root, "layers", diffID.Algorithm, diffID.Hex)
}

func (s *Store) recordPath(digest v1.Hash) string {
	return filepath.Join(s.root, "manifests", digest.Algorithm, digest.Hex+".json")
}

// sweepTempDirs removes unpack temp dirs, retired layer dirs, and
// manifest-record temp files orphaned by a crash. A layer dir without the
// temp/retired prefix and a record without a leading dot are always
// complete (both are moved into place with a single rename), so this is
// the only recovery the pool needs.
func (s *Store) sweepTempDirs() error {
	entries, err := os.ReadDir(s.layersDir())
	if err != nil {
		return fmt.Errorf("while listing layer pool: %w", err)
	}
	swept := 0
	for _, e := range entries {
		// ".tmp-": an unpack in flight at crash. ".rm-": a layer retirement
		// renamed aside but not yet removed. Either way, unreferenced
		// garbage.
		if !strings.HasPrefix(e.Name(), ".tmp-") && !strings.HasPrefix(e.Name(), retiredPrefix) {
			continue
		}
		p := filepath.Join(s.layersDir(), e.Name())
		slog.Info("Image cache sweeping orphaned layer dir", slog.String("dir", e.Name()))
		if err := RemoveAllWritable(p); err != nil {
			return fmt.Errorf("while sweeping orphaned layer dir %q: %w", p, err)
		}
		swept++
	}
	if swept > 0 {
		slog.Info("Image cache startup sweep removed orphaned layer dirs", slog.Int("count", swept))
	}

	// writeRecord's temp files are ".<hex>.json.tmp-<rand>"; finished records
	// are "<hex>.json", so a leading dot alone identifies an orphan.
	records, err := os.ReadDir(s.manifestsDir())
	if err != nil {
		return fmt.Errorf("while listing manifest records: %w", err)
	}
	for _, e := range records {
		if !strings.HasPrefix(e.Name(), ".") {
			continue
		}
		p := filepath.Join(s.manifestsDir(), e.Name())
		if err := os.Remove(p); err != nil {
			return fmt.Errorf("while sweeping orphaned manifest temp file %q: %w", p, err)
		}
	}
	return nil
}

// EnsureImage makes ref's image available in the pool and returns its config
// and ordered layer directories. Digest refs hit the cache with no network
// I/O; tag refs cost one HEAD request to resolve the tag to a manifest
// digest (so tag refs are cacheable, and a moved tag is picked up on the
// next call).
func (s *Store) EnsureImage(ctx context.Context, ref string) (*Image, error) {
	return s.EnsureImageAs(ctx, ref, Form{})
}

// EnsureImageAs is EnsureImage for consumers that want the layers in a
// particular Form.
func (s *Store) EnsureImageAs(ctx context.Context, ref string, form Form) (_ *Image, err error) {
	// A miss until a complete record proves otherwise; recordRequest
	// reclassifies a failure onto its own outcome.
	outcome := ateattr.ImageCacheOutcomeMiss
	defer func() { s.recordRequest(ctx, outcome, err) }()

	parsedRef, err := s.parseRef(ref)
	if err != nil {
		return nil, fmt.Errorf("while parsing reference: %w", err)
	}

	var digest v1.Hash
	if d, ok := parsedRef.(name.Digest); ok {
		digest, err = v1.NewHash(d.DigestStr())
		if err != nil {
			return nil, fmt.Errorf("while parsing digest of %q: %w", ref, err)
		}
	} else {
		// Tag ref: one small HEAD request pins it to an immutable manifest
		// digest, which is the only safe cache key for mutable tags.
		var desc *v1.Descriptor
		headErr := s.withCredentials(ctx, parsedRef, func(opts []remote.Option) (err error) {
			desc, err = remote.Head(parsedRef, opts...)
			return err
		})
		if headErr != nil {
			err = fmt.Errorf("while resolving tag %q to a digest: %w", ref, headErr)
			return nil, err
		}
		digest = desc.Digest
	}

	img, err := s.cachedImageHit(digest, form)
	if err != nil {
		return nil, err
	}
	if img != nil {
		outcome = ateattr.ImageCacheOutcomeHit
		slog.InfoContext(ctx, "Image cache hit", slog.String("ref", ref), slog.String("digest", digest.String()))
		return img, nil
	}
	slog.InfoContext(ctx, "Image cache miss", slog.String("ref", ref), slog.String("digest", digest.String()))

	// Collapse concurrent pulls of the same digest (e.g. several containers of
	// one actor, or several actors landing at once). Callers with very
	// different lifetimes share these flights — a serving Restore, a
	// best-effort prewarm bounded by its own deadline, a caller whose daemon
	// is draining — so the pull runs on a context detached from whichever
	// caller happened to start the flight, bounded only by the store's pull
	// timeout: a waiter must only ever see a real pull failure, never another
	// caller's cancellation. Each caller stops waiting when its own ctx ends,
	// while the pull runs on to warm the cache for the next attempt.
	// The flight key includes the form (see formFlightSuffix).
	ch := s.imageSF.DoChan(digest.String()+formFlightSuffix(form), func() (any, error) {
		pullCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.pullTimeout)
		defer cancel()
		return s.pull(pullCtx, parsedRef, digest, form)
	})
	select {
	case res := <-ch:
		if res.Err != nil {
			return nil, res.Err
		}
		return res.Val.(*Image), nil
	case <-ctx.Done():
		return nil, fmt.Errorf("while waiting for pull of %s: %w", digest, context.Cause(ctx))
	}
}

// cachedImageHit is the hit side of the hitMu contract: it verifies the
// cached image and records last-use for eviction's LRU ordering, atomic
// with respect to eviction's record removal (removeStaleRecord holds
// hitMu exclusive). Refreshing the mtime also renews the min-age veto, so
// an image in active use cannot age into eviction between this stat and
// the worker's mount.
func (s *Store) cachedImageHit(digest v1.Hash, form Form) (*Image, error) {
	s.hitMu.RLock()
	defer s.hitMu.RUnlock()
	img, err := s.cachedImage(digest, form)
	if err == nil && img != nil {
		s.touchRecord(digest)
	}
	return img, err
}

// cachedImage returns the cached image for digest in form, or nil if the
// record or any layer's form is missing (in which case the caller re-pulls;
// only the missing layers or forms cost anything).
func (s *Store) cachedImage(digest v1.Hash, form Form) (*Image, error) {
	b, err := os.ReadFile(s.recordPath(digest))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	} else if err != nil {
		return nil, fmt.Errorf("while reading image record for %s: %w", digest, err)
	}
	var rec imageRecord
	if err := json.Unmarshal(b, &rec); err != nil {
		return nil, fmt.Errorf("while decoding image record for %s: %w", digest, err)
	}

	erofs := form.EROFS
	layerDirs := make([]string, len(rec.DiffIDs))
	for i, d := range rec.DiffIDs {
		diffID, err := v1.NewHash(d)
		if err != nil {
			return nil, fmt.Errorf("invalid diffID %q in image record for %s: %w", d, digest, err)
		}
		dir := s.layerDir(diffID)
		if !layerComplete(dir, erofs) {
			return nil, nil
		}
		layerDirs[i] = dir
	}
	return &Image{Digest: digest, Config: rec.Config, LayerDirs: layerDirs, EROFS: erofs}, nil
}

// formFlightSuffix distinguishes image singleflight keys by Form, so two
// callers wanting the same image in different forms do not share a result.
func formFlightSuffix(f Form) string {
	if !f.EROFS {
		return ""
	}
	return "+erofs"
}

// layerComplete reports whether dir holds the layer in the given form:
// layer.erofs with its digest, or the unpacked fs/ tree.
func layerComplete(dir string, erofs bool) bool {
	if erofs {
		for _, f := range []string{layerEROFSFileName, layerEROFSDigestFileName} {
			if _, err := os.Stat(filepath.Join(dir, f)); err != nil {
				return false
			}
		}
		return true
	}
	_, err := os.Stat(filepath.Join(dir, layerFSDirName))
	return err == nil
}

// layerPresent reports whether dir holds the layer in any form.
func layerPresent(dir string) bool {
	return layerComplete(dir, false) || layerComplete(dir, true)
}

// pull fetches the image (by its resolved digest, so what is unpacked is
// exactly what was recorded), writes the image record, and then unpacks
// every missing layer into the pool.
//
// The record comes first so that every layer is referenced — and thereby
// safe from eviction — before it can exist on disk. A record therefore
// means "known image, possibly partially present", which readers already
// handle: cachedImage verifies every layer and re-pulls what is missing,
// so an interrupted pull's record is just resumable progress.
func (s *Store) pull(ctx context.Context, parsedRef name.Reference, digest v1.Hash, form Form) (*Image, error) {
	// Re-check under the flight lock: a racing EnsureImage may have completed
	// the pull between our cache miss and winning the singleflight slot. As
	// a hit, so the record is touched and its layers are kept past min-age.
	if img, err := s.cachedImageHit(digest, form); err != nil {
		return nil, err
	} else if img != nil {
		return img, nil
	}

	// Retry the whole pull per credential: the config and layer blobs are
	// fetched after the manifest, and finished layers are reused.
	var out *Image
	err := s.withCredentials(ctx, parsedRef, func(opts []remote.Option) (err error) {
		out, err = s.pullWith(ctx, parsedRef, digest, form, opts)
		return err
	})
	return out, err
}

// pullWith is pull with the given remote options.
func (s *Store) pullWith(ctx context.Context, parsedRef name.Reference, digest v1.Hash, form Form, opts []remote.Option) (*Image, error) {
	tStart := time.Now()
	digestRef := parsedRef.Context().Digest(digest.String())
	img, err := remote.Image(digestRef, opts...)
	if err != nil {
		return nil, fmt.Errorf("in remote.Image: %w", err)
	}

	cfgFile, err := img.ConfigFile()
	if err != nil {
		return nil, fmt.Errorf("while reading image config: %w", err)
	}

	layers, err := img.Layers()
	if err != nil {
		return nil, fmt.Errorf("while listing image layers: %w", err)
	}

	if len(cfgFile.RootFS.DiffIDs) != len(layers) {
		return nil, fmt.Errorf("image %s config lists %d diffIDs but manifest has %d layers", digest, len(cfgFile.RootFS.DiffIDs), len(layers))
	}
	diffIDs := make([]string, len(layers))
	hexes := make([]string, len(layers))
	for i, d := range cfgFile.RootFS.DiffIDs {
		diffIDs[i] = d.String()
		hexes[i] = d.Hex
	}
	// Pinned until this pull returns: eviction never retires a pinned
	// layer, so nothing this pull has unpacked or reused can be taken out
	// from under it, whatever happens to its record meanwhile.
	defer s.pinLayers(hexes)()

	// The full diffID list is known from the config before any unpack; make
	// every layer of this pull referenced before it can exist.
	rec := imageRecord{Version: 1, Config: cfgFile.Config, DiffIDs: diffIDs}
	if err := s.writeRecord(digest, rec); err != nil {
		return nil, err
	}
	// For a multi-arch ref the requested digest is the index digest, but the
	// layers unpacked belong to the per-platform child manifest. Record the
	// image under the child digest too, so refs pinned either way hit.
	var actualDigest *v1.Hash
	if actual, err := img.Digest(); err == nil && actual != digest {
		actualDigest = &actual
		if err := s.writeRecord(actual, rec); err != nil {
			slog.WarnContext(ctx, "Failed to record image under platform manifest digest",
				slog.String("digest", actual.String()), slog.Any("err", err))
		}
	}

	erofs := form.EROFS
	layerDirs := make([]string, len(layers))
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(layerPullConcurrency)
	for _, i := range layerPullOrder(ctx, layers) {
		layer := layers[i]
		g.Go(func() error {
			// This is the config's claim. Unpack hashes the content to check
			// it, since a remote layer's DiffID() would just repeat the config.
			diffID := cfgFile.RootFS.DiffIDs[i]
			dir, err := s.ensureLayer(gctx, diffID, layer, erofs)
			if err != nil {
				if errors.Is(err, errDiffIDMismatch) {
					slog.WarnContext(gctx, "Image layer does not match its claimed diffID",
						slog.String("ref", parsedRef.String()), slog.String("digest", digest.String()),
						slog.String("diffid", diffID.String()), slog.Any("err", err))
				}
				return fmt.Errorf("while unpacking layer %s: %w", diffID, err)
			}
			layerDirs[i] = dir
			// Each completed layer refreshes the record's mtime: a pull
			// making progress stays fresh indefinitely. A wedged one can
			// become a candidate, but its pins veto retiring any layer only
			// it references, and the veto restores the record. The twin is
			// not touched — the final rewrite recreates it if it ages out
			// mid-pull.
			s.touchRecord(digest)
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return nil, err
	}

	// Rewrite the record: eviction may legitimately remove it mid-pull
	// (no progress for min-age reads as wedged), and the pins that kept
	// the layers meanwhile lapse when this pull returns.
	if err := s.writeRecord(digest, rec); err != nil {
		return nil, fmt.Errorf("while rewriting image record after unpack: %w", err)
	}
	if actualDigest != nil {
		if err := s.writeRecord(*actualDigest, rec); err != nil {
			slog.WarnContext(ctx, "Failed to rewrite platform manifest record after unpack",
				slog.String("digest", actualDigest.String()), slog.Any("err", err))
		}
	}

	// Never return LayerDirs that are not on disk right now: a vanished
	// dir fails the pull into a clean RPC retry instead of a bundle spec
	// naming a missing lowerdir. Ordered after the rewrite so even this
	// failure path leaves the surviving layers referenced.
	for _, dir := range layerDirs {
		if !layerComplete(dir, erofs) {
			return nil, fmt.Errorf("layer dir %q vanished during pull (evicted?)", dir)
		}
	}

	slog.InfoContext(ctx, "Image pulled into layer cache",
		slog.String("digest", digest.String()),
		slog.Int("layers", len(layers)),
		slog.Duration("took", time.Since(tStart)))

	return &Image{Digest: digest, Config: cfgFile.Config, LayerDirs: layerDirs, EROFS: erofs}, nil
}

// layerPullOrder returns layer indices by descending compressed size, so the
// largest layers start first. Ties keep manifest order. The order only
// schedules unpacks, so if a size can't be read it logs and returns manifest
// order.
func layerPullOrder(ctx context.Context, layers []v1.Layer) []int {
	order := make([]int, len(layers))
	for i := range order {
		order[i] = i
	}
	sizes := make([]int64, len(layers))
	for i, l := range layers {
		size, err := l.Size()
		if err != nil {
			slog.WarnContext(ctx, "Failed to read image layer size, unpacking layers in manifest order",
				slog.Int("layer", i), slog.Any("err", err))
			return order
		}
		sizes[i] = size
	}
	slices.SortStableFunc(order, func(a, b int) int {
		return cmp.Compare(sizes[b], sizes[a])
	})
	return order
}

// pinLayers marks the layers as in use by an in-flight pull and returns the
// matching unpin. Taken by each pull for all of its layers before any
// ensureLayer call, outside the layer flight, so a pull that joins another
// pull's flight is protected by its own pin once the leader's lapses.
func (s *Store) pinLayers(hexes []string) (unpin func()) {
	s.pinMu.Lock()
	for _, hex := range hexes {
		s.pins[hex]++
	}
	s.pinMu.Unlock()
	return func() {
		s.pinMu.Lock()
		defer s.pinMu.Unlock()
		for _, hex := range hexes {
			if s.pins[hex]--; s.pins[hex] == 0 {
				delete(s.pins, hex)
			}
		}
	}
}

// pinned reports whether an in-flight pull holds the layer. A snapshot:
// retirement checks under pinMu instead.
func (s *Store) pinned(hex string) bool {
	s.pinMu.Lock()
	defer s.pinMu.Unlock()
	return s.pins[hex] > 0
}

// ensureLayer makes the layer for diffID present in the pool in the given
// form, collapsing concurrent requests for the same layer across images. If
// the pool holds the layer in the other form, it builds this one beside it.
//
// The caller must hold a pin on the layer (see pinLayers) from before this
// call until it no longer relies on the returned dir. The pin, not the
// flight, is what keeps eviction from retiring the layer meanwhile.
func (s *Store) ensureLayer(ctx context.Context, diffID v1.Hash, layer v1.Layer, erofs bool) (string, error) {
	dir := s.layerDir(diffID)
	// From the manifest: no network I/O.
	blobDigest, err := layer.Digest()
	if err != nil {
		return "", fmt.Errorf("while reading layer blob digest: %w", err)
	}
	// Two rounds at most: a caller that joined a flight building the other
	// form sees that form land and runs its own flight for this one.
	for range 2 {
		_, err, _ := s.layerSF.Do(layerFlightKey(diffID, blobDigest), func() (any, error) {
			if layerComplete(dir, erofs) {
				// Refresh the dir mtime so eviction's LRU order sees the reuse.
				// The pull's pin, not this stamp, is what keeps the layer from
				// being retired before the image record re-references it.
				now := time.Now()
				if err := os.Chtimes(dir, now, now); err != nil {
					slog.WarnContext(ctx, "Failed to refresh layer mtime on reuse", slog.String("diffid", diffID.String()), slog.Any("err", err))
				}
				return nil, nil
			}
			if layerPresent(dir) {
				now := time.Now()
				if err := os.Chtimes(dir, now, now); err != nil {
					slog.WarnContext(ctx, "Failed to refresh layer mtime on reuse", slog.String("diffid", diffID.String()), slog.Any("err", err))
				}
				if erofs {
					return nil, s.addLayerEROFS(ctx, diffID, layer)
				}
				return nil, s.addLayerFS(ctx, diffID, layer)
			}
			return nil, s.unpackLayerToPool(ctx, diffID, layer, erofs)
		})
		if err != nil {
			return "", err
		}
		if layerComplete(dir, erofs) {
			return dir, nil
		}
	}
	return "", fmt.Errorf("layer %s is still not cached as %s after its build", diffID, formName(erofs))
}

// layerFlightKey keys ensureLayer's flight by blob digest as well as
// diffID. A caller that joins a flight gets the leader's result, so an
// image that lies about a common layer's diffID leads its own flight and
// fails only its own pull.
func layerFlightKey(diffID, blobDigest v1.Hash) string {
	return diffID.String() + "@" + blobDigest.String()
}

// formName names a layer form for log lines and errors.
func formName(erofs bool) string {
	if erofs {
		return layerEROFSFileName
	}
	return layerFSDirName
}

// addLayerEROFS downloads the layer blob and builds layer.erofs in an
// existing layer directory that holds fs/. The directory's whiteouts.json
// stays: the fs/ unpack records a superset of what the image build would.
func (s *Store) addLayerEROFS(ctx context.Context, diffID v1.Hash, layer v1.Layer) (retErr error) {
	dir := s.layerDir(diffID)
	// Temp images left by an interrupted earlier attempt.
	if stale, err := filepath.Glob(filepath.Join(dir, "."+layerEROFSFileName+".tmp-*")); err == nil {
		for _, p := range stale {
			os.Remove(p)
		}
	}
	tStart := time.Now()
	// Download the compressed blob before taking a build slot so a slow
	// registry cannot stall other EROFS pulls on the node.
	spooled, closeSpool, err := spoolCompressedLayer(dir, layer)
	if err != nil {
		return err
	}
	defer closeSpool()

	release, err := s.acquireEROFSBuild(ctx)
	if err != nil {
		return err
	}
	defer release()

	out, err := os.CreateTemp(dir, "."+layerEROFSFileName+".tmp-*")
	if err != nil {
		return fmt.Errorf("while creating EROFS image temp file: %w", err)
	}
	defer func() {
		out.Close()
		if retErr != nil {
			os.Remove(out.Name())
		}
	}()
	var (
		size   int64
		digest string
	)
	if _, err := readVerifiedLayer(spooled, diffID, func(r io.Reader) (err error) {
		size, digest, _, err = buildLayerEROFS(ctx, r, out, dir)
		return err
	}); err != nil {
		return err
	}
	if err := out.Close(); err != nil {
		return fmt.Errorf("while closing EROFS image: %w", err)
	}
	// Digest first: layerComplete requires both files, so an interruption
	// between the two renames reads as "still missing" and is retried.
	if err := writeLayerEROFSDigest(dir, digest); err != nil {
		return fmt.Errorf("while recording EROFS image digest: %w", err)
	}
	if err := os.Rename(out.Name(), LayerEROFSPath(dir)); err != nil {
		return fmt.Errorf("while moving EROFS image into place: %w", err)
	}
	// Non-fatal, as at unpack: the size file is an estimate that
	// layerSize can rebuild.
	if n, ok, err := recordedLayerSize(dir); err == nil && ok {
		if err := os.WriteFile(filepath.Join(dir, layerSizeFileName), []byte(strconv.FormatInt(n+size, 10)+"\n"), 0o600); err != nil {
			slog.WarnContext(ctx, "Failed to update layer size after adding the EROFS image",
				slog.String("diffid", diffID.String()), slog.Any("err", err))
		}
	}
	slog.InfoContext(ctx, "Built EROFS image for a layer cached as fs/",
		slog.String("diffid", diffID.String()),
		slog.Duration("took", time.Since(tStart)))
	return nil
}

// addLayerFS downloads the layer blob and unpacks fs/ into an existing layer
// directory that holds layer.erofs. It rewrites whiteouts.json from the
// unpack, since the image build records only implicit directories.
func (s *Store) addLayerFS(ctx context.Context, diffID v1.Hash, layer v1.Layer) (retErr error) {
	dir := s.layerDir(diffID)
	if stale, err := filepath.Glob(filepath.Join(dir, "."+layerFSDirName+".tmp-*")); err == nil {
		for _, p := range stale {
			_ = RemoveAllWritable(p)
		}
	}
	tStart := time.Now()
	fsTmp, err := os.MkdirTemp(dir, "."+layerFSDirName+".tmp-")
	if err != nil {
		return fmt.Errorf("while creating layer fs temp dir: %w", err)
	}
	defer func() {
		if retErr != nil {
			_ = RemoveAllWritable(fsTmp)
		}
	}()
	if err := os.Chmod(fsTmp, 0o755); err != nil {
		return fmt.Errorf("while setting layer fs temp dir mode: %w", err)
	}
	root, err := os.OpenRoot(fsTmp)
	if err != nil {
		return fmt.Errorf("while opening layer fs temp dir as os.Root: %w", err)
	}
	defer root.Close()
	var wh *whiteoutSet
	size, err := readVerifiedLayer(layer, diffID, func(r io.Reader) (err error) {
		wh, err = unpackLayer(ctx, r, root)
		return err
	})
	if err != nil {
		return err
	}
	if err := writeWhiteouts(dir, wh); err != nil {
		return err
	}
	if err := os.Rename(fsTmp, filepath.Join(dir, layerFSDirName)); err != nil {
		return fmt.Errorf("while moving layer fs into place: %w", err)
	}
	if n, ok, err := recordedLayerSize(dir); err == nil && ok {
		if err := os.WriteFile(filepath.Join(dir, layerSizeFileName), []byte(strconv.FormatInt(n+size, 10)+"\n"), 0o600); err != nil {
			slog.WarnContext(ctx, "Failed to update layer size after adding the fs tree",
				slog.String("diffid", diffID.String()), slog.Any("err", err))
		}
	}
	slog.InfoContext(ctx, "Unpacked fs tree for a layer cached as an EROFS image",
		slog.String("diffid", diffID.String()),
		slog.Duration("took", time.Since(tStart)))
	return nil
}

// writeWhiteouts replaces dir's whiteouts.json atomically.
func writeWhiteouts(dir string, wh *whiteoutSet) error {
	b, err := json.Marshal(wh)
	if err != nil {
		return fmt.Errorf("while encoding layer whiteouts: %w", err)
	}
	tmp, err := os.CreateTemp(dir, "."+layerWhiteoutsFileName+".tmp-*")
	if err != nil {
		return fmt.Errorf("while creating layer whiteouts temp file: %w", err)
	}
	defer os.Remove(tmp.Name())
	if _, err := tmp.Write(b); err != nil {
		tmp.Close()
		return fmt.Errorf("while writing layer whiteouts: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("while closing layer whiteouts: %w", err)
	}
	if err := os.Rename(tmp.Name(), filepath.Join(dir, layerWhiteoutsFileName)); err != nil {
		return fmt.Errorf("while moving layer whiteouts into place: %w", err)
	}
	return nil
}

// spooledLayer serves a v1.Layer whose compressed bytes were already
// downloaded to an unlinked temp file, so holding erofsBuildSem never waits
// on a registry stream.
type spooledLayer struct {
	v1.Layer
	f *os.File
}

func (l *spooledLayer) Compressed() (io.ReadCloser, error) {
	if _, err := l.f.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	return io.NopCloser(l.f), nil
}

// spoolCompressedLayer downloads layer.Compressed() into an unlinked temp file
// under dir before the caller acquires erofsBuildSem.
func spoolCompressedLayer(dir string, layer v1.Layer) (*spooledLayer, func(), error) {
	rc, err := layer.Compressed()
	if err != nil {
		return nil, nil, fmt.Errorf("while opening layer stream: %w", err)
	}
	defer rc.Close()

	f, err := os.CreateTemp(dir, ".compressed-*")
	if err != nil {
		return nil, nil, fmt.Errorf("while creating compressed layer spool: %w", err)
	}
	_ = os.Remove(f.Name())
	if _, err := io.Copy(f, rc); err != nil {
		f.Close()
		return nil, nil, fmt.Errorf("while downloading compressed layer: %w", err)
	}
	return &spooledLayer{Layer: layer, f: f}, func() { _ = f.Close() }, nil
}

// acquireEROFSBuild reserves one node-wide slot for an in-memory go-erofs
// layer build, or returns ctx.Err() if canceled while waiting.
func (s *Store) acquireEROFSBuild(ctx context.Context) (func(), error) {
	if s.erofsBuildSem == nil {
		return func() {}, nil
	}
	select {
	case s.erofsBuildSem <- struct{}{}:
		return func() { <-s.erofsBuildSem }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// unpackLayerToPool streams the layer into a temp dir in the given form and
// renames it into place, so a layer dir either exists complete or not at all.
func (s *Store) unpackLayerToPool(ctx context.Context, diffID v1.Hash, layer v1.Layer, erofs bool) (retErr error) {
	tmp, err := os.MkdirTemp(filepath.Dir(s.layerDir(diffID)), ".tmp-"+diffID.Hex[:12]+"-")
	if err != nil {
		return fmt.Errorf("while creating layer temp dir: %w", err)
	}
	defer func() {
		// No-op once the rename has moved tmp into place.
		if _, err := os.Stat(tmp); err == nil {
			if rmErr := RemoveAllWritable(tmp); rmErr != nil && retErr == nil {
				retErr = fmt.Errorf("while cleaning up layer temp dir: %w", rmErr)
			}
		}
	}()

	var (
		layerMetadata *whiteoutSet
		layerSize     int64
	)
	var consume func(io.Reader) error
	if erofs {
		// Download the compressed blob before taking a build slot so a slow
		// registry cannot stall other EROFS pulls on the node.
		spooled, closeSpool, err := spoolCompressedLayer(tmp, layer)
		if err != nil {
			return err
		}
		defer closeSpool()
		layer = spooled

		release, err := s.acquireEROFSBuild(ctx)
		if err != nil {
			return err
		}
		defer release()

		out, err := os.OpenFile(filepath.Join(tmp, layerEROFSFileName), os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
		if err != nil {
			return fmt.Errorf("while creating EROFS image: %w", err)
		}
		defer out.Close()
		consume = func(r io.Reader) error {
			var digest string
			var err error
			layerSize, digest, layerMetadata, err = buildLayerEROFS(ctx, r, out, tmp)
			if err != nil {
				return fmt.Errorf("while building EROFS image: %w", err)
			}
			if err := out.Close(); err != nil {
				return fmt.Errorf("while closing EROFS image: %w", err)
			}
			return writeLayerEROFSDigest(tmp, digest)
		}
	} else {
		fsDir := filepath.Join(tmp, layerFSDirName)
		if err := os.Mkdir(fsDir, 0o755); err != nil {
			return fmt.Errorf("while creating layer fs dir: %w", err)
		}
		root, err := os.OpenRoot(fsDir)
		if err != nil {
			return fmt.Errorf("while opening layer fs dir as os.Root: %w", err)
		}
		defer root.Close()
		consume = func(r io.Reader) (err error) {
			layerMetadata, err = unpackLayer(ctx, r, root)
			return err
		}
	}

	// The tar bytes untar read are the recorded size for fs/: an optimistic
	// estimate (tar framing vs. block rounding), cheap to capture here. An
	// EROFS layer records its image size.
	size, err := readVerifiedLayer(layer, diffID, consume)
	if err != nil {
		// Returning before the rename discards the unpacked tree, so
		// unverified content never enters the pool.
		return err
	}
	if !erofs {
		layerSize = size
	}
	// Non-fatal: a missing size file is recovered by layerSize's backfill,
	// so a metadata write must not discard a successful unpack.
	if err := os.WriteFile(filepath.Join(tmp, layerSizeFileName), []byte(strconv.FormatInt(layerSize, 10)+"\n"), 0o600); err != nil {
		slog.WarnContext(ctx, "Failed to record layer size; will backfill lazily",
			slog.String("diffid", diffID.String()), slog.Any("err", err))
	}

	layerMetadataJSON, err := json.Marshal(layerMetadata)
	if err != nil {
		return fmt.Errorf("while encoding layer whiteouts: %w", err)
	}
	if err := os.WriteFile(filepath.Join(tmp, layerWhiteoutsFileName), layerMetadataJSON, 0o600); err != nil {
		return fmt.Errorf("while writing layer whiteouts: %w", err)
	}

	target := s.layerDir(diffID)
	if err := os.Rename(tmp, target); err != nil {
		// A concurrent unpack (another process sharing the pool) may have
		// won. Its layer is as good as ours if it has this form. A pool
		// directory is never removed here: it may already be named by an
		// image record or mounted.
		if layerComplete(target, erofs) {
			return nil
		}
		return fmt.Errorf("while moving layer into pool: %w", err)
	}
	return nil
}

func (s *Store) writeRecord(digest v1.Hash, rec imageRecord) error {
	b, err := json.MarshalIndent(rec, "", "  ")
	if err != nil {
		return fmt.Errorf("while encoding image record: %w", err)
	}
	path := s.recordPath(digest)
	tmp, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".tmp-*")
	if err != nil {
		return fmt.Errorf("while creating image record temp file: %w", err)
	}
	defer os.Remove(tmp.Name()) // no-op once the rename succeeds
	if _, err := tmp.Write(b); err != nil {
		tmp.Close()
		return fmt.Errorf("while writing image record: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("while closing image record: %w", err)
	}
	if err := os.Rename(tmp.Name(), path); err != nil {
		return fmt.Errorf("while moving image record into place: %w", err)
	}
	return nil
}

// remoteOpts assembles the go-containerregistry options for pulls from
// parsedRef's registry.
func (s *Store) remoteOpts(ctx context.Context, parsedRef name.Reference) []remote.Option {
	platform := v1.Platform{
		Architecture: runtime.GOARCH,
		OS:           "linux",
	}
	if s.platform != nil {
		platform = *s.platform
	}
	registry := parsedRef.Context().Registry.RegistryStr()
	opts := []remote.Option{
		// Propagate caller ctx into go-containerregistry so cancellation tears
		// down in-flight layer-blob HTTP requests instead of letting them run
		// to completion in background goroutines.
		remote.WithContext(ctx),
		remote.WithPlatform(platform),
		remote.WithRetryBackoff(retryBackoffFor(registry)),
	}
	return opts
}

// withCredentials calls fetch with each credential until one succeeds, or
// once anonymously if there are none.
func (s *Store) withCredentials(ctx context.Context, parsedRef name.Reference, fetch func([]remote.Option) error) error {
	opts := s.remoteOpts(ctx, parsedRef)
	auths, err := s.credentials(ctx, parsedRef.Context())
	if err != nil {
		return fmt.Errorf("while resolving pull credentials: %w", err)
	}
	if len(auths) == 0 {
		return fetch(opts)
	}
	var errs []error
	for _, auth := range auths {
		err := fetch(append(slices.Clip(opts), remote.WithAuth(auth)))
		if err == nil {
			return nil
		}
		errs = append(errs, err)
		// Another credential cannot change the image's content.
		if ctx.Err() != nil || errors.Is(err, errDiffIDMismatch) {
			break
		}
	}
	return errors.Join(errs...)
}

func (s *Store) credentials(ctx context.Context, repo name.Repository) ([]authn.Authenticator, error) {
	switch kc := s.keychain.(type) {
	case nil:
		return nil, nil
	case CandidateKeychain:
		return kc.Candidates(ctx, repo)
	default:
		auth, err := authn.Resolve(ctx, kc, repo)
		if err != nil {
			return nil, err
		}
		return []authn.Authenticator{auth}, nil
	}
}

// parseRef applies the localhost-registry rewrite (kind local registries) and
// permits plain-HTTP pulls for localhost/loopback registries, matching docker
// behavior so local development needs no TLS certs.
func (s *Store) parseRef(ref string) (name.Reference, error) {
	rewritten := false
	if s.localhostRegistryReplacement != "" {
		if newRef := s.rewriteLocalRegistry(ref); newRef != ref {
			ref = newRef
			rewritten = true
		}
	}
	var nameOpts []name.Option
	if rewritten || isLocalRegistry(ref) {
		nameOpts = append(nameOpts, name.Insecure)
	}
	return name.ParseReference(ref, nameOpts...)
}

func registryHost(ref string) string {
	parts := strings.SplitN(ref, "/", 2)
	reg, err := name.NewRegistry(parts[0], name.Insecure)
	if err != nil {
		return ""
	}
	hostPart := reg.Name()
	if h, _, err := net.SplitHostPort(hostPart); err == nil {
		return h
	}
	return hostPart
}

func isLocalhostOrLoopback(host string) bool {
	if host == "localhost" {
		return true
	}
	if ip := net.ParseIP(host); ip != nil && ip.IsLoopback() {
		return true
	}
	return false
}

func isLocalRegistry(ref string) bool {
	// By default docker permits localhost and 127.0.0.0/8; we also permit the
	// IPv6 loopback here.
	return isLocalhostOrLoopback(registryHost(ref))
}

func (s *Store) rewriteLocalRegistry(ref string) string {
	if isLocalRegistry(ref) {
		parts := strings.SplitN(ref, "/", 2)
		return s.localhostRegistryReplacement + "/" + parts[1]
	}
	return ref
}
