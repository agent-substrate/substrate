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
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	snapshotsapi "github.com/containerd/containerd/api/services/snapshots/v1"
	"github.com/containerd/containerd/api/types"
	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/remote/transport"
	imageproviderpb "go.ate.dev/substrate/api/imageprovider/v1preview"
	"go.ate.dev/substrate/internal/imageprovider/client"
	"go.ate.dev/substrate/internal/imageprovider/plugin"
	"go.ate.dev/substrate/internal/imageprovider/plugin/snapshotter"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	// providerName is the name the plugin reports.
	providerName = "nydus"

	// defaultSnapshotterSocket is containerd-nydus-grpc's socket.
	defaultSnapshotterSocket = "/run/containerd-nydus/containerd-nydus-grpc.sock"

	// defaultDockerConfigPath is the Docker config.json that
	// containerd-nydus-grpc reads registry credentials from.
	defaultDockerConfigPath = "/run/containerd-nydus/docker/config.json"

	// defaultFuseDevPath is the FUSE device nydusd uses in fusedev mode.
	defaultFuseDevPath = "/dev/fuse"

	// snapshotCleanupTimeout bounds removing a failed snapshot after cancellation.
	snapshotCleanupTimeout = 10 * time.Second

	// maxCachedManifestAnns bounds the in-memory manifest annotation cache
	// populated by resolveImage to avoid a duplicate manifest round-trip.
	maxCachedManifestAnns = 256

	// labelNydusBootstrap marks the layer that holds the RAFS v6 bootstrap,
	// the metadata image of the whole filesystem tree.
	labelNydusBootstrap = "containerd.io/snapshot/nydus-bootstrap"

	// labelNydusBlob marks a Nydus data blob layer.
	labelNydusBlob = "containerd.io/snapshot/nydus-blob"

	// labelNydusFSVersion holds the RAFS version, "6" for RAFS v6.
	labelNydusFSVersion = "containerd.io/snapshot/nydus-fs-version"

	// nydusBlobMediaType is the media type of a Nydus data blob layer.
	nydusBlobMediaType = "application/vnd.oci.image.layer.nydus.blob.v1"

	// nydusOSFeature and labelNydusFeatures are index descriptor hints set by
	// nydusify --merge-manifest on the Nydus entry of a dual-format index.
	nydusOSFeature     = "nydus.remoteimage.v1"
	labelNydusFeatures = "containerd.io/snapshot/nydus-features"
)

// allowedNydusAnnotations lists the only manifest layer annotations forwarded
// to containerd-nydus-grpc, so an untrusted manifest cannot inject snapshot
// control or credential labels.
var allowedNydusAnnotations = []string{
	labelNydusBootstrap,
	labelNydusBlob,
	labelNydusFSVersion,
}

var (
	prepareRunPrefix = newPrepareRunPrefix()
	prepareRunSeq    atomic.Uint64
)

func newPrepareRunPrefix() string {
	var b [8]byte
	// crypto/rand.Read never fails.
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// layerReaderFunc returns the uncompressed tar of one layer of an image.
type layerReaderFunc func(ctx context.Context, imageRef string, keychain authn.Keychain, auth *client.AuthConfig, layerIndex int, layerDigest string) (io.ReadCloser, error)

// layerAnnotationsFunc returns the annotations of each layer of an image, in
// manifest order.
type layerAnnotationsFunc func(ctx context.Context, imageRef string, keychain authn.Keychain, auth *client.AuthConfig) ([]map[string]string, error)

// config configures a nydusDriver. Empty fields take their defaults.
type config struct {
	SnapshotterSocket string
	SnapshotterName   string
	Namespace         string
	SnapshotsClient   snapshotsapi.SnapshotsClient
	DockerConfigPath  string
	FuseDevPath       string
	// InsecureRegistry allows plain HTTP when reading manifests and layers
	// from all registries; use only with local dev registries.
	InsecureRegistry bool
	// UseKeychain allows falling back to the driver's keychain when no
	// per-request credentials are supplied (--credential-renewal=self).
	UseKeychain bool
	// GenerationFile and Generation, when set, make probe verify that the
	// nydus-snapshotter generation has not changed or disappeared.
	GenerationFile   string
	Generation       string
	LayerReader      layerReaderFunc
	LayerAnnotations layerAnnotationsFunc
	DriverOpts       []plugin.Option
}

// nydusDriver prepares Nydus RAFS v6 images with containerd-nydus-grpc in FUSE
// mode (--fs-driver=fusedev).
type nydusDriver struct {
	*plugin.Driver
	backend           *snapshotter.Backend
	dockerSyncer      *dockerConfigSyncer
	insecureRegistry  bool
	useKeychain       bool
	generationFile    string
	generation        string
	customAnnotations bool
	layerReader       layerReaderFunc
	layerAnnotations  layerAnnotationsFunc

	annMu      sync.Mutex
	cachedAnns map[string][]map[string]string
}

// verifyFuseDevice checks that the node exposes the FUSE character device
// nydusd needs.
func verifyFuseDevice(fuseDevPath string) error {
	info, err := os.Stat(fuseDevPath)
	if err != nil {
		return fmt.Errorf("FUSE device unavailable: %w", err)
	}
	if info.Mode()&os.ModeCharDevice == 0 {
		return fmt.Errorf("FUSE device %s is not a character device", fuseDevPath)
	}
	return nil
}

// newNydusDriver returns a nydusDriver for cfg.
func newNydusDriver(cfg config) (*nydusDriver, error) {
	if cfg.DockerConfigPath == "" {
		cfg.DockerConfigPath = defaultDockerConfigPath
	}
	if cfg.FuseDevPath == "" {
		cfg.FuseDevPath = defaultFuseDevPath
	}
	if err := verifyFuseDevice(cfg.FuseDevPath); err != nil {
		return nil, err
	}

	if cfg.SnapshotterSocket == "" {
		cfg.SnapshotterSocket = defaultSnapshotterSocket
	}
	if cfg.SnapshotterName == "" {
		cfg.SnapshotterName = "nydus"
	}
	var backendOpts []snapshotter.Option
	if cfg.Namespace != "" {
		backendOpts = append(backendOpts, snapshotter.WithNamespace(cfg.Namespace))
	}
	if cfg.SnapshotsClient != nil {
		backendOpts = append(backendOpts, snapshotter.WithSnapshotsClient(cfg.SnapshotsClient))
	}
	backend, err := snapshotter.New(cfg.SnapshotterSocket, cfg.SnapshotterName, backendOpts...)
	if err != nil {
		return nil, err
	}

	nd := &nydusDriver{
		backend:           backend,
		dockerSyncer:      newDockerConfigSyncer(cfg.DockerConfigPath),
		insecureRegistry:  cfg.InsecureRegistry,
		useKeychain:       cfg.UseKeychain,
		generationFile:    cfg.GenerationFile,
		generation:        cfg.Generation,
		customAnnotations: cfg.LayerAnnotations != nil,
		layerReader:       cfg.LayerReader,
		layerAnnotations:  cfg.LayerAnnotations,
		cachedAnns:        make(map[string][]map[string]string),
	}
	opts := append(backend.Options(),
		plugin.WithLayerMounter(nd.mountLayers),
		plugin.WithImageResolver(nd.resolveImage),
		plugin.WithAuthRefresh(imageproviderpb.AuthRefresh_AUTH_REFRESH_REQUIRED),
		plugin.WithAuthRefreshHook(nd.onAuthRefresh),
		plugin.WithProbeHook(nd.probe),
	)
	opts = append(opts, cfg.DriverOpts...)

	d, err := plugin.NewDriver(providerName, opts...)
	if err != nil {
		return nil, err
	}
	nd.Driver = d
	if nd.layerReader == nil {
		nd.layerReader = nd.registryLayerReader
	}
	if nd.layerAnnotations == nil {
		nd.layerAnnotations = nd.registryLayerAnnotations
	}
	return nd, nil
}

// probe verifies that nydus-snapshotter's generation file still matches the
// generation this plugin started against, catching restarts or crashes
// immediately rather than waiting for the generation watcher tick.
// backend.Options() already registers backend.Probe ahead of this hook.
func (nd *nydusDriver) probe(_ context.Context) error {
	if nd.generationFile == "" || nd.generation == "" {
		return nil
	}
	got, err := readGeneration(nd.generationFile)
	if err != nil {
		return err
	}
	if got != nd.generation {
		return fmt.Errorf("nydus generation changed from %q to %q", nd.generation, got)
	}
	return nil
}

// registryKeychain returns the driver's keychain for self-renewal refreshes
// (onAuthRefresh) when auth is nil. Cold mounts in mountLayers pass
// env.Keychain directly so anonymous holders never pick up ambient credentials.
func (nd *nydusDriver) registryKeychain(auth *client.AuthConfig) authn.Keychain {
	if auth == nil && nd.useKeychain {
		return nd.Keychain()
	}
	return nil
}

// wrapRegistryAuthError translates HTTP 401/403 registry errors into
// client.ErrCredentialsRejected (when credentials were supplied) or
// plugin.ErrCredentialsNotSupported (when pulling anonymously).
func wrapRegistryAuthError(err error, auth *client.AuthConfig) error {
	var terr *transport.Error
	if errors.As(err, &terr) && (terr.StatusCode == http.StatusUnauthorized || terr.StatusCode == http.StatusForbidden) {
		if auth.Empty() {
			return fmt.Errorf("%v: %w", err, plugin.ErrCredentialsNotSupported)
		}
		return fmt.Errorf("%v: %w", err, client.ErrCredentialsRejected)
	}
	return err
}

func (nd *nydusDriver) parseReference(refStr string) (name.Reference, error) {
	if nd.insecureRegistry {
		return name.ParseReference(refStr, name.Insecure)
	}
	return name.ParseReference(refStr)
}

func (nd *nydusDriver) cacheAnnotations(digest string, anns []map[string]string) {
	if digest == "" {
		return
	}
	nd.annMu.Lock()
	defer nd.annMu.Unlock()
	if len(nd.cachedAnns) >= maxCachedManifestAnns {
		clear(nd.cachedAnns)
	}
	nd.cachedAnns[digest] = anns
}

func (nd *nydusDriver) getCachedAnnotations(digest string) ([]map[string]string, bool) {
	if digest == "" {
		return nil, false
	}
	nd.annMu.Lock()
	defer nd.annMu.Unlock()
	anns, ok := nd.cachedAnns[digest]
	return anns, ok
}

func matchesHostPlatform(p *v1.Platform) bool {
	if p == nil {
		return runtime.GOOS == "linux" && runtime.GOARCH == "amd64"
	}
	return p.OS == runtime.GOOS && p.Architecture == runtime.GOARCH
}

func hasNydusIndexHint(d v1.Descriptor) bool {
	if d.Platform != nil && slices.Contains(d.Platform.OSFeatures, nydusOSFeature) {
		return true
	}
	return d.Annotations[labelNydusFeatures] != ""
}

// selectHostImage selects the host-platform image and manifest from desc. For
// an OCI image index (such as a dual-format index built by nydusify
// --merge-manifest), it prefers a host-platform manifest whose layers pass
// Nydus RAFS v6 validation before falling back to the first matching platform
// manifest.
func selectHostImage(imageRef string, desc *remote.Descriptor) (v1.Image, *v1.Manifest, error) {
	if desc.MediaType.IsIndex() {
		idx, err := desc.ImageIndex()
		if err != nil {
			return nil, nil, fmt.Errorf("reading image index: %w", err)
		}
		idxManifest, err := idx.IndexManifest()
		if err != nil {
			return nil, nil, fmt.Errorf("reading index manifest: %w", err)
		}
		var preferred, others []v1.Descriptor
		for _, child := range idxManifest.Manifests {
			if !matchesHostPlatform(child.Platform) {
				continue
			}
			if hasNydusIndexHint(child) {
				preferred = append(preferred, child)
			} else {
				others = append(others, child)
			}
		}
		var fallbackImg v1.Image
		var fallbackManifest *v1.Manifest
		var firstErr error
		for _, child := range append(preferred, others...) {
			img, err := idx.Image(child.Digest)
			if err != nil {
				if firstErr == nil {
					firstErr = err
				}
				continue
			}
			manifest, err := img.Manifest()
			if err != nil {
				if firstErr == nil {
					firstErr = err
				}
				continue
			}
			if fallbackImg == nil {
				fallbackImg = img
				fallbackManifest = manifest
			}
			if _, err := validateNydusAnnotations(imageRef, manifestAnnotations(manifest)); err == nil {
				return img, manifest, nil
			}
		}
		if fallbackImg != nil {
			return fallbackImg, fallbackManifest, nil
		}
		if firstErr != nil {
			return nil, nil, firstErr
		}
	}
	img, err := desc.Image()
	if err != nil {
		return nil, nil, err
	}
	manifest, err := img.Manifest()
	if err != nil {
		return nil, nil, fmt.Errorf("reading image manifest: %w", err)
	}
	return img, manifest, nil
}

// resolveImage resolves refStr using nd.parseReference and caches its Nydus
// layer annotations by digest so mountLayers avoids a second manifest fetch.
func (nd *nydusDriver) resolveImage(ctx context.Context, refStr string, keychain authn.Keychain, authConfig *client.AuthConfig) (*plugin.ResolvedImage, error) {
	ref, err := nd.parseReference(refStr)
	if err != nil {
		return nil, fmt.Errorf("parsing reference %q: %w", refStr, err)
	}
	desc, err := remote.Get(ref, plugin.RemoteOptions(ctx, keychain, authConfig)...)
	if err != nil {
		return nil, fmt.Errorf("fetching image: %w", err)
	}
	img, manifest, err := selectHostImage(refStr, desc)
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
	nd.cacheAnnotations(desc.Digest.String(), manifestAnnotations(manifest))
	layerDigests := make([]string, len(manifest.Layers))
	for i, l := range manifest.Layers {
		layerDigests[i] = l.Digest.String()
	}
	diffIDs := make([]string, len(cfg.RootFS.DiffIDs))
	for i, diff := range cfg.RootFS.DiffIDs {
		diffIDs[i] = diff.String()
	}
	return &plugin.ResolvedImage{
		Digest:         desc.Digest.String(),
		ManifestDigest: imgDigest.String(),
		Config:         &cfg.Config,
		DiffIDs:        diffIDs,
		LayerDigests:   layerDigests,
	}, nil
}

// onAuthRefresh writes fresh registry credentials for containerd-nydus-grpc.
// Explicit SetCredentials calls (auth != nil) always force a write so retries
// recover if config.json was reset; self renewal (auth == nil) skips unchanged
// credentials within dockerCredsCacheTTL.
func (nd *nydusDriver) onAuthRefresh(ctx context.Context, _ string, imageRef string, auth *client.AuthConfig) error {
	return nd.dockerSyncer.Sync(ctx, nd.registryKeychain(auth), imageRef, auth, auth != nil)
}

// mountLayers registers the image's data blob layers with the snapshotter,
// writes and commits its bootstrap layer, and returns the FUSE rootfs directory
// the snapshotter mounted for the bootstrap.
func (nd *nydusDriver) mountLayers(ctx context.Context, env *plugin.MountEnv) (*plugin.MountedLayers, error) {
	ref := env.CanonicalRef
	if ref == "" {
		ref = env.ImageRef
	}
	anns, err := nd.imageAnnotations(ctx, ref, env.ImageDigest, env.Keychain, env.AuthConfig)
	if err != nil {
		return nil, err
	}
	if len(anns) != len(env.ChainInfos) {
		return nil, fmt.Errorf("the manifest has %d layers, want %d", len(anns), len(env.ChainInfos))
	}

	// nydusd reads data blobs lazily after the bootstrap mounts, so a failed
	// credential write (or unsupported credential type) must fail the mount
	// instead of starting an actor that hits EIO on its first file read.
	// Anonymous prepares have both env.Keychain == nil and env.AuthConfig.Empty(),
	// for which Sync clears any stale host entry from an existing config.json
	// without creating the file if absent.
	if err := nd.dockerSyncer.Sync(ctx, env.Keychain, ref, env.AuthConfig, true); err != nil {
		return nil, err
	}

	snapClient, err := nd.backend.Client()
	if err != nil {
		return nil, err
	}
	snapName := nd.backend.Snapshotter()

	imgKey := plugin.SanitizePathKey(ref)
	runID := fmt.Sprintf("%s-%x", prepareRunPrefix, prepareRunSeq.Add(1))
	nsCtx := nd.backend.WithNamespaceContext(ctx)
	res := &plugin.MountedLayers{}
	var snapshotKeys []string
	cleanupOnErr := func() {
		// Remove only the per-call view snapshots; committed layer chain
		// snapshots may already be shared by concurrent prepares.
		for _, k := range snapshotKeys {
			removeSnapshotCleanup(nsCtx, snapClient, snapName, k)
		}
	}
	for i, c := range env.ChainInfos {
		prepKey := fmt.Sprintf("%s-%s-l%d-prep", imgKey, runID, i)
		viewKey := fmt.Sprintf("%s-%s-l%d-view", imgKey, runID, i)
		var layerDigest string
		if i < len(env.LayerDigests) {
			layerDigest = env.LayerDigests[i]
		}
		labels := nd.layerLabels(ref, anns[i])
		// Apply CRI and snapshot.ref labels last so manifest annotations cannot
		// overwrite snapshotter control labels.
		manifestDigest := env.ManifestDigest
		if manifestDigest == "" {
			manifestDigest = env.ImageDigest
		}
		maps.Copy(labels, snapshotter.StandardCRILayerLabels(ref, manifestDigest, env.LayerDigests, i, c.ChainID))

		if _, err := nd.prepareLayer(nsCtx, snapClient, snapName, env, ref, i, layerDigest, c, prepKey, labels); err != nil {
			cleanupOnErr()
			return nil, fmt.Errorf("layer %d (%s): %w", i, c.ChainID, err)
		}
		// Data blobs only join the parent chain. The bootstrap holds the whole
		// filesystem tree.
		if labels[labelNydusBlob] == "true" && labels[labelNydusBootstrap] != "true" {
			continue
		}
		mounts, err := snapshotter.ViewLayerMounts(nsCtx, snapClient, snapName, viewKey, c.ChainID)
		if err != nil {
			cleanupOnErr()
			return nil, fmt.Errorf("layer %d (%s): %w", i, c.ChainID, err)
		}
		snapshotKeys = append(snapshotKeys, viewKey)
		dir, err := extractViewMountDir(mounts)
		if err != nil {
			cleanupOnErr()
			return nil, fmt.Errorf("layer %d (%s): %w", i, c.ChainID, err)
		}
		res.MountDirs = append(res.MountDirs, dir)
	}
	res.ProviderState = snapshotter.MarshalState(snapshotKeys)
	return res, nil
}

// extractViewMountDir returns the rootfs directory from a View response. It
// rejects explicit erofs mounts, since this plugin expects FUSE
// (--fs-driver=fusedev).
func extractViewMountDir(mounts []*types.Mount) (string, error) {
	for _, m := range mounts {
		if m.GetType() == "erofs" {
			return "", errors.New("snapshotter returned an erofs mount; configure containerd-nydus-grpc with --fs-driver=fusedev")
		}
	}
	dir := snapshotter.ExtractMountDir(mounts)
	if dir == "" {
		return "", errors.New("no mount directory in the snapshotter's View response")
	}
	return dir, nil
}

func removeSnapshotCleanup(nsCtx context.Context, snaps snapshotsapi.SnapshotsClient, snapName, key string) {
	cctx, cancel := context.WithTimeout(context.WithoutCancel(nsCtx), snapshotCleanupTimeout)
	defer cancel()
	snapshotter.RemoveSnapshot(cctx, snaps, snapName, key)
}

// prepareLayer makes sure the snapshot of layer i exists, under the chain
// lock so images that share the layer prepare it once.
func (nd *nydusDriver) prepareLayer(nsCtx context.Context, snaps snapshotsapi.SnapshotsClient, snapName string, env *plugin.MountEnv, ref string, i int, layerDigest string, c plugin.ChainInfo, prepKey string, labels map[string]string) (bool, error) {
	lk := nd.backend.AcquireChainLock(c.ChainID)
	lk.Lock()
	defer lk.Unlock()
	committed, err := snapshotter.HasSnapshot(nsCtx, snaps, snapName, c.ChainID)
	if err != nil || committed {
		return false, err
	}
	prep, err := snaps.Prepare(nsCtx, &snapshotsapi.PrepareSnapshotRequest{
		Snapshotter: snapName,
		Key:         prepKey,
		Parent:      c.ParentChainID,
		Labels:      labels,
	})
	switch status.Code(err) {
	case codes.AlreadyExists:
		// The snapshotter registered the layer itself.
		found, err := snapshotter.HasSnapshot(nsCtx, snaps, snapName, c.ChainID)
		if err != nil {
			return false, err
		}
		if !found {
			return false, errors.New("prepare returned AlreadyExists but the snapshot does not exist")
		}
		return false, nil
	case codes.OK:
		created, err := nd.commitLayer(nsCtx, snaps, snapName, env, ref, i, layerDigest, c, prepKey, labels, prep.GetMounts())
		if err != nil {
			removeSnapshotCleanup(nsCtx, snaps, snapName, prepKey)
			return false, err
		}
		return created, nil
	default:
		removeSnapshotCleanup(nsCtx, snaps, snapName, prepKey)
		return false, fmt.Errorf("preparing snapshot: %w", err)
	}
}

// commitLayer commits a layer the snapshotter left for the plugin to fill. A
// data blob is committed as is. The bootstrap layer is unpacked into the
// snapshot first. It reports whether this call created the committed snapshot;
// on AlreadyExists it removes the unconsumed active snapshot prepKey.
func (nd *nydusDriver) commitLayer(nsCtx context.Context, snaps snapshotsapi.SnapshotsClient, snapName string, env *plugin.MountEnv, ref string, i int, layerDigest string, c plugin.ChainInfo, prepKey string, labels map[string]string, mounts []*types.Mount) (bool, error) {
	if labels[labelNydusBootstrap] != "true" && labels[labelNydusBlob] != "true" {
		return false, fmt.Errorf("the snapshotter cannot serve layer %s: %w", layerDigest, client.ErrNotSupported)
	}
	if labels[labelNydusBootstrap] == "true" {
		dir := extractActiveMountDir(mounts)
		if dir == "" {
			return false, errors.New("no writable mount for the bootstrap layer")
		}
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return false, err
		}
		rc, err := nd.layerReader(nsCtx, ref, env.Keychain, env.AuthConfig, i, layerDigest)
		if err != nil {
			return false, fmt.Errorf("fetching the bootstrap layer: %w", err)
		}
		defer func() { _ = rc.Close() }()
		hasher := sha256.New()
		limited := &io.LimitedReader{R: io.TeeReader(rc, hasher), N: maxUnpackTotalBytes + 1}
		if err := unpackLayerTarToDir(nsCtx, limited, dir); err != nil {
			return false, fmt.Errorf("unpacking the bootstrap layer: %w", err)
		}
		// Read to the end so the reader verifies the compressed layer digest
		// and hasher covers the entire uncompressed tar stream.
		if _, err := io.Copy(io.Discard, limited); err != nil {
			return false, fmt.Errorf("reading the bootstrap layer: %w", err)
		}
		if limited.N == 0 {
			return false, fmt.Errorf("bootstrap layer exceeds %d bytes", maxUnpackTotalBytes)
		}
		actualDiffID := "sha256:" + hex.EncodeToString(hasher.Sum(nil))
		actualChainID := computeLayerChainID(c.ParentChainID, actualDiffID)
		if actualChainID != c.ChainID {
			return false, fmt.Errorf("bootstrap layer chain ID mismatch: got %s (diff ID %s), want %s", actualChainID, actualDiffID, c.ChainID)
		}
	}
	labels["containerd.io/snapshot.ref"] = c.ChainID
	_, err := snaps.Commit(nsCtx, &snapshotsapi.CommitSnapshotRequest{
		Snapshotter: snapName,
		Name:        c.ChainID,
		Key:         prepKey,
		Labels:      labels,
	})
	if status.Code(err) == codes.AlreadyExists {
		removeSnapshotCleanup(nsCtx, snaps, snapName, prepKey)
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("committing: %w", err)
	}
	return true, nil
}

// imageAnnotations returns the allowlisted Nydus annotations for each layer of
// imageRef. It returns an error wrapping client.ErrNotSupported unless every
// layer is a Nydus data blob or RAFS v6 bootstrap and exactly one bootstrap is
// present.
func (nd *nydusDriver) imageAnnotations(ctx context.Context, imageRef, digest string, keychain authn.Keychain, auth *client.AuthConfig) ([]map[string]string, error) {
	if !nd.customAnnotations {
		if cached, ok := nd.getCachedAnnotations(digest); ok {
			return validateNydusAnnotations(imageRef, cached)
		}
	}
	anns, err := nd.layerAnnotations(ctx, imageRef, keychain, auth)
	if err != nil {
		return nil, err
	}
	return validateNydusAnnotations(imageRef, anns)
}

func validateNydusAnnotations(imageRef string, anns []map[string]string) ([]map[string]string, error) {
	filtered := make([]map[string]string, len(anns))
	bootstraps := 0
	for i, ann := range anns {
		f := filterNydusAnnotations(ann)
		isBootstrap := f[labelNydusBootstrap] == "true"
		isBlob := f[labelNydusBlob] == "true"
		if !isBootstrap && !isBlob {
			return nil, fmt.Errorf("image %s layer %d is not a Nydus RAFS v6 layer: %w", imageRef, i, client.ErrNotSupported)
		}
		if isBootstrap {
			if v := f[labelNydusFSVersion]; v != "6" {
				return nil, fmt.Errorf("image %s has RAFS version %q, want \"6\": %w", imageRef, v, client.ErrNotSupported)
			}
			bootstraps++
		}
		filtered[i] = f
	}
	if bootstraps != 1 {
		return nil, fmt.Errorf("image %s has %d Nydus RAFS v6 bootstrap layers, want 1: %w", imageRef, bootstraps, client.ErrNotSupported)
	}
	return filtered, nil
}

func filterNydusAnnotations(ann map[string]string) map[string]string {
	out := make(map[string]string, len(allowedNydusAnnotations))
	for _, k := range allowedNydusAnnotations {
		if v, ok := ann[k]; ok {
			out[k] = v
		}
	}
	return out
}

// layerLabels returns the Nydus annotations and registry distribution source
// label for one layer.
func (nd *nydusDriver) layerLabels(imageRef string, ann map[string]string) map[string]string {
	out := filterNydusAnnotations(ann)
	if ref, err := nd.parseReference(imageRef); err == nil {
		out["containerd.io/distribution.source."+ref.Context().RegistryStr()] = ref.Context().RepositoryStr()
	}
	return out
}

// computeLayerChainID computes the OCI ChainID for diffID atop parentChainID.
func computeLayerChainID(parentChainID, diffID string) string {
	if parentChainID == "" {
		return diffID
	}
	h := sha256.Sum256([]byte(parentChainID + " " + diffID))
	return "sha256:" + hex.EncodeToString(h[:])
}

// registryLayerAnnotations reads the layer annotations from the image's
// manifest and marks Nydus data blob layers.
func (nd *nydusDriver) registryLayerAnnotations(ctx context.Context, imageRef string, keychain authn.Keychain, auth *client.AuthConfig) ([]map[string]string, error) {
	ref, err := nd.parseReference(imageRef)
	if err != nil {
		return nil, err
	}
	desc, err := remote.Get(ref, plugin.RemoteOptions(ctx, keychain, auth)...)
	if err != nil {
		return nil, fmt.Errorf("fetching image %s: %w", imageRef, wrapRegistryAuthError(err, auth))
	}
	_, m, err := selectHostImage(imageRef, desc)
	if err != nil {
		return nil, fmt.Errorf("reading the manifest of %s: %w", imageRef, wrapRegistryAuthError(err, auth))
	}
	return manifestAnnotations(m), nil
}

func manifestAnnotations(m *v1.Manifest) []map[string]string {
	out := make([]map[string]string, len(m.Layers))
	for i, l := range m.Layers {
		ann := filterNydusAnnotations(l.Annotations)
		if string(l.MediaType) == nydusBlobMediaType {
			ann[labelNydusBlob] = "true"
		}
		out[i] = ann
	}
	return out
}

// registryLayerReader fetches a layer by digest directly from its registry.
func (nd *nydusDriver) registryLayerReader(ctx context.Context, imageRef string, keychain authn.Keychain, auth *client.AuthConfig, i int, layerDigest string) (io.ReadCloser, error) {
	ref, err := nd.parseReference(imageRef)
	if err != nil {
		return nil, err
	}
	if layerDigest == "" {
		return nil, fmt.Errorf("layer %d of %s has no digest", i, imageRef)
	}
	layer, err := remote.Layer(ref.Context().Digest(layerDigest), plugin.RemoteOptions(ctx, keychain, auth)...)
	if err != nil {
		return nil, fmt.Errorf("fetching layer %s of %s: %w", layerDigest, imageRef, wrapRegistryAuthError(err, auth))
	}
	rc, err := layer.Uncompressed()
	if err != nil {
		return nil, wrapRegistryAuthError(err, auth)
	}
	return rc, nil
}
