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
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/go-containerregistry/pkg/name"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/moby/sys/user"
	imageprovider "go.ate.dev/substrate/api/imageprovider/v1preview"
	"go.ate.dev/substrate/cmd/atelet/internal/ateletpath"
	"go.ate.dev/substrate/internal/ateattr"
	"go.ate.dev/substrate/internal/imagecache"
	providerclient "go.ate.dev/substrate/internal/imageprovider/client"
	"go.ate.dev/substrate/internal/preview"
	"go.ate.dev/substrate/internal/proto/ateletpb"
	"go.ate.dev/substrate/internal/proto/ateworkerpb"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	// capabilityAll is the sentinel a template may put in drop to clear the
	// whole default set. It is rejected in add (see ateapi.Capabilities).
	capabilityAll = "ALL"

	// providerReleaseTimeout bounds one ReleaseImage call. Releases run on a
	// context detached from the caller, so a failed or cancelled request still
	// removes its holders.
	providerReleaseTimeout = 30 * time.Second
	// providerFailedReleaseTimeout bounds the release after a failed
	// PrepareImage, so a hung plugin delays the cache pull less. The periodic reconcile drops a holder
	// whose release does not finish.
	providerFailedReleaseTimeout = 5 * time.Second
	// providerSetCredentialsTimeout and providerPrepareTimeout bound the plugin
	// calls that prepare an image, so a hung plugin leaves the image cache the
	// rest of the caller's time to pull it. providerSetCredentialsTimeout
	// includes the credential lookup.
	providerSetCredentialsTimeout = 10 * time.Second
	providerPrepareTimeout        = time.Minute
)

// errProviderDeclined reports that the image provider plugin does not serve
// an image, which is not a failure of the plugin.
var errProviderDeclined = errors.New("the image provider plugin declined the image")

// errCredentialLookup reports that atelet could not resolve the registry
// credentials of an image.
var errCredentialLookup = errors.New("resolving registry credentials")

// imageSource resolves container and volume images. With the
// ImageProviderPlugin preview gate on, it asks the image provider plugin first
// when one is configured, and pulls into the image cache when the plugin
// declines or fails. With the gate off, it only pulls into the image cache.
type imageSource struct {
	cache *imagecache.Store
	// provider is nil when --image-provider-socket is empty.
	provider providerclient.Client
	// gates holds the --preview gates.
	gates *preview.Gates
	// holders tracks the provider holders added but not yet recorded in a
	// spec.
	holders *providerHolderTracker
	// creds records the auth keys whose credentials the plugin holds.
	creds *providerCredentials
	// authModes records what the provider reports in auth_refresh for each
	// auth key.
	authModes *providerAuthModes
	// draining tracks whether the monitor last saw PLUGIN_STATE_DRAINING,
	// skipping SetCredentials and PrepareImage calls while the plugin drains.
	draining    *atomic.Bool
	instruments *Instruments
}

// ensure returns ref's image. A digest ref already in the cache is served from
// it. If the provider prepares the image, it adds the holder holderID, and the
// Image's HolderID is set. The caller removes the holder with release.
func (s imageSource) ensure(ctx context.Context, ref, holderID string) (*imagecache.Image, error) {
	if s.provider == nil || !s.gates.IsEnabled(preview.GateImageProviderPlugin) {
		return s.cache.EnsureImage(ctx, ref)
	}
	if img, err := s.cache.CachedImage(ctx, ref); err != nil || img != nil {
		return img, err
	}
	img, d, err := s.prepare(ctx, s.cache.RewriteRef(ref), holderID)
	if err != nil && ctx.Err() != nil {
		// The caller gave up, for example because a sibling container
		// failed. That is not a failure of the plugin.
		return nil, ctx.Err()
	}
	if errors.Is(err, providerclient.ErrNoPlugin) {
		return s.cache.EnsureImage(ctx, ref)
	}
	outcome, errorType := pluginOutcome(err)
	s.instruments.recordImageProvider(ctx, s.provider.Name(), outcome, errorType, d)
	if err == nil {
		return img, nil
	}
	if outcome == ateattr.ImageProviderOutcomeError {
		slog.WarnContext(ctx, "Image provider plugin failed; pulling into the image cache",
			slog.String("image", ref), slog.String("provider", s.provider.Name()), slog.Any("err", err))
	}
	return s.cache.EnsureImage(ctx, ref)
}

// pluginOutcome classifies prepare's error for ate.imageprovider.requests.
// A failed call reports its gRPC status code, a failed credential lookup
// reports keychain, and an answer atelet rejected reports invalid_result.
func pluginOutcome(err error) (outcome, errorType string) {
	switch {
	case err == nil:
		return ateattr.ImageProviderOutcomeSuccess, ""
	case errors.Is(err, errProviderDeclined):
		return ateattr.ImageProviderOutcomeDeclined, ""
	case isCredentialError(err):
		return ateattr.ImageProviderOutcomeError, codes.FailedPrecondition.String()
	case errors.Is(err, errCredentialLookup):
		return ateattr.ImageProviderOutcomeError, "keychain"
	}
	if st, ok := status.FromError(err); ok {
		return ateattr.ImageProviderOutcomeError, st.Code().String()
	}
	return ateattr.ImageProviderOutcomeError, "invalid_result"
}

// isCredentialError reports whether PrepareImage failed because the plugin
// holds no credentials for the auth key or the registry rejected them.
func isCredentialError(err error) bool {
	return errors.Is(err, providerclient.ErrCredentialsRequired) || errors.Is(err, providerclient.ErrCredentialsRejected)
}

// prepare has the provider prepare ref's layers and add the holder holderID,
// and returns how long the plugin calls took. After a credential error, it
// sets fresh credentials and tries once more, if it has any to send. It
// returns an error wrapping errProviderDeclined if the provider does not
// serve ref, and providerclient.ErrNoPlugin if no plugin socket exists.
func (s imageSource) prepare(ctx context.Context, ref, holderID string) (*imagecache.Image, time.Duration, error) {
	if s.draining != nil && s.draining.Load() {
		return nil, 0, fmt.Errorf("%w: plugin is draining", errProviderDeclined)
	}
	start := time.Now()
	var res *providerclient.PrepareResult
	authKey, err := s.setCredentials(ctx, ref, false)
	if err == nil {
		res, err = s.prepareImage(ctx, ref, holderID, authKey)
	}
	if isCredentialError(err) {
		freshKey, setErr := s.setCredentials(ctx, ref, true)
		switch {
		case setErr != nil:
			err = setErr
		case freshKey != "":
			slog.InfoContext(ctx, "Image provider plugin needs fresh credentials; retrying with them",
				slog.String("image", ref), slog.String("provider", s.provider.Name()), slog.Any("err", err))
			authKey = freshKey
			res, err = s.prepareImage(ctx, ref, holderID, authKey)
		}
	}
	d := time.Since(start)
	if errors.Is(err, providerclient.ErrNotSupported) {
		return nil, d, fmt.Errorf("%w: %w", errProviderDeclined, err)
	}
	if err != nil {
		return nil, d, err
	}
	img, err := streamedImage(res, ref, holderID, authKey)
	if err != nil {
		s.release(ctx, holderID)
		return nil, d, err
	}
	if authKey != "" {
		s.authModes.prepared(authKey, res.AuthRefresh)
	}
	return img, d, nil
}

// prepareImage calls PrepareImage with authKey. On failure, it removes the
// holder unless the plugin definitely did not create it (holder conflict,
// invalid argument, or no plugin socket).
func (s imageSource) prepareImage(ctx context.Context, ref, holderID, authKey string) (*providerclient.PrepareResult, error) {
	// The holder is tracked before PrepareImage stamps its sequence, so a
	// reconcile either lists it or snapshots an earlier sequence.
	s.holders.take(holderID)
	prepCtx, cancel := context.WithTimeout(ctx, providerPrepareTimeout)
	res, err := s.provider.PrepareImage(prepCtx, &providerclient.PrepareRequest{
		ImageRef: ref,
		Form:     imageprovider.ImageForm_IMAGE_FORM_ROOTFS,
		HolderID: holderID,
		AuthKey:  authKey,
	})
	cancel()
	if err != nil {
		if errors.Is(err, providerclient.ErrHolderConflict) || status.Code(err) == codes.InvalidArgument || errors.Is(err, providerclient.ErrNoPlugin) {
			s.holders.forget(holderID)
		} else {
			// The plugin may have added the holder before the call failed, for
			// example on a timeout.
			s.releaseWithin(ctx, holderID, providerFailedReleaseTimeout)
		}
		if authKey != "" && errors.Is(err, providerclient.ErrCredentialsRequired) {
			s.creds.drop(authKey)
		}
		return nil, err
	}
	return res, nil
}

// setCredentials sends the plugin the credentials of ref's auth key, unless
// it holds them already and fresh is false. It returns the auth key for
// PrepareImage, or "" when atelet has no credentials for ref, for example for
// a public repository.
func (s imageSource) setCredentials(ctx context.Context, ref string, fresh bool) (string, error) {
	// Holders with the same auth key share credentials.
	authKey, err := providerclient.AuthKey(ref)
	if err != nil {
		return "", fmt.Errorf("%w: %w", errCredentialLookup, err)
	}
	if !fresh && s.creds.has(authKey) {
		return authKey, nil
	}
	if s.creds.isUnsupported() {
		// PrepareImage serves a public image without credentials, and
		// reports a private one as needing them.
		if !fresh {
			return "", nil
		}
		return "", fmt.Errorf("%w: SetCredentials", providerclient.ErrNotSupported)
	}
	setCtx, cancel := context.WithTimeout(ctx, providerSetCredentialsTimeout)
	_, err = s.provider.SetCredentials(setCtx, &providerclient.SetCredentialsRequest{AuthKey: authKey, ImageRef: ref})
	cancel()
	switch {
	case errors.Is(err, providerclient.ErrNoCredentials):
		return "", nil
	case status.Code(err) == codes.Unavailable:
		// The plugin stored the credentials but could not give them to its
		// provider yet. PrepareImage tells whether they work, and the next
		// one sets them again.
		slog.WarnContext(ctx, "Image provider plugin could not use the credentials yet",
			slog.String("auth_key", authKey), slog.String("provider", s.provider.Name()), slog.Any("err", err))
		return authKey, nil
	case errors.Is(err, providerclient.ErrNotSupported):
		slog.WarnContext(ctx, "Image provider plugin cannot take registry credentials; atelet declines private images until it reports a new instance_id",
			slog.String("auth_key", authKey), slog.String("provider", s.provider.Name()), slog.Any("err", err))
		s.creds.setUnsupported()
		return "", err
	case err != nil:
		if _, ok := status.FromError(err); !ok {
			// The client resolves the credentials with its keychain.
			return "", fmt.Errorf("%w: %w", errCredentialLookup, err)
		}
		return "", err
	}
	s.creds.add(authKey)
	return authKey, nil
}

// streamedImage converts the provider's result for ref, held by holderID with
// authKey. It rejects a digest that differs from the one ref pins.
func streamedImage(res *providerclient.PrepareResult, ref, holderID, authKey string) (*imagecache.Image, error) {
	if res.Rootfs == nil || res.Rootfs.Dir == "" {
		return nil, errors.New("the image provider plugin returned no rootfs")
	}
	if res.Config == nil {
		return nil, errors.New("the image provider plugin returned no image config")
	}
	digest, err := v1.NewHash(res.ImageDigest)
	if err != nil {
		return nil, fmt.Errorf("the image provider plugin returned image digest %q: %w", res.ImageDigest, err)
	}
	if pinned, err := name.NewDigest(ref); err == nil && pinned.DigestStr() != digest.String() {
		return nil, fmt.Errorf("the image provider plugin returned digest %s for %s", digest, ref)
	}
	return &imagecache.Image{Digest: digest, Config: *res.Config, ProviderRootfs: res.Rootfs.Dir, HolderID: holderID, AuthKey: authKey}, nil
}

// release removes the provider holder holderID. A failed release is logged.
func (s imageSource) release(ctx context.Context, holderID string) {
	s.releaseWithin(ctx, holderID, providerReleaseTimeout)
}

// releaseWithin is release with a timeout for the ReleaseImage call.
func (s imageSource) releaseWithin(ctx context.Context, holderID string, timeout time.Duration) {
	s.holders.forget(holderID)
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
	defer cancel()
	if err := s.provider.ReleaseImage(ctx, &providerclient.ReleaseRequest{HolderID: holderID}); err != nil {
		slog.WarnContext(ctx, "Failed to remove an image provider holder",
			slog.String("holder", holderID), slog.String("provider", s.provider.Name()), slog.Any("err", err))
	}
}

// providerCredentials records the auth keys whose credentials atelet set on
// the running plugin, so it sets them once before the first PrepareImage.
// The zero value is ready to use.
type providerCredentials struct {
	mu  sync.Mutex
	set map[string]bool
	// unsupported is set when the plugin answered SetCredentials with
	// ErrNotSupported.
	unsupported bool
}

func (c *providerCredentials) has(authKey string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.set[authKey]
}

func (c *providerCredentials) add(authKey string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.set == nil {
		c.set = make(map[string]bool)
	}
	c.set[authKey] = true
}

// drop forgets authKeys, so the next PrepareImage with one sets its
// credentials first.
func (c *providerCredentials) drop(authKeys ...string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, k := range authKeys {
		delete(c.set, k)
	}
}

// reset forgets every auth key, and that the plugin does not implement
// SetCredentials, for a plugin with a new instance_id.
func (c *providerCredentials) reset() {
	c.mu.Lock()
	defer c.mu.Unlock()
	clear(c.set)
	c.unsupported = false
}

// setUnsupported records that the plugin does not implement SetCredentials
// or does not serve atelet's mount root.
func (c *providerCredentials) setUnsupported() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.unsupported = true
}

func (c *providerCredentials) isUnsupported() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.unsupported
}

// providerHolderID names the provider holder on a container's image, or on
// the image of its volume when volume is set. The name stays the same across
// runs of the actor, so a retried PrepareImage adds no second holder.
func providerHolderID(actorUID, containerName, volume string) string {
	id := actorUID + "/" + containerName
	if volume != "" {
		id += "/" + volume
	}
	return id
}

// defaultCapabilities is what an actor container gets when its template asks
// for no adjustment. Names are unprefixed; resolveCapabilities adds the OCI
// "CAP_" prefix.
var defaultCapabilities = []string{
	"AUDIT_WRITE",
	"KILL",
	"NET_BIND_SERVICE",
}

// resolveCapabilities computes a container's effective capability set as
// default - drop + add. Drop applies first, so a capability named in both is
// granted. The result is CAP_-prefixed and sorted for a stable OCI spec: the
// spec is written on every run and a reordered set would churn the bundle.
func resolveCapabilities(caps *ateletpb.Capabilities) []string {
	effective := make(map[string]struct{}, len(defaultCapabilities))
	for _, c := range defaultCapabilities {
		effective[c] = struct{}{}
	}
	for _, d := range caps.GetDrop() {
		if d == capabilityAll {
			clear(effective)
			break
		}
		delete(effective, d)
	}
	for _, a := range caps.GetAdd() {
		effective[a] = struct{}{}
	}

	out := make([]string, 0, len(effective))
	for c := range effective {
		out = append(out, "CAP_"+c)
	}
	sort.Strings(out)
	return out
}

// prepareOCIDirectory resolves the container's image and writes the overlay
// spec the worker composes its rootfs from. It returns the image and the
// process's working directory, which the worker creates through the overlay.
// The spec records the provider holders of its images; on failure, the
// holders this call added are removed.
func prepareOCIDirectory(ctx context.Context, images imageSource, actorUID, containerName, ref string, volumes []*ateletpb.Volume, volumeMounts []*ateletpb.VolumeMount) (_ *imagecache.Image, _ string, err error) {
	tracer := otel.Tracer("prepareOCIDirectory")

	ctx, span := tracer.Start(ctx, "prepareOCIDirectory")
	span.SetAttributes(attribute.String("image", ref))
	defer span.End()

	bundlePath := ateletpath.OCIBundlePath(actorUID, containerName)

	// Clear any previous bundle contents (belt and suspenders:
	// actordirs.ResetActorDirs already wiped the bundle dir on the Run/Restore
	// path).
	if err := imagecache.RemoveAllWritable(bundlePath); err != nil {
		return nil, "", fmt.Errorf("while clearing bundle %q: %w", bundlePath, err)
	}

	// The bundle's rootfs is composed by worker as an overlay mount just before
	// the workload runs: the cached image layers are the read-only lowerdirs,
	// and the bundle-local upper/work hold this actor's private writes (wiped
	// between runs, preserving the pristine-rootfs-per-run contract the old
	// full re-untar provided). atelet only prepares the (empty) directories:
	// it has no CAP_SYS_ADMIN, so it cannot mount.
	for _, d := range []string{"rootfs", "upper", "work"} {
		if err := os.MkdirAll(path.Join(bundlePath, d), 0o700); err != nil {
			return nil, "", fmt.Errorf("in os.MkdirAll for container bundle dir: %w", err)
		}
	}

	var (
		img          *imagecache.Image
		imageVolumes []imagecache.ImageVolumeOverlay
	)
	defer func() {
		if err == nil {
			return
		}
		if img != nil && img.HolderID != "" {
			images.release(ctx, img.HolderID)
		}
		for _, v := range imageVolumes {
			if v.HolderID != "" {
				images.release(ctx, v.HolderID)
			}
		}
	}()
	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() error {
		var err error
		if img, err = images.ensure(gctx, ref, providerHolderID(actorUID, containerName, "")); err != nil {
			return fmt.Errorf("while resolving image %q: %w", ref, err)
		}
		return nil
	})
	g.Go(func() error {
		var err error
		imageVolumes, err = resolveImageVolumes(gctx, images, actorUID, containerName, volumes, volumeMounts)
		return err
	})
	if err := g.Wait(); err != nil {
		return nil, "", err
	}
	cwd, err := resolveCwd(&img.Config)
	if err != nil {
		return nil, "", fmt.Errorf("while resolving the working directory of container %q: %w", containerName, err)
	}

	// Every bind target must exist in the rootfs for the mount to attach, and
	// the working directory for the process to start; worker creates them
	// through the mounted overlay (they land in the actor's upper).
	var extraDirs []string
	for _, vm := range volumeMounts {
		extraDirs = append(extraDirs, vm.GetMountPath())
	}
	if cwd != "/" {
		extraDirs = append(extraDirs, cwd)
	}
	if err := imagecache.WriteSpec(bundlePath, &imagecache.OverlaySpec{
		ImageDigest:  img.Digest.String(),
		ImageRef:     ref,
		HolderID:     img.HolderID,
		AuthKey:      img.AuthKey,
		LowerDirs:    img.LowerDirs(),
		StoreLayers:  img.LayerDirs,
		ExtraDirs:    extraDirs,
		ImageVolumes: imageVolumes,
	}); err != nil {
		return nil, "", fmt.Errorf("while writing overlay spec: %w", err)
	}
	if img.HolderID != "" {
		images.holders.forget(img.HolderID)
	}
	for _, v := range imageVolumes {
		if v.HolderID != "" {
			images.holders.forget(v.HolderID)
		}
	}
	return img, cwd, nil
}

// resolveCwd reads the image's WORKDIR; none means "/". The OCI spec requires
// an absolute path.
func resolveCwd(imageCfg *v1.Config) (string, error) {
	if imageCfg == nil || imageCfg.WorkingDir == "" {
		return "/", nil
	}
	if !path.IsAbs(imageCfg.WorkingDir) {
		return "", fmt.Errorf("image WorkingDir %q is not absolute", imageCfg.WorkingDir)
	}
	return path.Clean(imageCfg.WorkingDir), nil
}

// resolveImageVolumes resolves the image behind every image-typed volume this
// container mounts and returns what the overlay spec needs to compose each. On
// failure, the provider holders it added are removed.
func resolveImageVolumes(ctx context.Context, images imageSource, actorUID, containerName string, volumes []*ateletpb.Volume, volumeMounts []*ateletpb.VolumeMount) ([]imagecache.ImageVolumeOverlay, error) {
	mounted := make(map[string]bool, len(volumeMounts))
	for _, vm := range volumeMounts {
		mounted[vm.GetName()] = true
	}

	var wanted []*ateletpb.Volume
	for _, vol := range volumes {
		if vol.GetImage() == nil || !mounted[vol.GetName()] {
			continue
		}
		wanted = append(wanted, vol)
	}

	// Resolve the volumes concurrently; each entry lands at its own index so
	// the spec order stays the template order.
	out := make([]imagecache.ImageVolumeOverlay, len(wanted))
	g, gctx := errgroup.WithContext(ctx)
	for i, vol := range wanted {
		g.Go(func() error {
			volRef := vol.GetImage().GetReference()
			img, err := images.ensure(gctx, volRef, providerHolderID(actorUID, containerName, vol.GetName()))
			if err != nil {
				return fmt.Errorf("while resolving image %q for volume %q: %w", volRef, vol.GetName(), err)
			}
			out[i] = imagecache.ImageVolumeOverlay{
				Name:        vol.GetName(),
				ImageDigest: img.Digest.String(),
				ImageRef:    volRef,
				HolderID:    img.HolderID,
				AuthKey:     img.AuthKey,
				LowerDirs:   img.LowerDirs(),
				StoreLayers: img.LayerDirs,
			}
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		for _, v := range out {
			if v.HolderID != "" {
				images.release(ctx, v.HolderID)
			}
		}
		return nil, err
	}
	return out, nil
}

// resolveActorEnv computes the final container environment from the image's ENV
// and the ActorTemplate env, with the template taking precedence. Duplicate keys
// are removed in favor of template env > image env, and a default PATH stands in
// when neither source sets one.
func resolveActorEnv(imageCfg *v1.Config, templateEnv []string) []string {
	var imageEnv []string
	if imageCfg != nil {
		imageEnv = imageCfg.Env
	}

	seen := make(map[string]struct{})
	var out []string
	add := func(entries ...string) {
		for _, e := range entries {
			key, _, _ := strings.Cut(e, "=")
			if key == "" {
				continue
			}
			if _, ok := seen[key]; ok {
				continue
			}
			seen[key] = struct{}{}
			out = append(out, e)
		}
	}

	add(templateEnv...)
	add(imageEnv...)
	add("PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin")
	return out
}

// resolveProcessArgs computes the final process argv for a container,
// following Kubernetes Pod semantics: setting command overrides both the
// image's ENTRYPOINT and its CMD (CMD is dropped, not appended), while
// setting only args overrides just the image's CMD.
func resolveProcessArgs(imageCfg *v1.Config, command, args []string) ([]string, error) {
	var entrypoint, cmd []string
	if imageCfg != nil {
		entrypoint = imageCfg.Entrypoint
		cmd = imageCfg.Cmd
	}
	if len(command) > 0 {
		entrypoint = command
		cmd = nil
	}
	if len(args) > 0 {
		cmd = args
	}

	argv := make([]string, 0, len(entrypoint)+len(cmd))
	argv = append(argv, entrypoint...)
	argv = append(argv, cmd...)
	if len(argv) == 0 {
		return nil, fmt.Errorf("no command specified: image defines neither ENTRYPOINT nor CMD and the container sets neither command nor args")
	}
	return argv, nil
}

// resolveImageUser resolves the container's process identity from the image's
// USER and securityContext. The image's /etc/passwd and /etc/group, either of
// which may be absent, are read only to resolve the image's USER.
func resolveImageUser(img *imagecache.Image, securityContext *ateletpb.SecurityContext) (*ateworkerpb.ProcessUser, error) {
	var passwd, group io.Reader
	if img.Config.User != "" && (securityContext == nil || securityContext.RunAsUser == nil) {
		var err error
		if passwd, err = readOptionalImageFile(img, "etc/passwd"); err != nil {
			return nil, err
		}
		if group, err = readOptionalImageFile(img, "etc/group"); err != nil {
			return nil, err
		}
	}
	return resolveUser(img.Config.User, securityContext, passwd, group)
}

// readOptionalImageFile returns a nil reader for a file the image lacks.
func readOptionalImageFile(img *imagecache.Image, name string) (io.Reader, error) {
	b, err := img.ReadFile(name)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return bytes.NewReader(b), nil
}

// resolveUser returns the process identity. securityContext's run_as_user and
// run_as_group, which validation requires together, replace the image's USER.
// Otherwise the image's USER follows Docker's rules for "user[:group]":
// numeric ids as is, a bare uid with its login group from passwd (gid 0
// without an entry), names looked up or an error, group memberships as
// supplementary groups. Once securityContext sets any of run_as_user,
// run_as_group or supplemental_groups, the supplementary groups are only
// supplemental_groups, as with the Kubernetes Strict policy. Ids are bounded to
// int32. A nil reader means the image lacks the file. No USER and no security
// settings is root, reported as nil.
func resolveUser(imageUser string, securityContext *ateletpb.SecurityContext, passwd, group io.Reader) (*ateworkerpb.ProcessUser, error) {
	var identity *ateworkerpb.ProcessUser
	switch {
	case securityContext != nil && securityContext.RunAsUser != nil:
		identity = &ateworkerpb.ProcessUser{Uid: uint32(securityContext.GetRunAsUser()), Gid: uint32(securityContext.GetRunAsGroup())}
	case imageUser != "":
		if strings.Count(imageUser, ":") > 1 {
			return nil, fmt.Errorf("image User %q: want user[:group]", imageUser)
		}
		u, err := user.GetExecUser(imageUser, nil, passwd, group)
		if err != nil {
			return nil, fmt.Errorf("image User %q: %w", imageUser, err)
		}
		identity = &ateworkerpb.ProcessUser{Uid: uint32(u.Uid), Gid: uint32(u.Gid)}
		if len(securityContext.GetSupplementalGroups()) == 0 {
			for _, gid := range u.Sgids {
				identity.AdditionalGids = append(identity.AdditionalGids, uint32(gid))
			}
		}
	}
	if groups := securityContext.GetSupplementalGroups(); len(groups) > 0 {
		if identity == nil {
			identity = &ateworkerpb.ProcessUser{}
		}
		for _, gid := range groups {
			if id := uint32(gid); id != identity.Gid && !slices.Contains(identity.AdditionalGids, id) {
				identity.AdditionalGids = append(identity.AdditionalGids, id)
			}
		}
	}
	return identity, nil
}
