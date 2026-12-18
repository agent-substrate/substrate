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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"syscall"
	"time"

	imageprovider "go.ate.dev/substrate/api/imageprovider/v1"
	"go.ate.dev/substrate/internal/imageprovider/client"
	"github.com/google/go-containerregistry/pkg/v1/remote/transport"
)

const (
	// listableMaxInterval caps the backoff between listability checks.
	listableMaxInterval = 50 * time.Millisecond

	// rootfsDir is where the driver mounts the overlay of an image's layers
	// in its work dir.
	rootfsDir = "rootfs"
)

// ErrHolderConflict reports a holder ID that exists with another image
// reference, form or auth key.
var ErrHolderConflict = client.ErrHolderConflict

// ErrClosed reports a call after Close.
var ErrClosed = errors.New("driver is closed")

// stoppingLocked reports whether the driver adds no new holders.
func (d *Driver) stoppingLocked() bool {
	return d.closed
}

// PrepareImage resolves req.ImageRef, mounts the image, bind-mounts its root
// filesystem under mountRoot, and adds the holder req.HolderID under
// mountRoot on it. The driver serves only IMAGE_FORM_ROOTFS; direct callers
// may leave req.Form as IMAGE_FORM_UNSPECIFIED for IMAGE_FORM_ROOTFS.
// References in the same repository that resolve to one digest share one
// image. If the driver already has the holder with the same image reference,
// form and auth key, it returns the image again without adding another, and
// keeps the higher of the two sequences. Concurrent calls for one image share
// a single preparation.
//
// The driver reads the image with the credentials that SetCredentials set
// for req.AuthKey under mountRoot, or anonymously when req.AuthKey is empty.
// A mounted image is reused, but the first call with an auth key under
// mountRoot (or after its credentials change) resolves the image with its
// credentials first, so the registry decides who gets the image. Only an
// image that PrepareImage mounts now gets the credentials.
//
// It returns ErrHolderConflict when the holder exists with another image
// reference, form or auth key, ErrClosed after Close, an error wrapping
// client.ErrCredentialsRequired when the driver holds no credentials for
// req.AuthKey, one wrapping client.ErrCredentialsRejected when the registry
// rejects them, and one wrapping client.ErrNotSupported when the driver does
// not serve mountRoot or req.Form, the provider declines the image, or the
// driver is shutting down.
// preparePlan holds the resolved metadata and credential state for one
// PrepareImage call.
type preparePlan struct {
	ref      string
	imageKey string
	meta     *resolvedImageMeta
	auth     *client.AuthConfig
	authGen  int64
	checked  bool
	pinned   bool
}

func (d *Driver) PrepareImage(ctx context.Context, mountRoot string, req *client.PrepareRequest) (*client.PrepareResult, error) {
	if req == nil || req.ImageRef == "" {
		return nil, errors.New("image reference is required")
	}
	if req.HolderID == "" {
		return nil, errors.New("holder ID is required")
	}
	if mountRoot == "" {
		return nil, errors.New("mount root is required")
	}
	if !d.servedRoots[mountRoot] {
		return nil, fmt.Errorf("mount root %s is not served: %w", mountRoot, client.ErrNotSupported)
	}
	key := holderKey{mountRoot: mountRoot, holderID: req.HolderID}
	scope := authScope{mountRoot: mountRoot, authKey: req.AuthKey}
	holder := holderInfo{imageRef: req.ImageRef, authKey: req.AuthKey, sequence: req.Sequence}

	plan, err := d.resolveForPrepare(ctx, mountRoot, key, scope, req, holder)
	if err != nil {
		return nil, err
	}
	holder.imageKey = plan.imageKey

	d.mu.Lock()
	res, warm, held, op, err := d.acquireImageSlotLocked(ctx, mountRoot, key, scope, &holder, plan)
	d.mu.Unlock()
	if err != nil || res != nil {
		return res, err
	}

	if warm != nil {
		err = d.bindRootfs(warm.workDir, warm.rootfs, mountRoot)
	} else {
		err = d.prepareImageCold(ctx, mountRoot, plan.ref, plan.meta, plan.auth)
	}

	d.mu.Lock()
	res, err = d.completePrepareLocked(mountRoot, key, scope, holder, plan, warm, held, op, err)
	d.mu.Unlock()
	return res, err
}

// pinnedImageMetaLocked returns the mounted image key and metadata for an
// existing holder so retries stay pinned if the image's tag moves.
func (d *Driver) pinnedImageMetaLocked(key holderKey) (string, *resolvedImageMeta) {
	held, ok := d.holders[key]
	if !ok {
		return "", nil
	}
	img := d.images[held.imageKey]
	if img == nil || img.meta == nil {
		return "", nil
	}
	return held.imageKey, img.meta
}

// resolveForPrepare validates the holder and credentials, checks cached or
// pinned metadata, and resolves the image from the registry when needed.
func (d *Driver) resolveForPrepare(ctx context.Context, mountRoot string, key holderKey, scope authScope, req *client.PrepareRequest, holder holderInfo) (*preparePlan, error) {
	ref := req.ImageRef
	plan := &preparePlan{ref: ref}

	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return nil, ErrClosed
	}
	if req.Form != imageprovider.ImageForm_IMAGE_FORM_UNSPECIFIED && req.Form != imageprovider.ImageForm_IMAGE_FORM_ROOTFS {
		if _, ok := d.holders[key]; ok {
			d.mu.Unlock()
			return nil, fmt.Errorf("holder %q exists in form %v: %w", key.holderID, imageprovider.ImageForm_IMAGE_FORM_ROOTFS, ErrHolderConflict)
		}
		d.mu.Unlock()
		return nil, fmt.Errorf("form %v is not supported: %w", req.Form, client.ErrNotSupported)
	}
	if err := d.checkHolderLocked(key, holder); err != nil {
		d.mu.Unlock()
		return nil, err
	}
	if req.AuthKey != "" {
		c := d.credsLocked(scope)
		if c == nil {
			d.mu.Unlock()
			return nil, fmt.Errorf("auth key %q under %s: %w", req.AuthKey, mountRoot, client.ErrCredentialsRequired)
		}
		plan.auth = c.auth
		plan.authGen = c.generation
	}
	if _, existing := d.pinnedImageMetaLocked(key); existing != nil {
		plan.meta = existing
		plan.checked = true
		plan.pinned = true
	} else if meta := d.resolvedMeta[ref]; meta != nil {
		plan.meta = meta
		ak := accessKey{mountRoot: mountRoot, authKey: req.AuthKey, imageKey: CanonicalImageRef(ref, meta.digest)}
		if checkedGen, ok := d.checked[ak]; ok && (req.AuthKey == "" || checkedGen == plan.authGen) {
			plan.checked = true
		}
	}
	d.mu.Unlock()

	if !plan.checked {
		// Resolve with the auth key's credentials, so a cached image is
		// served only to auth keys the registry accepts.
		meta, err := d.resolveImage(ctx, ref, plan.auth)
		if err != nil {
			return nil, err
		}
		plan.meta = meta
	}
	plan.imageKey = CanonicalImageRef(ref, plan.meta.digest)
	return plan, nil
}

// acquireImageSlotLocked waits for any in-flight operation on plan.imageKey,
// checks warm layers, and either returns an immediate warm hit or claims an
// imageOp for a warm bind or cold prepare. Caller holds d.mu.
func (d *Driver) acquireImageSlotLocked(ctx context.Context, mountRoot string, key holderKey, scope authScope, holder *holderInfo, plan *preparePlan) (res *client.PrepareResult, warm *mountedImage, held bool, op *imageOp, err error) {
	var statted *mountedImage
	exist := false
	for {
		if d.closed {
			return nil, nil, false, nil, ErrClosed
		}
		if d.stoppingLocked() {
			return nil, nil, false, nil, fmt.Errorf("plugin is shutting down: %w", client.ErrNotSupported)
		}
		if err := d.checkHolderLocked(key, *holder); err != nil {
			return nil, nil, false, nil, err
		}
		if pinnedKey, existing := d.pinnedImageMetaLocked(key); existing != nil && pinnedKey != plan.imageKey {
			plan.meta = existing
			plan.imageKey = pinnedKey
			holder.imageKey = pinnedKey
			plan.checked = true
			plan.pinned = true
			statted = nil
			exist = false
			continue
		}
		if active, ok := d.ops[plan.imageKey]; ok {
			d.mu.Unlock()
			select {
			case <-active.done:
			case <-ctx.Done():
				d.mu.Lock()
				return nil, nil, false, nil, ctx.Err()
			}
			d.mu.Lock()
			if active.err != nil {
				// A failure with other credentials or an older generation may
				// not apply to this caller, so it retries with its own, unless
				// the image itself (not the caller's credentials) is not
				// supported.
				imageDecline := errors.Is(active.err, client.ErrNotSupported) && !errors.Is(active.err, ErrCredentialsNotSupported)
				curGen := plan.authGen
				if c := d.creds[scope]; scope.authKey != "" && c != nil {
					curGen = c.generation
				}
				sameCreds := active.mountRoot == mountRoot && active.authKey == scope.authKey &&
					(scope.authKey == "" || (active.authGen == plan.authGen && curGen == active.authGen))
				if imageDecline || sameCreds {
					return nil, nil, false, nil, active.err
				}
			}
			continue
		}
		if img, ok := d.images[plan.imageKey]; ok && !img.evicted && img.meta != nil && img.meta.config != nil {
			if img != statted {
				// Stat the layers without d.mu, since a provider's mount
				// can hang, then check the image again.
				layers := slices.Clone(img.layers)
				d.mu.Unlock()
				ok, statErr := d.checkLayers(layers)
				d.mu.Lock()
				if statErr != nil {
					return nil, nil, false, nil, fmt.Errorf("checking layers of image %s: %w", plan.ref, statErr)
				}
				statted, exist = img, ok
				continue
			}
			if exist {
				if !img.bindRoots[mountRoot] {
					warm = img
					break
				}
				d.recordResolvedLocked(scope, plan)
				return d.addHolderLocked(img, key, *holder), nil, false, nil, nil
			}
			stopIdleTimer(img)
			slog.WarnContext(ctx, "Layers of a held image are missing; preparing it again",
				slog.String("provider", d.name),
				slog.String("image", plan.ref),
				slog.String("digest", plan.meta.digest))
		}
		break
	}
	// Keep the holder while the image is prepared, so a reconcile keeps it.
	var prev holderInfo
	prev, held = d.holders[key]
	if held {
		holder.sequence = max(holder.sequence, prev.sequence)
	}
	d.holders[key] = *holder
	if c := d.creds[scope]; warm == nil && plan.auth != nil && c != nil {
		// A SetCredentials since the lookup found no holder to give its
		// credentials to, so the mount gets them.
		plan.auth = c.auth
		plan.authGen = c.generation
	}
	op = d.beginOpLocked(plan.imageKey)
	if warm == nil {
		op.mountRoot, op.authKey, op.authGen = mountRoot, scope.authKey, plan.authGen
	}
	return nil, warm, held, op, nil
}

// completePrepareLocked commits or rolls back the provisional holder after a
// warm bind or cold prepare finishes and releases the imageOp barrier.
func (d *Driver) completePrepareLocked(mountRoot string, key holderKey, scope authScope, holder holderInfo, plan *preparePlan, warm *mountedImage, held bool, op *imageOp, err error) (*client.PrepareResult, error) {
	if d.closed {
		if !held && d.holders[key] == holder {
			delete(d.holders, key)
		}
		d.endOpLocked(plan.imageKey, op)
		return nil, ErrClosed
	}
	var res *client.PrepareResult
	if err == nil {
		img := d.images[plan.imageKey]
		img.bindRoots[mountRoot] = true
		d.recordResolvedLocked(scope, plan)
		res = d.addHolderLocked(img, key, holder)
	} else if !held && d.holders[key] == holder {
		delete(d.holders, key)
		d.touchCredsLocked(scope)
	}
	if warm == nil {
		if err != nil {
			// A moved tag resolves again on the next call.
			d.forgetResolvedLocked(plan.imageKey)
		}
		// Calls waiting for this operation fail with it, unless this caller
		// gave up, which they retry. A failed bind under one mount root
		// does not fail the others.
		if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			op.err = err
		}
	}
	d.endOpLocked(plan.imageKey, op)
	return res, err
}

// checkHolderLocked returns ErrHolderConflict if the driver has the holder
// key with another image reference or auth key than holder.
func (d *Driver) checkHolderLocked(key holderKey, holder holderInfo) error {
	held, ok := d.holders[key]
	if !ok || (held.imageRef == holder.imageRef && held.authKey == holder.authKey) {
		return nil
	}
	return fmt.Errorf("holder %q exists for image %s with auth key %q: %w", key.holderID, held.imageRef, held.authKey, ErrHolderConflict)
}

// resolveImage resolves ref with auth. It returns an error wrapping
// client.ErrCredentialsRejected when the registry answers 401 or 403.
func (d *Driver) resolveImage(ctx context.Context, ref string, auth *client.AuthConfig) (*resolvedImageMeta, error) {
	digest, cfg, diffIDs, layerDigests, err := d.imageResolver(ctx, ref, auth)
	var terr *transport.Error
	if errors.As(err, &terr) && (terr.StatusCode == http.StatusUnauthorized || terr.StatusCode == http.StatusForbidden) {
		if auth == nil {
			// There are no credentials to reject, so the caller pulls
			// the image itself.
			return nil, fmt.Errorf("resolving image %s anonymously: %v: %w", ref, err, client.ErrNotSupported)
		}
		return nil, fmt.Errorf("resolving image %s: %v: %w", ref, err, client.ErrCredentialsRejected)
	}
	if err != nil {
		return nil, fmt.Errorf("resolving image %s: %w", ref, err)
	}
	if digest == "" || cfg == nil {
		return nil, fmt.Errorf("resolving image %s: no digest or image config", ref)
	}
	if len(diffIDs) == 0 {
		return nil, fmt.Errorf("image %s has no layers", ref)
	}
	return &resolvedImageMeta{digest: digest, config: cfg, diffIDs: diffIDs, layerDigests: layerDigests}, nil
}

// recordResolvedLocked caches plan.meta and the verified credential generation
// once an image is mounted or reused.
func (d *Driver) recordResolvedLocked(scope authScope, plan *preparePlan) {
	if !plan.pinned && (d.resolvedMeta[plan.ref] == nil || !plan.checked) {
		d.resolvedMeta[plan.ref] = plan.meta
	}
	if !plan.checked {
		if scope.authKey == "" {
			d.checked[accessKey{mountRoot: scope.mountRoot, imageKey: plan.imageKey}] = 0
		} else if c := d.creds[scope]; c != nil && c.generation == plan.authGen {
			d.checked[accessKey{mountRoot: scope.mountRoot, authKey: scope.authKey, imageKey: plan.imageKey}] = c.generation
		}
	}
}

// addHolderLocked adds the holder key on a mounted image that is
// bind-mounted under key.mountRoot.
func (d *Driver) addHolderLocked(img *mountedImage, key holderKey, holder holderInfo) *client.PrepareResult {
	stopIdleTimer(img)
	if prev, ok := d.holders[key]; ok {
		holder.sequence = max(holder.sequence, prev.sequence)
	}
	d.holders[key] = holder
	return &client.PrepareResult{
		Form:         imageprovider.ImageForm_IMAGE_FORM_ROOTFS,
		ImageDigest:  img.meta.digest,
		Config:       img.meta.config.DeepCopy(),
		Rootfs:       &client.Rootfs{Dir: d.bindDir(key.mountRoot, img.workDir)},
		ProviderName: d.name,
	}
}

// holderCountLocked returns the number of holders on the image imageKey.
func (d *Driver) holderCountLocked(imageKey string) int {
	n := 0
	for _, h := range d.holders {
		if h.imageKey == imageKey {
			n++
		}
	}
	return n
}

// rootHolderCountLocked returns the number of holders on the image imageKey
// under mountRoot.
func (d *Driver) rootHolderCountLocked(mountRoot, imageKey string) int {
	n := 0
	for k, h := range d.holders {
		if h.imageKey == imageKey && k.mountRoot == mountRoot {
			n++
		}
	}
	return n
}

// inUseLocked reports whether img has holders. Its teardown unmounts the
// bind mounts left from a failed unbind.
func (d *Driver) inUseLocked(img *mountedImage) bool {
	return d.holderCountLocked(img.key) > 0
}

func stopIdleTimer(img *mountedImage) {
	if img.idleTimer != nil {
		img.idleTimer.Stop()
		img.idleTimer = nil
	}
}

// checkLayers reports whether every layer's mount directory still exists. It
// treats missing paths and disconnected FUSE endpoints (ENOTCONN) as gone,
// and returns any other stat error.
func (d *Driver) checkLayers(layers []string) (bool, error) {
	if len(layers) == 0 {
		return false, nil
	}
	for _, l := range layers {
		if _, err := d.stat(l); errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ENOTCONN) {
			return false, nil
		} else if err != nil {
			return false, err
		}
	}
	return true, nil
}

// rootList returns the mount roots in roots, sorted.
func rootList(roots map[string]bool) []string {
	list := make([]string, 0, len(roots))
	for r := range roots {
		list = append(list, r)
	}
	slices.Sort(list)
	return list
}

// imageWorkDir returns the work dir of the image imageKey.
func (d *Driver) imageWorkDir(imageKey string) string {
	return filepath.Join(d.workDir, SanitizePathKey(imageKey))
}

// bindDir returns where the driver bind-mounts the root filesystem of the
// image with work dir workDir under mountRoot. It depends only on mountRoot
// and the image key.
func (d *Driver) bindDir(mountRoot, workDir string) string {
	return filepath.Join(mountRoot, d.name, filepath.Base(workDir))
}

// imageRootfs returns the root filesystem of an image with work dir workDir
// and layers mounted at layers.
func imageRootfs(workDir string, layers []string) string {
	if len(layers) == 1 {
		return layers[0]
	}
	return filepath.Join(workDir, rootfsDir)
}

// mountRootfs mounts a read-only overlay of layers, bottom first, at the
// image's rootfs in workDir. A single layer needs no overlay.
func (d *Driver) mountRootfs(workDir string, layers []string) error {
	if len(layers) < 2 {
		return nil
	}
	lower := make([]string, len(layers))
	for i, l := range layers {
		// overlayfs lists the top layer first.
		lower[len(layers)-1-i] = l
	}
	target := filepath.Join(workDir, rootfsDir)
	if err := d.mounter.Unmount(target); err != nil {
		return fmt.Errorf("clearing existing overlay at %s: %w", target, err)
	}
	if err := os.MkdirAll(target, 0o755); err != nil {
		return fmt.Errorf("creating rootfs directory: %w", err)
	}
	return d.mounter.MountOverlay(lower, target)
}

// bindRootfs bind-mounts rootfs read-only under mountRoot.
func (d *Driver) bindRootfs(workDir, rootfs, mountRoot string) error {
	dir := d.bindDir(mountRoot, workDir)
	if err := d.mounter.Unmount(dir); err != nil {
		return fmt.Errorf("unmounting the old bind mount under %s: %w", mountRoot, err)
	}
	err := os.MkdirAll(dir, 0o755)
	if err == nil {
		if err = d.mounter.BindReadOnly(rootfs, dir); err != nil {
			err = errors.Join(err, os.Remove(dir))
		}
	}
	if err != nil {
		return fmt.Errorf("bind-mounting the image under %s: %w", mountRoot, err)
	}
	return nil
}

// unmountDir unmounts dir and removes it.
func (d *Driver) unmountDir(dir string) error {
	if err := d.mounter.Unmount(dir); err != nil {
		return err
	}
	if err := os.Remove(dir); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("removing %s: %w", dir, err)
	}
	return nil
}

// unmountImage unmounts the image's bind mounts under roots and its overlay.
func (d *Driver) unmountImage(workDir string, roots []string) error {
	var errs []error
	for _, r := range roots {
		errs = append(errs, d.unmountDir(d.bindDir(r, workDir)))
	}
	errs = append(errs, d.mounter.Unmount(filepath.Join(workDir, rootfsDir)))
	return errors.Join(errs...)
}

// prepareImageCold mounts the image that ref resolved to as meta, and
// bind-mounts it under mountRoot and under the other mount roots with holders
// on it.
func (d *Driver) prepareImageCold(ctx context.Context, mountRoot, ref string, meta *resolvedImageMeta, auth *client.AuthConfig) error {
	start := time.Now()
	digest := meta.digest
	imageKey := CanonicalImageRef(ref, digest)

	d.mu.Lock()
	prev := d.images[imageKey]
	// roots are the mount roots to bind the image under: mountRoot, and
	// those with holders on a previous mount of the image.
	roots := []string{mountRoot}
	var prevRoots []string
	if prev != nil {
		prevRoots = rootList(prev.bindRoots)
		for _, r := range prevRoots {
			if r != mountRoot && d.servedRoots[r] && d.rootHolderCountLocked(r, imageKey) > 0 {
				roots = append(roots, r)
			}
		}
	}
	d.mu.Unlock()
	imageWorkDir := d.imageWorkDir(imageKey)
	if prev != nil {
		// The previous mount lost its layers. Its overlay and bind mounts
		// are in the way of the new ones.
		if err := d.unmountImage(imageWorkDir, prevRoots); err != nil {
			return fmt.Errorf("unmounting image %s: %w", digest, err)
		}
	}

	env := &MountEnv{
		ImageRef:     ref,
		CanonicalRef: imageKey,
		ImageDigest:  digest,
		ImageWorkDir: imageWorkDir,
		AuthConfig:   auth,
		ChainInfos:   ComputeChainIDs(meta.diffIDs),
		LayerDigests: meta.layerDigests,
	}

	mounted, err := d.layerMounter(ctx, env)
	if err != nil {
		d.teardownWorkDir(context.WithoutCancel(ctx), imageWorkDir, nil, nil)
		if prev != nil {
			d.forgetImage(context.WithoutCancel(ctx), prev)
		}
		return err
	}
	rollback := func(roots []string) {
		d.teardownWorkDir(context.WithoutCancel(ctx), imageWorkDir, mounted, roots)
		if prev != nil {
			// The teardown removed the previous mount's work dir too.
			d.forgetImage(context.WithoutCancel(ctx), prev)
		}
	}
	if mounted == nil || len(mounted.MountDirs) == 0 {
		rollback(nil)
		return fmt.Errorf("provider %s mounted no layers for %s", d.name, ref)
	}
	if len(mounted.ProviderState) > 0 && !json.Valid(mounted.ProviderState) {
		mounted.ProviderState = nil
		rollback(nil)
		return fmt.Errorf("provider %s returned invalid provider state JSON for %s", d.name, ref)
	}
	layerDirs, err := d.waitListable(ctx, mounted.MountDirs)
	if err != nil {
		rollback(nil)
		return err
	}
	if err := os.MkdirAll(imageWorkDir, 0o755); err != nil {
		rollback(nil)
		return fmt.Errorf("creating image work directory: %w", err)
	}
	if err := d.mountRootfs(imageWorkDir, layerDirs); err != nil {
		rollback(nil)
		return err
	}
	rootfs := imageRootfs(imageWorkDir, layerDirs)
	bindRoots := make(map[string]bool)
	for _, r := range roots {
		if err := d.bindRootfs(imageWorkDir, rootfs, r); err != nil {
			rollback(rootList(bindRoots))
			return err
		}
		bindRoots[r] = true
	}

	d.mu.Lock()
	var staleState json.RawMessage
	if prev, ok := d.images[imageKey]; ok {
		// The previous mount lost its layers. Its holders move to this one.
		stopIdleTimer(prev)
		prev.evicted = true
		staleState = prev.providerState
	}
	d.images[imageKey] = &mountedImage{
		key:           imageKey,
		imageRef:      ref,
		meta:          meta,
		providerState: bytes.Clone(mounted.ProviderState),
		layers:        layerDirs,
		workDir:       imageWorkDir,
		rootfs:        rootfs,
		bindRoots:     bindRoots,
	}
	d.mu.Unlock()

	d.runCleanupHook(context.WithoutCancel(ctx), staleState)

	slog.InfoContext(ctx, "Prepared image",
		slog.String("provider", d.name),
		slog.String("image", ref),
		slog.String("digest", digest),
		slog.Int("layers", len(layerDirs)),
		slog.Duration("duration", time.Since(start)))
	return nil
}

// waitListable waits for each mount dir to become listable and returns them,
// bottom-most first.
func (d *Driver) waitListable(ctx context.Context, mountDirs []string) ([]string, error) {
	errs := make([]error, len(mountDirs))
	if i := slices.Index(mountDirs, ""); i >= 0 {
		return nil, fmt.Errorf("empty mount directory for layer %d", i)
	}
	var wg sync.WaitGroup
	for i, mountDir := range mountDirs {
		wg.Go(func() {
			if err := d.probeListable(ctx, mountDir); err != nil {
				errs[i] = fmt.Errorf("layer %d: %w", i, err)
			}
		})
	}
	wg.Wait()
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	return slices.Clone(mountDirs), nil
}

// probeListable waits until mountDir can be listed. A new FUSE or kernel
// mount can take a moment to show up in this mount namespace, so it polls
// with a short backoff.
func (d *Driver) probeListable(ctx context.Context, mountDir string) error {
	if d.listableTimeout <= 0 {
		return nil
	}
	deadline := time.Now().Add(d.listableTimeout)
	interval := 2 * time.Millisecond
	for {
		_, err := os.ReadDir(mountDir)
		if err == nil {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("mount %q not listable within %s: %w", mountDir, d.listableTimeout, err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(interval):
		}
		interval = min(2*interval, listableMaxInterval)
	}
}

// ReleaseImage releases the holder req.HolderID under mountRoot. When the
// image's last holder under mountRoot goes, it unmounts the image from
// mountRoot. When the image's last holder goes, the image stays mounted for
// the idle TTL, or is unmounted right away when the TTL is zero or the
// driver is shutting down. Removing a holder the driver does not have does
// nothing. It returns ErrClosed after Close.
func (d *Driver) ReleaseImage(ctx context.Context, mountRoot string, req *client.ReleaseRequest) error {
	if req == nil || req.HolderID == "" {
		return errors.New("holder ID is required")
	}
	if mountRoot == "" {
		return errors.New("mount root is required")
	}
	key := holderKey{mountRoot: mountRoot, holderID: req.HolderID}

	d.mu.Lock()
	var img *mountedImage
	for {
		if d.closed {
			d.mu.Unlock()
			return ErrClosed
		}
		holder, ok := d.holders[key]
		if !ok {
			d.mu.Unlock()
			return nil
		}
		if op, ok := d.ops[holder.imageKey]; ok {
			d.mu.Unlock()
			select {
			case <-op.done:
			case <-ctx.Done():
				return ctx.Err()
			}
			d.mu.Lock()
			continue
		}
		img = d.images[holder.imageKey]
		if img == nil {
			// The image is gone. The holder is gone.
			delete(d.holders, key)
			d.touchCredsLocked(authScope{mountRoot: mountRoot, authKey: holder.authKey})
			d.forgetResolvedLocked(holder.imageKey)
			d.mu.Unlock()
			return nil
		}
		delete(d.holders, key)
		d.touchCredsLocked(authScope{mountRoot: mountRoot, authKey: holder.authKey})
		if img.bindRoots[mountRoot] && d.rootHolderCountLocked(mountRoot, img.key) == 0 {
			d.unbindLocked(ctx, img, mountRoot)
		}
		if d.closed {
			d.mu.Unlock()
			return ErrClosed
		}
		if d.inUseLocked(img) {
			d.mu.Unlock()
			return nil
		}
		if d.idleTTL > 0 {
			stopIdleTimer(img)
			idle := img
			img.idleTimer = time.AfterFunc(d.idleTTL, func() {
				d.evictIdleImage(idle)
			})
			d.mu.Unlock()
			return nil
		}
		break
	}
	op := d.beginImageTeardownLocked(img)
	d.mu.Unlock()
	d.finishImageTeardown(ctx, img, op)
	return nil
}

// beginOpLocked marks the image imageKey busy, so other calls for it wait for
// endOpLocked.
func (d *Driver) beginOpLocked(imageKey string) *imageOp {
	op := &imageOp{done: make(chan struct{})}
	d.ops[imageKey] = op
	return op
}

// endOpLocked ends an operation from beginOpLocked.
func (d *Driver) endOpLocked(imageKey string, op *imageOp) {
	if d.ops[imageKey] == op {
		delete(d.ops, imageKey)
	}
	close(op.done)
}

// unbindLocked unmounts img from mountRoot. It releases d.mu while it
// unmounts, holding the image's operation barrier.
func (d *Driver) unbindLocked(ctx context.Context, img *mountedImage, mountRoot string) {
	op := d.beginOpLocked(img.key)
	d.mu.Unlock()
	err := d.unmountDir(d.bindDir(mountRoot, img.workDir))
	d.mu.Lock()
	if err != nil {
		slog.WarnContext(ctx, "Failed to unmount an image from a mount root",
			slog.String("provider", d.name),
			slog.String("digest", img.meta.digest),
			slog.String("mountRoot", mountRoot),
			slog.Any("err", err))
	} else {
		delete(img.bindRoots, mountRoot)
	}
	d.endOpLocked(img.key, op)
}

// beginImageTeardownLocked removes img from the driver and marks it busy, so
// PrepareImage and ReleaseImage wait for the teardown.
func (d *Driver) beginImageTeardownLocked(img *mountedImage) *imageOp {
	img.evicted = true
	stopIdleTimer(img)
	if d.images[img.key] == img {
		delete(d.images, img.key)
	}
	return d.beginOpLocked(img.key)
}

// finishImageTeardown unmounts img and releases its provider state and work dir.
func (d *Driver) finishImageTeardown(ctx context.Context, img *mountedImage, op *imageOp) {
	d.teardownWorkDir(context.WithoutCancel(ctx), img.workDir, &MountedLayers{ProviderState: img.providerState}, rootList(img.bindRoots))

	d.mu.Lock()
	defer d.mu.Unlock()
	d.forgetResolvedLocked(img.key)
	d.endOpLocked(img.key, op)
}

// runCleanupHook invokes d.cleanupHook when both hook and state are non-empty.
func (d *Driver) runCleanupHook(ctx context.Context, state json.RawMessage) {
	if d.cleanupHook == nil || len(state) == 0 {
		return
	}
	d.cleanupHook(ctx, state)
}

// forgetResolvedLocked drops the cached resolutions to the image imageKey and
// the auth keys checked for it, once the driver has no image or holder for
// it, so a moved tag resolves again.
func (d *Driver) forgetResolvedLocked(imageKey string) {
	if d.images[imageKey] != nil || d.holderCountLocked(imageKey) > 0 {
		return
	}
	maps.DeleteFunc(d.resolvedMeta, func(ref string, m *resolvedImageMeta) bool { return CanonicalImageRef(ref, m.digest) == imageKey })
	maps.DeleteFunc(d.checked, func(k accessKey, _ int64) bool { return k.imageKey == imageKey })
}

// teardownWorkDir unmounts the image's bind mounts under roots and its
// overlay, runs CleanupHook and OnAbort for mounted, and removes workDir. It
// leaves everything else in place if an unmount fails.
func (d *Driver) teardownWorkDir(ctx context.Context, workDir string, mounted *MountedLayers, roots []string) {
	if err := d.unmountImage(workDir, roots); err != nil {
		slog.ErrorContext(ctx, "Failed to unmount an image; leaving its work dir",
			slog.String("provider", d.name),
			slog.String("workDir", workDir),
			slog.Any("err", err))
		return
	}
	if mounted != nil {
		d.runCleanupHook(ctx, mounted.ProviderState)
		if mounted.OnAbort != nil {
			mounted.OnAbort(ctx)
		}
	}
	if err := os.RemoveAll(workDir); err != nil {
		slog.WarnContext(ctx, "Failed to remove image work dir",
			slog.String("provider", d.name),
			slog.String("workDir", workDir),
			slog.Any("err", err))
	}
}

// evictIdleImage unmounts img when its idle TTL expires, unless a holder was
// added or the image replaced. It waits for an in-flight operation on img
// first, since a preparation in flight has a holder it may drop.
func (d *Driver) evictIdleImage(img *mountedImage) {
	d.mu.Lock()
	for {
		op, ok := d.ops[img.key]
		if !ok {
			break
		}
		d.mu.Unlock()
		<-op.done
		d.mu.Lock()
	}
	if d.closed || img.evicted || d.images[img.key] != img || d.inUseLocked(img) {
		d.mu.Unlock()
		return
	}
	op := d.beginImageTeardownLocked(img)
	d.mu.Unlock()
	d.finishImageTeardown(context.Background(), img, op)
}

// forgetImage drops img, whose mounts and work dir are gone, and runs
// CleanupHook for its provider state.
func (d *Driver) forgetImage(ctx context.Context, img *mountedImage) {
	d.mu.Lock()
	if d.images[img.key] == img {
		delete(d.images, img.key)
	}
	img.evicted = true
	stopIdleTimer(img)
	d.mu.Unlock()
	d.runCleanupHook(ctx, img.providerState)
}

// Close stops the idle and credential timers and runs registered close hooks.
// It leaves images mounted, so a restarted plugin can take them over.
//
// A Driver cannot be used after Close.
func (d *Driver) Close() error {
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return nil
	}
	d.closed = true
	if d.credsTimer != nil {
		d.credsTimer.Stop()
		d.credsTimer = nil
	}
	for _, img := range d.images {
		stopIdleTimer(img)
	}
	hooks := slices.Clone(d.closeHooks)
	d.mu.Unlock()

	var errs []error
	for _, fn := range hooks {
		errs = append(errs, fn())
	}
	return errors.Join(errs...)
}
