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
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"syscall"
	"time"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/v1/remote/transport"
	imageprovider "go.ate.dev/substrate/api/imageprovider/v1preview"
	"go.ate.dev/substrate/internal/imageprovider/client"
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

// errStillMounted reports that an old bind mount could not be unmounted.
var errStillMounted = errors.New("old bind mount is still mounted")

// stoppingLocked reports whether the driver adds no new holders.
func (d *Driver) stoppingLocked() bool {
	return d.closed || d.draining.Load()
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
// A self-renewing driver reads it with its own keychain when req.AuthKey is
// set.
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
// not serve mountRoot or req.Form, the provider declines the image or
// declined it within the decline TTL, or the driver is shutting down.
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

	plan, releasePending, err := d.resolveForPrepare(ctx, mountRoot, key, scope, req, holder)
	if err != nil {
		return nil, err
	}
	defer releasePending()
	holder.imageKey = plan.imageKey

	d.mu.Lock()
	warm, needBind, reprepare, prev, held, op, err := d.acquireImageSlotLocked(ctx, mountRoot, key, scope, &holder, plan)
	if err != nil {
		d.mu.Unlock()
		return nil, err
	}
	if warm != nil && req.AuthKey != "" {
		err = d.syncWarmImageCredsLocked(ctx, warm, plan.ref)
	}
	if err == nil && d.closed {
		err = ErrClosed
	}
	if err == nil && (warm == nil || needBind) {
		var bindRoots []string
		remount := false
		if warm != nil {
			bindRoots = slices.DeleteFunc(rootList(warm.bindRoots), func(r string) bool { return r == mountRoot })
			remount = warm.remount
		}
		d.mu.Unlock()

		bindAttempted := false
		if warm != nil {
			if remount {
				err = d.remountRootfs(warm.workDir, warm.layers)
			}
			if err == nil {
				bindAttempted = true
				err = d.bindRootfs(warm.key, warm.workDir, warm.rootfs, mountRoot, bindRoots)
			}
		} else {
			err = d.prepareImageCold(ctx, mountRoot, plan.ref, plan.meta, plan.keychain, plan.auth)
		}

		d.mu.Lock()
		if warm == nil && err == nil && plan.auth != nil && d.selfRenewal == 0 {
			if img := d.images[plan.imageKey]; img != nil {
				img.pushedScope = scope
				img.pushedGen = plan.authGen
				img.hasPushed = true
			}
		}
		if warm == nil && errors.Is(err, client.ErrCredentialsRejected) && plan.auth != nil {
			if c := d.creds[scope]; c != nil && c.generation == plan.authGen {
				c.failed = true
				d.forgetCheckedScopeLocked(scope)
			}
		}
		switch {
		case warm == nil:
		case err == nil:
			delete(warm.staleRoots, mountRoot)
			warm.remount = false
			warm.bindRoots[mountRoot] = true
		case bindAttempted && !errors.Is(err, errStillMounted):
			// bindRootfs unmounted a stale bind mount, if any.
			delete(warm.staleRoots, mountRoot)
			delete(warm.bindRoots, mountRoot)
		}
	}

	res, idle, teardown, err := d.completePrepareLocked(ctx, mountRoot, key, scope, holder, plan, warm, reprepare, prev, held, op, err)
	d.mu.Unlock()
	if teardown != nil {
		d.finishImageTeardown(ctx, idle, teardown)
	}
	if err != nil {
		return nil, err
	}
	return res, nil
}

// preparePlan holds the resolved metadata and credential state for one
// PrepareImage call.
type preparePlan struct {
	ref             string
	imageKey        string
	meta            *resolvedImageMeta
	keychain        authn.Keychain
	auth            *client.AuthConfig
	authGen         int64
	verifiedAuthGen int64
	authFailed      bool
	checked         bool
	pinned          bool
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

// resolveForPrepare validates the holder and credentials, registers the
// pending holder marker for reconcile, checks cached or pinned metadata, and
// resolves the image from the registry when needed.
func (d *Driver) resolveForPrepare(ctx context.Context, mountRoot string, key holderKey, scope authScope, req *client.PrepareRequest, holder holderInfo) (*preparePlan, func(), error) {
	ref := req.ImageRef
	plan := &preparePlan{ref: ref}

	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return nil, nil, ErrClosed
	}
	if req.Form != imageprovider.ImageForm_IMAGE_FORM_UNSPECIFIED && req.Form != imageprovider.ImageForm_IMAGE_FORM_ROOTFS {
		if _, ok := d.holders[key]; ok {
			d.mu.Unlock()
			return nil, nil, fmt.Errorf("holder %q exists in form %v: %w", key.holderID, imageprovider.ImageForm_IMAGE_FORM_ROOTFS, ErrHolderConflict)
		}
		d.mu.Unlock()
		return nil, nil, fmt.Errorf("form %v is not supported: %w", req.Form, client.ErrNotSupported)
	}
	if err := d.checkHolderLocked(key, holder); err != nil {
		d.mu.Unlock()
		return nil, nil, err
	}
	if d.stoppingLocked() {
		d.mu.Unlock()
		return nil, nil, fmt.Errorf("plugin is shutting down: %w", client.ErrNotSupported)
	}
	switch {
	case req.AuthKey == "":
	case d.selfRenewal > 0:
		// A self-renewing driver reads the registry with its own keychain
		// only.
		plan.keychain = d.Keychain()
	default:
		c := d.credsLocked(scope)
		if c == nil {
			d.mu.Unlock()
			return nil, nil, fmt.Errorf("auth key %q under %s: %w", req.AuthKey, mountRoot, client.ErrCredentialsRequired)
		}
		plan.auth = c.auth
		plan.authGen = c.generation
		plan.verifiedAuthGen = c.generation
		plan.authFailed = c.failed
	}
	// A reconcile keeps the holder from now on, though it is not added yet.
	d.pending[key]++
	releasePending := func() {
		d.mu.Lock()
		if d.pending[key]--; d.pending[key] == 0 {
			delete(d.pending, key)
		}
		d.mu.Unlock()
	}
	d.pruneDeclinedLocked(time.Now())
	if _, existing := d.pinnedImageMetaLocked(key); existing != nil {
		plan.meta = existing
		plan.checked = true
		plan.pinned = true
	} else if meta := d.resolvedMeta[ref]; meta != nil {
		plan.meta = meta
		ak := accessKey{mountRoot: mountRoot, authKey: req.AuthKey, imageKey: CanonicalImageRef(ref, meta.digest)}
		if checkedGen, ok := d.checked[ak]; ok && (req.AuthKey == "" || d.selfRenewal > 0 || (!plan.authFailed && checkedGen == plan.authGen)) {
			plan.checked = true
		}
	}
	d.mu.Unlock()

	if !plan.checked {
		// Resolve with the auth key's credentials, so a cached image is
		// served only to auth keys the registry accepts.
		meta, err := d.resolveImage(ctx, ref, plan.keychain, plan.auth)
		if err != nil {
			if errors.Is(err, client.ErrCredentialsRejected) {
				d.mu.Lock()
				if c := d.creds[scope]; c != nil && c.generation == plan.authGen {
					c.failed = true
					d.forgetCheckedScopeLocked(scope)
				}
				d.mu.Unlock()
			}
			releasePending()
			return nil, nil, err
		}
		plan.meta = meta
	}
	plan.imageKey = CanonicalImageRef(ref, plan.meta.digest)
	return plan, releasePending, nil
}

// acquireImageSlotLocked waits for any in-flight operation on plan.imageKey,
// checks warm layers, and claims an imageOp barrier for a warm reuse, warm
// bind, or cold prepare. Caller holds d.mu.
func (d *Driver) acquireImageSlotLocked(ctx context.Context, mountRoot string, key holderKey, scope authScope, holder *holderInfo, plan *preparePlan) (warm *mountedImage, needBind, reprepare bool, prev holderInfo, held bool, op *imageOp, err error) {
	var statted *mountedImage
	exist := false
	for {
		if d.closed {
			return nil, false, false, holderInfo{}, false, nil, ErrClosed
		}
		if d.stoppingLocked() {
			return nil, false, false, holderInfo{}, false, nil, fmt.Errorf("plugin is shutting down: %w", client.ErrNotSupported)
		}
		if err := d.checkHolderLocked(key, *holder); err != nil {
			return nil, false, false, holderInfo{}, false, nil, err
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
				return nil, false, false, holderInfo{}, false, nil, ctx.Err()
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
					(scope.authKey == "" || curGen == active.authGen)
				if imageDecline || sameCreds {
					return nil, false, false, holderInfo{}, false, nil, active.err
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
					return nil, false, false, holderInfo{}, false, nil, fmt.Errorf("checking layers of image %s: %w", plan.ref, statErr)
				}
				statted, exist = img, ok
				continue
			}
			if exist {
				warm = img
				needBind = !img.bindRoots[mountRoot] || img.staleRoots[mountRoot]
				break
			}
			stopIdleTimer(img)
			slog.WarnContext(ctx, "Layers of a held image are missing; preparing it again",
				slog.String("provider", d.name),
				slog.String("image", plan.ref),
				slog.String("digest", plan.meta.digest))
		}
		if d.isDeclinedLocked(plan.imageKey, time.Now()) {
			return nil, false, false, holderInfo{}, false, nil, fmt.Errorf("recently declined by the provider: %w", client.ErrNotSupported)
		}
		break
	}
	// Keep the holder while the image is prepared, so a reconcile keeps it.
	prev, held = d.holders[key]
	if held {
		holder.sequence = max(holder.sequence, prev.sequence)
	}
	d.holders[key] = *holder
	reprepare = warm == nil && d.images[plan.imageKey] != nil
	if c := d.creds[scope]; warm == nil && plan.auth != nil && c != nil {
		// A SetCredentials since the lookup found no holder to give its
		// credentials to, so the mount gets them.
		plan.auth = c.auth
		plan.authGen = c.generation
	}
	op = d.beginOpLocked(plan.imageKey)
	if warm == nil {
		op.mountRoot, op.authKey, op.authGen = mountRoot, scope.authKey, plan.authGen
		op.repreparing = reprepare
	}
	return warm, needBind, reprepare, prev, held, op, nil
}

// completePrepareLocked persists or rolls back the holder after a warm reuse,
// warm bind, or cold prepare, updates decline/resolved caches, and releases
// the imageOp barrier. Caller holds d.mu (which may be temporarily released
// for disk persistence or rollback unbind).
func (d *Driver) completePrepareLocked(ctx context.Context, mountRoot string, key holderKey, scope authScope, holder holderInfo, plan *preparePlan, warm *mountedImage, reprepare bool, prev holderInfo, held bool, op *imageOp, err error) (*client.PrepareResult, *mountedImage, *imageOp, error) {
	if d.closed {
		if !held && d.holders[key] == holder {
			delete(d.holders, key)
		}
		d.endOpLocked(plan.imageKey, op)
		return nil, nil, nil, ErrClosed
	}
	var res *client.PrepareResult
	if err == nil {
		img := d.images[plan.imageKey]
		res = d.recordHolderLocked(img, key, holder)
		d.mu.Unlock()
		if saveErr := d.saveHolders(img); saveErr != nil {
			err = fmt.Errorf("recording holder %q: %w", key.holderID, saveErr)
		}
		d.mu.Lock()
		if err == nil {
			d.recordResolvedLocked(scope, plan)
		} else {
			if d.rollbackHolderLocked(key, holder, prev, held) {
				d.touchCredsLocked(scope)
			}
			// Unbind mountRoot if this failed holder was the only one under it.
			if !d.closed && img != nil && img.bindRoots[mountRoot] && !img.unknownRoots[mountRoot] && d.rootHolderCountLocked(mountRoot, plan.imageKey) == 0 {
				otherRoots := slices.DeleteFunc(rootList(img.bindRoots), func(r string) bool { return r == mountRoot })
				d.mu.Unlock()
				unbindErr := d.unbindRootfs(img, mountRoot, otherRoots)
				d.mu.Lock()
				if unbindErr != nil {
					slog.WarnContext(ctx, "Failed to unmount an image after holder persistence failure",
						slog.String("provider", d.name),
						slog.String("digest", img.meta.digest),
						slog.String("mountRoot", mountRoot),
						slog.Any("err", unbindErr))
				} else {
					delete(img.bindRoots, mountRoot)
					delete(img.staleRoots, mountRoot)
				}
			}
		}
	}
	if err != nil {
		if !held && d.holders[key] == holder {
			delete(d.holders, key)
			d.touchCredsLocked(scope)
		}
		d.dropImagelessHoldersLocked(plan.imageKey)
		if reprepare {
			// The failed preparation forgot the previous image.
			d.forgetResolvedLocked(plan.imageKey)
		}
	}
	if warm == nil {
		imageDecline := errors.Is(err, client.ErrNotSupported) && !errors.Is(err, ErrCredentialsNotSupported)
		if err != nil && (!imageDecline || d.declineTTL <= 0) {
			// A moved tag resolves again on the next call. An image decline
			// with a positive TTL keeps the resolution so subsequent
			// PrepareImage calls hit the decline cache.
			d.forgetResolvedLocked(plan.imageKey)
		}
		if imageDecline && d.declineTTL > 0 {
			d.resolvedMeta[plan.ref] = plan.meta
			d.pruneDeclinedLocked(time.Now())
			d.declined[plan.imageKey] = time.Now().Add(d.declineTTL)
		}
		// Calls waiting for this operation fail with it, unless this caller
		// gave up, which they retry. A failed bind under one mount root
		// does not fail the others.
		if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			op.err = err
		}
	}
	d.drainPendingUnbindsLocked(context.WithoutCancel(ctx), plan.imageKey)
	var idle *mountedImage
	var teardown *imageOp
	if img := d.images[plan.imageKey]; !d.closed && img != nil && !d.inUseLocked(img) && !d.startIdleTimerLocked(img) {
		// Transition into teardown before ending op so Drain does not fire
		// prematurely and an image whose holder vanished during op does not leak.
		d.endOpLocked(plan.imageKey, op)
		idle, teardown = img, d.beginImageTeardownLocked(img)
	} else {
		d.endOpLocked(plan.imageKey, op)
	}
	return res, idle, teardown, err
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

// resolveImage resolves ref with keychain or auth. It returns an error wrapping
// client.ErrCredentialsRejected when the registry answers 401 or 403 to auth.
func (d *Driver) resolveImage(ctx context.Context, ref string, keychain authn.Keychain, auth *client.AuthConfig) (*resolvedImageMeta, error) {
	resolved, err := d.imageResolver(ctx, ref, keychain, auth)
	var terr *transport.Error
	if errors.As(err, &terr) && (terr.StatusCode == http.StatusUnauthorized || terr.StatusCode == http.StatusForbidden) {
		if auth == nil {
			// There are no caller credentials to reject, so the caller pulls
			// the image itself.
			return nil, fmt.Errorf("resolving image %s: %v: %w", ref, err, client.ErrNotSupported)
		}
		return nil, fmt.Errorf("resolving image %s: %v: %w", ref, err, client.ErrCredentialsRejected)
	}
	if err != nil && keychain != nil {
		// Preserve cancellation, network errors, and non-auth HTTP responses
		// (such as 429 or 5xx) as transient errors instead of declining the
		// image.
		var netErr net.Error
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || errors.As(err, &netErr) || (errors.As(err, &terr) && terr.StatusCode > 0) {
			return nil, fmt.Errorf("resolving image %s: %w", ref, err)
		}
		// The plugin's own credentials cannot read the image, so it could
		// not keep reading it either.
		return nil, fmt.Errorf("resolving image %s with the plugin's credentials: %v: %w", ref, err, client.ErrNotSupported)
	}
	if err != nil {
		return nil, fmt.Errorf("resolving image %s: %w", ref, err)
	}
	if resolved == nil || resolved.Digest == "" || resolved.Config == nil {
		return nil, fmt.Errorf("resolving image %s: no digest or image config", ref)
	}
	if len(resolved.DiffIDs) == 0 {
		return nil, fmt.Errorf("image %s has no layers", ref)
	}
	manifestDigest := resolved.ManifestDigest
	if manifestDigest == "" {
		manifestDigest = resolved.Digest
	}
	return &resolvedImageMeta{
		digest:         resolved.Digest,
		manifestDigest: manifestDigest,
		config:         resolved.Config,
		diffIDs:        resolved.DiffIDs,
		layerDigests:   resolved.LayerDigests,
	}, nil
}

// recordResolvedLocked caches plan.meta and the verified credential generation
// once an image is mounted or reused.
func (d *Driver) recordResolvedLocked(scope authScope, plan *preparePlan) {
	if !plan.pinned && (d.resolvedMeta[plan.ref] == nil || !plan.checked) {
		d.resolvedMeta[plan.ref] = plan.meta
	}
	if !plan.checked {
		if scope.authKey == "" || d.selfRenewal > 0 {
			d.checked[accessKey{mountRoot: scope.mountRoot, authKey: scope.authKey, imageKey: plan.imageKey}] = 0
		} else if c := d.creds[scope]; c != nil && c.generation == plan.verifiedAuthGen && !c.failed {
			d.checked[accessKey{mountRoot: scope.mountRoot, authKey: scope.authKey, imageKey: plan.imageKey}] = c.generation
		}
	}
}

// recordHolderLocked records holder in memory on a mounted image that is
// bind-mounted under key.mountRoot and returns the prepare result.
func (d *Driver) recordHolderLocked(img *mountedImage, key holderKey, holder holderInfo) *client.PrepareResult {
	stopIdleTimer(img)
	if prev, held := d.holders[key]; held {
		holder.sequence = max(holder.sequence, prev.sequence)
	}
	d.holders[key] = holder
	return &client.PrepareResult{
		Form:         imageprovider.ImageForm_IMAGE_FORM_ROOTFS,
		ImageDigest:  img.meta.digest,
		Config:       img.meta.config.DeepCopy(),
		Rootfs:       &client.Rootfs{Dir: d.bindDir(key.mountRoot, img.workDir)},
		ProviderName: d.name,
		AuthRefresh:  d.prepareAuthRefresh(holder.authKey),
	}
}

func (d *Driver) rollbackHolderLocked(key holderKey, holder, prev holderInfo, held bool) bool {
	if cur, ok := d.holders[key]; !ok || cur != holder {
		return false
	}
	if held {
		d.holders[key] = prev
		return false
	}
	delete(d.holders, key)
	return true
}

// hasHolder reports whether the driver has the holder holderID under
// mountRoot.
func (d *Driver) hasHolder(mountRoot, holderID string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	_, ok := d.holders[holderKey{mountRoot: mountRoot, holderID: holderID}]
	return ok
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

// inUseLocked reports whether img has holders, or may have holders under its
// unknownRoots. Its teardown unmounts the bind mounts left from a failed
// unbind.
func (d *Driver) inUseLocked(img *mountedImage) bool {
	return d.holderCountLocked(img.key) > 0 || len(img.unknownRoots) > 0
}

func stopIdleTimer(img *mountedImage) {
	img.idleTimerGen++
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

// remountRootfs mounts the overlay of an image restored after a restart
// again. The old one may be gone with the old plugin's mount namespace.
func (d *Driver) remountRootfs(workDir string, layers []string) error {
	if err := d.mounter.Unmount(filepath.Join(workDir, rootfsDir)); err != nil {
		return err
	}
	return d.mountRootfs(workDir, layers)
}

// bindRootfs bind-mounts rootfs read-only under mountRoot, replacing a stale
// bind mount there. roots are the other mount roots the image is
// bind-mounted under. It records mountRoot in image.json first, so a
// restarted plugin finds every bind mount. image.json updates are serialized
// by persistLock(imageKey).
func (d *Driver) bindRootfs(imageKey, workDir, rootfs, mountRoot string, roots []string) error {
	setRoots := func(r []string) error {
		pl := d.persistLock(imageKey)
		pl.Lock()
		defer pl.Unlock()
		return setImageRoots(workDir, r)
	}
	if err := setRoots(append(slices.Clone(roots), mountRoot)); err != nil {
		// Unmount has not run yet, so any prior bind mount is still mounted.
		return fmt.Errorf("%v: %w", err, errStillMounted)
	}
	dir := d.bindDir(mountRoot, workDir)
	if err := d.mounter.Unmount(dir); err != nil {
		// image.json keeps mountRoot, so a teardown unmounts it later.
		return fmt.Errorf("unmounting the old bind mount under %s: %v: %w", mountRoot, err, errStillMounted)
	}
	err := os.MkdirAll(dir, 0o755)
	if err == nil {
		if err = d.mounter.BindReadOnly(rootfs, dir); err != nil {
			err = errors.Join(err, os.Remove(dir))
		}
	}
	if err != nil {
		return errors.Join(fmt.Errorf("bind-mounting the image under %s: %w", mountRoot, err), setRoots(roots))
	}
	return nil
}

// unbindRootfs unmounts the image's bind mount under mountRoot, and records
// roots, the mount roots the image stays bind-mounted under, in image.json.
func (d *Driver) unbindRootfs(img *mountedImage, mountRoot string, roots []string) error {
	if err := d.unmountDir(d.bindDir(mountRoot, img.workDir)); err != nil {
		return err
	}
	pl := d.persistLock(img.key)
	pl.Lock()
	defer pl.Unlock()
	return setImageRoots(img.workDir, roots)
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
	_, _, err := d.unmountImageDetailed(workDir, roots)
	return err
}

// unmountImageDetailed unmounts the image's bind mounts under roots and its
// overlay, reporting which bind roots and whether the overlay actually
// unmounted so callers can update in-memory mount state on partial failures.
func (d *Driver) unmountImageDetailed(workDir string, roots []string) (unmountedRoots []string, overlayUnmounted bool, err error) {
	var errs []error
	for _, r := range roots {
		if uerr := d.unmountDir(d.bindDir(r, workDir)); uerr != nil {
			errs = append(errs, uerr)
		} else {
			unmountedRoots = append(unmountedRoots, r)
		}
	}
	if uerr := d.mounter.Unmount(filepath.Join(workDir, rootfsDir)); uerr != nil {
		errs = append(errs, uerr)
	} else {
		overlayUnmounted = true
	}
	return unmountedRoots, overlayUnmounted, errors.Join(errs...)
}

// prepareImageCold mounts the image that ref resolved to as meta, and
// bind-mounts it under mountRoot and under the other mount roots with holders
// on it.
func (d *Driver) prepareImageCold(ctx context.Context, mountRoot, ref string, meta *resolvedImageMeta, keychain authn.Keychain, auth *client.AuthConfig) error {
	start := time.Now()
	digest := meta.digest
	imageKey := CanonicalImageRef(ref, digest)

	d.mu.Lock()
	prev := d.images[imageKey]
	// roots are the mount roots to bind the image under: mountRoot, and
	// those with holders, or unknown holders, on a previous mount of the
	// image.
	roots := []string{mountRoot}
	var prevRoots, unknownRoots []string
	if prev != nil {
		prevRoots = rootList(prev.bindRoots)
		unknownRoots = rootList(prev.unknownRoots)
		for _, r := range prevRoots {
			if r != mountRoot && d.servedRoots[r] && (d.rootHolderCountLocked(r, imageKey) > 0 || prev.unknownRoots[r]) {
				roots = append(roots, r)
			}
		}
	}
	d.mu.Unlock()
	imageWorkDir := d.imageWorkDir(imageKey)
	if prev != nil {
		// The previous mount lost its layers. Its overlay and bind mounts
		// are in the way of the new ones.
		unmountedRoots, overlayUnmounted, err := d.unmountImageDetailed(imageWorkDir, prevRoots)
		if err != nil {
			if len(unmountedRoots) > 0 || overlayUnmounted {
				d.mu.Lock()
				for _, r := range unmountedRoots {
					delete(prev.bindRoots, r)
					delete(prev.staleRoots, r)
				}
				if overlayUnmounted {
					prev.layers = nil
					prev.remount = false
					if len(prev.bindRoots) > 0 && prev.staleRoots == nil {
						prev.staleRoots = make(map[string]bool, len(prev.bindRoots))
					}
					for r := range prev.bindRoots {
						prev.staleRoots[r] = true
					}
				}
				d.mu.Unlock()
			}
			return fmt.Errorf("unmounting image %s: %w", digest, err)
		}
	}

	manifestDigest := meta.manifestDigest
	if manifestDigest == "" {
		manifestDigest = digest
	}
	env := &MountEnv{
		ImageRef:       ref,
		CanonicalRef:   imageKey,
		ImageDigest:    digest,
		ManifestDigest: manifestDigest,
		ImageWorkDir:   imageWorkDir,
		AuthConfig:     auth,
		Keychain:       keychain,
		ChainInfos:     ComputeChainIDs(meta.diffIDs),
		LayerDigests:   meta.layerDigests,
	}

	mounted, err := d.layerMounter(ctx, env)
	if err != nil {
		d.teardownWorkDir(context.WithoutCancel(ctx), imageKey, imageWorkDir, nil, nil)
		if prev != nil {
			d.forgetImage(context.WithoutCancel(ctx), prev)
		}
		return err
	}
	rollback := func(roots []string) {
		if prev != nil {
			d.mu.Lock()
			prev.evicted = true
			d.mu.Unlock()
		}
		d.teardownWorkDir(context.WithoutCancel(ctx), imageKey, imageWorkDir, mounted, roots)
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
	providerState := bytes.Clone(mounted.ProviderState)
	pl := d.persistLock(imageKey)
	pl.Lock()
	if prev != nil {
		d.mu.Lock()
		prev.evicted = true
		d.mu.Unlock()
	}
	writeErr := writeImageMetadata(imageWorkDir, &persistedImage{
		ImageRef:       ref,
		Digest:         digest,
		ManifestDigest: manifestDigest,
		Config:         meta.config,
		DiffIDs:        meta.diffIDs,
		LayerDigests:   meta.layerDigests,
		ProviderState:  providerState,
		MountDirs:      layerDirs,
		UnknownRoots:   unknownRoots,
	})
	pl.Unlock()
	if writeErr != nil {
		rollback(nil)
		return fmt.Errorf("writing image metadata: %w", writeErr)
	}
	bindRoots := make(map[string]bool)
	for _, r := range roots {
		if err := d.bindRootfs(imageKey, imageWorkDir, rootfs, r, rootList(bindRoots)); err != nil {
			if errors.Is(err, errStillMounted) {
				bindRoots[r] = true
			}
			rollback(rootList(bindRoots))
			return err
		}
		bindRoots[r] = true
	}

	d.mu.Lock()
	var staleState json.RawMessage
	var unknown, pendingUnbinds map[string]bool
	var pendingUnknownSave bool
	if prev, ok := d.images[imageKey]; ok {
		// The previous mount lost its layers. Its holders, unknown roots, and
		// any deferred reconcile cleanups move to this one.
		stopIdleTimer(prev)
		prev.evicted = true
		staleState = prev.providerState
		unknown = prev.unknownRoots
		pendingUnbinds = prev.pendingUnbinds
		pendingUnknownSave = prev.pendingUnknownSave
	}
	d.images[imageKey] = &mountedImage{
		key:                imageKey,
		imageRef:           ref,
		meta:               meta,
		providerState:      providerState,
		layers:             layerDirs,
		workDir:            imageWorkDir,
		rootfs:             rootfs,
		bindRoots:          bindRoots,
		unknownRoots:       unknown,
		pendingUnbinds:     pendingUnbinds,
		pendingUnknownSave: pendingUnknownSave,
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
// driver is shutting down. An image stays mounted under its unknownRoots
// until a ReconcileImages under each. Removing a holder the driver does not
// have does nothing. It returns ErrClosed after Close.
func (d *Driver) ReleaseImage(ctx context.Context, mountRoot string, req *client.ReleaseRequest) error {
	if req == nil || req.HolderID == "" {
		return errors.New("holder ID is required")
	}
	if mountRoot == "" {
		return errors.New("mount root is required")
	}
	if !d.servedRoots[mountRoot] {
		return fmt.Errorf("mount root %s is not served: %w", mountRoot, client.ErrNotSupported)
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
			d.notifyDrainedLocked()
			d.mu.Unlock()
			return nil
		}
		prevWinner := d.credsScopeLocked(img.key)
		delete(d.holders, key)
		d.touchCredsLocked(authScope{mountRoot: mountRoot, authKey: holder.authKey})
		needUnbind := img.bindRoots[mountRoot] && !img.unknownRoots[mountRoot] && d.rootHolderCountLocked(mountRoot, img.key) == 0
		var unbindRoots []string
		if needUnbind {
			unbindRoots = slices.DeleteFunc(rootList(img.bindRoots), func(r string) bool { return r == mountRoot })
		}
		op := d.beginOpLocked(img.key)
		d.mu.Unlock()

		d.saveHoldersOrWarn(ctx, img)
		var unbindErr error
		if needUnbind {
			unbindErr = d.unbindRootfs(img, mountRoot, unbindRoots)
		}

		d.mu.Lock()
		if needUnbind {
			if unbindErr != nil {
				slog.WarnContext(ctx, "Failed to unmount an image from a mount root",
					slog.String("provider", d.name),
					slog.String("digest", img.meta.digest),
					slog.String("mountRoot", mountRoot),
					slog.Any("err", unbindErr))
			} else {
				delete(img.bindRoots, mountRoot)
				delete(img.staleRoots, mountRoot)
			}
		}
		d.drainPendingUnbindsLocked(context.WithoutCancel(ctx), img.key)
		d.endOpLocked(img.key, op)
		if d.closed {
			d.mu.Unlock()
			return ErrClosed
		}
		if d.inUseLocked(img) {
			var failoverScope authScope
			if d.images[img.key] == img && d.authRefreshHook != nil && d.selfRenewal == 0 && d.holderCountLocked(img.key) > 0 {
				if newWinner := d.credsScopeLocked(img.key); newWinner != (authScope{}) && newWinner != prevWinner {
					failoverScope = newWinner
				}
			}
			d.mu.Unlock()
			if failoverScope != (authScope{}) {
				d.pushImageCreds(ctx, failoverScope, img.key)
			}
			return nil
		}
		if d.startIdleTimerLocked(img) {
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

// startIdleTimerLocked starts the idle timer of img, which has no holders,
// and reports true. It reports false when the driver should unmount img
// now, because the driver is closed or draining, or the idle TTL is zero.
func (d *Driver) startIdleTimerLocked(img *mountedImage) bool {
	if d.closed || d.idleTTL <= 0 || d.draining.Load() {
		return false
	}
	stopIdleTimer(img)
	gen := img.idleTimerGen
	img.idleTimer = time.AfterFunc(d.idleTTL, func() {
		d.evictIdleImage(img, gen)
	})
	return true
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
	d.notifyDrainedLocked()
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
	d.teardownWorkDir(context.WithoutCancel(ctx), img.key, img.workDir, &MountedLayers{ProviderState: img.providerState}, rootList(img.bindRoots))

	d.mu.Lock()
	defer d.mu.Unlock()
	d.dropImagelessHoldersLocked(img.key)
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
// overlay, runs CleanupHook and OnAbort for mounted, and removes workDir. When
// imageKey is non-empty it holds persistLock(imageKey) only around removing
// workDir so slow cleanup calls do not stall unrelated images sharing the
// stripe. It leaves everything else in place if an unmount fails.
func (d *Driver) teardownWorkDir(ctx context.Context, imageKey, workDir string, mounted *MountedLayers, roots []string) {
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
	var removeErr error
	if imageKey != "" {
		pl := d.persistLock(imageKey)
		pl.Lock()
		removeErr = os.RemoveAll(workDir)
		pl.Unlock()
	} else {
		removeErr = os.RemoveAll(workDir)
	}
	if removeErr != nil {
		slog.WarnContext(ctx, "Failed to remove image work dir",
			slog.String("provider", d.name),
			slog.String("workDir", workDir),
			slog.Any("err", removeErr))
	}
}

// evictIdleImage unmounts img when its idle TTL expires, unless a holder was
// added or the image replaced. It waits for an in-flight operation on img
// first, since a preparation in flight has a holder it may drop.
func (d *Driver) evictIdleImage(img *mountedImage, gen uint64) {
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
	if d.closed || img.evicted || img.idleTimerGen != gen || d.images[img.key] != img || d.inUseLocked(img) {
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

// Close stops the idle timers, credential sweep timer, and the self renewal
// loop, and runs registered close hooks. It leaves images mounted, so a
// restarted plugin can take them over.
//
// A Driver cannot be used after Close.
func (d *Driver) Close() error {
	if d.stopRenewal != nil {
		d.stopRenewal()
		<-d.renewalDone
	}
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return nil
	}
	d.closed = true
	close(d.closedCh)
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
