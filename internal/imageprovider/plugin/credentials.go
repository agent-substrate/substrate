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
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"time"

	imageprovider "go.ate.dev/substrate/api/imageprovider/v1preview"
	"go.ate.dev/substrate/internal/imageprovider/client"
)

// authScope names the credentials of the holders with authKey under
// mountRoot.
type authScope struct {
	mountRoot string
	authKey   string
}

// storedCreds are the credentials a caller set for an auth scope.
type storedCreds struct {
	auth       *client.AuthConfig
	generation int64
	// lastUse is the time of the last SetCredentials with the scope, or of
	// the last removal of a holder with it.
	lastUse time.Time
	// failed is set when the provider did not take the credentials or the
	// registry rejected them, until SetCredentials gives the provider
	// credentials again.
	failed bool
}

// SetCredentials creates or replaces the registry credentials that
// req.AuthKey names under mountRoot. The driver keeps the credentials with
// the highest generation it got, so a lower generation changes nothing. An
// equal or higher one gives the held credentials to the auth refresh hook
// for each mounted image with a holder with req.AuthKey under mountRoot whose
// provider credentials come from req.AuthKey: see credsScopeLocked. It keeps
// the credentials in memory only, and stops using them once no holder has
// used req.AuthKey for the credential grace period after the last
// SetCredentials or removal of a holder with it. It drops them at its next
// lookup of credentials. PrepareImage reads images with them. A self-renewing
// driver ignores them.
//
// It returns an error wrapping client.ErrNotSupported when the driver does
// not serve mountRoot, one wrapping ErrUnavailable when the hook fails, and
// ErrClosed after Close. After ErrUnavailable the driver holds the
// credentials, and the caller retries with the same generation.
func (d *Driver) SetCredentials(ctx context.Context, mountRoot string, req *client.SetCredentialsRequest) (*client.SetCredentialsResult, error) {
	switch {
	case mountRoot == "":
		return nil, errors.New("mount root is required")
	case req == nil || req.AuthKey == "":
		return nil, errors.New("auth key is required")
	case req.AuthConfig.Empty():
		return nil, errors.New("credentials are required")
	case req.Generation <= 0:
		return nil, fmt.Errorf("generation %d must be positive", req.Generation)
	case !d.servedRoots[mountRoot]:
		return nil, fmt.Errorf("mount root %s is not served: %w", mountRoot, client.ErrNotSupported)
	}
	scope := authScope{mountRoot: mountRoot, authKey: req.AuthKey}
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return nil, ErrClosed
	}
	if d.selfRenewal > 0 {
		d.mu.Unlock()
		return &client.SetCredentialsResult{Generation: req.Generation, AuthRefresh: imageprovider.AuthRefresh_AUTH_REFRESH_NOT_NEEDED}, nil
	}
	c := d.credsLocked(scope)
	if c != nil && req.Generation < c.generation {
		res := d.setCredentialsResultLocked(scope)
		d.mu.Unlock()
		return res, nil
	}
	if c == nil || req.Generation > c.generation {
		needsPush := c == nil || c.failed
		auth := *req.AuthConfig
		c = &storedCreds{
			auth:       &auth,
			generation: req.Generation,
			failed:     needsPush && d.authRefreshHook != nil && len(d.scopeImageKeysLocked(scope)) > 0,
		}
		d.creds[scope] = c
		d.forgetCheckedScopeLocked(scope)
	}
	c.lastUse = time.Now()
	d.scheduleCredsSweepLocked()
	d.mu.Unlock()

	if err := d.pushCreds(ctx, scope, c); err != nil {
		return nil, fmt.Errorf("giving the provider the credentials of auth key %q under %s: %w (%w)", req.AuthKey, mountRoot, err, ErrUnavailable)
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.setCredentialsResultLocked(scope), nil
}

// setCredentialsResultLocked returns the generation the driver holds for
// scope, and whether the caller must keep setting its credentials:
// d.authRefresh while a holder uses them.
func (d *Driver) setCredentialsResultLocked(scope authScope) *client.SetCredentialsResult {
	res := &client.SetCredentialsResult{AuthRefresh: imageprovider.AuthRefresh_AUTH_REFRESH_NOT_NEEDED}
	if c := d.creds[scope]; c != nil {
		res.Generation = c.generation
	}
	if _, inUse := d.activeScopesLocked()[scope]; inUse {
		res.AuthRefresh = d.authRefresh
	}
	return res
}

// prepareAuthRefresh returns what PrepareImage reports in auth_refresh for a
// holder with authKey. An anonymous holder has no credentials to refresh.
func (d *Driver) prepareAuthRefresh(authKey string) imageprovider.AuthRefresh {
	if authKey == "" {
		return imageprovider.AuthRefresh_AUTH_REFRESH_NOT_NEEDED
	}
	return d.authRefresh
}

// acquirePushLocks acquires the per-image push locks for keys in sorted order,
// releasing any acquired locks if ctx ends.
func (d *Driver) acquirePushLocks(ctx context.Context, keys []string) error {
	for i, k := range keys {
		d.mu.Lock()
		pl := d.pushLocks[k]
		if pl == nil {
			pl = &pushLock{ch: make(chan struct{}, 1)}
			d.pushLocks[k] = pl
		}
		pl.refs++
		d.mu.Unlock()
		select {
		case pl.ch <- struct{}{}:
		case <-ctx.Done():
			d.mu.Lock()
			if pl.refs--; pl.refs == 0 {
				delete(d.pushLocks, k)
			}
			d.releasePushLocksLocked(keys[:i])
			d.mu.Unlock()
			return ctx.Err()
		}
	}
	return nil
}

func (d *Driver) releasePushLocks(keys []string) {
	d.mu.Lock()
	d.releasePushLocksLocked(keys)
	d.mu.Unlock()
}

func (d *Driver) releasePushLocksLocked(keys []string) {
	for _, k := range keys {
		pl := d.pushLocks[k]
		if pl == nil {
			continue
		}
		<-pl.ch
		if pl.refs--; pl.refs == 0 {
			delete(d.pushLocks, k)
		}
	}
}

func (d *Driver) markScopeFailed(scope authScope, c *storedCreds) {
	d.mu.Lock()
	defer d.mu.Unlock()
	cur := d.creds[scope]
	if cur == nil || (c != nil && cur != c) {
		return
	}
	if len(d.scopeImageKeysLocked(scope)) > 0 {
		cur.failed = true
		d.forgetCheckedScopeLocked(scope)
	}
}

// pushCreds gives the auth refresh hook the credentials of scope for each
// mounted image with a holder in scope whose provider credentials come from
// scope. It first waits for preparations of those images in flight, without
// holding up calls for other scopes. Per-image locks serialize concurrent
// pushes to the same image while letting unrelated images refresh concurrently.
func (d *Driver) pushCreds(ctx context.Context, scope authScope, initialCreds *storedCreds) error {
	if d.authRefreshHook == nil {
		return nil
	}
	var c *storedCreds
	var targets []refreshTarget
	var lockedKeys []string
	for {
		d.mu.Lock()
		if d.creds[scope] != initialCreds {
			d.mu.Unlock()
			return nil
		}
		if flight := d.scopeFlightLocked(scope); flight != nil {
			d.mu.Unlock()
			select {
			case <-flight.done:
			case <-ctx.Done():
				d.markScopeFailed(scope, initialCreds)
				return ctx.Err()
			}
			continue
		}
		imageKeys := d.scopeImageKeysLocked(scope)
		if len(imageKeys) == 0 {
			if cur := d.creds[scope]; cur != nil && cur == initialCreds {
				cur.failed = false
			}
			d.mu.Unlock()
			return nil
		}
		d.mu.Unlock()

		if err := d.acquirePushLocks(ctx, imageKeys); err != nil {
			d.markScopeFailed(scope, initialCreds)
			return err
		}
		d.mu.Lock()
		if c = d.creds[scope]; c != initialCreds {
			d.releasePushLocksLocked(imageKeys)
			d.mu.Unlock()
			return nil
		}
		curKeys := d.scopeImageKeysLocked(scope)
		if d.scopeFlightLocked(scope) == nil && slices.Equal(imageKeys, curKeys) {
			targets = d.refreshTargetsLocked(scope, imageKeys)
			lockedKeys = imageKeys
			break
		}
		// A preparation started or the scope's image set changed while waiting.
		d.releasePushLocksLocked(imageKeys)
		d.mu.Unlock()
	}
	defer d.releasePushLocks(lockedKeys)
	auth := c.auth
	d.mu.Unlock()

	var errs []error
	var pushed []string
	for _, t := range targets {
		if err := d.authRefreshHook(ctx, t.imageKey, t.imageRef, auth); err != nil {
			errs = append(errs, fmt.Errorf("image %s: %w", t.digest, err))
			continue
		}
		pushed = append(pushed, t.imageKey)
	}
	err := errors.Join(errs...)
	d.mu.Lock()
	for _, k := range pushed {
		if img := d.images[k]; img != nil {
			img.pushedScope = scope
			img.pushedGen = c.generation
			img.hasPushed = true
		}
	}
	if d.creds[scope] == c {
		c.failed = err != nil
		if err != nil {
			d.forgetCheckedScopeLocked(scope)
		}
	}
	d.mu.Unlock()
	return err
}

// pushImageCreds pushes scope's credentials to the provider for one mounted
// image, used when a higher-generation scope releases its last holder on a
// shared same-repository image and scope becomes the winning scope.
func (d *Driver) pushImageCreds(ctx context.Context, scope authScope, imageKey string) {
	if d.authRefreshHook == nil || d.selfRenewal > 0 {
		return
	}
	d.mu.Lock()
	initialCreds := d.creds[scope]
	d.mu.Unlock()
	if initialCreds == nil {
		return
	}
	markIfWinning := func() {
		d.mu.Lock()
		defer d.mu.Unlock()
		if d.images[imageKey] != nil && d.credsScopeLocked(imageKey) == scope && d.creds[scope] == initialCreds {
			initialCreds.failed = true
			d.forgetCheckedScopeLocked(scope)
		}
	}
	var c *storedCreds
	var target refreshTarget
	keys := []string{imageKey}
	for {
		d.mu.Lock()
		if d.closed || d.creds[scope] != initialCreds {
			d.mu.Unlock()
			return
		}
		if op := d.ops[imageKey]; op != nil {
			d.mu.Unlock()
			select {
			case <-op.done:
			case <-ctx.Done():
				markIfWinning()
				return
			}
			continue
		}
		d.mu.Unlock()
		if err := d.acquirePushLocks(ctx, keys); err != nil {
			markIfWinning()
			return
		}
		d.mu.Lock()
		if d.closed || d.images[imageKey] == nil || d.credsScopeLocked(imageKey) != scope {
			d.releasePushLocksLocked(keys)
			d.mu.Unlock()
			return
		}
		if d.ops[imageKey] != nil {
			d.releasePushLocksLocked(keys)
			d.mu.Unlock()
			continue
		}
		targets := d.refreshTargetsLocked(scope, keys)
		c = d.creds[scope]
		if c != initialCreds || len(targets) == 0 {
			d.releasePushLocksLocked(keys)
			d.mu.Unlock()
			return
		}
		target = targets[0]
		break
	}
	defer d.releasePushLocks(keys)
	auth := c.auth
	d.mu.Unlock()

	if err := d.authRefreshHook(ctx, target.imageKey, target.imageRef, auth); err != nil {
		slog.WarnContext(ctx, "Failed to fail over registry credentials after holder release",
			slog.String("provider", d.name),
			slog.String("image", target.imageRef),
			slog.String("digest", target.digest),
			slog.Any("err", err))
		d.mu.Lock()
		if d.creds[scope] == c {
			c.failed = true
			d.forgetCheckedScopeLocked(scope)
		}
		d.mu.Unlock()
		return
	}
	d.mu.Lock()
	if img := d.images[imageKey]; img != nil {
		img.pushedScope = scope
		img.pushedGen = c.generation
		img.hasPushed = true
	}
	d.mu.Unlock()
}

// syncWarmImageCredsLocked pushes the winning scope's credentials for img when
// warm PrepareImage activates a scope or generation different from what was
// last delivered to the provider. Caller holds d.mu and d.inflight[img.key].
func (d *Driver) syncWarmImageCredsLocked(ctx context.Context, img *mountedImage, ref string) error {
	if d.authRefreshHook == nil || d.selfRenewal > 0 {
		return nil
	}
	winScope := d.credsScopeLocked(img.key)
	winCreds := d.creds[winScope]
	if winCreds == nil || (img.hasPushed && img.pushedScope == winScope && img.pushedGen == winCreds.generation) {
		return nil
	}
	keys := []string{img.key}
	d.mu.Unlock()
	if err := d.acquirePushLocks(ctx, keys); err != nil {
		d.markScopeFailed(winScope, winCreds)
		d.mu.Lock()
		return fmt.Errorf("giving the provider the credentials of auth key %q under %s: %w (%w)", winScope.authKey, winScope.mountRoot, err, ErrUnavailable)
	}
	d.mu.Lock()
	if d.closed || d.credsScopeLocked(img.key) != winScope || d.creds[winScope] != winCreds || (img.hasPushed && img.pushedScope == winScope && img.pushedGen == winCreds.generation) {
		d.releasePushLocksLocked(keys)
		return nil
	}
	auth := winCreds.auth
	gen := winCreds.generation
	d.mu.Unlock()

	err := d.authRefreshHook(ctx, img.key, ref, auth)
	d.mu.Lock()
	d.releasePushLocksLocked(keys)
	if err != nil {
		if d.creds[winScope] == winCreds && len(d.scopeImageKeysLocked(winScope)) > 0 {
			winCreds.failed = true
			d.forgetCheckedScopeLocked(winScope)
		}
		return fmt.Errorf("giving the provider the credentials of auth key %q under %s: %w (%w)", winScope.authKey, winScope.mountRoot, err, ErrUnavailable)
	}
	img.pushedScope = winScope
	img.pushedGen = gen
	img.hasPushed = true
	return nil
}

// scopeImageKeysLocked returns the canonical image keys of the images with
// holders in scope, sorted.
func (d *Driver) scopeImageKeysLocked(scope authScope) []string {
	var keys []string
	for k, h := range d.holders {
		if k.mountRoot == scope.mountRoot && h.authKey == scope.authKey && !slices.Contains(keys, h.imageKey) {
			keys = append(keys, h.imageKey)
		}
	}
	slices.Sort(keys)
	return keys
}

// refreshTarget is a mounted image to refresh, with the reference of a
// holder on it with the refreshed auth key.
type refreshTarget struct {
	imageKey string
	imageRef string
	digest   string
}

// refreshTargetsLocked returns the mounted images of imageKeys whose provider
// credentials come from scope, each with the reference of its holder in
// scope with the lowest holder ID.
func (d *Driver) refreshTargetsLocked(scope authScope, imageKeys []string) []refreshTarget {
	var targets []refreshTarget
	for _, imageKey := range imageKeys {
		img := d.images[imageKey]
		if img == nil || d.credsScopeForPushLocked(imageKey, scope) != scope {
			continue
		}
		var ref, id string
		for k, h := range d.holders {
			if k.mountRoot == scope.mountRoot && h.authKey == scope.authKey && h.imageKey == imageKey && (ref == "" || k.holderID < id) {
				ref, id = h.imageRef, k.holderID
			}
		}
		if ref == "" {
			continue
		}
		targets = append(targets, refreshTarget{imageKey: imageKey, imageRef: ref, digest: img.meta.digest})
	}
	return targets
}

// scopeFlightLocked returns an in-flight operation for an image with a holder
// in scope, or nil.
func (d *Driver) scopeFlightLocked(scope authScope) *imageOp {
	for _, imageKey := range d.scopeImageKeysLocked(scope) {
		if op := d.ops[imageKey]; op != nil {
			return op
		}
	}
	return nil
}

// credsScopeLocked returns the auth scope whose credentials the provider
// uses for the image imageKey: of the scopes with holders on it and
// credentials, the one with the highest generation, preferring those that
// have not failed. Each of them passed the registry's check for the image
// when its first holder was added.
func (d *Driver) credsScopeLocked(imageKey string) authScope {
	return d.credsScopeForPushLocked(imageKey, authScope{})
}

// credsScopeForPushLocked is credsScopeLocked treating pushing as non-failed,
// so a higher-generation scope retrying after a failure pushes its fresh
// credentials instead of being masked by a lower-generation scope.
func (d *Driver) credsScopeForPushLocked(imageKey string, pushing authScope) authScope {
	var best authScope
	var bestCreds *storedCreds
	bestFailed := false
	for k, h := range d.holders {
		if h.imageKey != imageKey || h.authKey == "" {
			continue
		}
		s := authScope{mountRoot: k.mountRoot, authKey: h.authKey}
		c := d.creds[s]
		if c == nil {
			continue
		}
		failed := c.failed && s != pushing
		if bestCreds == nil || cmp.Or(
			cmp.Compare(boolInt(bestFailed), boolInt(failed)),
			cmp.Compare(c.generation, bestCreds.generation),
			cmp.Compare(best.mountRoot, s.mountRoot),
			cmp.Compare(best.authKey, s.authKey),
		) > 0 {
			best, bestCreds, bestFailed = s, c, failed
		}
	}
	return best
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

// AuthKeysNeedingCredentialsFor returns the auth keys under mountRoot whose
// holders need credentials.
func (d *Driver) AuthKeysNeedingCredentialsFor(mountRoot string) []*imageprovider.AuthKeyRef {
	if mountRoot == "" {
		return nil
	}
	all := d.AuthKeysNeedingCredentials()
	var out []*imageprovider.AuthKeyRef
	for _, ref := range all {
		if ref.GetMountRoot() == mountRoot {
			out = append(out, ref)
		}
	}
	return out
}

// AuthKeysNeedingCredentials returns the auth keys whose holders need
// credentials now, sorted: those without credentials, for example after a
// restart, and those whose credentials the provider did not take or the
// registry rejected. It returns none when the driver reports
// AUTH_REFRESH_NOT_NEEDED or renews credentials itself.
func (d *Driver) AuthKeysNeedingCredentials() []*imageprovider.AuthKeyRef {
	if d.authRefresh != imageprovider.AuthRefresh_AUTH_REFRESH_REQUIRED || d.selfRenewal > 0 {
		return nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	need := make(map[authScope]bool)
	for k, h := range d.holders {
		if h.authKey == "" {
			continue
		}
		s := authScope{mountRoot: k.mountRoot, authKey: h.authKey}
		if c := d.creds[s]; c == nil || c.failed {
			need[s] = true
		}
	}
	scopes := slices.SortedFunc(maps.Keys(need), func(a, b authScope) int {
		return cmp.Or(cmp.Compare(a.mountRoot, b.mountRoot), cmp.Compare(a.authKey, b.authKey))
	})
	refs := make([]*imageprovider.AuthKeyRef, 0, len(scopes))
	for _, s := range scopes {
		refs = append(refs, &imageprovider.AuthKeyRef{MountRoot: s.mountRoot, AuthKey: s.authKey})
	}
	return refs
}

// credsLocked returns the credentials of scope, or nil. It first drops the
// credentials that no holder used for the grace period.
func (d *Driver) credsLocked(scope authScope) *storedCreds {
	d.pruneExpiredCredsLocked(time.Now())
	return d.creds[scope]
}

// pruneExpiredCredsLocked drops credentials that no holder has used for the
// credential grace period and clears their cached registry access checks.
func (d *Driver) pruneExpiredCredsLocked(now time.Time) {
	if len(d.creds) == 0 {
		return
	}
	active := d.activeScopesLocked()
	maps.DeleteFunc(d.creds, func(s authScope, c *storedCreds) bool {
		if _, inUse := active[s]; !inUse && now.Sub(c.lastUse) >= d.credentialGrace {
			d.forgetCheckedScopeLocked(s)
			return true
		}
		return false
	})
}

// forgetCheckedScopeLocked clears cached registry access checks for scope so
// rotated or replaced credentials are re-verified before serving cached images.
func (d *Driver) forgetCheckedScopeLocked(scope authScope) {
	maps.DeleteFunc(d.checked, func(k accessKey, _ int64) bool {
		return k.mountRoot == scope.mountRoot && k.authKey == scope.authKey
	})
}

// scheduleCredsSweepLocked arms or updates d.credsTimer to drop expired unused
// credentials from memory even when no RPCs arrive.
func (d *Driver) scheduleCredsSweepLocked() {
	if d.closed {
		return
	}
	var earliest time.Time
	if len(d.creds) > 0 {
		active := d.activeScopesLocked()
		for s, c := range d.creds {
			if _, inUse := active[s]; inUse {
				continue
			}
			exp := c.lastUse.Add(d.credentialGrace)
			if earliest.IsZero() || exp.Before(earliest) {
				earliest = exp
			}
		}
	}
	if d.credsTimer != nil {
		d.credsTimer.Stop()
		d.credsTimer = nil
	}
	d.credsTimerGen++
	if earliest.IsZero() {
		return
	}
	delay := max(time.Until(earliest), time.Nanosecond)
	gen := d.credsTimerGen
	d.credsTimer = time.AfterFunc(delay, func() {
		d.sweepExpiredCreds(gen)
	})
}

func (d *Driver) sweepExpiredCreds(gen uint64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed || d.credsTimerGen != gen {
		return
	}
	d.credsTimer = nil
	d.pruneExpiredCredsLocked(time.Now())
	d.scheduleCredsSweepLocked()
}

// touchCredsLocked restarts the grace period of scope's credentials, for
// example when a holder with them goes.
func (d *Driver) touchCredsLocked(scope authScope) {
	if c := d.creds[scope]; c != nil {
		c.lastUse = time.Now()
		d.scheduleCredsSweepLocked()
	}
}

// activeScopesLocked returns the set of auth scopes referenced by live holders.
func (d *Driver) activeScopesLocked() map[authScope]struct{} {
	active := make(map[authScope]struct{}, len(d.holders))
	for k, h := range d.holders {
		if h.authKey != "" {
			active[authScope{mountRoot: k.mountRoot, authKey: h.authKey}] = struct{}{}
		}
	}
	return active
}
