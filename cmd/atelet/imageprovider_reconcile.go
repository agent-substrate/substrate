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
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	imageprovider "github.com/ai-on-gke/image-provider-plugin/api/imageprovider/v1alpha1"
	"google.golang.org/grpc/status"

	"go.ate.dev/substrate/internal/imagecache"
)

const (
	// imageProviderMonitorPeriod is how often atelet checks the image
	// provider plugin.
	imageProviderMonitorPeriod = 2 * time.Second
	// imageProviderInfoTimeout bounds one Info call to the plugin.
	imageProviderInfoTimeout = 2 * time.Second
)

// forEachOverlaySpec calls fn with each actor UID under actorsDir and the
// overlay spec of each of its bundles. It returns the errors of the bundles
// it could not read, so a caller that needs every spec can fail closed.
func forEachOverlaySpec(actorsDir string, fn func(actorUID string, spec *imagecache.OverlaySpec)) error {
	actors, err := os.ReadDir(actorsDir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("while listing actors dir %q: %w", actorsDir, err)
	}
	var errs []error
	for _, actor := range actors {
		if !actor.IsDir() {
			continue
		}
		bundlesDir := filepath.Join(actorsDir, actor.Name(), "bundles")
		bundles, err := os.ReadDir(bundlesDir)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("while listing bundles dir %q: %w", bundlesDir, err))
			continue
		}
		for _, bundle := range bundles {
			if !bundle.IsDir() {
				continue
			}
			spec, err := imagecache.ReadSpec(filepath.Join(bundlesDir, bundle.Name()))
			if err != nil {
				errs = append(errs, err)
				continue
			}
			if spec != nil {
				fn(actor.Name(), spec)
			}
		}
	}
	return errors.Join(errs...)
}

// providerHolder is a provider holder that an overlay spec records.
type providerHolder struct {
	holderID string
	imageRef string
}

// activeProviderHolders returns the provider holders that the overlay specs
// under actorsDir record, sorted by holder ID. If it cannot read some specs,
// it returns the holders it read and the errors.
func activeProviderHolders(actorsDir string) ([]providerHolder, error) {
	var holders []providerHolder
	err := forEachOverlaySpec(actorsDir, func(_ string, spec *imagecache.OverlaySpec) {
		if spec.HolderID != "" {
			holders = append(holders, providerHolder{spec.HolderID, spec.ImageRef})
		}
		for _, v := range spec.ImageVolumes {
			if v.HolderID != "" {
				holders = append(holders, providerHolder{v.HolderID, v.ImageRef})
			}
		}
	})
	slices.SortFunc(holders, func(a, b providerHolder) int { return strings.Compare(a.holderID, b.holderID) })
	return holders, err
}

// imageProviderNeeded reports whether atelet needs a client for the image
// provider plugin: with the ImageProviderPlugin gate on, or to remove and
// reconcile the holders that overlay specs under actorsDir record from when
// the gate was on. It returns true with the error when it cannot read a
// spec, since that spec may record a holder.
func imageProviderNeeded(gateOn bool, actorsDir string) (bool, error) {
	if gateOn {
		return true, nil
	}
	holders, err := activeProviderHolders(actorsDir)
	if err != nil {
		return true, err
	}
	return len(holders) > 0, nil
}

const (
	// providerReconcileTimeout bounds one ReconcileImages call.
	providerReconcileTimeout = 30 * time.Second
	// providerReconcilePeriod is how often atelet reconciles the plugin's
	// holders while its instance_id stays the same, which drops the holders
	// whose release failed.
	providerReconcilePeriod = 5 * time.Minute
	// providerReconcileRetryMin and providerReconcileRetryMax bound the
	// backoff after a failed reconcile.
	providerReconcileRetryMin = 2 * time.Second
	providerReconcileRetryMax = time.Minute
)

// providerReconcileRetryDelay returns the backoff after failures failed
// reconciles in a row.
func providerReconcileRetryDelay(failures int) time.Duration {
	d := providerReconcileRetryMin
	for range failures - 1 {
		d *= 2
		if d >= providerReconcileRetryMax {
			return providerReconcileRetryMax
		}
	}
	return d
}

// providerErrorType returns the gRPC status code of a failed plugin call, or
// other for an error without one.
func providerErrorType(err error, other string) string {
	if st, ok := status.FromError(err); ok {
		return st.Code().String()
	}
	return other
}

// providerHolderTracker tracks the provider holders that bundles add and
// remove, so a reconcile lists every holder atelet has. A reconcile lists the
// holders under mu with a Sequence() snapshot, and the plugin keeps the
// holders whose PrepareImage stamped a later sequence. So bundles may add
// holders while the ReconcileImages call runs. Only the monitor goroutine
// reconciles, so one reconcile runs at a time.
type providerHolderTracker struct {
	mu sync.Mutex
	// inflight holds the holders added, or being added, and not yet recorded
	// in an overlay spec.
	inflight map[string]bool
}

// take records that a bundle is about to add holderID.
func (t *providerHolderTracker) take(holderID string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.inflight == nil {
		t.inflight = make(map[string]bool)
	}
	t.inflight[holderID] = true
}

// forget drops holderIDs once a spec records them or they are removed.
func (t *providerHolderTracker) forget(holderIDs ...string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, id := range holderIDs {
		delete(t.inflight, id)
	}
}

// removeSpec removes bundle's overlay spec, so that a reconcile lists its
// holders either all or none.
func (t *providerHolderTracker) removeSpec(bundle string) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	return os.Remove(filepath.Join(bundle, imagecache.OverlaySpecFileName))
}

// listForReconcile returns the IDs of the holders that the overlay specs
// under actorsDir record and of the inflight holders, the set of the former,
// and a Sequence() snapshot taken before it read them.
func (t *providerHolderTracker) listForReconcile(actorsDir string, sequence func() int64) ([]string, map[string]bool, int64, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	snapshot := sequence()
	holders, err := activeProviderHolders(actorsDir)
	if err != nil {
		return nil, nil, 0, err
	}
	recorded := make(map[string]bool, len(holders))
	ids := make([]string, 0, len(holders)+len(t.inflight))
	for _, h := range holders {
		recorded[h.holderID] = true
		ids = append(ids, h.holderID)
	}
	for id := range t.inflight {
		if !recorded[id] {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	return ids, recorded, snapshot, nil
}

// reconcileProviderHolders replaces the plugin's holders with those the
// overlay specs on the node record and those bundles are adding, and logs the
// holders the plugin lost.
func (s *Atelet) reconcileProviderHolders(ctx context.Context, actorsDir string) error {
	ids, recorded, snapshot, err := s.providerHolders.listForReconcile(actorsDir, s.imageProvider.Sequence)
	if err != nil {
		return err
	}
	rpcCtx, cancel := context.WithTimeout(ctx, providerReconcileTimeout)
	defer cancel()
	res, err := s.imageProvider.ReconcileImages(rpcCtx, ids, snapshot)
	if err != nil {
		return fmt.Errorf("while reconciling holders with the image provider plugin: %w", err)
	}
	for _, h := range res.LostHolders {
		attrs := []any{slog.String("provider", s.imageProvider.Name()), slog.String("holder", h.HolderID), slog.String("message", h.Message)}
		// A holder whose PrepareImage has not reached the plugin yet may come
		// back lost, so only a holder a spec records counts.
		if !recorded[h.HolderID] {
			slog.DebugContext(ctx, "Ignoring a lost image provider holder that atelet is adding", attrs...)
			continue
		}
		slog.WarnContext(ctx, "Image provider plugin lost a holder", attrs...)
	}
	slog.InfoContext(ctx, "Reconciled image provider holders",
		slog.String("provider", s.imageProvider.Name()), slog.Int("holders", len(ids)), slog.Int("lost", len(res.LostHolders)))
	return nil
}

// providerCheck is what the monitor remembers between checks of the plugin.
type providerCheck struct {
	// instanceID is the instance_id of the plugin atelet last reconciled
	// with.
	instanceID    string
	lastReconcile time.Time
	// warnedNoInstance is set once atelet warned about a plugin that
	// reports no instance_id.
	warnedNoInstance bool
	// credsInstanceID is the instance_id of the plugin the credentials
	// atelet set belong to.
	credsInstanceID string
	// failures counts the reconciles that failed in a row, and retryAt is
	// when the monitor tries again.
	failures int
	retryAt  time.Time
	// needing holds the auth keys, sorted, that the plugin last reported
	// as needing credentials.
	needing []string
}

// checkImageProvider asks the plugin for its info, and reconciles its holders
// when it reports a new instance_id or providerReconcilePeriod after the last
// reconcile. It retries a failed reconcile with a backoff from
// providerReconcileRetryMin to providerReconcileRetryMax. When the plugin
// reports a new set of auth keys that need credentials, it sends on refreshNow
// unless a refresh is already due.
func (s *Atelet) checkImageProvider(ctx context.Context, actorsDir string, c *providerCheck, now time.Time, refreshNow chan<- struct{}) {
	infoCtx, cancel := context.WithTimeout(ctx, imageProviderInfoTimeout)
	info, err := s.imageProvider.Info(infoCtx)
	cancel()
	if err != nil {
		slog.WarnContext(ctx, "Failed to get image provider plugin info", slog.Any("err", err))
		return
	}
	keys := slices.Sorted(slices.Values(info.AuthKeysNeedingCredentials))
	if len(keys) > 0 {
		s.providerCreds.drop(keys...)
		s.providerAuth.require(keys)
		if !slices.Equal(keys, c.needing) {
			select {
			case refreshNow <- struct{}{}:
			default:
				// A refresh is already due.
			}
		}
	}
	c.needing = keys
	if info.InstanceID == "" {
		// A zero info means there is no plugin socket.
		noPlugin := info.ProviderName == "" && info.State == imageprovider.PluginState_PLUGIN_STATE_UNSPECIFIED && len(info.AuthKeysNeedingCredentials) == 0
		if !noPlugin && !c.warnedNoInstance {
			slog.WarnContext(ctx, "Image provider plugin reports no instance_id; not reconciling its holders",
				slog.String("provider", info.ProviderName))
			c.warnedNoInstance = true
		}
		return
	}
	if info.InstanceID != c.credsInstanceID {
		// A new plugin usually starts without the credentials atelet set, so
		// forget them. If a plugin loses them some other way, PrepareImage
		// returns ErrCredentialsRequired and atelet sets them again. A new
		// plugin may also implement SetCredentials.
		s.providerCreds.reset()
		s.providerAuth.clearUnsupported()
		c.credsInstanceID = info.InstanceID
	}
	isNew := info.InstanceID != c.instanceID
	due := isNew || c.failures > 0 || now.Sub(c.lastReconcile) >= providerReconcilePeriod
	if !due || now.Before(c.retryAt) {
		return
	}
	c.lastReconcile = now
	if err := s.reconcileProviderHolders(ctx, actorsDir); err != nil {
		c.failures++
		delay := providerReconcileRetryDelay(c.failures)
		c.retryAt = now.Add(delay)
		s.instruments.recordImageProviderReconcileFailure(ctx, s.imageProvider.Name(), providerErrorType(err, "overlay_spec"))
		slog.WarnContext(ctx, "Failed to reconcile image provider holders",
			slog.Int("failures", c.failures), slog.Duration("retry_in", delay), slog.Any("err", err))
		return
	}
	c.failures, c.retryAt = 0, time.Time{}
	c.instanceID = info.InstanceID
}

// monitorImageProvider checks the plugin every imageProviderMonitorPeriod
// until ctx ends. A goroutine refreshes the registry credentials of the auth
// keys that need it every providerAuthRefreshPeriod, and right after the
// plugin reports auth keys that need credentials.
func (s *Atelet) monitorImageProvider(ctx context.Context, socket, actorsDir string) {
	refreshNow := make(chan struct{}, 1)
	go s.runProviderAuthRefresh(ctx, socket, actorsDir, refreshNow)
	var c providerCheck
	ticker := time.NewTicker(imageProviderMonitorPeriod)
	defer ticker.Stop()
	for {
		s.checkImageProvider(ctx, actorsDir, &c, time.Now(), refreshNow)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
