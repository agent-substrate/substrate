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
	"sync"
	"time"

	providerclient "github.com/ai-on-gke/image-provider-plugin/client"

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

// activeProviderLeases returns the IDs of the provider leases that the
// overlay specs under actorsDir record, sorted.
func activeProviderLeases(actorsDir string) ([]string, error) {
	var ids []string
	err := forEachOverlaySpec(actorsDir, func(_ string, spec *imagecache.OverlaySpec) {
		if spec.LeaseID != "" {
			ids = append(ids, spec.LeaseID)
		}
		for _, v := range spec.ImageVolumes {
			if v.LeaseID != "" {
				ids = append(ids, v.LeaseID)
			}
		}
	})
	if err != nil {
		return nil, err
	}
	slices.Sort(ids)
	return ids, nil
}

const (
	// providerReconcileTimeout bounds one ReconcileImages call, which runs
	// with providerLeaseTracker.mu held.
	providerReconcileTimeout = 30 * time.Second
	// providerReconcilePeriod is how often atelet reconciles the plugin's
	// leases while its instance_id stays the same, which drops the leases
	// whose release failed.
	providerReconcilePeriod = 5 * time.Minute
)

// providerLeaseTracker orders the provider leases that bundles take and return
// against reconciles, so the plugin never learns a lease set that misses a
// lease atelet holds. mu is held only for bookkeeping, except that a reconcile
// holds it across its RPC: the plugin would drop a lease taken after the
// reconcile read the specs if its prepare finished first.
type providerLeaseTracker struct {
	mu sync.Mutex
	// inflight holds the leases taken, or being taken, and not yet recorded
	// in an overlay spec.
	inflight map[string]bool
}

// take records that a bundle is about to take leaseID.
func (t *providerLeaseTracker) take(leaseID string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.inflight == nil {
		t.inflight = make(map[string]bool)
	}
	t.inflight[leaseID] = true
}

// forget drops leaseIDs once a spec records them or they are released.
func (t *providerLeaseTracker) forget(leaseIDs ...string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, id := range leaseIDs {
		delete(t.inflight, id)
	}
}

// removeSpec removes bundle's overlay spec, so that a reconcile sees its
// leases either all held or all gone.
func (t *providerLeaseTracker) removeSpec(bundle string) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	return os.Remove(filepath.Join(bundle, imagecache.OverlaySpecFileName))
}

// reconcileProviderLeases replaces the plugin's leases with those the overlay
// specs on the node record and those bundles are taking, and logs the leases
// the plugin lost.
func (s *Atelet) reconcileProviderLeases(ctx context.Context, actorsDir string) error {
	t := &s.providerLeases
	t.mu.Lock()
	defer t.mu.Unlock()
	ids, err := activeProviderLeases(actorsDir)
	if err != nil {
		return err
	}
	for id := range t.inflight {
		if !slices.Contains(ids, id) {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	rpcCtx, cancel := context.WithTimeout(ctx, providerReconcileTimeout)
	defer cancel()
	res, err := s.imageProvider.ReconcileImages(rpcCtx, ids)
	if err != nil {
		return fmt.Errorf("while reconciling leases with the image provider plugin: %w", err)
	}
	for _, l := range res.LostLeases {
		slog.WarnContext(ctx, "Image provider plugin lost a lease",
			slog.String("provider", s.imageProvider.Name()), slog.String("lease", l.LeaseID), slog.String("message", l.Message))
	}
	slog.InfoContext(ctx, "Reconciled image provider leases",
		slog.String("provider", s.imageProvider.Name()), slog.Int("leases", len(ids)), slog.Int("lost", len(res.LostLeases)))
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
}

// checkImageProvider asks the plugin for its info, and reconciles its leases
// when it reports a new instance_id or providerReconcilePeriod after the last
// reconcile. A failed reconcile with a new instance_id is retried on the next
// check.
func (s *Atelet) checkImageProvider(ctx context.Context, actorsDir string, c *providerCheck, now time.Time) {
	infoCtx, cancel := context.WithTimeout(ctx, imageProviderInfoTimeout)
	info, err := s.imageProvider.Info(infoCtx)
	cancel()
	if err != nil {
		slog.WarnContext(ctx, "Failed to get image provider plugin info", slog.Any("err", err))
		return
	}
	if info.InstanceID == "" {
		// A zero info means there is no plugin socket.
		if *info != (providerclient.PluginInfo{}) && !c.warnedNoInstance {
			slog.WarnContext(ctx, "Image provider plugin reports no instance_id; not reconciling its leases",
				slog.String("provider", info.ProviderName))
			c.warnedNoInstance = true
		}
		return
	}
	if info.InstanceID == c.instanceID && now.Sub(c.lastReconcile) < providerReconcilePeriod {
		return
	}
	c.lastReconcile = now
	if err := s.reconcileProviderLeases(ctx, actorsDir); err != nil {
		slog.WarnContext(ctx, "Failed to reconcile image provider leases", slog.Any("err", err))
		return
	}
	c.instanceID = info.InstanceID
}

// monitorImageProvider checks the plugin every imageProviderMonitorPeriod
// until ctx ends.
func (s *Atelet) monitorImageProvider(ctx context.Context, actorsDir string) {
	var c providerCheck
	ticker := time.NewTicker(imageProviderMonitorPeriod)
	defer ticker.Stop()
	for {
		s.checkImageProvider(ctx, actorsDir, &c, time.Now())
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
