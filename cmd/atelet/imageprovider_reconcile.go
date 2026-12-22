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
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	imageprovider "go.ate.dev/substrate/api/imageprovider/v1preview"
	providerclient "go.ate.dev/substrate/internal/imageprovider/client"
	"google.golang.org/grpc/status"

	"go.ate.dev/substrate/internal/ateattr"
	"go.ate.dev/substrate/internal/imagecache"
	"go.ate.dev/substrate/internal/proto/ateworkerpb"
)

const (
	// imageProviderMonitorPeriod is how often atelet checks the image
	// provider plugin.
	imageProviderMonitorPeriod = 2 * time.Second
	// imageProviderInfoTimeout bounds one Info call to the plugin.
	imageProviderInfoTimeout = 2 * time.Second
	// drainSuspendTimeout bounds one suspend of an actor with image provider
	// holders, checkpoint included.
	drainSuspendTimeout = 10 * time.Minute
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
		if !actor.IsDir() || strings.HasPrefix(actor.Name(), ".") {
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
	authKey  string
	actorUID string
}

// activeProviderHolders returns the provider holders that the overlay specs
// under actorsDir record, sorted by holder ID. If it cannot read some specs,
// it returns the holders it read and the errors.
func activeProviderHolders(actorsDir string) ([]providerHolder, error) {
	var holders []providerHolder
	err := forEachOverlaySpec(actorsDir, func(actorUID string, spec *imagecache.OverlaySpec) {
		if spec.HolderID != "" {
			holders = append(holders, providerHolder{spec.HolderID, spec.ImageRef, spec.AuthKey, actorUID})
		}
		for _, v := range spec.ImageVolumes {
			if v.HolderID != "" {
				holders = append(holders, providerHolder{v.HolderID, v.ImageRef, v.AuthKey, actorUID})
			}
		}
	})
	slices.SortFunc(holders, func(a, b providerHolder) int { return strings.Compare(a.holderID, b.holderID) })
	return holders, err
}

// imageProviderNeeded reports whether atelet needs a client for the image
// provider plugin: with the ImageProviderPlugin gate on, when a plugin socket
// exists (so ReconcileImages clears any persisted holders left after a reboot
// or failed release), or when overlay specs under actorsDir still record
// holders from when the gate was on. It returns true with the error when it
// cannot check the socket or read a spec.
func imageProviderNeeded(gateOn bool, socket, actorsDir string) (bool, error) {
	if gateOn {
		return true, nil
	}
	if socket != "" {
		avail, err := providerclient.IsSocketAvailable(socket)
		if err != nil {
			return true, err
		}
		if avail {
			return true, nil
		}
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
	// lost holds the holders that the last reconcile reported lost, that a
	// spec recorded then, and that were not removed or added again since.
	lost map[string]bool
	// changed is non-nil while a reconcile waits for the plugin, and holds
	// the holders added or removed meanwhile. The reconcile's answer is
	// stale for them.
	changed map[string]bool
}

// take records that a bundle is about to add holderID.
func (t *providerHolderTracker) take(holderID string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.inflight == nil {
		t.inflight = make(map[string]bool)
	}
	t.inflight[holderID] = true
	if t.changed != nil {
		t.changed[holderID] = true
	}
}

// forget drops holderIDs once a spec records them or they are removed.
func (t *providerHolderTracker) forget(holderIDs ...string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, id := range holderIDs {
		delete(t.inflight, id)
		delete(t.lost, id)
		if t.changed != nil {
			t.changed[id] = true
		}
	}
}

// lostHolders returns a copy of the lost holders.
func (t *providerHolderTracker) lostHolders() map[string]bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return maps.Clone(t.lost)
}

// removeSpec removes bundle's overlay spec, so that a reconcile lists its
// holders either all or none.
func (t *providerHolderTracker) removeSpec(bundle string) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	return os.Remove(filepath.Join(bundle, imagecache.OverlaySpecFileName))
}

// listForReconcile returns the holders that the overlay specs under actorsDir
// record, mapped to their actors, the IDs of those and of the inflight
// holders, and a Sequence() snapshot taken before it read them. It starts
// recording the holders that change until endReconcile.
func (t *providerHolderTracker) listForReconcile(actorsDir string, sequence func() int64) (map[string]string, []string, int64, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	snapshot := sequence()
	holders, err := activeProviderHolders(actorsDir)
	if err != nil {
		return nil, nil, 0, err
	}
	owners := make(map[string]string, len(holders))
	ids := make([]string, 0, len(holders)+len(t.inflight))
	for _, h := range holders {
		owners[h.holderID] = h.actorUID
		ids = append(ids, h.holderID)
	}
	for id := range t.inflight {
		if _, ok := owners[id]; !ok {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	t.changed = map[string]bool{}
	return owners, ids, snapshot, nil
}

// endReconcile replaces the lost holders with those in lost that owners maps
// to an actor and that did not change since listForReconcile, and returns
// them mapped to their actors.
func (t *providerHolderTracker) endReconcile(owners map[string]string, lost []providerclient.LostHolder) map[string]string {
	t.mu.Lock()
	defer t.mu.Unlock()
	changed := t.changed
	t.changed = nil
	t.lost = map[string]bool{}
	counted := map[string]string{}
	for _, h := range lost {
		// A holder whose PrepareImage has not reached the plugin yet may come
		// back lost, so only a holder a spec records counts.
		if uid, ok := owners[h.HolderID]; ok && !changed[h.HolderID] {
			t.lost[h.HolderID] = true
			counted[h.HolderID] = uid
		}
	}
	return counted
}

// abortReconcile stops recording changes after a failed reconcile.
func (t *providerHolderTracker) abortReconcile() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.changed = nil
}

// reconcileProviderHolders replaces the plugin's holders with those the
// overlay specs on the node record and those bundles are adding. It records
// the holders the plugin lost, so the monitor suspends their actors.
func (s *Atelet) reconcileProviderHolders(ctx context.Context, actorsDir string) error {
	t := &s.providerHolders
	owners, ids, snapshot, err := t.listForReconcile(actorsDir, s.imageProvider.Sequence)
	if err != nil {
		return err
	}
	rpcCtx, cancel := context.WithTimeout(ctx, providerReconcileTimeout)
	defer cancel()
	res, err := s.imageProvider.ReconcileImages(rpcCtx, ids, snapshot)
	if err != nil {
		t.abortReconcile()
		return fmt.Errorf("while reconciling holders with the image provider plugin: %w", err)
	}
	counted := t.endReconcile(owners, res.LostHolders)
	actors := map[string]bool{}
	for _, h := range res.LostHolders {
		attrs := []any{slog.String("provider", s.imageProvider.Name()), slog.String("holder", h.HolderID), slog.String("message", h.Message)}
		uid, ok := counted[h.HolderID]
		if !ok {
			slog.DebugContext(ctx, "Ignoring a lost image provider holder that atelet is adding or removing", attrs...)
			continue
		}
		actors[uid] = true
		slog.WarnContext(ctx, "Image provider plugin lost a holder", attrs...)
	}
	if len(actors) > 0 {
		// An actor asked to suspend before still has the holder, so ask
		// again.
		s.drain.reask(actors)
	}
	slog.InfoContext(ctx, "Reconciled image provider holders",
		slog.String("provider", s.imageProvider.Name()), slog.Int("holders", len(ids)),
		slog.Int("lost", len(res.LostHolders)))
	return nil
}

// actorsToSuspend returns the actors under actorsDir to suspend: those whose
// holders the plugin lost, and, if draining, every actor with a provider
// holder.
func (s *Atelet) actorsToSuspend(actorsDir string, draining bool) (map[string]bool, error) {
	lost := s.providerHolders.lostHolders()
	actors := map[string]bool{}
	if !draining && len(lost) == 0 {
		return actors, nil
	}
	holders, err := activeProviderHolders(actorsDir)
	if err != nil {
		return nil, err
	}
	for _, h := range holders {
		if draining || lost[h.holderID] {
			actors[h.actorUID] = true
		}
	}
	return actors, nil
}

// startProviderSuspends finds the actors running on the node whose provider
// holders the plugin lost, or with any provider holder while it drains, and has
// s.drain suspend those that are due. It lists the workers' actors only when
// a suspend can start. It returns how many suspends it started, and a func
// that waits for them.
func (s *Atelet) startProviderSuspends(ctx context.Context, actorsDir, workersDir string, draining bool) (int, func()) {
	actors, err := s.actorsToSuspend(actorsDir, draining)
	if err != nil {
		slog.WarnContext(ctx, "Failed to find the actors with image provider holders", slog.Any("err", err))
		return 0, func() {}
	}
	var candidates []drainCandidate
	if len(actors) > 0 && s.drain.due(actors) {
		reason := ateattr.ImageProviderSuspendReasonLost
		if draining {
			reason = ateattr.ImageProviderSuspendReasonDraining
		}
		if candidates, err = s.runningActors(ctx, workersDir, actors, reason); err != nil {
			slog.WarnContext(ctx, "Failed to list workers to suspend actors with image provider holders", slog.Any("err", err))
			return 0, func() {}
		}
		s.drain.notRunning(actors, candidates)
	}
	return s.drain.start(ctx, actors, candidates)
}

// runningActors returns the actors in actors that the workers under
// workersDir are running, to suspend for reason. It skips a worker that does
// not answer within statsRPCTimeout.
func (s *Atelet) runningActors(ctx context.Context, workersDir string, actors map[string]bool, reason string) ([]drainCandidate, error) {
	workers, err := os.ReadDir(workersDir)
	if err != nil {
		return nil, err
	}
	var candidates []drainCandidate
	// TODO: share this worker walk with statsPoller.collect. See #4105.
	for _, w := range workers {
		podUID := w.Name()
		if !w.IsDir() {
			continue
		}
		if _, err := os.Stat(workerSocketPath(podUID)); err != nil {
			continue
		}
		// One deadline over the dial and the call, as in statsPoller.collect.
		callCtx, cancel := context.WithTimeout(ctx, statsRPCTimeout)
		resp, err := s.activeWorkloads(callCtx, podUID)
		cancel()
		if err != nil {
			slog.DebugContext(ctx, "Skipping a worker that did not list its actors", slog.String("pod_uid", podUID), slog.Any("err", err))
			continue
		}
		for _, sample := range resp.GetSamples() {
			if actors[sample.GetActorUid()] {
				candidates = append(candidates, drainCandidate{
					podUID:   podUID,
					atespace: sample.GetAtespace(),
					name:     sample.GetActorName(),
					uid:      sample.GetActorUid(),
					reason:   reason,
				})
			}
		}
	}
	return candidates, nil
}

// activeWorkloads dials the worker podUID and lists the workloads it runs.
func (s *Atelet) activeWorkloads(ctx context.Context, podUID string) (*ateworkerpb.GetActiveWorkloadStatsResponse, error) {
	worker, release, err := s.dialWorker(podUID)
	if err != nil {
		return nil, err
	}
	defer release()
	return worker.GetActiveWorkloadStats(ctx, &ateworkerpb.GetActiveWorkloadStatsRequest{})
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
// unless a refresh is already due. It reports whether the plugin is in
// PLUGIN_STATE_DRAINING and whether the Info call succeeded.
func (s *Atelet) checkImageProvider(ctx context.Context, actorsDir string, c *providerCheck, now time.Time, refreshNow chan<- struct{}) (bool, bool) {
	infoCtx, cancel := context.WithTimeout(ctx, imageProviderInfoTimeout)
	info, err := s.imageProvider.Info(infoCtx)
	cancel()
	if err != nil {
		slog.WarnContext(ctx, "Failed to get image provider plugin info", slog.Any("err", err))
		return false, false
	}
	draining := info.State == imageprovider.PluginState_PLUGIN_STATE_DRAINING
	s.providerDraining.Store(draining)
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
		if noPlugin {
			s.providerCreds.reset()
			s.providerAuth.reset()
			c.credsInstanceID = ""
			c.instanceID = ""
			c.failures = 0
			c.retryAt = time.Time{}
			c.warnedNoInstance = false
		} else if !c.warnedNoInstance {
			slog.WarnContext(ctx, "Image provider plugin reports no instance_id; not reconciling its holders",
				slog.String("provider", info.ProviderName))
			c.warnedNoInstance = true
		}
		return draining, true
	}
	if info.InstanceID != c.credsInstanceID {
		// A new plugin usually starts without the credentials atelet set, so
		// forget them. If a plugin loses them some other way, PrepareImage
		// returns ErrCredentialsRequired and atelet sets them again. A new
		// plugin may also implement SetCredentials and should reconcile right
		// away without inheriting retry backoff from the previous instance.
		s.providerCreds.reset()
		s.providerAuth.clearUnsupported()
		c.credsInstanceID = info.InstanceID
		c.failures = 0
		c.retryAt = time.Time{}
		c.warnedNoInstance = false
	}
	isNew := info.InstanceID != c.instanceID
	due := isNew || c.failures > 0 || now.Sub(c.lastReconcile) >= providerReconcilePeriod
	if !due || now.Before(c.retryAt) {
		return draining, true
	}
	c.lastReconcile = now
	if err := s.reconcileProviderHolders(ctx, actorsDir); err != nil {
		c.failures++
		delay := providerReconcileRetryDelay(c.failures)
		c.retryAt = now.Add(delay)
		s.instruments.recordImageProviderReconcileFailure(ctx, s.imageProvider.Name(), providerErrorType(err, "overlay_spec"))
		slog.WarnContext(ctx, "Failed to reconcile image provider holders",
			slog.Int("failures", c.failures), slog.Duration("retry_in", delay), slog.Any("err", err))
		return draining, true
	}
	c.failures, c.retryAt = 0, time.Time{}
	if isNew {
		s.drain.forget()
	}
	c.instanceID = info.InstanceID
	return draining, true
}

// monitorImageProvider checks the plugin every imageProviderMonitorPeriod
// until ctx ends. A goroutine refreshes the registry credentials of the auth
// keys that need it every providerAuthRefreshPeriod, and right after the
// plugin reports auth keys that need credentials. It suspends the actors
// whose holders the last reconcile reported lost, and, while the plugin
// reports PLUGIN_STATE_DRAINING, every actor with a provider holder.
func (s *Atelet) monitorImageProvider(ctx context.Context, socket, actorsDir, workersDir string) {
	refreshNow := make(chan struct{}, 1)
	var wg sync.WaitGroup
	wg.Go(func() {
		s.runProviderAuthRefresh(ctx, socket, actorsDir, refreshNow)
	})
	defer wg.Wait()
	var c providerCheck
	ticker := time.NewTicker(imageProviderMonitorPeriod)
	defer ticker.Stop()
	for {
		if draining, ok := s.checkImageProvider(ctx, actorsDir, &c, time.Now(), refreshNow); ok {
			// Suspends run in the background, drainSuspendConcurrency at a
			// time. Each tick starts those that are due. Skip on an Info error
			// so a transient failure does not clear drain backoff.
			s.startProviderSuspends(ctx, actorsDir, workersDir, draining)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
