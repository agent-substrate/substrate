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

package controlapi

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/internal/volume"
	"go.ate.dev/substrate/internal/volume/csi"
)

var errServiceClosed = errors.New("controlapi: service closed")

type csiPluginCacheKey struct {
	controllerHost string
	controllerPort int32
	tlsEnabled     bool
	tlsServerName  string
}

func newCSIPluginCacheKey(driver *ateapi.CsiDriver) csiPluginCacheKey {
	return csiPluginCacheKey{
		controllerHost: driver.GetControllerEndpoint().GetHost(),
		controllerPort: driver.GetControllerEndpoint().GetPort(),
		tlsEnabled:     driver.GetTls() != nil,
		tlsServerName:  driver.GetTls().GetServerName(),
	}
}

// csiPluginEntry holds a cached CSI controller plugin connection and tracks
// active callers so the gRPC connection stays open while RPCs are in flight.
//
// Lifecycle:
//   - Added: installCSIPlugin creates an entry with refs=1 (the cache's own
//     reference), inserts it into s.csiPlugins[driverName], and returns an
//     acquired lease for the dialing caller.
//   - Leased: lookupCSIPlugin and installCSIPlugin call acquire under s.mu,
//     incrementing refs and returning a one-shot release callback.
//   - Evicted/deleted: an entry is removed from s.csiPlugins when
//     installCSIPlugin replaces it with a new key (endpoint or TLS changed),
//     when evictCSIPlugin runs after GetCSIDriverByDriverName returns
//     store.ErrNotFound (or s.impl is nil), or when Close clears s.csiPlugins.
//   - Retired and closed: the caller that removed the entry calls retire
//     outside s.mu, setting retired=true and dropping the cache's reference.
//     Whichever of retire or release drops refs to zero calls plugin.Close.
type csiPluginEntry struct {
	key     csiPluginCacheKey
	mu      sync.Mutex
	refs    int
	retired bool
	plugin  *csi.Plugin
}

func newCSIPluginEntry(key csiPluginCacheKey, p *csi.Plugin) *csiPluginEntry {
	return &csiPluginEntry{key: key, refs: 1, plugin: p}
}

func (e *csiPluginEntry) acquire() func() {
	e.mu.Lock()
	e.refs++
	e.mu.Unlock()
	return sync.OnceFunc(e.release)
}

func (e *csiPluginEntry) release() {
	e.mu.Lock()
	e.refs--
	shouldClose := e.retired && e.refs == 0
	p := e.plugin
	e.mu.Unlock()
	if shouldClose {
		_ = p.Close()
	}
}

func (e *csiPluginEntry) retire() {
	if e == nil {
		return
	}
	e.mu.Lock()
	if e.retired {
		e.mu.Unlock()
		return
	}
	e.retired = true
	e.refs--
	shouldClose := e.refs == 0
	p := e.plugin
	e.mu.Unlock()
	if shouldClose {
		_ = p.Close()
	}
}

func noopRelease() {}

func (s *RPCService) resolveCSIDriver(ctx context.Context, driverName string) (*ateapi.CsiDriver, bool, error) {
	if s.impl == nil {
		return nil, true, fmt.Errorf("failed to retrieve CsiDriver for %q: store not configured", driverName)
	}
	driver, err := s.impl.GetCSIDriverByDriverName(ctx, driverName)
	if err == nil {
		return driver, false, nil
	}
	if errors.Is(err, store.ErrNotFound) {
		return nil, true, fmt.Errorf("failed to retrieve CsiDriver for %q: not found", driverName)
	}
	return nil, false, fmt.Errorf("failed to retrieve CsiDriver for %q: %w", driverName, err)
}

// Close retires all cached dynamic CSI controller plugins and stops caching new ones.
func (s *RPCService) Close() {
	toRetire := s.closeCSIPluginCache()
	for _, entry := range toRetire {
		entry.retire()
	}
}

func (s *RPCService) closeCSIPluginCache() []*csiPluginEntry {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	s.csiPluginGen++
	toRetire := make([]*csiPluginEntry, 0, len(s.csiPlugins))
	for _, entry := range s.csiPlugins {
		toRetire = append(toRetire, entry)
	}
	clear(s.csiPlugins)
	return toRetire
}

func (s *RPCService) snapshotCSIPluginGen() (uint64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return 0, errServiceClosed
	}
	return s.csiPluginGen, nil
}

func (s *RPCService) evictCSIPlugin(driverName string, startGen uint64) (evicted *csiPluginEntry, retry bool, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, false, errServiceClosed
	}
	if s.csiPluginGen != startGen {
		return nil, s.csiPlugins[driverName] != nil, nil
	}
	evicted = s.csiPlugins[driverName]
	delete(s.csiPlugins, driverName)
	// Bump even when absent so a concurrent slow dial for this deleted driver
	// retries instead of installing a stale connection.
	s.csiPluginGen++
	return evicted, false, nil
}

func (s *RPCService) lookupCSIPlugin(driverName string, key csiPluginCacheKey, startGen uint64) (volume.VolumePluginControlPlane, func(), bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, nil, false, errServiceClosed
	}
	if entry := s.csiPlugins[driverName]; entry != nil && entry.key == key {
		return entry.plugin, entry.acquire(), false, nil
	}
	if s.csiPluginGen != startGen {
		return nil, nil, true, nil
	}
	return nil, nil, false, nil
}

func (s *RPCService) installCSIPlugin(driverName string, key csiPluginCacheKey, startGen uint64, dialed *csi.Plugin) (plugin volume.VolumePluginControlPlane, release func(), evicted *csiPluginEntry, retry bool, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, nil, nil, false, errServiceClosed
	}
	if entry := s.csiPlugins[driverName]; entry != nil && entry.key == key {
		return entry.plugin, entry.acquire(), nil, false, nil
	}
	if s.csiPluginGen != startGen {
		return nil, nil, nil, true, nil
	}
	if s.csiPlugins == nil {
		s.csiPlugins = make(map[string]*csiPluginEntry)
	}
	evicted = s.csiPlugins[driverName]
	next := newCSIPluginEntry(key, dialed)
	s.csiPlugins[driverName] = next
	s.csiPluginGen++
	return dialed, next.acquire(), evicted, false, nil
}

func (s *RPCService) getPluginOnce(ctx context.Context, driverName string) (volume.VolumePluginControlPlane, func(), bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, false, err
	}

	// 1. Capture the cache generation before reading Postgres so we can detect
	// concurrent updates, evictions, or Close() calls during the lookup.
	startGen, err := s.snapshotCSIPluginGen()
	if err != nil {
		return nil, nil, false, err
	}

	// 2. Load the current CsiDriver configuration from Postgres. If the driver
	// is missing, evict any cached plugin unless a newer generation took over.
	cfg, evictOnErr, err := s.resolveCSIDriver(ctx, driverName)
	if err != nil {
		if !evictOnErr {
			return nil, nil, false, err
		}
		evicted, retry, evictErr := s.evictCSIPlugin(driverName, startGen)
		evicted.retire()
		if evictErr != nil {
			return nil, nil, false, evictErr
		}
		return nil, nil, retry, err
	}

	// 3. Reuse a cached plugin when its endpoint and TLS settings still match.
	key := newCSIPluginCacheKey(cfg)
	plugin, release, retry, err := s.lookupCSIPlugin(driverName, key, startGen)
	if err != nil || retry || plugin != nil {
		return plugin, release, retry, err
	}

	// 4. Dial a new CSI controller plugin outside the cache lock.
	dialed, err := csi.NewCSIControllerPlugin(ctx, cfg, driverName)
	if err != nil {
		return nil, nil, false, err
	}

	// 5. Install the dialed plugin if the cache generation did not change while
	// dialing; otherwise close the duplicate connection and retry or reuse.
	plugin, release, evicted, retry, err := s.installCSIPlugin(driverName, key, startGen, dialed)
	if err != nil || retry || plugin != dialed {
		_ = dialed.Close()
	}
	evicted.retire()
	return plugin, release, retry, err
}

// GetPlugin retrieves a CSI volume plugin by driver name from the stored
// CsiDriver in Postgres.
func (s *RPCService) GetPlugin(ctx context.Context, driverName string) (volume.VolumePluginControlPlane, func(), error) {
	if plugin, ok := s.staticVolumePlugins[driverName]; ok {
		return plugin, noopRelease, nil
	}
	for {
		plugin, release, retry, err := s.getPluginOnce(ctx, driverName)
		if !retry {
			return plugin, release, err
		}
	}
}
