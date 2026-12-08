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

package authz

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/openfga/openfga/pkg/storage"
	"github.com/openfga/openfga/pkg/storage/cache/keys"
	"github.com/openfga/openfga/pkg/storage/storagewrappers"
)

// CheckCache coordinates generation-based invalidation between OpenFGA's tuple
// iterator cache and Authorizer's scope-level Check cache. Create one with
// NewOpenFGAServerWithCache and pass it to New via WithCheckCache; a nil
// *CheckCache disables in-memory caching.
type CheckCache struct {
	inner *checkCache
}

// checkCache backs OpenFGA's tuple iterator cache and coordinates local
// generation-based invalidation with Authorizer's scope-level Check cache.
// Invalidate records the invalidation timestamp and bumps generation atomically
// so both OpenFGA tuple iterators (including pre-commit reads whose background
// Stop/flush finishes after Invalidate) and scope-level Check entries written
// before a local policy mutation read as absent immediately, while peer
// replicas age entries out within the configured TTL budget.
type checkCache struct {
	lru           *storage.InMemoryLRUCache[any]
	scopeTTL      time.Duration
	generation    atomic.Uint64
	invalidatedAt atomic.Pointer[time.Time]
	stopOnce      sync.Once
}

type cachedEntry struct {
	generation uint64
	value      any
}

func newCheckCache(limit int64, scopeTTL time.Duration) (*checkCache, error) {
	lru, err := storage.NewInMemoryLRUCache(storage.WithMaxCacheSize[any](limit))
	if err != nil {
		return nil, err
	}
	return &checkCache{lru: lru, scopeTTL: scopeTTL}, nil
}

func (c *checkCache) Get(key keys.Key) any {
	entry, ok := c.lru.Get(key).(cachedEntry)
	if !ok {
		return nil
	}
	if entry.generation != c.generation.Load() || isStaleIteratorEntry(entry.value, c.invalidatedAt.Load()) {
		c.lru.Delete(key)
		return nil
	}
	return entry.value
}

func (c *checkCache) Set(key keys.Key, value any, ttl time.Duration) {
	if isStaleIteratorEntry(value, c.invalidatedAt.Load()) {
		return
	}
	c.lru.Set(key, cachedEntry{generation: c.generation.Load(), value: value}, ttl)
}

func (c *checkCache) Delete(key keys.Key) { c.lru.Delete(key) }

func (c *checkCache) Stop() {
	c.stopOnce.Do(func() {
		c.lru.Stop()
	})
}

func (c *checkCache) Invalidate() {
	if c == nil {
		return
	}
	now := time.Now()
	for {
		prev := c.invalidatedAt.Load()
		if prev != nil && !now.After(*prev) {
			break
		}
		if c.invalidatedAt.CompareAndSwap(prev, &now) {
			break
		}
	}
	c.generation.Add(1)
}

// isStaleIteratorEntry reports whether value is an OpenFGA iterator cache entry
// whose read timestamp (LastModified) does not strictly follow invalidatedAt.
// OpenFGA's cachedIterator flushes on Stop(), often asynchronously, so a read
// started before a local policy mutation can flush after Invalidate() under the
// new generation; rejecting entries with LastModified <= invalidatedAt closes
// that race.
func isStaleIteratorEntry(value any, invalidatedAt *time.Time) bool {
	if invalidatedAt == nil {
		return false
	}
	switch e := value.(type) {
	case *storage.TupleIteratorCacheEntry:
		return e != nil && !e.LastModified.After(*invalidatedAt)
	case *storagewrappers.V2IteratorCacheEntry:
		return e != nil && !e.LastModified.After(*invalidatedAt)
	}
	return false
}
