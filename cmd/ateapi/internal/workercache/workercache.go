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

// Package workercache maintains an in-memory view of all workers, kept current
// via store.Interface.WatchWorkers. It exposes Workers() for fast O(1) reads
// during actor scheduling and is the natural home for future indices (by node,
// by label, etc.) as scheduling requirements grow.
package workercache

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"k8s.io/apimachinery/pkg/util/wait"
)

const (
	// relistPageSize is the page size used for the relist.
	relistPageSize = 1000

	// relistJitterFactor spreads periodic relists across [1.0, 1.0+factor] of
	// relistInterval so multiple ate-api-server replicas started together do not
	// stampede PostgreSQL with synchronized full-table ListWorkers scans.
	relistJitterFactor = 0.2
)

// Cache maintains an in-memory snapshot of all workers.
//
// TODO: add metrics — at minimum a gauge for worker count, a counter for
// resync events, and a counter for failed worker-watch notifications.
type Cache struct {
	store          workerListWatcher
	relistInterval time.Duration

	mu      sync.RWMutex
	workers map[string]*ateapi.Worker
	// deletedUIDs holds the UIDs of deleted workers and when each was
	// deleted, so a replayed event for one doesn't re-add it.
	deletedUIDs map[string]time.Time
	handlers    []func(*ateapi.Worker)

	ready atomic.Bool
}

// AddHandler registers handler to be called with every Worker the cache holds
// now, every Worker a watch event creates or updates, and every Worker a relist
// finds new or at a different version, so a change a missed event carried
// still reaches it. It runs on the goroutine applying the change and must not
// block.
func (c *Cache) AddHandler(handler func(*ateapi.Worker)) {
	c.mu.Lock()
	c.handlers = append(c.handlers, handler)
	current := make([]*ateapi.Worker, 0, len(c.workers))
	for _, w := range c.workers {
		current = append(current, w)
	}
	c.mu.Unlock()
	for _, w := range current {
		handler(w)
	}
}

// notify calls handlers with each of workers.
func notify(handlers []func(*ateapi.Worker), workers ...*ateapi.Worker) {
	for _, h := range handlers {
		for _, w := range workers {
			h(w)
		}
	}
}

// New creates a Cache backed by a given store. relistInterval must be positive
// and controls how often the cache performs a full ListWorkers to recover from
// state drifts caused by missing WorkerWatch events (jittered up to +20% to
// avoid synchronized relists across replicas).
func New(store workerListWatcher, relistInterval time.Duration) *Cache {
	if relistInterval <= 0 {
		panic(fmt.Sprintf("workercache: relistInterval must be positive, got %v", relistInterval))
	}
	return &Cache{
		store:          store,
		relistInterval: relistInterval,
		workers:        make(map[string]*ateapi.Worker),
		deletedUIDs:    make(map[string]time.Time),
	}
}

// workerListWatcher enumerates the exact storage methods needed by this
// package and nothing more.
type workerListWatcher interface {
	WatchWorkers(ctx context.Context) (*store.WorkerWatch, error)
	ListWorkers(ctx context.Context, opts store.ListOptions) (store.ListResponse[*ateapi.Worker], error)
}

// Start syncs the cache synchronously, then spawns a background goroutine
// that streams updates, relists periodically, and resyncs on connection loss.
// Returns as soon as the initial sync succeeds.
func (c *Cache) Start(ctx context.Context) error {
	watch, err := c.sync(ctx)
	if err != nil {
		return err
	}
	c.ready.Store(true)
	go c.watchEvents(ctx, watch)
	return nil
}

// Workers returns a snapshot of all currently known workers. The returned
// slice and its elements must not be modified by the caller. Returns an error
// if the cache is not ready (brief window during reconnect); callers are
// expected to retry.
func (c *Cache) Workers() ([]*ateapi.Worker, error) {
	if !c.ready.Load() {
		return nil, fmt.Errorf("worker cache not ready")
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]*ateapi.Worker, 0, len(c.workers))
	for _, w := range c.workers {
		out = append(out, w)
	}
	return out, nil
}

// Worker returns the worker with the given name.
func (c *Cache) Worker(name string) (*ateapi.Worker, error) {
	if !c.ready.Load() {
		return nil, fmt.Errorf("worker cache not ready")
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	worker, ok := c.workers[name]
	if !ok {
		return nil, store.ErrNotFound
	}
	return worker, nil
}

// Forget removes incarnation uid of the named worker, which a store write
// proved no longer exists. The normal delete watch remains authoritative, but
// this closes the short race in which scheduling selected a worker just after
// its row was deleted and before the watch event reached the cache. A newer
// incarnation under the same name is left alone.
func (c *Cache) Forget(name, uid string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.recordDeleted(name, uid, time.Now())
}

func (c *Cache) sync(ctx context.Context) (*store.WorkerWatch, error) {
	watch, err := c.store.WatchWorkers(ctx)
	if err != nil {
		return nil, fmt.Errorf("WatchWorkers: %w", err)
	}
	if err := c.relist(ctx); err != nil {
		watch.Close()
		return nil, err
	}
	return watch, nil
}

func (c *Cache) relist(ctx context.Context) error {
	var workers []*ateapi.Worker
	pageToken := ""
	for {
		page, err := c.store.ListWorkers(ctx, store.ListOptions{PageSize: relistPageSize, PageToken: pageToken})
		if err != nil {
			return fmt.Errorf("ListWorkers: %w", err)
		}
		workers = append(workers, page.Items...)
		if !page.HasNextPage() {
			break
		}
		pageToken = page.NextPageToken
	}
	newMap := make(map[string]*ateapi.Worker, len(workers))
	for _, w := range workers {
		newMap[workerKey(w)] = w
	}
	now := time.Now()
	c.mu.Lock()
	// The outbox replays an event well within relistInterval, so an older
	// tombstone has nothing left to fence.
	for uid, deleted := range c.deletedUIDs {
		if now.Sub(deleted) > c.relistInterval {
			delete(c.deletedUIDs, uid)
		}
	}
	var changed []*ateapi.Worker
	for key, w := range newMap {
		// The list shows this incarnation exists.
		delete(c.deletedUIDs, w.GetMetadata().GetUid())
		old, ok := c.workers[key]
		if !ok || old.GetMetadata().GetVersion() != w.GetMetadata().GetVersion() {
			changed = append(changed, w)
		}
	}
	c.workers = newMap
	handlers := c.handlers
	c.mu.Unlock()
	slog.InfoContext(ctx, "worker cache synced", slog.Int("count", len(newMap)), slog.Int("changed", len(changed)))
	notify(handlers, changed...)
	return nil
}

func (c *Cache) nextRelistDelay() time.Duration {
	return wait.Jitter(c.relistInterval, relistJitterFactor)
}

func (c *Cache) watchEvents(ctx context.Context, watch *store.WorkerWatch) {
	timer := time.NewTimer(c.nextRelistDelay())
	defer timer.Stop()
	for {
		select {
		case event, ok := <-watch.Events:
			if !ok {
				c.ready.Store(false)
				watch.Close()
				if ctx.Err() != nil {
					return
				}
				slog.WarnContext(ctx, "worker cache: watch channel closed, resyncing")
				watch = c.resync(ctx)
				if watch == nil {
					return // context cancelled
				}
				c.ready.Store(true)
				// resync just completed a full relist; push the next periodic
				// relist out by a fresh jittered interval.
				timer.Reset(c.nextRelistDelay())
			} else {
				c.applyEvent(event)
			}
		case <-timer.C:
			if err := c.relist(ctx); err != nil {
				slog.WarnContext(ctx, "worker cache: periodic relist failed", slog.Any("err", err))
			}
			timer.Reset(c.nextRelistDelay())
		case <-ctx.Done():
			c.ready.Store(false)
			watch.Close()
			return
		}
	}
}

func (c *Cache) resync(ctx context.Context) *store.WorkerWatch {
	backoff := wait.Backoff{
		Duration: time.Second,
		Factor:   2.0,
		Cap:      30 * time.Second,
		Steps:    5,
	}
	var watch *store.WorkerWatch
	_ = backoff.DelayFunc().Until(ctx, true, false, func(ctx context.Context) (bool, error) {
		var err error
		watch, err = c.sync(ctx)
		if err != nil {
			slog.WarnContext(ctx, "worker cache resync failed", slog.Any("err", err))
			return false, nil
		}
		return true, nil
	})
	return watch
}

func (c *Cache) applyEvent(event store.WorkerEvent) {
	key := workerKey(event.Worker)
	c.mu.Lock()
	var handlers []func(*ateapi.Worker)
	switch event.Type {
	case store.WorkerEventDeleted:
		c.recordDeleted(key, event.Worker.GetMetadata().GetUid(), time.Now())
	case store.WorkerEventCreated, store.WorkerEventUpdated:
		if !c.isStale(key, event.Worker) {
			c.workers[key] = event.Worker
			handlers = c.handlers
		}
	}
	c.mu.Unlock()
	notify(handlers, event.Worker)
}

// recordDeleted removes the cached worker if it is incarnation uid, and
// tombstones uid.
func (c *Cache) recordDeleted(key, uid string, now time.Time) {
	if c.workers[key].GetMetadata().GetUid() == uid {
		delete(c.workers, key)
	}
	c.deletedUIDs[uid] = now
}

// isStale reports whether w is a deleted incarnation, or is no newer than the
// cached copy of the same incarnation.
func (c *Cache) isStale(key string, w *ateapi.Worker) bool {
	if _, deleted := c.deletedUIDs[w.GetMetadata().GetUid()]; deleted {
		return true
	}
	existing, ok := c.workers[key]
	return ok && existing.GetMetadata().GetUid() == w.GetMetadata().GetUid() &&
		w.GetMetadata().GetVersion() <= existing.GetMetadata().GetVersion()
}

func workerKey(w *ateapi.Worker) string {
	return w.GetMetadata().GetName()
}
