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
// via store.Interface.WatchWorkers. It exposes Workers() as well as secondary
// indices by node and label (WorkersByNode, WorkersByLabel, WorkersMatching)
// for fast narrowed reads during actor scheduling.
package workercache

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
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

type labelKey struct {
	key   string
	value string
}

// workerBucket holds the workers belonging to a single index key along with a
// lazily populated immutable slice snapshot invalidated on writes under Cache.mu.
type workerBucket struct {
	members  map[string]*ateapi.Worker
	snapshot atomic.Pointer[[]*ateapi.Worker]
}

func newWorkerBucket() *workerBucket {
	return &workerBucket{members: make(map[string]*ateapi.Worker)}
}

func (b *workerBucket) put(key string, w *ateapi.Worker) {
	b.members[key] = w
	b.snapshot.Store(nil)
}

func (b *workerBucket) delete(key string) bool {
	if _, ok := b.members[key]; !ok {
		return false
	}
	delete(b.members, key)
	b.snapshot.Store(nil)
	return len(b.members) == 0
}

// workers returns an immutable slice of all workers in the bucket.
// Caller must hold Cache.mu (RLock or Lock).
func (b *workerBucket) workers() []*ateapi.Worker {
	if s := b.snapshot.Load(); s != nil {
		return *s
	}
	out := make([]*ateapi.Worker, 0, len(b.members))
	for _, w := range b.members {
		out = append(out, w)
	}
	b.snapshot.Store(&out)
	return out
}

// Cache maintains an in-memory snapshot of all workers.
//
// TODO: add metrics — at minimum a gauge for worker count, a counter for
// resync events, and a counter for failed worker-watch notifications.
type Cache struct {
	store          workerListWatcher
	relistInterval time.Duration

	mu       sync.RWMutex
	workers  map[string]*ateapi.Worker
	byNode   map[string]*workerBucket
	byLabel  map[labelKey]*workerBucket
	handlers []func(*ateapi.Worker)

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
		byNode:         make(map[string]*workerBucket),
		byLabel:        make(map[labelKey]*workerBucket),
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

// WorkersByNode returns a snapshot of all currently known workers on node.
// The returned slice and its elements must not be modified by the caller.
func (c *Cache) WorkersByNode(node string) ([]*ateapi.Worker, error) {
	if !c.ready.Load() {
		return nil, fmt.Errorf("worker cache not ready")
	}
	if node == "" {
		return nil, nil
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	b := c.byNode[node]
	if b == nil {
		return nil, nil
	}
	return b.workers(), nil
}

// WorkersByLabel returns a snapshot of all currently known workers carrying
// label key=value. The returned slice and its elements must not be modified
// by the caller.
func (c *Cache) WorkersByLabel(key, value string) ([]*ateapi.Worker, error) {
	if !c.ready.Load() {
		return nil, fmt.Errorf("worker cache not ready")
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	b := c.byLabel[labelKey{key: key, value: value}]
	if b == nil {
		return nil, nil
	}
	return b.workers(), nil
}

// WorkersMatching returns a snapshot of cached workers narrowed by the smallest
// secondary index matching requiredNodes and requiredLabels.
//
// Every worker whose NodeName is in requiredNodes (when non-empty) and whose
// labels contain every (key, value) pair in requiredLabels is guaranteed to be
// present in the returned slice. Because only the single narrowest index is
// consulted, the returned slice may still contain workers that fail other
// requirements; callers must still evaluate their full constraints.
//
// If any required filter matches zero workers, WorkersMatching returns nil, nil
// without scanning the fleet. The returned slice and its elements must not be
// modified by the caller.
func (c *Cache) WorkersMatching(requiredNodes []string, requiredLabels [][2]string) ([]*ateapi.Worker, error) {
	if !c.ready.Load() {
		return nil, fmt.Errorf("worker cache not ready")
	}
	c.mu.RLock()
	defer c.mu.RUnlock()

	bestCount := len(c.workers)
	if bestCount == 0 {
		return nil, nil
	}
	var bestBucket *workerBucket
	useNodes := false

	if len(requiredNodes) > 0 && !slices.Contains(requiredNodes, "") {
		if len(requiredNodes) == 1 {
			b := c.byNode[requiredNodes[0]]
			if b == nil || len(b.members) == 0 {
				return nil, nil
			}
			if len(b.members) <= bestCount {
				bestCount = len(b.members)
				bestBucket = b
			}
		} else {
			nodeTotal := 0
			for i, node := range requiredNodes {
				if slices.Contains(requiredNodes[:i], node) {
					continue
				}
				if b := c.byNode[node]; b != nil {
					nodeTotal += len(b.members)
				}
			}
			if nodeTotal == 0 {
				return nil, nil
			}
			if nodeTotal < bestCount {
				bestCount = nodeTotal
				bestBucket = nil
				useNodes = true
			}
		}
	}

	for _, kv := range requiredLabels {
		b := c.byLabel[labelKey{key: kv[0], value: kv[1]}]
		if b == nil || len(b.members) == 0 {
			return nil, nil
		}
		if len(b.members) < bestCount || (bestBucket == nil && !useNodes && len(b.members) == bestCount) {
			bestCount = len(b.members)
			bestBucket = b
			useNodes = false
		}
	}

	if bestBucket != nil {
		return bestBucket.workers(), nil
	}
	if useNodes {
		out := make([]*ateapi.Worker, 0, bestCount)
		for i, node := range requiredNodes {
			if slices.Contains(requiredNodes[:i], node) {
				continue
			}
			if b := c.byNode[node]; b != nil {
				out = append(out, b.workers()...)
			}
		}
		return out, nil
	}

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

// Forget removes a worker that a store write proved no longer exists. The
// normal delete watch remains authoritative, but this closes the short race in
// which scheduling selected a worker just after its row was deleted and before
// the watch event reached the cache.
func (c *Cache) Forget(name string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if existing, ok := c.workers[name]; ok {
		delete(c.workers, name)
		c.removeFromIndexLocked(name, existing)
	}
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
	newByNode := make(map[string]*workerBucket)
	newByLabel := make(map[labelKey]*workerBucket)
	for key, w := range newMap {
		addToIndex(newByNode, newByLabel, key, w)
	}
	c.mu.Lock()
	var changed []*ateapi.Worker
	for key, w := range newMap {
		old, ok := c.workers[key]
		if !ok || old.GetMetadata().GetVersion() != w.GetMetadata().GetVersion() {
			changed = append(changed, w)
		}
	}
	c.workers = newMap
	c.byNode = newByNode
	c.byLabel = newByLabel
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
		if existing, ok := c.workers[key]; ok {
			delete(c.workers, key)
			c.removeFromIndexLocked(key, existing)
		}
	case store.WorkerEventCreated, store.WorkerEventUpdated:
		existing, ok := c.workers[key]
		if !ok {
			c.workers[key] = event.Worker
			addToIndex(c.byNode, c.byLabel, key, event.Worker)
			handlers = c.handlers
		} else if event.Worker.GetMetadata().GetVersion() >= existing.GetMetadata().GetVersion() {
			c.workers[key] = event.Worker
			c.updateIndexLocked(key, existing, event.Worker)
			handlers = c.handlers
		}
	}
	c.mu.Unlock()
	notify(handlers, event.Worker)
}

func addToIndex(byNode map[string]*workerBucket, byLabel map[labelKey]*workerBucket, key string, w *ateapi.Worker) {
	if node := w.GetNodeName(); node != "" {
		b := byNode[node]
		if b == nil {
			b = newWorkerBucket()
			byNode[node] = b
		}
		b.put(key, w)
	}
	for k, v := range w.GetLabels() {
		lk := labelKey{key: k, value: v}
		b := byLabel[lk]
		if b == nil {
			b = newWorkerBucket()
			byLabel[lk] = b
		}
		b.put(key, w)
	}
}

func (c *Cache) removeFromIndexLocked(key string, w *ateapi.Worker) {
	if node := w.GetNodeName(); node != "" {
		if b := c.byNode[node]; b != nil && b.delete(key) {
			delete(c.byNode, node)
		}
	}
	for k, v := range w.GetLabels() {
		lk := labelKey{key: k, value: v}
		if b := c.byLabel[lk]; b != nil && b.delete(key) {
			delete(c.byLabel, lk)
		}
	}
}

func (c *Cache) updateIndexLocked(key string, old, updated *ateapi.Worker) {
	oldNode := old.GetNodeName()
	newNode := updated.GetNodeName()
	if oldNode != newNode {
		if oldNode != "" {
			if b := c.byNode[oldNode]; b != nil && b.delete(key) {
				delete(c.byNode, oldNode)
			}
		}
		if newNode != "" {
			b := c.byNode[newNode]
			if b == nil {
				b = newWorkerBucket()
				c.byNode[newNode] = b
			}
			b.put(key, updated)
		}
	} else if newNode != "" {
		if b := c.byNode[newNode]; b != nil {
			b.put(key, updated)
		}
	}

	newLabels := updated.GetLabels()
	for k, oldV := range old.GetLabels() {
		if newV, ok := newLabels[k]; !ok || newV != oldV {
			lk := labelKey{key: k, value: oldV}
			if b := c.byLabel[lk]; b != nil && b.delete(key) {
				delete(c.byLabel, lk)
			}
		}
	}
	for k, newV := range newLabels {
		lk := labelKey{key: k, value: newV}
		b := c.byLabel[lk]
		if b == nil {
			b = newWorkerBucket()
			c.byLabel[lk] = b
		}
		b.put(key, updated)
	}
}

func workerKey(w *ateapi.Worker) string {
	return w.GetMetadata().GetName()
}
