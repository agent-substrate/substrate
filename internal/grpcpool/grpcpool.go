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

// Package grpcpool provides a bounded, keyed pool of shared gRPC client
// connections with refcounted release semantics.
package grpcpool

import (
	"container/list"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"google.golang.org/grpc"
)

// ErrClosed is returned by Acquire after Close has been called.
var ErrClosed = errors.New("grpcpool: pool closed")

// Pool holds shared *grpc.ClientConn instances keyed by K. Active connections
// (refs > 0) are never evicted for capacity. Idle entries are evicted in LRU
// order, and entries that become idle while the pool is over capacity close
// immediately.
type Pool[K comparable] struct {
	maxSize   int
	resolve   func(K) (string, error)
	dialOpts  func(K) ([]grpc.DialOption, error)
	newClient func(string, ...grpc.DialOption) (*grpc.ClientConn, error)

	// closed is set under mu and read without it to skip resolve after Close.
	closed atomic.Bool
	// mu guards entries, idle, and each entry's refs, removed and idleElem.
	mu      sync.Mutex
	entries map[K]*entry[K]
	idle    *list.List // front = MRU, back = LRU; holds only entries with refs == 0
}

type entry[K comparable] struct {
	key      K
	target   string
	conn     *grpc.ClientConn
	refs     int
	removed  bool
	idleElem *list.Element
}

// New returns a Pool that keeps at most maxSize entries when idle, resolves
// each key to a gRPC target with resolve, and opens missing or stale entries
// with grpc.NewClient using the options returned by dialOpts. maxSize must be
// at least 1, and resolve and dialOpts must be non-nil.
//
// resolve runs on every Acquire while the pool is open (including hits), and
// may run more than once when a target changes or races with another caller.
// dialOpts may run up to twice when a concurrent caller inserts a different
// target while dialing. Both callbacks run outside the pool lock and must be
// safe for concurrent use. Concurrent Acquire calls for a missing or stale key
// each create a client; the pool keeps one and closes the rest.
func New[K comparable](
	maxSize int,
	resolve func(K) (string, error),
	dialOpts func(K) ([]grpc.DialOption, error),
) *Pool[K] {
	return newPool(maxSize, resolve, dialOpts, grpc.NewClient)
}

func newPool[K comparable](
	maxSize int,
	resolve func(K) (string, error),
	dialOpts func(K) ([]grpc.DialOption, error),
	newClient func(string, ...grpc.DialOption) (*grpc.ClientConn, error),
) *Pool[K] {
	if maxSize < 1 {
		panic("grpcpool: maxSize must be at least 1")
	}
	if resolve == nil {
		panic("grpcpool: resolve must not be nil")
	}
	if dialOpts == nil {
		panic("grpcpool: dialOpts must not be nil")
	}
	return &Pool[K]{
		maxSize:   maxSize,
		resolve:   resolve,
		dialOpts:  dialOpts,
		newClient: newClient,
		entries:   make(map[K]*entry[K]),
		idle:      list.New(),
	}
}

// Acquire returns a pooled connection for key along with an idempotent release
// function. If resolve returns a different target than the pooled entry,
// Acquire re-resolves once before removing the old entry; the removed entry
// closes immediately if idle, or when its last caller invokes release, even if
// opening the new client fails. Callers must invoke release once finished with
// the connection.
func (p *Pool[K]) Acquire(key K) (*grpc.ClientConn, func(), error) {
	e, retry, err := p.tryAcquire(key, false)
	if retry {
		// Another caller inserted a different target while we dialed.
		// Re-resolve once so a slow dial does not replace a newer entry.
		// Without a monotonic version from resolve, consecutive stalls can
		// still let an older target replace a newer one until the next Acquire.
		e, _, err = p.tryAcquire(key, true)
	}
	if err != nil {
		return nil, nil, err
	}
	return e.conn, p.releaseFunc(e), nil
}

func (p *Pool[K]) tryAcquire(key K, replace bool) (e *entry[K], retry bool, err error) {
	target, e, err := p.resolveAndLookup(key)
	if err != nil || e != nil {
		return e, false, err
	}

	opts, err := p.dialOpts(key)
	if err != nil {
		return nil, false, err
	}
	dialed, err := p.newClient(target, opts...)
	if err != nil {
		return nil, false, fmt.Errorf("grpcpool: creating gRPC client for %q: %w", target, err)
	}

	e, toClose, retry, err := p.add(key, target, dialed, replace)
	if toClose != nil {
		_ = toClose.Close()
	}
	return e, retry, err
}

func (p *Pool[K]) resolveAndLookup(key K) (string, *entry[K], error) {
	// Re-resolve once before detaching so a caller preempted between resolve
	// and lookup does not evict a newer entry inserted meanwhile.
	for detachStale := false; ; detachStale = true {
		if p.closed.Load() {
			return "", nil, ErrClosed
		}
		target, err := p.resolve(key)
		if err != nil {
			return "", nil, err
		}
		e, toClose, retry, err := p.lookup(key, target, detachStale)
		if toClose != nil {
			_ = toClose.Close()
		}
		if err != nil || e != nil || !retry {
			return target, e, err
		}
	}
}

// Len returns the number of live (active and idle) entries currently in the pool.
func (p *Pool[K]) Len() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.entries)
}

// Close removes every entry from the pool and rejects future Acquire calls.
// Idle entries close immediately; active entries close when their last caller
// invokes release.
func (p *Pool[K]) Close() {
	for _, conn := range p.removeAll() {
		_ = conn.Close()
	}
}

func (p *Pool[K]) lookup(key K, target string, detachStale bool) (e *entry[K], toClose *grpc.ClientConn, retry bool, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.closed.Load() {
		return nil, nil, false, ErrClosed
	}
	e, ok := p.entries[key]
	if !ok {
		return nil, nil, false, nil
	}
	if e.target != target {
		if !detachStale {
			return nil, nil, true, nil
		}
		return nil, p.detachLocked(e), false, nil
	}
	p.acquireLocked(e)
	return e, nil, false, nil
}

func (p *Pool[K]) add(key K, target string, dialed *grpc.ClientConn, replace bool) (e *entry[K], toClose *grpc.ClientConn, retry bool, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.closed.Load() {
		return nil, dialed, false, ErrClosed
	}
	replaced := false
	if old, ok := p.entries[key]; ok {
		if old.target == target {
			// Another caller added an entry for the same target while we dialed.
			p.acquireLocked(old)
			return old, dialed, false, nil
		}
		if !replace {
			return nil, dialed, true, nil
		}
		toClose = p.detachLocked(old)
		replaced = true
	}

	e = &entry[K]{key: key, target: target, conn: dialed, refs: 1}
	p.entries[key] = e
	if !replaced {
		toClose = p.evictIdleLocked()
	}
	return e, toClose, false, nil
}

func (p *Pool[K]) detachLocked(e *entry[K]) *grpc.ClientConn {
	delete(p.entries, e.key)
	e.removed = true
	if e.idleElem != nil {
		p.idle.Remove(e.idleElem)
		e.idleElem = nil
	}
	if e.refs > 0 {
		return nil
	}
	return e.conn
}

func (p *Pool[K]) acquireLocked(e *entry[K]) {
	if e.idleElem != nil {
		p.idle.Remove(e.idleElem)
		e.idleElem = nil
	}
	e.refs++
}

func (p *Pool[K]) evictIdleLocked() *grpc.ClientConn {
	if len(p.entries) <= p.maxSize {
		return nil
	}
	oldest := p.idle.Back()
	if oldest == nil {
		return nil
	}
	return p.detachLocked(oldest.Value.(*entry[K]))
}

func (p *Pool[K]) releaseFunc(e *entry[K]) func() {
	return sync.OnceFunc(func() {
		if conn := p.release(e); conn != nil {
			_ = conn.Close()
		}
	})
}

func (p *Pool[K]) release(e *entry[K]) *grpc.ClientConn {
	p.mu.Lock()
	defer p.mu.Unlock()

	e.refs--
	if e.refs > 0 {
		return nil
	}
	if e.removed {
		return e.conn
	}
	if len(p.entries) > p.maxSize {
		delete(p.entries, e.key)
		e.removed = true
		return e.conn
	}
	e.idleElem = p.idle.PushFront(e)
	return nil
}

func (p *Pool[K]) removeAll() []*grpc.ClientConn {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.closed.Store(true)
	var toClose []*grpc.ClientConn
	for _, e := range p.entries {
		e.removed = true
		if e.refs == 0 {
			toClose = append(toClose, e.conn)
		}
	}
	clear(p.entries)
	p.idle.Init()
	return toClose
}
