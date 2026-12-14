//go:build linux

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

// Package memborrow lends snapshot writes the worker pod's unbooked, free
// memory for their page cache, and holds back placements that would grow into
// it until it is written back.
package memborrow

import (
	"context"
	"fmt"
	"log/slog"
	"sync"

	"go.ate.dev/substrate/internal/ateworker/cgroup"
)

// margin is pod memory a write leaves free when it borrows.
const margin = 32 << 20

// Ledger is memory snapshot writes hold for their page cache beyond what their
// actors booked: capacity no actor has booked, that the pod also has free.
type Ledger struct {
	// Unbooked is the worker's reported memory capacity, for a pod memory
	// limit, less what its hosted actors booked.
	Unbooked func(podLimit int64) int64
	// PodMemory replaces cgroup.PodMemory in tests.
	PodMemory func() (limit, unreclaimable int64, err error)

	mu    sync.Mutex
	bytes int64
	// inFlight holds bytes reserved by active writes whose dirty pages have not
	// yet appeared in PodMemory's unreclaimable count.
	inFlight int64
	// waiters is the number of Wait calls currently blocked on returned.
	waiters int
	// returned is closed and replaced whenever bytes drops
	returned chan struct{}
	// waiting is closed when Wait blocks a new actor, waking sleeping
	// background writers so they start flushing right away.
	waiting chan struct{}
}

func noop() {}

// reserve records n bytes of an in-flight write until the returned func runs.
// Caller must hold l.mu.
func (l *Ledger) reserve(n int64) func() {
	if n <= 0 {
		return noop
	}
	l.inFlight += n
	var released bool
	return func() {
		l.mu.Lock()
		if !released {
			released = true
			l.inFlight -= n
		}
		l.mu.Unlock()
	}
}

func (l *Ledger) podMemory() (limit, unreclaimable int64, err error) {
	if l.PodMemory != nil {
		return l.PodMemory()
	}
	return cgroup.PodMemory()
}

// Take borrows up to want. The caller passes what it got to Return once the
// pages it held are on disk. A nil Ledger lends nothing. Without a pod memory
// limit it returns all of want, there's no limit to run into.
func (l *Ledger) Take(want int64) int64 {
	n, _ := l.take(want, false, false)
	return n
}

// TakeAll is Take for all of want or nothing: it reports whether it borrowed
// exactly want, which the caller then passes to Return, and returns a func to
// call once the write finishes so its in-flight reservation is released. A
// caller that can't use part of it doesn't hold any while others ask.
// TakeAll(0) reports true.
func (l *Ledger) TakeAll(want int64) (bool, func()) {
	if want == 0 {
		return true, noop
	}
	if want < 0 {
		return false, noop
	}
	n, done := l.take(want, true, true)
	return n == want, done
}

// CacheBudget borrows up to used from unbooked pod memory and returns the page
// cache growth budget (0 for unlimited), the borrowed bytes to pass to Return,
// the pod's memory limit (0 when unlimited or unknown), and a func to call once
// the write finishes so its in-flight reservation is released.
//
// When the pod can lend all of used (including when the pod has no memory
// limit), budget is 0 so the caller leaves memory.high unset. Otherwise the
// growth budget is max(headroom, booked-used)+borrowed capped by actual free
// pod memory less active in-flight write reservations (limit - unreclaimable -
// inFlight - margin, or limit - unreclaimable - inFlight when inside the
// margin), so peer actors bursting above their requests or concurrent writers
// under memory overcommit cannot double-count free pod memory or push
// memory.high above the pod limit.
func (l *Ledger) CacheBudget(used, booked, headroom int64) (budget, borrowed, podLimit int64, done func()) {
	if l == nil {
		return max(headroom, booked-used), 0, 0, noop
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	limit, unreclaimable, err := l.podMemory()
	if err != nil {
		return headroom, 0, 0, noop
	}
	if limit == 0 {
		n := max(used, 0)
		l.bytes += n
		return 0, n, 0, noop
	}
	avail := limit - unreclaimable - l.inFlight
	podFree := avail - margin
	borrowed = min(used, l.Unbooked(limit)-l.bytes, podFree)
	if borrowed < 0 {
		borrowed = 0
	}
	l.bytes += borrowed
	if borrowed >= used {
		return 0, borrowed, limit, l.reserve(borrowed)
	}
	want := max(headroom, booked-used) + borrowed
	// Leave margin free when podFree covers headroom; when peers have already
	// eaten into the margin, still keep growth within the remaining pod bytes.
	// Clamp at 1 byte so callers that treat 0 as "unlimited" still cap the
	// cgroup when the pod is already at memory.max.
	capBytes := max(min(max(headroom, podFree), avail), 1)
	budget = max(min(want, capBytes), 1)
	return budget, borrowed, limit, l.reserve(budget)
}

func (l *Ledger) take(want int64, all, trackInFlight bool) (int64, func()) {
	if l == nil {
		return 0, noop
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	limit, unreclaimable, err := l.podMemory()
	if err != nil {
		return 0, noop
	}
	n := want
	if limit != 0 {
		n = min(want, l.Unbooked(limit)-l.bytes, limit-unreclaimable-l.inFlight-margin)
	}
	if n <= 0 || (all && n < want) {
		return 0, noop
	}
	l.bytes += n
	if !trackInFlight || limit == 0 {
		return n, noop
	}
	return n, l.reserve(n)
}

// Return gives back n taken by Take.
func (l *Ledger) Return(n int64) {
	if l == nil || n <= 0 {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.bytes -= n
	if l.returned != nil {
		close(l.returned)
	}
	l.returned = make(chan struct{})
}

// Tight reports whether a snapshot whose whole write was borrowed should flush
// to disk now instead of staying in page cache. Without a pod memory limit it
// returns false and lets the kernel flush lazily. When it returns false, the
// returned channel is closed if Wait blocks an incoming actor so the caller
// can wake up and re-check immediately.
func (l *Ledger) Tight() (bool, <-chan struct{}) {
	if l == nil {
		return true, nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.waiters > 0 {
		// Flush while a placement is blocked in Wait, even if unbooked rose since.
		return true, nil
	}
	limit, unreclaimable, err := l.podMemory()
	if err != nil {
		// Assume tight if cgroup stats fail: flushing early only costs disk
		// bandwidth, while skipping a needed flush can OOM the pod.
		return true, nil
	}
	if limit == 0 {
		return false, nil
	}
	// Flush once unbooked memory left after active loans drops to 1/3 of the
	// pod limit, or free pod memory less in-flight writes drops below margin
	// (l.bytes and unreclaimable already include this snapshot).
	if l.Unbooked(limit)-l.bytes <= limit/3 || limit-unreclaimable-l.inFlight < margin {
		return true, nil
	}
	if l.waiting == nil {
		l.waiting = make(chan struct{})
	}
	return false, l.waiting
}

// Wait holds a newly hosted actor, already counted by Unbooked, until what is
// borrowed fits in what is still unbooked, so it doesn't grow into dirty page
// cache.
func (l *Ledger) Wait(ctx context.Context) error {
	if l == nil {
		return nil
	}
	logged := false
	waiting := false
	for {
		l.mu.Lock()
		if l.bytes == 0 {
			if waiting {
				l.waiters--
			}
			l.mu.Unlock()
			return nil
		}
		limit, _, err := l.podMemory()
		if err != nil || limit == 0 || l.bytes <= l.Unbooked(limit) {
			if waiting {
				l.waiters--
			}
			l.mu.Unlock()
			return nil
		}
		if !waiting {
			l.waiters++
			waiting = true
		}
		if l.returned == nil {
			l.returned = make(chan struct{})
		}
		returned := l.returned
		borrowed := l.bytes
		// Wake sleeping background writers so they flush borrowed pages right away.
		if l.waiting != nil {
			close(l.waiting)
			l.waiting = nil
		}
		l.mu.Unlock()
		if !logged {
			slog.InfoContext(ctx, "Waiting for snapshot writeback before booting", slog.Int64("borrowedBytes", borrowed))
			logged = true
		}
		select {
		case <-returned:
		case <-ctx.Done():
			l.mu.Lock()
			l.waiters--
			l.mu.Unlock()
			return fmt.Errorf("while waiting for snapshot writeback: %w", ctx.Err())
		}
	}
}
