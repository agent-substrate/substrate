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
	"cmp"
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/util/wait"

	"go.ate.dev/substrate/cmd/ateapi/internal/store"
)

const (
	// actorCountLeaderLeaseKey elects the one replica that counts actors, so
	// the store pays for one count per interval and backends see one set of
	// series.
	actorCountLeaderLeaseKey = "lease:actor-count:leader"

	// DefaultActorCountInterval is how often the leader counts actors.
	DefaultActorCountInterval = time.Minute

	// The first count reads every actor once. Each batch holds a lock that
	// creates, deletes and crashes wait for, so batches are small and spaced
	// out: measured on 2M actors, 1000 actors with 10ms between batches kept
	// those writes within about 2ms of their usual p99.
	actorCountSweepBatch = 1000
	actorCountSweepPause = 10 * time.Millisecond

	actorCountRetryInterval = 10 * time.Second
	actorCountLogInterval   = time.Minute
)

type actorCountStore interface {
	AcquireLease(ctx context.Context, key string) (*store.Lease, error)
	SweepActorCounts(ctx context.Context, limit int) (store.ActorCountSweep, error)
	CountActors(ctx context.Context) (store.ActorCounts, error)
}

// ActorCounter keeps the counts behind ate.actor.count on the replica that
// holds actorCountLeaderLeaseKey. Every other replica reports nothing.
type ActorCounter struct {
	store    actorCountStore
	interval time.Duration
	// retry is how long the first count waits after a failed step.
	retry time.Duration

	mu        sync.Mutex
	leading   bool
	sweep     store.ActorCountSweep
	counts    *store.ActorCounts
	countedAt time.Time
}

// NewActorCounter returns an ActorCounter that counts every interval.
func NewActorCounter(s actorCountStore, interval time.Duration) *ActorCounter {
	return &ActorCounter{store: s, interval: interval, retry: actorCountRetryInterval}
}

// Start runs the leader election until ctx ends.
func (c *ActorCounter) Start(ctx context.Context) {
	go wait.JitterUntilWithContext(ctx, c.tryLead, min(defaultLeaderRetryInterval, c.interval), leaderRetryJitter, true)
}

func (c *ActorCounter) tryLead(ctx context.Context) {
	lease, err := c.store.AcquireLease(ctx, actorCountLeaderLeaseKey)
	if err != nil {
		if ctx.Err() != nil || errors.Is(err, store.ErrLeaseConflict) {
			return
		}
		slog.ErrorContext(ctx, "Failed to acquire actor count leader lease", slog.Any("err", err))
		return
	}
	defer lease.Close()

	slog.InfoContext(ctx, "Acquired actor count leader lease")
	c.setLeading(true)
	defer c.setLeading(false)
	c.lead(lease.Context())
	if ctx.Err() == nil {
		slog.WarnContext(ctx, "Lost actor count leader lease; returning to standby")
	}
}

func (c *ActorCounter) lead(ctx context.Context) {
	if !c.sweepUntilDone(ctx) {
		return
	}
	for {
		c.count(ctx)
		if !sleepCtx(ctx, c.interval) {
			return
		}
	}
}

// sweepUntilDone runs the first count to the end, or until ctx ends, and
// reports whether it finished.
func (c *ActorCounter) sweepUntilDone(ctx context.Context) bool {
	started := time.Now()
	var logged time.Time
	// A new leader on an install counted long ago gets done on its first
	// call. Only report the end of a count this leader saw unfinished.
	var waited bool
	for {
		callCtx, cancel := context.WithTimeout(ctx, c.interval)
		sweep, err := c.store.SweepActorCounts(callCtx, actorCountSweepBatch)
		cancel()
		if ctx.Err() != nil {
			return false
		}
		if err != nil {
			waited = true
			if time.Since(logged) >= actorCountLogInterval {
				logged = time.Now()
				if errors.Is(err, store.ErrActorCountSweepBlocked) {
					slog.WarnContext(ctx, "Actor counts wait until every ate-api-server replica keeps them", slog.Any("err", err))
				} else {
					slog.ErrorContext(ctx, "Failed to count actors for the first time", slog.Any("err", err))
				}
			}
			if !sleepCtx(ctx, c.retry) {
				return false
			}
			continue
		}
		c.setSweep(sweep)
		if sweep.Done {
			if waited {
				slog.InfoContext(ctx, "Finished the first actor count", slog.Int64("actors", sweep.Counted), slog.Duration("duration", time.Since(started)))
			}
			return true
		}
		waited = true
		if time.Since(logged) >= actorCountLogInterval {
			logged = time.Now()
			slog.InfoContext(ctx, "Counting actors for the first time", slog.Int64("actors_so_far", sweep.Counted))
		}
		if !sleepCtx(ctx, actorCountSweepPause) {
			return false
		}
	}
}

func (c *ActorCounter) count(ctx context.Context) {
	// A count that takes longer than the interval would only be replaced.
	callCtx, cancel := context.WithTimeout(ctx, c.interval)
	defer cancel()
	counts, err := c.store.CountActors(callCtx)
	if err != nil {
		if ctx.Err() == nil {
			slog.WarnContext(ctx, "Failed to count actors", slog.Any("err", err))
		}
		return
	}
	if negative := negativeCounts(counts); len(negative) > 0 {
		slog.WarnContext(ctx, "Actor counts disagree with the actors; a SUSPENDED count absorbs the difference",
			slog.Int("negative_counts", len(negative)), slog.Any("first", negative[0]))
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.counts = &counts
	c.countedAt = time.Now()
}

// negativeCounts returns the groups whose count is below zero, in a stable
// order. No real count is negative, so any means the kept counts drifted from
// the actors, through a bug or a change made to the database by hand.
func negativeCounts(counts store.ActorCounts) []store.ActorCountKey {
	var negative []store.ActorCountKey
	for k, n := range counts.Counts {
		if n < 0 {
			negative = append(negative, k)
		}
	}
	slices.SortFunc(negative, func(a, b store.ActorCountKey) int {
		return cmp.Or(cmp.Compare(a.Template.Atespace, b.Template.Atespace), cmp.Compare(a.Template.Name, b.Template.Name), cmp.Compare(a.State, b.State))
	})
	return negative
}

func (c *ActorCounter) setLeading(leading bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.leading = leading
	if !leading {
		c.sweep = store.ActorCountSweep{}
		c.counts = nil
	}
}

func (c *ActorCounter) setSweep(sweep store.ActorCountSweep) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.sweep = sweep
}

// observe returns what the metrics report now. counts is nil before the
// first count and once the last good count is older than three intervals,
// so a store that stopped answering does not pass old counts off as current.
func (c *ActorCounter) observe() (leading bool, sweep store.ActorCountSweep, counts *store.ActorCounts) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.counts != nil && time.Since(c.countedAt) <= 3*c.interval {
		counts = c.counts
	}
	return c.leading, c.sweep, counts
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
