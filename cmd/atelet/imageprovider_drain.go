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
	"log/slog"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/utils/clock"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/ateattr"
)

const (
	// drainSuspendConcurrency is how many actors with image provider holders
	// atelet suspends at once. Each suspend checkpoints the actor and
	// uploads its snapshot.
	drainSuspendConcurrency = 4
	// drainRetryMin and drainRetryMax bound the backoff before atelet asks
	// again to suspend an actor the control plane refused, and before it
	// lists the workers again for an actor that none of them runs.
	drainRetryMin = 2 * time.Second
	drainRetryMax = time.Minute
)

// drainCandidate is an actor running on the node with a provider holder.
type drainCandidate struct {
	podUID   string
	atespace string
	name     string
	uid      string
	// reason is an ateattr.ImageProviderSuspendReason value.
	reason string
}

// drainSuspend is what drainSuspender knows about one actor.
type drainSuspend struct {
	inFlight bool
	// asked is set once the control plane accepted the suspend, or answered
	// that the actor is not hosted here.
	asked    bool
	failures int
	// retryAt is when atelet may ask again after a failed suspend.
	retryAt time.Time
	// absent counts the worker listings in a row that did not find the
	// actor, and listAt is when atelet lists the workers again for it.
	absent int
	listAt time.Time
}

// drainSuspender asks the control plane to suspend the actors with image
// provider holders while the plugin drains, so the plugin can exit, and the
// actors whose holders the plugin lost. A suspend checkpoints the actor and
// removes its holders, and the actor resumes later from its snapshot.
type drainSuspender struct {
	workers     ateapi.WorkerServiceClient
	clock       clock.PassiveClock
	instruments *Instruments
	slots       chan struct{}

	mu     sync.Mutex
	actors map[string]*drainSuspend
}

func newDrainSuspender(workers ateapi.WorkerServiceClient, clk clock.PassiveClock, instruments *Instruments) *drainSuspender {
	return &drainSuspender{
		workers:     workers,
		clock:       clk,
		instruments: instruments,
		slots:       make(chan struct{}, drainSuspendConcurrency),
		actors:      map[string]*drainSuspend{},
	}
}

// due reports whether start can begin a suspend for one of actors: a slot is
// free, and one of them is not asked yet, not in flight and not backing off.
func (d *drainSuspender) due(actors map[string]bool) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.slots) == cap(d.slots) {
		return false
	}
	now := d.clock.Now()
	for uid := range actors {
		a := d.actors[uid]
		if a == nil || (!a.inFlight && !a.asked && !now.Before(a.retryAt) && !now.Before(a.listAt)) {
			return true
		}
	}
	return false
}

// notRunning backs off listing the workers for the actors in actors that are
// not among candidates, which no worker on the node runs, so due does not
// list the workers on every tick for them. It resets the backoff of the
// candidates.
func (d *drainSuspender) notRunning(actors map[string]bool, candidates []drainCandidate) {
	running := make(map[string]bool, len(candidates))
	for _, c := range candidates {
		running[c.uid] = true
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	now := d.clock.Now()
	for uid := range actors {
		a := d.actors[uid]
		if running[uid] {
			if a != nil {
				a.absent, a.listAt = 0, time.Time{}
			}
			continue
		}
		if a == nil {
			a = &drainSuspend{}
			d.actors[uid] = a
		}
		if a.inFlight || a.asked || now.Before(a.listAt) {
			continue
		}
		a.absent++
		a.listAt = now.Add(drainRetryDelay(a.absent))
	}
}

// start asks the control plane to suspend each candidate that is not asked
// yet, not in flight and not backing off, while one of the
// drainSuspendConcurrency slots is free. A later call tries the candidates
// left over. actors is every actor on the node to suspend; start forgets
// the others. It returns how many suspends it started, and a
// func that waits for them.
func (d *drainSuspender) start(ctx context.Context, actors map[string]bool, candidates []drainCandidate) (int, func()) {
	var wg sync.WaitGroup
	d.mu.Lock()
	defer d.mu.Unlock()
	for uid, a := range d.actors {
		if !actors[uid] && !a.inFlight {
			delete(d.actors, uid)
		}
	}
	now := d.clock.Now()
	started := 0
	for _, c := range candidates {
		a := d.actors[c.uid]
		if a == nil {
			a = &drainSuspend{}
			d.actors[c.uid] = a
		}
		if a.inFlight || a.asked || now.Before(a.retryAt) {
			continue
		}
		select {
		case d.slots <- struct{}{}:
		default:
			// Every slot is busy. A later call starts the rest.
			return started, wg.Wait
		}
		a.inFlight = true
		started++
		wg.Go(func() {
			defer func() { <-d.slots }()
			d.suspend(ctx, c, a)
		})
	}
	return started, wg.Wait
}

// suspend asks the control plane to suspend one actor and records the answer.
func (d *drainSuspender) suspend(ctx context.Context, c drainCandidate, a *drainSuspend) {
	suspendCtx, cancel := context.WithTimeout(ctx, drainSuspendTimeout)
	defer cancel()
	// The control plane runs the suspend back through atelet, so no actor
	// lock may be held here.
	_, err := d.workers.RequestActorSuspend(suspendCtx, &ateapi.RequestActorSuspendRequest{
		Worker:   &ateapi.ObjectRef{Name: c.podUID},
		Actor:    &ateapi.ObjectRef{Atespace: c.atespace, Name: c.name},
		ActorUid: c.uid,
	})

	d.mu.Lock()
	defer d.mu.Unlock()
	a.inFlight = false
	attrs := []any{slog.String("actor_uid", c.uid), slog.String("pod_uid", c.podUID)}
	switch {
	case err == nil:
		a.asked = true
		d.instruments.recordImageProviderSuspend(ctx, c.reason, ateattr.ImageProviderSuspendResultAccepted)
		slog.InfoContext(ctx, "Suspended an actor with image provider holders", attrs...)
	case status.Code(err) == codes.NotFound:
		d.instruments.recordImageProviderSuspend(ctx, c.reason, ateattr.ImageProviderSuspendResultNotHosted)
		// The actor is not hosted on this node anymore, so asking again
		// cannot help.
		a.asked = true
		slog.InfoContext(ctx, "Not suspending an actor the control plane says is not hosted here",
			append(attrs, slog.Any("err", err))...)
	default:
		d.instruments.recordImageProviderSuspend(ctx, c.reason, ateattr.ImageProviderSuspendResultFailed)
		a.failures++
		delay := drainRetryDelay(a.failures)
		a.retryAt = d.clock.Now().Add(delay)
		// Warn on the first failure and when the backoff reaches its cap.
		level := slog.LevelDebug
		if a.failures == 1 || (delay == drainRetryMax && drainRetryDelay(a.failures-1) < drainRetryMax) {
			level = slog.LevelWarn
		}
		slog.Log(ctx, level, "Failed to suspend an actor with image provider holders",
			append(attrs, slog.Int("failures", a.failures), slog.Duration("retry_in", delay), slog.Any("err", err))...)
	}
}

// reask lets start ask again to suspend the actors in uids, keeping their
// backoff. The reconcile calls it for the actors whose holders the plugin
// still reports lost after an earlier suspend.
func (d *drainSuspender) reask(uids map[string]bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for uid := range uids {
		if a := d.actors[uid]; a != nil {
			a.asked = false
		}
	}
}

// forgetActor drops uid so a later run of the actor on this node is suspended
// if the plugin drains or loses its holders before the next monitor tick. An
// in-flight suspend keeps its own drainSuspend pointer and does not mark the
// new run as asked.
func (d *drainSuspender) forgetActor(uid string) {
	if d == nil {
		return
	}
	d.mu.Lock()
	delete(d.actors, uid)
	d.mu.Unlock()
}

// forget forgets the actors that are not in flight, so a later plugin
// instance that drains or loses holders suspends the actors that resumed
// since.
func (d *drainSuspender) forget() {
	d.mu.Lock()
	defer d.mu.Unlock()
	for uid, a := range d.actors {
		if !a.inFlight {
			delete(d.actors, uid)
		}
	}
}

// drainRetryDelay returns the backoff after the given number of failures,
// doubling from drainRetryMin up to drainRetryMax.
func drainRetryDelay(failures int) time.Duration {
	delay := drainRetryMin
	for i := 1; i < failures && delay < drainRetryMax; i++ {
		delay *= 2
	}
	return min(delay, drainRetryMax)
}
