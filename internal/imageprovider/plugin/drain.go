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

package plugin

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"time"
)

// Draining reports whether Drain or StartDrain was called. It does not take
// d.mu.
func (d *Driver) Draining() bool {
	return d.draining.Load()
}

// activeHoldersLocked returns the image keys with holders, each with
// its holder count.
func (d *Driver) activeHoldersLocked() []string {
	counts := make(map[string]int)
	for _, h := range d.holders {
		counts[h.imageKey]++
	}
	var keys []string
	for k, n := range counts {
		keys = append(keys, fmt.Sprintf("%s (%d)", k, n))
	}
	slices.Sort(keys)
	return keys
}

// isDrainedLocked reports whether no holders, mounted images (including
// unknownRoots), or in-flight preparations/teardowns remain.
func (d *Driver) isDrainedLocked() bool {
	return len(d.holders) == 0 && len(d.images) == 0 && len(d.ops) == 0
}

// notifyDrainedLocked closes d.drained once the driver is draining and all
// holders, mounted images, and in-flight operations have finished.
func (d *Driver) notifyDrainedLocked() {
	if d.draining.Load() && !d.drainedClosed && d.isDrainedLocked() {
		d.drainedClosed = true
		close(d.drained)
	}
}

// StartDrain stops the driver from adding new holders: GetPluginInfo reports
// PLUGIN_STATE_DRAINING and PrepareImage declines every image. Images no
// workload uses are unmounted now, and each image in use is unmounted when its
// last holder is released.
func (d *Driver) StartDrain(ctx context.Context) {
	type teardown struct {
		img *mountedImage
		op  *imageOp
	}
	var idle []teardown
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return
	}
	d.draining.Store(true)
	for imageKey, img := range d.images {
		if _, busy := d.ops[imageKey]; busy || img.evicted || d.inUseLocked(img) {
			continue
		}
		idle = append(idle, teardown{img: img, op: d.beginImageTeardownLocked(img)})
	}
	d.notifyDrainedLocked()
	d.mu.Unlock()

	for _, t := range idle {
		d.finishImageTeardown(ctx, t.img, t.op)
	}
}

// Drain calls StartDrain and waits until all holders, mounted images, and
// teardowns finish, the drain timeout passes, or ctx ends. It reports whether
// the driver finished draining cleanly.
func (d *Driver) Drain(ctx context.Context) bool {
	d.StartDrain(ctx)

	d.mu.Lock()
	closed := d.closed
	drained := d.isDrainedLocked()
	active := d.activeHoldersLocked()
	remainingImages := len(d.images)
	remainingInflight := len(d.ops)
	d.mu.Unlock()
	if closed {
		return false
	}
	if drained {
		slog.InfoContext(ctx, "Drained; no holder", slog.String("provider", d.name))
		return true
	}
	slog.InfoContext(ctx, "Draining; waiting for holders and teardowns to finish",
		slog.String("provider", d.name),
		slog.Duration("drainTimeout", d.drainTimeout),
		slog.Any("holders", active),
		slog.Int("images", remainingImages),
		slog.Int("inflight", remainingInflight))

	timer := time.NewTimer(d.drainTimeout)
	defer timer.Stop()
	select {
	case <-d.drained:
		slog.InfoContext(ctx, "Drained; every holder was released", slog.String("provider", d.name))
		return true
	case <-d.closedCh:
	case <-timer.C:
	case <-ctx.Done():
	}
	d.mu.Lock()
	active = d.activeHoldersLocked()
	remainingImages = len(d.images)
	remainingInflight = len(d.ops)
	d.mu.Unlock()
	slog.WarnContext(ctx, "Stopped draining before all mounts finished",
		slog.String("provider", d.name),
		slog.Any("holders", active),
		slog.Int("images", remainingImages),
		slog.Int("inflight", remainingInflight),
		slog.Any("err", ctx.Err()))
	return false
}
