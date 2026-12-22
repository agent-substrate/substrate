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
	"time"
)

// pruneDeclinedLocked removes expired declines and drops their cached
// resolutions so moved tags resolve again.
func (d *Driver) pruneDeclinedLocked(now time.Time) {
	for imageKey, exp := range d.declined {
		if !now.Before(exp) {
			delete(d.declined, imageKey)
			d.forgetResolvedLocked(imageKey)
		}
	}
}

// isDeclinedLocked reports whether the provider declined imageKey within
// the decline TTL, and forgets expired declines and their cached resolutions.
func (d *Driver) isDeclinedLocked(imageKey string, now time.Time) bool {
	d.pruneDeclinedLocked(now)
	_, ok := d.declined[imageKey]
	return ok
}

// probe runs each registered ProbeHookFunc in order. It succeeds when none
// are registered.
func (d *Driver) probe(ctx context.Context) error {
	for _, fn := range d.probeHooks {
		if err := fn(ctx); err != nil {
			return err
		}
	}
	return nil
}

// probeCached runs d.probe with a bounded timeout and short TTL cache,
// deduplicating concurrent callers so GetPluginInfo heartbeats and readiness
// probes detect backend failures without hammering the provider.
func (d *Driver) probeCached(ctx context.Context) error {
	if len(d.probeHooks) == 0 {
		return nil
	}
	for {
		d.probeMu.Lock()
		if d.probeCacheTTL > 0 && !d.probeAt.IsZero() && time.Since(d.probeAt) < d.probeCacheTTL {
			err := d.probeErr
			d.probeMu.Unlock()
			return err
		}
		if wait := d.probeInFlight; wait != nil {
			d.probeMu.Unlock()
			select {
			case <-wait:
			case <-ctx.Done():
				return ctx.Err()
			}
			continue
		}
		inFlight := make(chan struct{})
		d.probeInFlight = inFlight
		d.probeMu.Unlock()

		probeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), DefaultProbeTimeout)
		err := d.probe(probeCtx)
		cancel()

		d.probeMu.Lock()
		d.probeAt = time.Now()
		d.probeErr = err
		d.probeInFlight = nil
		close(inFlight)
		d.probeMu.Unlock()
		return err
	}
}

// waitReady checks the provider's health until it passes, or until the
// startup timeout or ctx ends. A zero startup timeout or no probe hooks skips
// the checks.
func (d *Driver) waitReady(ctx context.Context) error {
	if d.startupTimeout <= 0 || len(d.probeHooks) == 0 {
		return nil
	}
	waitCtx, cancel := context.WithTimeout(ctx, d.startupTimeout)
	defer cancel()

	start := time.Now()
	for attempt := 1; ; attempt++ {
		probeCtx, probeCancel := context.WithTimeout(waitCtx, DefaultProbeTimeout)
		err := d.probe(probeCtx)
		probeCancel()
		if err == nil {
			slog.InfoContext(ctx, "Provider passed its health check",
				slog.String("provider", d.name),
				slog.Int("attempts", attempt),
				slog.Duration("elapsed", time.Since(start)))
			return nil
		}
		if attempt == 1 {
			slog.InfoContext(ctx, "Waiting for the provider to pass its health check",
				slog.String("provider", d.name),
				slog.Duration("startupTimeout", d.startupTimeout),
				slog.Any("err", err))
		}
		select {
		case <-waitCtx.Done():
			if ctx.Err() != nil {
				return fmt.Errorf("waiting for provider %s: %w (last error: %v)", d.name, ctx.Err(), err)
			}
			return fmt.Errorf("provider %s not ready within %s: %w", d.name, d.startupTimeout, err)
		case <-time.After(startupPollInterval):
		}
	}
}
