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

	imageprovider "go.ate.dev/substrate/api/imageprovider/v1preview"
	"go.ate.dev/substrate/internal/imageprovider/client"
)

// CanProvide reports whether the driver can serve the image under mountRoot
// now. The driver serves only IMAGE_FORM_ROOTFS; direct callers may pass a nil
// req or leave req.Form as IMAGE_FORM_UNSPECIFIED for IMAGE_FORM_ROOTFS. It
// returns false for a mount root or image form the driver does not serve, true
// for an image that is mounted, false for one the provider recently declined,
// and otherwise whether the provider passes its health checks. It returns
// false while the driver is shutting down.
func (d *Driver) CanProvide(ctx context.Context, mountRoot string, req *client.CanProvideRequest) (bool, error) {
	if !d.servedRoots[mountRoot] {
		return false, nil
	}
	ref := ""
	if req != nil {
		if req.Form != imageprovider.ImageForm_IMAGE_FORM_UNSPECIFIED && req.Form != imageprovider.ImageForm_IMAGE_FORM_ROOTFS {
			return false, nil
		}
		ref = req.ImageRef
	}
	d.mu.Lock()
	if d.stoppingLocked() {
		d.mu.Unlock()
		return false, nil
	}
	var layers []string
	declined := false
	// Only an image this driver resolved can be mounted or declined.
	if meta := d.resolvedMeta[ref]; meta != nil {
		imageKey := CanonicalImageRef(ref, meta.digest)
		if img, ok := d.images[imageKey]; ok && !img.evicted {
			layers = slices.Clone(img.layers)
		}
		declined = d.isDeclinedLocked(imageKey, time.Now())
	}
	d.mu.Unlock()

	if ok, err := d.checkLayers(layers); ok && err == nil {
		return true, nil
	}
	if declined {
		return false, nil
	}
	probeCtx, cancel := context.WithTimeout(ctx, DefaultProbeTimeout)
	defer cancel()
	if err := d.probe(probeCtx); err != nil {
		slog.DebugContext(ctx, "Provider failed its health check",
			slog.String("provider", d.name),
			slog.Any("err", err))
		return false, nil
	}
	return true, nil
}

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
