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
	"cmp"
	"context"
	"fmt"
	"log/slog"
	"slices"
	"time"

	imageprovider "go.ate.dev/substrate/api/imageprovider/v1preview"
)

// DefaultSelfRenewalInterval is how often a self-renewing driver renews the
// credentials of its held images.
const DefaultSelfRenewalInterval = time.Minute

// selfRenewalPerImageTimeout bounds one authRefreshHook call during self
// renewal so a hung refresh on one image cannot stall all other images.
const selfRenewalPerImageTimeout = 30 * time.Second

// Values for a plugin's --credential-renewal flag.
const (
	// CredentialRenewalClient makes the caller keep credentials fresh with
	// SetCredentials.
	CredentialRenewalClient = "client"

	// CredentialRenewalSelf makes the plugin renew credentials with its own
	// keychain.
	CredentialRenewalSelf = "self"
)

// CredentialRenewalOptions returns the options for a lazily loading provider
// in the credential renewal mode, CredentialRenewalClient or
// CredentialRenewalSelf.
func CredentialRenewalOptions(mode string) ([]Option, error) {
	switch mode {
	case CredentialRenewalClient:
		return []Option{WithAuthRefresh(imageprovider.AuthRefresh_AUTH_REFRESH_REQUIRED)}, nil
	case CredentialRenewalSelf:
		return []Option{
			WithAuthRefresh(imageprovider.AuthRefresh_AUTH_REFRESH_NOT_NEEDED),
			WithSelfRenewal(DefaultSelfRenewalInterval),
		}, nil
	}
	return nil, fmt.Errorf("credential renewal must be %q or %q, got %q", CredentialRenewalClient, CredentialRenewalSelf, mode)
}

// startSelfRenewal starts the loop that renews the credentials of held
// images every d.selfRenewal. Close stops it.
func (d *Driver) startSelfRenewal() {
	ctx, cancel := context.WithCancel(context.Background())
	d.stopRenewal = cancel
	d.renewNow = make(chan struct{}, 1)
	d.renewalDone = make(chan struct{})
	go func() {
		defer close(d.renewalDone)
		t := time.NewTicker(d.selfRenewal)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-d.renewNow:
				d.renewCredentials(ctx)
			case <-t.C:
				d.renewCredentials(ctx)
			}
		}
	}()
}

// triggerSelfRenewal requests an immediate credential renewal pass when self
// renewal is enabled.
func (d *Driver) triggerSelfRenewal() {
	if d.renewNow == nil {
		return
	}
	select {
	case d.renewNow <- struct{}{}:
	default:
	}
}

// renewCredentials calls the auth refresh hook with no credentials for each
// held image that has at least one authenticated holder, so the provider
// renews credentials with its keychain without touching anonymous-only images.
// It logs failures and tries again on the next tick.
func (d *Driver) renewCredentials(ctx context.Context) {
	var targets []refreshTarget
	d.mu.Lock()
	for imageKey, img := range d.images {
		var ref string
		var bestKey holderKey
		for k, h := range d.holders {
			if h.imageKey != imageKey || h.authKey == "" {
				continue
			}
			if ref == "" || cmp.Or(cmp.Compare(k.mountRoot, bestKey.mountRoot), cmp.Compare(k.holderID, bestKey.holderID)) < 0 {
				ref, bestKey = h.imageRef, k
			}
		}
		if ref != "" {
			targets = append(targets, refreshTarget{imageKey: imageKey, imageRef: ref, digest: img.meta.digest})
		}
	}
	d.mu.Unlock()

	slices.SortFunc(targets, func(a, b refreshTarget) int {
		return cmp.Compare(a.imageKey, b.imageKey)
	})
	for _, t := range targets {
		if ctx.Err() != nil {
			return
		}
		callCtx, cancel := context.WithTimeout(ctx, selfRenewalPerImageTimeout)
		err := d.authRefreshHook(callCtx, t.imageKey, t.imageRef, nil)
		cancel()
		if err != nil {
			slog.WarnContext(ctx, "Failed to renew registry credentials",
				slog.String("provider", d.name),
				slog.String("image", t.imageRef),
				slog.String("digest", t.digest),
				slog.Any("err", err))
		}
	}
}
