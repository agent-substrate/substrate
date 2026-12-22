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
	"errors"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"time"

	imageprovider "go.ate.dev/substrate/api/imageprovider/v1preview"
	providerclient "go.ate.dev/substrate/internal/imageprovider/client"
)

const (
	// providerAuthRefreshPeriod is how often atelet sends fresh registry
	// credentials for the auth keys that need them. The credential
	// provider keychain keeps an answer for at least a minute, so the plugin
	// is never more than one cache period behind atelet.
	providerAuthRefreshPeriod = time.Minute
)

// providerAuthEntry is one answer the plugin gave for an auth key. Entries
// are compared by identity, so a refresh pass can tell whether the entry it
// read was replaced since.
type providerAuthEntry struct {
	mode imageprovider.AuthRefresh
}

// providerAuthModes remembers what the plugin reported in auth_refresh for
// each auth key. Holders with the same auth key share credentials, and one
// SetCredentials refreshes them all. atelet refreshes an auth key it has no
// answer for, for example after it restarts. The zero value is ready to use.
type providerAuthModes struct {
	mu    sync.Mutex
	modes map[string]*providerAuthEntry
	// resets counts clearUnsupported calls, so a refresh pass can tell that
	// the plugin may have changed while it waited for an answer.
	resets uint64
	// unsupported is set when the plugin does not implement SetCredentials.
	unsupported bool
}

// providerAuthSeen is what a refresh pass read about an auth key before it
// called the plugin.
type providerAuthSeen struct {
	entry  *providerAuthEntry
	resets uint64
}

// prepared records the auth_refresh that PrepareImage returned for a holder
// with authKey. The auth key keeps needing refreshes while any of its holders
// does, so AUTH_REFRESH_NOT_NEEDED does not replace an earlier answer.
func (m *providerAuthModes) prepared(authKey string, r imageprovider.AuthRefresh) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.modes == nil {
		m.modes = make(map[string]*providerAuthEntry)
	}
	if m.modes[authKey] == nil || r != imageprovider.AuthRefresh_AUTH_REFRESH_NOT_NEEDED {
		m.modes[authKey] = &providerAuthEntry{mode: r}
	}
}

// require marks authKeys as needing a refresh, because the plugin reports
// that their holders need credentials.
func (m *providerAuthModes) require(authKeys []string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.modes == nil {
		m.modes = make(map[string]*providerAuthEntry)
	}
	for _, k := range authKeys {
		m.modes[k] = &providerAuthEntry{mode: imageprovider.AuthRefresh_AUTH_REFRESH_REQUIRED}
	}
}

// clearUnsupported forgets that the plugin does not implement SetCredentials.
// atelet calls it when the plugin reports a new instance_id, since a new
// plugin may implement it.
func (m *providerAuthModes) clearUnsupported() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.unsupported = false
	m.resets++
}

// reset clears all recorded auth_refresh answers and the unsupported flag, for
// example when the plugin socket disappears.
func (m *providerAuthModes) reset() {
	m.mu.Lock()
	defer m.mu.Unlock()
	clear(m.modes)
	m.unsupported = false
	m.resets++
}

// needsRefresh reports whether atelet must refresh authKey, and what it read
// about the auth key. It refreshes any auth key not marked
// AUTH_REFRESH_NOT_NEEDED.
func (m *providerAuthModes) needsRefresh(authKey string) (bool, providerAuthSeen) {
	m.mu.Lock()
	defer m.mu.Unlock()
	seen := providerAuthSeen{entry: m.modes[authKey], resets: m.resets}
	if m.unsupported {
		return false, seen
	}
	return seen.entry == nil || seen.entry.mode != imageprovider.AuthRefresh_AUTH_REFRESH_NOT_NEEDED, seen
}

// setIfUnchanged records r for authKey unless a prepare or the plugin replaced
// what needsRefresh read, or the plugin reported a new instance_id since.
func (m *providerAuthModes) setIfUnchanged(authKey string, seen providerAuthSeen, r imageprovider.AuthRefresh) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.modes[authKey] != seen.entry || m.resets != seen.resets {
		return
	}
	if m.modes == nil {
		m.modes = make(map[string]*providerAuthEntry)
	}
	m.modes[authKey] = &providerAuthEntry{mode: r}
}

// setUnsupported records that the plugin does not implement SetCredentials,
// unless clearUnsupported ran since seen.
func (m *providerAuthModes) setUnsupported(seen providerAuthSeen) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.resets == seen.resets {
		m.unsupported = true
	}
}

// retain forgets the auth keys not in authKeys, whose holders were all
// removed.
func (m *providerAuthModes) retain(authKeys map[string]string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for k := range m.modes {
		if _, ok := authKeys[k]; !ok {
			delete(m.modes, k)
		}
	}
}

// runProviderAuthRefresh refreshes the registry credentials of the auth keys
// that need it every providerAuthRefreshPeriod, and right away on each value
// from kick, until ctx ends. It runs apart from the monitor, so a slow plugin
// does not hold up reconciles.
func (s *Atelet) runProviderAuthRefresh(ctx context.Context, socket, actorsDir string, kick <-chan struct{}) {
	ticker := time.NewTicker(providerAuthRefreshPeriod)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		case <-kick:
		}
		if avail, err := providerclient.IsSocketAvailable(socket); err != nil {
			slog.WarnContext(ctx, "Image provider socket check failed", slog.String("socket", socket), slog.Any("err", err))
		} else if avail {
			s.refreshProviderAuth(ctx, actorsDir)
		}
	}
}

// refreshProviderAuth sends fresh registry credentials once for each auth key
// of the provider holders the overlay specs under actorsDir record, if the
// auth key needs them. An unreadable spec does not stop the refresh of the
// others. An auth key without credentials is tried again on the
// next pass. A plugin without SetCredentials gets no more refreshes until it
// reports a new instance_id.
func (s *Atelet) refreshProviderAuth(ctx context.Context, actorsDir string) {
	holders, err := activeProviderHolders(actorsDir)
	if err != nil {
		slog.WarnContext(ctx, "Failed to read some overlay specs; refreshing the image provider holders of the others", slog.Any("err", err))
	}
	// refs maps each non-empty auth key to the image of one of its holders,
	// which the keychain resolves credentials for. Holders prepared anonymously
	// (empty AuthKey) are skipped.
	refs := make(map[string]string)
	for _, h := range holders {
		if h.authKey == "" {
			continue
		}
		ref := h.imageRef
		if s.imageCache != nil {
			ref = s.imageCache.RewriteRef(ref)
		}
		if _, ok := refs[h.authKey]; !ok {
			refs[h.authKey] = ref
		}
	}
	s.providerAuth.retain(refs)
	for _, key := range slices.Sorted(maps.Keys(refs)) {
		need, seen := s.providerAuth.needsRefresh(key)
		if !need {
			continue
		}
		rpcCtx, cancel := context.WithTimeout(ctx, providerSetCredentialsTimeout)
		res, err := s.imageProvider.SetCredentials(rpcCtx, &providerclient.SetCredentialsRequest{AuthKey: key, ImageRef: refs[key]})
		cancel()
		switch {
		case errors.Is(err, providerclient.ErrNotSupported):
			slog.WarnContext(ctx, "Image provider plugin cannot refresh registry credentials",
				slog.String("provider", s.imageProvider.Name()), slog.Any("err", err))
			s.instruments.recordImageProviderSetCredentialsFailure(ctx, s.imageProvider.Name(), "not_supported")
			s.providerAuth.setUnsupported(seen)
			return
		case errors.Is(err, providerclient.ErrNoCredentials):
			// For example a public repository.
			slog.DebugContext(ctx, "No registry credentials to refresh for image provider holders",
				slog.String("provider", s.imageProvider.Name()), slog.String("auth_key", key))
		case err != nil:
			slog.WarnContext(ctx, "Failed to refresh registry credentials of image provider holders",
				slog.String("provider", s.imageProvider.Name()), slog.String("auth_key", key), slog.Any("err", err))
			s.instruments.recordImageProviderSetCredentialsFailure(ctx, s.imageProvider.Name(), providerErrorType(err, "keychain"))
		default:
			s.providerCreds.add(key)
			s.providerAuth.setIfUnchanged(key, seen, res.AuthRefresh)
		}
	}
}
