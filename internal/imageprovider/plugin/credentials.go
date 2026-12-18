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
	"errors"
	"fmt"
	"maps"
	"time"

	"go.ate.dev/substrate/internal/imageprovider/client"
)

// authScope names the credentials of the holders with authKey under
// mountRoot.
type authScope struct {
	mountRoot string
	authKey   string
}

// storedCreds are the credentials a caller set for an auth scope.
type storedCreds struct {
	auth       *client.AuthConfig
	generation int64
	// lastUse is the time of the last SetCredentials with the scope, or of
	// the last removal of a holder with it.
	lastUse time.Time
}

// SetCredentials creates or replaces the registry credentials that
// req.AuthKey names under mountRoot. The driver keeps the credentials with
// the highest generation it got, so an equal or lower generation changes
// nothing. It keeps them in memory only, and drops them once no holder has
// used req.AuthKey for the credential grace period after the last
// SetCredentials or removal of a holder with it. PrepareImage reads images
// with them.
//
// It returns an error wrapping client.ErrNotSupported when the driver does
// not serve mountRoot, and ErrClosed after Close.
func (d *Driver) SetCredentials(_ context.Context, mountRoot string, req *client.SetCredentialsRequest) (*client.SetCredentialsResult, error) {
	switch {
	case mountRoot == "":
		return nil, errors.New("mount root is required")
	case req == nil || req.AuthKey == "":
		return nil, errors.New("auth key is required")
	case req.AuthConfig.Empty():
		return nil, errors.New("credentials are required")
	case req.Generation <= 0:
		return nil, fmt.Errorf("generation %d must be positive", req.Generation)
	case !d.servedRoots[mountRoot]:
		return nil, fmt.Errorf("mount root %s is not served: %w", mountRoot, client.ErrNotSupported)
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return nil, ErrClosed
	}
	scope := authScope{mountRoot: mountRoot, authKey: req.AuthKey}
	c := d.credsLocked(scope)
	if c == nil || req.Generation > c.generation {
		auth := *req.AuthConfig
		c = &storedCreds{auth: &auth, generation: req.Generation}
		d.creds[scope] = c
		d.forgetCheckedScopeLocked(scope)
	}
	c.lastUse = time.Now()
	d.scheduleCredsSweepLocked()
	return &client.SetCredentialsResult{Generation: c.generation}, nil
}

// credsLocked returns the credentials of scope, or nil. It first drops the
// credentials that no holder used for the grace period.
func (d *Driver) credsLocked(scope authScope) *storedCreds {
	d.pruneExpiredCredsLocked(time.Now())
	return d.creds[scope]
}

// pruneExpiredCredsLocked drops credentials that no holder has used for the
// credential grace period and clears their cached registry access checks.
func (d *Driver) pruneExpiredCredsLocked(now time.Time) {
	if len(d.creds) == 0 {
		return
	}
	active := d.activeScopesLocked()
	maps.DeleteFunc(d.creds, func(s authScope, c *storedCreds) bool {
		if _, inUse := active[s]; !inUse && now.Sub(c.lastUse) >= d.credentialGrace {
			d.forgetCheckedScopeLocked(s)
			return true
		}
		return false
	})
}

// forgetCheckedScopeLocked clears cached registry access checks for scope so
// rotated or replaced credentials are re-verified before serving cached images.
func (d *Driver) forgetCheckedScopeLocked(scope authScope) {
	maps.DeleteFunc(d.checked, func(k accessKey, _ int64) bool {
		return k.mountRoot == scope.mountRoot && k.authKey == scope.authKey
	})
}

// scheduleCredsSweepLocked arms or updates d.credsTimer to drop expired unused
// credentials from memory even when no RPCs arrive.
func (d *Driver) scheduleCredsSweepLocked() {
	if d.closed {
		return
	}
	var earliest time.Time
	if len(d.creds) > 0 {
		active := d.activeScopesLocked()
		for s, c := range d.creds {
			if _, inUse := active[s]; inUse {
				continue
			}
			exp := c.lastUse.Add(d.credentialGrace)
			if earliest.IsZero() || exp.Before(earliest) {
				earliest = exp
			}
		}
	}
	if d.credsTimer != nil {
		d.credsTimer.Stop()
		d.credsTimer = nil
	}
	d.credsTimerGen++
	if earliest.IsZero() {
		return
	}
	delay := max(time.Until(earliest), time.Nanosecond)
	gen := d.credsTimerGen
	d.credsTimer = time.AfterFunc(delay, func() {
		d.sweepExpiredCreds(gen)
	})
}

func (d *Driver) sweepExpiredCreds(gen uint64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed || d.credsTimerGen != gen {
		return
	}
	d.credsTimer = nil
	d.pruneExpiredCredsLocked(time.Now())
	d.scheduleCredsSweepLocked()
}

// touchCredsLocked restarts the grace period of scope's credentials, for
// example when a holder with them goes.
func (d *Driver) touchCredsLocked(scope authScope) {
	if c := d.creds[scope]; c != nil {
		c.lastUse = time.Now()
		d.scheduleCredsSweepLocked()
	}
}

// activeScopesLocked returns the set of auth scopes referenced by live holders.
func (d *Driver) activeScopesLocked() map[authScope]struct{} {
	active := make(map[authScope]struct{}, len(d.holders))
	for k, h := range d.holders {
		if h.authKey != "" {
			active[authScope{mountRoot: k.mountRoot, authKey: h.authKey}] = struct{}{}
		}
	}
	return active
}
