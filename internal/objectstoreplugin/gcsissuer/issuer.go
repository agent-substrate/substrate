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

// Package gcsissuer mints GCS tokens downscoped to an actor's grants. It is the
// GCS half of the control plugin's credential exchange: actorscope decides what
// an actor may touch, this package turns that into a credential GCS enforces.
//
// The source credential is a token for the snapshot transfer service account,
// which the pod's own identity impersonates through the IAM Credentials API.
// GCS audit logs then name that account rather than ate-api-server. Each
// source token is exchanged at STS once, for an intermediary token and a
// session key. Downscoped tokens are then minted locally, with the actor's
// Credential Access Boundary encrypted into it, so STS sees one call per source
// token instead of one per actor. A downscoped token expires with the
// intermediary token. STS gives that the source token's remaining life, and
// the issuer never lets it outlive the source token. A boundary too large for
// a locally minted token, from a long storage location, goes to STS instead,
// which downscopes that actor's token itself.
package gcsissuer

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"sync/atomic"
	"time"

	"github.com/google/cel-go/cel"
	"golang.org/x/oauth2"
	"golang.org/x/sync/singleflight"
	"google.golang.org/api/option"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/apimachinery/pkg/util/cache"
	"k8s.io/utils/lru"

	"go.ate.dev/substrate/internal/objectstoreplugin/actorscope"
	"go.ate.dev/substrate/internal/objectstoreplugin/credential"
	"go.ate.dev/substrate/internal/objectstoreplugin/gcsboundary"
	"go.ate.dev/substrate/internal/resources"
)

const (
	// cloudPlatformScope is the scope the source token is requested with. The
	// boundary narrows it to the actor's prefixes.
	cloudPlatformScope = "https://www.googleapis.com/auth/cloud-platform"

	// minServeLifetime is the least remaining lifetime a token is cached and
	// served with, the same on the node plugin's side.
	minServeLifetime = credential.MinServeLifetime
	// defaultCacheSize bounds the per-actor cache. A miss costs a local mint,
	// never correctness.
	defaultCacheSize = 100_000
	// stsTimeout bounds one exchange.
	stsTimeout = 30 * time.Second
)

// Issuer mints per-actor downscoped tokens from the transfer account's token
// and caches them by actor UID.
type Issuer struct {
	source     oauth2.TokenSource
	iamOptions []option.ClientOption
	client     *http.Client
	now        func() time.Time
	cache      *lru.Cache
	cel        *cel.Env

	flight singleflight.Group
	// intermediaries maps a source token to its *intermediary until the
	// intermediary expires.
	intermediaries *cache.Expiring
	// latest is the intermediary that expires last, minted with while a
	// refreshed source token's exchange runs or after it fails.
	latest atomic.Pointer[intermediary]
	// failure holds the last failed exchange while new ones are paused.
	failure atomic.Pointer[failure]
}

// entry is a cached token with the grants it was minted for, so a request can
// tell whether the token covers it.
type entry struct {
	token  credential.Token
	grants []actorscope.Grant
}

// Option configures an Issuer.
type Option func(*Issuer)

// WithIAMCredentialsOptions configures the IAM Credentials client, for tests.
func WithIAMCredentialsOptions(opts ...option.ClientOption) Option {
	return func(i *Issuer) { i.iamOptions = opts }
}

// WithTokenSource replaces the transfer account's token, for tests.
func WithTokenSource(ts oauth2.TokenSource) Option { return func(i *Issuer) { i.source = ts } }

// WithHTTPClient overrides the client used for STS, for tests.
func WithHTTPClient(c *http.Client) Option { return func(i *Issuer) { i.client = c } }

// WithClock overrides the clock, for tests.
func WithClock(now func() time.Time) Option { return func(i *Issuer) { i.now = now } }

// WithCacheSize bounds the token cache. A size below one is treated as one,
// since lru.New(0) would mean no bound at all.
func WithCacheSize(n int) Option {
	return func(i *Issuer) { i.cache = lru.New(max(n, 1)) }
}

// New returns an Issuer whose source credential is a token for the transfer
// service account with email account. Tests that replace the source with
// WithTokenSource pass an empty account. The credential keeps refreshing for
// the Issuer's whole life, so ctx is detached from cancellation.
func New(ctx context.Context, account string, opts ...Option) (*Issuer, error) {
	i := &Issuer{
		client:         &http.Client{Timeout: stsTimeout},
		now:            time.Now,
		cache:          lru.New(defaultCacheSize),
		intermediaries: cache.NewExpiring(),
	}
	for _, o := range opts {
		o(i)
	}
	env, err := cel.NewEnv()
	if err != nil {
		return nil, fmt.Errorf("while creating the CEL environment: %w", err)
	}
	i.cel = env
	if i.source == nil {
		src, err := newTransferAccountSource(context.WithoutCancel(ctx), account, i.iamOptions...)
		if err != nil {
			return nil, err
		}
		i.source = src
	}
	return i, nil
}

// Issue returns a token downscoped to grants for the actor. A cached token is
// returned while it covers the grants and has at least minServeLifetime left,
// unless force is set, which mints regardless and is what the node plugin
// sends after GCS refused a token. A forced locally minted token still uses
// the stored intermediary token: a new one for the same source token carries
// the same permissions, and an STS call on every refusal would bring back the
// per-actor calls this package avoids.
//
// A minted token expires with the intermediary token it was minted from, which
// expires no later than its source token. A token STS downscopes itself also
// expires no later than its source token. Normally a minted token starts with
// at least minServeLifetime: the source token is fetched again once less than
// sourceRefreshMargin is left, and mints keep using the previous intermediary
// until the new one is exchanged. When fetching or exchanging the source token
// keeps failing, mints use what is left, so a token can start with as little
// as stsTimeout. A minted token with less than minServeLifetime left is handed
// out anyway, since a short token beats a failed transfer, but it is not
// cached.
//
// The cache is keyed by actor UID and each entry remembers its grants. Grants
// narrow when the tag an actor was created from drops out after its first
// completed suspend, and the cached token still covers that, a hit. They
// widen when a never-suspended actor is repointed to another storage
// location, and the cached token lacks it, a mint. So the common path costs
// nothing and a repoint never hands out a token GCS would refuse.
//
// A grant set the access boundary cannot express fails with codes.Internal.
// The caller's own context error is returned as it is. Every other failure is
// a source token, STS, network or encryption failure and carries no code.
func (i *Issuer) Issue(ctx context.Context, actorUID string, grants []actorscope.Grant, force bool) (credential.Token, error) {
	if len(grants) == 0 {
		// Checked before the cache: an empty set is covered by any cached
		// token, but an actor with no grants must get nothing.
		return credential.Token{}, status.Error(codes.Internal, "actor has no storage grants")
	}
	if !force {
		if v, ok := i.cache.Get(actorUID); ok {
			if e := v.(entry); covers(e.grants, grants) && e.token.Expiry.Sub(i.now()) >= minServeLifetime {
				return e.token, nil
			}
		}
	}
	tok, err := i.mint(ctx, grants)
	if err != nil {
		return credential.Token{}, err
	}
	if tok.Expiry.Sub(i.now()) >= minServeLifetime {
		i.cache.Add(actorUID, entry{token: tok, grants: slices.Clone(grants)})
	}
	return tok, nil
}

// covers reports whether a token minted with the cached grants can serve a
// request for the requested grants: each requested prefix must appear in the
// cached grants with the same or higher access. Prefixes are compared as
// written, since both sides build them with the same helper.
func covers(cached, requested []actorscope.Grant) bool {
	for _, r := range requested {
		if !slices.ContainsFunc(cached, func(c actorscope.Grant) bool {
			return c.Prefix == r.Prefix && c.Access >= r.Access
		}) {
			return false
		}
	}
	return true
}

func (i *Issuer) mint(ctx context.Context, grants []actorscope.Grant) (credential.Token, error) {
	rules, err := gcsboundary.FromGrants(grants)
	if err != nil {
		return credential.Token{}, status.Errorf(codes.Internal, "while building the access boundary: %v", err)
	}
	plain, err := encode(i.cel, rules)
	if err != nil {
		return credential.Token{}, status.Errorf(codes.Internal, "while encoding the access boundary: %v", err)
	}
	tooLong := func(r gcsboundary.Rule) bool { return len(r.ObjectPrefix) > resources.MaxGCSResourceName }
	if len(plain) > maxBoundary || slices.ContainsFunc(rules, tooLong) {
		return i.exchangeServerSide(ctx, rules)
	}
	in, err := i.currentIntermediary(ctx)
	if err != nil {
		return credential.Token{}, err
	}
	tok, err := in.seal(plain)
	if err != nil {
		return credential.Token{}, err
	}
	return credential.Token{AccessToken: tok, Expiry: in.expiry}, nil
}
