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

package tokenexchange

import (
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"golang.org/x/sync/singleflight"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/resources"
)

const (
	// Bounds an exchange that outlives its caller so a hung endpoint cannot hold
	// its singleflight key forever.
	exchangeTimeout                   = 10 * time.Second
	minReuseMargin                    = 30 * time.Second
	unknownExpiryReuse                = 60 * time.Second
	maxReuse                          = time.Hour
	maxCachedTokens                   = 10_000
	maxCachedTokensPerAtespace        = 1_000
	cacheSweepInterval                = 5 * time.Minute
	maxConcurrentExchanges            = 64
	maxConcurrentExchangesPerAtespace = 16
	// Kept below client.go's maxConnsPerHost (32) so a stalling host fails fast
	// before queueing inside http.Transport and pinning global slots.
	maxConcurrentExchangesPerHost = 16
)

// ErrMint wraps a failure to mint the subject JWT, so callers can tell it from
// a failed exchange.
var ErrMint = errors.New("minting the subject token")

type subjectMinter interface {
	Token(ctx context.Context, ref resources.ActorRef, src *ateapi.ActorJwtSource) (string, error)
}

// Broker exchanges actor JWTs for tokens and reuses each token until a third
// of its lifetime, or 30 seconds, remains, whichever comes first, and for at
// most an hour. Tokens are cached per actor (atespace and name, not UID) and
// exchange configuration; because the subject JWT minter also caches by actor
// name, a recreated actor can inherit its predecessor's identity for up to the
// subject JWT cache window plus an hour.
type Broker struct {
	minter  subjectMinter
	client  *Client
	tokens  *tokenCache
	flight  singleflight.Group
	limiter *concurrencyLimiter
}

// NewBroker returns a Broker that mints subject JWTs with minter and exchanges
// them with client.
func NewBroker(minter subjectMinter, client *Client) *Broker {
	return &Broker{
		minter:  minter,
		client:  client,
		tokens:  newTokenCache(maxCachedTokens, maxCachedTokensPerAtespace, cacheSweepInterval),
		limiter: newConcurrencyLimiter(maxConcurrentExchanges, maxConcurrentExchangesPerAtespace, maxConcurrentExchangesPerHost),
	}
}

// Token returns a token for the actor ref names, exchanged as src describes.
// Errors carry a gRPC status code as Client.Exchange's do, and a failed mint
// also wraps ErrMint.
func (b *Broker) Token(ctx context.Context, ref resources.ActorRef, src *ateapi.TokenExchangeSource) (string, error) {
	if b == nil || b.client == nil || b.minter == nil {
		return "", status.Error(codes.FailedPrecondition, "token exchange broker is not configured")
	}
	if src.GetSubjectActorJwt() == nil {
		return "", status.Error(codes.FailedPrecondition, "token exchange source has no subject_actor_jwt")
	}
	res := slices.Sorted(slices.Values(src.GetResources()))
	auds := slices.Sorted(slices.Values(src.GetAudiences()))
	scopes := slices.Sorted(slices.Values(src.GetScopes()))
	params := make([]FormEntry, 0, len(src.GetAdditionalParameters()))
	for _, p := range src.GetAdditionalParameters() {
		params = append(params, FormEntry{Key: p.GetKey(), Value: p.GetValue()})
	}
	key, err := tokenKey(ref, src, res, auds, scopes, params)
	if err != nil {
		return "", err
	}
	if token, ok := b.cached(key); ok {
		return token, nil
	}
	if err := ctx.Err(); err != nil {
		return "", status.FromContextError(err).Err()
	}

	// Outlives the caller so a slow exchange still warms the cache for retries.
	ch := b.flight.DoChan(key, func() (any, error) {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), exchangeTimeout)
		defer cancel()
		return b.exchange(ctx, key, ref, src, res, auds, scopes, params)
	})
	select {
	case <-ctx.Done():
		return "", status.FromContextError(ctx.Err()).Err()
	case res := <-ch:
		if res.Err != nil {
			return "", res.Err
		}
		return res.Val.(string), nil
	}
}

func (b *Broker) exchange(ctx context.Context, key string, ref resources.ActorRef, src *ateapi.TokenExchangeSource, res, auds, scopes []string, params []FormEntry) (string, error) {
	if token, ok := b.cached(key); ok {
		return token, nil
	}
	release, ok := b.limiter.tryAcquire(ref.Atespace, tokenHost(src.GetTokenUrl()))
	if !ok {
		return "", status.Error(codes.Unavailable, "too many concurrent token exchanges")
	}
	defer release()
	subject, err := b.minter.Token(ctx, ref, src.GetSubjectActorJwt())
	if err != nil {
		// Convert bare context errors from the detached mint so callers get a
		// retryable gRPC code rather than Unknown or caller-cancel Canceled.
		if _, ok := status.FromError(err); !ok {
			switch {
			case errors.Is(err, context.DeadlineExceeded):
				err = status.Error(codes.DeadlineExceeded, err.Error())
			case errors.Is(err, context.Canceled):
				err = status.Error(codes.Unavailable, err.Error())
			}
		}
		return "", fmt.Errorf("%w: %w", ErrMint, err)
	}
	token, err := b.client.Exchange(ctx, Request{
		TokenURL:             src.GetTokenUrl(),
		SubjectToken:         subject,
		Resources:            res,
		Audiences:            auds,
		Scopes:               scopes,
		RequestedTokenType:   src.GetRequestedTokenType(),
		AdditionalParameters: params,
	})
	if err != nil {
		return "", fmt.Errorf("exchanging a token for %s at %s: %w", ref, src.GetTokenUrl(), err)
	}
	if reuse := reuseFor(token); reuse > 0 {
		b.tokens.add(ref.Atespace, key, token.AccessToken, reuse, time.Now())
	}
	return token.AccessToken, nil
}

func reuseFor(token Token) time.Duration {
	if token.ExpiresAt.IsZero() {
		return unknownExpiryReuse
	}
	lifetime := time.Until(token.ExpiresAt)
	return min(lifetime-max(lifetime/3, minReuseMargin), maxReuse)
}

func (b *Broker) cached(key string) (string, bool) {
	return b.tokens.get(key, time.Now())
}

func tokenHost(rawURL string) string {
	u, err := url.Parse(rawURL)
	if err != nil {
		return ""
	}
	return strings.ToLower(u.Hostname())
}

// concurrencyLimiter enforces global, per-atespace, and per-host concurrency
// caps without blocking.
type concurrencyLimiter struct {
	mu          sync.Mutex
	maxTotal    int
	maxAtespace int
	maxHost     int
	total       int
	byAtespace  map[string]int
	byHost      map[string]int
}

func newConcurrencyLimiter(maxTotal, maxAtespace, maxHost int) *concurrencyLimiter {
	return &concurrencyLimiter{
		maxTotal:    maxTotal,
		maxAtespace: maxAtespace,
		maxHost:     maxHost,
		byAtespace:  make(map[string]int),
		byHost:      make(map[string]int),
	}
}

func (l *concurrencyLimiter) tryAcquire(atespace, host string) (func(), bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.total >= l.maxTotal || l.byAtespace[atespace] >= l.maxAtespace || (host != "" && l.byHost[host] >= l.maxHost) {
		return nil, false
	}
	l.total++
	l.byAtespace[atespace]++
	if host != "" {
		l.byHost[host]++
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			l.mu.Lock()
			defer l.mu.Unlock()
			l.total--
			if l.byAtespace[atespace] <= 1 {
				delete(l.byAtespace, atespace)
			} else {
				l.byAtespace[atespace]--
			}
			if host != "" {
				if l.byHost[host] <= 1 {
					delete(l.byHost, host)
				} else {
					l.byHost[host]--
				}
			}
		})
	}, true
}

// tokenCache is an expiring LRU cache with both global and per-atespace entry
// caps. Expired entries are swept before evicting live entries and periodically
// on access so unused tokens do not linger in memory.
type tokenCache struct {
	mu             sync.Mutex
	maxTotal       int
	maxPerAtespace int
	sweepInterval  time.Duration
	lastSweep      time.Time
	entries        map[string]*tokenCacheEntry
	globalOrder    *list.List
	byAtespace     map[string]*list.List
}

type tokenCacheEntry struct {
	key        string
	atespace   string
	token      string
	expireTime time.Time
	globalElem *list.Element
	spaceElem  *list.Element
}

func newTokenCache(maxTotal, maxPerAtespace int, sweepInterval time.Duration) *tokenCache {
	return &tokenCache{
		maxTotal:       maxTotal,
		maxPerAtespace: maxPerAtespace,
		sweepInterval:  sweepInterval,
		entries:        make(map[string]*tokenCacheEntry),
		globalOrder:    list.New(),
		byAtespace:     make(map[string]*list.List),
	}
}

func (c *tokenCache) get(key string, now time.Time) (string, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.maybeSweepLocked(now)
	e, ok := c.entries[key]
	if !ok {
		return "", false
	}
	if now.After(e.expireTime) {
		c.removeLocked(e)
		return "", false
	}
	c.globalOrder.MoveToFront(e.globalElem)
	if spaceList := c.byAtespace[e.atespace]; spaceList != nil {
		spaceList.MoveToFront(e.spaceElem)
	}
	return e.token, true
}

func (c *tokenCache) add(atespace, key, token string, ttl time.Duration, now time.Time) {
	if c.maxTotal <= 0 || c.maxPerAtespace <= 0 || ttl <= 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.maybeSweepLocked(now)
	if existing, ok := c.entries[key]; ok {
		c.removeLocked(existing)
	}
	spaceList := c.byAtespace[atespace]
	if (spaceList != nil && spaceList.Len() >= c.maxPerAtespace) || len(c.entries) >= c.maxTotal {
		c.sweepExpiredLocked(now)
		spaceList = c.byAtespace[atespace]
	}
	for spaceList != nil && spaceList.Len() >= c.maxPerAtespace {
		c.removeLocked(spaceList.Back().Value.(*tokenCacheEntry))
		spaceList = c.byAtespace[atespace]
	}
	for len(c.entries) >= c.maxTotal {
		c.removeLocked(c.globalOrder.Back().Value.(*tokenCacheEntry))
	}
	spaceList = c.byAtespace[atespace]
	if spaceList == nil {
		spaceList = list.New()
		c.byAtespace[atespace] = spaceList
	}
	e := &tokenCacheEntry{
		key:        key,
		atespace:   atespace,
		token:      token,
		expireTime: now.Add(ttl),
	}
	e.globalElem = c.globalOrder.PushFront(e)
	e.spaceElem = spaceList.PushFront(e)
	c.entries[key] = e
}

func (c *tokenCache) maybeSweepLocked(now time.Time) {
	if c.sweepInterval <= 0 {
		return
	}
	if c.lastSweep.IsZero() {
		c.lastSweep = now
		return
	}
	if now.Sub(c.lastSweep) >= c.sweepInterval {
		c.sweepExpiredLocked(now)
	}
}

func (c *tokenCache) sweepExpiredLocked(now time.Time) {
	c.lastSweep = now
	for _, e := range c.entries {
		if now.After(e.expireTime) {
			c.removeLocked(e)
		}
	}
}

func (c *tokenCache) removeLocked(e *tokenCacheEntry) {
	delete(c.entries, e.key)
	c.globalOrder.Remove(e.globalElem)
	if spaceList := c.byAtespace[e.atespace]; spaceList != nil {
		spaceList.Remove(e.spaceElem)
		if spaceList.Len() == 0 {
			delete(c.byAtespace, e.atespace)
		}
	}
}

func (c *tokenCache) len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.entries)
}

func tokenKey(ref resources.ActorRef, src *ateapi.TokenExchangeSource, res, auds, scopes []string, params []FormEntry) (string, error) {
	subj := proto.CloneOf(src.GetSubjectActorJwt())
	subj.Audiences = slices.Sorted(slices.Values(subj.GetAudiences()))
	normParams := make([]*ateapi.FormEntry, len(params))
	for i, p := range params {
		normParams[i] = &ateapi.FormEntry{Key: p.Key, Value: p.Value}
	}
	norm := &ateapi.TokenExchangeSource{
		TokenUrl:             src.GetTokenUrl(),
		SubjectActorJwt:      subj,
		Resources:            res,
		Audiences:            auds,
		Scopes:               scopes,
		RequestedTokenType:   src.GetRequestedTokenType(),
		AdditionalParameters: normParams,
	}
	raw, err := proto.MarshalOptions{Deterministic: true}.Marshal(norm)
	if err != nil {
		return "", fmt.Errorf("encoding the token key: %w", err)
	}
	h := sha256.New()
	fmt.Fprintf(h, "%q %q\x00", ref.Atespace, ref.Name)
	h.Write(raw)
	return hex.EncodeToString(h.Sum(nil)), nil
}
