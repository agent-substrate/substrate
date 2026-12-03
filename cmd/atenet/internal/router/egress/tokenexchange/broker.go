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
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"time"

	"golang.org/x/sync/singleflight"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"k8s.io/apimachinery/pkg/util/cache"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/proto/tokenexchangepb"
	"go.ate.dev/substrate/internal/resources"
)

const (
	// Bounds an exchange that outlives its caller so a hung endpoint cannot hold
	// its singleflight key forever.
	exchangeTimeout    = 10 * time.Second
	minReuseMargin     = 30 * time.Second
	unknownExpiryReuse = 60 * time.Second
)

// ErrMint wraps a failure to mint the subject JWT, so callers can tell it from
// a failed exchange.
var ErrMint = errors.New("minting the subject token")

type subjectMinter interface {
	Token(ctx context.Context, ref resources.ActorRef, src *ateapi.ActorJwtSource) (string, error)
}

// Broker exchanges actor JWTs for tokens and reuses each token until a third
// of its lifetime, or 30 seconds, remains, whichever comes first. Tokens are
// cached per actor (atespace and name, not UID) and exchange configuration;
// because the subject JWT minter also caches by actor name, a recreated actor
// can inherit its predecessor's identity until both caches refresh.
type Broker struct {
	minter subjectMinter
	client *Client
	tokens *cache.Expiring
	flight singleflight.Group
}

// NewBroker returns a Broker that mints subject JWTs with minter and exchanges
// them with client.
func NewBroker(minter subjectMinter, client *Client) *Broker {
	return &Broker{
		minter: minter,
		client: client,
		tokens: cache.NewExpiring(),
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
		b.tokens.Set(key, token.AccessToken, reuse)
	}
	return token.AccessToken, nil
}

func reuseFor(token Token) time.Duration {
	if token.ExpiresAt.IsZero() {
		return unknownExpiryReuse
	}
	lifetime := time.Until(token.ExpiresAt)
	return lifetime - max(lifetime/3, minReuseMargin)
}

func (b *Broker) cached(key string) (string, bool) {
	v, ok := b.tokens.Get(key)
	s, _ := v.(string)
	return s, ok
}

func tokenKey(ref resources.ActorRef, src *ateapi.TokenExchangeSource, res, auds, scopes []string, params []FormEntry) (string, error) {
	subj := src.GetSubjectActorJwt()
	entries := make([]*tokenexchangepb.TokenCacheKey_FormEntry, len(params))
	for i, p := range params {
		entries[i] = &tokenexchangepb.TokenCacheKey_FormEntry{Key: p.Key, Value: p.Value}
	}
	raw, err := proto.MarshalOptions{Deterministic: true}.Marshal(&tokenexchangepb.TokenCacheKey{
		Atespace:                    ref.Atespace,
		ActorName:                   ref.Name,
		TokenUrl:                    src.GetTokenUrl(),
		SubjectJwtAudiences:         slices.Sorted(slices.Values(subj.GetAudiences())),
		SubjectJwtExpirationSeconds: subj.GetExpirationSeconds(),
		Resources:                   res,
		Audiences:                   auds,
		Scopes:                      scopes,
		RequestedTokenType:          src.GetRequestedTokenType(),
		AdditionalParameters:        entries,
	})
	if err != nil {
		return "", fmt.Errorf("encoding the token key: %w", err)
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}
