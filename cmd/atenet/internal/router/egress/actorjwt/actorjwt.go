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

// Package actorjwt mints the actor JWTs that egress policies inject.
package actorjwt

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"time"

	"golang.org/x/sync/singleflight"
	"google.golang.org/protobuf/proto"
	"k8s.io/apimachinery/pkg/util/cache"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/resources"
)

// Bounds a mint that outlives its caller so a hung RPC cannot hold its
// singleflight key indefinitely.
const mintTimeout = 10 * time.Second

// Minter mints actor JWTs and reuses each token until a third of its lifetime
// remains. Tokens are cached by actor name, so an actor recreated under the
// same name can get its predecessor's token until then.
type Minter struct {
	client ateapi.ControlClient
	// tokens maps a tokenKey to a JWT until the token's refresh point.
	tokens *cache.Expiring
	// flight collapses concurrent mints of one token into a single call.
	flight singleflight.Group
}

// New returns a Minter that mints through client.
func New(client ateapi.ControlClient) *Minter {
	return &Minter{client: client, tokens: cache.NewExpiring()}
}

// Token returns a JWT for the actor ref names, bound to src's audiences and
// lifetime. MintActorJwt errors are returned wrapped.
func (m *Minter) Token(ctx context.Context, ref resources.ActorRef, src *ateapi.ActorJwtSource) (string, error) {
	req := &ateapi.MintActorJwtRequest{
		Actor:             ref.ToObjectRef(),
		Audiences:         slices.Sorted(slices.Values(src.GetAudiences())),
		ExpirationSeconds: src.GetExpirationSeconds(),
	}
	key, err := tokenKey(req)
	if err != nil {
		return "", err
	}
	if jwt, ok := m.cached(key); ok {
		return jwt, nil
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}

	// Outlives the caller so a leader going away does not fail joined callers,
	// while still bounded by mintTimeout.
	ch := m.flight.DoChan(key, func() (any, error) {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), mintTimeout)
		defer cancel()
		return m.mint(ctx, key, ref, req)
	})
	select {
	case <-ctx.Done():
		return "", ctx.Err()
	case res := <-ch:
		if res.Err != nil {
			return "", res.Err
		}
		return res.Val.(string), nil
	}
}

// mint sends req and caches the token under key, unless a flight that just
// finished has already stored one.
func (m *Minter) mint(ctx context.Context, key string, ref resources.ActorRef, req *ateapi.MintActorJwtRequest) (string, error) {
	if jwt, ok := m.cached(key); ok {
		return jwt, nil
	}
	resp, err := m.client.MintActorJwt(ctx, req)
	if err != nil {
		return "", fmt.Errorf("minting an actor JWT for %s: %w", ref, err)
	}
	reuseFor := time.Until(resp.GetExpireTime().AsTime()) - time.Duration(req.GetExpirationSeconds())*time.Second/3
	if reuseFor > 0 {
		m.tokens.Set(key, resp.GetActorJwt(), reuseFor)
	}
	return resp.GetActorJwt(), nil
}

func (m *Minter) cached(key string) (string, bool) {
	v, ok := m.tokens.Get(key)
	s, _ := v.(string)
	return s, ok
}

// tokenKey hashes req's deterministic encoding so cache keys stay fixed-size.
func tokenKey(req *ateapi.MintActorJwtRequest) (string, error) {
	b, err := proto.MarshalOptions{Deterministic: true}.Marshal(req)
	if err != nil {
		return "", fmt.Errorf("encoding the token key: %w", err)
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:]), nil
}
