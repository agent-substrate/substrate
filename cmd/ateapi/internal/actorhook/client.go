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

// Package actorhook implements the control-plane client for validating
// API actor hooks.
package actorhook

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/api/hook/v1"
	"go.ate.dev/substrate/internal/apiconfig"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/principal"
	"go.ate.dev/substrate/pkg/proto/ateconfigpb"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

// Hooks invokes the configured APIActorHook endpoint for Actor mutations.
type Hooks interface {
	Enabled(golden bool) bool
	OnCreateActor(ctx context.Context, actor *ateapi.Actor, caller *hook.CallerPrincipal) (*CreateOutcome, error)
	OnUpdateActor(ctx context.Context, oldActor, newActor *ateapi.Actor, caller *hook.CallerPrincipal) error
	OnDeleteActor(ctx context.Context, atespace, name, uid string, caller *hook.CallerPrincipal)
	Close() error
}

// CreateOutcome holds state required to send a compensating OnDeleteActor
// call if CreateActor does not commit to PostgreSQL.
type CreateOutcome struct {
	c      *Client
	meta   *ateapi.ResourceMetadata
	caller *hook.CallerPrincipal
}

// Rollback sends a compensating OnDeleteActor once for an uncommitted create.
// Safe to call on a nil receiver or repeatedly.
func (o *CreateOutcome) Rollback(ctx context.Context) {
	if o == nil || o.c == nil || o.meta == nil {
		return
	}
	c, meta, caller := o.c, o.meta, o.caller
	o.c, o.meta, o.caller = nil, nil, nil
	rbCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), c.timeout)
	defer cancel()
	c.sendDelete(rbCtx, meta.GetAtespace(), meta.GetName(), meta.GetUid(), caller, "compensating OnDeleteActor")
}

// Option customizes a Client created by NewClient.
type Option func(*clientOptions)

type clientOptions struct {
	tlsOpts    TLSOptions
	hookClient hook.APIActorHookClient
}

// WithTLSOptions sets fallback CA and client credential paths.
func WithTLSOptions(opts TLSOptions) Option {
	return func(o *clientOptions) {
		o.tlsOpts = opts
	}
}

// WithHookClient injects a pre-built APIActorHookClient for unit tests.
func WithHookClient(client hook.APIActorHookClient) Option {
	return func(o *clientOptions) {
		o.hookClient = client
	}
}

// Client dials a single APIActorHook endpoint.
type Client struct {
	name                string
	client              hook.APIActorHookClient
	conn                *grpc.ClientConn
	timeout             time.Duration
	includeGoldenActors bool
}

// NewClient validates cfg and constructs an APIActorHook client.
func NewClient(cfg *ateconfigpb.APIActorHooksConfig, opts ...Option) (*Client, error) {
	if err := apiconfig.ValidateAPIActorHooksConfig(cfg); err != nil {
		return nil, err
	}
	if len(cfg.GetHooks()) == 0 {
		return nil, fmt.Errorf("api_actor_hooks.hooks must contain at least one target")
	}
	target := cfg.Hooks[0]
	var cOpts clientOptions
	for _, opt := range opts {
		opt(&cOpts)
	}

	timeout := apiconfig.DefaultAPIActorHookTimeout
	if target.Timeout != nil {
		timeout = target.Timeout.AsDuration()
	}

	c := &Client{
		name:                target.GetName(),
		timeout:             timeout,
		includeGoldenActors: target.IncludeGoldenActors,
	}

	if cOpts.hookClient != nil {
		c.client = cOpts.hookClient
		return c, nil
	}

	creds, err := buildTransportCredentials(target.Tls, cOpts.tlsOpts)
	if err != nil {
		return nil, fmt.Errorf("actor hook %q TLS setup: %w", c.name, err)
	}
	conn, err := grpc.NewClient(
		normalizeDialTarget(target.Endpoint),
		grpc.WithTransportCredentials(creds),
		grpc.WithStatsHandler(otelgrpc.NewClientHandler()),
	)
	if err != nil {
		return nil, fmt.Errorf("dialing actor hook %q (%q): %w", c.name, target.Endpoint, err)
	}
	conn.Connect()
	c.conn = conn
	c.client = hook.NewAPIActorHookClient(conn)
	return c, nil
}

// Close closes the underlying gRPC client connection, if any.
func (c *Client) Close() error {
	if c == nil || c.conn == nil {
		return nil
	}
	return c.conn.Close()
}

// Enabled reports whether hooks apply to an actor.
func (c *Client) Enabled(golden bool) bool {
	return c != nil && (!golden || c.includeGoldenActors)
}

// OnCreateActor invokes the configured hook synchronously before persistence.
// Returns a non-nil CreateOutcome on allow, unspecified decision, or RPC error
// so an uncommitted create sends a compensating OnDeleteActor.
func (c *Client) OnCreateActor(ctx context.Context, actor *ateapi.Actor, caller *hook.CallerPrincipal) (*CreateOutcome, error) {
	if c == nil {
		return nil, nil
	}
	outcome := &CreateOutcome{
		c:      c,
		meta:   proto.CloneOf(actor.GetMetadata()),
		caller: proto.CloneOf(caller),
	}
	callCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	resp, err := c.client.OnCreateActor(callCtx, &hook.OnCreateActorRequest{
		Actor:           proto.CloneOf(actor),
		CallerPrincipal: proto.CloneOf(caller),
	})
	if err != nil {
		return outcome, apierror.Unavailable("actor hook %q OnCreateActor failed", c.name).WithCause(err)
	}
	switch resp.GetDecision() {
	case hook.Decision_DECISION_ALLOW:
		return outcome, nil
	case hook.Decision_DECISION_PERMISSION_DENIED, hook.Decision_DECISION_INVALID_ARGUMENT, hook.Decision_DECISION_RESOURCE_EXHAUSTED:
		return nil, mapDecision(resp.GetDecision(), resp.GetStatusMessage())
	default:
		return outcome, mapDecision(resp.GetDecision(), resp.GetStatusMessage())
	}
}

// OnUpdateActor invokes the configured hook before committing UpdateActor.
func (c *Client) OnUpdateActor(ctx context.Context, oldActor, newActor *ateapi.Actor, caller *hook.CallerPrincipal) error {
	if c == nil {
		return nil
	}
	callCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	resp, err := c.client.OnUpdateActor(callCtx, &hook.OnUpdateActorRequest{
		OldActor:        proto.CloneOf(oldActor),
		Actor:           proto.CloneOf(newActor),
		CallerPrincipal: proto.CloneOf(caller),
	})
	if err != nil {
		return apierror.Unavailable("actor hook %q OnUpdateActor failed", c.name).WithCause(err)
	}
	return mapDecision(resp.GetDecision(), resp.GetStatusMessage())
}

// OnDeleteActor notifies the configured hook best-effort during DeleteActor.
func (c *Client) OnDeleteActor(ctx context.Context, atespace, name, uid string, caller *hook.CallerPrincipal) {
	if c == nil {
		return
	}
	callCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	c.sendDelete(callCtx, atespace, name, uid, caller, "OnDeleteActor")
}

func (c *Client) sendDelete(ctx context.Context, atespace, name, uid string, caller *hook.CallerPrincipal, what string) {
	_, err := c.client.OnDeleteActor(ctx, &hook.OnDeleteActorRequest{
		Atespace:        atespace,
		Name:            name,
		Uid:             uid,
		CallerPrincipal: proto.CloneOf(caller),
	})
	if err != nil {
		slog.WarnContext(ctx, what+" hook failed; skipping", "hook", c.name, "atespace", atespace, "name", name, "uid", uid, "err", err)
	}
}

// CallerPrincipalFromContext converts the apiauthn PrincipalInfo in ctx to a
// CallerPrincipal proto, returning nil when no principal is present.
func CallerPrincipalFromContext(ctx context.Context) *hook.CallerPrincipal {
	p, ok := principal.FromContext(ctx)
	if !ok || p.ID == "" {
		return nil
	}
	switch p.Kind {
	case principal.KindMTLS:
		return &hook.CallerPrincipal{Principal: &hook.CallerPrincipal_Mtls{Mtls: &hook.MTLSPrincipal{SpiffeId: p.ID}}}
	case principal.KindJWT:
		return &hook.CallerPrincipal{Principal: &hook.CallerPrincipal_Jwt{Jwt: &hook.JWTPrincipal{Subject: p.ID, Issuer: p.Issuer}}}
	default:
		return nil
	}
}

func mapDecision(decision hook.Decision, statusMessage string) error {
	msg := statusMessage
	if msg == "" {
		msg = "rejected by actor hook"
	}
	switch decision {
	case hook.Decision_DECISION_ALLOW:
		return nil
	case hook.Decision_DECISION_PERMISSION_DENIED:
		return apierror.PermissionDenied("actor hook denied request: %s", msg)
	case hook.Decision_DECISION_INVALID_ARGUMENT:
		return apierror.InvalidArgument("actor hook rejected request: %s", msg)
	case hook.Decision_DECISION_RESOURCE_EXHAUSTED:
		return apierror.ResourceExhausted("actor hook rejected request: %s", msg)
	case hook.Decision_DECISION_UNSPECIFIED:
		return apierror.Unavailable("actor hook returned unspecified decision")
	default:
		return apierror.Unavailable("actor hook returned unknown decision (%d)", decision)
	}
}
