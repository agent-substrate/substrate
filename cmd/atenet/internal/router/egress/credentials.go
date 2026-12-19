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

package egress

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"time"

	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	envoy_type "github.com/envoyproxy/go-control-plane/envoy/type/v3"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/api/credprovider/v1"
	"go.ate.dev/substrate/cmd/atenet/internal/router/egress/tokenexchange"
	"go.ate.dev/substrate/cmd/atenet/internal/router/extproc"
	"go.ate.dev/substrate/internal/egresspolicy"
	"go.ate.dev/substrate/internal/resources"
)

// injectionTimeout caps resolving a request's client certificate and
// credentials together, under the ext_proc message_timeout so a slow provider
// is a retryable 503 instead of an Envoy 504
const injectionTimeout = 4 * time.Second

// mapCredentialProviderError converts a FetchSecret failure into a
// client-facing ext_proc denial, mirroring mapEgressIdentityError: a credential
// the provider does not hold or will not release (NotFound, PermissionDenied)
// denies as 403 — retrying cannot succeed — while a transient provider failure
// (Unavailable, DeadlineExceeded) fails closed as a retryable 503. Anything
// unexpected denies rather than inviting retries of a request that cannot be
// completed as the policy promised.
func mapCredentialProviderError(err error) error {
	switch status.Code(err) {
	case codes.NotFound, codes.PermissionDenied:
		return extproc.WrapReqError(envoy_type.StatusCode_Forbidden, err, deniedBody)
	case codes.Unavailable, codes.DeadlineExceeded:
		return extproc.WrapReqError(envoy_type.StatusCode_ServiceUnavailable, err, deniedBody)
	default:
		return extproc.WrapReqError(envoy_type.StatusCode_Forbidden, err, deniedBody)
	}
}

// mapMintError converts an actor JWT or certificate mint failure into a
// client-facing ext_proc denial. NotFound is a deleted actor. Aborted is an
// actor deleted and recreated since the tunnel's worker certificate was
// minted: the tunnel belongs to the deleted one. Anything unexpected is a
// gateway or policy misconfiguration that retrying cannot fix.
func mapMintError(err error) error {
	switch status.Code(err) {
	case codes.NotFound, codes.Aborted:
		return extproc.WrapReqError(envoy_type.StatusCode_Forbidden, err, deniedBody)
	case codes.Unavailable, codes.DeadlineExceeded:
		return extproc.WrapReqError(envoy_type.StatusCode_ServiceUnavailable, err, deniedBody)
	default:
		return extproc.WrapReqError(envoy_type.StatusCode_InternalServerError, err, deniedBody)
	}
}

// mapTokenExchangeError converts a token exchange failure into a client-facing
// ext_proc denial. A failed subject JWT mint maps as mapMintError does.
// Otherwise an endpoint refusing the actor denies as 403, a transient failure
// as a retryable 503, and anything else as 500.
func mapTokenExchangeError(err error) error {
	if errors.Is(err, tokenexchange.ErrMint) {
		return mapMintError(err)
	}
	switch status.Code(err) {
	case codes.PermissionDenied:
		return extproc.WrapReqError(envoy_type.StatusCode_Forbidden, err, deniedBody)
	case codes.Unavailable, codes.DeadlineExceeded:
		return extproc.WrapReqError(envoy_type.StatusCode_ServiceUnavailable, err, deniedBody)
	default:
		return extproc.WrapReqError(envoy_type.StatusCode_InternalServerError, err, deniedBody)
	}
}

// applyEffects resolves a matched rule's credential injections and returns the
// header mutations to add to the request, or an error that denies it. Only a
// header the request carries is replaced (headers is keyed by lowercased
// name); a request without it goes out unchanged, and its credential is not
// fetched.
//
// Any failure to produce a credential the request needs denies it, including
// having no provider configured for a credential_uri entry. Actor JWTs and
// token exchanges need no provider. Actor JWTs are bound to clientCert when
// the rule selects one.
func (h *Handler) applyEffects(ctx context.Context, ref resources.ActorRef, actorUID string, dest egresspolicy.Destination, headers map[string]string, effects *ateapi.HttpRuleEffects, clientCert *clientCert) ([]*corev3.HeaderValueOption, error) {
	var injections []*ateapi.CredentialHeader
	for _, inj := range effects.GetReplaceHeaders() {
		if _, ok := headers[strings.ToLower(inj.GetHeader())]; ok {
			injections = append(injections, inj)
		}
	}
	if len(injections) == 0 {
		return nil, nil
	}

	setHeaders := make([]*corev3.HeaderValueOption, 0, len(injections))
	for _, inj := range injections {
		if err := validateInjectHeader(inj.GetHeader()); err != nil {
			slog.ErrorContext(ctx, "egress denied: policy names an unusable injection header",
				slog.Any("actor", ref), slog.String("host", dest.Hostname), slog.String("header", inj.GetHeader()), slog.Any("err", err))
			return nil, extproc.WrapReqError(envoy_type.StatusCode_InternalServerError, err, deniedBody)
		}

		var secret []byte
		var err error
		switch {
		case inj.GetActorJwt() != nil:
			var certSHA256 []byte
			if clientCert != nil {
				certSHA256 = clientCert.leafSHA256
			}
			secret, err = h.actorJWT(ctx, ref, actorUID, dest, inj.GetActorJwt(), certSHA256)
			if err != nil {
				return nil, fmt.Errorf("minting an actor JWT for header %s: %w", inj.GetHeader(), err)
			}
		case inj.GetTokenExchange() != nil:
			secret, err = h.exchangedToken(ctx, ref, actorUID, dest, inj.GetTokenExchange())
			if err != nil {
				return nil, fmt.Errorf("exchanging a token for header %s: %w", inj.GetHeader(), err)
			}
		case inj.GetCredentialUri() != "":
			secret, err = h.providerCredential(ctx, ref, dest, inj.GetCredentialUri())
			if err != nil {
				return nil, fmt.Errorf("fetching credential %s for header %s: %w", inj.GetCredentialUri(), inj.GetHeader(), err)
			}
		default:
			// A source this gateway doesn't know, such as one added to the
			// API after it was built. Never fall through to the provider with
			// an empty URI.
			slog.ErrorContext(ctx, "egress denied: policy names no supported credential source",
				slog.Any("actor", ref), slog.String("host", dest.Hostname), slog.String("header", inj.GetHeader()))
			return nil, extproc.NewReqError(envoy_type.StatusCode_InternalServerError, deniedBody)
		}

		// Overwrite any header the actor set itself, so a client cannot pre-seed a
		// value that survives injection.
		setHeaders = append(setHeaders, &corev3.HeaderValueOption{
			Header:       &corev3.HeaderValue{Key: inj.GetHeader(), RawValue: append([]byte(inj.GetPrefix()), secret...)},
			AppendAction: corev3.HeaderValueOption_OVERWRITE_IF_EXISTS_OR_ADD,
		})
	}
	return setHeaders, nil
}

// actorJWT mints the JWT src asks for, bound to actorUID and to the client
// certificate certSHA256 digests when it is set. Every error it returns is
// already a client-facing denial.
func (h *Handler) actorJWT(ctx context.Context, ref resources.ActorRef, actorUID string, dest egresspolicy.Destination, src *ateapi.ActorJwtSource, certSHA256 []byte) ([]byte, error) {
	if actorUID == "" {
		slog.ErrorContext(ctx, "egress denied: the tunnel carries no actor UID to mint an actor JWT for",
			slog.Any("actor", ref), slog.String("host", dest.Hostname))
		return nil, extproc.NewReqError(envoy_type.StatusCode_InternalServerError, deniedBody)
	}
	jwt, err := h.actorJWTs.Token(ctx, ref, actorUID, src, certSHA256)
	if err != nil {
		slog.ErrorContext(ctx, "egress denied: actor JWT mint failed",
			slog.Any("actor", ref), slog.String("host", dest.Hostname), slog.Any("audiences", src.GetAudiences()), slog.Any("err", err))
		return nil, mapMintError(err)
	}
	return []byte(jwt), nil
}

// exchangedToken exchanges an actor JWT bound to actorUID for the token src
// asks for. Every error it returns is already a client-facing denial.
func (h *Handler) exchangedToken(ctx context.Context, ref resources.ActorRef, actorUID string, dest egresspolicy.Destination, src *ateapi.TokenExchangeSource) ([]byte, error) {
	if _, ok := egresspolicy.TokenURLDestination(src.GetTokenUrl()); !ok {
		slog.ErrorContext(ctx, "egress denied: token exchange URL is invalid",
			slog.Any("actor", ref), slog.String("host", dialHost(dest)), slog.String("tokenURL", src.GetTokenUrl()))
		return nil, extproc.NewReqError(envoy_type.StatusCode_InternalServerError, deniedBody)
	}
	if actorUID == "" {
		slog.ErrorContext(ctx, "egress denied: the tunnel carries no actor UID to exchange a token for",
			slog.Any("actor", ref), slog.String("host", dialHost(dest)))
		return nil, extproc.NewReqError(envoy_type.StatusCode_InternalServerError, deniedBody)
	}
	token, err := h.tokens.Token(ctx, ref, actorUID, src)
	if err != nil {
		if errors.Is(ctx.Err(), context.Canceled) && status.Code(err) == codes.Canceled && !errors.Is(err, tokenexchange.ErrMint) {
			slog.DebugContext(ctx, "token exchange abandoned by the caller",
				slog.Any("actor", ref), slog.String("host", dialHost(dest)), slog.String("tokenURL", src.GetTokenUrl()))
			return nil, extproc.WrapReqError(envoy_type.StatusCode_RequestTimeout, err, "egress request canceled")
		}
		slog.ErrorContext(ctx, "egress denied: token exchange failed",
			slog.Any("actor", ref), slog.String("host", dialHost(dest)), slog.String("tokenURL", src.GetTokenUrl()),
			slog.Any("audiences", src.GetAudiences()), slog.Any("err", err))
		return nil, mapTokenExchangeError(err)
	}
	return []byte(token), nil
}

// clientCertificate resolves the client certificate src selects, or nil when
// src is nil. actorUID is the UID the tunnel's worker certificate carries.
// Every error it returns is already a client-facing denial.
func (h *Handler) clientCertificate(ctx context.Context, ref resources.ActorRef, actorUID string, dest egresspolicy.Destination, src *ateapi.ClientCertificateSource) (*clientCert, error) {
	if src == nil {
		return nil, nil
	}
	if h.clientCerts == nil {
		slog.ErrorContext(ctx, "egress denied: policy selects an upstream client certificate but no client certificate source is configured",
			slog.Any("actor", ref), slog.String("host", dest.Hostname))
		return nil, extproc.NewReqError(envoy_type.StatusCode_InternalServerError, deniedBody)
	}

	switch {
	case src.GetActorCertificate() != nil:
		// The gateway generates P-384 keys only.
		if keyType := src.GetActorCertificate().GetKeyType(); keyType != ateapi.ActorCertificateKeyType_ACTOR_CERTIFICATE_KEY_TYPE_ECDSA_P384 {
			slog.ErrorContext(ctx, "egress denied: policy selects a client certificate key type this gateway does not generate",
				slog.Any("actor", ref), slog.String("host", dest.Hostname), slog.String("keyType", keyType.String()))
			return nil, extproc.NewReqError(envoy_type.StatusCode_InternalServerError, deniedBody)
		}
		// Without a UID ateapi would mint for whichever actor has the name now.
		if actorUID == "" {
			slog.ErrorContext(ctx, "egress denied: the tunnel carries no actor UID to mint a client certificate for",
				slog.Any("actor", ref), slog.String("host", dest.Hostname))
			return nil, extproc.NewReqError(envoy_type.StatusCode_InternalServerError, deniedBody)
		}
		cert, err := h.clientCerts.forActor(ctx, actorID{ref: ref, uid: actorUID})
		if err != nil {
			slog.ErrorContext(ctx, "egress denied: actor client certificate mint failed",
				slog.Any("actor", ref), slog.String("host", dest.Hostname), slog.Any("err", err))
			return nil, mapMintError(err)
		}
		return cert, nil
	case src.GetCredentialProviderBundle() != nil:
		uri := src.GetCredentialProviderBundle().GetCredentialUri()
		bundle, err := h.fetchCredential(ctx, ref, dest, uri)
		if err != nil {
			return nil, err
		}
		cert, err := h.clientCerts.fromBundle(bundle)
		if err != nil {
			slog.ErrorContext(ctx, "egress denied: unusable client certificate",
				slog.Any("actor", ref), slog.String("host", dest.Hostname), slog.String("uri", uri), slog.Any("err", err))
			return nil, extproc.WrapReqError(envoy_type.StatusCode_ServiceUnavailable, err, deniedBody)
		}
		return cert, nil
	default:
		slog.ErrorContext(ctx, "egress denied: policy selects a client certificate source this gateway does not know",
			slog.Any("actor", ref), slog.String("host", dest.Hostname))
		return nil, extproc.NewReqError(envoy_type.StatusCode_InternalServerError, deniedBody)
	}
}

// providerCredential fetches the secret uri names from the credential
// provider, for use in a header. Every error it returns is already a
// client-facing denial.
func (h *Handler) providerCredential(ctx context.Context, ref resources.ActorRef, dest egresspolicy.Destination, uri string) ([]byte, error) {
	raw, err := h.fetchCredential(ctx, ref, dest, uri)
	if err != nil {
		return nil, err
	}
	secret, err := sanitizeSecret(raw)
	if err != nil {
		slog.ErrorContext(ctx, "egress denied: unusable credential",
			slog.Any("actor", ref), slog.String("host", dest.Hostname), slog.String("uri", uri), slog.Any("err", err))
		return nil, extproc.WrapReqError(envoy_type.StatusCode_ServiceUnavailable, err, deniedBody)
	}
	return secret, nil
}

// fetchCredential fetches the secret uri names from the credential provider.
// Every error it returns is already a client-facing denial.
func (h *Handler) fetchCredential(ctx context.Context, ref resources.ActorRef, dest egresspolicy.Destination, uri string) ([]byte, error) {
	if len(h.providers) == 0 {
		slog.ErrorContext(ctx, "egress denied: policy names a credential URI but no credential provider is configured",
			slog.Any("actor", ref), slog.String("host", dest.Hostname))
		return nil, extproc.NewReqError(envoy_type.StatusCode_InternalServerError, deniedBody)
	}

	// When h.providers has exactly one entry and its key is "", that provider
	// serves every URI. Otherwise look up the provider named by the URI's host,
	// and fail closed if none matches.
	var provider credprovider.CredentialProviderClient
	if p, ok := h.providers[""]; ok && len(h.providers) == 1 {
		provider = p
	} else {
		name, err := providerNameFromURI(uri)
		if err != nil {
			slog.ErrorContext(ctx, "egress denied: policy names an unparseable credential URI",
				slog.Any("actor", ref), slog.String("host", dest.Hostname), slog.String("uri", uri), slog.Any("err", err))
			return nil, extproc.WrapReqError(envoy_type.StatusCode_InternalServerError, err, deniedBody)
		}
		if provider = h.providers[name]; provider == nil {
			slog.ErrorContext(ctx, "egress denied: credential URI names a provider this gateway does not serve",
				slog.Any("actor", ref), slog.String("host", dest.Hostname), slog.String("uri", uri),
				slog.String("provider", name), slog.Any("serves", slices.Sorted(maps.Keys(h.providers))))
			return nil, extproc.NewReqError(envoy_type.StatusCode_InternalServerError, deniedBody)
		}
	}

	// Atunnel connected to us with a worker-for-actor SPIFFE ID; translate it
	// to a pure actor SPIFFE ID for plugins to make decisions on.
	resp, err := provider.FetchSecret(ctx, &credprovider.FetchSecretRequest{
		Uri:           uri,
		ActorSpiffeId: resources.ActorSPIFFEID(ref).String(),
	})
	if err != nil {
		// Fail closed: a credential the policy required but we could not fetch
		// must not let the request out without it.
		slog.ErrorContext(ctx, "egress denied: credential fetch failed",
			slog.Any("actor", ref), slog.String("host", dest.Hostname), slog.String("uri", uri), slog.Any("err", err))
		return nil, mapCredentialProviderError(err)
	}
	return resp.GetOpaqueBytes(), nil
}
