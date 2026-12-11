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

// Package egresscredinject e2e-tests egress credential injection: a matching
// EgressPolicy https rule with a replace_headers effect makes the egress
// gateway's MITM leg resolve the credential through the
// k8s-credential-provider and replace the actor's placeholder header with it
// before re-originating upstream. The same rule also injects an actor JWT
// minted by ateapi, and another origin's rules inject a token the gateway
// gets by RFC 8693 token exchange. See TestActorEgressCredentialInjection for
// the proof structure and how to run this locally.
package egresscredinject

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/actoridjwt"
	"go.ate.dev/substrate/internal/e2e"
	"go.ate.dev/substrate/internal/resources"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const probeTemplate = "probe"

var probeNamespace string

// echoServer is the origin the injection fetches reach, over HTTPS and
// cleartext HTTP alike: testserver's /echoheaders returns the headers it
// received. Its certificate comes from the cluster's service-DNS signer, which
// the egress gateway trusts once hack/setup-e2e-egress-tls-kind.sh has run.
var echoServer = e2e.ServiceDNSTLS(e2e.ServerPod{
	Name:       "echo",
	ImportPath: "go.ate.dev/substrate/internal/e2e/fixtures/testserver",
	Args:       []string{"http"},
})

// stsServer is a fake RFC 8693 token endpoint, testserver's POST /token, whose
// /echoheaders also shows what the gateway injected. Its https and http rules
// exchange actor JWTs at its /token.
var stsServer = e2e.ServiceDNSTLS(e2e.ServerPod{
	Name:       "sts",
	ImportPath: "go.ate.dev/substrate/internal/e2e/fixtures/testserver",
	Args:       []string{"http"},
})

// The sts rules replace exchangedTokenHeader with a token exchanged using a
// subject JWT bound to tokenExchangeSubjectAudience and the RFC 8693 exchange
// fields below.
const (
	exchangedTokenHeader         = "X-Exchanged-Token"
	tokenExchangeSubjectAudience = "e2e-sts-jwt.ate.dev"
	tokenExchangeAudience        = "e2e-api.ate.dev"
	tokenExchangeResource        = "https://e2e-api.ate.dev/v1"
	tokenExchangeScope           = "read"
	tokenExchangeTenant          = "e2e-tenant"
)

// The hosts of the fail-closed cases.
const (
	unfetchableHost      = "unfetchable.egresscredinject.invalid"
	unservedHost         = "unserved.egresscredinject.invalid"
	unauthorizedHost     = "unauthorized.egresscredinject.invalid"
	tokenDeniedHost      = "token-denied.egresscredinject.invalid"
	tokenBadRequestHost  = "token-badreq.egresscredinject.invalid"
	tokenUnavailableHost = "token-unavailable.egresscredinject.invalid"
)

// placeholder is the value the actor sends in each injected header.
// replace_headers replaces a header only when the request carries it, so every
// fetch that should trigger injection sends it.
const placeholder = "Bearer actor-placeholder"

// The echo rules also replace actorJWTHeader with an actor JWT for
// actorJWTAudience.
const (
	actorJWTHeader   = "X-Actor-Token"
	actorJWTAudience = "https://egresscredinject.invalid"
	actorJWTLifetime = 600
)

const (
	basicHeaderPrefix  = "Basic "
	bearerHeaderPrefix = "Bearer "
	pathOnlyHeader     = "X-Path-Token"
	echoPathPrefix     = "/echoheaders/scoped/"
	basicCredentialURI = "ate-secret://k8s.io/default/" + e2e.CredentialSecretsNamespace + "/api-token/basic"
	basicAuthValue     = "Z2l0OmUyZS1iYXNpYw=="
)

var withPathHeaderPlaceholders = []string{
	"header=" + url.QueryEscape("Authorization:"+placeholder),
	"header=" + url.QueryEscape(pathOnlyHeader+":"+placeholder),
}

var withPlaceholder = []string{
	"header=" + url.QueryEscape("Authorization:"+placeholder),
	"header=" + url.QueryEscape(actorJWTHeader+":"+placeholder),
}

// TestActorEgressCredentialInjection proves the injected credential reaches
// the upstream, and that every way injection can go wrong lands on the
// documented side of fail-open vs fail-closed (see egress.Handler.applyEffects):
//
//   - replaced: a fetch of the echo origin carrying the placeholder echoes the
//     injected Authorization credential and an actor JWT. Authorization is
//     Basic by default and Bearer under the configured path prefix.
//   - no header: the same fetch without the placeholders echoes neither
//     header — the gateway replaces only a header the request carries, and
//     does not add one.
//   - cleartext: the same fetch over plain HTTP, allowed by an http rule
//     with the same effect, echoes the injected credential too.
//   - fail closed: a credential the policy requires but the provider will
//     not or cannot produce denies the request — 403 for an unfetchable
//     secret and for a namespace outside the atespace's authorization
//     (default-deny), 403 or 500 for a URI naming a provider this gateway
//     does not serve — over HTTPS and plain HTTP alike.
//   - token exchange: a fetch of the sts origin echoes the access token its
//     /token issued for this actor's JWT, over HTTPS and plain HTTP. ateapi
//     rejects a policy with a reserved additional_parameters key.
//
// The echo and sts origins run in the cluster, so the gateway has to trust
// the service-DNS signer their certificates come from, for HTTPS and for
// token exchange. hack/setup-e2e-egress-tls-kind.sh adds both after the
// install. The install must be made with the bundled provider, which deploys
// the k8s-credential-provider and points the egress gateway at it. Locally:
//
//	go run ./cmd/ate-setup --kind deploy atenet --credential-provider='{"name":"k8s.io"}'
//	hack/setup-e2e-egress-tls-kind.sh
//	hack/run-e2e-kind.sh ./internal/e2e/suites/egresscredinject -v -args --no-color
func TestActorEgressCredentialInjection(t *testing.T) {
	if _, err := e2e.CheckEnv("KO_DOCKER_REPO"); err != nil {
		t.Fatalf("CheckEnv failed: %v", err)
	}
	ctx := t.Context()
	clients := e2e.GetClients()

	echo := e2e.DeployServerPod(t, ctx, echoServer)
	// The name the service-DNS signer certifies.
	echoHost := echo.SvcName()
	stsHost := e2e.DeployServerPod(t, ctx, stsServer).SvcName()

	e2e.ConfigureCredentialProvider(t)

	probeNamespace, _ = e2e.DeployProbe(t, "egresscredinject", e2e.WithTrustBundle())

	const id = "probe-credinject"
	createAndResumeActor(t, ctx, clients, id, echoHost, stsHost)
	waitForActorState(t, ctx, clients, id, ateapi.ActorState_ACTOR_STATE_RUNNING)
	actor, err := clients.SubstrateAPI.GetActor(ctx, &ateapi.GetActorRequest{
		Actor: &ateapi.ObjectRef{Atespace: probeNamespace, Name: id},
	})
	if err != nil {
		t.Fatalf("GetActor %q: %v", id, err)
	}

	rc, err := e2e.NewRouterClient(t, ctx)
	if err != nil {
		t.Fatalf("NewRouterClient: %v", err)
	}
	defer rc.Close()

	// HTTPS is injected on the gateway's MITM leg and plain HTTP on its
	// cleartext leg, each by a rule with the same effect. dial is where the
	// echo origin serves the scheme.
	legs := []struct {
		scheme string
		dial   string
	}{
		{"https", echo.TLSAddress()},
		{"http", echo.Address()},
	}
	for _, leg := range legs {
		t.Run(leg.scheme, func(t *testing.T) {
			origin := leg.scheme + "://" + echoHost + "/echoheaders"

			// The upstream must receive the policy's credential instead of the
			// actor's placeholder.
			wantDefaultAuthorization := basicHeaderPrefix + basicAuthValue
			replaced := assertEchoedHeaders(t, "injection fetch", fetchEcho(t, ctx, rc, id, origin, withPlaceholder))
			if got := replaced["Authorization"]; got != wantDefaultAuthorization {
				t.Errorf("upstream received Authorization %q, want %q", got, wantDefaultAuthorization)
			}
			checkActorJWT(t, replaced[actorJWTHeader], actor.GetMetadata())

			wantPathAuthorization := bearerHeaderPrefix + e2e.CredentialInjectionToken
			for _, testCase := range []struct {
				path, authorization, pathHeader string
			}{
				{echoPathPrefix + "resource", wantPathAuthorization, wantPathAuthorization},
				{strings.TrimSuffix(echoPathPrefix, "/"), wantDefaultAuthorization, placeholder},
				{strings.TrimSuffix(echoPathPrefix, "/") + "-other/resource", wantDefaultAuthorization, placeholder},
			} {
				echoed := assertEchoedHeaders(t, testCase.path, fetchEcho(t, ctx, rc, id,
					leg.scheme+"://"+echoHost+testCase.path, withPathHeaderPlaceholders))
				if got := echoed["Authorization"]; got != testCase.authorization {
					t.Errorf("%s received Authorization %q, want %q", testCase.path, got, testCase.authorization)
				}
				if got := echoed[pathOnlyHeader]; got != testCase.pathHeader {
					t.Errorf("%s received %s %q, want %q", testCase.path, pathOnlyHeader, got, testCase.pathHeader)
				}
			}

			// No header is added when the actor did not send one.
			unasked := assertEchoedHeaders(t, "fetch without the headers", fetchEcho(t, ctx, rc, id,
				leg.scheme+"://"+echoHost+echoPathPrefix+"resource", nil))
			for _, h := range []string{"Authorization", actorJWTHeader, pathOnlyHeader} {
				if got, ok := unasked[h]; ok {
					t.Errorf("upstream received %s %q on a request that did not carry it, want none", h, got)
				}
			}
		})
	}

	withExchangePlaceholder := []string{"header=" + url.QueryEscape(exchangedTokenHeader+":"+placeholder)}
	var firstExchangedToken string
	for _, scheme := range []string{"https", "http"} {
		t.Run("token exchange/"+scheme, func(t *testing.T) {
			origin := scheme + "://" + stsHost + "/echoheaders"
			echoed := assertEchoedHeaders(t, "token exchange fetch", fetchEcho(t, ctx, rc, id, origin, withExchangePlaceholder))
			wantPrefix := wantExchangedTokenPrefix(actor.GetMetadata())
			got := echoed[exchangedTokenHeader]
			if !strings.HasPrefix(got, wantPrefix) {
				t.Errorf("upstream received %s %q, want prefix %q", exchangedTokenHeader, got, wantPrefix)
			}
			if firstExchangedToken == "" {
				firstExchangedToken = got
			}
			cached := assertEchoedHeaders(t, "cached token exchange fetch", fetchEcho(t, ctx, rc, id, origin, withExchangePlaceholder))
			if cachedGot := cached[exchangedTokenHeader]; cachedGot != got {
				t.Errorf("second %s fetch received %q, want cached %q", scheme, cachedGot, got)
			}
			unasked := assertEchoedHeaders(t, "token exchange fetch without placeholder", fetchEcho(t, ctx, rc, id, origin, nil))
			if got, ok := unasked[exchangedTokenHeader]; ok {
				t.Errorf("upstream received %s %q on a request that did not carry it, want none", exchangedTokenHeader, got)
			}
		})
	}

	t.Run("token exchange/decoupled and cross-actor isolation", func(t *testing.T) {
		const otherID = "probe-credinject-2"
		echoHosts := []string{echoHost, echoHost + ".cluster.local"}
		otherHTTPS, otherHTTP := e2e.EgressAllowHTTPS(echoHosts...), e2e.EgressAllowHTTP(echoHosts...)
		otherEffect := &ateapi.HttpRuleEffects{ReplaceHeaders: []*ateapi.CredentialHeader{tokenExchangeInjection("https://" + stsHost + "/token")}}
		otherHTTPS.Https.Effects = otherEffect
		otherHTTP.Http.Effects = otherEffect
		// No rule allows stsHost: token_url does not require a matching https rule.
		createAndResumeActorWithRules(t, ctx, clients, otherID, []*ateapi.EgressRule{otherHTTPS, otherHTTP})
		waitForActorState(t, ctx, clients, otherID, ateapi.ActorState_ACTOR_STATE_RUNNING)
		otherActor, err := clients.SubstrateAPI.GetActor(ctx, &ateapi.GetActorRequest{
			Actor: &ateapi.ObjectRef{Atespace: probeNamespace, Name: otherID},
		})
		if err != nil {
			t.Fatalf("GetActor %q: %v", otherID, err)
		}
		echoed := assertEchoedHeaders(t, "decoupled token exchange fetch",
			fetchEcho(t, ctx, rc, otherID, "https://"+echoHost+"/echoheaders", withExchangePlaceholder))
		got := echoed[exchangedTokenHeader]
		wantPrefix := wantExchangedTokenPrefix(otherActor.GetMetadata())
		if !strings.HasPrefix(got, wantPrefix) {
			t.Errorf("upstream received %s %q, want prefix %q", exchangedTokenHeader, got, wantPrefix)
		}
		if firstExchangedToken != "" && got == firstExchangedToken {
			t.Errorf("second actor received first actor's cached token %q", got)
		}
	})

	t.Run("token exchange with a reserved additional parameter", func(t *testing.T) {
		inj := tokenExchangeInjection("https://" + stsHost + "/token")
		inj.TokenExchange.AdditionalParameters = []*ateapi.FormEntry{{Key: "subject_token", Value: "forged"}}
		rule := e2e.EgressAllowHTTPS(stsHost)
		rule.Https.Effects = &ateapi.HttpRuleEffects{ReplaceHeaders: []*ateapi.CredentialHeader{inj}}
		ref := &ateapi.ObjectRef{Atespace: probeNamespace, Name: id + "-rejected"}
		_, err := clients.SubstrateAPI.CreateActorEgressPolicy(ctx, &ateapi.CreateActorEgressPolicyRequest{
			Actor: ref,
			EgressPolicy: &ateapi.EgressPolicy{
				Metadata: &ateapi.ResourceMetadata{Atespace: probeNamespace, Name: resources.SingletonName},
				Rules:    []*ateapi.EgressRule{rule},
			},
		})
		if status.Code(err) != codes.InvalidArgument || !strings.Contains(err.Error(), "additional_parameters") {
			t.Errorf("CreateActorEgressPolicy with reserved additional_parameters key: %v, want InvalidArgument mentioning additional_parameters", err)
		}
	})

	// Fail closed: each of these rules names a credential that cannot be
	// injected, and the denial must be the mapped status, not a request that
	// went out without the credential. No retries: the gateway answers these
	// itself.
	tests := []struct {
		name         string
		host         string
		params       []string
		wantStatuses []string
		forbidInBody string
	}{{
		name:         "unfetchable secret",
		host:         unfetchableHost,
		params:       withPlaceholder,
		wantStatuses: []string{"403"},
	}, {
		// Agentgateway denies an unserved provider as 403; Envoy uses 500.
		name:         "unserved provider",
		host:         unservedHost,
		params:       withPlaceholder,
		wantStatuses: []string{"403", "500"},
	}, {
		name:         "unauthorized namespace",
		host:         unauthorizedHost,
		params:       withPlaceholder,
		wantStatuses: []string{"403"},
	}, {
		name:         "token exchange invalid_grant",
		host:         tokenDeniedHost,
		params:       withExchangePlaceholder,
		wantStatuses: []string{"403"},
		forbidInBody: "actor denied",
	}, {
		name:         "token exchange invalid_request",
		host:         tokenBadRequestHost,
		params:       withExchangePlaceholder,
		wantStatuses: []string{"500"},
		forbidInBody: "bad exchange",
	}, {
		name:         "token exchange unavailable",
		host:         tokenUnavailableHost,
		params:       withExchangePlaceholder,
		wantStatuses: []string{"503"},
		forbidInBody: "sts overloaded",
	}}
	for _, tt := range tests {
		for _, leg := range legs {
			t.Run(tt.name+"/"+leg.scheme, func(t *testing.T) {
				origin := leg.scheme + "://" + tt.host + "/"
				withDial := slices.Concat(tt.params, []string{"dial=" + url.QueryEscape(leg.dial)})
				got := probeFetch(t, ctx, rc, id, origin, withDial)
				if got.Error != "" {
					t.Fatalf("fetch of %s failed at the transport (%s), want an HTTP denial %v from the gateway", origin, got.Error, tt.wantStatuses)
				}
				if !slices.Contains(tt.wantStatuses, got.Status) {
					t.Errorf("fetch of %s returned status %s, want one of %v", origin, got.Status, tt.wantStatuses)
				}
				if tt.forbidInBody != "" && (strings.Contains(got.Body, tt.forbidInBody) || strings.Contains(got.Body, stsHost)) {
					t.Errorf("fetch of %s body %q leaked STS detail", origin, got.Body)
				}
			})
		}
	}
}

const echoRetryWindow = 2 * time.Minute

// fetchEcho is probeFetch for echo fetches that should return 200. It retries
// transient failures for up to echoRetryWindow:
//
//   - certificate errors, until the gateway's signing pool propagates;
//   - 503, while the gateway reconnects to a redeployed provider.
func fetchEcho(t *testing.T, ctx context.Context, rc *e2e.RouterClient, id, origin string, extraParams []string) fetchResponse {
	t.Helper()
	deadline := time.Now().Add(echoRetryWindow)
	for {
		resp := probeFetch(t, ctx, rc, id, origin, extraParams)
		if !transientEchoFailure(resp) || time.Now().After(deadline) {
			return resp
		}
		t.Logf("fetch of %s: transient failure (status %q, error %q), retrying", origin, resp.Status, resp.Error)
		time.Sleep(5 * time.Second)
	}
}

// transientEchoFailure reports whether fetchEcho should retry resp.
func transientEchoFailure(resp fetchResponse) bool {
	if resp.Error != "" {
		return strings.Contains(resp.Error, "certificate") || strings.Contains(resp.Error, "x509")
	}
	return resp.Status == "503"
}

// echoedHeaders is the echo origin's response shape: the request headers it
// received, echoed back by testserver's /echoheaders.
type echoedHeaders struct {
	Headers map[string]string `json:"headers"`
}

// decodeEchoedHeaders parses the echo origin's body into the headers the
// upstream received.
func decodeEchoedHeaders(t *testing.T, step, body string) map[string]string {
	t.Helper()
	var echoed echoedHeaders
	if err := json.Unmarshal([]byte(body), &echoed); err != nil {
		t.Fatalf("%s: decoding the echo origin's body: %v (body %q)", step, err, body)
	}
	return echoed.Headers
}

// assertEchoedHeaders fails on any transport- or HTTP-level failure of an echo
// fetch and returns the headers the upstream received.
func assertEchoedHeaders(t *testing.T, step string, resp fetchResponse) map[string]string {
	t.Helper()
	if resp.Error != "" {
		t.Fatalf("%s: TLS through the MITM egress gateway failed: %s", step, resp.Error)
	}
	if resp.Status != "200" {
		t.Fatalf("%s: status %s, want 200 (an injection or token-exchange failure denies with 403/500/503; is the provider deployed, the gateway installed with --credential-provider='{\"name\":\"k8s.io\"}', and hack/setup-e2e-egress-tls-kind.sh run so the gateway trusts the echo and sts certificates?) body %q", step, resp.Status, resp.Body)
	}
	return decodeEchoedHeaders(t, step, resp.Body)
}

// checkActorJWT checks the claims of an injected actor JWT against the actor
// and the echo rules' actor_jwt source. It does not verify the signature.
func checkActorJWT(t *testing.T, jwt string, actor *ateapi.ResourceMetadata) {
	t.Helper()
	parts := strings.Split(jwt, ".")
	if len(parts) != 3 {
		t.Errorf("upstream received %s %q, want an actor JWT", actorJWTHeader, jwt)
		return
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		t.Errorf("decoding the actor JWT payload: %v", err)
		return
	}
	var claims actoridjwt.WireClaims
	if err := json.Unmarshal(payload, &claims); err != nil {
		t.Errorf("decoding the actor JWT claims: %v (payload %s)", err, payload)
		return
	}
	var aud []string
	if err := json.Unmarshal(claims.Audiences, &aud); err != nil {
		t.Errorf("decoding the actor JWT aud claim: %v (payload %s)", err, payload)
	}

	if want := "actor/" + actor.GetAtespace() + "/" + actor.GetName(); claims.Subject != want {
		t.Errorf("actor JWT sub is %q, want %q", claims.Subject, want)
	}
	if !slices.Equal(aud, []string{actorJWTAudience}) {
		t.Errorf("actor JWT aud is %q, want [%q]", aud, actorJWTAudience)
	}
	if got := claims.Expiration - claims.IssuedAt; got != actorJWTLifetime {
		t.Errorf("actor JWT lives %vs (exp - iat), want %ds", got, actorJWTLifetime)
	}
	want := actoridjwt.WireSubstrateClaims{Atespace: actor.GetAtespace(), ActorName: actor.GetName(), ActorUID: actor.GetUid()}
	if kind, got, ok := claims.Substrate(); !ok || kind != actoridjwt.KindActor || *got != want {
		t.Errorf("actor JWT payload is %s, want only an actor.ate.dev claim of %+v", payload, want)
	}
}

type fetchResponse struct {
	Status string `json:"status"`
	Error  string `json:"error"`
	Body   string `json:"body"`
}

// probeFetch asks the probe to fetch origin with the projected trust bundle,
// passing any extra pre-encoded query parameters through. Router-level
// failures are retried for up to 30s (a resume can return before the route
// reaches the router's xDS snapshot); probe-level TLS failures are results,
// returned for the caller to assert on.
func probeFetch(t *testing.T, ctx context.Context, rc *e2e.RouterClient, id, origin string, extraParams []string) fetchResponse {
	t.Helper()
	path := "/fetch?roots=bundle&url=" + url.QueryEscape(origin)
	for _, p := range extraParams {
		path += "&" + p
	}
	ref := resources.ActorRef{Atespace: probeNamespace, Name: id}

	deadline := time.Now().Add(30 * time.Second)
	for attempt := 1; ; attempt++ {
		resp, err := rc.Get(ctx, ref, path)
		if err != nil {
			t.Fatalf("GET %s for %q: %v", path, id, err)
		}
		body, readErr := io.ReadAll(resp.Body)
		resp.Body.Close()
		if readErr != nil {
			t.Fatalf("reading %s response for %q: %v", path, id, readErr)
		}
		if resp.StatusCode == http.StatusOK {
			var out fetchResponse
			if err := json.Unmarshal(body, &out); err != nil {
				t.Fatalf("decoding %s response for %q: %v (body %q)", path, id, err, body)
			}
			return out
		}
		if time.Now().After(deadline) {
			t.Fatalf("GET %s for %q: status %d after %d attempts, body %q", path, id, resp.StatusCode, attempt, body)
		}
		t.Logf("GET %s for %q: attempt %d: status %d, body %q; retrying", path, id, attempt, resp.StatusCode, body)
		time.Sleep(2 * time.Second)
	}
}

// createAndResumeActor first deletes any actor left by an earlier run, since
// actor records outlive the fixture namespace. echoHost is the echo origin's
// name, whose rules inject a credential the provider resolves, and stsHost is
// the sts origin's, whose rules inject an exchanged token.
func createAndResumeActor(t *testing.T, ctx context.Context, clients *e2e.Clients, id, echoHost, stsHost string) {
	t.Helper()
	// Exercise each credential outcome on both HTTP and HTTPS: the echo
	// origin's credential resolves, and each fail-closed host's cannot.
	echoHTTPSRule := e2e.EgressInjectHeader("Authorization", basicHeaderPrefix, basicCredentialURI, echoHost, echoHost+".cluster.local")
	echoHTTPSRule.Https.Effects.ReplaceHeaders = append(echoHTTPSRule.Https.Effects.ReplaceHeaders, actorJWTInjection())
	echoHTTPRule := e2e.EgressInjectHeaderHTTP("Authorization", basicHeaderPrefix, basicCredentialURI, echoHost, echoHost+".cluster.local")
	echoHTTPRule.Http.Effects.ReplaceHeaders = append(echoHTTPRule.Http.Effects.ReplaceHeaders, actorJWTInjection())
	pathHeaderReplacements := []*ateapi.HttpPathHeaderReplacements{{
		PathPrefix: echoPathPrefix,
		ReplaceHeaders: []*ateapi.CredentialHeader{
			{Header: "Authorization", Prefix: bearerHeaderPrefix, CredentialUri: e2e.CredentialInjectionURI},
			{Header: pathOnlyHeader, Prefix: bearerHeaderPrefix, CredentialUri: e2e.CredentialInjectionURI},
		},
	}}
	echoHTTPSRule.Https.Effects.PathHeaderReplacements = pathHeaderReplacements
	echoHTTPRule.Http.Effects.PathHeaderReplacements = pathHeaderReplacements
	// Both the https and http rules exchange at sts's /token.
	// The .cluster.local name is what the actor's resolver asks for through the
	// cluster DNS search path, and actor DNS answers only names a rule allows.
	stsHosts := []string{stsHost, stsHost + ".cluster.local"}
	stsHTTPSRule, stsHTTPRule := e2e.EgressAllowHTTPS(stsHosts...), e2e.EgressAllowHTTP(stsHosts...)
	stsEffect := &ateapi.HttpRuleEffects{ReplaceHeaders: []*ateapi.CredentialHeader{tokenExchangeInjection("https://" + stsHost + "/token")}}
	stsHTTPSRule.Https.Effects = stsEffect
	stsHTTPRule.Http.Effects = stsEffect
	rules := []*ateapi.EgressRule{echoHTTPSRule, echoHTTPRule, stsHTTPSRule, stsHTTPRule}
	for _, credential := range []struct {
		host string
		uri  string
	}{
		{unfetchableHost, "ate-secret://k8s.io/default/" + e2e.CredentialSecretsNamespace + "/no-such-secret/token"},
		{unservedHost, "ate-secret://other.io/default/" + e2e.CredentialSecretsNamespace + "/api-token/token"},
		{unauthorizedHost, "ate-secret://k8s.io/default/kube-system/api-token/token"},
	} {
		rules = append(rules,
			e2e.EgressInjectHeader("Authorization", bearerHeaderPrefix, credential.uri, credential.host),
			e2e.EgressInjectHeaderHTTP("Authorization", bearerHeaderPrefix, credential.uri, credential.host),
		)
	}
	for _, failure := range []struct {
		host string
		path string
	}{
		{tokenDeniedHost, "/token/invalid-grant"},
		{tokenBadRequestHost, "/token/invalid-request"},
		{tokenUnavailableHost, "/token/unavailable"},
	} {
		effect := &ateapi.HttpRuleEffects{ReplaceHeaders: []*ateapi.CredentialHeader{tokenExchangeInjection("https://" + stsHost + failure.path)}}
		httpsRule, httpRule := e2e.EgressAllowHTTPS(failure.host), e2e.EgressAllowHTTP(failure.host)
		httpsRule.Https.Effects = effect
		httpRule.Http.Effects = effect
		rules = append(rules, httpsRule, httpRule)
	}
	createAndResumeActorWithRules(t, ctx, clients, id, rules)
}

func createAndResumeActorWithRules(t *testing.T, ctx context.Context, clients *e2e.Clients, id string, rules []*ateapi.EgressRule) {
	t.Helper()
	ref := &ateapi.ObjectRef{Atespace: probeNamespace, Name: id}
	// NotFound is the normal case on a fresh run. Other errors don't stop the
	// test, but they are logged in case CreateActor then fails.
	if _, err := clients.SubstrateAPI.SuspendActor(ctx, &ateapi.SuspendActorRequest{Actor: ref}); err != nil && status.Code(err) != codes.NotFound {
		t.Logf("removing leftover actor %q: SuspendActor: %v", id, err)
	}
	if _, err := clients.SubstrateAPI.DeleteActor(ctx, &ateapi.DeleteActorRequest{Actor: ref}); err != nil && status.Code(err) != codes.NotFound {
		t.Logf("removing leftover actor %q: DeleteActor: %v", id, err)
	}
	if _, err := clients.SubstrateAPI.CreateActor(ctx, &ateapi.CreateActorRequest{Actor: &ateapi.Actor{
		Metadata:      &ateapi.ResourceMetadata{Atespace: probeNamespace, Name: id},
		ActorTemplate: &ateapi.ObjectRef{Atespace: probeNamespace, Name: probeTemplate},
	}}); err != nil {
		t.Fatalf("CreateActor %q: %v", id, err)
	}
	t.Cleanup(func() {
		cleanupContext, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Minute)
		defer cancel()
		if _, err := clients.SubstrateAPI.SuspendActor(cleanupContext, &ateapi.SuspendActorRequest{Actor: ref}); err != nil {
			t.Logf("cleanup: SuspendActor %q: %v", id, err)
		}
		if _, err := clients.SubstrateAPI.DeleteActor(cleanupContext, &ateapi.DeleteActorRequest{Actor: ref}); err != nil {
			t.Logf("cleanup: DeleteActor %q failed, actor leaked (remove with: kubectl ate delete actor %s -a %s): %v", id, id, probeNamespace, err)
		}
	})
	e2e.EnsureEgressPolicy(t, ctx, clients, ref, rules...)

	if _, err := clients.SubstrateAPI.ResumeActor(ctx, &ateapi.ResumeActorRequest{Actor: ref}); err != nil {
		t.Fatalf("ResumeActor %q: %v", id, err)
	}
}

func wantExchangedTokenPrefix(actor *ateapi.ResourceMetadata) string {
	return fmt.Sprintf("Bearer exchanged.%s.%s.actor/%s/%s.ttl=%d.%s.uid=%s.%s.urn:ietf:params:oauth:token-type:access_token.%s.seq=",
		tokenExchangeSubjectAudience, tokenExchangeAudience,
		actor.GetAtespace(), actor.GetName(),
		actorJWTLifetime, tokenExchangeScope, actor.GetUid(),
		tokenExchangeResource, tokenExchangeTenant)
}

func actorJWTInjection() *ateapi.CredentialHeader {
	return &ateapi.CredentialHeader{
		Header: actorJWTHeader,
		ActorJwt: &ateapi.ActorJwtSource{
			Audiences:         []string{actorJWTAudience},
			ExpirationSeconds: actorJWTLifetime,
		},
	}
}

func tokenExchangeInjection(tokenURL string) *ateapi.CredentialHeader {
	return &ateapi.CredentialHeader{
		Header: exchangedTokenHeader,
		Prefix: bearerHeaderPrefix,
		TokenExchange: &ateapi.TokenExchangeSource{
			TokenUrl: tokenURL,
			SubjectActorJwt: &ateapi.ActorJwtSource{
				Audiences:         []string{tokenExchangeSubjectAudience},
				ExpirationSeconds: actorJWTLifetime,
			},
			Resources:            []string{tokenExchangeResource},
			Audiences:            []string{tokenExchangeAudience},
			Scopes:               []string{tokenExchangeScope},
			RequestedTokenType:   "urn:ietf:params:oauth:token-type:access_token",
			AdditionalParameters: []*ateapi.FormEntry{{Key: "tenant", Value: tokenExchangeTenant}},
		},
	}
}

func waitForActorState(t *testing.T, ctx context.Context, clients *e2e.Clients, actorName string, want ateapi.ActorState) {
	t.Helper()
	deadline := time.Now().Add(60 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := clients.SubstrateAPI.GetActor(ctx, &ateapi.GetActorRequest{
			Actor: &ateapi.ObjectRef{Atespace: probeNamespace, Name: actorName},
		})
		if err == nil && resp.GetStatus().GetState() == want {
			return
		}
		time.Sleep(1 * time.Second)
	}
	t.Fatalf("timed out waiting for actor %q to reach state %v", actorName, want)
}
