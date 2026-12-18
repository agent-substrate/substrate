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
	"maps"
	"testing"
	"time"

	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	envoy_type "github.com/envoyproxy/go-control-plane/envoy/type/v3"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/structpb"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/atenet/internal/router/extproc"
	"go.ate.dev/substrate/internal/egresspolicy"
)

// testActorSPIFFEID is the identity filter state the CONNECT chain shares.
const testActorSPIFFEID = "spiffe://substrate-actor.local/worker-for-actor/default/my-actor"

// testDialed is the IP:port the test actor's kernel dialed for a callout on
// leg: the default port of the protocol that leg carries.
func testDialed(leg string) string {
	if leg == extproc.EgressTLSMITMFilterChainName {
		return "93.184.216.34:443"
	}
	return "93.184.216.34:80"
}

func sampleEffects() *ateapi.HttpRuleEffects {
	return &ateapi.HttpRuleEffects{ReplaceHeaders: []*ateapi.CredentialHeader{{
		Header: "authorization", Prefix: "Bearer ", CredentialUri: "ate-secret://k8s/default/token",
	}}}
}

// credentialInjectionPolicySample is an https rule for pattern that replaces
// the authorization header, which only the MITM leg can honor.
func credentialInjectionPolicySample(pattern string) *ateapi.EgressPolicy {
	return &ateapi.EgressPolicy{Rules: []*ateapi.EgressRule{{
		Https: &ateapi.HttpsRule{Hostnames: []string{pattern}, Effects: sampleEffects()},
	}}}
}

// cleartextInjectionPolicy is the same replacement on an http rule.
func cleartextInjectionPolicy(pattern string) *ateapi.EgressPolicy {
	return &ateapi.EgressPolicy{Rules: []*ateapi.EgressRule{{
		Http: &ateapi.HttpRule{Hostnames: []string{pattern}, Effects: sampleEffects()},
	}}}
}

// policyHandler builds a Handler for an actor whose policy is policy (nil
// means none) with the cache disabled, so each callout sees the mock as is.
func policyHandler(policy *ateapi.EgressPolicy) *Handler {
	return New(&egressMockClient{actor: runningActor(), policy: policy}, nil, 0, nil, nil, nil, nil)
}

// testSNI is the server name the test actor's TLS connection presented, on
// the MITM leg.
const testSNI = "api.example.com"

// innerMetadata builds an inner chain's callout: pseudo-headers plus the
// attributes that chain requests, as after a CONNECT to testDialed(leg), and
// with testSNI on the MITM leg. attrs overrides the defaults; an empty value
// deletes one.
func innerMetadata(leg, method, authority string, attrs map[string]string) *extproc.RequestMetadata {
	fields := map[string]string{
		extproc.FilterChainNameAttribute:             leg,
		extproc.ActorIdentityFilterStateAttribute:    testActorSPIFFEID,
		extproc.ActorUIDFilterStateAttribute:         testEgressActorUID,
		extproc.ConnectAuthorityFilterStateAttribute: testDialed(leg),
	}
	if leg == extproc.EgressTLSMITMFilterChainName {
		fields[extproc.RequestedServerNameAttribute] = testSNI
	}
	for k, v := range attrs {
		if v == "" {
			delete(fields, k)
			continue
		}
		fields[k] = v
	}
	values := map[string]*structpb.Value{}
	for k, v := range fields {
		values[k] = structpb.NewStringValue(v)
	}
	return extproc.NewRequestMetadata([]*corev3.HeaderValue{
		{Key: ":method", RawValue: []byte(method)},
		{Key: ":authority", RawValue: []byte(authority)},
		{Key: ":path", RawValue: []byte("/v1/things?secret=1")},
	}, map[string]*structpb.Struct{"envoy.filters.http.ext_proc": {Fields: values}})
}

// dialed overrides the CONNECT authority the outer chain shares.
func dialed(hostport string) map[string]string {
	return map[string]string{extproc.ConnectAuthorityFilterStateAttribute: hostport}
}

func requestMetadata(authority string) *extproc.RequestMetadata {
	return innerMetadata(extproc.EgressCleartextFilterChainName, "GET", authority, nil)
}

func wantAllowed(t *testing.T, res extproc.Result, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("HandleRequestHeaders() error = %v, want an allow", err)
	}
	if res.Response == nil {
		t.Fatal("HandleRequestHeaders() allowed without a response")
	}
}

func TestHandleRequestHeadersRefusesUnknownFilterChain(t *testing.T) {
	h := policyHandler(allowAllPolicy())
	_, err := h.HandleRequestHeaders(context.Background(), innerMetadata("some_other_chain", "GET", "example.com", nil))
	wantStatus(t, err, envoy_type.StatusCode_NotFound)
}

func TestHandleRequestHeadersAllowsMissingActorUIDWithoutUIDEffect(t *testing.T) {
	h := policyHandler(allowAllPolicy())
	for _, leg := range []string{extproc.EgressCleartextFilterChainName, extproc.EgressTLSMITMFilterChainName} {
		t.Run(leg, func(t *testing.T) {
			md := innerMetadata(leg, "GET", "example.com", map[string]string{extproc.ActorUIDFilterStateAttribute: ""})
			res, err := h.HandleRequestHeaders(context.Background(), md)
			wantAllowed(t, res, err)
		})
	}
}

// combined is one policy with the rules of policies, in order.
func combined(policies ...*ateapi.EgressPolicy) *ateapi.EgressPolicy {
	out := &ateapi.EgressPolicy{}
	for _, p := range policies {
		out.Rules = append(out.Rules, p.Rules...)
	}
	return out
}

// dialOf reads where an allowed request was sent, or "" when the answer said
// nothing.
func dialOf(res extproc.Result) string {
	return res.DynamicMetadata.GetFields()[extproc.EgressMetadataNamespace].GetStructValue().GetFields()[extproc.EgressDialKey].GetStringValue()
}

// hostOf reads the name an allowed request is dialed by, or "" when the
// answer said nothing.
func hostOf(res extproc.Result) string {
	return res.DynamicMetadata.GetFields()[extproc.EgressMetadataNamespace].GetStructValue().GetFields()[extproc.EgressDialHostKey].GetStringValue()
}

// wantDial checks an allowed request's answer: the dial the routes match on,
// with the route cache cleared so Envoy matches again.
func wantDial(t *testing.T, res extproc.Result, err error, want string) {
	t.Helper()
	wantAllowed(t, res, err)
	if !res.Response.GetResponse().GetClearRouteCache() {
		t.Error("allowed without clearing the route cache; Envoy would keep the route it picked before ext_proc ran")
	}
	if res.Response.GetResponse().GetHeaderMutation() == nil {
		t.Error("allowed without a header mutation; ext_proc ignores clear_route_cache without one")
	}
	if got := dialOf(res); got != want {
		t.Errorf("dial = %q, want %q", got, want)
	}
	if want == extproc.EgressDialName && hostOf(res) == "" {
		t.Error("dial=name without a host; Envoy would dial the Host, port included")
	}
}

func TestRequestLegReturnsPolicyMetadataOnlyOnMITM(t *testing.T) {
	policy := combined(
		httpPolicy("api.example.com"),
		httpsPolicy("*.example.org", "api.example.com"),
		credentialInjectionPolicySample("auth.example.com"),
		passthroughPolicy(ports(443), "foo.bar.com"),
	)
	h := policyHandler(policy)

	res, err := h.HandleRequestHeaders(context.Background(), innerMetadata(extproc.EgressTLSMITMFilterChainName, "GET", "api.example.com", nil))
	wantDial(t, res, err, extproc.EgressDialName)
	want := []egresspolicy.Rule{
		{Pattern: "api.example.com", Protocol: egresspolicy.ProtocolHTTP, Ports: []uint16{80}},
		{Pattern: "api.example.com", Protocol: egresspolicy.ProtocolHTTPS, Ports: []uint16{443}},
		{Pattern: "auth.example.com", Protocol: egresspolicy.ProtocolHTTPS, Ports: []uint16{443}, HasEffects: true},
		{Pattern: "foo.bar.com", Protocol: egresspolicy.ProtocolTLSPassthrough, Ports: []uint16{443}},
		{Pattern: "*.example.org", Protocol: egresspolicy.ProtocolHTTPS, Ports: []uint16{443}},
	}
	if got := policyRulesOf(t, res); !equalPolicyRules(got, want) {
		t.Errorf("policy rules = %+v, want %+v", got, want)
	}

	// Plain HTTP chain does not consume policy metadata, so it must be omitted.
	cleartextRes, err := h.HandleRequestHeaders(context.Background(), innerMetadata(extproc.EgressCleartextFilterChainName, "GET", "api.example.com", nil))
	wantDial(t, cleartextRes, err, extproc.EgressDialName)
	if _, ok := cleartextRes.DynamicMetadata.GetFields()[extproc.EgressPolicyMetadataNamespace]; ok {
		t.Errorf("cleartext response unexpectedly included %q metadata", extproc.EgressPolicyMetadataNamespace)
	}
}

// An allowed request is dialed by the name it was decided on, without the
// Host's port: Envoy dials that name on the port the actor dialed.
func TestRequestLegAnswersTheNameToDial(t *testing.T) {
	tests := []struct {
		name      string
		leg       string
		authority string
		attrs     map[string]string
		want      string
	}{
		{name: "hostname", leg: extproc.EgressCleartextFilterChainName, authority: "api.example.com", want: "api.example.com"},
		{name: "hostname as matched", leg: extproc.EgressCleartextFilterChainName, authority: "API.Example.com.", want: "api.example.com"},
		{name: "port in the host", leg: extproc.EgressCleartextFilterChainName, authority: "api.example.com:8080", want: "api.example.com"},
		{name: "port in the host on the MITM leg", leg: extproc.EgressTLSMITMFilterChainName, authority: "api.example.com:8443", want: "api.example.com"},
		{name: "ip literal with a port", leg: extproc.EgressCleartextFilterChainName, authority: "203.0.113.9:8080", want: "203.0.113.9"},
		{name: "ipv4-mapped literal", leg: extproc.EgressCleartextFilterChainName, authority: "[::ffff:203.0.113.9]", want: "203.0.113.9"},
		// Envoy would read an unbracketed IPv6 literal's last group as a port.
		{name: "ipv6 literal with a port", leg: extproc.EgressCleartextFilterChainName, authority: "[2001:db8::7]:8080", want: "[2001:db8::7]"},
		{name: "named CONNECT authority", leg: extproc.EgressCleartextFilterChainName, authority: "api.example.com", attrs: dialed("other.example:80"), want: "api.example.com"},
	}
	h := policyHandler(combined(httpPolicy("*"), httpsPolicy("*")))
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			res, err := h.HandleRequestHeaders(context.Background(), innerMetadata(tc.leg, "GET", tc.authority, tc.attrs))
			wantDial(t, res, err, extproc.EgressDialName)
			if got := hostOf(res); got != tc.want {
				t.Errorf("host = %q, want %q", got, tc.want)
			}
		})
	}
}

// The cleartext leg decides on the Host the request named and the port the
// actor dialed (80 unless a case says otherwise), by the http rules alone. An
// allowed request is dialed by name.
func TestRequestLegDecidesHostAndDialedPort(t *testing.T) {
	tests := []struct {
		name        string
		policy      *ateapi.EgressPolicy
		authority   string
		attrs       map[string]string
		noAuthority bool                  // a dataplane that does not share the CONNECT authority
		want        envoy_type.StatusCode // 0 means allowed
	}{
		{name: "exact hostname", policy: httpPolicy("api.example.com"), authority: "api.example.com"},
		{name: "hostname case folded", policy: httpPolicy("api.example.com"), authority: "API.Example.com"},
		{name: "hostname with trailing dot", policy: httpPolicy("api.example.com"), authority: "api.example.com."},
		{name: "wildcard hostname", policy: httpPolicy("*.example.com"), authority: "api.example.com"},
		{name: "star hostname", policy: httpPolicy("*"), authority: "anything.example"},
		{name: "star matches an ip literal", policy: httpPolicy("*"), authority: "93.184.216.34"},
		{name: "star matches an ip literal with a port", policy: httpPolicyOnPorts(ports(8080), "*"), authority: "203.0.113.9:8080", attrs: dialed("203.0.113.9:8080")},
		{name: "star matches an ipv6 literal", policy: httpPolicy("*"), authority: "[2001:db8::7]"},
		{name: "allow-all policy", policy: allowAllPolicy(), authority: "anything.example"},
		// The port in the Host is neither matched nor dialed; the dialed port is.
		{name: "host port is ignored, dialed port matches", policy: httpPolicy("api.example.com"), authority: "api.example.com:8443"},
		{name: "host port is ignored, dialed port does not match", policy: httpPolicy("api.example.com"), authority: "api.example.com:80", attrs: dialed("93.184.216.34:8080"), want: envoy_type.StatusCode_Forbidden},
		{name: "dialed port in the http rule", policy: httpPolicyOnPorts(ports(8080), "api.example.com"), authority: "api.example.com", attrs: dialed("93.184.216.34:8080")},
		{name: "dialed port outside the http rule", policy: httpPolicy("api.example.com"), authority: "api.example.com", attrs: dialed("93.184.216.34:8080"), want: envoy_type.StatusCode_Forbidden},
		{name: "any port in the http rule", policy: httpPolicyOnPorts(allPorts(), "api.example.com"), authority: "api.example.com", attrs: dialed("93.184.216.34:8080")},
		{name: "no CONNECT authority leaves ports unenforced", policy: httpPolicyOnPorts(ports(8080), "api.example.com"), authority: "api.example.com", noAuthority: true},
		{name: "unparseable CONNECT authority", policy: httpPolicy("api.example.com"), authority: "api.example.com", attrs: dialed("not an address:80"), want: envoy_type.StatusCode_Forbidden},
		// A named CONNECT authority counts only for its port, as an address does.
		{name: "named CONNECT authority", policy: httpPolicy("api.example.com"), authority: "api.example.com", attrs: dialed("other.example:80")},
		{name: "named CONNECT authority on a port outside the http rule", policy: httpPolicy("api.example.com"), authority: "api.example.com", attrs: dialed("api.example.com:8080"), want: envoy_type.StatusCode_Forbidden},
		{name: "named CONNECT authority does not decide", policy: httpPolicy("api.example.com"), authority: "evil.example", attrs: dialed("api.example.com:80"), want: envoy_type.StatusCode_Forbidden},
		{name: "CONNECT authority without a port", policy: httpPolicy("api.example.com"), authority: "api.example.com", attrs: dialed("93.184.216.34"), want: envoy_type.StatusCode_Forbidden},
		{name: "other hostname", policy: httpPolicy("api.example.com"), authority: "evil.example", want: envoy_type.StatusCode_Forbidden},
		{name: "wildcard does not match the apex", policy: httpPolicy("*.example.com"), authority: "example.com", want: envoy_type.StatusCode_Forbidden},
		{name: "wildcard does not match two labels", policy: httpPolicy("*.example.com"), authority: "a.b.example.com", want: envoy_type.StatusCode_Forbidden},
		{name: "ip literal host with a named http rule", policy: httpPolicy("api.example.com"), authority: "93.184.216.34", want: envoy_type.StatusCode_Forbidden},
		{name: "https rule does not decide the cleartext leg", policy: httpsPolicy("api.example.com"), authority: "api.example.com", want: envoy_type.StatusCode_Forbidden},
		// A passthrough rule decides nothing until the gateway decides at the
		// ClientHello; cleartext is never under it in any case.
		{name: "passthrough rule does not decide the cleartext leg", policy: passthroughPolicy(allPorts(), "*"), authority: "api.example.com", want: envoy_type.StatusCode_Forbidden},
		{name: "unparseable host", policy: allowAllPolicy(), authority: "exa mple.com", want: envoy_type.StatusCode_Forbidden},
		{name: "empty host", policy: allowAllPolicy(), authority: "", want: envoy_type.StatusCode_Forbidden},
		{name: "cleartext injection rule without the header passes through", policy: cleartextInjectionPolicy("api.example.com"), authority: "api.example.com"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			attrs := map[string]string{}
			maps.Copy(attrs, tc.attrs)
			if tc.noAuthority {
				attrs[extproc.ConnectAuthorityFilterStateAttribute] = ""
			}
			h := policyHandler(tc.policy)
			res, err := h.HandleRequestHeaders(context.Background(), innerMetadata(extproc.EgressCleartextFilterChainName, "GET", tc.authority, attrs))
			if tc.want == 0 {
				wantDial(t, res, err, extproc.EgressDialName)
				return
			}
			wantStatus(t, err, tc.want)
		})
	}
}

// The MITM leg decides in two steps: the connection's SNI and dialed port
// must fall under an https rule, then the request's authority is decided by
// the https rules on its own.
func TestMITMLegDecidesSNIThenAuthority(t *testing.T) {
	two := combined(httpsPolicy("api.example.com"), httpsPolicy("cdn.example.com"))
	tests := []struct {
		name      string
		policy    *ateapi.EgressPolicy
		sni       string
		authority string
		want      envoy_type.StatusCode // 0 means allowed
	}{
		{name: "sni and authority under the rule", policy: httpsPolicy("api.example.com"), sni: "api.example.com", authority: "api.example.com"},
		{name: "authority under another https rule", policy: two, sni: "api.example.com", authority: "cdn.example.com"},
		{name: "star sni", policy: httpsPolicy("*"), sni: "anything.example", authority: "anything.example"},
		{name: "sni under no rule", policy: httpsPolicy("api.example.com"), sni: "evil.example", authority: "api.example.com", want: envoy_type.StatusCode_Forbidden},
		{name: "authority under no rule", policy: httpsPolicy("api.example.com"), sni: "api.example.com", authority: "evil.example", want: envoy_type.StatusCode_Forbidden},
		{name: "no sni", policy: httpsPolicy("*"), sni: "", authority: "api.example.com", want: envoy_type.StatusCode_Forbidden},
		{name: "sni under an http rule only", policy: combined(httpPolicy("api.example.com"), httpsPolicy("cdn.example.com")), sni: "api.example.com", authority: "cdn.example.com", want: envoy_type.StatusCode_Forbidden},
		{name: "passthrough rule does not decide", policy: passthroughPolicy(ports(443), "*"), sni: "api.example.com", authority: "api.example.com", want: envoy_type.StatusCode_Forbidden},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h := policyHandler(tc.policy)
			md := innerMetadata(extproc.EgressTLSMITMFilterChainName, "GET", tc.authority, map[string]string{extproc.RequestedServerNameAttribute: tc.sni})
			res, err := h.HandleRequestHeaders(context.Background(), md)
			if tc.want == 0 {
				wantDial(t, res, err, extproc.EgressDialName)
				return
			}
			wantStatus(t, err, tc.want)
		})
	}
}

func TestRequestLegServesBothDecryptedChains(t *testing.T) {
	h := policyHandler(combined(httpPolicy("api.example.com"), httpsPolicy("api.example.com")))
	for _, leg := range []string{extproc.EgressCleartextFilterChainName, extproc.EgressTLSMITMFilterChainName} {
		res, err := h.HandleRequestHeaders(context.Background(), innerMetadata(leg, "POST", "api.example.com", nil))
		wantDial(t, res, err, extproc.EgressDialName)
		_, err = h.HandleRequestHeaders(context.Background(), innerMetadata(leg, "POST", "other.example", nil))
		wantStatus(t, err, envoy_type.StatusCode_Forbidden)
	}
}

// The leg says what the actor sent: the cleartext chain is decided by the
// http rules and the MITM chain by the https rules, never the other way.
func TestRequestLegPicksRulesByLeg(t *testing.T) {
	for _, tc := range []struct {
		policy *ateapi.EgressPolicy
		leg    string
		want   envoy_type.StatusCode // 0 means allowed
	}{
		{policy: httpPolicy("api.example.com"), leg: extproc.EgressCleartextFilterChainName},
		{policy: httpPolicy("api.example.com"), leg: extproc.EgressTLSMITMFilterChainName, want: envoy_type.StatusCode_Forbidden},
		{policy: httpsPolicy("api.example.com"), leg: extproc.EgressTLSMITMFilterChainName},
		{policy: httpsPolicy("api.example.com"), leg: extproc.EgressCleartextFilterChainName, want: envoy_type.StatusCode_Forbidden},
	} {
		h := policyHandler(tc.policy)
		res, err := h.HandleRequestHeaders(context.Background(), innerMetadata(tc.leg, "GET", "api.example.com", nil))
		if tc.want == 0 {
			wantDial(t, res, err, extproc.EgressDialName)
			continue
		}
		wantStatus(t, err, tc.want)
	}
}

// A WebSocket handshake is decided by the leg's rules like any other request.
// Every other upgrade is refused, whatever the policy allows.
func TestRequestLegDecidesUpgrades(t *testing.T) {
	const (
		cleartext = extproc.EgressCleartextFilterChainName
		mitm      = extproc.EgressTLSMITMFilterChainName
	)
	all := allowAllPolicy()
	websocket := map[string]string{"connection": "Upgrade", "upgrade": "websocket"}
	for _, tc := range []struct {
		name     string
		leg      string
		policy   *ateapi.EgressPolicy
		method   string
		headers  map[string]string
		wantBody string // "" means allowed; otherwise the body of the 403
	}{
		{name: "ordinary GET", leg: mitm, policy: all, method: "GET"},
		{name: "websocket over cleartext", leg: cleartext, policy: all, method: "GET", headers: websocket},
		{name: "websocket over TLS", leg: mitm, policy: all, method: "GET", headers: websocket},
		{name: "websocket in mixed case", leg: mitm, policy: all, method: "GET", headers: map[string]string{"connection": "keep-alive, UpGrAdE", "upgrade": "WebSocket"}},
		{name: "websocket to a host under no rule", leg: cleartext, policy: httpPolicy("other.example"), method: "GET", headers: websocket, wantBody: deniedBody},
		{name: "websocket over TLS under an http rule", leg: mitm, policy: httpPolicy("api.example.com"), method: "GET", headers: websocket, wantBody: deniedBody},
		{name: "other protocol", leg: mitm, policy: all, method: "GET", headers: map[string]string{"connection": "Upgrade", "upgrade": "foo"}, wantBody: upgradeDeniedBody},
		{name: "not a GET", leg: mitm, policy: all, method: "POST", headers: websocket, wantBody: upgradeDeniedBody},
		{name: "websocket in a list", leg: mitm, policy: all, method: "GET", headers: map[string]string{"connection": "Upgrade", "upgrade": "websocket, foo"}, wantBody: upgradeDeniedBody},
		// Envoy joins a repeated header with a comma.
		{name: "repeated upgrade header", leg: mitm, policy: all, method: "GET", headers: map[string]string{"connection": "Upgrade", "upgrade": "websocket,websocket"}, wantBody: upgradeDeniedBody},
		// Unicode case folding reads U+017F as s; Envoy compares in ASCII.
		{name: "non-ASCII spelling", leg: mitm, policy: all, method: "GET", headers: map[string]string{"connection": "Upgrade", "upgrade": "webſocket"}, wantBody: upgradeDeniedBody},
		{name: "connection without the upgrade token", leg: mitm, policy: all, method: "GET", headers: map[string]string{"connection": "keep-alive", "upgrade": "websocket"}, wantBody: upgradeDeniedBody},
		{name: "empty upgrade", leg: mitm, policy: all, method: "GET", headers: map[string]string{"connection": "Upgrade", "upgrade": ""}, wantBody: upgradeDeniedBody},
	} {
		t.Run(tc.name, func(t *testing.T) {
			md := innerMetadata(tc.leg, tc.method, "api.example.com", nil)
			maps.Copy(md.Headers, tc.headers)
			res, err := policyHandler(tc.policy).HandleRequestHeaders(context.Background(), md)
			if tc.wantBody == "" {
				wantDial(t, res, err, extproc.EgressDialName)
				return
			}
			wantStatus(t, err, envoy_type.StatusCode_Forbidden)
			if err.Error() != tc.wantBody {
				t.Errorf("denial body = %q, want %q", err, tc.wantBody)
			}
		})
	}
}

func TestRequestLegDeniesConnect(t *testing.T) {
	for name, policy := range map[string]*ateapi.EgressPolicy{
		"allow-all policy": allowAllPolicy(),
		"no policy":        nil,
	} {
		for _, leg := range []string{extproc.EgressCleartextFilterChainName, extproc.EgressTLSMITMFilterChainName} {
			for _, method := range []string{"CONNECT", "connect"} {
				t.Run(name+"/"+leg+"/"+method, func(t *testing.T) {
					h := policyHandler(policy)
					md := innerMetadata(leg, method, "api.example.com:443", nil)
					_, err := h.HandleRequestHeaders(context.Background(), md)
					wantStatus(t, err, envoy_type.StatusCode_Forbidden)
					if err.Error() != connectDeniedBody {
						t.Errorf("denial body = %q, want %q", err, connectDeniedBody)
					}
				})
			}
		}
	}
}

// Without the identity the outer chain shares, a request cannot be attributed
// to any actor and is refused.
func TestRequestLegRequiresIdentity(t *testing.T) {
	h := policyHandler(allowAllPolicy())
	for name, identity := range map[string]string{
		"absent":               "",
		"not a spiffe id":      "api.example.com",
		"another trust domain": "spiffe://cluster.local/ns/default/sa/thing",
		"truncated":            "spiffe://substrate-actor.local/atespace/default",
	} {
		t.Run(name, func(t *testing.T) {
			md := innerMetadata(extproc.EgressCleartextFilterChainName, "GET", "api.example.com",
				map[string]string{extproc.ActorIdentityFilterStateAttribute: identity})
			_, err := h.HandleRequestHeaders(context.Background(), md)
			wantStatus(t, err, envoy_type.StatusCode_Forbidden)
		})
	}
}

func TestRequestLegPolicyLookup(t *testing.T) {
	tests := []struct {
		name   string
		client *egressMockClient
		want   envoy_type.StatusCode
	}{
		{name: "no policy", client: &egressMockClient{}, want: envoy_type.StatusCode_Forbidden},
		{name: "policy with no rules", client: &egressMockClient{policy: &ateapi.EgressPolicy{}}, want: envoy_type.StatusCode_Forbidden},
		{name: "control plane unavailable", client: &egressMockClient{policyErr: status.Error(codes.Unavailable, "down")}, want: envoy_type.StatusCode_ServiceUnavailable},
		{name: "control plane refuses", client: &egressMockClient{policyErr: status.Error(codes.PermissionDenied, "no")}, want: envoy_type.StatusCode_ServiceUnavailable},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h := New(tc.client, nil, 0, nil, nil, nil, nil)
			_, err := h.HandleRequestHeaders(context.Background(), requestMetadata("api.example.com"))
			wantStatus(t, err, tc.want)
		})
	}
}

// The CONNECT leg refuses to open a tunnel for an actor with nothing that
// could be allowed through it, and warms the cache for the requests inside.
func TestConnectLegRequiresAPolicy(t *testing.T) {
	ca := newTestCA(t, "actor-identity-ca")
	leaf := ca.issueActorCert(t, "spiffe://substrate-actor.local/worker-for-actor/default/my-actor", actorCertOptions{})

	tests := []struct {
		name   string
		client *egressMockClient
		want   envoy_type.StatusCode // 0 means allowed
	}{
		{name: "policy present", client: &egressMockClient{actor: runningActor(), policy: allowAllPolicy()}},
		{name: "http-only policy still opens the tunnel", client: &egressMockClient{actor: runningActor(), policy: httpPolicy("api.example.com")}},
		{name: "no policy", client: &egressMockClient{actor: runningActor()}, want: envoy_type.StatusCode_Forbidden},
		{name: "policy with no rules", client: &egressMockClient{actor: runningActor(), policy: &ateapi.EgressPolicy{Rules: []*ateapi.EgressRule{}}}, want: envoy_type.StatusCode_Forbidden},
		{name: "control plane unavailable", client: &egressMockClient{actor: runningActor(), policyErr: status.Error(codes.Unavailable, "down")}, want: envoy_type.StatusCode_ServiceUnavailable},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h := New(tc.client, ca.loadRoots, DefaultPolicyCacheTTL, nil, nil, nil, nil)
			res, err := h.HandleRequestHeaders(context.Background(), egressMetadata(xfccHeader(leaf)))
			if tc.want == 0 {
				wantAllowed(t, res, err)
				if calls := tc.client.policyCalls.Load(); calls != 1 {
					t.Errorf("GetActorEgressPolicy calls = %d, want 1", calls)
				}
				// The CONNECT warmed the cache: the first request inside the
				// tunnel costs no control-plane call.
				if _, err := h.HandleRequestHeaders(context.Background(), requestMetadata("api.example.com")); err != nil {
					t.Fatalf("request inside the tunnel: %v", err)
				}
				if calls := tc.client.policyCalls.Load(); calls != 1 {
					t.Errorf("GetActorEgressPolicy calls after the first request = %d, want 1", calls)
				}
				return
			}
			wantStatus(t, err, tc.want)
		})
	}
}

// The request legs police :authority because that is what a by-name dial
// resolves; a Host header that disagrees with it is refused rather than
// trusted either way.
func TestRequestLegRefusesAuthorityHostMismatch(t *testing.T) {
	h := policyHandler(httpPolicy("api.example.com"))
	md := requestMetadata("api.example.com")
	md.Headers["host"] = "evil.example"
	_, err := h.HandleRequestHeaders(context.Background(), md)
	wantStatus(t, err, envoy_type.StatusCode_Forbidden)

	// The same name spelled differently is not a disagreement.
	md = requestMetadata("api.example.com")
	md.Headers["host"] = "API.example.com."
	res, err := h.HandleRequestHeaders(context.Background(), md)
	wantAllowed(t, res, err)
}

// A denial's body is fixed; the reason stays in the log.
func TestDenialBodyIsUniform(t *testing.T) {
	h := policyHandler(httpPolicy("api.example.com"))
	for _, md := range []*extproc.RequestMetadata{
		requestMetadata("evil.example"),
		requestMetadata("exa mple.com"),
		innerMetadata(extproc.EgressTLSMITMFilterChainName, "GET", "evil.example", nil),
	} {
		_, err := h.HandleRequestHeaders(context.Background(), md)
		if err == nil || err.Error() != deniedBody {
			t.Errorf("denial body = %v, want %q", err, deniedBody)
		}
	}
}

// A caller that gives up mid-fetch is neither a denial nor an outage.
func TestCanceledCallerIsNotAPolicyFailure(t *testing.T) {
	client := &egressMockClient{policy: allowAllPolicy(), policyGate: make(chan struct{})}
	h := New(client, nil, 0, nil, nil, nil, nil)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := h.HandleRequestHeaders(ctx, requestMetadata("example.com"))
		done <- err
	}()
	deadline := time.Now().Add(5 * time.Second)
	for client.policyCalls.Load() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("no fetch started")
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	err := <-done
	close(client.policyGate)
	wantStatus(t, err, envoy_type.StatusCode_RequestTimeout)
}
