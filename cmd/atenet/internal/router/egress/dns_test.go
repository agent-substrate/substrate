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
	"crypto/x509"
	"errors"
	"slices"
	"testing"

	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	envoy_type "github.com/envoyproxy/go-control-plane/envoy/type/v3"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/structpb"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/atenet/internal/router/extproc"
	"go.ate.dev/substrate/internal/egresspolicy"
)

const testDNSPath = "/dns-query?dns=AAABAAABAAAAAAAAA3d3dwdleGFtcGxlA2NvbQAAAQAB"

// dnsMetadata builds the request the egress listener hands to ext_proc for a
// DNS query: method and path as given, on the chain named leg ("" for a
// dataplane that sends no chain name).
func dnsMetadata(method, path, xfcc, leg string) *extproc.RequestMetadata {
	headers := []*corev3.HeaderValue{
		{Key: ":method", RawValue: []byte(method)},
		{Key: ":path", RawValue: []byte(path)},
		{Key: ":authority", RawValue: []byte("atenet-egress.ate-system.svc:443")},
	}
	if xfcc != "" {
		headers = append(headers, &corev3.HeaderValue{Key: forwardedClientCertHeader, RawValue: []byte(xfcc)})
	}
	attrs := map[string]*structpb.Value{}
	if leg != "" {
		attrs[extproc.FilterChainNameAttribute] = structpb.NewStringValue(leg)
	}
	return extproc.NewRequestMetadata(headers, map[string]*structpb.Struct{
		"envoy.filters.http.ext_proc": {Fields: attrs},
	})
}

func TestIsDNSQuery(t *testing.T) {
	for _, tc := range []struct {
		method, path string
		want         bool
	}{
		{"GET", testDNSPath, true},
		{"GET", "/dns-query", true},
		{"GET", "/dns-query?", true},
		{"POST", testDNSPath, false},
		{"CONNECT", testDNSPath, false},
		{"get", testDNSPath, false},
		{"GET", "/dns-queryx?dns=AAAA", false},
		{"GET", "/dns-query/x", false},
		{"GET", "/", false},
		{"GET", "", false},
	} {
		if got := isDNSQuery(dnsMetadata(tc.method, tc.path, "", extproc.EgressFilterChainName)); got != tc.want {
			t.Errorf("isDNSQuery(%s %q) = %v, want %v", tc.method, tc.path, got, tc.want)
		}
	}
}

// A DNS query gets the actor's whole policy, the payload a CONNECT returns,
// and nothing that belongs to a tunnel.
func TestDNSQueryReturnsThePolicy(t *testing.T) {
	ca := newTestCA(t, "actor-identity-ca")
	xfcc := xfccHeader(ca.issueActorCert(t, "spiffe://substrate-actor.local/worker-for-actor/foo/bar", actorCertOptions{}))

	for _, tc := range []struct {
		name    string
		policy  *ateapi.EgressPolicy
		want    []egresspolicy.Rule
		wantTCP []string
	}{
		{
			name:   "policy with rules",
			policy: httpsPolicy("api.example.com"),
			want:   []egresspolicy.Rule{{Pattern: "api.example.com", Protocol: egresspolicy.ProtocolHTTPS, Ports: []uint16{443}}},
		},
		{
			name:   "http rule: DNS is not limited to one protocol",
			policy: httpPolicy("api.example.com"),
			want:   []egresspolicy.Rule{{Pattern: "api.example.com", Protocol: egresspolicy.ProtocolHTTP, Ports: []uint16{80}}},
		},
		{
			name: "tcp rule: its names go beside the rules",
			policy: &ateapi.EgressPolicy{Rules: []*ateapi.EgressRule{{
				Tcp: &ateapi.TcpRule{Hostnames: []string{"db.example.com"}, Ports: ports(5432)},
			}}},
			want:    []egresspolicy.Rule{},
			wantTCP: []string{"db.example.com"},
		},
		// A CONNECT is refused in these two cases. A DNS query gets an empty
		// policy, which the module stores and answers NXDOMAIN from.
		{name: "no policy", policy: nil, want: []egresspolicy.Rule{}},
		{name: "policy without rules", policy: &ateapi.EgressPolicy{}, want: []egresspolicy.Rule{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := New(&egressMockClient{actor: runningActor(), policy: tc.policy}, ca.loadRoots, DefaultPolicyCacheTTL, nil, nil, nil, nil)
			res, err := h.HandleRequestHeaders(context.Background(), dnsMetadata("GET", testDNSPath, xfcc, extproc.EgressFilterChainName))
			if err != nil {
				t.Fatalf("HandleRequestHeaders() error = %v, want the policy", err)
			}
			payload := policyPayloadOf(t, res)
			if !equalPolicyRules(payload.Rules, tc.want) {
				t.Errorf("policy rules = %+v, want %+v", payload.Rules, tc.want)
			}
			if !slices.Equal(payload.TCPHostnames, tc.wantTCP) {
				t.Errorf("tcp hostnames = %v, want %v", payload.TCPHostnames, tc.wantTCP)
			}
			if got := dialedPortOf(res); got != "" {
				t.Errorf("dialed port = %q, want none: a DNS query opens no tunnel", got)
			}
		})
	}
}

// The identity checks are the CONNECT's: nothing is returned to a caller
// that has not proven it is a placed actor.
func TestDNSQueryAuthenticatesTheActor(t *testing.T) {
	ca := newTestCA(t, "actor-identity-ca")
	otherCA := newTestCA(t, "some-other-ca")
	const workerID = "spiffe://substrate-actor.local/worker-for-actor/foo/bar"
	good := xfccHeader(ca.issueActorCert(t, workerID, actorCertOptions{}))
	suspended := runningActor()
	suspended.Status.State = ateapi.ActorState_ACTOR_STATE_SUSPENDED

	for _, tc := range []struct {
		name      string
		xfcc      string
		loadRoots func() (*x509.CertPool, error)
		client    *egressMockClient
		want      envoy_type.StatusCode
	}{
		{name: "no certificate", xfcc: "", want: envoy_type.StatusCode_Forbidden},
		{name: "certificate from another CA", xfcc: xfccHeader(otherCA.issueActorCert(t, workerID, actorCertOptions{})), want: envoy_type.StatusCode_Forbidden},
		{name: "not a worker certificate", xfcc: xfccHeader(ca.issueActorCert(t, "spiffe://substrate-actor.local/something/else", actorCertOptions{})), want: envoy_type.StatusCode_Forbidden},
		{name: "actor not placed on a worker", xfcc: good, client: &egressMockClient{actor: suspended, policy: allowAllPolicy()}, want: envoy_type.StatusCode_Forbidden},
		{name: "actor does not exist", xfcc: good, client: &egressMockClient{err: status.Error(codes.NotFound, "no such actor"), policy: allowAllPolicy()}, want: envoy_type.StatusCode_Forbidden},
		{name: "no CA to verify with", xfcc: good, loadRoots: func() (*x509.CertPool, error) { return nil, errors.New("no CA") }, want: envoy_type.StatusCode_ServiceUnavailable},
		{name: "policy cannot be fetched", xfcc: good, client: &egressMockClient{actor: runningActor(), policyErr: status.Error(codes.Unavailable, "ateapi down")}, want: envoy_type.StatusCode_ServiceUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := tc.client
			if client == nil {
				client = &egressMockClient{actor: runningActor(), policy: allowAllPolicy()}
			}
			loadRoots := tc.loadRoots
			if loadRoots == nil {
				loadRoots = ca.loadRoots
			}
			h := New(client, loadRoots, DefaultPolicyCacheTTL, nil, nil, nil, nil)
			res, err := h.HandleRequestHeaders(context.Background(), dnsMetadata("GET", testDNSPath, tc.xfcc, extproc.EgressFilterChainName))
			wantStatus(t, err, tc.want)
			if res.DynamicMetadata != nil {
				t.Errorf("DynamicMetadata = %v, want none on a refusal", res.DynamicMetadata)
			}
		})
	}
}

// Only GET /dns-query on Envoy's outer chain is a DNS query. Everything else
// on that chain is still held to CONNECT.
func TestDNSQueryIsOnlyGETOnTheEnvoyOuterChain(t *testing.T) {
	ca := newTestCA(t, "actor-identity-ca")
	xfcc := xfccHeader(ca.issueActorCert(t, "spiffe://substrate-actor.local/worker-for-actor/foo/bar", actorCertOptions{}))
	h := egressHandler(ca.loadRoots, runningActor(), nil)

	for _, tc := range []struct {
		name, method, path, leg string
	}{
		{name: "POST", method: "POST", path: testDNSPath, leg: extproc.EgressFilterChainName},
		{name: "another path", method: "GET", path: "/", leg: extproc.EgressFilterChainName},
		// A dataplane without the module could not answer the query.
		{name: "no chain name", method: "GET", path: testDNSPath, leg: ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := h.HandleRequestHeaders(context.Background(), dnsMetadata(tc.method, tc.path, xfcc, tc.leg))
			wantStatus(t, err, envoy_type.StatusCode_MethodNotAllowed)
		})
	}
}

// The policy comes from the same cache the CONNECT and request legs use, so
// a burst of DNS callouts is one ateapi read.
func TestDNSQuerySharesThePolicyCache(t *testing.T) {
	ca := newTestCA(t, "actor-identity-ca")
	xfcc := xfccHeader(ca.issueActorCert(t, "spiffe://substrate-actor.local/worker-for-actor/foo/bar", actorCertOptions{}))
	client := &egressMockClient{actor: runningActor(), policy: nil}
	h := New(client, ca.loadRoots, DefaultPolicyCacheTTL, nil, nil, nil, nil)

	for range 3 {
		if _, err := h.HandleRequestHeaders(context.Background(), dnsMetadata("GET", testDNSPath, xfcc, extproc.EgressFilterChainName)); err != nil {
			t.Fatalf("HandleRequestHeaders() error = %v", err)
		}
	}
	if got := client.policyCalls.Load(); got != 1 {
		t.Errorf("GetActorEgressPolicy calls = %d, want 1", got)
	}
}
