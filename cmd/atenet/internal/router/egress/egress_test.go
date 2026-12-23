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
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"net/url"
	"path"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	envoy_type "github.com/envoyproxy/go-control-plane/envoy/type/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/atenet/internal/router/extproc"
	"go.ate.dev/substrate/internal/egresspolicy"
	"go.ate.dev/substrate/internal/resources"
	"go.ate.dev/substrate/internal/substratex509"
)

const (
	testEgressAtespace = "default"
	testEgressActor    = "my-actor"
	testEgressActorUID = "1b4e28ba-2fa1-11d2-883f-0016d3cca427"
)

// testCA is a throwaway CA standing in for the actor-identity CA.
type testCA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
}

func newTestCA(t *testing.T, commonName string) *testCA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generating CA key: %v", err)
	}
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: commonName},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("creating CA certificate: %v", err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parsing CA certificate: %v", err)
	}
	return &testCA{cert: cert, key: key}
}

// loadRoots is an actor-identity roots loader for New that trusts only ca.
func (ca *testCA) loadRoots() (*x509.CertPool, error) {
	pool := x509.NewCertPool()
	pool.AddCert(ca.cert)
	return pool, nil
}

// actorCertOptions mutates the leaf template so each test can break exactly one
// property of an otherwise-valid actor certificate.
type actorCertOptions struct {
	mutate func(*x509.Certificate)
}

// issueActorCert mints a leaf off ca, mirroring what ateapi's actoridentity
// service produces.
func (ca *testCA) issueActorCert(t *testing.T, spiffeURI string, opts actorCertOptions) *x509.Certificate {
	t.Helper()
	cert, err := x509.ParseCertificate(ca.issueActorCertDER(t, spiffeURI, opts))
	if err != nil {
		t.Fatalf("parsing leaf certificate: %v", err)
	}
	return cert
}

func (ca *testCA) issueActorCertDER(t *testing.T, spiffeURI string, opts actorCertOptions) []byte {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generating leaf key: %v", err)
	}

	spiffeParsed, err := url.Parse(spiffeURI)
	if err != nil {
		t.Fatalf("parsing SPIFFE URI: %v", err)
	}

	template := &x509.Certificate{
		SerialNumber:          big.NewInt(2),
		Subject:               pkix.Name{CommonName: testEgressActor},
		URIs:                  []*url.URL{spiffeParsed},
		NotBefore:             time.Now().Add(-5 * time.Minute),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
		IsCA:                  false,
	}

	if opts.mutate != nil {
		opts.mutate(template)
	}

	der, err := x509.CreateCertificate(rand.Reader, template, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		t.Fatalf("signing leaf certificate: %v", err)
	}
	return der
}

// withWorkerForActorIdentity adds the WorkerForActorIdentity extension ateapi puts in a worker
// certificate.
func withWorkerForActorIdentity(t *testing.T, atespace, name, uid string) actorCertOptions {
	return actorCertOptions{mutate: func(c *x509.Certificate) {
		if err := substratex509.AddWorkerForActorIdentityToCertificate(&substratex509.WorkerForActorIdentity{Atespace: atespace, ActorName: name, ActorUid: uid}, c); err != nil {
			t.Fatalf("adding the WorkerForActorIdentity extension: %v", err)
		}
	}}
}

// xfccHeader renders chain the way Envoy's SANITIZE_SET +
// set_current_client_cert_details{chain: true} does.
func xfccHeader(chain ...*x509.Certificate) string {
	der := make([][]byte, 0, len(chain))
	for _, cert := range chain {
		der = append(der, cert.Raw)
	}
	return xfccHeaderDER(der...)
}

func xfccHeaderDER(chain ...[]byte) string {
	var buf strings.Builder
	for _, der := range chain {
		_ = pem.Encode(&buf, &pem.Block{Type: "CERTIFICATE", Bytes: der})
	}
	return fmt.Sprintf(`By=spiffe://cluster.local/ns/ate-system/sa/atenet-egress;Hash=abc123;Chain="%s"`,
		url.PathEscape(buf.String()))
}

// egressHandler builds a Handler with an allow-everything policy, so the
// identity tests are about identity alone.
func egressHandler(loadRoots func() (*x509.CertPool, error), actor *ateapi.Actor, err error) *Handler {
	return New(&egressMockClient{actor: actor, err: err, policy: allowAllPolicy()}, loadRoots, DefaultPolicyCacheTTL, nil, nil, nil, nil)
}

// egressMockClient is the slice of ateapi the egress handler talks to.
type egressMockClient struct {
	ateapi.ControlClient
	actor *ateapi.Actor
	err   error

	// policy is what GetActorEgressPolicy returns; nil answers NotFound.
	// policyErr, when set, is returned instead.
	policy    *ateapi.EgressPolicy
	policyErr error
	// policyCalls counts GetActorEgressPolicy calls, for the cache tests.
	policyCalls atomic.Int32
	// policyGate, when non-nil, blocks each GetActorEgressPolicy until it is
	// closed, so a test can hold several callers on one fetch.
	policyGate chan struct{}

	// The nth MintActorJwt call returns "jwt-<n>", expiring
	// expiration_seconds from now. mintErr, when set, is returned instead.
	mintCalls atomic.Int32
	lastMint  atomic.Pointer[ateapi.MintActorJwtRequest]
	mintErr   error
	// mintGate, when non-nil, blocks each MintActorJwt until it is closed or
	// its ctx ends.
	mintGate chan struct{}
}

func (m *egressMockClient) GetActor(context.Context, *ateapi.GetActorRequest, ...grpc.CallOption) (*ateapi.Actor, error) {
	if m.err != nil {
		return nil, m.err
	}
	return m.actor, nil
}

func (m *egressMockClient) GetActorEgressPolicy(ctx context.Context, req *ateapi.GetActorEgressPolicyRequest, _ ...grpc.CallOption) (*ateapi.EgressPolicy, error) {
	m.policyCalls.Add(1)
	if req.GetName() != resources.SingletonName {
		return nil, status.Errorf(codes.InvalidArgument, "name must be %q", resources.SingletonName)
	}
	if m.policyGate != nil {
		select {
		case <-m.policyGate:
		case <-ctx.Done():
			return nil, status.FromContextError(ctx.Err()).Err()
		}
	}
	if m.policyErr != nil {
		return nil, m.policyErr
	}
	if m.policy == nil {
		return nil, status.Error(codes.NotFound, "EgressPolicy not found")
	}
	return m.policy, nil
}

func (m *egressMockClient) MintActorJwt(ctx context.Context, req *ateapi.MintActorJwtRequest, _ ...grpc.CallOption) (*ateapi.MintActorJwtResponse, error) {
	n := m.mintCalls.Add(1)
	m.lastMint.Store(req)
	if m.mintGate != nil {
		select {
		case <-m.mintGate:
		case <-ctx.Done():
			return nil, status.FromContextError(ctx.Err()).Err()
		}
	}
	if m.mintErr != nil {
		return nil, m.mintErr
	}
	return &ateapi.MintActorJwtResponse{
		ActorJwt:   fmt.Sprintf("jwt-%d", n),
		ExpireTime: timestamppb.New(time.Now().Add(time.Duration(req.GetExpirationSeconds()) * time.Second)),
	}, nil
}

// allowAllPolicy allows every name and address: cleartext HTTP on any port
// and HTTPS on 443.
func allowAllPolicy() *ateapi.EgressPolicy {
	return combined(httpPolicyOnPorts(allPorts(), "*"), httpsPolicy("*"))
}

func httpPolicy(patterns ...string) *ateapi.EgressPolicy {
	return &ateapi.EgressPolicy{Rules: []*ateapi.EgressRule{{
		Http: &ateapi.HttpRule{Hostnames: patterns},
	}}}
}

func httpPolicyOnPorts(ports *ateapi.Ports, patterns ...string) *ateapi.EgressPolicy {
	return &ateapi.EgressPolicy{Rules: []*ateapi.EgressRule{{
		Http: &ateapi.HttpRule{Hostnames: patterns, Ports: ports},
	}}}
}

func httpsPolicy(patterns ...string) *ateapi.EgressPolicy {
	return &ateapi.EgressPolicy{Rules: []*ateapi.EgressRule{{
		Https: &ateapi.HttpsRule{Hostnames: patterns},
	}}}
}

func httpsPolicyOnPorts(ports *ateapi.Ports, patterns ...string) *ateapi.EgressPolicy {
	return &ateapi.EgressPolicy{Rules: []*ateapi.EgressRule{{
		Https: &ateapi.HttpsRule{Hostnames: patterns, Ports: ports},
	}}}
}

func passthroughPolicy(ports *ateapi.Ports, patterns ...string) *ateapi.EgressPolicy {
	return &ateapi.EgressPolicy{Rules: []*ateapi.EgressRule{{
		TlsPassthrough: &ateapi.TlsPassthroughRule{Hostnames: patterns, Ports: ports},
	}}}
}

func ports(numbers ...int32) *ateapi.Ports { return &ateapi.Ports{Numbers: numbers} }

func allPorts() *ateapi.Ports { return &ateapi.Ports{All: &ateapi.AllPorts{}} }

func runningActor() *ateapi.Actor {
	return &ateapi.Actor{
		Metadata: &ateapi.ResourceMetadata{
			Atespace: testEgressAtespace,
			Name:     testEgressActor,
			Uid:      testEgressActorUID,
		},
		Status: &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_RUNNING},
	}
}

// egressMetadata builds the CONNECT the egress listener hands to ext_proc,
// with the peer certificate and the chain name of the CONNECT leg.
func egressMetadata(xfcc string) *extproc.RequestMetadata {
	headers := []*corev3.HeaderValue{
		{Key: ":method", RawValue: []byte("CONNECT")},
		{Key: ":authority", RawValue: []byte("93.184.216.34:80")},
	}
	if xfcc != "" {
		headers = append(headers, &corev3.HeaderValue{Key: forwardedClientCertHeader, RawValue: []byte(xfcc)})
	}
	return extproc.NewRequestMetadata(headers, map[string]*structpb.Struct{
		"envoy.filters.http.ext_proc": {
			Fields: map[string]*structpb.Value{
				extproc.FilterChainNameAttribute: structpb.NewStringValue(extproc.EgressFilterChainName),
			},
		},
	})
}

func agentgatewayEgressMetadata(certificate string) *extproc.RequestMetadata {
	return extproc.NewRequestMetadata([]*corev3.HeaderValue{
		{Key: ":method", RawValue: []byte("CONNECT")},
		{Key: ":authority", RawValue: []byte("93.184.216.34:80")},
	}, map[string]*structpb.Struct{
		"envoy.filters.http.ext_proc": {
			Fields: map[string]*structpb.Value{
				agentgatewayClientCertificateAttribute: structpb.NewStringValue(certificate),
			},
		},
	})
}

func wantStatus(t *testing.T, err error, want envoy_type.StatusCode) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected a denial with status %d, got none", want)
	}
	var re *extproc.ReqError
	if !errors.As(err, &re) {
		t.Fatalf("error %v is not a *extproc.ReqError", err)
	}
	if re.StatusCode != int(want) {
		t.Errorf("status = %d, want %d (%v)", re.StatusCode, want, err)
	}
}

func TestHandleRequestHeadersAllowsVerifiedActor(t *testing.T) {
	ca := newTestCA(t, "actor-identity-ca")
	leaf := ca.issueActorCert(t, "spiffe://substrate-actor.local/worker-for-actor/foo/bar", actorCertOptions{})
	h := egressHandler(ca.loadRoots, runningActor(), nil)

	res, err := h.HandleRequestHeaders(context.Background(), egressMetadata(xfccHeader(leaf)))
	if err != nil {
		t.Fatalf("HandleRequestHeaders() error = %v, want nil", err)
	}
	if res.Response == nil {
		t.Fatal("HandleRequestHeaders() returned no response")
	}
	// Egress neither resumes an actor nor picks an upstream.
	if res.Resume != "" {
		t.Errorf("resume outcome = %q, want %q", res.Resume, "")
	}
	if res.Target != "" {
		t.Errorf("target = %q, want %q", res.Target, "")
	}
	if got := dialedPortOf(res); got != "80" {
		t.Errorf("dialed port = %q, want %q", got, "80")
	}
}

// The CONNECT answer carries the actor UID from the worker certificate's
// WorkerForActorIdentity extension, for the MITM leg to mint a client certificate for.
// A certificate without the extension still opens the tunnel.
func TestConnectLegAnswersTheActorUID(t *testing.T) {
	const workerID = "spiffe://substrate-actor.local/worker-for-actor/foo/bar"
	ca := newTestCA(t, "actor-identity-ca")
	for _, tc := range []struct {
		name string
		opts actorCertOptions
		want string
	}{
		{name: "certificate with the extension", opts: withWorkerForActorIdentity(t, "foo", "bar", testEgressActorUID), want: testEgressActorUID},
		{name: "certificate without the extension", want: ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := egressHandler(ca.loadRoots, runningActor(), nil)
			res, err := h.HandleRequestHeaders(context.Background(), egressMetadata(xfccHeader(ca.issueActorCert(t, workerID, tc.opts))))
			if err != nil {
				t.Fatalf("HandleRequestHeaders: %v", err)
			}
			answer := res.DynamicMetadata.GetFields()[extproc.EgressMetadataNamespace].GetStructValue().GetFields()
			if got := answer[extproc.EgressActorUIDKey].GetStringValue(); got != tc.want {
				t.Errorf("%s = %q, want %q", extproc.EgressActorUIDKey, got, tc.want)
			}
			if _, set := answer[extproc.EgressActorUIDKey]; set && tc.want == "" {
				t.Errorf("%s is set to an empty value; Envoy would share an empty UID with the MITM leg", extproc.EgressActorUIDKey)
			}
		})
	}
}

// dialedPortOf reads the port a CONNECT decision handed back for the
// passthrough chain.
func dialedPortOf(res extproc.Result) string {
	return res.DynamicMetadata.GetFields()[extproc.EgressMetadataNamespace].GetStructValue().GetFields()[extproc.EgressDialedPortKey].GetStringValue()
}

// The CONNECT opens for any policy with rules and returns the full egress
// policy across all protocols and ports, most specific first.
func TestConnectLegOpensForAnyRules(t *testing.T) {
	ca := newTestCA(t, "actor-identity-ca")
	leaf := ca.issueActorCert(t, "spiffe://substrate-actor.local/worker-for-actor/foo/bar", actorCertOptions{})

	http := func(ports []uint16, patterns ...string) []egresspolicy.Rule {
		rules := make([]egresspolicy.Rule, len(patterns))
		for i, p := range patterns {
			rules[i] = egresspolicy.Rule{Pattern: p, Protocol: egresspolicy.ProtocolHTTP, Ports: ports}
		}
		return rules
	}
	mitm := func(ports []uint16, patterns ...string) []egresspolicy.Rule {
		rules := make([]egresspolicy.Rule, len(patterns))
		for i, p := range patterns {
			rules[i] = egresspolicy.Rule{Pattern: p, Protocol: egresspolicy.ProtocolHTTPS, Ports: ports}
		}
		return rules
	}
	passthrough := func(ports []uint16, patterns ...string) []egresspolicy.Rule {
		rules := make([]egresspolicy.Rule, len(patterns))
		for i, p := range patterns {
			rules[i] = egresspolicy.Rule{Pattern: p, Protocol: egresspolicy.ProtocolTLSPassthrough, Ports: ports}
		}
		return rules
	}
	tests := []struct {
		name   string
		policy *ateapi.EgressPolicy
		// dialed is the CONNECT authority; port 443 unless set.
		dialed string
		want   []egresspolicy.Rule
	}{
		{name: "http", policy: httpPolicy("api.example.com"), want: http([]uint16{80}, "api.example.com")},
		{name: "https", policy: httpsPolicy("api.example.com"), want: mitm([]uint16{443}, "api.example.com")},
		{name: "tls passthrough", policy: passthroughPolicy(ports(443), "*"), want: passthrough([]uint16{443}, "*")},
		{
			name:   "allow all",
			policy: allowAllPolicy(),
			want: []egresspolicy.Rule{
				{Pattern: "*", Protocol: egresspolicy.ProtocolHTTPS, Ports: []uint16{443}},
				{Pattern: "*", Protocol: egresspolicy.ProtocolHTTP, AnyPort: true},
			},
		},
		{
			name: "all protocols and ports, most specific first",
			policy: combined(
				httpsPolicy("*.example.org", "api.example.com"),
				httpPolicy("plain.example.com"),
				passthroughPolicy(ports(443), "foo.bar.com"),
			),
			want: []egresspolicy.Rule{
				{Pattern: "api.example.com", Protocol: egresspolicy.ProtocolHTTPS, Ports: []uint16{443}},
				{Pattern: "plain.example.com", Protocol: egresspolicy.ProtocolHTTP, Ports: []uint16{80}},
				{Pattern: "foo.bar.com", Protocol: egresspolicy.ProtocolTLSPassthrough, Ports: []uint16{443}},
				{Pattern: "*.example.org", Protocol: egresspolicy.ProtocolHTTPS, Ports: []uint16{443}},
			},
		},
		{name: "https rule on another port still included", policy: httpsPolicy("api.example.com"), dialed: "93.184.216.34:8443", want: mitm([]uint16{443}, "api.example.com")},
		{name: "https rule on the dialed port", policy: httpsPolicyOnPorts(ports(8443), "api.example.com"), dialed: "93.184.216.34:8443", want: mitm([]uint16{8443}, "api.example.com")},
		{name: "named CONNECT", policy: httpsPolicyOnPorts(ports(8443), "api.example.com"), dialed: "api.example.com:8443", want: mitm([]uint16{8443}, "api.example.com")},
		{
			name:   "https rule with effects",
			policy: combined(credentialInjectionPolicySample("api.example.com"), httpsPolicy("plain.example.com")),
			want: []egresspolicy.Rule{
				{Pattern: "api.example.com", Protocol: egresspolicy.ProtocolHTTPS, Ports: []uint16{443}, HasEffects: true},
				{Pattern: "plain.example.com", Protocol: egresspolicy.ProtocolHTTPS, Ports: []uint16{443}, HasEffects: false},
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h := New(&egressMockClient{actor: runningActor(), policy: tc.policy}, ca.loadRoots, 0, nil, nil, nil, nil)
			md := egressMetadata(xfccHeader(leaf))
			md.Host = "93.184.216.34:443"
			if tc.dialed != "" {
				md.Host = tc.dialed
			}
			md.Headers[":authority"] = md.Host
			res, err := h.HandleRequestHeaders(context.Background(), md)
			if err != nil {
				t.Fatalf("HandleRequestHeaders() error = %v, want the tunnel to open", err)
			}
			_, wantPort, _ := net.SplitHostPort(md.Host)
			if got := dialedPortOf(res); got != wantPort {
				t.Errorf("dialed port = %q, want %q", got, wantPort)
			}
			if got := policyRulesOf(t, res); !equalPolicyRules(got, tc.want) {
				t.Errorf("policy rules = %+v, want %+v", got, tc.want)
			}
		})
	}
}

func TestMetadataAnswerWithPolicyEmptySlice(t *testing.T) {
	md, err := metadataAnswerWithPolicy(map[string]string{extproc.EgressDialedPortKey: "443"}, nil)
	if err != nil {
		t.Fatalf("metadataAnswerWithPolicy(nil) error = %v", err)
	}
	got := md.GetFields()[extproc.EgressPolicyMetadataNamespace].GetStructValue().GetFields()[extproc.EgressPolicyJSONKey].GetStringValue()
	if got != `{"rules":[]}` {
		t.Errorf("empty rules JSON = %q, want %q", got, `{"rules":[]}`)
	}
}

func equalPolicyRules(a, b []egresspolicy.Rule) bool {
	return slices.EqualFunc(a, b, func(x, y egresspolicy.Rule) bool {
		return x.Pattern == y.Pattern &&
			x.Protocol == y.Protocol &&
			x.AnyPort == y.AnyPort &&
			x.HasEffects == y.HasEffects &&
			slices.Equal(x.Ports, y.Ports)
	})
}

// policyRulesOf reads the serialized policy rules from a CONNECT or MITM result.
func policyRulesOf(t *testing.T, res extproc.Result) []egresspolicy.Rule {
	t.Helper()
	return policyPayloadOf(t, res).Rules
}

// policyPayloadOf reads the serialized policy from a CONNECT, MITM or DNS result.
func policyPayloadOf(t *testing.T, res extproc.Result) policyJSONPayload {
	t.Helper()
	nsStruct := res.DynamicMetadata.GetFields()[extproc.EgressPolicyMetadataNamespace].GetStructValue()
	if nsStruct == nil {
		t.Fatalf("missing %q struct in DynamicMetadata", extproc.EgressPolicyMetadataNamespace)
	}
	policyJSON := nsStruct.GetFields()[extproc.EgressPolicyJSONKey].GetStringValue()
	if policyJSON == "" {
		t.Fatalf("missing %q string in %q DynamicMetadata", extproc.EgressPolicyJSONKey, extproc.EgressPolicyMetadataNamespace)
	}
	var payload policyJSONPayload
	if err := json.Unmarshal([]byte(policyJSON), &payload); err != nil {
		t.Fatalf("unmarshaling %q in %q DynamicMetadata: %v", extproc.EgressPolicyJSONKey, extproc.EgressPolicyMetadataNamespace, err)
	}
	if payload.Rules == nil {
		t.Fatalf("rules in %q is null or missing, want JSON array: %s", extproc.EgressPolicyJSONKey, policyJSON)
	}
	return payload
}

// Verifies that handleConnect returns relay metadata and clears the route
// cache only when a tcp rule wins, while always including the policy rules.
func TestConnectLegRelaysForTCPRule(t *testing.T) {
	ca := newTestCA(t, "actor-identity-ca")
	leaf := ca.issueActorCert(t, "spiffe://substrate-actor.local/worker-for-actor/foo/bar", actorCertOptions{})
	policy := combined(
		&ateapi.EgressPolicy{Rules: []*ateapi.EgressRule{{
			Tcp: &ateapi.TcpRule{Hostnames: []string{"db.example.com"}, Ports: allPorts()},
		}}},
		httpsPolicy("*.example.com"),
	)
	tests := []struct {
		name   string
		dialed string
		// wantHost is the name the tunnel is relayed to, "" when it is sniffed.
		wantHost string
	}{
		{name: "the tcp name beats the https wildcard", dialed: "db.example.com:443", wantHost: "db.example.com"},
		{name: "the tcp name on another port", dialed: "db.example.com:5432", wantHost: "db.example.com"},
		{name: "uppercase hostname", dialed: "DB.Example.COM:5432", wantHost: "db.example.com"},
		{name: "trailing dot", dialed: "db.example.com.:5432", wantHost: "db.example.com"},
		{name: "only the https wildcard matches", dialed: "api.example.com:443"},
		{name: "nothing matches", dialed: "api.example.com:22"},
		{name: "an IPv4 address", dialed: "192.0.2.1:5432"},
		{name: "an IPv6 address", dialed: "[2001:db8::1]:5432"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h := New(&egressMockClient{actor: runningActor(), policy: policy}, ca.loadRoots, 0, nil, nil, nil, nil)
			md := egressMetadata(xfccHeader(leaf))
			md.Host = tc.dialed
			md.Headers[":authority"] = md.Host
			res, err := h.HandleRequestHeaders(context.Background(), md)
			if err != nil {
				t.Fatalf("HandleRequestHeaders() error = %v, want the tunnel to open", err)
			}
			_, wantPort, _ := net.SplitHostPort(tc.dialed)
			if got := dialedPortOf(res); got != wantPort {
				t.Errorf("dialed port = %q, want %q", got, wantPort)
			}
			if got, want := policyPayloadOf(t, res).TCPHostnames, []string{"db.example.com"}; !slices.Equal(got, want) {
				t.Errorf("tcp hostnames = %v, want %v", got, want)
			}
			answer := res.DynamicMetadata.GetFields()[extproc.EgressMetadataNamespace].GetStructValue().GetFields()
			common := res.Response.GetResponse()
			if tc.wantHost == "" {
				if _, set := answer[extproc.EgressDialKey]; set {
					t.Errorf("%s is set; no tcp rule wins %s", extproc.EgressDialKey, tc.dialed)
				}
				if _, set := answer[extproc.EgressDialHostKey]; set {
					t.Errorf("%s is set; no tcp rule wins %s", extproc.EgressDialHostKey, tc.dialed)
				}
				if common.GetClearRouteCache() || common.GetHeaderMutation() != nil {
					t.Error("the answer touches the route, which a sniffed tunnel keeps")
				}
				return
			}
			if got := answer[extproc.EgressDialKey].GetStringValue(); got != extproc.EgressDialName {
				t.Errorf("%s = %q, want %q", extproc.EgressDialKey, got, extproc.EgressDialName)
			}
			if got := answer[extproc.EgressDialHostKey].GetStringValue(); got != tc.wantHost {
				t.Errorf("%s = %q, want %q", extproc.EgressDialHostKey, got, tc.wantHost)
			}
			if !common.GetClearRouteCache() || common.GetHeaderMutation() == nil {
				t.Error("the answer does not clear the route cache with a header mutation, so Envoy keeps the sniffing route")
			}
		})
	}
}

// Non-Envoy ext_proc callers select egress via dev.ate.extproc.direction
// without an xds.filter_chain_name and have no Envoy relay route.
func TestConnectLegWithoutFilterChainDoesNotRelay(t *testing.T) {
	ca := newTestCA(t, "actor-identity-ca")
	leaf := ca.issueActorCert(t, "spiffe://substrate-actor.local/worker-for-actor/foo/bar", actorCertOptions{})
	certificate := string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leaf.Raw}))
	policy := &ateapi.EgressPolicy{Rules: []*ateapi.EgressRule{{
		Tcp: &ateapi.TcpRule{Hostnames: []string{"db.example.com"}, Ports: ports(5432)},
	}}}

	h := New(&egressMockClient{actor: runningActor(), policy: policy}, ca.loadRoots, 0, nil, nil, nil, nil)
	md := agentgatewayEgressMetadata(certificate)
	md.Host = "db.example.com:5432"
	md.Headers[":authority"] = md.Host
	res, err := h.HandleRequestHeaders(context.Background(), md)
	if err != nil {
		t.Fatalf("HandleRequestHeaders() error = %v, want the tunnel to open", err)
	}
	if _, set := res.DynamicMetadata.GetFields()[extproc.EgressMetadataNamespace].GetStructValue().GetFields()[extproc.EgressDialKey]; set {
		t.Errorf("%s is set for a dataplane that cannot relay", extproc.EgressDialKey)
	}
	if res.Response.GetResponse().GetClearRouteCache() {
		t.Error("the answer clears the route cache for a dataplane that cannot relay")
	}
}

// A callout with no filter chain name gets the same answer: the tunnel opens,
// and an actor without a policy is refused.
func TestConnectLegWithoutRequestLegs(t *testing.T) {
	ca := newTestCA(t, "actor-identity-ca")
	leaf := ca.issueActorCert(t, "spiffe://substrate-actor.local/worker-for-actor/foo/bar", actorCertOptions{})
	certificate := string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leaf.Raw}))

	h := New(&egressMockClient{actor: runningActor(), policy: httpPolicy("api.example.com")}, ca.loadRoots, 0, nil, nil, nil, nil)
	res, err := h.HandleRequestHeaders(context.Background(), agentgatewayEgressMetadata(certificate))
	if err != nil {
		t.Fatalf("HandleRequestHeaders() error = %v, want the tunnel to open", err)
	}
	if got := dialedPortOf(res); got != "80" {
		t.Errorf("dialed port = %q, want %q", got, "80")
	}
	h = New(&egressMockClient{actor: runningActor()}, ca.loadRoots, 0, nil, nil, nil, nil)
	_, err = h.HandleRequestHeaders(context.Background(), agentgatewayEgressMetadata(certificate))
	wantStatus(t, err, envoy_type.StatusCode_Forbidden)
}

func TestHandleRequestHeadersAllowsAgentgatewayCertificateAttribute(t *testing.T) {
	ca := newTestCA(t, "actor-identity-ca")
	leaf := ca.issueActorCert(t, "spiffe://substrate-actor.local/worker-for-actor/foo/bar", actorCertOptions{})
	h := egressHandler(ca.loadRoots, runningActor(), nil)

	certificate := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leaf.Raw})
	if _, err := h.HandleRequestHeaders(context.Background(), agentgatewayEgressMetadata(string(certificate))); err != nil {
		t.Fatalf("HandleRequestHeaders() error = %v, want nil", err)
	}
}

// Every way an actor certificate can fail to prove an identity has to end in a
// denial, never in a tunnel.
func TestHandleRequestHeadersRejectsBadCertificates(t *testing.T) {
	ca := newTestCA(t, "actor-identity-ca")
	otherCA := newTestCA(t, "some-other-ca")

	tests := []struct {
		name string
		xfcc func(t *testing.T) string
		want envoy_type.StatusCode
	}{
		{
			name: "no client certificate at all",
			xfcc: func(*testing.T) string { return "" },
			want: envoy_type.StatusCode_Forbidden,
		},
		{
			name: "signed by an unknown CA",
			xfcc: func(t *testing.T) string {
				return xfccHeader(otherCA.issueActorCert(t, "spiffe://substrate-actor.local/worker-for-actor/foo/bar", actorCertOptions{}))
			},
			want: envoy_type.StatusCode_Forbidden,
		},
		{
			name: "expired",
			xfcc: func(t *testing.T) string {
				return xfccHeader(ca.issueActorCert(t, "spiffe://substrate-actor.local/worker-for-actor/foo/bar", actorCertOptions{mutate: func(c *x509.Certificate) {
					c.NotBefore = time.Now().Add(-2 * time.Hour)
					c.NotAfter = time.Now().Add(-time.Hour)
				}}))
			},
			want: envoy_type.StatusCode_Forbidden,
		},
		{
			name: "not yet valid",
			xfcc: func(t *testing.T) string {
				return xfccHeader(ca.issueActorCert(t, "spiffe://substrate-actor.local/worker-for-actor/foo/bar", actorCertOptions{mutate: func(c *x509.Certificate) {
					c.NotBefore = time.Now().Add(time.Hour)
					c.NotAfter = time.Now().Add(2 * time.Hour)
				}}))
			},
			want: envoy_type.StatusCode_Forbidden,
		},
		{
			name: "no ClientAuth EKU",
			xfcc: func(t *testing.T) string {
				return xfccHeader(ca.issueActorCert(t, "spiffe://substrate-actor.local/worker-for-actor/foo/bar", actorCertOptions{mutate: func(c *x509.Certificate) {
					c.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
				}}))
			},
			want: envoy_type.StatusCode_Forbidden,
		},
		{
			name: "is a CA certificate",
			xfcc: func(t *testing.T) string {
				return xfccHeader(ca.issueActorCert(t, "spiffe://substrate-actor.local/worker-for-actor/foo/bar", actorCertOptions{mutate: func(c *x509.Certificate) {
					c.IsCA = true
					c.KeyUsage |= x509.KeyUsageCertSign
				}}))
			},
			want: envoy_type.StatusCode_Forbidden,
		},
		{
			name: "no URI SANs",
			xfcc: func(t *testing.T) string {
				return xfccHeader(ca.issueActorCert(t, "spiffe://substrate-actor.local/worker-for-actor/foo/bar", actorCertOptions{mutate: func(c *x509.Certificate) {
					c.URIs = nil
				}}))
			},
			want: envoy_type.StatusCode_Forbidden,
		},
		{
			name: "WorkerForActorIdentity extension names another actor",
			xfcc: func(t *testing.T) string {
				return xfccHeader(ca.issueActorCert(t, "spiffe://substrate-actor.local/worker-for-actor/foo/bar", withWorkerForActorIdentity(t, "foo", "other-actor", testEgressActorUID)))
			},
			want: envoy_type.StatusCode_Forbidden,
		},
		{
			name: "multiple URI SANs",
			xfcc: func(t *testing.T) string {
				return xfccHeader(ca.issueActorCert(t, "spiffe://substrate-actor.local/worker-for-actor/foo/bar", actorCertOptions{mutate: func(c *x509.Certificate) {
					c.URIs = append(c.URIs, &url.URL{
						Scheme: "spiffe",
						Host:   "substrate-actor.local",
						Path:   path.Join("worker", "actor", testEgressAtespace, "other-actor"),
					})
				}}))
			},
			want: envoy_type.StatusCode_Forbidden,
		},
		{
			name: "non-spiffe URI scheme",
			xfcc: func(t *testing.T) string {
				return xfccHeader(ca.issueActorCert(t, "spiffe://substrate-actor.local/worker-for-actor/foo/bar", actorCertOptions{mutate: func(c *x509.Certificate) {
					c.URIs = []*url.URL{{
						Scheme: "https",
						Host:   "substrate-actor.local",
						Path:   path.Join("worker", "actor", testEgressAtespace, testEgressActor),
					}}
				}}))
			},
			want: envoy_type.StatusCode_Forbidden,
		},
		{
			name: "empty trust domain",
			xfcc: func(t *testing.T) string {
				return xfccHeader(ca.issueActorCert(t, "spiffe://substrate-actor.local/worker-for-actor/foo/bar", actorCertOptions{mutate: func(c *x509.Certificate) {
					c.URIs = []*url.URL{{
						Scheme: "spiffe",
						Host:   "",
						Path:   "/" + path.Join("worker", "actor", testEgressAtespace, testEgressActor),
					}}
				}}))
			},
			want: envoy_type.StatusCode_Forbidden,
		},
		{
			name: "non-worker actor SPIFFE URI",
			xfcc: func(t *testing.T) string {
				return xfccHeader(ca.issueActorCert(t, "spiffe://substrate-actor.local/worker-for-actor/foo/bar", actorCertOptions{mutate: func(c *x509.Certificate) {
					c.URIs = []*url.URL{{
						Scheme: "spiffe",
						Host:   "substrate-actor.local",
						Path:   path.Join("actor", testEgressAtespace, testEgressActor),
					}}
				}}))
			},
			want: envoy_type.StatusCode_Forbidden,
		},
		{
			name: "malformed SPIFFE URI path (too few segments)",
			xfcc: func(t *testing.T) string {
				return xfccHeader(ca.issueActorCert(t, "spiffe://substrate-actor.local/worker-for-actor/foo/bar", actorCertOptions{mutate: func(c *x509.Certificate) {
					c.URIs = []*url.URL{{
						Scheme: "spiffe",
						Host:   "substrate-actor.local",
						Path:   path.Join("worker", "actor", testEgressAtespace),
					}}
				}}))
			},
			want: envoy_type.StatusCode_Forbidden,
		},
		{
			name: "malformed SPIFFE URI path (extra segment)",
			xfcc: func(t *testing.T) string {
				return xfccHeader(ca.issueActorCert(t, "spiffe://substrate-actor.local/worker-for-actor/foo/bar", actorCertOptions{mutate: func(c *x509.Certificate) {
					c.URIs = []*url.URL{{
						Scheme: "spiffe",
						Host:   "substrate-actor.local",
						Path:   path.Join("worker", "actor", testEgressAtespace, testEgressActor, "extra"),
					}}
				}}))
			},
			want: envoy_type.StatusCode_Forbidden,
		},
		{
			name: "invalid atespace resource name in SPIFFE URI",
			xfcc: func(t *testing.T) string {
				return xfccHeader(ca.issueActorCert(t, "spiffe://substrate-actor.local/worker-for-actor/foo/bar", actorCertOptions{mutate: func(c *x509.Certificate) {
					c.URIs = []*url.URL{{
						Scheme: "spiffe",
						Host:   "substrate-actor.local",
						Path:   path.Join("worker", "actor", "INVALID_ATESPACE", testEgressActor),
					}}
				}}))
			},
			want: envoy_type.StatusCode_Forbidden,
		},
		{
			name: "invalid actor resource name in SPIFFE URI",
			xfcc: func(t *testing.T) string {
				return xfccHeader(ca.issueActorCert(t, "spiffe://substrate-actor.local/worker-for-actor/foo/bar", actorCertOptions{mutate: func(c *x509.Certificate) {
					c.URIs = []*url.URL{{
						Scheme: "spiffe",
						Host:   "substrate-actor.local",
						Path:   path.Join("worker", "actor", testEgressAtespace, "INVALID_ACTOR"),
					}}
				}}))
			},
			want: envoy_type.StatusCode_Forbidden,
		},
		{
			// SANITIZE_SET makes Envoy the only writer of the header, so two
			// elements means we can no longer tell which one is our peer.
			name: "two XFCC elements",
			xfcc: func(t *testing.T) string {
				leaf := ca.issueActorCert(t, "spiffe://substrate-actor.local/worker-for-actor/foo/bar", actorCertOptions{})
				return xfccHeader(leaf) + "," + xfccHeader(leaf)
			},
			want: envoy_type.StatusCode_Forbidden,
		},
		{
			name: "XFCC without a Chain value",
			xfcc: func(*testing.T) string {
				return `By=spiffe://cluster.local/ns/ate-system/sa/atenet-egress;Hash=abc123`
			},
			want: envoy_type.StatusCode_Forbidden,
		},
		{
			name: "no URI SAN at all",
			xfcc: func(t *testing.T) string {
				return xfccHeader(ca.issueActorCert(t, "spiffe://substrate-actor.local/worker-for-actor/foo/bar", actorCertOptions{mutate: func(c *x509.Certificate) { c.URIs = nil }}))
			},
			want: envoy_type.StatusCode_Forbidden,
		},
		{
			name: "XFCC Chain that is not a certificate",
			xfcc: func(*testing.T) string {
				return `Chain="` + url.PathEscape("-----BEGIN CERTIFICATE-----\nbm90LWEtY2VydA==\n-----END CERTIFICATE-----\n") + `"`
			},
			want: envoy_type.StatusCode_Forbidden,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h := egressHandler(ca.loadRoots, runningActor(), nil)
			_, err := h.HandleRequestHeaders(context.Background(), egressMetadata(tc.xfcc(t)))
			wantStatus(t, err, tc.want)
		})
	}
}

// The certificate authenticates; these cover what the control plane says about
// the actor it names.
func TestHandleRequestHeadersAuthorization(t *testing.T) {
	ca := newTestCA(t, "actor-identity-ca")

	tests := []struct {
		name  string
		actor *ateapi.Actor
		err   error
		want  envoy_type.StatusCode
	}{
		{
			name: "actor is suspended",
			actor: &ateapi.Actor{
				Metadata: &ateapi.ResourceMetadata{
					Atespace: testEgressAtespace,
					Name:     testEgressActor,
					Uid:      testEgressActorUID,
				},
				Status: &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_SUSPENDED},
			},
			want: envoy_type.StatusCode_Forbidden,
		},
		{
			name: "actor no longer exists",
			err:  status.Error(codes.NotFound, "no such actor"),
			want: envoy_type.StatusCode_Forbidden,
		},
		{
			name: "control plane unreachable",
			err:  status.Error(codes.Unavailable, "ateapi is down"),
			want: envoy_type.StatusCode_ServiceUnavailable,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h := egressHandler(ca.loadRoots, tc.actor, tc.err)
			leaf := ca.issueActorCert(t, "spiffe://substrate-actor.local/worker-for-actor/foo/bar", actorCertOptions{})
			_, err := h.HandleRequestHeaders(context.Background(), egressMetadata(xfccHeader(leaf)))
			wantStatus(t, err, tc.want)
		})
	}
}

// Egress follows the actor's placement on a worker: a resuming actor is booting
// or restoring there and may fetch what it needs to become ready; every other
// state has left its worker or is leaving it.
func TestHandleRequestHeadersActorState(t *testing.T) {
	ca := newTestCA(t, "actor-identity-ca")
	allowed := map[ateapi.ActorState]bool{
		ateapi.ActorState_ACTOR_STATE_RESUMING: true,
		ateapi.ActorState_ACTOR_STATE_RUNNING:  true,
	}
	for value := range ateapi.ActorState_name {
		state := ateapi.ActorState(value)
		if state == ateapi.ActorState_ACTOR_STATE_UNSPECIFIED {
			continue
		}
		t.Run(state.String(), func(t *testing.T) {
			actor := runningActor()
			actor.Status.State = state
			h := egressHandler(ca.loadRoots, actor, nil)
			leaf := ca.issueActorCert(t, "spiffe://substrate-actor.local/worker-for-actor/foo/bar", actorCertOptions{})
			_, err := h.HandleRequestHeaders(context.Background(), egressMetadata(xfccHeader(leaf)))
			if allowed[state] {
				if err != nil {
					t.Fatalf("HandleRequestHeaders() error = %v, want nil", err)
				}
				return
			}
			wantStatus(t, err, envoy_type.StatusCode_Forbidden)
		})
	}
}

// Without actor-identity roots the gateway must fail closed rather than tunnel
// unauthenticated traffic. An ingress-only router has no CA configured, and a
// configured bundle can become unreadable after startup.
func TestHandleRequestHeadersWithoutUsableCA(t *testing.T) {
	ca := newTestCA(t, "actor-identity-ca")
	leaf := ca.issueActorCert(t, "spiffe://substrate-actor.local/worker-for-actor/foo/bar", actorCertOptions{})

	tests := []struct {
		name      string
		loadRoots func() (*x509.CertPool, error)
	}{
		{
			name: "no CA configured",
		},
		{
			name: "CA fails to load",
			loadRoots: func() (*x509.CertPool, error) {
				return nil, errors.New("trust bundle contains no certificates")
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h := egressHandler(tc.loadRoots, runningActor(), nil)
			_, err := h.HandleRequestHeaders(context.Background(), egressMetadata(xfccHeader(leaf)))
			wantStatus(t, err, envoy_type.StatusCode_ServiceUnavailable)
		})
	}
}

// A rotated actor-identity CA applies to the next CONNECT without a restart.
func TestHandleRequestHeadersPicksUpRotatedCA(t *testing.T) {
	oldCA := newTestCA(t, "actor-identity-ca")
	newCA := newTestCA(t, "actor-identity-ca-rotated")
	leaf := newCA.issueActorCert(t, "spiffe://substrate-actor.local/worker-for-actor/foo/bar", actorCertOptions{})
	load := oldCA.loadRoots
	h := egressHandler(func() (*x509.CertPool, error) { return load() }, runningActor(), nil)

	_, err := h.HandleRequestHeaders(context.Background(), egressMetadata(xfccHeader(leaf)))
	wantStatus(t, err, envoy_type.StatusCode_Forbidden)

	load = newCA.loadRoots
	if _, err := h.HandleRequestHeaders(context.Background(), egressMetadata(xfccHeader(leaf))); err != nil {
		t.Fatalf("HandleRequestHeaders() after rotation error = %v, want nil", err)
	}
}

// A CONNECT authority that is not a valid host:port is refused here, where
// there is still a response to do it with.
func TestHandleRequestHeadersRejectsMalformedAuthority(t *testing.T) {
	ca := newTestCA(t, "actor-identity-ca")
	leaf := ca.issueActorCert(t, "spiffe://substrate-actor.local/worker-for-actor/foo/bar", actorCertOptions{})
	h := egressHandler(ca.loadRoots, runningActor(), nil)

	for _, authority := range []string{"93.184.216.34", "example.com", "exa mple.com:443", ""} {
		md := egressMetadata(xfccHeader(leaf))
		md.Host = authority
		md.Headers[":authority"] = authority
		_, err := h.HandleRequestHeaders(context.Background(), md)
		wantStatus(t, err, envoy_type.StatusCode_Forbidden)
	}
}

func TestHandleRequestHeadersRejectsNonConnect(t *testing.T) {
	ca := newTestCA(t, "actor-identity-ca")
	leaf := ca.issueActorCert(t, "spiffe://substrate-actor.local/worker-for-actor/foo/bar", actorCertOptions{})
	h := egressHandler(ca.loadRoots, runningActor(), nil)

	md := egressMetadata(xfccHeader(leaf))
	md.Method = "GET"
	md.Headers[":method"] = "GET"

	_, err := h.HandleRequestHeaders(context.Background(), md)
	wantStatus(t, err, envoy_type.StatusCode_MethodNotAllowed)
}

// PEM bodies routinely contain '+'. Decoding the header as a query string would
// turn those into spaces and corrupt the DER, so pin the round trip.
func TestParseXFCCChainPreservesPlusInPEM(t *testing.T) {
	ca := newTestCA(t, "actor-identity-ca")
	// Serials differ per certificate, so mint until one encodes with a '+'.
	var leaf *x509.Certificate
	for i := 0; i < 50; i++ {
		candidate := ca.issueActorCert(t, "spiffe://substrate-actor.local/worker-for-actor/foo/bar", actorCertOptions{})
		if strings.Contains(string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: candidate.Raw})), "+") {
			leaf = candidate
			break
		}
	}
	if leaf == nil {
		t.Skip("no certificate with a '+' in its PEM body after 50 attempts")
	}

	chain, err := parseXFCCChain(xfccHeader(leaf))
	if err != nil {
		t.Fatalf("parseXFCCChain() error = %v", err)
	}
	if len(chain) != 1 || !chain[0].Equal(leaf) {
		t.Fatalf("parseXFCCChain() did not round-trip the certificate")
	}
}

func TestParseXFCCChainIncludesIntermediates(t *testing.T) {
	ca := newTestCA(t, "actor-identity-ca")
	leaf := ca.issueActorCert(t, "spiffe://substrate-actor.local/worker-for-actor/foo/bar", actorCertOptions{})

	chain, err := parseXFCCChain(xfccHeader(leaf, ca.cert))
	if err != nil {
		t.Fatalf("parseXFCCChain() error = %v", err)
	}
	if len(chain) != 2 {
		t.Fatalf("parseXFCCChain() returned %d certificates, want 2", len(chain))
	}
	if !chain[0].Equal(leaf) {
		t.Error("parseXFCCChain() did not return the leaf first")
	}
}
