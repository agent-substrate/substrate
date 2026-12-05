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
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"math/big"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	envoy_type "github.com/envoyproxy/go-control-plane/envoy/type/v3"
	"go.opentelemetry.io/otel/metric/noop"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/api/credprovider/v1"
	"go.ate.dev/substrate/cmd/atenet/internal/router/egress/actorjwt"
	"go.ate.dev/substrate/cmd/atenet/internal/router/extproc"
)

// mustCertHandler builds a Handler with a no-op meter, since these tests
// assert on certificates and JWTs, not on metrics.
func mustCertHandler(apiClient ateapi.ControlClient, providers map[string]credprovider.CredentialProviderClient, actorJWTs *actorjwt.Minter, clientCerts *ClientCertificates) *Handler {
	h, err := New(apiClient, nil, 0, providers, actorJWTs, nil, clientCerts, noop.Meter{})
	if err != nil {
		panic(err)
	}
	return h
}

// certMockClient signs MintActorCertificate CSRs off ca for an hour, backdated
// by actorCertSkew as ateapi does. certErr, when set, is returned instead.
// With block set, a call waits for its context to end. With gate set, a call
// waits for it to close. With wrongKey set, it certifies a key other than the
// CSR's.
type certMockClient struct {
	*egressMockClient
	ca        *testCA
	certCalls atomic.Int32
	lastCert  atomic.Pointer[ateapi.MintActorCertificateRequest]
	certErr   error
	block     bool
	gate      chan struct{}
	wrongKey  bool
}

const actorCertSkew = 5 * time.Minute

func (m *certMockClient) MintActorCertificate(ctx context.Context, req *ateapi.MintActorCertificateRequest, _ ...grpc.CallOption) (*ateapi.MintActorCertificateResponse, error) {
	n := m.certCalls.Add(1)
	m.lastCert.Store(req)
	if m.block {
		<-ctx.Done()
		return nil, status.FromContextError(ctx.Err()).Err()
	}
	if m.gate != nil {
		<-m.gate
	}
	if m.certErr != nil {
		return nil, m.certErr
	}
	csr, err := x509.ParseCertificateRequest(req.GetCertificateSigningRequest())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	pub := csr.PublicKey
	if m.wrongKey {
		other, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		pub = &other.PublicKey
	}
	now := time.Now()
	der, err := x509.CreateCertificate(rand.Reader, &x509.Certificate{
		SerialNumber: big.NewInt(int64(n)),
		NotBefore:    now.Add(-actorCertSkew),
		NotAfter:     now.Add(time.Hour),
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}, m.ca.cert, pub, m.ca.key)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return &ateapi.MintActorCertificateResponse{ActorCertificates: [][]byte{der, m.ca.cert.Raw}}, nil
}

// clientCertPolicy is an https rule for api.example.com that presents the
// client certificate src selects and replaces headers with entries.
func clientCertPolicy(src *ateapi.ClientCertificateSource, entries ...*ateapi.CredentialHeader) *ateapi.EgressPolicy {
	rule := &ateapi.HttpsRule{
		Hostnames:  []string{"api.example.com"},
		TlsEffects: &ateapi.HttpsUpstreamTlsEffects{ClientCertificate: src},
	}
	if len(entries) > 0 {
		rule.Effects = &ateapi.HttpRuleEffects{ReplaceHeaders: entries}
	}
	return &ateapi.EgressPolicy{Rules: []*ateapi.EgressRule{{Https: rule}}}
}

func actorCertSource() *ateapi.ClientCertificateSource {
	return &ateapi.ClientCertificateSource{ActorCertificate: &ateapi.ActorClientCertificateSource{
		KeyType: ateapi.ActorCertificateKeyType_ACTOR_CERTIFICATE_KEY_TYPE_ECDSA_P256,
	}}
}

func credentialCertSource(uri string) *ateapi.ClientCertificateSource {
	return &ateapi.ClientCertificateSource{CredentialProviderBundle: &ateapi.ClientCertificateProviderBundle{CredentialUri: uri}}
}

func newCertMockClient(t *testing.T, policy *ateapi.EgressPolicy) *certMockClient {
	return &certMockClient{
		egressMockClient: &egressMockClient{actor: runningActor(), policy: policy},
		ca:               newTestCA(t, "actor-identity-ca"),
	}
}

// clientCertOf reads the client certificate an allowed request presents, or
// "" when the answer named none.
func clientCertOf(res extproc.Result) string {
	return res.DynamicMetadata.GetFields()[extproc.EgressMetadataNamespace].GetStructValue().GetFields()[extproc.EgressClientCertKey].GetStringValue()
}

// served returns the leaf the SDS server hands Envoy for name, after checking
// the private key pairs with it.
func served(t *testing.T, certs *ClientCertificates, name string) *x509.Certificate {
	t.Helper()
	secret, err := certs.Certificate(context.Background(), name)
	if err != nil {
		t.Fatalf("Certificate(%q): %v", name, err)
	}
	block, _ := pem.Decode(secret.CertChainPEM)
	if block == nil {
		t.Fatalf("Certificate(%q) has no PEM chain", name)
	}
	leaf, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatalf("parsing the served leaf: %v", err)
	}
	keyBlock, _ := pem.Decode(secret.PrivateKeyPEM)
	key, err := x509.ParsePKCS8PrivateKey(keyBlock.Bytes)
	if err != nil {
		t.Fatalf("parsing the served key: %v", err)
	}
	if !key.(*ecdsa.PrivateKey).PublicKey.Equal(leaf.PublicKey) {
		t.Errorf("Certificate(%q) serves a key that does not pair with its leaf", name)
	}
	return leaf
}

// An actor certificate rule has ateapi sign a key the gateway made, answers
// with the certificate's SDS name, binds the actor JWT to that certificate,
// and reuses it for the next request.
func TestActorClientCertificate(t *testing.T) {
	client := newCertMockClient(t, clientCertPolicy(actorCertSource(), actorJWTHeader("authorization")))
	certs := NewClientCertificates(client)
	h := mustCertHandler(client, nil, actorjwt.New(client), certs)

	res, err := h.HandleRequestHeaders(context.Background(),
		withAuthorization(innerMetadata(extproc.EgressTLSMITMFilterChainName, "GET", "api.example.com", nil)))
	if err != nil {
		t.Fatalf("HandleRequestHeaders: %v", err)
	}
	name := clientCertOf(res)
	if !strings.HasPrefix(name, extproc.ClientCertNamePrefix) {
		t.Fatalf("client certificate answer = %q, want a name starting with %q", name, extproc.ClientCertNamePrefix)
	}
	leaf := served(t, certs, name)

	req := client.lastCert.Load()
	if got := req.GetActor(); got.GetAtespace() != testEgressAtespace || got.GetName() != testEgressActor {
		t.Errorf("MintActorCertificate actor = %v, want %s/%s", got, testEgressAtespace, testEgressActor)
	}
	if got := req.GetOptions().GetUid(); got != testEgressActorUID {
		t.Errorf("MintActorCertificate options.uid = %q, want %q", got, testEgressActorUID)
	}
	leafSum := sha256.Sum256(leaf.Raw)
	if got := client.lastMint.Load().GetClientCertificateSha256(); !bytes.Equal(got, leafSum[:]) {
		t.Errorf("actor JWT is bound to %x, want the served leaf's digest %x", got, leafSum)
	}

	res, err = h.HandleRequestHeaders(context.Background(),
		innerMetadata(extproc.EgressTLSMITMFilterChainName, "GET", "api.example.com", nil))
	if err != nil {
		t.Fatalf("second HandleRequestHeaders: %v", err)
	}
	if got := clientCertOf(res); got != name {
		t.Errorf("second request presents %q, want the same certificate %q", got, name)
	}
	if calls := client.certCalls.Load(); calls != 1 {
		t.Errorf("MintActorCertificate calls = %d, want 1", calls)
	}
}

// recreatedUID is the UID of an actor created again under the test actor's
// name.
const recreatedUID = "6ba7b810-9dad-11d1-80b4-00c04fd430c8"

// An actor recreated under the same name has a new UID, and gets a
// certificate of its own. Each mint carries the UID of the request's tunnel.
func TestActorClientCertificatePerActorUID(t *testing.T) {
	client := newCertMockClient(t, clientCertPolicy(actorCertSource()))
	h := mustCertHandler(client, nil, actorjwt.New(client), NewClientCertificates(client))
	request := func(uid string) string {
		t.Helper()
		res, err := h.HandleRequestHeaders(context.Background(),
			innerMetadata(extproc.EgressTLSMITMFilterChainName, "GET", "api.example.com", map[string]string{extproc.ActorUIDFilterStateAttribute: uid}))
		if err != nil {
			t.Fatalf("HandleRequestHeaders with actor UID %s: %v", uid, err)
		}
		return clientCertOf(res)
	}

	first := request(testEgressActorUID)
	recreated := request(recreatedUID)
	if recreated == first {
		t.Errorf("the recreated actor presents %q, the certificate minted for the actor before it", first)
	}
	if got := client.lastCert.Load().GetOptions().GetUid(); got != recreatedUID {
		t.Errorf("MintActorCertificate options.uid = %q, want the tunnel's %q", got, recreatedUID)
	}
	if got := request(testEgressActorUID); got != first {
		t.Errorf("the first actor now presents %q, want its own certificate %q", got, first)
	}
	if calls := client.certCalls.Load(); calls != 2 {
		t.Errorf("MintActorCertificate calls = %d, want 2", calls)
	}
}

// Requests for two UIDs of one actor name that arrive together each wait on
// a mint of their own.
func TestActorClientCertificateMintsPerActorUID(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := newCertMockClient(t, clientCertPolicy(actorCertSource()))
		client.gate = make(chan struct{})
		h := mustCertHandler(client, nil, actorjwt.New(client), NewClientCertificates(client))
		uids := []string{testEgressActorUID, recreatedUID}
		names := make([]string, len(uids))
		var wg sync.WaitGroup
		for i, uid := range uids {
			wg.Go(func() {
				res, err := h.HandleRequestHeaders(context.Background(),
					innerMetadata(extproc.EgressTLSMITMFilterChainName, "GET", "api.example.com", map[string]string{extproc.ActorUIDFilterStateAttribute: uid}))
				if err != nil {
					t.Errorf("HandleRequestHeaders with actor UID %s: %v", uid, err)
					return
				}
				names[i] = clientCertOf(res)
			})
		}
		synctest.Wait()
		close(client.gate)
		wg.Wait()
		if names[0] == names[1] {
			t.Errorf("both UIDs were answered with the same certificate %q", names[0])
		}
		if calls := client.certCalls.Load(); calls != 2 {
			t.Errorf("MintActorCertificate calls = %d, want one per UID", calls)
		}
	})
}

// Once a third of the actor certificate's lifetime remains, the next request
// gets a new certificate under a new name. Envoy can still fetch the old name
// for connections already handed it.
func TestActorClientCertificateRenewsUnderANewName(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := newCertMockClient(t, clientCertPolicy(actorCertSource()))
		certs := NewClientCertificates(client)
		h := mustCertHandler(client, nil, actorjwt.New(client), certs)
		request := func() string {
			t.Helper()
			res, err := h.HandleRequestHeaders(context.Background(),
				innerMetadata(extproc.EgressTLSMITMFilterChainName, "GET", "api.example.com", nil))
			if err != nil {
				t.Fatalf("HandleRequestHeaders: %v", err)
			}
			return clientCertOf(res)
		}

		first := request()
		refresh := time.Hour - (time.Hour+actorCertSkew)/3
		time.Sleep(refresh - time.Nanosecond)
		if got := request(); got != first {
			t.Fatalf("before the refresh point the request presents %q, want %q", got, first)
		}
		time.Sleep(time.Nanosecond)
		second := request()
		if second == first {
			t.Fatalf("after the refresh point the request still presents %q", first)
		}
		served(t, certs, first)
		served(t, certs, second)
		if calls := client.certCalls.Load(); calls != 2 {
			t.Errorf("MintActorCertificate calls = %d, want 2", calls)
		}
	})
}

// clientCertBundle is a PEM private key followed by a certificate for it,
// valid from notBefore to notAfter, as a credential provider returns it.
func clientCertBundle(t *testing.T, notBefore, notAfter time.Time) []byte {
	return clientCertBundleOnCurve(t, elliptic.P256(), notBefore, notAfter)
}

func clientCertBundleOnCurve(t *testing.T, curve elliptic.Curve, notBefore, notAfter time.Time) []byte {
	t.Helper()
	ca := newTestCA(t, "origin-client-ca")
	key, err := ecdsa.GenerateKey(curve, rand.Reader)
	if err != nil {
		t.Fatalf("generating key: %v", err)
	}
	der, err := x509.CreateCertificate(rand.Reader, &x509.Certificate{
		SerialNumber: big.NewInt(7),
		NotBefore:    notBefore,
		NotAfter:     notAfter,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		t.Fatalf("signing certificate: %v", err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatalf("encoding key: %v", err)
	}
	var b bytes.Buffer
	_ = pem.Encode(&b, &pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	_ = pem.Encode(&b, &pem.Block{Type: "CERTIFICATE", Bytes: der})
	return b.Bytes()
}

// A credential_provider_bundle rule presents the certificate the provider returns for the
// actor, under the same name while the provider returns the same bytes.
func TestCredentialClientCertificate(t *testing.T) {
	const uri = "ate-secret://k8s/default/client-tls"
	bundle := clientCertBundle(t, time.Now().Add(-time.Hour), time.Now().Add(24*time.Hour))
	provider := &fakeProvider{resp: &credprovider.FetchSecretResponse{OpaqueBytes: bundle}}
	client := newCertMockClient(t, clientCertPolicy(credentialCertSource(uri)))
	certs := NewClientCertificates(client)
	h := mustCertHandler(client, map[string]credprovider.CredentialProviderClient{injectionProviderName: provider}, actorjwt.New(client), certs)

	var names []string
	for range 2 {
		res, err := h.HandleRequestHeaders(context.Background(),
			innerMetadata(extproc.EgressTLSMITMFilterChainName, "GET", "api.example.com", nil))
		if err != nil {
			t.Fatalf("HandleRequestHeaders: %v", err)
		}
		names = append(names, clientCertOf(res))
	}
	if names[0] == "" || names[0] != names[1] {
		t.Fatalf("requests present %q, want one name for one bundle", names)
	}
	leaf := served(t, certs, names[0])
	if !bytes.Contains(bundle, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leaf.Raw})) {
		t.Errorf("served leaf is not the one the provider returned")
	}
	if got := provider.got.GetUri(); got != uri {
		t.Errorf("provider got URI %q, want %q", got, uri)
	}
	if got, want := provider.got.GetActorSpiffeId(), "spiffe://substrate-actor.local/actor/default/my-actor"; got != want {
		t.Errorf("provider got actor %q, want %q", got, want)
	}
	if calls := client.certCalls.Load(); calls != 0 {
		t.Errorf("MintActorCertificate calls = %d, want 0", calls)
	}
}

func TestClientCertificateDenials(t *testing.T) {
	const uri = "ate-secret://k8s/default/client-tls"
	expired := clientCertBundle(t, time.Now().Add(-2*time.Hour), time.Now().Add(-time.Hour))
	p224 := clientCertBundleOnCurve(t, elliptic.P224(), time.Now().Add(-time.Hour), time.Now().Add(time.Hour))
	tests := []struct {
		name string
		src  *ateapi.ClientCertificateSource
		// noCerts builds the handler without client certificates.
		noCerts bool
		// noUID leaves the actor UID out of the request's filter state.
		noUID    bool
		certErr  error
		wrongKey bool
		bundle   []byte
		want     envoy_type.StatusCode
	}{
		{name: "gateway serves no client certificates", src: actorCertSource(), noCerts: true, want: envoy_type.StatusCode_InternalServerError},
		{name: "actor deleted", src: actorCertSource(), certErr: status.Error(codes.NotFound, "actor not found"), want: envoy_type.StatusCode_Forbidden},
		{name: "actor recreated since the tunnel opened", src: actorCertSource(), certErr: status.Error(codes.Aborted, "conflict"), want: envoy_type.StatusCode_Forbidden},
		{name: "tunnel carries no actor UID", src: actorCertSource(), noUID: true, want: envoy_type.StatusCode_InternalServerError},
		{name: "key type the gateway does not generate", src: &ateapi.ClientCertificateSource{ActorCertificate: &ateapi.ActorClientCertificateSource{KeyType: 2}}, want: envoy_type.StatusCode_InternalServerError},
		{name: "ateapi unavailable", src: actorCertSource(), certErr: status.Error(codes.Unavailable, "down"), want: envoy_type.StatusCode_ServiceUnavailable},
		{name: "gateway may not mint", src: actorCertSource(), certErr: status.Error(codes.PermissionDenied, "denied"), want: envoy_type.StatusCode_InternalServerError},
		{name: "minted certificate is for another key", src: actorCertSource(), wrongKey: true, want: envoy_type.StatusCode_InternalServerError},
		{name: "bundle is not a key and certificate", src: credentialCertSource(uri), bundle: []byte("s3cr3t"), want: envoy_type.StatusCode_ServiceUnavailable},
		{name: "bundle certificate expired", src: credentialCertSource(uri), bundle: expired, want: envoy_type.StatusCode_ServiceUnavailable},
		{name: "bundle key on a curve Envoy cannot load", src: credentialCertSource(uri), bundle: p224, want: envoy_type.StatusCode_ServiceUnavailable},
		{name: "empty source", src: &ateapi.ClientCertificateSource{}, want: envoy_type.StatusCode_InternalServerError},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			client := newCertMockClient(t, clientCertPolicy(tc.src))
			client.certErr = tc.certErr
			client.wrongKey = tc.wrongKey
			var certs *ClientCertificates
			if !tc.noCerts {
				certs = NewClientCertificates(client)
			}
			provider := &fakeProvider{resp: &credprovider.FetchSecretResponse{OpaqueBytes: tc.bundle}}
			h := mustCertHandler(client, map[string]credprovider.CredentialProviderClient{injectionProviderName: provider}, actorjwt.New(client), certs)
			var attrs map[string]string
			if tc.noUID {
				attrs = map[string]string{extproc.ActorUIDFilterStateAttribute: ""}
			}
			_, err := h.HandleRequestHeaders(context.Background(),
				innerMetadata(extproc.EgressTLSMITMFilterChainName, "GET", "api.example.com", attrs))
			wantStatus(t, err, tc.want)
			if tc.noUID && client.certCalls.Load() != 0 {
				t.Error("MintActorCertificate was called without an actor UID")
			}
		})
	}
}

// A mint slower than the request's budget denies it as retryable, and the
// mint carries on without it.
func TestActorClientCertificateMintOutlastsTheRequest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := newCertMockClient(t, clientCertPolicy(actorCertSource()))
		client.block = true
		h := mustCertHandler(client, nil, actorjwt.New(client), NewClientCertificates(client))
		_, err := h.HandleRequestHeaders(context.Background(),
			innerMetadata(extproc.EgressTLSMITMFilterChainName, "GET", "api.example.com", nil))
		wantStatus(t, err, envoy_type.StatusCode_ServiceUnavailable)
		time.Sleep(actorCertMintTimeout)
		synctest.Wait()
	})
}

// Envoy is told a name the gateway never handed out does not exist.
func TestClientCertificateUnknownName(t *testing.T) {
	certs := NewClientCertificates(nil)
	if _, err := certs.Certificate(context.Background(), extproc.ClientCertNamePrefix+"unknown"); !errors.Is(err, errNoClientCert) {
		t.Errorf("Certificate(unknown) error = %v, want %v", err, errNoClientCert)
	}
}
