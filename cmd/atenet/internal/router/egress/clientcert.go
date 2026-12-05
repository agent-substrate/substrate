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
	"crypto/rsa"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"fmt"
	"time"

	"golang.org/x/sync/singleflight"
	"google.golang.org/grpc/status"
	"k8s.io/apimachinery/pkg/util/cache"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/atenet/internal/router/extproc"
	"go.ate.dev/substrate/cmd/atenet/internal/sdsmint"
	"go.ate.dev/substrate/internal/resources"
)

const (
	// clientCertGracePeriod is how long Envoy can still fetch a certificate
	// after the gateway last hands out its name.
	clientCertGracePeriod = 5 * time.Minute
	// actorCertMintTimeout bounds one actor certificate mint, which every
	// request for that actor waits on.
	actorCertMintTimeout = 30 * time.Second
)

// errNoClientCert is returned for a secret name the gateway does not hold.
var errNoClientCert = errors.New("no client certificate by that name")

// ClientCertificates holds the client certificates the gateway presents to
// origins, and serves them to Envoy over SDS by name.
type ClientCertificates struct {
	client ateapi.ControlClient
	// byName maps a clientCertName to its *clientCert.
	byName *cache.Expiring
	// actorCerts maps an actorID to its *clientCert until it is due for
	// renewal.
	actorCerts *cache.Expiring
	// mints lets concurrent requests for one actor share a mint.
	mints singleflight.Group
}

// actorID is an actor's name and UID. An actor deleted and created again
// under the same name has a new UID.
type actorID struct {
	ref resources.ActorRef
	uid string
}

func (id actorID) String() string {
	return id.ref.String() + "/" + id.uid
}

// clientCertName is a client certificate's SDS secret name:
// extproc.ClientCertNamePrefix and the hex SHA-256 of its PEM chain. A renewed
// certificate gets a new name, so it opens new upstream connections.
type clientCertName string

// clientCert is a certificate the gateway can present, under its SDS name.
type clientCert struct {
	name clientCertName
	// leafSHA256 is the digest of the leaf's DER, for binding actor JWTs.
	leafSHA256 []byte
	secret     *sdsmint.MintedCert
}

// NewClientCertificates returns an empty set that mints actor certificates
// through client.
func NewClientCertificates(client ateapi.ControlClient) *ClientCertificates {
	return &ClientCertificates{
		client:     client,
		byName:     cache.NewExpiring(),
		actorCerts: cache.NewExpiring(),
	}
}

// Certificate returns the certificate Envoy asks for by name, for the SDS
// server.
func (c *ClientCertificates) Certificate(_ context.Context, name string) (*sdsmint.MintedCert, error) {
	v, ok := c.byName.Get(clientCertName(name))
	if !ok {
		return nil, fmt.Errorf("%w: %q", errNoClientCert, name)
	}
	return v.(*clientCert).secret, nil
}

// forActor returns a certificate for the actor id names, minting one when
// there is none or it is due for renewal. The UID is the one the
// tunnel's worker certificate carries, so an actor recreated under the same
// name never gets the certificate minted for the one before it.
func (c *ClientCertificates) forActor(ctx context.Context, id actorID) (*clientCert, error) {
	if v, ok := c.actorCerts.Get(id); ok {
		return v.(*clientCert), nil
	}
	// The mint outlives the request that started it, so the other requests
	// waiting on it still get the certificate.
	ch := c.mints.DoChan(id.String(), func() (any, error) {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), actorCertMintTimeout)
		defer cancel()
		return c.mintActorCert(ctx, id)
	})
	select {
	case <-ctx.Done():
		return nil, status.FromContextError(ctx.Err()).Err()
	case res := <-ch:
		if res.Err != nil {
			return nil, res.Err
		}
		return res.Val.(*clientCert), nil
	}
}

// mintActorCert has ateapi sign a fresh key for id, unless a mint that just
// finished has already stored a certificate. ateapi refuses a UID that is not
// the actor's current one.
func (c *ClientCertificates) mintActorCert(ctx context.Context, id actorID) (*clientCert, error) {
	if v, ok := c.actorCerts.Get(id); ok {
		return v.(*clientCert), nil
	}
	ref := id.ref
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("generating a client certificate key: %w", err)
	}
	csr, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{}, key)
	if err != nil {
		return nil, fmt.Errorf("creating a certificate signing request: %w", err)
	}
	resp, err := c.client.MintActorCertificate(ctx, &ateapi.MintActorCertificateRequest{
		Actor:                     ref.ToObjectRef(),
		Options:                   &ateapi.MintActorCertificateRequest_Options{Uid: id.uid},
		CertificateSigningRequest: csr,
	})
	if err != nil {
		return nil, fmt.Errorf("minting a client certificate for %s: %w", ref, err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return nil, fmt.Errorf("encoding the client certificate key: %w", err)
	}
	cert, leaf, err := newClientCert(resp.GetActorCertificates(), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}))
	if err != nil {
		return nil, fmt.Errorf("client certificate minted for %s: %w", ref, err)
	}
	if !key.PublicKey.Equal(leaf.PublicKey) {
		return nil, fmt.Errorf("client certificate minted for %s does not certify the requested key", ref)
	}
	reuseFor := time.Until(leaf.NotAfter) - leaf.NotAfter.Sub(leaf.NotBefore)/3
	c.serve(cert, reuseFor)
	c.actorCerts.Set(id, cert, reuseFor)
	return cert, nil
}

// fromBundle returns the certificate in a credential provider's answer: a PEM
// private key and certificate chain, leaf first. It is served by name for
// clientCertGracePeriod after the last request that brought it.
func (c *ClientCertificates) fromBundle(bundle []byte) (*clientCert, error) {
	pair, err := tls.X509KeyPair(bundle, bundle)
	if err != nil {
		return nil, fmt.Errorf("parsing the client certificate: %w", err)
	}
	if err := checkEnvoyKey(pair.Leaf.PublicKey); err != nil {
		return nil, err
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(pair.PrivateKey)
	if err != nil {
		return nil, fmt.Errorf("encoding the client certificate key: %w", err)
	}
	cert, _, err := newClientCert(pair.Certificate, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}))
	if err != nil {
		return nil, err
	}
	c.serve(cert, 0)
	return cert, nil
}

// serve makes cert fetchable by name for clientCertGracePeriod longer than
// requests are given it, and has Envoy drop it by then.
func (c *ClientCertificates) serve(cert *clientCert, givenFor time.Duration) {
	ttl := min(givenFor+clientCertGracePeriod, time.Until(cert.secret.NotAfter))
	cert.secret.ServeUntil = time.Now().Add(ttl)
	c.byName.Set(cert.name, cert, ttl)
}

// checkEnvoyKey refuses the keys Envoy will not load. Envoy rejects them only
// when the secret arrives, which stalls every handshake for the name.
func checkEnvoyKey(pub any) error {
	switch k := pub.(type) {
	case *ecdsa.PublicKey:
		switch k.Curve {
		case elliptic.P256(), elliptic.P384(), elliptic.P521():
			return nil
		}
		return fmt.Errorf("client certificate uses curve %s; Envoy supports only P-256, P-384 and P-521", k.Curve.Params().Name)
	case *rsa.PublicKey:
		if k.N.BitLen() < 2048 {
			return fmt.Errorf("client certificate has a %d-bit RSA key; Envoy requires 2048 bits or more", k.N.BitLen())
		}
	}
	// Outside FIPS mode Envoy loads any other key type, such as Ed25519.
	return nil
}

// newClientCert names chain and pairs it with keyPEM. It refuses a leaf
// outside its validity period, which no origin would accept.
func newClientCert(chain [][]byte, keyPEM []byte) (*clientCert, *x509.Certificate, error) {
	if len(chain) == 0 {
		return nil, nil, errors.New("no certificate")
	}
	leaf, err := x509.ParseCertificate(chain[0])
	if err != nil {
		return nil, nil, fmt.Errorf("parsing the leaf certificate: %w", err)
	}
	if now := time.Now(); now.Before(leaf.NotBefore) || !now.Before(leaf.NotAfter) {
		return nil, nil, fmt.Errorf("client certificate is outside its validity period (%s..%s)",
			leaf.NotBefore.Format(time.RFC3339), leaf.NotAfter.Format(time.RFC3339))
	}
	var chainPEM bytes.Buffer
	for _, der := range chain {
		chainPEM.Write(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
	}
	name := sha256.Sum256(chainPEM.Bytes())
	leafSum := sha256.Sum256(chain[0])
	return &clientCert{
		name:       clientCertName(extproc.ClientCertNamePrefix + hex.EncodeToString(name[:])),
		leafSHA256: leafSum[:],
		secret: &sdsmint.MintedCert{
			CertChainPEM:  chainPEM.Bytes(),
			PrivateKeyPEM: keyPEM,
			NotAfter:      leaf.NotAfter,
			Serial:        leaf.SerialNumber.Text(16),
		},
	}, leaf, nil
}
