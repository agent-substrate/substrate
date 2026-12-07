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

package steps

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/tls"
	"crypto/x509"
	"maps"
	"slices"
	"testing"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"go.ate.dev/substrate/cmd/ate-setup/internal/config"
	"go.ate.dev/substrate/cmd/ate-setup/internal/kube"
	"go.ate.dev/substrate/internal/localca"
	"go.ate.dev/substrate/internal/localjwtauthority"
)

// ate-api-server requires both connection strings and its schema in the
// credential-bearing Secret.
func TestBuildAPIServerEnvVars(t *testing.T) {
	const readWriteDSN = "postgresql://readwrite@postgres/atepg"
	const ownerDSN = "postgresql://owner@postgres/atepg"

	got := buildAPIServerEnvVars(readWriteDSN, ownerDSN, "public")

	want := []string{"ATE_API_POSTGRES_OWNER_CONNECTION_STRING", "ATE_API_POSTGRES_READ_WRITE_CONNECTION_STRING", "ATE_API_POSTGRES_SCHEMA"}
	if keys := slices.Sorted(maps.Keys(got)); !slices.Equal(keys, want) {
		t.Errorf("keys = %v, want %v", keys, want)
	}
	if got["ATE_API_POSTGRES_READ_WRITE_CONNECTION_STRING"] != readWriteDSN || got["ATE_API_POSTGRES_OWNER_CONNECTION_STRING"] != ownerDSN {
		t.Errorf("unexpected PostgreSQL connections: %v", got)
	}
	if got["ATE_API_POSTGRES_SCHEMA"] != "public" {
		t.Errorf("ATE_API_POSTGRES_SCHEMA = %q, want %q", got["ATE_API_POSTGRES_SCHEMA"], "public")
	}
}

// The expected strings are the whole rendered file, so a regression shows up
// as a diff rather than as an apiserver that silently trusts the wrong issuer.
func TestBuildAuthenticationConfig(t *testing.T) {
	for _, tc := range []struct {
		name   string
		issuer string
		want   string
	}{
		{
			name:   "external issuer needs no discovery credentials",
			issuer: "https://container.googleapis.com/v1/projects/p/locations/l/clusters/c",
			want: "jwtProviders:\n" +
				"- audiences:\n" +
				"  - api.ate-system.svc\n" +
				"  issuer: https://container.googleapis.com/v1/projects/p/locations/l/clusters/c\n" +
				"  name: kubernetes",
		},
		{
			name:   "in-cluster issuer projects the service account CA and token",
			issuer: inClusterIssuer,
			want: "jwtProviders:\n" +
				"- audiences:\n" +
				"  - api.ate-system.svc\n" +
				"  certificateAuthorityFile: /var/run/secrets/kubernetes.io/serviceaccount/ca.crt\n" +
				"  discoveryTokenFile: /var/run/secrets/kubernetes.io/serviceaccount/token\n" +
				"  issuer: https://kubernetes.default.svc\n" +
				"  name: kubernetes",
		},
		{
			name:   "cluster.local form is treated as in-cluster too",
			issuer: inClusterIssuer + ".cluster.local",
			want: "jwtProviders:\n" +
				"- audiences:\n" +
				"  - api.ate-system.svc\n" +
				"  certificateAuthorityFile: /var/run/secrets/kubernetes.io/serviceaccount/ca.crt\n" +
				"  discoveryTokenFile: /var/run/secrets/kubernetes.io/serviceaccount/token\n" +
				"  issuer: https://kubernetes.default.svc.cluster.local\n" +
				"  name: kubernetes",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := buildAuthenticationConfig(tc.issuer)
			if err != nil {
				t.Fatalf("buildAuthenticationConfig(%q) error = %v", tc.issuer, err)
			}
			if got != tc.want {
				t.Errorf("buildAuthenticationConfig(%q) =\n%q\nwant\n%q", tc.issuer, got, tc.want)
			}
		})
	}
}

// The pool format is a contract with every component that reads these Secrets,
// and internal/localca is free to evolve its generation API underneath. Pinning
// the shape here — one named CA, marked active, with a usable root and the
// requested key type — turns a library change into a failing unit test rather
// than a cluster whose signers pick the wrong CA.
func TestNewCAPoolSecretData(t *testing.T) {
	for _, tc := range []struct {
		name    string
		id      string
		keyType localca.KeyType
		wantAlg x509.PublicKeyAlgorithm
	}{
		{"pod certificates", poolKeyID, localca.KeyTypeECDSAP384, x509.ECDSA},
		{"actor identity", poolKeyID, localca.KeyTypeECDSAP384, x509.ECDSA},
		{"egress mitm", poolKeyID, localca.KeyTypeECDSAP384, x509.ECDSA},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data, err := newCAPoolSecretData(tc.id, tc.keyType)
			if err != nil {
				t.Fatalf("newCAPoolSecretData() error = %v", err)
			}

			// The egress dataplanes mount tls.crt and tls.key from this
			// Secret non-optionally, so dropping either one wedges their
			// pods in ContainerCreating rather than failing anything here.
			wantKeys := []string{"pool", corev1.TLSCertKey, corev1.TLSPrivateKeyKey}
			if diff := cmp.Diff(wantKeys, slices.Sorted(maps.Keys(data))); diff != "" {
				t.Errorf("secret keys differ (-want +got):\n%s", diff)
			}
			if _, err := tls.X509KeyPair(data[corev1.TLSCertKey], data[corev1.TLSPrivateKeyKey]); err != nil {
				t.Errorf("tls.X509KeyPair() error = %v, want the CA certificate and key to form a usable pair", err)
			}

			pool, err := localca.Unmarshal(data["pool"])
			if err != nil {
				t.Fatalf("Unmarshal() error = %v", err)
			}
			if len(pool.CAs) != 1 {
				t.Fatalf("pool holds %d CAs, want 1", len(pool.CAs))
			}
			if pool.CAs[0].ID != tc.id {
				t.Errorf("CA ID = %q, want %q", pool.CAs[0].ID, tc.id)
			}
			// Without this the pool signs with its first CA only as a
			// backwards-compatibility fallback.
			if pool.ActiveForSigning != tc.id {
				t.Errorf("ActiveForSigning = %q, want %q", pool.ActiveForSigning, tc.id)
			}

			root := pool.CAs[0].RootCertificate
			if root == nil {
				t.Fatal("CA has no root certificate")
			}
			if root.PublicKeyAlgorithm != tc.wantAlg {
				t.Errorf("root key algorithm = %v, want %v", root.PublicKeyAlgorithm, tc.wantAlg)
			}
			if !root.IsCA {
				t.Error("root certificate is not a CA")
			}
			if got := root.NotAfter.Sub(root.NotBefore); got != caValidity {
				t.Errorf("root validity = %v, want %v", got, caValidity)
			}
		})
	}
}

// Every CA pool ate-setup creates uses P-384. External relying parties trust
// the actor identity root, and many accept ECDSA but not Ed25519.
func TestCreateCAPoolSecretsUseP384(t *testing.T) {
	ctx := t.Context()
	e := &Env{Cfg: &config.Config{}, Kube: fakeKube(t, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: NamespacePodCert}})}
	if err := e.CreateActorIDCAPoolSecret(ctx); err != nil {
		t.Fatalf("CreateActorIDCAPoolSecret() error = %v", err)
	}
	if err := e.CreateEgressMITMCAPoolSecret(ctx); err != nil {
		t.Fatalf("CreateEgressMITMCAPoolSecret() error = %v", err)
	}
	if err := e.CreatePodCertificateControllerCAs(ctx); err != nil {
		t.Fatalf("CreatePodCertificateControllerCAs() error = %v", err)
	}
	for _, tc := range []struct{ namespace, name string }{
		{e.Namespace(), SecretActorIDCAPool},
		{e.Namespace(), SecretEgressMITMCAPool},
		{NamespacePodCert, SecretServiceDNSCA},
		{NamespacePodCert, SecretPodIdentityCA},
		{NamespacePodCert, SecretPostgresCA},
	} {
		t.Run(tc.name, func(t *testing.T) {
			secret, err := e.Kube.Typed.CoreV1().Secrets(tc.namespace).Get(ctx, tc.name, metav1.GetOptions{})
			if err != nil {
				t.Fatalf("Get(%s/%s) error = %v", tc.namespace, tc.name, err)
			}
			pool, err := localca.Unmarshal(secret.Data["pool"])
			if err != nil {
				t.Fatalf("Unmarshal() error = %v", err)
			}
			pub, ok := pool.CAs[0].RootCertificate.PublicKey.(*ecdsa.PublicKey)
			if !ok {
				t.Fatalf("root public key = %T, want *ecdsa.PublicKey", pool.CAs[0].RootCertificate.PublicKey)
			}
			if pub.Curve != elliptic.P384() {
				t.Errorf("root curve = %s, want P-384", pub.Curve.Params().Name)
			}
		})
	}
}

func TestNewJWTPoolSecretData(t *testing.T) {
	for _, alg := range []string{"ES256", "RS256"} {
		t.Run(alg, func(t *testing.T) {
			data, err := newJWTPoolSecretData(alg)
			if err != nil {
				t.Fatalf("newJWTPoolSecretData() error = %v", err)
			}
			if diff := cmp.Diff([]string{"pool"}, slices.Sorted(maps.Keys(data))); diff != "" {
				t.Errorf("secret keys differ (-want +got):\n%s", diff)
			}

			pool, err := localjwtauthority.Unmarshal(data["pool"])
			if err != nil {
				t.Fatalf("Unmarshal() error = %v", err)
			}
			if len(pool.Authorities) != 1 {
				t.Fatalf("pool has %d authorities, want 1", len(pool.Authorities))
			}
			authority := pool.Authorities[0]
			if authority.Algorithm != alg {
				t.Errorf("Algorithm = %q, want %q", authority.Algorithm, alg)
			}
			thumbprint, err := localjwtauthority.Thumbprint(authority.SigningKey.Public())
			if err != nil {
				t.Fatalf("Thumbprint() error = %v", err)
			}
			if authority.ID != thumbprint || pool.ActiveForSigning != thumbprint {
				t.Errorf("key ID %q, active %q; want both to be the thumbprint %q", authority.ID, pool.ActiveForSigning, thumbprint)
			}
		})
	}
}

// An existing install must gain the dedicated PostgreSQL CA without rotating
// the signer pools it already uses.
func TestEnsurePodCertificateCAs(t *testing.T) {
	e := &Env{Kube: fakeKube(t, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: NamespacePodCert}})}
	if err := e.CreatePodCertificateControllerCAs(t.Context()); err != nil {
		t.Fatal(err)
	}
	before, err := e.Kube.Typed.CoreV1().Secrets(NamespacePodCert).Get(t.Context(), SecretServiceDNSCA, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Kube.Typed.CoreV1().Secrets(NamespacePodCert).Delete(t.Context(), SecretPostgresCA, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := e.EnsurePodCertificateCAs(t.Context()); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{SecretServiceDNSCA, SecretPodIdentityCA, SecretPostgresCA} {
		secret, err := e.Kube.Typed.CoreV1().Secrets(NamespacePodCert).Get(t.Context(), name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if name == SecretServiceDNSCA && !bytes.Equal(secret.Data["pool"], before.Data["pool"]) {
			t.Fatal("existing service DNS CA rotated")
		}
		pool, err := localca.Unmarshal(secret.Data["pool"])
		if err != nil {
			t.Fatal(err)
		}
		if _, err := pool.TrustAnchors(); err != nil {
			t.Fatal(err)
		}
	}
}

// TestCreateJWTPoolKeepsExistingPool checks that an existing pool Secret is
// left as it is, including a "jwks" key that earlier versions wrote.
func TestCreateJWTPoolKeepsExistingPool(t *testing.T) {
	poolBytes, _, err := localjwtauthority.GeneratePool("ES256", "")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		data map[string][]byte
	}{
		{"pool", map[string][]byte{"pool": poolBytes}},
		{"pool with a stale jwks", map[string][]byte{"pool": poolBytes, "jwks": []byte(`{"keys":[]}`)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			kc := fake.NewSimpleClientset(&corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Namespace: "ate-system", Name: SecretActorIDJWTPool},
				Data:       tc.data,
			})
			updates := 0
			kc.PrependReactor("update", "secrets", func(k8stesting.Action) (bool, runtime.Object, error) {
				updates++
				return false, nil, nil
			})
			e := &Env{Kube: &kube.Client{Typed: kc}}
			if err := e.createJWTPool(context.Background(), "ate-system", SecretActorIDJWTPool); err != nil {
				t.Fatalf("createJWTPool: %v", err)
			}
			got, err := kc.CoreV1().Secrets("ate-system").Get(context.Background(), SecretActorIDJWTPool, metav1.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(tc.data, got.Data); diff != "" {
				t.Errorf("secret data differs (-want +got):\n%s", diff)
			}
			if updates != 0 {
				t.Errorf("updates = %d, want 0", updates)
			}
		})
	}
}
