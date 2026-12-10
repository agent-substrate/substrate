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

package postgressigner

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"slices"
	"testing"
	"time"

	"go.ate.dev/substrate/cmd/podcertcontroller/internal/podcertificate"
	"go.ate.dev/substrate/internal/installdefaults"
	"go.ate.dev/substrate/internal/localca"
	"go.ate.dev/substrate/pkg/postgressetup"
	certsv1beta1 "k8s.io/api/certificates/v1beta1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"
)

func TestMakeCert(t *testing.T) {
	for _, tc := range []struct {
		name                              string
		serviceAccount                    string
		namespace                         string
		mutate                            func(*certsv1beta1.PodCertificateRequest)
		wantDenied, wantError, failUpdate bool
		lifetime                          time.Duration
		wantUsername                      string
		additionalClients                 []Client
	}{
		{name: "runtime login", lifetime: 24 * time.Hour},
		{name: "owner login", lifetime: 24 * time.Hour, wantUsername: postgressetup.OwnerUser, mutate: func(p *certsv1beta1.PodCertificateRequest) {
			p.Spec.UnverifiedUserAnnotations[UsernameAnnotation] = postgressetup.OwnerUser
		}},
		{name: "relocated runtime login", namespace: "team-a-substrate", lifetime: 24 * time.Hour, mutate: func(p *certsv1beta1.PodCertificateRequest) {
			p.Namespace = "team-a-substrate"
		}},
		{name: "relocated owner login", namespace: "team-a-substrate", lifetime: 24 * time.Hour, wantUsername: postgressetup.OwnerUser, mutate: func(p *certsv1beta1.PodCertificateRequest) {
			p.Namespace = "team-a-substrate"
			p.Spec.UnverifiedUserAnnotations[UsernameAnnotation] = postgressetup.OwnerUser
		}},
		{name: "additional client", lifetime: 24 * time.Hour, wantUsername: "application_user", additionalClients: []Client{{Namespace: "application", ServiceAccount: "controller", Usernames: []string{"application_user"}}}, mutate: func(p *certsv1beta1.PodCertificateRequest) {
			p.Namespace = "application"
			p.Spec.ServiceAccountName = "controller"
			p.Spec.UnverifiedUserAnnotations[UsernameAnnotation] = "application_user"
		}},
		{name: "additional usernames for the default client", lifetime: 24 * time.Hour, wantUsername: "extra_user", additionalClients: []Client{{Namespace: "ate-system", ServiceAccount: "ate-api-server", Usernames: []string{"extra_user"}}}, mutate: func(p *certsv1beta1.PodCertificateRequest) {
			p.Spec.UnverifiedUserAnnotations[UsernameAnnotation] = "extra_user"
		}},
		{name: "repeated additional clients", lifetime: 24 * time.Hour, wantUsername: "second_user", additionalClients: []Client{{Namespace: "application", ServiceAccount: "controller", Usernames: []string{"first_user"}}, {Namespace: "application", ServiceAccount: "controller", Usernames: []string{"second_user"}}}, mutate: func(p *certsv1beta1.PodCertificateRequest) {
			p.Namespace = "application"
			p.Spec.ServiceAccountName = "controller"
			p.Spec.UnverifiedUserAnnotations[UsernameAnnotation] = "second_user"
		}},
		{name: "default namespace denied after relocation", namespace: "team-a-substrate", wantDenied: true},
		{name: "wrong service account after relocation", namespace: "team-a-substrate", wantDenied: true, mutate: func(p *certsv1beta1.PodCertificateRequest) {
			p.Namespace = "team-a-substrate"
			p.Spec.ServiceAccountName = "default"
		}},
		{name: "prefixed service account", serviceAccount: "test-ate-api-server", lifetime: 24 * time.Hour, mutate: func(p *certsv1beta1.PodCertificateRequest) {
			p.Spec.ServiceAccountName = "test-ate-api-server"
		}},
		{name: "default account denied with prefixed configuration", serviceAccount: "test-ate-api-server", wantDenied: true},
		{name: "prefixed account denied in wrong namespace", serviceAccount: "test-ate-api-server", wantDenied: true, mutate: func(p *certsv1beta1.PodCertificateRequest) {
			p.Spec.ServiceAccountName = "test-ate-api-server"
			p.Namespace = "other"
		}},
		{name: "missing username", wantDenied: true, mutate: func(p *certsv1beta1.PodCertificateRequest) { p.Spec.UnverifiedUserAnnotations = nil }},
		{name: "administrator username", wantDenied: true, mutate: func(p *certsv1beta1.PodCertificateRequest) {
			p.Spec.UnverifiedUserAnnotations[UsernameAnnotation] = "postgres"
		}},
		{name: "unknown username", wantDenied: true, mutate: func(p *certsv1beta1.PodCertificateRequest) {
			p.Spec.UnverifiedUserAnnotations[UsernameAnnotation] = "other"
		}},
		{name: "unknown annotation", wantDenied: true, mutate: func(p *certsv1beta1.PodCertificateRequest) {
			p.Spec.UnverifiedUserAnnotations["other.example/username"] = postgressetup.OwnerUser
		}},
		{name: "denial status update error", wantError: true, failUpdate: true, mutate: func(p *certsv1beta1.PodCertificateRequest) { p.Spec.UnverifiedUserAnnotations = nil }},
		{name: "short lifetime", lifetime: time.Hour, mutate: func(p *certsv1beta1.PodCertificateRequest) {
			p.Spec.MaxExpirationSeconds = ptr.To(int32(3600))
		}},
		{name: "capped lifetime", lifetime: 24 * time.Hour, mutate: func(p *certsv1beta1.PodCertificateRequest) {
			p.Spec.MaxExpirationSeconds = ptr.To(int32(7 * 86400))
		}},
		{name: "default lifetime", lifetime: 24 * time.Hour, mutate: func(p *certsv1beta1.PodCertificateRequest) { p.Spec.MaxExpirationSeconds = nil }},
		{name: "wrong namespace", wantDenied: true, mutate: func(p *certsv1beta1.PodCertificateRequest) {
			p.Namespace = "other"
		}},
		{name: "wrong service account", wantDenied: true, mutate: func(p *certsv1beta1.PodCertificateRequest) {
			p.Spec.ServiceAccountName = "atelet"
		}},
		{name: "owner from wrong namespace", wantDenied: true, mutate: func(p *certsv1beta1.PodCertificateRequest) {
			p.Namespace = "other"
			p.Spec.UnverifiedUserAnnotations[UsernameAnnotation] = postgressetup.OwnerUser
		}},
		{name: "owner from wrong service account", wantDenied: true, mutate: func(p *certsv1beta1.PodCertificateRequest) {
			p.Spec.ServiceAccountName = "default"
			p.Spec.UnverifiedUserAnnotations[UsernameAnnotation] = postgressetup.OwnerUser
		}},
		{name: "wrong signer", wantError: true, mutate: func(p *certsv1beta1.PodCertificateRequest) {
			p.Spec.SignerName = "podidentity.podcert.ate.dev/identity"
		}},
		{name: "invalid key", wantError: true, mutate: func(p *certsv1beta1.PodCertificateRequest) {
			p.Spec.StubPKCS10Request = []byte("invalid")
		}},
		{name: "invalid lifetime", wantError: true, mutate: func(p *certsv1beta1.PodCertificateRequest) {
			p.Spec.MaxExpirationSeconds = ptr.To(int32(0))
		}},
		{name: "status update error", wantError: true, failUpdate: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ca, err := localca.GenerateCA("postgres-test", localca.KeyTypeED25519, 365*24*time.Hour)
			if err != nil {
				t.Fatal(err)
			}
			public, private, err := ed25519.GenerateKey(rand.Reader)
			if err != nil {
				t.Fatal(err)
			}
			// Requester-supplied subject and extensions must never control the login.
			csr, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{Subject: pkix.Name{CommonName: "attacker"}, DNSNames: []string{"attacker"}}, private)
			if err != nil {
				t.Fatal(err)
			}
			pcr := &certsv1beta1.PodCertificateRequest{ObjectMeta: metav1.ObjectMeta{Namespace: "ate-system", Name: "req-1"}, Spec: certsv1beta1.PodCertificateRequestSpec{SignerName: Name, PodName: "api-1", PodUID: "pod-1", ServiceAccountName: "ate-api-server", MaxExpirationSeconds: ptr.To(int32(86400)), StubPKCS10Request: csr, UnverifiedUserAnnotations: map[string]string{UsernameAnnotation: postgressetup.ReadWriteUser}}}
			if tc.mutate != nil {
				tc.mutate(pcr)
			}
			kc := fake.NewSimpleClientset(pcr)
			kc.Resources = []*metav1.APIResourceList{{GroupVersion: "certificates.k8s.io/v1beta1", APIResources: []metav1.APIResource{{Name: "podcertificaterequests"}}}}
			client, err := podcertificate.NewClient(kc)
			if err != nil {
				t.Fatal(err)
			}
			if tc.failUpdate {
				kc.PrependReactor("update", "podcertificaterequests", func(k8stesting.Action) (bool, runtime.Object, error) { return true, nil, errors.New("update failed") })
			}
			namespace := tc.namespace
			if namespace == "" {
				namespace = installdefaults.SystemNamespace
			}
			serviceAccount := tc.serviceAccount
			if serviceAccount == "" {
				serviceAccount = "ate-api-server"
			}
			impl := NewImpl(namespace, serviceAccount, &localca.ConcretePool{CAs: []*localca.CA{ca}}, client, tc.additionalClients...)
			err = impl.MakeCert(t.Context(), pcr)

			if (err != nil) != tc.wantError {
				t.Fatalf("MakeCert error = %v, wantError %v", err, tc.wantError)
			}
			got, err := kc.CertificatesV1beta1().PodCertificateRequests(pcr.Namespace).Get(t.Context(), pcr.Name, metav1.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if tc.wantError {
				if got.Status.CertificateChain != "" || len(got.Status.Conditions) != 0 {
					t.Fatal("failed request received certificate or status")
				}
				return
			}
			condition := certsv1beta1.PodCertificateRequestConditionTypeIssued
			if tc.wantDenied {
				condition = certsv1beta1.PodCertificateRequestConditionTypeDenied
			}
			if len(got.Status.Conditions) != 1 || got.Status.Conditions[0].Type != condition || got.Status.Conditions[0].Status != metav1.ConditionTrue {
				t.Fatalf("unexpected conditions: %+v", got.Status.Conditions)
			}
			if tc.wantDenied {
				if got.Status.CertificateChain != "" {
					t.Fatal("unauthorized pod received certificate")
				}
				return
			}
			block, _ := pem.Decode([]byte(got.Status.CertificateChain))
			if block == nil {
				t.Fatal("missing certificate")
			}
			leaf, err := x509.ParseCertificate(block.Bytes)
			if err != nil {
				t.Fatal(err)
			}
			roots := x509.NewCertPool()
			roots.AddCert(ca.RootCertificate)
			if _, err := leaf.Verify(x509.VerifyOptions{Roots: roots, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}); err != nil {
				t.Fatal(err)
			}
			wantUsername := tc.wantUsername
			if wantUsername == "" {
				wantUsername = postgressetup.ReadWriteUser
			}
			if leaf.Subject.CommonName != wantUsername || !slices.Equal(leaf.ExtKeyUsage, []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}) || len(leaf.DNSNames) != 0 || len(leaf.URIs) != 0 {
				t.Fatalf("unexpected certificate identity/usages: %+v", leaf)
			}
			if !leaf.PublicKey.(ed25519.PublicKey).Equal(public) {
				t.Fatal("certificate has wrong public key")
			}
			if leaf.NotAfter.Sub(leaf.NotBefore) != tc.lifetime {
				t.Fatalf("lifetime = %v, want %v", leaf.NotAfter.Sub(leaf.NotBefore), tc.lifetime)
			}
			if got.Status.NotBefore == nil || got.Status.NotAfter == nil || got.Status.BeginRefreshAt == nil || !got.Status.NotBefore.Time.Truncate(time.Second).Equal(leaf.NotBefore) || !got.Status.NotAfter.Time.Truncate(time.Second).Equal(leaf.NotAfter) || !got.Status.BeginRefreshAt.Time.Truncate(time.Second).Equal(leaf.NotAfter.Add(-30*time.Minute)) {
				t.Fatalf("incorrect refresh times: %+v", got.Status)
			}
		})
	}
}

func TestParseClient(t *testing.T) {
	client, err := ParseClient("application/controller=owner_user,runtime_user")
	if err != nil {
		t.Fatal(err)
	}
	if client.Namespace != "application" || client.ServiceAccount != "controller" || !slices.Equal(client.Usernames, []string{"owner_user", "runtime_user"}) {
		t.Fatalf("unexpected client: %+v", client)
	}
	for _, value := range []string{"", "application", "application/controller", "/controller=user", "application/=user", "application/controller=", "application/controller=user,postgres", "application/controller=" + postgressetup.OwnerUser, "application/controller=" + postgressetup.ReadWriteUser} {
		if _, err := ParseClient(value); err == nil {
			t.Errorf("ParseClient(%q) succeeded", value)
		}
	}
}

func TestDesiredClusterTrustBundles(t *testing.T) {
	pool := &localca.ConcretePool{}
	for _, id := range []string{"old", "new"} {
		ca, err := localca.GenerateCA(id, localca.KeyTypeED25519, 365*24*time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		pool.CAs = append(pool.CAs, ca)
	}
	impl := NewImpl(installdefaults.SystemNamespace, "ate-api-server", pool, nil)
	bundles, err := impl.DesiredClusterTrustBundles()
	if err != nil {
		t.Fatal(err)
	}
	if impl.SignerName() != Name || len(bundles) != 1 {
		t.Fatalf("unexpected signer/bundles: %v", bundles)
	}
	bundle := bundles[0]
	if bundle.Name != CTBPrefix+"primary-bundle" || bundle.Spec.SignerName != Name || bundle.Labels["podcert.ate.dev/canarying"] != "live" {
		t.Fatalf("incorrect trust bundle: %+v", bundle)
	}
	want := ""
	for _, ca := range pool.CAs {
		want += string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: ca.RootCertificate.Raw}))
	}
	if bundle.Spec.TrustBundle != want {
		t.Fatal("trust bundle does not contain both roots")
	}
}
