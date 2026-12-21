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

package testenv

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"testing"
)

func TestGeneratePKI(t *testing.T) {
	t.Parallel()
	pki, err := generatePKI(t.TempDir())
	if err != nil {
		t.Fatalf("generatePKI: %v", err)
	}

	for _, keyPath := range []string{pki.servingKeyPath, pki.adminKeyPath, pki.saKeyPath} {
		info, err := os.Stat(keyPath)
		if err != nil {
			t.Fatalf("stat %s: %v", keyPath, err)
		}
		if got := info.Mode().Perm(); got != 0o600 {
			t.Errorf("%s mode = %o, want 600", keyPath, got)
		}
	}

	if _, err := tls.LoadX509KeyPair(pki.adminCertPath, pki.adminKeyPath); err != nil {
		t.Fatalf("load admin keypair: %v", err)
	}
	saPubPEM, err := os.ReadFile(pki.saPubPath)
	if err != nil {
		t.Fatalf("read SA public key: %v", err)
	}
	if block, _ := pem.Decode(saPubPEM); block == nil {
		t.Fatal("decode SA public key PEM")
	} else if _, err := x509.ParsePKIXPublicKey(block.Bytes); err != nil {
		t.Fatalf("parse SA public key: %v", err)
	}

	serverCert, err := tls.LoadX509KeyPair(pki.servingCertPath, pki.servingKeyPath)
	if err != nil {
		t.Fatalf("load serving keypair: %v", err)
	}
	caPEM, err := os.ReadFile(pki.caPath)
	if err != nil {
		t.Fatalf("read CA: %v", err)
	}
	clientCAs := x509.NewCertPool()
	if !clientCAs.AppendCertsFromPEM(caPEM) {
		t.Fatal("parse CA PEM")
	}

	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.TLS == nil || len(r.TLS.PeerCertificates) == 0 {
			http.Error(w, "missing client cert", http.StatusUnauthorized)
			return
		}
		leaf := r.TLS.PeerCertificates[0]
		if leaf.Subject.CommonName != "admin" || !slices.Equal(leaf.Subject.Organization, []string{"system:masters"}) {
			http.Error(w, fmt.Sprintf("unexpected subject: %+v", leaf.Subject), http.StatusForbidden)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	srv.TLS = &tls.Config{
		Certificates: []tls.Certificate{serverCert},
		ClientCAs:    clientCAs,
		ClientAuth:   tls.RequireAndVerifyClientCert,
		MinVersion:   tls.VersionTLS12,
	}
	srv.Config.ErrorLog = log.New(io.Discard, "", 0)
	srv.StartTLS()
	defer srv.Close()

	client, err := pki.httpClient()
	if err != nil {
		t.Fatalf("httpClient: %v", err)
	}
	resp, err := client.Get(srv.URL)
	if err != nil {
		t.Fatalf("mTLS GET: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("mTLS status = %d, body = %q", resp.StatusCode, string(body))
	}

	// another instance's PKI must fail mTLS (prevents cross-talk on port races)
	otherPKI, err := generatePKI(t.TempDir())
	if err != nil {
		t.Fatalf("second generatePKI: %v", err)
	}
	otherClient, err := otherPKI.httpClient()
	if err != nil {
		t.Fatalf("second httpClient: %v", err)
	}
	if resp, err := otherClient.Get(srv.URL); err == nil {
		_ = resp.Body.Close()
		t.Fatalf("cross-PKI GET unexpectedly succeeded with status %d", resp.StatusCode)
	}
}
