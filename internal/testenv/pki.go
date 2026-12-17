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
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"time"
)

type certBundle struct {
	caPEM           []byte
	caPath          string
	servingCertPath string
	servingKeyPath  string
	adminCertPEM    []byte
	adminKeyPEM     []byte
	adminCertPath   string
	adminKeyPath    string
	saPubPath       string
	saKeyPath       string
}

func generatePKI(certDir string) (*certBundle, error) {
	ca, caKey, caPEM, err := newCA("testenv-ca")
	if err != nil {
		return nil, fmt.Errorf("CA: %w", err)
	}
	servingCertPEM, servingKeyPEM, err := issueCert(ca, caKey, &x509.Certificate{
		Subject:     pkix.Name{CommonName: "testenv-server"},
		DNSNames:    []string{"localhost"},
		IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1), net.IPv6loopback},
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	})
	if err != nil {
		return nil, fmt.Errorf("serving cert: %w", err)
	}
	adminCertPEM, adminKeyPEM, err := issueCert(ca, caKey, &x509.Certificate{
		Subject: pkix.Name{
			CommonName:   "admin",
			Organization: []string{"system:masters"},
		},
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	})
	if err != nil {
		return nil, fmt.Errorf("admin client cert: %w", err)
	}

	saKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("service account key: %w", err)
	}
	saPubDER, err := x509.MarshalPKIXPublicKey(&saKey.PublicKey)
	if err != nil {
		return nil, fmt.Errorf("marshal service account public key: %w", err)
	}
	saPubPEM := pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: saPubDER})
	saKeyPEM, err := marshalPrivateKeyPEM(saKey)
	if err != nil {
		return nil, fmt.Errorf("marshal service account private key: %w", err)
	}

	p := &certBundle{
		caPEM:           caPEM,
		caPath:          filepath.Join(certDir, "ca.crt"),
		servingCertPath: filepath.Join(certDir, "serving.crt"),
		servingKeyPath:  filepath.Join(certDir, "serving.key"),
		adminCertPEM:    adminCertPEM,
		adminKeyPEM:     adminKeyPEM,
		adminCertPath:   filepath.Join(certDir, "admin.crt"),
		adminKeyPath:    filepath.Join(certDir, "admin.key"),
		saPubPath:       filepath.Join(certDir, "sa-signer.pub"),
		saKeyPath:       filepath.Join(certDir, "sa-signer.key"),
	}
	for _, f := range []struct {
		path string
		data []byte
		perm os.FileMode
	}{
		{p.caPath, caPEM, 0o644},
		{p.servingCertPath, servingCertPEM, 0o644},
		{p.servingKeyPath, servingKeyPEM, 0o600},
		{p.adminCertPath, adminCertPEM, 0o644},
		{p.adminKeyPath, adminKeyPEM, 0o600},
		{p.saPubPath, saPubPEM, 0o644},
		{p.saKeyPath, saKeyPEM, 0o600},
	} {
		if err := os.WriteFile(f.path, f.data, f.perm); err != nil {
			return nil, fmt.Errorf("write %q: %w", f.path, err)
		}
	}
	return p, nil
}

// httpClient returns an mTLS client for etcd /health and RBAC-authenticated
// kube-apiserver readiness probes.
func (p *certBundle) httpClient() (*http.Client, error) {
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(p.caPEM) {
		return nil, errors.New("invalid CA PEM")
	}
	cert, err := tls.X509KeyPair(p.adminCertPEM, p.adminKeyPEM)
	if err != nil {
		return nil, err
	}
	return &http.Client{
		Transport: &http.Transport{
			DisableKeepAlives: true,
			TLSClientConfig: &tls.Config{
				RootCAs:      roots,
				Certificates: []tls.Certificate{cert},
				MinVersion:   tls.VersionTLS12,
			},
		},
		Timeout: 2 * time.Second,
	}, nil
}

func newCA(commonName string) (*x509.Certificate, *ecdsa.PrivateKey, []byte, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, nil, err
	}
	now := time.Now()
	tmpl := &x509.Certificate{
		Subject:               pkix.Name{CommonName: commonName},
		NotBefore:             now.Add(-time.Minute),
		NotAfter:              now.Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		return nil, nil, nil, err
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, nil, nil, err
	}
	return cert, key, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), nil
}

func issueCert(ca *x509.Certificate, caKey *ecdsa.PrivateKey, tmpl *x509.Certificate) ([]byte, []byte, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, err
	}
	now := time.Now()
	leaf := *tmpl
	leaf.NotBefore = now.Add(-time.Minute)
	leaf.NotAfter = now.Add(24 * time.Hour)
	leaf.KeyUsage = x509.KeyUsageDigitalSignature
	leaf.BasicConstraintsValid = true

	der, err := x509.CreateCertificate(rand.Reader, &leaf, ca, &key.PublicKey, caKey)
	if err != nil {
		return nil, nil, err
	}
	keyPEM, err := marshalPrivateKeyPEM(key)
	if err != nil {
		return nil, nil, err
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), keyPEM, nil
}

func marshalPrivateKeyPEM(key *ecdsa.PrivateKey) ([]byte, error) {
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return nil, err
	}
	return pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), nil
}
