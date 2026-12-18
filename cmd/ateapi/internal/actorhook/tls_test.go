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

package actorhook

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"go.ate.dev/substrate/api/hook/v1"
	"go.ate.dev/substrate/pkg/proto/ateconfigpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

type noopHookServer struct {
	hook.UnimplementedAPIActorHookServer
}

func (noopHookServer) OnDeleteActor(context.Context, *hook.OnDeleteActorRequest) (*hook.OnDeleteActorResponse, error) {
	return &hook.OnDeleteActorResponse{}, nil
}

func TestBuildTargetTLSConfig(t *testing.T) {
	dir := t.TempDir()
	caPEM, serverCert, clientBundlePath, caFilePath := generateTestCerts(t, dir, "hook.ate-system.svc", "spiffe://cluster.local/ns/ate-system/sa/hook")
	_, _, untrustedClientBundlePath, _ := generateTestCerts(t, t.TempDir(), "hook.ate-system.svc", "spiffe://cluster.local/ns/ate-system/sa/hook")

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	t.Cleanup(func() { _ = lis.Close() })

	caPool := x509.NewCertPool()
	caPool.AppendCertsFromPEM(caPEM)
	grpcSrv := grpc.NewServer(grpc.Creds(credentials.NewTLS(&tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{serverCert},
		ClientCAs:    caPool,
		ClientAuth:   tls.RequireAndVerifyClientCert,
	})))
	hook.RegisterAPIActorHookServer(grpcSrv, noopHookServer{})
	go func() { _ = grpcSrv.Serve(lis) }()
	t.Cleanup(grpcSrv.Stop)

	addr := "tcp://" + lis.Addr().String()
	tests := []struct {
		name        string
		tlsCfg      *ateconfigpb.APIActorHookTLSConfig
		opts        TLSOptions
		wantInitErr bool
		wantRPCErr  bool
	}{
		{
			name: "mTLS with explicit bundles and DNS SAN succeeds",
			tlsCfg: &ateconfigpb.APIActorHookTLSConfig{
				CaBundleFile:         caFilePath,
				ClientCredBundleFile: clientBundlePath,
				ServerName:           "hook.ate-system.svc",
			},
		},
		{
			name: "mTLS with default fallback bundles and SPIFFE URI SAN succeeds",
			tlsCfg: &ateconfigpb.APIActorHookTLSConfig{
				ServerName: "spiffe://cluster.local/ns/ate-system/sa/hook",
			},
			opts: TLSOptions{
				DefaultCABundleFile:         caFilePath,
				DefaultClientCredBundleFile: clientBundlePath,
			},
		},
		{
			name: "mismatched DNS SAN fails handshake",
			tlsCfg: &ateconfigpb.APIActorHookTLSConfig{
				CaBundleFile:         caFilePath,
				ClientCredBundleFile: clientBundlePath,
				ServerName:           "wrong.ate-system.svc",
			},
			wantRPCErr: true,
		},
		{
			name: "mismatched SPIFFE URI SAN fails handshake",
			tlsCfg: &ateconfigpb.APIActorHookTLSConfig{
				CaBundleFile:         caFilePath,
				ClientCredBundleFile: clientBundlePath,
				ServerName:           "spiffe://cluster.local/ns/ate-system/sa/other",
			},
			wantRPCErr: true,
		},
		{
			name: "untrusted client cert rejected by mTLS server",
			tlsCfg: &ateconfigpb.APIActorHookTLSConfig{
				CaBundleFile:         caFilePath,
				ClientCredBundleFile: untrustedClientBundlePath,
				ServerName:           "hook.ate-system.svc",
			},
			wantRPCErr: true,
		},
		{
			name:        "missing CA bundle fails fast",
			tlsCfg:      &ateconfigpb.APIActorHookTLSConfig{ServerName: "hook.ate-system.svc"},
			opts:        TLSOptions{DefaultClientCredBundleFile: clientBundlePath},
			wantInitErr: true,
		},
		{
			name:        "missing client bundle fails fast",
			tlsCfg:      &ateconfigpb.APIActorHookTLSConfig{ServerName: "hook.ate-system.svc"},
			opts:        TLSOptions{DefaultCABundleFile: caFilePath},
			wantInitErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			creds, err := buildTransportCredentials(tc.tlsCfg, tc.opts)
			if (err != nil) != tc.wantInitErr {
				t.Fatalf("buildTransportCredentials() err = %v, wantInitErr %v", err, tc.wantInitErr)
			}
			if tc.wantInitErr {
				return
			}
			conn, err := grpc.NewClient(normalizeDialTarget(addr), grpc.WithTransportCredentials(creds))
			if err != nil {
				t.Fatalf("NewClient: %v", err)
			}
			defer conn.Close()

			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			_, err = hook.NewAPIActorHookClient(conn).OnDeleteActor(ctx, &hook.OnDeleteActorRequest{Atespace: "ns", Name: "a", Uid: "u"})
			if (err != nil) != tc.wantRPCErr {
				t.Fatalf("OnDeleteActor over TLS err = %v, wantRPCErr %v", err, tc.wantRPCErr)
			}
		})
	}
}

func TestBuildTargetTLSConfigReloadsOnRotation(t *testing.T) {
	dir1 := t.TempDir()
	dir2 := t.TempDir()
	caPEM1, serverCert1, clientBundle1, caFilePath := generateTestCerts(t, dir1, "hook.ate-system.svc", "")
	caPEM2, serverCert2, clientBundle2, _ := generateTestCerts(t, dir2, "hook.ate-system.svc", "")
	clientFilePath := filepath.Join(dir1, "active-client.pem")
	b1, err := os.ReadFile(clientBundle1)
	if err != nil {
		t.Fatalf("read client bundle 1: %v", err)
	}
	if err := os.WriteFile(clientFilePath, b1, 0o600); err != nil {
		t.Fatalf("write active client bundle: %v", err)
	}

	startServer := func(caPEM []byte, cert tls.Certificate) string {
		pool := x509.NewCertPool()
		pool.AppendCertsFromPEM(caPEM)
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("Listen: %v", err)
		}
		t.Cleanup(func() { _ = lis.Close() })
		srv := grpc.NewServer(grpc.Creds(credentials.NewTLS(&tls.Config{
			MinVersion:   tls.VersionTLS13,
			Certificates: []tls.Certificate{cert},
			ClientCAs:    pool,
			ClientAuth:   tls.RequireAndVerifyClientCert,
		})))
		hook.RegisterAPIActorHookServer(srv, noopHookServer{})
		go func() { _ = srv.Serve(lis) }()
		t.Cleanup(srv.Stop)
		return "tcp://" + lis.Addr().String()
	}

	addr1 := startServer(caPEM1, serverCert1)
	addr2 := startServer(caPEM2, serverCert2)

	creds, err := buildTransportCredentials(&ateconfigpb.APIActorHookTLSConfig{
		CaBundleFile:         caFilePath,
		ClientCredBundleFile: clientFilePath,
		ServerName:           "hook.ate-system.svc",
	}, TLSOptions{})
	if err != nil {
		t.Fatalf("buildTransportCredentials: %v", err)
	}

	dial := func(target string) error {
		conn, err := grpc.NewClient(normalizeDialTarget(target), grpc.WithTransportCredentials(creds))
		if err != nil {
			return err
		}
		defer conn.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_, err = hook.NewAPIActorHookClient(conn).OnDeleteActor(ctx, &hook.OnDeleteActorRequest{Atespace: "ns", Name: "a", Uid: "u"})
		return err
	}

	if err := dial(addr1); err != nil {
		t.Fatalf("initial server failed: %v", err)
	}
	if err := dial(addr2); err == nil {
		t.Fatal("expected rotated server to fail before bundle update")
	}

	b2, err := os.ReadFile(clientBundle2)
	if err != nil {
		t.Fatalf("read client bundle 2: %v", err)
	}
	if err := writeAtomic(caFilePath, caPEM2); err != nil {
		t.Fatalf("rotate caFile: %v", err)
	}
	if err := writeAtomic(clientFilePath, b2); err != nil {
		t.Fatalf("rotate clientFile: %v", err)
	}
	if err := dial(addr2); err != nil {
		t.Fatalf("rotated server failed after CA and client bundle update: %v", err)
	}
}

func writeAtomic(path string, data []byte) error {
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func generateTestCerts(t *testing.T, dir, dnsSAN, spiffeSAN string) (caPEM []byte, serverCert tls.Certificate, clientBundlePath, caFilePath string) {
	t.Helper()
	now := time.Now().Add(-time.Hour)

	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate CA key: %v", err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-ca"},
		NotBefore:             now,
		NotAfter:              now.Add(24 * time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create CA cert: %v", err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatalf("parse CA cert: %v", err)
	}
	caPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})
	caFilePath = filepath.Join(dir, "ca.pem")
	if err := os.WriteFile(caFilePath, caPEM, 0o600); err != nil {
		t.Fatalf("write CA cert: %v", err)
	}

	srvKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate server key: %v", err)
	}
	srvTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		NotBefore:    now,
		NotAfter:     now.Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:     []string{dnsSAN},
	}
	if spiffeSAN != "" {
		u, err := url.Parse(spiffeSAN)
		if err != nil {
			t.Fatalf("parse spiffe SAN: %v", err)
		}
		srvTmpl.URIs = []*url.URL{u}
	}
	srvDER, err := x509.CreateCertificate(rand.Reader, srvTmpl, caCert, &srvKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create server cert: %v", err)
	}
	srvKeyDER, err := x509.MarshalECPrivateKey(srvKey)
	if err != nil {
		t.Fatalf("marshal server key: %v", err)
	}
	serverCert, err = tls.X509KeyPair(
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srvDER}),
		pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: srvKeyDER}),
	)
	if err != nil {
		t.Fatalf("X509KeyPair: %v", err)
	}

	cliKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate client key: %v", err)
	}
	cliTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(3),
		NotBefore:    now,
		NotAfter:     now.Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	cliDER, err := x509.CreateCertificate(rand.Reader, cliTmpl, caCert, &cliKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create client cert: %v", err)
	}
	cliKeyDER, err := x509.MarshalPKCS8PrivateKey(cliKey)
	if err != nil {
		t.Fatalf("marshal client key: %v", err)
	}
	clientBundlePath = filepath.Join(dir, "client.pem")
	clientPEM := append(
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cliDER}),
		pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: cliKeyDER})...,
	)
	if err := os.WriteFile(clientBundlePath, clientPEM, 0o600); err != nil {
		t.Fatalf("write client bundle: %v", err)
	}

	return caPEM, serverCert, clientBundlePath, caFilePath
}
