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

package main

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"log/slog"
	"math/big"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestConnectStoreRequiresPostgresReadWriteConnectionString(t *testing.T) {
	oldDSN := *postgresReadWriteConnectionString
	t.Cleanup(func() {
		*postgresReadWriteConnectionString = oldDSN
	})
	*postgresReadWriteConnectionString = ""

	_, err := connectStore(context.Background())
	if err == nil || !strings.Contains(err.Error(), "--postgres-read-write-connection-string is required") {
		t.Fatalf("connectStore() error = %v, want missing-connection-string error", err)
	}
}

func TestLoadFlagsFromEnvResolvesPostgresSourcesOnce(t *testing.T) {
	oldRuntime, oldDDL := *postgresReadWriteConnectionString, *postgresOwnerConnectionString
	oldRuntimeRole, oldDDLRole := *postgresReadWriteRole, *postgresOwnerRole
	t.Cleanup(func() {
		*postgresReadWriteConnectionString = oldRuntime
		*postgresOwnerConnectionString = oldDDL
		*postgresReadWriteRole = oldRuntimeRole
		*postgresOwnerRole = oldDDLRole
	})
	*postgresReadWriteConnectionString = "@env"
	*postgresOwnerConnectionString = "@env"
	*postgresReadWriteRole = "@env"
	*postgresOwnerRole = "@env"
	t.Setenv("ATE_API_POSTGRES_READ_WRITE_CONNECTION_STRING", "runtime-a")
	t.Setenv("ATE_API_POSTGRES_OWNER_CONNECTION_STRING", "ddl-a")
	t.Setenv("ATE_API_POSTGRES_READ_WRITE_ROLE", "runtime-role")
	t.Setenv("ATE_API_POSTGRES_OWNER_ROLE", "ddl-role")

	if err := loadFlagsFromEnv(); err != nil {
		t.Fatal(err)
	}
	if *postgresReadWriteConnectionString != "runtime-a" || *postgresOwnerConnectionString != "ddl-a" ||
		*postgresReadWriteRole != "runtime-role" || *postgresOwnerRole != "ddl-role" {
		t.Fatalf("resolved values = %q, %q, %q, %q", *postgresReadWriteConnectionString, *postgresOwnerConnectionString, *postgresReadWriteRole, *postgresOwnerRole)
	}
	t.Setenv("ATE_API_POSTGRES_READ_WRITE_CONNECTION_STRING", "runtime-b")
	t.Setenv("ATE_API_POSTGRES_OWNER_CONNECTION_STRING", "ddl-b")
	if err := loadFlagsFromEnv(); err != nil {
		t.Fatal(err)
	}
	if *postgresReadWriteConnectionString != "runtime-a" || *postgresOwnerConnectionString != "ddl-a" {
		t.Fatal("environment-backed connection strings changed after startup resolution")
	}
}

func TestLoadFlagsFromEnvPoolMaxConns(t *testing.T) {
	old := *postgresPoolMaxConns
	t.Cleanup(func() { *postgresPoolMaxConns = old })
	t.Setenv("ATE_API_POSTGRES_POOL_MAX_CONNS", "20")
	if err := loadFlagsFromEnv(); err != nil {
		t.Fatal(err)
	}
	if *postgresPoolMaxConns != 20 {
		t.Fatalf("pool max connections = %d, want 20", *postgresPoolMaxConns)
	}
	t.Setenv("ATE_API_POSTGRES_POOL_MAX_CONNS", "invalid")
	if err := loadFlagsFromEnv(); err == nil || !strings.Contains(err.Error(), "ATE_API_POSTGRES_POOL_MAX_CONNS must be a positive integer") {
		t.Fatalf("loadFlagsFromEnv() error = %v, want pool-size validation", err)
	}
}

func TestValidateActorJWTIssuer(t *testing.T) {
	for _, tt := range []struct {
		issuer  string
		wantErr bool
	}{
		{issuer: "", wantErr: true},
		{issuer: "http://idp.example.com", wantErr: true},
		{issuer: "https://idp.ate-system.svc"},
		{issuer: "https://idp.example.com/prod"},
		{issuer: "https:///prod", wantErr: true},
		{issuer: "https://user@idp.example.com", wantErr: true},
		{issuer: "https://idp.example.com?env=prod", wantErr: true},
		{issuer: "https://idp.example.com#prod", wantErr: true},
	} {
		err := validateActorJWTIssuer(tt.issuer)
		if gotErr := err != nil; gotErr != tt.wantErr {
			t.Errorf("validateActorJWTIssuer(%q) = %v, want error %t", tt.issuer, err, tt.wantErr)
		}
	}
}

func TestLoadFlagsFromEnvActorJWTIssuer(t *testing.T) {
	old := *actorJWTIssuer
	t.Cleanup(func() { *actorJWTIssuer = old })
	*actorJWTIssuer = "@env"
	t.Setenv("ATE_API_ACTOR_JWT_ISSUER", "https://idp.example.com")

	if err := loadFlagsFromEnv(); err != nil {
		t.Fatal(err)
	}
	if *actorJWTIssuer != "https://idp.example.com" {
		t.Errorf("--actor-jwt-issuer = %q, want %q", *actorJWTIssuer, "https://idp.example.com")
	}
}

func TestLoadFlagsFromEnvSnapshotLocation(t *testing.T) {
	old := *snapshotLocation
	t.Cleanup(func() { *snapshotLocation = old })
	*snapshotLocation = "@env"
	t.Setenv("ATE_API_SNAPSHOT_LOCATION", "gs://ate-snapshots/prefix/")

	if err := loadFlagsFromEnv(); err != nil {
		t.Fatal(err)
	}
	if *snapshotLocation != "gs://ate-snapshots/prefix/" {
		t.Errorf("--snapshot-location = %q, want %q", *snapshotLocation, "gs://ate-snapshots/prefix/")
	}
}

func TestPostgresConnectionAttrNeverLogsThePassword(t *testing.T) {
	const password = "hunter2-very-secret"
	render := func(connString string) string {
		var buf bytes.Buffer
		slog.New(slog.NewJSONHandler(&buf, nil)).LogAttrs(context.Background(), slog.LevelInfo, "Final flag values", postgresConnectionAttr("postgres-connection-string", connString))
		return buf.String()
	}

	for name, connString := range map[string]string{
		"uri":   "postgresql://ateapi:" + password + "@db.example.internal:5433/atepg?sslmode=disable",
		"libpq": "host=db.example.internal port=5433 user=ateapi password=" + password + " dbname=atepg sslmode=disable",
		// A password with URI-reserved characters is percent-encoded in the
		// string; neither the encoded nor the decoded form may appear.
		"uri_percent_encoded": "postgresql://ateapi:" + url.QueryEscape(password+"/#@:?") + "@db.example.internal:5433/atepg?sslmode=disable",
		"libpq_quoted":        "host=db.example.internal port=5433 user=ateapi password='" + password + " with space' dbname=atepg sslmode=disable",
	} {
		t.Run(name, func(t *testing.T) {
			got := render(connString)
			if strings.Contains(got, password) {
				t.Fatalf("log line contains the password: %s", got)
			}
			for _, want := range []string{`"host":"db.example.internal"`, `"port":5433`, `"database":"atepg"`, `"user":"ateapi"`, `"password-set":true`, `"tls":false`} {
				if !strings.Contains(got, want) {
					t.Errorf("log line missing %s: %s", want, got)
				}
			}
		})
	}

	t.Run("tls", func(t *testing.T) {
		got := render("postgresql://ateapi:" + password + "@db.example.internal:5432/atepg?sslmode=require")
		if strings.Contains(got, password) || !strings.Contains(got, `"tls":true`) {
			t.Errorf("expected tls true and no password: %s", got)
		}
	})

	t.Run("passwordless", func(t *testing.T) {
		got := render("postgresql://postgres@postgres.ate-system.svc:5432/atepg?sslmode=disable")
		if !strings.Contains(got, `"password-set":false`) {
			t.Errorf("expected password-set false: %s", got)
		}
	})

	t.Run("unparseable", func(t *testing.T) {
		raw := "postgresql://ateapi:" + password + "@[broken"
		got := render(raw)
		if strings.Contains(got, password) || strings.Contains(got, raw) {
			t.Fatalf("log line echoes an unparseable connection string: %s", got)
		}
		if !strings.Contains(got, `"postgres-connection-string":"<invalid pg connection string>"`) {
			t.Errorf("expected the unparseable marker: %s", got)
		}
	})

	t.Run("empty", func(t *testing.T) {
		if got := render(""); !strings.Contains(got, `"postgres-connection-string":""`) {
			t.Errorf("expected empty marker: %s", got)
		}
	})
}

// TestLogFlagValuesDoesNotLogThePostgresPassword goes through the real startup
// log call, so a change at the call site (logging the flag directly again)
// fails here even if the helper stays correct.
func TestLogFlagValuesDoesNotLogThePostgresPassword(t *testing.T) {
	const password = "hunter2-very-secret"
	origReadWrite, origOwner := *postgresReadWriteConnectionString, *postgresOwnerConnectionString
	t.Cleanup(func() {
		*postgresReadWriteConnectionString = origReadWrite
		*postgresOwnerConnectionString = origOwner
	})
	*postgresReadWriteConnectionString = "postgresql://runtime:" + password + "@db.example.internal:5432/atepg?sslmode=disable"
	*postgresOwnerConnectionString = "postgresql://owner:" + password + "@db.example.internal:5432/atepg?sslmode=disable"

	var buf bytes.Buffer
	origLogger := slog.Default()
	t.Cleanup(func() { slog.SetDefault(origLogger) })
	slog.SetDefault(slog.New(slog.NewJSONHandler(&buf, nil)))

	logFlagValues(context.Background())

	got := buf.String()
	if !strings.Contains(got, `"msg":"Final flag values"`) {
		t.Fatalf("startup line not emitted: %s", got)
	}
	if strings.Contains(got, password) {
		t.Fatalf("startup line contains the database password: %s", got)
	}
	for _, key := range []string{"postgres-read-write-connection-string", "postgres-owner-connection-string"} {
		if !strings.Contains(got, `"`+key+`":{"host":"db.example.internal"`) {
			t.Errorf("startup line missing the structured %s summary: %s", key, got)
		}
	}
}

func TestBuildServerTLSConfigWithoutCACertsAllowsCertlessClients(t *testing.T) {
	cfg, err := buildServerTLSConfig(context.Background(), "/nonexistent-cred-bundle.pem", "")
	if err != nil {
		t.Fatalf("buildServerTLSConfig() error = %v", err)
	}
	if cfg.GetConfigForClient != nil {
		t.Fatalf("buildServerTLSConfig() with no CA path set GetConfigForClient, want nil (no client-cert verification configured)")
	}
}

// TestBuildServerTLSConfigWithoutCACertsDoesNotRequestClientCerts drives a
// real handshake to check that the server asks for no client certificate when
// no pod-identity CA is configured.
//
// The risk being covered is not that an unverified certificate is accepted.
// It is that tls.VerifyClientCertIfGiven with a nil ClientCAs verifies against
// the host's system roots, because crypto/x509 substitutes them when
// VerifyOptions.Roots is nil. Any certificate a public CA has issued with a
// URI SAN would then finish the handshake, and mtlsPeerIdentity reads the
// first URI SAN of PeerCertificates[0] as the caller's identity.
//
// The client here offers a self-signed certificate, which no system root
// trusts. Requesting client certificates therefore fails the handshake, and
// not requesting them leaves PeerCertificates empty, which is what the
// Bearer-token path in ateapiauth expects.
func TestBuildServerTLSConfigWithoutCACertsDoesNotRequestClientCerts(t *testing.T) {
	bundlePath := filepath.Join(t.TempDir(), "server-bundle.pem")
	writeServerBundle(t, bundlePath)

	cfg, err := buildServerTLSConfig(context.Background(), bundlePath, "")
	if err != nil {
		t.Fatalf("buildServerTLSConfig() error = %v", err)
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen() error = %v", err)
	}
	defer listener.Close()

	type handshake struct {
		peerCerts int
		err       error
	}
	served := make(chan handshake, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			served <- handshake{err: err}
			return
		}
		defer conn.Close()
		server := tls.Server(conn, cfg)
		if err := server.HandshakeContext(context.Background()); err != nil {
			served <- handshake{err: err}
			return
		}
		served <- handshake{peerCerts: len(server.ConnectionState().PeerCertificates)}
	}()

	// InsecureSkipVerify because the server bundle written above is
	// self-signed; this test is about the client's certificate, not the
	// server's.
	client, err := tls.Dial("tcp", listener.Addr().String(), &tls.Config{
		InsecureSkipVerify: true,
		Certificates:       []tls.Certificate{clientCertificate(t, "spiffe://example.test/unverified")},
	})
	if err != nil {
		t.Fatalf("Dial() error = %v", err)
	}
	defer client.Close()

	got := <-served
	if got.err != nil {
		t.Fatalf("server handshake error = %v, want success: the server asked for a client certificate it has no CA to verify", got.err)
	}
	if got.peerCerts != 0 {
		t.Fatalf("server handshake saw %d peer certificate(s), want 0: a certificate the server cannot verify reached mtlsPeerIdentity", got.peerCerts)
	}
}

// writeServerBundle writes a self-signed serving certificate for 127.0.0.1 to
// path in credential-bundle order: the PKCS8 private key first, then the
// certificate.
func writeServerBundle(t *testing.T, path string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey() error = %v", err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "ateapi-test-server"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("CreateCertificate() error = %v", err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatalf("MarshalPKCS8PrivateKey() error = %v", err)
	}
	bundle := append(
		pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}),
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})...,
	)
	if err := os.WriteFile(path, bundle, 0o600); err != nil {
		t.Fatalf("WriteFile(%s) error = %v", path, err)
	}
}

// clientCertificate returns a self-signed client certificate carrying spiffeID
// as its only URI SAN, the shape mtlsPeerIdentity reads an identity from.
func clientCertificate(t *testing.T, spiffeID string) tls.Certificate {
	t.Helper()
	uri, err := url.Parse(spiffeID)
	if err != nil {
		t.Fatalf("Parse(%q) error = %v", spiffeID, err)
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey() error = %v", err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "ateapi-test-client"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		URIs:         []*url.URL{uri},
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("CreateCertificate() error = %v", err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

func TestBuildServerTLSConfigRejectsUnreadableCACerts(t *testing.T) {
	_, err := buildServerTLSConfig(context.Background(), "/nonexistent-cred-bundle.pem", filepath.Join(t.TempDir(), "absent.pem"))
	if err == nil {
		t.Fatalf("buildServerTLSConfig() error = nil, want an error for a missing CA file")
	}
}

// TestBuildServerTLSConfigReloadsCACertsWithoutRestart verifies that a
// pod-identity CA rotation on disk is picked up by the next handshake, not
// frozen at the config's construction.
func TestBuildServerTLSConfigReloadsCACertsWithoutRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "trust-bundle.pem")
	writeCA(t, path, "ca-one")

	cfg, err := buildServerTLSConfig(context.Background(), "/nonexistent-cred-bundle.pem", path)
	if err != nil {
		t.Fatalf("buildServerTLSConfig() error = %v", err)
	}
	if cfg.GetConfigForClient == nil {
		t.Fatalf("buildServerTLSConfig() with a CA path did not set GetConfigForClient")
	}

	before, err := cfg.GetConfigForClient(nil)
	if err != nil {
		t.Fatalf("GetConfigForClient() first call error = %v", err)
	}

	writeCA(t, path, "ca-two")

	after, err := cfg.GetConfigForClient(nil)
	if err != nil {
		t.Fatalf("GetConfigForClient() second call error = %v", err)
	}

	if before.ClientCAs.Equal(after.ClientCAs) {
		t.Fatalf("GetConfigForClient() returned the same trust pool after the CA file changed, want the rotated one")
	}
}

// writeCA writes a fresh self-signed certificate (distinguished by cn) to
// path via a sibling temp file and rename so the inode changes on rotation.
func writeCA(t *testing.T, path, cn string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey() error = %v", err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: cn},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		IsCA:         true,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("CreateCertificate() error = %v", err)
	}
	pemBytes := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, pemBytes, 0o600); err != nil {
		t.Fatalf("WriteFile(%s) error = %v", tmp, err)
	}
	if err := os.Rename(tmp, path); err != nil {
		t.Fatalf("Rename(%s, %s) error = %v", tmp, path, err)
	}
}

func TestRejectStorageEnv(t *testing.T) {
	for _, tc := range []struct {
		name  string
		value *string // nil leaves the variable unset
		want  bool    // an error naming the sidecar
	}{
		{name: "unset", value: nil, want: false},
		{name: "s3", value: ptr("s3"), want: true},
		// The old manifests set the default explicitly, so a stale patch
		// can carry it.
		{name: "gcs", value: ptr("gcs"), want: true},
		{name: "empty", value: ptr(""), want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// t.Setenv restores the variable after the subtest, which also
			// undoes the Unsetenv.
			t.Setenv("ATE_STORAGE_BACKEND", "")
			os.Unsetenv("ATE_STORAGE_BACKEND")
			if tc.value != nil {
				os.Setenv("ATE_STORAGE_BACKEND", *tc.value)
			}
			err := rejectStorageEnv()
			if got := err != nil && strings.Contains(err.Error(), "objectstore-plugin sidecar"); got != tc.want {
				t.Errorf("rejectStorageEnv() = %v, want error naming the sidecar: %t", err, tc.want)
			}
		})
	}
}

func ptr(s string) *string { return &s }
