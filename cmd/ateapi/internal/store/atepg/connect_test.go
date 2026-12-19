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

package atepg

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// TestPoolConfigRereadsRotatedCredentials verifies that a new connection
// opened from a long-lived pool config picks up both rotated server trust
// roots (sslrootcert) and rotated client certificates (sslcert/sslkey).
// pgx v5.13.0 reloads sslcert and sslkey per TLS certificate request when the
// TLSConfig pointer stays intact, while BeforeConnect refreshes sslrootcert in
// place. The test dials a local TLS server through pgx.ConnectConfig after
// running BeforeConnect, once before and once after rotating both bundles.
func TestPoolConfigRereadsRotatedCredentials(t *testing.T) {
	for _, sslmode := range []string{"verify-full", "verify-ca"} {
		t.Run(sslmode, func(t *testing.T) {
			dir := t.TempDir()
			bundlePath := filepath.Join(dir, "credential-bundle.pem")
			rootPath := filepath.Join(dir, "trust-bundle.pem")
			serverCertPath := filepath.Join(dir, "server.pem")
			serverKeyPath := filepath.Join(dir, "server-key.pem")

			// writeServerCA creates a root CA and a server certificate with a
			// DNS SAN for postgres.ate-system.svc. writeCredentialBundle
			// creates a self-signed client certificate; the test server sets
			// tls.RequestClientCert and records it without verifying its chain
			// (production uses servicedns.podcert.ate.dev/identity for the
			// server and postgres.podcert.ate.dev/identity for clients).
			writeServerCA(t, rootPath, serverCertPath, serverKeyPath, 100)
			writeCredentialBundle(t, bundlePath, 1)

			results := make(chan handshakeResult, 1)
			addr := serveTLSHandshakes(t, serverCertPath, serverKeyPath, results)
			_, port, err := net.SplitHostPort(addr)
			if err != nil {
				t.Fatalf("SplitHostPort(%q): %v", addr, err)
			}

			dsn := fmt.Sprintf(
				"postgres://postgres@postgres.ate-system.svc:%s/atepg?sslmode=%s&sslrootcert=%s&sslcert=%s&sslkey=%s",
				port, sslmode, rootPath, bundlePath, bundlePath)

			cfg, err := poolConfig(dsn, "test_role")
			if err != nil {
				t.Fatalf("poolConfig: %v", err)
			}
			if cfg.BeforeConnect == nil {
				t.Fatal("BeforeConnect is nil, rotated root CAs would not be reloaded")
			}
			cfg.ConnConfig.LookupFunc = func(context.Context, string) ([]string, error) {
				return []string{"127.0.0.1"}, nil
			}

			dial := func(connCfg *pgx.ConnConfig) (handshakeResult, error) {
				t.Helper()
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				defer cancel()
				baseDial := connCfg.DialFunc
				dialed := false
				connCfg.DialFunc = func(ctx context.Context, network, address string) (net.Conn, error) {
					conn, err := baseDial(ctx, network, address)
					if err == nil {
						dialed = true
					}
					return conn, err
				}
				// The server closes the connection after the handshake, before
				// PostgreSQL startup, so ConnectConfig always returns an error.
				conn, connectErr := pgx.ConnectConfig(ctx, connCfg)
				if connectErr == nil {
					_ = conn.Close(ctx)
					t.Fatal("ConnectConfig succeeded without PostgreSQL startup")
				}
				if !dialed {
					t.Fatalf("ConnectConfig failed before reaching TLS server: %v", connectErr)
				}
				select {
				case res := <-results:
					return res, connectErr
				case <-ctx.Done():
					t.Fatalf("waiting for TLS handshake result after connect error %v: %v", connectErr, ctx.Err())
					return handshakeResult{}, nil
				}
			}

			dialWithRefresh := func() []tls.Certificate {
				t.Helper()
				connCfg := cfg.ConnConfig.Copy()
				if err := cfg.BeforeConnect(t.Context(), connCfg); err != nil {
					t.Fatalf("BeforeConnect: %v", err)
				}
				res, connectErr := dial(connCfg)
				if res.err != nil {
					t.Fatalf("TLS handshake failed: server=%v, client=%v", res.err, connectErr)
				}
				return res.certs
			}

			if got := clientCertSerial(t, dialWithRefresh()); got != 1 {
				t.Fatalf("client certificate serial at startup = %d, want 1", got)
			}

			// Rotate both the server CA/certificate and the client bundle under
			// the same paths.
			writeServerCA(t, rootPath, serverCertPath, serverKeyPath, 200)
			writeCredentialBundle(t, bundlePath, 2)

			// Without BeforeConnect, a startup copy still trusts the first CA.
			var unknownAuth x509.UnknownAuthorityError
			if res, connectErr := dial(cfg.ConnConfig.Copy()); res.err == nil || !errors.As(connectErr, &unknownAuth) {
				t.Fatalf("startup config without BeforeConnect: server=%v, client=%v; want UnknownAuthorityError", res.err, connectErr)
			}

			if got := clientCertSerial(t, dialWithRefresh()); got != 2 {
				t.Errorf("client certificate serial for a new connection = %d, want 2", got)
			}
		})
	}
}

func TestPoolConfigBeforeConnectGuards(t *testing.T) {
	dir := t.TempDir()
	// Isolate from ~/.postgresql/root.crt and these five TLS/service PG*
	// settings so the no-sslrootcert check does not depend on host defaults.
	t.Setenv("HOME", dir)
	for _, key := range []string{"PGSSLROOTCERT", "PGSERVICE", "PGSERVICEFILE", "PGSSLCERT", "PGSSLKEY"} {
		t.Setenv(key, "")
	}
	rootPath := filepath.Join(dir, "trust-bundle.pem")
	writeServerCA(t, rootPath, filepath.Join(dir, "server.pem"), filepath.Join(dir, "server-key.pem"), 100)

	noRoots, err := poolConfig("postgres://postgres@postgres.ate-system.svc:5432/atepg?sslmode=require", "test_role")
	if err != nil {
		t.Fatalf("poolConfig(require): %v", err)
	}
	if noRoots.BeforeConnect != nil {
		t.Fatal("BeforeConnect is set without sslrootcert")
	}

	allowCfg, err := poolConfig(
		fmt.Sprintf("postgres://postgres@postgres.ate-system.svc:5432/atepg?sslmode=allow&sslrootcert=%s", rootPath),
		"test_role")
	if err != nil {
		t.Fatalf("poolConfig(allow): %v", err)
	}
	if allowCfg.BeforeConnect == nil {
		t.Fatal("BeforeConnect is nil when a fallback sets sslrootcert")
	}
	writeServerCA(t, rootPath, filepath.Join(dir, "server.pem"), filepath.Join(dir, "server-key.pem"), 200)
	allowCopy := allowCfg.ConnConfig.Copy()
	origFallbackTLS := allowCopy.Fallbacks[0].TLSConfig
	if err := allowCfg.BeforeConnect(t.Context(), allowCopy); err != nil {
		t.Fatalf("BeforeConnect(allow): %v", err)
	}
	if allowCopy.Fallbacks[0].TLSConfig != origFallbackTLS || !allowCopy.Fallbacks[0].TLSConfig.RootCAs.Equal(rootPool(t, rootPath)) {
		t.Fatal("BeforeConnect(allow) did not refresh fallback RootCAs in place")
	}

	verifyCfg, err := poolConfig(
		fmt.Sprintf("postgres://postgres@postgres.ate-system.svc:5432/atepg?sslmode=verify-full&sslrootcert=%s", rootPath),
		"test_role")
	if err != nil {
		t.Fatalf("poolConfig(verify-full): %v", err)
	}
	for _, tc := range []struct {
		name   string
		mutate func(*pgx.ConnConfig)
		want   string
	}{
		{
			name: "fallback count changed",
			mutate: func(cc *pgx.ConnConfig) {
				cc.Fallbacks = append(cc.Fallbacks, &pgconn.FallbackConfig{})
			},
			want: "fallback count changed",
		},
		{
			name: "TLSConfig presence changed",
			mutate: func(cc *pgx.ConnConfig) {
				cc.TLSConfig = nil
			},
			want: "TLS configuration changed",
		},
		{
			name: "InsecureSkipVerify changed",
			mutate: func(cc *pgx.ConnConfig) {
				cc.TLSConfig.InsecureSkipVerify = true
			},
			want: "TLS configuration changed",
		},
		{
			name: "ServerName changed",
			mutate: func(cc *pgx.ConnConfig) {
				cc.TLSConfig.ServerName = "other.ate-system.svc"
			},
			want: "TLS configuration changed",
		},
		{
			name: "RootCAs presence changed",
			mutate: func(cc *pgx.ConnConfig) {
				cc.TLSConfig.RootCAs = nil
			},
			want: "TLS configuration changed",
		},
		{
			name: "VerifyPeerCertificate presence changed",
			mutate: func(cc *pgx.ConnConfig) {
				cc.TLSConfig.VerifyPeerCertificate = func([][]byte, [][]*x509.Certificate) error { return nil }
			},
			want: "TLS configuration changed",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cc := verifyCfg.ConnConfig.Copy()
			tc.mutate(cc)
			err := verifyCfg.BeforeConnect(t.Context(), cc)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("BeforeConnect error = %v, want %q", err, tc.want)
			}
		})
	}
}

type handshakeResult struct {
	certs []tls.Certificate
	err   error
}

// serveTLSHandshakes listens on loopback, answers pgconn's SSLRequest with 'S',
// completes a TLS handshake using the certificate currently at certPath/keyPath
// while requesting a client certificate, sends one result per accepted
// connection, and closes the connection before PostgreSQL startup.
func serveTLSHandshakes(t *testing.T, certPath, keyPath string, results chan<- handshakeResult) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	t.Cleanup(func() {
		cancel()
		_ = listener.Close()
		wg.Wait()
	})
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer conn.Close()
				stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
				defer stop()
				res := handleTLSHandshake(ctx, conn, certPath, keyPath)
				select {
				case results <- res:
				case <-ctx.Done():
				}
			}()
		}
	}()
	return listener.Addr().String()
}

func handleTLSHandshake(ctx context.Context, conn net.Conn, certPath, keyPath string) handshakeResult {
	sslRequest := make([]byte, 8)
	if _, err := io.ReadFull(conn, sslRequest); err != nil {
		return handshakeResult{err: fmt.Errorf("reading SSLRequest: %w", err)}
	}
	if _, err := conn.Write([]byte{'S'}); err != nil {
		return handshakeResult{err: fmt.Errorf("writing SSL response: %w", err)}
	}
	tlsConn := tls.Server(conn, &tls.Config{
		MinVersion: tls.VersionTLS12,
		ClientAuth: tls.RequestClientCert,
		GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
			cert, err := tls.LoadX509KeyPair(certPath, keyPath)
			if err != nil {
				return nil, err
			}
			return &cert, nil
		},
	})
	if err := tlsConn.HandshakeContext(ctx); err != nil {
		return handshakeResult{err: err}
	}
	certs := tlsConn.ConnectionState().PeerCertificates
	if len(certs) == 0 {
		return handshakeResult{err: errors.New("client presented no certificate")}
	}
	return handshakeResult{
		certs: []tls.Certificate{{Certificate: [][]byte{certs[0].Raw}}},
	}
}

func TestPoolConfigRequiresRole(t *testing.T) {
	_, err := poolConfig("postgres://runtime@postgres:5432/atepg?sslmode=disable", "")
	if err == nil || !strings.Contains(err.Error(), "role must not be empty") {
		t.Fatalf("poolConfig error = %v, want missing-role error", err)
	}
}

func TestConnectRequiresRoles(t *testing.T) {
	for _, tc := range []struct {
		name          string
		readWriteRole string
		ownerRole     string
		want          string
	}{
		{name: "read/write", ownerRole: "owner", want: "read/write role must not be empty"},
		{name: "owner", readWriteRole: "readwrite", want: "owner role must not be empty"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Connect(t.Context(), ConnectConfig{
				ReadWriteDSN:  "unused",
				OwnerDSN:      "unused",
				ReadWriteRole: tc.readWriteRole,
				OwnerRole:     tc.ownerRole,
				Schema:        "substrate",
			})
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Connect error = %v, want %q", err, tc.want)
			}
		})
	}
}

func TestConnectRequiresOwnerConnectionString(t *testing.T) {
	_, err := Connect(t.Context(), ConnectConfig{
		ReadWriteDSN:  "unused",
		ReadWriteRole: "runtime",
		OwnerRole:     "owner",
		Schema:        "substrate",
	})
	if err == nil || !strings.Contains(err.Error(), "owner connection string must not be empty") {
		t.Fatalf("Connect error = %v, want missing-owner error", err)
	}
}

// writeCredentialBundle writes a self-signed certificate with the given
// serial to bundlePath in the layout of a Kubernetes credential bundle
// (private key first, then the chain).
func writeCredentialBundle(t *testing.T, bundlePath string, serial int64) {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generating key: %v", err)
	}
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(serial),
		Subject:               pkix.Name{CommonName: "postgres.ate-system.svc"},
		NotBefore:             time.Now().Add(-time.Minute),
		NotAfter:              time.Now().Add(time.Hour),
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("signing certificate: %v", err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatalf("marshaling key: %v", err)
	}

	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
	if err := os.WriteFile(bundlePath, append(keyPEM, certPEM...), 0o600); err != nil {
		t.Fatalf("writing credential bundle: %v", err)
	}
}

// writeServerCA writes a self-signed CA certificate (serial serialBase) to
// rootPath and a server certificate (serial serialBase+1) for
// postgres.ate-system.svc signed by it to certPath and keyPath.
func writeServerCA(t *testing.T, rootPath, certPath, keyPath string, serialBase int64) {
	t.Helper()

	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generating CA key: %v", err)
	}
	caTemplate := &x509.Certificate{
		SerialNumber:          big.NewInt(serialBase),
		Subject:               pkix.Name{CommonName: "test root CA"},
		NotBefore:             time.Now().Add(-time.Minute),
		NotAfter:              time.Now().Add(time.Hour),
		BasicConstraintsValid: true,
		IsCA:                  true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("signing CA: %v", err)
	}
	ca, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatalf("parsing CA: %v", err)
	}
	if err := os.WriteFile(rootPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}), 0o644); err != nil {
		t.Fatalf("writing trust bundle: %v", err)
	}

	serverKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generating server key: %v", err)
	}
	serverTemplate := &x509.Certificate{
		SerialNumber: big.NewInt(serialBase + 1),
		Subject:      pkix.Name{CommonName: "postgres.ate-system.svc"},
		DNSNames:     []string{"postgres.ate-system.svc"},
		NotBefore:    time.Now().Add(-time.Minute),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	serverDER, err := x509.CreateCertificate(rand.Reader, serverTemplate, ca, &serverKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("signing server certificate: %v", err)
	}
	serverKeyDER, err := x509.MarshalPKCS8PrivateKey(serverKey)
	if err != nil {
		t.Fatalf("marshaling server key: %v", err)
	}
	if err := os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: serverDER}), 0o644); err != nil {
		t.Fatalf("writing server certificate: %v", err)
	}
	if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: serverKeyDER}), 0o600); err != nil {
		t.Fatalf("writing server key: %v", err)
	}
}

func clientCertSerial(t *testing.T, certs []tls.Certificate) int64 {
	t.Helper()
	if len(certs) != 1 {
		t.Fatalf("got %d client certificates, want 1", len(certs))
	}
	leaf, err := x509.ParseCertificate(certs[0].Certificate[0])
	if err != nil {
		t.Fatalf("parsing client certificate: %v", err)
	}
	return leaf.SerialNumber.Int64()
}

func rootPool(t *testing.T, path string) *x509.CertPool {
	t.Helper()
	pemBytes, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading trust bundle: %v", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pemBytes) {
		t.Fatal("trust bundle holds no certificates")
	}
	return pool
}

func TestConnectUsesConfiguredSchema(t *testing.T) {
	pool := requirePool(t)
	ctx := t.Context()
	const schema = "substrate-test"
	if _, err := pool.Exec(ctx, `
		DROP SCHEMA IF EXISTS "substrate-test" CASCADE;
		DROP SCHEMA IF EXISTS "substrate-other-test" CASCADE;
		CREATE SCHEMA "substrate-other-test";
		CREATE TABLE "substrate-other-test".worker_outbox (
			created_at timestamptz NOT NULL
		) PARTITION BY RANGE (created_at);
		CREATE TABLE "substrate-other-test".worker_outbox_p200001010000
			PARTITION OF "substrate-other-test".worker_outbox
			FOR VALUES FROM ('2000-01-01 00:00:00+00') TO ('2000-01-01 00:05:00+00');
		CREATE TABLE IF NOT EXISTS public.substrate_schema_test_marker (id integer)`); err != nil {
		t.Fatalf("preparing schema test: %v", err)
	}
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), `
			DROP SCHEMA IF EXISTS "substrate-test" CASCADE;
			DROP SCHEMA IF EXISTS "substrate-other-test" CASCADE;
			DROP TABLE IF EXISTS public.substrate_schema_test_marker`)
	})

	dsn, err := containerPG.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatalf("getting PostgreSQL connection string: %v", err)
	}
	persistence, err := Connect(ctx, ConnectConfig{
		ReadWriteDSN:  dsn + "&search_path=public",
		OwnerDSN:      dsn,
		ReadWriteRole: "atepg",
		OwnerRole:     "atepg",
		Schema:        schema,
	})
	if err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	defer persistence.pool.Close()
	defer persistence.Close()

	if _, err := persistence.CreateAtespace(ctx, newTestAtespace("schema-test")); err != nil {
		t.Fatalf("creating atespace in configured schema: %v", err)
	}

	for _, table := range []string{"atespaces", "schema_migrations"} {
		var exists bool
		if err := persistence.pool.QueryRow(ctx, `
			SELECT EXISTS (
				SELECT 1 FROM information_schema.tables
				WHERE table_schema = $1 AND table_name = $2
			)`, schema, table).Scan(&exists); err != nil {
			t.Fatalf("checking %s.%s: %v", schema, table, err)
		}
		if !exists {
			t.Errorf("expected %s.%s to exist", schema, table)
		}
	}

	var markerExists bool
	if err := pool.QueryRow(ctx, `SELECT to_regclass('public.substrate_schema_test_marker') IS NOT NULL`).Scan(&markerExists); err != nil {
		t.Fatalf("checking unrelated table: %v", err)
	}
	if !markerExists {
		t.Error("migration removed an unrelated table")
	}

	if err := persistence.dropExpiredWorkerOutboxPartitions(ctx, persistence.ownerPool, time.Now()); err != nil {
		t.Fatalf("dropping expired partitions in the configured schema: %v", err)
	}
	var unrelatedPartitionExists bool
	if err := pool.QueryRow(ctx, `SELECT to_regclass('"substrate-other-test".worker_outbox_p200001010000') IS NOT NULL`).Scan(&unrelatedPartitionExists); err != nil {
		t.Fatalf("checking unrelated outbox partition: %v", err)
	}
	if !unrelatedPartitionExists {
		t.Error("outbox maintenance removed a partition from another schema")
	}
}

func TestConnectSeparatesRuntimeAndDDLPrivileges(t *testing.T) {
	admin := requirePool(t)
	ctx := t.Context()
	const (
		schema       = "separate-role-test"
		runtimeRole  = "atepg_runtime_test"
		ddlRole      = "atepg_ddl_test"
		runtimeLogin = "atepg_runtime_login_a"
		ddlLogin     = "atepg_ddl_login_a"
		password     = "test-password"
	)
	if _, err := admin.Exec(ctx, fmt.Sprintf(`
		DROP SCHEMA IF EXISTS %s CASCADE;
		DROP ROLE IF EXISTS %s;
		DROP ROLE IF EXISTS %s;
		DROP ROLE IF EXISTS %s;
		DROP ROLE IF EXISTS %s;
		CREATE ROLE %s NOLOGIN;
		CREATE ROLE %s NOLOGIN;
		CREATE ROLE %s LOGIN PASSWORD '%s';
		CREATE ROLE %s LOGIN PASSWORD '%s';
		GRANT %s TO %s;
		GRANT %s TO %s;
		GRANT CREATE ON DATABASE atepg TO %s`,
		pgx.Identifier{schema}.Sanitize(),
		pgx.Identifier{runtimeLogin}.Sanitize(),
		pgx.Identifier{ddlLogin}.Sanitize(),
		pgx.Identifier{runtimeRole}.Sanitize(), pgx.Identifier{ddlRole}.Sanitize(),
		pgx.Identifier{runtimeRole}.Sanitize(), pgx.Identifier{ddlRole}.Sanitize(),
		pgx.Identifier{runtimeLogin}.Sanitize(), password,
		pgx.Identifier{ddlLogin}.Sanitize(), password,
		pgx.Identifier{runtimeRole}.Sanitize(), pgx.Identifier{runtimeLogin}.Sanitize(),
		pgx.Identifier{ddlRole}.Sanitize(), pgx.Identifier{ddlLogin}.Sanitize(),
		pgx.Identifier{ddlRole}.Sanitize())); err != nil {
		t.Fatalf("creating PostgreSQL test roles: %v", err)
	}
	if _, err := admin.Exec(ctx, fmt.Sprintf(`
		CREATE SCHEMA %s AUTHORIZATION %s;
		GRANT USAGE ON SCHEMA %s TO %s;
		ALTER DEFAULT PRIVILEGES FOR ROLE %s IN SCHEMA %s
			GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO %s`,
		pgx.Identifier{schema}.Sanitize(), pgx.Identifier{ddlRole}.Sanitize(),
		pgx.Identifier{schema}.Sanitize(), pgx.Identifier{runtimeRole}.Sanitize(),
		pgx.Identifier{ddlRole}.Sanitize(), pgx.Identifier{schema}.Sanitize(), pgx.Identifier{runtimeRole}.Sanitize())); err != nil {
		t.Fatalf("creating PostgreSQL test default privileges: %v", err)
	}
	t.Cleanup(func() {
		_, _ = admin.Exec(context.Background(), fmt.Sprintf(`ALTER DEFAULT PRIVILEGES FOR ROLE %s IN SCHEMA %s
			REVOKE SELECT, INSERT, UPDATE, DELETE ON TABLES FROM %s`,
			pgx.Identifier{ddlRole}.Sanitize(), pgx.Identifier{schema}.Sanitize(), pgx.Identifier{runtimeRole}.Sanitize()))
		_, _ = admin.Exec(context.Background(), fmt.Sprintf(`
			DROP SCHEMA IF EXISTS %s CASCADE;
			REVOKE ALL ON DATABASE atepg FROM %s;
			DROP ROLE IF EXISTS %s;
			DROP ROLE IF EXISTS %s;
			DROP ROLE IF EXISTS %s;
			DROP ROLE IF EXISTS %s`, pgx.Identifier{schema}.Sanitize(),
			pgx.Identifier{ddlRole}.Sanitize(),
			pgx.Identifier{runtimeLogin}.Sanitize(),
			pgx.Identifier{ddlLogin}.Sanitize(),
			pgx.Identifier{runtimeRole}.Sanitize(), pgx.Identifier{ddlRole}.Sanitize()))
	})

	runtimeDSN := strings.Replace(containerDSN, "://atepg:atepg@", "://"+runtimeLogin+":"+password+"@", 1)
	ddlDSN := strings.Replace(containerDSN, "://atepg:atepg@", "://"+ddlLogin+":"+password+"@", 1)
	if runtimeDSN == containerDSN || ddlDSN == containerDSN {
		t.Fatalf("unexpected test DSN format: %q", containerDSN)
	}
	p, err := Connect(ctx, ConnectConfig{
		ReadWriteDSN:  runtimeDSN,
		OwnerDSN:      ddlDSN,
		ReadWriteRole: runtimeRole,
		OwnerRole:     ddlRole,
		Schema:        schema,
		PoolMaxConns:  20,
	})
	if err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	defer p.pool.Close()
	defer p.Close()
	if got := p.pool.Config().MaxConns; got != 20 {
		t.Fatalf("read/write pool MaxConns = %d, want 20", got)
	}
	if got := p.ownerPool.Config().MaxConns; got != ownerPoolMaxConns {
		t.Fatalf("owner pool MaxConns = %d, want %d", got, ownerPoolMaxConns)
	}
	var probeRole string
	if err := p.probePool.QueryRow(ctx, `SELECT current_user`).Scan(&probeRole); err != nil || probeRole != runtimeRole {
		t.Fatalf("probe pool role = %q, %v; want the read/write role %q", probeRole, err, runtimeRole)
	}
	if got := p.probePool.Config().MaxConns; got != probePoolMaxConns {
		t.Fatalf("probe pool MaxConns = %d, want %d", got, probePoolMaxConns)
	}

	if _, err := p.CreateAtespace(ctx, newTestAtespace("runtime-write")); err != nil {
		t.Fatalf("read/write operation failed: %v", err)
	}
	if _, err := p.pool.Exec(ctx, `CREATE TABLE forbidden (id integer)`); err == nil {
		t.Fatal("read/write role created a table")
	}
	var canUpdateLedger bool
	if err := p.pool.QueryRow(ctx, `SELECT has_table_privilege(current_user, 'schema_migrations', 'UPDATE')`).Scan(&canUpdateLedger); err != nil || !canUpdateLedger {
		t.Fatalf("read/write role lacks default table privileges on migration ledger: %v", err)
	}
	if err := p.createWorkerOutboxPartitions(ctx, time.Now().Add(24*time.Hour)); err != nil {
		t.Fatalf("owner maintenance failed: %v", err)
	}

	var canUseOpenFGA bool
	if err := p.pool.QueryRow(ctx, `
		SELECT has_table_privilege(current_user, 'tuple', 'SELECT')
			AND has_table_privilege(current_user, 'tuple', 'INSERT')
			AND has_table_privilege(current_user, 'tuple', 'UPDATE')
			AND has_table_privilege(current_user, 'tuple', 'DELETE')`).Scan(&canUseOpenFGA); err != nil || !canUseOpenFGA {
		t.Fatalf("read/write role lacks OpenFGA table privileges: %v", err)
	}
	var owner string
	if err := admin.QueryRow(ctx, `SELECT pg_get_userbyid(relowner) FROM pg_class WHERE oid = $1::regclass`,
		pgx.Identifier{schema, "tuple"}.Sanitize()).Scan(&owner); err != nil {
		t.Fatalf("querying OpenFGA table owner: %v", err)
	}
	if owner != ddlRole {
		t.Errorf("OpenFGA table owner = %q, want stable owner role %q", owner, ddlRole)
	}
}
