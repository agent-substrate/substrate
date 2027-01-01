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

// Package ateletdial connects a worker Pod to the atelet on its own node over
// the node-local socket, authenticating both ends by Pod certificate.
package ateletdial

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials"

	"go.ate.dev/substrate/internal/credbundle"
	"go.ate.dev/substrate/internal/substratex509"
)

// TLSConfig authenticates this worker to atelet with its Pod certificate, and
// accepts only the atelet on this worker's own node. ateletSPIFFEID is the
// identity atelet presents; it names atelet's namespace, not this worker's, so
// the caller passes it in rather than deriving it from the downward API.
func TLSConfig(credentialBundlePath, trustBundlePath, ateletSPIFFEID string) (*tls.Config, error) {
	if credentialBundlePath == "" || trustBundlePath == "" || ateletSPIFFEID == "" {
		return nil, fmt.Errorf("worker credentials, trust bundle, and atelet SPIFFE ID are required")
	}
	localCert, err := credbundle.Parse(credentialBundlePath)
	if err != nil {
		return nil, fmt.Errorf("load worker identity: %w", err)
	}
	localIdentity, err := substratex509.PodIdentityFromCertificate(localCert.Leaf)
	if err != nil || localIdentity == nil {
		return nil, fmt.Errorf("worker certificate has no valid Pod identity")
	}
	loadRoots := credbundle.PoolLoader(trustBundlePath)
	if _, err := loadRoots(); err != nil {
		return nil, fmt.Errorf("load atelet trust bundle: %w", err)
	}
	return &tls.Config{
		MinVersion:           tls.VersionTLS13,
		InsecureSkipVerify:   true, // Verification below supports SPIFFE Pod certificates without a DNS name.
		GetClientCertificate: credbundle.ClientLoader(credentialBundlePath),
		VerifyConnection: func(state tls.ConnectionState) error {
			// Verify both the normal server-auth chain and the identities that DNS
			// verification cannot express: atelet's SPIFFE ID and exact node
			// incarnation. This is why InsecureSkipVerify is set above.
			if len(state.PeerCertificates) == 0 {
				return fmt.Errorf("atelet certificate is required")
			}
			roots, err := loadRoots()
			if err != nil {
				return err
			}
			intermediates := x509.NewCertPool()
			for _, cert := range state.PeerCertificates[1:] {
				intermediates.AddCert(cert)
			}
			if _, err := state.PeerCertificates[0].Verify(x509.VerifyOptions{Roots: roots, Intermediates: intermediates, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}); err != nil {
				return fmt.Errorf("verify atelet certificate: %w", err)
			}
			leaf := state.PeerCertificates[0]
			if len(leaf.URIs) != 1 || leaf.URIs[0].String() != ateletSPIFFEID {
				return fmt.Errorf("node-local peer is not atelet")
			}
			identity, err := substratex509.PodIdentityFromCertificate(leaf)
			if err != nil || identity == nil || identity.NodeName != localIdentity.NodeName || identity.NodeUID != localIdentity.NodeUID {
				return fmt.Errorf("atelet is not on worker node %q (%s)", localIdentity.NodeName, localIdentity.NodeUID)
			}
			return nil
		},
	}, nil
}

// redialMaxDelay caps gRPC's backoff between redials, so a connection
// reconnects soon after atelet restarts.
const redialMaxDelay = time.Second

// Dial opens a connection to the atelet socket. The caller closes it. Each
// handshake, including gRPC's redials, picks up rotated worker credentials and
// re-verifies atelet.
func Dial(socketPath string, tlsConfig *tls.Config) (*grpc.ClientConn, error) {
	bo := backoff.DefaultConfig
	bo.MaxDelay = redialMaxDelay
	return grpc.NewClient("passthrough:///atelet",
		grpc.WithTransportCredentials(credentials.NewTLS(tlsConfig)),
		// Counts the calls that never reach atelet, which no server records.
		grpc.WithStatsHandler(otelgrpc.NewClientHandler()),
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff: bo,
			// WithConnectParams replaces gRPC's 20s default with this field.
			MinConnectTimeout: 20 * time.Second,
		}),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", socketPath)
		}),
	)
}
