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
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strings"

	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"go.ate.dev/substrate/internal/credbundle"
	"go.ate.dev/substrate/pkg/proto/ateconfigpb"
	"google.golang.org/grpc/credentials"
)

// TLSOptions provides server-wide fallback CA and client credential paths used
// when APIActorHookTLSConfig leaves them unset.
type TLSOptions struct {
	DefaultCABundleFile         string
	DefaultClientCredBundleFile string
}

func buildTargetTLSConfig(cfg *ateconfigpb.APIActorHookTLSConfig, opts TLSOptions) (*tls.Config, error) {
	if cfg == nil {
		return nil, errors.New("tls configuration is required")
	}
	caPath := strings.TrimSpace(cfg.CaBundleFile)
	if caPath == "" {
		caPath = strings.TrimSpace(opts.DefaultCABundleFile)
	}
	if caPath == "" {
		return nil, errors.New("no CA bundle configured (set tls.ca_bundle_file or --pod-identity-ca-certs)")
	}
	loadRootCAs := credbundle.PoolLoader(caPath)
	if _, err := loadRootCAs(); err != nil {
		return nil, fmt.Errorf("loading CA bundle %q: %w", caPath, err)
	}

	credPath := strings.TrimSpace(cfg.ClientCredBundleFile)
	if credPath == "" {
		credPath = strings.TrimSpace(opts.DefaultClientCredBundleFile)
	}
	if credPath == "" {
		return nil, errors.New("no client credential bundle configured (set tls.client_cred_bundle_file or --atelet-client-cred-bundle)")
	}
	loadClientCert := credbundle.ClientLoader(credPath)
	if _, err := loadClientCert(nil); err != nil {
		return nil, fmt.Errorf("loading client credential bundle %q: %w", credPath, err)
	}

	serverName := strings.TrimSpace(cfg.ServerName)
	if serverName == "" {
		return nil, errors.New("tls.server_name is required")
	}

	var wantSPIFFE spiffeid.ID
	isSPIFFE := strings.HasPrefix(serverName, "spiffe://")
	if isSPIFFE {
		id, err := spiffeid.FromString(serverName)
		if err != nil {
			return nil, fmt.Errorf("invalid SPIFFE server_name %q: %w", serverName, err)
		}
		wantSPIFFE = id
	}

	tlsCfg := &tls.Config{
		MinVersion:           tls.VersionTLS13,
		NextProtos:           []string{"h2"},
		GetClientCertificate: loadClientCert,
		// Verify in VerifyConnection so CA rotations apply without restart and
		// both DNS SANs and spiffe:// URI SANs are supported.
		InsecureSkipVerify: true, //nolint:gosec
	}
	if !isSPIFFE {
		tlsCfg.ServerName = serverName
	}

	tlsCfg.VerifyConnection = func(cs tls.ConnectionState) error {
		pool, err := loadRootCAs()
		if err != nil {
			return err
		}
		if len(cs.PeerCertificates) == 0 {
			return errors.New("server presented no certificate")
		}
		inter := x509.NewCertPool()
		for _, c := range cs.PeerCertificates[1:] {
			inter.AddCert(c)
		}
		leaf := cs.PeerCertificates[0]
		verifyOpts := x509.VerifyOptions{
			Roots:         pool,
			Intermediates: inter,
			KeyUsages:     []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		}
		if !isSPIFFE {
			verifyOpts.DNSName = serverName
		}
		if _, err := leaf.Verify(verifyOpts); err != nil {
			return err
		}
		if isSPIFFE && !matchesSPIFFESAN(leaf, wantSPIFFE) {
			return fmt.Errorf("server certificate URI SANs %v do not match %q", leaf.URIs, wantSPIFFE)
		}
		return nil
	}

	return tlsCfg, nil
}

func matchesSPIFFESAN(leaf *x509.Certificate, want spiffeid.ID) bool {
	return slices.ContainsFunc(leaf.URIs, func(u *url.URL) bool {
		id, err := spiffeid.FromURI(u)
		return err == nil && id == want
	})
}

func buildTransportCredentials(cfg *ateconfigpb.APIActorHookTLSConfig, opts TLSOptions) (credentials.TransportCredentials, error) {
	tlsCfg, err := buildTargetTLSConfig(cfg, opts)
	if err != nil {
		return nil, err
	}
	return credentials.NewTLS(tlsCfg), nil
}

func normalizeDialTarget(addr string) string {
	addr = strings.TrimSpace(addr)
	if after, ok := strings.CutPrefix(addr, "tcp://"); ok {
		return "dns:///" + after
	}
	return addr
}
