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

package controlapi

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"slices"
	"strconv"

	"github.com/spiffe/go-spiffe/v2/bundle/x509bundle"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"github.com/spiffe/go-spiffe/v2/svid/x509svid"
	"go.ate.dev/substrate/internal/atelet"
	"go.ate.dev/substrate/internal/credbundle"
	"go.ate.dev/substrate/internal/grpcpool"
	"go.ate.dev/substrate/internal/installdefaults"
	"go.ate.dev/substrate/internal/substratex509"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/client-go/tools/cache"
)

// ErrNoAteletOnNode reports that the informer cache holds no atelet pod for
// the requested node — e.g. the atelet is restarting, or the node is gone.
// Retryable.
var ErrNoAteletOnNode = errors.New("no atelet pod found on node")

// AteletDialer handles gRPC connections to Atelet pods.
type AteletDialer struct {
	ateletIndexer cache.Indexer
	// getNode, when set, reads a node from the API server. NodeGone uses it to
	// tell a deleted node from an atelet that is only missing for now.
	getNode func(ctx context.Context, nodeName string) error
	// poolSize caps pooled entries when idle.
	poolSize int
	// conns holds pooled gRPC connections keyed by atelet pod UID.
	conns *grpcpool.Pool[string]
	// dialCredentials builds the transport credentials used to dial a given
	// atelet, keyed on the atelet's expected pod UID. Production wires this to
	// per-atelet mTLS; tests can override it with insecure credentials.
	dialCredentials func(expectedPodUID string) (credentials.TransportCredentials, error)
	// contextDialer, when set, opens the connection to an atelet's address in
	// place of a TCP dial.
	contextDialer func(ctx context.Context, addr string) (net.Conn, error)
}

// DialerOption customizes an AteletDialer built by NewAteletDialer.
type DialerOption func(*AteletDialer)

// WithDialCredentials overrides how transport credentials are built for a given
// atelet pod UID. Tests use it to reach a fake atelet over insecure transport
// while still exercising the real lookup, dial and connection-pool path. build
// must be safe for concurrent use.
func WithDialCredentials(build func(expectedPodUID string) (credentials.TransportCredentials, error)) DialerOption {
	return func(d *AteletDialer) { d.dialCredentials = build }
}

// WithNodeGetter sets how NodeGone reads a node. getNode returns the API
// server's error, so a NotFound error means that the node is deleted.
func WithNodeGetter(getNode func(ctx context.Context, nodeName string) error) DialerOption {
	return func(d *AteletDialer) { d.getNode = getNode }
}

// NodeGone reports whether nodeName is deleted from the cluster and no atelet
// pod is known on it. It reads the node live, so a stale cache cannot report a
// node as gone. Without a node getter it always reports false.
func (d *AteletDialer) NodeGone(ctx context.Context, nodeName string) (bool, error) {
	if d.getNode == nil {
		return false, nil
	}
	if err := d.getNode(ctx, nodeName); !apierrors.IsNotFound(err) {
		return false, err // nil when the node exists
	}
	// An atelet that registered while the node was read means the node is back.
	atelets, err := d.ateletIndexer.ByIndex(byNode, nodeName)
	if err != nil {
		return false, fmt.Errorf("while finding atelet on node %q: %w", nodeName, err)
	}
	return len(atelets) == 0, nil
}

// DefaultAteletConnPoolSize is the default maximum number of pooled atelet
// gRPC connections kept when idle.
const DefaultAteletConnPoolSize = 4096

// WithConnPoolSize overrides the maximum number of pooled atelet gRPC
// connections kept when idle. size must be at least 1.
func WithConnPoolSize(size int) DialerOption {
	return func(d *AteletDialer) { d.poolSize = size }
}

// WithContextDialer replaces the TCP dial to an atelet's address. Tests use it
// to serve each node's fake atelet in memory while still exercising the real
// lookup, dial and connection-pool path.
func WithContextDialer(dial func(ctx context.Context, addr string) (net.Conn, error)) DialerOption {
	return func(d *AteletDialer) { d.contextDialer = dial }
}

// NewAteletDialer creates a new AteletDialer. ateletIndexer must carry the
// indexes registered by AteletInformer. clientBundlePath and serverCAPath
// are used to build the per-atelet mTLS credentials used for every atelet
// connection, and ateletSPIFFEID is the identity those credentials expect on
// the atelet serving cert.
func NewAteletDialer(ateletIndexer cache.Indexer, ateletSPIFFEID, clientBundlePath, serverCAPath string, opts ...DialerOption) *AteletDialer {
	d := &AteletDialer{
		ateletIndexer: ateletIndexer,
		poolSize:      DefaultAteletConnPoolSize,
		dialCredentials: func(expectedPodUID string) (credentials.TransportCredentials, error) {
			tlsConfig, err := buildTLSConfig(ateletSPIFFEID, clientBundlePath, serverCAPath, expectedPodUID)
			if err != nil {
				return nil, err
			}
			return credentials.NewTLS(tlsConfig), nil
		},
	}
	for _, opt := range opts {
		opt(d)
	}
	d.conns = grpcpool.New(d.poolSize, d.resolveAtelet, d.dialAteletOpts)
	return d
}

// Close closes every idle atelet connection and rejects future dials. Active
// connections close when their callers invoke release.
func (d *AteletDialer) Close() {
	d.conns.Close()
}

func (d *AteletDialer) ateletOnNode(nodeName string) (*corev1.Pod, error) {
	matchingAtelets, err := d.ateletIndexer.ByIndex(byNode, nodeName)
	if err != nil {
		return nil, fmt.Errorf("while finding atelet on node %q: %w", nodeName, err)
	}
	if len(matchingAtelets) == 0 {
		return nil, fmt.Errorf("%w: %q", ErrNoAteletOnNode, nodeName)
	}
	if len(matchingAtelets) > 1 {
		return nil, fmt.Errorf("found %d atelet pods on node %q, expected 1", len(matchingAtelets), nodeName)
	}
	return matchingAtelets[0].(*corev1.Pod), nil
}

func (d *AteletDialer) resolveAtelet(podUID string) (string, error) {
	pods, err := d.ateletIndexer.ByIndex(byUID, podUID)
	if err != nil {
		return "", fmt.Errorf("while finding atelet pod %q: %w", podUID, err)
	}
	if len(pods) == 0 {
		return "", fmt.Errorf("%w: pod with UID %q was deleted", ErrNoAteletOnNode, podUID)
	}
	pod := pods[0].(*corev1.Pod)
	if len(pod.Status.PodIPs) == 0 {
		return "", fmt.Errorf("selected atelet %q has no assigned IPs", pod.ObjectMeta.Namespace+"/"+pod.ObjectMeta.Name)
	}
	return net.JoinHostPort(pod.Status.PodIPs[0].IP, strconv.Itoa(atelet.DefaultPort)), nil
}

func (d *AteletDialer) dialAteletOpts(podUID string) ([]grpc.DialOption, error) {
	creds, err := d.dialCredentials(podUID)
	if err != nil {
		return nil, fmt.Errorf("while building atelet credentials: %w", err)
	}

	dialOpts := []grpc.DialOption{
		grpc.WithTransportCredentials(creds),
		grpc.WithStatsHandler(otelgrpc.NewClientHandler()),
	}
	if d.contextDialer != nil {
		dialOpts = append(dialOpts, grpc.WithContextDialer(d.contextDialer))
	}
	return dialOpts, nil
}

// DialForAteletOnNode resolves the single atelet pod on nodeName and returns a
// pooled gRPC connection keyed by its pod UID with pod-UID-pinned credentials,
// along with an idempotent release function. Callers must call release once
// their RPC finishes so connections from a closed or over-capacity pool can
// close. A pod that keeps its UID and gets a new IP, such as after a node
// restart, is redialed and its old connection closes once idle. Idle
// connections for deleted or replaced atelet pods stay pooled until LRU
// eviction or Close.
func (d *AteletDialer) DialForAteletOnNode(nodeName string) (*grpc.ClientConn, func(), error) {
	selectedAtelet, err := d.ateletOnNode(nodeName)
	if err != nil {
		return nil, nil, err
	}
	return d.conns.Acquire(string(selectedAtelet.ObjectMeta.UID))
}

func buildTLSConfig(ateletSPIFFEID, clientBundlePath, serverCAPath, expectedPodUID string) (*tls.Config, error) {
	trustDomain, err := spiffeid.TrustDomainFromString(installdefaults.AteletTrustDomain)
	if err != nil {
		return nil, fmt.Errorf("while parsing trust domain %q: %w", installdefaults.AteletTrustDomain, err)
	}
	bundle, err := x509bundle.Load(trustDomain, serverCAPath)
	if err != nil {
		return nil, fmt.Errorf("while loading CA bundle from %s: %w", serverCAPath, err)
	}
	expectedID, err := spiffeid.FromString(ateletSPIFFEID)
	if err != nil {
		return nil, fmt.Errorf("while parsing expected atelet SPIFFE ID %q: %w", ateletSPIFFEID, err)
	}

	verify, err := verifyAteletServerCert(bundle, expectedID, expectedPodUID)
	if err != nil {
		return nil, fmt.Errorf("while creating atelet server cert verifier: %w", err)
	}

	tlsConfig := tls.Config{
		MinVersion:           tls.VersionTLS13,
		GetClientCertificate: credbundle.ClientLoader(clientBundlePath),
		// Skip the default verification because the peer is dialed by IP and its
		// certificate has no DNS/IP SAN.
		InsecureSkipVerify: true,
		VerifyConnection:   verify,
	}

	return &tlsConfig, nil
}

func verifyAteletServerCert(bundle *x509bundle.Bundle, expectedID spiffeid.ID, expectedPodUID string) (func(tls.ConnectionState) error, error) {
	if expectedPodUID == "" {
		return nil, fmt.Errorf("expected pod UID must not be empty")
	}
	if expectedID.IsZero() {
		return nil, fmt.Errorf("expected pod spiffe ID must not be empty")
	}
	return func(cs tls.ConnectionState) error {
		if len(cs.PeerCertificates) == 0 {
			return fmt.Errorf("server presented no certificate")
		}
		id, _, err := x509svid.Verify(cs.PeerCertificates, bundle)
		if err != nil {
			return fmt.Errorf("verifying server certificate chain: %w", err)
		}
		if id != expectedID {
			return fmt.Errorf("server SPIFFE ID %q does not match expected %q", id, expectedID)
		}

		leaf := cs.PeerCertificates[0]
		if !slices.Contains(leaf.ExtKeyUsage, x509.ExtKeyUsageServerAuth) {
			return fmt.Errorf("server certificate lacks the serverAuth extended key usage")
		}

		identity, err := substratex509.PodIdentityFromCertificate(leaf)
		if err != nil {
			return fmt.Errorf("failed to parse PodIdentity extension: %w", err)
		}
		if identity == nil {
			return fmt.Errorf("server certificate has no PodIdentity extension, expected pod UID %q", expectedPodUID)
		}
		if identity.PodUID != expectedPodUID {
			return fmt.Errorf("pod UID %q does not match expected %q", identity.PodUID, expectedPodUID)
		}

		return nil
	}, nil
}
