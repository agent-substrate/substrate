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
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"math/big"
	"net"
	"net/url"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/spiffe/go-spiffe/v2/bundle/x509bundle"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"go.ate.dev/substrate/internal/atelet"
	"go.ate.dev/substrate/internal/grpcpool"
	"go.ate.dev/substrate/internal/installdefaults"
	"go.ate.dev/substrate/internal/substratex509"
	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/cache"
)

const testAteletSPIFFEID = "spiffe://cluster.local/ns/ate-system/sa/atelet"

// ateletPort is the port every atelet dial target should carry.
var ateletPort = strconv.Itoa(atelet.DefaultPort)

// makeTestCA mints a self-signed CA and returns it along with an X.509 bundle
// containing it as the sole authority for the cluster.local trust domain.
func makeTestCA(t *testing.T) (*x509.Certificate, *ecdsa.PrivateKey, *x509bundle.Bundle) {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generating CA key: %v", err)
	}
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("creating CA certificate: %v", err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parsing CA certificate: %v", err)
	}
	td := spiffeid.RequireTrustDomainFromString("cluster.local")
	bundle := x509bundle.FromX509Authorities(td, []*x509.Certificate{cert})
	return cert, key, bundle
}

// leafOpts controls the contents of a test leaf certificate.
type leafOpts struct {
	// podUID, if non-empty, is embedded in a PodIdentity extension.
	podUID string
	// spiffeID, if non-empty, is added as a URI SAN.
	spiffeID string
	// noServerAuth omits the serverAuth EKU.
	noServerAuth bool
}

// makeLeafCert mints a server leaf certificate signed by the given CA.
func makeLeafCert(t *testing.T, ca *x509.Certificate, caKey *ecdsa.PrivateKey, opts leafOpts) *x509.Certificate {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generating leaf key: %v", err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	if opts.noServerAuth {
		template.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
	}
	if opts.spiffeID != "" {
		uri, err := url.Parse(opts.spiffeID)
		if err != nil {
			t.Fatalf("parsing SPIFFE ID %q: %v", opts.spiffeID, err)
		}
		template.URIs = []*url.URL{uri}
	}
	if opts.podUID != "" {
		// AddPodIdentityToCertificate requires all fields to be non-empty;
		// only PodUID matters to these tests.
		err := substratex509.AddPodIdentityToCertificate(&substratex509.PodIdentity{
			Namespace:          "ate-system",
			ServiceAccountName: "atelet",
			ServiceAccountUID:  "sa-uid",
			PodName:            "atelet-abc",
			PodUID:             opts.podUID,
			NodeName:           "node-1",
			NodeUID:            "node-uid",
		}, template)
		if err != nil {
			t.Fatalf("adding PodIdentity extension: %v", err)
		}
	}
	der, err := x509.CreateCertificate(rand.Reader, template, ca, &key.PublicKey, caKey)
	if err != nil {
		t.Fatalf("creating leaf certificate: %v", err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parsing leaf certificate: %v", err)
	}
	return cert
}

// dialerWithAtelets builds an AteletDialer over the given atelet pods, dialing
// with insecure test credentials.
func dialerWithAtelets(t *testing.T, pods ...*corev1.Pod) *AteletDialer {
	t.Helper()
	return NewAteletDialer(newTestAteletIndexer(t, pods...), installdefaults.SystemNamespace, "", "",
		WithDialCredentials(func(string) (credentials.TransportCredentials, error) {
			return insecure.NewCredentials(), nil
		}))
}

func TestDialForAteletOnNodeTarget(t *testing.T) {
	tests := []struct {
		name       string
		ateletIP   string
		wantTarget string
	}{
		{
			name:       "IPv4 atelet",
			ateletIP:   "10.244.1.7",
			wantTarget: "10.244.1.7:" + ateletPort,
		},
		{
			name:       "IPv6 atelet is bracketed",
			ateletIP:   "fd00:10:244::7",
			wantTarget: "[fd00:10:244::7]:" + ateletPort,
		},
		{
			name:       "IPv6 loopback is bracketed",
			ateletIP:   "::1",
			wantTarget: "[::1]:" + ateletPort,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ateletPod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Namespace: installdefaults.SystemNamespace, Name: "atelet-abc", UID: "atelet-uid"},
				Spec:       corev1.PodSpec{NodeName: "node-1"},
				Status:     corev1.PodStatus{PodIPs: []corev1.PodIP{{IP: tc.ateletIP}}},
			}

			d := dialerWithAtelets(t, ateletPod)
			t.Cleanup(d.Close)
			conn, release, err := d.DialForAteletOnNode("node-1")
			if err != nil {
				t.Fatalf("DialForAteletOnNode returned error: %v", err)
			}
			defer release()

			if got := conn.Target(); got != tc.wantTarget {
				t.Errorf("dial target = %q, want %q", got, tc.wantTarget)
			}
		})
	}
}

func TestDialForAteletOnNodeNoIPs(t *testing.T) {
	ateletPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: installdefaults.SystemNamespace, Name: "atelet-abc", UID: "atelet-uid"},
		Spec:       corev1.PodSpec{NodeName: "node-1"},
	}
	d := dialerWithAtelets(t, ateletPod)
	// ErrNoAteletOnNode would tell callers the atelet is gone.
	if _, _, err := d.DialForAteletOnNode("node-1"); err == nil || errors.Is(err, ErrNoAteletOnNode) {
		t.Fatalf("DialForAteletOnNode = %v, want a non-ErrNoAteletOnNode error for an atelet with no IPs", err)
	}
}

func TestVerifyAteletServerCert(t *testing.T) {
	ca, caKey, bundle := makeTestCA(t)
	otherCA, otherCAKey, _ := makeTestCA(t)

	expectedID := spiffeid.RequireFromString(testAteletSPIFFEID)

	const uid = "5a2e1c9f-0b57-4a52-9f6e-2f6d3a1b8c4d"

	tests := []struct {
		name        string
		leaf        *x509.Certificate
		expectedUID string
		wantErr     bool
	}{
		{
			name:        "matching UID succeeds",
			leaf:        makeLeafCert(t, ca, caKey, leafOpts{podUID: uid, spiffeID: testAteletSPIFFEID}),
			expectedUID: uid,
		},
		{
			name:        "mismatched UID fails",
			leaf:        makeLeafCert(t, ca, caKey, leafOpts{podUID: "some-other-uid", spiffeID: testAteletSPIFFEID}),
			expectedUID: uid,
			wantErr:     true,
		},
		{
			name:        "missing pod UID extension fails",
			leaf:        makeLeafCert(t, ca, caKey, leafOpts{spiffeID: testAteletSPIFFEID}),
			expectedUID: uid,
			wantErr:     true,
		},
		{
			name:        "cert from untrusted CA fails",
			leaf:        makeLeafCert(t, otherCA, otherCAKey, leafOpts{podUID: uid, spiffeID: testAteletSPIFFEID}),
			expectedUID: uid,
			wantErr:     true,
		},
		{
			name:        "wrong SPIFFE ID fails",
			leaf:        makeLeafCert(t, ca, caKey, leafOpts{podUID: uid, spiffeID: "spiffe://cluster.local/ns/other/sa/other"}),
			expectedUID: uid,
			wantErr:     true,
		},
		{
			name:        "missing URI SAN fails",
			leaf:        makeLeafCert(t, ca, caKey, leafOpts{podUID: uid}),
			expectedUID: uid,
			wantErr:     true,
		},
		{
			name:        "missing serverAuth EKU fails",
			leaf:        makeLeafCert(t, ca, caKey, leafOpts{podUID: uid, spiffeID: testAteletSPIFFEID, noServerAuth: true}),
			expectedUID: uid,
			wantErr:     true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			verify, err := verifyAteletServerCert(bundle, expectedID, tc.expectedUID)
			if err != nil {
				t.Fatalf("constructing verifier: %v", err)
			}
			err = verify(tls.ConnectionState{
				PeerCertificates: []*x509.Certificate{tc.leaf},
			})
			if gotErr := err != nil; gotErr != tc.wantErr {
				t.Fatalf("verify returned error %v, wantErr=%v", err, tc.wantErr)
			}
		})
	}

	t.Run("no peer certificate fails", func(t *testing.T) {
		verify, err := verifyAteletServerCert(bundle, expectedID, uid)
		if err != nil {
			t.Fatalf("constructing verifier: %v", err)
		}
		if err := verify(tls.ConnectionState{}); err == nil {
			t.Fatal("verify succeeded, want error")
		}
	})

	t.Run("empty expected UID fails at construction", func(t *testing.T) {
		if _, err := verifyAteletServerCert(bundle, expectedID, ""); err == nil {
			t.Fatal("verifyAteletServerCert succeeded, want error")
		}
	})
}

// nodeGetter answers like the API server: the named nodes exist, others are
// NotFound, and lookupErr, when set, fails every read.
func nodeGetter(lookupErr error, names ...string) func(context.Context, string) error {
	return func(_ context.Context, node string) error {
		if lookupErr != nil {
			return lookupErr
		}
		if slices.Contains(names, node) {
			return nil
		}
		return apierrors.NewNotFound(schema.GroupResource{Resource: "nodes"}, node)
	}
}

func TestNodeGone(t *testing.T) {
	spiffeID := installdefaults.AteletSPIFFEID(installdefaults.SystemNamespace)
	atelet := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ate-system", Name: "atelet-1"},
		Spec:       corev1.PodSpec{NodeName: "node1"},
	}
	unavailable := apierrors.NewServiceUnavailable("etcd is down")
	for _, tc := range []struct {
		name     string
		dialer   *AteletDialer
		wantGone bool
		wantErr  bool
	}{
		{name: "node deleted", dialer: NewAteletDialer(newTestAteletIndexer(t), spiffeID, "", "", WithNodeGetter(nodeGetter(nil, "node2"))), wantGone: true},
		{name: "node exists", dialer: NewAteletDialer(newTestAteletIndexer(t), spiffeID, "", "", WithNodeGetter(nodeGetter(nil, "node1")))},
		{name: "lookup fails", dialer: NewAteletDialer(newTestAteletIndexer(t), spiffeID, "", "", WithNodeGetter(nodeGetter(unavailable))), wantErr: true},
		{name: "atelet registered meanwhile", dialer: NewAteletDialer(newTestAteletIndexer(t, atelet), spiffeID, "", "", WithNodeGetter(nodeGetter(nil)))},
		{name: "no node getter", dialer: NewAteletDialer(newTestAteletIndexer(t), spiffeID, "", "")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gone, err := tc.dialer.NodeGone(context.Background(), "node1")
			if gone != tc.wantGone || (err != nil) != tc.wantErr {
				t.Fatalf("NodeGone = %v, %v; want %v, error %v", gone, err, tc.wantGone, tc.wantErr)
			}
		})
	}
}

// newTestAteletIndexer builds an indexer with the production AteletInformer
// indexes, holding the given atelet pods.
func newTestAteletIndexer(t *testing.T, pods ...*corev1.Pod) cache.Indexer {
	t.Helper()
	idx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, ateletPodIndexers())
	for _, p := range pods {
		if err := idx.Add(p); err != nil {
			t.Fatalf("adding pod to indexer: %v", err)
		}
	}
	return idx
}

type deleteOnUIDLookup struct {
	cache.Indexer
	pod *corev1.Pod
}

func (i *deleteOnUIDLookup) ByIndex(indexName, indexedValue string) ([]any, error) {
	if indexName == byUID {
		if err := i.Indexer.Delete(i.pod); err != nil {
			return nil, err
		}
	}
	return i.Indexer.ByIndex(indexName, indexedValue)
}

func TestDialForAteletOnNode(t *testing.T) {
	ateletPod := func(name, uid, node, ip string) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Namespace: "ate-system", Name: name, UID: types.UID(uid)},
			Spec:       corev1.PodSpec{NodeName: node},
			Status:     corev1.PodStatus{PodIPs: []corev1.PodIP{{IP: ip}}},
		}
	}

	t.Run("no atelet on node", func(t *testing.T) {
		d := NewAteletDialer(newTestAteletIndexer(t), installdefaults.AteletSPIFFEID(installdefaults.SystemNamespace), "", "")
		if _, _, err := d.DialForAteletOnNode("node1"); !errors.Is(err, ErrNoAteletOnNode) {
			t.Fatalf("DialForAteletOnNode = %v, want ErrNoAteletOnNode", err)
		}
	})

	t.Run("more than one atelet on node", func(t *testing.T) {
		// Insecure credentials, so the dial would succeed if a pod were picked.
		d := dialerWithAtelets(t,
			ateletPod("atelet-1", "uid-1", "node1", "10.0.0.1"),
			ateletPod("atelet-2", "uid-2", "node1", "10.0.0.2"),
		)
		t.Cleanup(d.Close)
		_, _, err := d.DialForAteletOnNode("node1")
		if err == nil || errors.Is(err, ErrNoAteletOnNode) {
			t.Fatalf("DialForAteletOnNode = %v, want a non-ErrNoAteletOnNode error", err)
		}
	})

	t.Run("fails without pooling when credentials cannot be built", func(t *testing.T) {
		credErr := errors.New("no credentials")
		d := NewAteletDialer(newTestAteletIndexer(t,
			ateletPod("atelet-1", "uid-1", "node1", "10.0.0.1"),
		), installdefaults.AteletSPIFFEID(installdefaults.SystemNamespace), "", "",
			WithDialCredentials(func(string) (credentials.TransportCredentials, error) {
				return nil, credErr
			}))
		t.Cleanup(d.Close)

		_, _, err := d.DialForAteletOnNode("node1")
		if !errors.Is(err, credErr) || errors.Is(err, ErrNoAteletOnNode) {
			t.Fatalf("DialForAteletOnNode = %v, want %v and not ErrNoAteletOnNode", err, credErr)
		}
		if got := d.conns.Len(); got != 0 {
			t.Errorf("pool holds %d conns, want 0", got)
		}
	})

	t.Run("dials and caches the node's atelet", func(t *testing.T) {
		d := NewAteletDialer(newTestAteletIndexer(t,
			ateletPod("atelet-1", "uid-1", "node1", "10.0.0.1"),
		), installdefaults.AteletSPIFFEID(installdefaults.SystemNamespace), "", "")
		t.Cleanup(d.Close)
		if d.poolSize != DefaultAteletConnPoolSize {
			t.Errorf("default poolSize = %d, want %d", d.poolSize, DefaultAteletConnPoolSize)
		}
		var credsUID string
		d.dialCredentials = func(expectedPodUID string) (credentials.TransportCredentials, error) {
			credsUID = expectedPodUID
			return insecure.NewCredentials(), nil
		}

		conn, release1, err := d.DialForAteletOnNode("node1")
		if err != nil {
			t.Fatalf("DialForAteletOnNode: %v", err)
		}
		defer release1()
		if credsUID != "uid-1" {
			t.Errorf("credentials pinned to pod UID %q, want %q", credsUID, "uid-1")
		}
		again, release2, err := d.DialForAteletOnNode("node1")
		if err != nil {
			t.Fatalf("DialForAteletOnNode (cached): %v", err)
		}
		defer release2()
		if again != conn {
			t.Error("second DialForAteletOnNode returned a different connection, want the cached one")
		}
	})

	t.Run("redials when the atelet pod's IP changes", func(t *testing.T) {
		idx := newTestAteletIndexer(t, ateletPod("atelet-1", "uid-1", "node1", "10.0.0.1"))
		d := NewAteletDialer(idx, installdefaults.AteletSPIFFEID(installdefaults.SystemNamespace), "", "",
			WithDialCredentials(func(string) (credentials.TransportCredentials, error) {
				return insecure.NewCredentials(), nil
			}))
		t.Cleanup(d.Close)

		old, releaseOld, err := d.DialForAteletOnNode("node1")
		if err != nil {
			t.Fatalf("DialForAteletOnNode: %v", err)
		}
		releaseOld()

		// Same pod UID, new IP, as after a node restart.
		if err := idx.Update(ateletPod("atelet-1", "uid-1", "node1", "10.0.0.9")); err != nil {
			t.Fatalf("updating pod in indexer: %v", err)
		}
		fresh, releaseFresh, err := d.DialForAteletOnNode("node1")
		if err != nil {
			t.Fatalf("DialForAteletOnNode after IP change: %v", err)
		}
		defer releaseFresh()

		if fresh == old {
			t.Fatal("DialForAteletOnNode returned the stale connection after the IP changed")
		}
		if got, want := fresh.Target(), "10.0.0.9:"+ateletPort; got != want {
			t.Errorf("dial target = %q, want %q", got, want)
		}
		if got := old.GetState(); got != connectivity.Shutdown {
			t.Errorf("idle stale conn state = %v, want %v", got, connectivity.Shutdown)
		}
		if d.conns.Len() != 1 {
			t.Errorf("pool holds %d conns, want 1", d.conns.Len())
		}
		again, releaseAgain, err := d.DialForAteletOnNode("node1")
		if err != nil || again != fresh {
			t.Errorf("DialForAteletOnNode = %v, %v, want the new cached connection", again, err)
		}
		if releaseAgain != nil {
			releaseAgain()
		}
	})

	t.Run("drains active conn on stale IP replacement until released", func(t *testing.T) {
		idx := newTestAteletIndexer(t, ateletPod("atelet-1", "uid-1", "node1", "10.0.0.1"))
		d := NewAteletDialer(idx, installdefaults.AteletSPIFFEID(installdefaults.SystemNamespace), "", "",
			WithDialCredentials(func(string) (credentials.TransportCredentials, error) {
				return insecure.NewCredentials(), nil
			}),
		)
		t.Cleanup(d.Close)

		old, releaseOld, err := d.DialForAteletOnNode("node1")
		if err != nil {
			t.Fatalf("DialForAteletOnNode: %v", err)
		}
		if err := idx.Update(ateletPod("atelet-1", "uid-1", "node1", "10.0.0.9")); err != nil {
			t.Fatalf("updating pod in indexer: %v", err)
		}
		fresh, releaseFresh, err := d.DialForAteletOnNode("node1")
		if err != nil {
			t.Fatalf("DialForAteletOnNode after IP change: %v", err)
		}
		defer releaseFresh()

		if fresh == old {
			t.Fatal("DialForAteletOnNode returned the stale connection after the IP changed")
		}
		if got := old.GetState(); got == connectivity.Shutdown {
			t.Fatal("active stale conn was closed before caller released it")
		}
		releaseOld()
		if got := old.GetState(); got != connectivity.Shutdown {
			t.Errorf("evicted stale conn state after release = %v, want %v", got, connectivity.Shutdown)
		}
		if got := fresh.GetState(); got == connectivity.Shutdown {
			t.Error("fresh conn was closed when old conn was released")
		}
		if d.conns.Len() != 1 {
			t.Errorf("pool holds %d conns, want 1", d.conns.Len())
		}
	})

	t.Run("redials with new credentials when a replacement pod reuses the IP", func(t *testing.T) {
		oldPod := ateletPod("atelet-1", "uid-1", "node1", "10.0.0.1")
		idx := newTestAteletIndexer(t, oldPod)
		var credsUIDs []string
		d := NewAteletDialer(idx, installdefaults.AteletSPIFFEID(installdefaults.SystemNamespace), "", "",
			WithDialCredentials(func(uid string) (credentials.TransportCredentials, error) {
				credsUIDs = append(credsUIDs, uid)
				return insecure.NewCredentials(), nil
			}),
		)
		t.Cleanup(d.Close)

		first, releaseFirst, err := d.DialForAteletOnNode("node1")
		if err != nil {
			t.Fatalf("DialForAteletOnNode: %v", err)
		}
		releaseFirst()

		if err := idx.Delete(oldPod); err != nil {
			t.Fatalf("deleting old pod: %v", err)
		}
		if err := idx.Add(ateletPod("atelet-2", "uid-2", "node1", "10.0.0.1")); err != nil {
			t.Fatalf("adding replacement pod: %v", err)
		}

		second, releaseSecond, err := d.DialForAteletOnNode("node1")
		if err != nil {
			t.Fatalf("DialForAteletOnNode after replacement: %v", err)
		}
		defer releaseSecond()

		if second == first {
			t.Fatal("DialForAteletOnNode reused connection pinned to the replaced pod UID")
		}
		if d.conns.Len() != 2 {
			t.Errorf("pool holds %d conns, want 2 (old UID + replacement UID)", d.conns.Len())
		}
		if !slices.Equal(credsUIDs, []string{"uid-1", "uid-2"}) {
			t.Errorf("credential UIDs = %v, want [uid-1 uid-2]", credsUIDs)
		}
	})

	t.Run("reports no atelet when the pod is deleted between the byNode and byUID lookups", func(t *testing.T) {
		pod := ateletPod("atelet-1", "uid-1", "node1", "10.0.0.1")
		idx := &deleteOnUIDLookup{Indexer: newTestAteletIndexer(t, pod), pod: pod}
		d := NewAteletDialer(idx, installdefaults.AteletSPIFFEID(installdefaults.SystemNamespace), "", "",
			WithDialCredentials(func(string) (credentials.TransportCredentials, error) {
				return insecure.NewCredentials(), nil
			}),
		)
		t.Cleanup(d.Close)

		if _, _, err := d.DialForAteletOnNode("node1"); !errors.Is(err, ErrNoAteletOnNode) {
			t.Fatalf("DialForAteletOnNode error = %v, want ErrNoAteletOnNode", err)
		}
		if got := d.conns.Len(); got != 0 {
			t.Errorf("pool holds %d conns, want 0", got)
		}
	})

	t.Run("concurrent callers share one conn after the IP changes", func(t *testing.T) {
		idx := newTestAteletIndexer(t, ateletPod("atelet-1", "uid-1", "node1", "10.0.0.1"))
		d := NewAteletDialer(idx, installdefaults.AteletSPIFFEID(installdefaults.SystemNamespace), "", "",
			WithDialCredentials(func(string) (credentials.TransportCredentials, error) {
				return insecure.NewCredentials(), nil
			}))
		t.Cleanup(d.Close)
		_, releaseInit, err := d.DialForAteletOnNode("node1")
		if err != nil {
			t.Fatalf("DialForAteletOnNode: %v", err)
		}
		releaseInit()
		if err := idx.Update(ateletPod("atelet-1", "uid-1", "node1", "10.0.0.9")); err != nil {
			t.Fatalf("updating pod in indexer: %v", err)
		}

		const callers = 32
		conns := make([]*grpc.ClientConn, callers)
		var wg sync.WaitGroup
		for i := range callers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				conn, release, err := d.DialForAteletOnNode("node1")
				if err != nil {
					t.Errorf("DialForAteletOnNode: %v", err)
					return
				}
				defer release()
				conns[i] = conn
			}()
		}
		wg.Wait()

		for i, conn := range conns {
			if conn != conns[0] {
				t.Fatalf("caller %d got a different conn than caller 0", i)
			}
		}
		if got, want := conns[0].Target(), "10.0.0.9:"+ateletPort; got != want {
			t.Errorf("shared conn target = %q, want %q", got, want)
		}
		if got := conns[0].GetState(); got == connectivity.Shutdown {
			t.Error("shared conn was closed by a concurrent caller")
		}
		if d.conns.Len() != 1 {
			t.Errorf("pool holds %d conns, want 1", d.conns.Len())
		}
	})

	t.Run("dials through the context dialer", func(t *testing.T) {
		dialed := make(chan string, 1)
		d := NewAteletDialer(newTestAteletIndexer(t,
			ateletPod("atelet-1", "uid-1", "node1", "10.0.0.1"),
		), installdefaults.AteletSPIFFEID(installdefaults.SystemNamespace), "", "", WithDialCredentials(func(string) (credentials.TransportCredentials, error) {
			return insecure.NewCredentials(), nil
		}), WithContextDialer(func(_ context.Context, addr string) (net.Conn, error) {
			select {
			case dialed <- addr:
			default:
			}
			return nil, errors.New("refused by test")
		}))
		t.Cleanup(d.Close)

		conn, release, err := d.DialForAteletOnNode("node1")
		if err != nil {
			t.Fatalf("DialForAteletOnNode: %v", err)
		}
		defer release()
		conn.Connect()

		select {
		case got := <-dialed:
			if want := "10.0.0.1:" + ateletPort; got != want {
				t.Errorf("context dialer got address %q, want %q", got, want)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("context dialer was never called")
		}
	})

	t.Run("closes idle conns evicted from the pool", func(t *testing.T) {
		d := NewAteletDialer(newTestAteletIndexer(t,
			ateletPod("atelet-1", "uid-1", "node1", "10.0.0.1"),
			ateletPod("atelet-2", "uid-2", "node2", "10.0.0.2"),
		), installdefaults.AteletSPIFFEID(installdefaults.SystemNamespace), "", "",
			WithDialCredentials(func(string) (credentials.TransportCredentials, error) {
				return insecure.NewCredentials(), nil
			}),
			WithConnPoolSize(1),
		)
		t.Cleanup(d.Close)

		first, releaseFirst, err := d.DialForAteletOnNode("node1")
		if err != nil {
			t.Fatalf("DialForAteletOnNode(node1): %v", err)
		}
		releaseFirst()

		_, releaseSecond, err := d.DialForAteletOnNode("node2")
		if err != nil {
			t.Fatalf("DialForAteletOnNode(node2): %v", err)
		}
		defer releaseSecond()

		if got := first.GetState(); got != connectivity.Shutdown {
			t.Errorf("idle evicted conn state = %v, want %v (closed on eviction)", got, connectivity.Shutdown)
		}
	})

	t.Run("drains active conns over capacity until all callers release", func(t *testing.T) {
		d := NewAteletDialer(newTestAteletIndexer(t,
			ateletPod("atelet-1", "uid-1", "node1", "10.0.0.1"),
			ateletPod("atelet-2", "uid-2", "node2", "10.0.0.2"),
		), installdefaults.AteletSPIFFEID(installdefaults.SystemNamespace), "", "",
			WithDialCredentials(func(string) (credentials.TransportCredentials, error) {
				return insecure.NewCredentials(), nil
			}),
			WithConnPoolSize(1),
		)
		t.Cleanup(d.Close)

		first, release1, err := d.DialForAteletOnNode("node1")
		if err != nil {
			t.Fatalf("DialForAteletOnNode(node1) #1: %v", err)
		}
		firstAgain, release2, err := d.DialForAteletOnNode("node1")
		if err != nil {
			t.Fatalf("DialForAteletOnNode(node1) #2: %v", err)
		}
		if firstAgain != first {
			t.Fatal("second checkout of node1 did not reuse pooled conn")
		}

		// Dialing node2 exceeds the 1-slot pool, but node1 stays open while
		// callers hold references.
		_, releaseSecond, err := d.DialForAteletOnNode("node2")
		if err != nil {
			t.Fatalf("DialForAteletOnNode(node2): %v", err)
		}
		defer releaseSecond()

		if got := first.GetState(); got == connectivity.Shutdown {
			t.Fatal("active conn closed while 2 callers still held references")
		}

		// Calling release1 twice must be idempotent and leave release2's ref intact.
		release1()
		release1()
		if got := first.GetState(); got == connectivity.Shutdown {
			t.Fatal("active conn closed while 1 caller still held a reference")
		}

		// Last release closes node1 because the pool is over capacity.
		release2()
		if got := first.GetState(); got != connectivity.Shutdown {
			t.Errorf("over-capacity conn state after final release = %v, want %v", got, connectivity.Shutdown)
		}
	})

	t.Run("non-positive pool size panics", func(t *testing.T) {
		defer func() {
			if recover() == nil {
				t.Fatal("NewAteletDialer with pool size 0 did not panic")
			}
		}()
		NewAteletDialer(newTestAteletIndexer(t), installdefaults.AteletSPIFFEID(installdefaults.SystemNamespace), "", "", WithConnPoolSize(0))
	})

	t.Run("Close closes pooled atelet conns and rejects dials", func(t *testing.T) {
		d := NewAteletDialer(newTestAteletIndexer(t,
			ateletPod("atelet-1", "uid-1", "node1", "10.0.0.1"),
		), installdefaults.AteletSPIFFEID(installdefaults.SystemNamespace), "", "",
			WithDialCredentials(func(string) (credentials.TransportCredentials, error) {
				return insecure.NewCredentials(), nil
			}),
		)

		conn, release, err := d.DialForAteletOnNode("node1")
		if err != nil {
			t.Fatalf("DialForAteletOnNode: %v", err)
		}
		release()

		d.Close()

		if got := conn.GetState(); got != connectivity.Shutdown {
			t.Errorf("conn state after Close = %v, want %v", got, connectivity.Shutdown)
		}
		if _, _, err := d.DialForAteletOnNode("node1"); !errors.Is(err, grpcpool.ErrClosed) {
			t.Errorf("DialForAteletOnNode after Close error = %v, want grpcpool.ErrClosed", err)
		}
	})
}
