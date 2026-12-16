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

package router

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
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/wrapperspb"
	"sigs.k8s.io/yaml"

	clusterv3 "github.com/envoyproxy/go-control-plane/envoy/config/cluster/v3"
	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	listenerv3 "github.com/envoyproxy/go-control-plane/envoy/config/listener/v3"
	routev3 "github.com/envoyproxy/go-control-plane/envoy/config/route/v3"
	streamaccesslogv3 "github.com/envoyproxy/go-control-plane/envoy/extensions/access_loggers/stream/v3"
	setfilterstatecommonv3 "github.com/envoyproxy/go-control-plane/envoy/extensions/filters/common/set_filter_state/v3"
	httpdynamicmodulesv3 "github.com/envoyproxy/go-control-plane/envoy/extensions/filters/http/dynamic_modules/v3"
	extprocv3filter "github.com/envoyproxy/go-control-plane/envoy/extensions/filters/http/ext_proc/v3"
	headermutationv3 "github.com/envoyproxy/go-control-plane/envoy/extensions/filters/http/header_mutation/v3"
	setfilterstatev3 "github.com/envoyproxy/go-control-plane/envoy/extensions/filters/http/set_filter_state/v3"
	hcmv3 "github.com/envoyproxy/go-control-plane/envoy/extensions/filters/network/http_connection_manager/v3"
	tlsv3 "github.com/envoyproxy/go-control-plane/envoy/extensions/transport_sockets/tls/v3"
	httpv3 "github.com/envoyproxy/go-control-plane/envoy/extensions/upstreams/http/v3"
	discoverygrpc "github.com/envoyproxy/go-control-plane/envoy/service/discovery/v3"
	secretgrpc "github.com/envoyproxy/go-control-plane/envoy/service/secret/v3"
	cachev3 "github.com/envoyproxy/go-control-plane/pkg/cache/v3"
	resourcev3 "github.com/envoyproxy/go-control-plane/pkg/resource/v3"

	"go.ate.dev/substrate/cmd/atenet/internal/router/extproc"
	"go.ate.dev/substrate/cmd/atenet/internal/router/ingress"
	"go.ate.dev/substrate/internal/atenet"
	atunnelingress "go.ate.dev/substrate/internal/atunnel/ingress"
)

func TestActorRoutingFilterStateFilter(t *testing.T) {
	for _, tc := range []struct {
		name             string
		captureAuthority bool
		want             map[string]string
	}{
		{
			name: "ordinary ingress",
			want: map[string]string{
				extproc.TargetActorFilterStateKey: "%CEL(request.headers['ate-target-actor'])%",
			},
		},
		{
			name:             "CONNECT termination",
			captureAuthority: true,
			want: map[string]string{
				extproc.TargetActorFilterStateKey:      "%CEL(request.headers['ate-target-actor'])%",
				extproc.ConnectAuthorityFilterStateKey: "%REQ(:authority)%",
				connectPoolFilterStateKey:              "%CEL(request.headers['ate-target-actor'])%|%REQ(:authority)%",
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			filter := actorRoutingFilterStateFilter(tc.captureAuthority)
			config := &setfilterstatev3.Config{}
			if err := filter.GetTypedConfig().UnmarshalTo(config); err != nil {
				t.Fatalf("unmarshal set_filter_state config: %v", err)
			}

			if len(config.GetOnRequestHeaders()) != len(tc.want) {
				t.Fatalf("captured values = %d, want %d", len(config.GetOnRequestHeaders()), len(tc.want))
			}
			for _, value := range config.GetOnRequestHeaders() {
				key := value.GetObjectKey()
				format := value.GetFormatString().GetTextFormatSource().GetInlineString()
				if format != tc.want[key] {
					t.Errorf("capture %q = %q, want %q", key, format, tc.want[key])
				}
				if key != extproc.ConnectAuthorityFilterStateKey && key != connectPoolFilterStateKey && strings.Contains(strings.ToLower(format), ":authority") {
					t.Errorf("capture %q derives actor routing from authority", key)
				}
				// Only the pool key may be hashable: it partitions main_internal's
				// connections by actor and authority, and a second hashable value
				// would split the pool.
				wantFactory := "envoy.string"
				if key == connectPoolFilterStateKey {
					wantFactory = "envoy.hashable_string"
				}
				if value.GetFactoryKey() != wantFactory {
					t.Errorf("capture %q uses factory %q, want %q", key, value.GetFactoryKey(), wantFactory)
				}
			}
		})
	}
}

// assertDualStackIngress checks an ingress listener keeps its 0.0.0.0 primary
// and gains exactly one "::" socket on the same port.
func assertDualStackIngress(t *testing.T, l *listenerv3.Listener, wantPort uint32) {
	t.Helper()

	sa := l.GetAddress().GetSocketAddress()
	if sa.GetAddress() != "0.0.0.0" {
		t.Errorf("Expected address '0.0.0.0', got %s", sa.GetAddress())
	}
	if sa.GetPortValue() != wantPort {
		t.Errorf("Expected port %d, got %d", wantPort, sa.GetPortValue())
	}

	addrs := l.GetAdditionalAddresses()
	if len(addrs) != 1 {
		t.Fatalf("Expected 1 additional address on %s, got %d", l.GetName(), len(addrs))
	}

	asa := addrs[0].GetAddress().GetSocketAddress()
	if asa.GetAddress() != "::" {
		t.Errorf("Expected additional address '::', got %s", asa.GetAddress())
	}
	if asa.GetIpv4Compat() {
		t.Error("Expected additional address Ipv4Compat to be false")
	}
	if asa.GetPortValue() != wantPort {
		t.Errorf("Expected additional port %d, got %d", wantPort, asa.GetPortValue())
	}
}

func assertHCMWebsocketUpgrade(t *testing.T, l *listenerv3.Listener) {
	t.Helper()
	if len(l.GetFilterChains()) == 0 || len(l.GetFilterChains()[0].GetFilters()) == 0 {
		t.Fatalf("Expected at least one filter chain and filter")
	}
	filter := l.GetFilterChains()[0].GetFilters()[0]
	if filter.GetName() != "envoy.filters.network.http_connection_manager" {
		t.Errorf("Expected HCM filter, got '%s'", filter.GetName())
	}

	hcmAny := filter.GetTypedConfig()
	hcm := &hcmv3.HttpConnectionManager{}
	if err := hcmAny.UnmarshalTo(hcm); err != nil {
		t.Fatalf("Failed to unmarshal HCM config: %v", err)
	}

	if len(hcm.GetUpgradeConfigs()) == 0 {
		t.Errorf("Expected UpgradeConfigs to be populated")
	} else {
		upgradeFound := false
		for _, cfg := range hcm.GetUpgradeConfigs() {
			if cfg.GetUpgradeType() == "websocket" {
				upgradeFound = true
				break
			}
		}
		if !upgradeFound {
			t.Errorf("Expected 'websocket' in UpgradeConfigs")
		}
	}
}

// setIngressTLS enables the HTTPS listener with the client authentication
// every TLS listener requires.
func setIngressTLS(server *XdsServer) {
	server.SetTlsConfig(8443, "/run/servicedns.podcert.ate.dev/credential-bundle.pem")
	server.SetDownstreamClientAuth("/run/podidentity.podcert.ate.dev/trust-bundle.pem", []string{"spiffe://cluster.local/ns/demo/sa/client"})
}

func TestXdsServer_UpdateSnapshot(t *testing.T) {
	server := NewXdsServer(18000)
	server.SetConfig(50052, "10.0.0.1")
	setIngressTLS(server)

	err := server.UpdateSnapshot()
	if err != nil {
		t.Fatalf("UpdateSnapshot failed: %v", err)
	}

	res, err := server.snapshot.GetSnapshot(NodeID)
	if err != nil {
		t.Fatalf("Failed to get generated snapshot: %v", err)
	}

	snap, ok := res.(*cachev3.Snapshot)
	if !ok {
		t.Fatalf("Snapshot doesn't conform to type *cachev3.Snapshot, got %T", res)
	}

	// Check consistent snapshot
	if err := snap.Consistent(); err != nil {
		t.Fatalf("Integrity check failed on snapshot: %v", err)
	}

	// Verify clusters generated
	clustersMap := snap.GetResources(resourcev3.ClusterType)
	if len(clustersMap) != 2 {
		t.Errorf("Expected 2 cluster definitions, got %d", len(clustersMap))
	}

	if raw, exists := clustersMap["ate-cluster"]; !exists {
		t.Error("Static 'ate-cluster' is missing from clusters")
	} else {
		c := raw.(*clusterv3.Cluster)
		if c.GetName() != "ate-cluster" {
			t.Errorf("Expected name 'ate-cluster', got %s", c.GetName())
		}

		// Validate Endpoint address mapped from Server parameters
		eps := c.GetLoadAssignment().GetEndpoints()[0].GetLbEndpoints()[0].GetEndpoint().GetAddress().GetSocketAddress()
		if eps.GetAddress() != "10.0.0.1" {
			t.Errorf("Expected address '10.0.0.1', got %s", eps.GetAddress())
		}
		if eps.GetPortValue() != 50052 {
			t.Errorf("Expected port 50052, got %d", eps.GetPortValue())
		}
	}

	if raw, exists := clustersMap[OriginalDstClusterName]; !exists {
		t.Errorf("'%s' is missing from clusters", OriginalDstClusterName)
	} else {
		c := raw.(*clusterv3.Cluster)
		if c.GetName() != OriginalDstClusterName {
			t.Errorf("Expected '%s', got %s", OriginalDstClusterName, c.GetName())
		}
		if c.GetType() != clusterv3.Cluster_ORIGINAL_DST {
			t.Errorf("Expected ORIGINAL_DST cluster, got %s", c.GetType())
		}
	}

	// Verify Virtual Hosts generated inside Route configuration
	routesMap := snap.GetResources(resourcev3.RouteType)
	if len(routesMap) != 1 {
		t.Fatalf("Expected 1 route configuration object, got %d", len(routesMap))
	}

	if raw, exists := routesMap[RouteName]; !exists {
		t.Errorf("Route name '%s' is missing from snapshot routes configuration", RouteName)
	} else {
		rc := raw.(*routev3.RouteConfiguration)
		if rc.GetName() != RouteName {
			t.Errorf("Expected route name '%s', got %s", RouteName, rc.GetName())
		}

		if len(rc.GetVirtualHosts()) != 1 {
			t.Fatalf("Expected 1 VirtualHost definition for static routes case, got %d", len(rc.GetVirtualHosts()))
		}

		vh := rc.GetVirtualHosts()[0]
		if len(vh.GetDomains()) != 1 || vh.GetDomains()[0] != "*" {
			t.Errorf("Expected domain '*', got %v", vh.GetDomains())
		}

		if len(vh.GetRoutes()) != 1 {
			t.Fatalf("Expected 1 route in fallback VirtualHost, got %d", len(vh.GetRoutes()))
		}

		fallbackRoute := vh.GetRoutes()[0]
		if fallbackRoute.GetMatch().GetPrefix() != "/" {
			t.Errorf("Expected path mapping prefix '/', got '%s'", fallbackRoute.GetMatch().GetPrefix())
		}
	}

	// Verify listeners generated
	listenersMap := snap.GetResources(resourcev3.ListenerType)
	if len(listenersMap) != 1 {
		t.Fatalf("Expected 1 listener definition, got %d", len(listenersMap))
	}

	if raw, exists := listenersMap[IngressHTTPSListener]; !exists {
		t.Errorf("Listener name '%s' is missing from snapshot listeners", IngressHTTPSListener)
	} else {
		l := raw.(*listenerv3.Listener)
		assertDualStackIngress(t, l, 8443)

		assertHCMWebsocketUpgrade(t, l)
	}
}

func TestXdsServer_UpdateSnapshot_WithHttps(t *testing.T) {
	const certPath = "/run/servicedns.podcert.ate.dev/credential-bundle.pem"

	server := NewXdsServer(18000)
	server.SetConfig(50053, "127.0.0.1")
	server.SetTlsConfig(8443, certPath)
	server.SetDownstreamClientAuth("/run/podidentity.podcert.ate.dev/trust-bundle.pem", []string{"spiffe://cluster.local/ns/demo/sa/client"})

	err := server.UpdateSnapshot()
	if err != nil {
		t.Fatalf("UpdateSnapshot failed: %v", err)
	}

	res, err := server.snapshot.GetSnapshot(NodeID)
	if err != nil {
		t.Fatalf("Failed to get snapshot: %v", err)
	}

	snap, ok := res.(*cachev3.Snapshot)
	if !ok {
		t.Fatalf("Snapshot doesn't conform to type *cachev3.Snapshot, got %T", res)
	}

	listenersMap := snap.GetResources(resourcev3.ListenerType)
	if len(listenersMap) != 1 {
		t.Fatalf("Expected 1 listener definition, got %d", len(listenersMap))
	}

	if raw, exists := listenersMap[IngressHTTPSListener]; !exists {
		t.Errorf("Listener name '%s' is missing from snapshot listeners", IngressHTTPSListener)
	} else {
		l := raw.(*listenerv3.Listener)
		assertDualStackIngress(t, l, 8443)

		// Verify the TLS config references the serving cert via SDS rather
		// than embedding it: inline filename DataSources are read only once
		// at listener creation, so rotations would never be picked up.
		fc := l.GetFilterChains()[0]
		ts := fc.GetTransportSocket()
		if ts.GetName() != "envoy.transport_sockets.tls" {
			t.Errorf("Expected transport socket 'envoy.transport_sockets.tls', got '%s'", ts.GetName())
		}
		dtc := &tlsv3.DownstreamTlsContext{}
		if err := ts.GetTypedConfig().UnmarshalTo(dtc); err != nil {
			t.Fatalf("Failed to unmarshal DownstreamTlsContext: %v", err)
		}
		if got := dtc.GetCommonTlsContext().GetTlsCertificates(); len(got) != 0 {
			t.Errorf("Expected no inline TlsCertificates, got %d", len(got))
		}
		sds := dtc.GetCommonTlsContext().GetTlsCertificateSdsSecretConfigs()
		if len(sds) != 1 {
			t.Fatalf("Expected 1 SDS secret config, got %d", len(sds))
		}
		if sds[0].GetName() != HTTPSCertSecretName {
			t.Errorf("Expected SDS secret name '%s', got '%s'", HTTPSCertSecretName, sds[0].GetName())
		}
		if sds[0].GetSdsConfig().GetAds() == nil {
			t.Error("Expected SDS config to use the ADS config source")
		}
	}

	// Verify the Secret resource carries the cert by filename with a watched
	// directory, so Envoy re-reads the files when kubelet rotates the
	// projected volume.
	secretsMap := snap.GetResources(resourcev3.SecretType)
	if len(secretsMap) != 2 {
		t.Fatalf("Expected 2 secret definitions, got %d", len(secretsMap))
	}
	raw, exists := secretsMap[HTTPSCertSecretName]
	if !exists {
		t.Fatalf("Secret '%s' is missing from snapshot secrets", HTTPSCertSecretName)
	}
	secret := raw.(*tlsv3.Secret)
	tlsCert := secret.GetTlsCertificate()
	if got := tlsCert.GetCertificateChain().GetFilename(); got != certPath {
		t.Errorf("Expected certificate chain filename '%s', got '%s'", certPath, got)
	}
	if got := tlsCert.GetPrivateKey().GetFilename(); got != certPath {
		t.Errorf("Expected private key filename '%s', got '%s'", certPath, got)
	}
	if got, want := tlsCert.GetWatchedDirectory().GetPath(), "/run/servicedns.podcert.ate.dev"; got != want {
		t.Errorf("Expected watched directory '%s', got '%s'", want, got)
	}
}

// TestXdsServer_UpdateSnapshot_ConnectDisabledByDefault locks in that the
// CONNECT-terminating listener and cluster are opt-in: with SetConnectTLSPort
// never called, UpdateSnapshot must produce exactly the same resources as if
// CONNECT support didn't exist, matching the HTTPS listener's existing
// httpsPort>0 gating convention.
func TestXdsServer_UpdateSnapshot_ConnectDisabledByDefault(t *testing.T) {
	server := NewXdsServer(18000)
	server.SetConfig(50053, "127.0.0.1")
	setIngressTLS(server)

	if err := server.UpdateSnapshot(); err != nil {
		t.Fatalf("UpdateSnapshot failed: %v", err)
	}
	res, err := server.snapshot.GetSnapshot(NodeID)
	if err != nil {
		t.Fatalf("Failed to get snapshot: %v", err)
	}
	snap := res.(*cachev3.Snapshot)

	clustersMap := snap.GetResources(resourcev3.ClusterType)
	if _, exists := clustersMap[MainInternalName]; exists {
		t.Errorf("%s cluster must not be built when CONNECT is disabled", MainInternalName)
	}
	if len(clustersMap) != 2 {
		t.Errorf("Expected 2 cluster definitions with CONNECT disabled, got %d", len(clustersMap))
	}

	listenersMap := snap.GetResources(resourcev3.ListenerType)
	for _, name := range []string{"connect_terminate_tls", MainInternalName} {
		if _, exists := listenersMap[name]; exists {
			t.Errorf("listener %q must not be built when CONNECT is disabled", name)
		}
	}
	if len(listenersMap) != 1 {
		t.Errorf("Expected only the HTTPS listener with CONNECT disabled, got %d listeners", len(listenersMap))
	}
}

// TestXdsServer_UpdateSnapshot_WithConnect enables the CONNECT listener and
// checks the resources it needs are wired up, including that it triggers the
// shared cert secret even when the ordinary HTTPS listener (httpsPort) is left
// disabled.
func TestXdsServer_UpdateSnapshot_WithConnect(t *testing.T) {
	const certPath = "/run/servicedns.podcert.ate.dev/credential-bundle.pem"

	server := NewXdsServer(18000)
	server.SetConfig(50053, "127.0.0.1")
	server.SetConnectTLSPort(8444)
	// httpsPort left at 0: only the CONNECT-TLS listener wants the cert here.
	server.SetTlsConfig(0, certPath)
	server.SetDownstreamClientAuth("/run/podidentity.podcert.ate.dev/trust-bundle.pem", []string{"spiffe://cluster.local/ns/demo/sa/client"})

	if err := server.UpdateSnapshot(); err != nil {
		t.Fatalf("UpdateSnapshot failed: %v", err)
	}
	res, err := server.snapshot.GetSnapshot(NodeID)
	if err != nil {
		t.Fatalf("Failed to get snapshot: %v", err)
	}
	snap := res.(*cachev3.Snapshot)
	if err := snap.Consistent(); err != nil {
		t.Fatalf("Integrity check failed on snapshot: %v", err)
	}

	clustersMap := snap.GetResources(resourcev3.ClusterType)
	if _, exists := clustersMap[MainInternalName]; !exists {
		t.Errorf("%s cluster missing with CONNECT enabled", MainInternalName)
	}

	listenersMap := snap.GetResources(resourcev3.ListenerType)
	if _, exists := listenersMap[IngressHTTPSListener]; exists {
		t.Error("plain HTTPS listener must not be built when only httpsPort is left disabled")
	}
	if raw, exists := listenersMap["connect_terminate_tls"]; !exists {
		t.Error("connect_terminate_tls listener missing")
	} else {
		l := raw.(*listenerv3.Listener)
		assertDualStackIngress(t, l, 8444)
		assertHCMWebsocketUpgrade(t, l)
		ts := l.GetFilterChains()[0].GetTransportSocket()
		if ts.GetName() != "envoy.transport_sockets.tls" {
			t.Errorf("Expected connect_terminate_tls to be TLS-wrapped, got transport socket %q", ts.GetName())
		}
	}
	if _, exists := listenersMap[MainInternalName]; !exists {
		t.Errorf("%s listener missing with CONNECT enabled", MainInternalName)
	}

	// The TLS CONNECT listener alone must be enough to require the secret.
	secretsMap := snap.GetResources(resourcev3.SecretType)
	if _, exists := secretsMap[HTTPSCertSecretName]; !exists {
		t.Error("cert secret missing even though connect_terminate_tls needs it")
	}
}

// Actor traffic can carry credentials in the query string, so no HCM may log
// the request path with its query.
func TestXdsServer_AccessLogsOmitQueryString(t *testing.T) {
	server := NewXdsServer(18000)
	server.SetConfig(50053, "127.0.0.1")
	server.SetConnectTLSPort(8444)
	setIngressTLS(server)

	if err := server.UpdateSnapshot(); err != nil {
		t.Fatalf("UpdateSnapshot failed: %v", err)
	}
	res, err := server.snapshot.GetSnapshot(NodeID)
	if err != nil {
		t.Fatalf("Failed to get snapshot: %v", err)
	}
	snap := res.(*cachev3.Snapshot)

	hcms := 0
	for name, raw := range snap.GetResources(resourcev3.ListenerType) {
		for _, fc := range raw.(*listenerv3.Listener).GetFilterChains() {
			for _, f := range fc.GetFilters() {
				if f.GetName() != "envoy.filters.network.http_connection_manager" {
					continue
				}
				hcms++
				hcm := &hcmv3.HttpConnectionManager{}
				if err := f.GetTypedConfig().UnmarshalTo(hcm); err != nil {
					t.Fatalf("listener %s: unmarshal HCM: %v", name, err)
				}
				if len(hcm.GetAccessLog()) == 0 {
					t.Errorf("listener %s: HCM has no access log", name)
				}
				for _, al := range hcm.GetAccessLog() {
					stdout := &streamaccesslogv3.StdoutAccessLog{}
					if err := al.GetTypedConfig().UnmarshalTo(stdout); err != nil {
						t.Fatalf("listener %s: unmarshal access log: %v", name, err)
					}
					// An unset format means Envoy's default, which logs the query.
					format := stdout.GetLogFormat().GetTextFormatSource().GetInlineString()
					if !strings.Contains(format, "%PATH(NQ:") {
						t.Errorf("listener %s: access log format %q does not strip the query string", name, format)
					}
				}
			}
		}
	}
	if hcms == 0 {
		t.Fatal("snapshot has no HTTP connection managers")
	}
}

// Every HCM serves client-controlled requests, either directly or from inside
// a client's CONNECT tunnel.
func TestXdsServer_ClientFacingHCMLimits(t *testing.T) {
	server := NewXdsServer(18000)
	server.SetConfig(50053, "127.0.0.1")
	server.SetConnectTLSPort(8444)
	setIngressTLS(server)

	var got []string
	for name, l := range snapshotListeners(t, server) {
		for _, fc := range l.GetFilterChains() {
			for _, f := range fc.GetFilters() {
				if f.GetName() != "envoy.filters.network.http_connection_manager" {
					continue
				}
				got = append(got, name)
				hcm := &hcmv3.HttpConnectionManager{}
				if err := f.GetTypedConfig().UnmarshalTo(hcm); err != nil {
					t.Fatalf("listener %s: unmarshal HCM: %v", name, err)
				}
				h2 := hcm.GetHttp2ProtocolOptions()
				if want := name == "connect_terminate_tls"; h2.GetAllowConnect() != want {
					t.Errorf("listener %s: allow_connect = %v, want %v", name, h2.GetAllowConnect(), want)
				}
				if v := h2.GetMaxConcurrentStreams().GetValue(); v != downstreamMaxConcurrentStreams {
					t.Errorf("listener %s: max_concurrent_streams = %d, want %d", name, v, downstreamMaxConcurrentStreams)
				}
				if v := h2.GetInitialStreamWindowSize().GetValue(); v != downstreamInitialWindowSize {
					t.Errorf("listener %s: initial_stream_window_size = %d, want %d", name, v, downstreamInitialWindowSize)
				}
				if v := h2.GetInitialConnectionWindowSize().GetValue(); v != downstreamInitialWindowSize {
					t.Errorf("listener %s: initial_connection_window_size = %d, want %d", name, v, downstreamInitialWindowSize)
				}
			}
		}
	}
	slices.Sort(got)
	if want := []string{"connect_terminate_tls", IngressHTTPSListener, MainInternalName}; !slices.Equal(got, slices.Sorted(slices.Values(want))) {
		t.Errorf("HCM listeners = %v, want %v", got, want)
	}
}

func TestXdsServer_Serve_Shutdown(t *testing.T) {
	server := NewXdsServer(18000)
	server.SetConfig(50053, "127.0.0.1")

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Failed to create tcp listener: %v", err)
	}
	defer lis.Close()

	ctx, cancel := context.WithCancel(context.Background())
	errChan := make(chan error, 1)

	go func() {
		errChan <- server.Serve(ctx, lis)
	}()

	// Cancel the context to trigger graceful stop
	cancel()

	select {
	case err := <-errChan:
		if err != nil && !strings.Contains(err.Error(), "use of closed network connection") {
			t.Errorf("Serve error returned: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Error("Timeout exceeded waiting for Serve to finish graceful closure")
	}
}

// TestXdsServer_ServesSecretOverSds fetches the serving cert secret over a
// real SDS stream, as Envoy would, covering the SDS registration in Serve.
func TestXdsServer_ServesSecretOverSds(t *testing.T) {
	const certPath = "/run/servicedns.podcert.ate.dev/credential-bundle.pem"

	server := NewXdsServer(18000)
	server.SetConfig(50053, "127.0.0.1")
	server.SetTlsConfig(8443, certPath)
	server.SetDownstreamClientAuth("/run/podidentity.podcert.ate.dev/trust-bundle.pem", []string{"spiffe://cluster.local/ns/demo/sa/client"})

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Failed to create tcp listener: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go server.Serve(ctx, lis)

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("Failed to dial xDS server: %v", err)
	}
	t.Cleanup(func() { conn.Close() })

	streamCtx, streamCancel := context.WithTimeout(ctx, 10*time.Second)
	t.Cleanup(streamCancel)
	stream, err := secretgrpc.NewSecretDiscoveryServiceClient(conn).StreamSecrets(streamCtx)
	if err != nil {
		t.Fatalf("Failed to open SDS stream: %v", err)
	}
	// The ADS cache answers only a request that names every secret.
	if err := stream.Send(&discoverygrpc.DiscoveryRequest{
		Node:          &corev3.Node{Id: NodeID},
		TypeUrl:       resourcev3.SecretType,
		ResourceNames: []string{HTTPSCertSecretName, IngressClientTrustSecretName},
	}); err != nil {
		t.Fatalf("Failed to send SDS discovery request: %v", err)
	}
	resp, err := stream.Recv()
	if err != nil {
		t.Fatalf("Failed to receive SDS discovery response: %v", err)
	}

	var secret *tlsv3.Secret
	for _, r := range resp.GetResources() {
		s := &tlsv3.Secret{}
		if err := r.UnmarshalTo(s); err != nil {
			t.Fatalf("Failed to unmarshal SDS resource into Secret: %v", err)
		}
		if s.GetName() == HTTPSCertSecretName {
			secret = s
		}
	}
	if secret == nil {
		t.Fatalf("Secret '%s' missing from the SDS response", HTTPSCertSecretName)
	}
	tlsCert := secret.GetTlsCertificate()
	if got := tlsCert.GetCertificateChain().GetFilename(); got != certPath {
		t.Errorf("Expected certificate chain filename '%s', got '%s'", certPath, got)
	}
	if got := tlsCert.GetPrivateKey().GetFilename(); got != certPath {
		t.Errorf("Expected private key filename '%s', got '%s'", certPath, got)
	}
	if got, want := tlsCert.GetWatchedDirectory().GetPath(), filepath.Dir(certPath); got != want {
		t.Errorf("Expected watched directory '%s', got '%s'", want, got)
	}
}

// TestXdsServer_AnswersClusterSecretsBeforeListeners replays Envoy's startup
// over delta xDS, which the router manifest must configure. While warming
// clusters, Envoy subscribes only to the secrets the clusters reference, and
// asks for listeners (and their secrets) only after. The server has to answer
// that partial secret request, or Envoy stalls until its 15s
// initial_fetch_timeout.
func TestXdsServer_AnswersClusterSecretsBeforeListeners(t *testing.T) {
	var bootstrap struct {
		DynamicResources struct {
			AdsConfig struct {
				APIType string `json:"api_type"`
			} `json:"ads_config"`
		} `json:"dynamic_resources"`
	}
	if err := yaml.Unmarshal([]byte(envoyConfigFrom(t, routerManifestPath, "atenet-router-envoy-config")), &bootstrap); err != nil {
		t.Fatalf("parsing envoy.yaml: %v", err)
	}
	if got := bootstrap.DynamicResources.AdsConfig.APIType; got != "DELTA_GRPC" {
		t.Fatalf("Router Envoy ads_config.api_type is %q; it must be DELTA_GRPC, since the state-of-the-world ADS cache ignores a partial secret request", got)
	}

	server := NewXdsServer(18000)
	server.SetConfig(50053, "127.0.0.1")
	server.SetTlsConfig(8443, "/run/servicedns.podcert.ate.dev/credential-bundle.pem")
	server.SetDownstreamClientAuth("/run/podidentity.podcert.ate.dev/trust-bundle.pem", []string{"spiffe://cluster.local/ns/demo/sa/client"})
	server.SetUpstreamTls("/run/podidentity.podcert.ate.dev/credential-bundle.pem", "/run/podidentity.podcert.ate.dev/trust-bundle.pem")
	server.SetUpstreamConnect(true)

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Failed to create tcp listener: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go server.Serve(ctx, lis)

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("Failed to dial xDS server: %v", err)
	}
	t.Cleanup(func() { conn.Close() })

	streamCtx, streamCancel := context.WithTimeout(ctx, 10*time.Second)
	t.Cleanup(streamCancel)
	stream, err := discoverygrpc.NewAggregatedDiscoveryServiceClient(conn).DeltaAggregatedResources(streamCtx)
	if err != nil {
		t.Fatalf("Failed to open delta ADS stream: %v", err)
	}

	if err := stream.Send(&discoverygrpc.DeltaDiscoveryRequest{
		Node:    &corev3.Node{Id: NodeID},
		TypeUrl: resourcev3.ClusterType,
	}); err != nil {
		t.Fatalf("Failed to send CDS request: %v", err)
	}
	cds, err := stream.Recv()
	if err != nil {
		t.Fatalf("Failed to receive CDS response: %v", err)
	}
	if got := cds.GetTypeUrl(); got != resourcev3.ClusterType {
		t.Fatalf("Expected a CDS response, got %s", got)
	}

	clusterSecrets := []string{UpstreamCertSecretName, UpstreamTrustSecretName}
	if err := stream.Send(&discoverygrpc.DeltaDiscoveryRequest{
		TypeUrl:                resourcev3.SecretType,
		ResourceNamesSubscribe: clusterSecrets,
	}); err != nil {
		t.Fatalf("Failed to send SDS request: %v", err)
	}
	// A server that ignores the request leaves Recv blocked until streamCtx
	// expires.
	sds, err := stream.Recv()
	if err != nil {
		t.Fatalf("No SDS response for the cluster secrets: %v", err)
	}
	if got := sds.GetTypeUrl(); got != resourcev3.SecretType {
		t.Fatalf("Expected an SDS response, got %s", got)
	}
	var names []string
	for _, r := range sds.GetResources() {
		names = append(names, r.GetName())
	}
	slices.Sort(names)
	if want := slices.Sorted(slices.Values(clusterSecrets)); !slices.Equal(names, want) {
		t.Errorf("Expected SDS response with secrets %v, got %v", want, names)
	}
}

// Symlink names used by kubelet's AtomicWriter in projected volumes.
const (
	dataDirName    = "..data"
	newDataDirName = "..data_tmp"
)

// TestTlsSecret_ProjectedVolumeRotation checks the reload contract the
// secret relies on: a kubelet podCertificate rotation swaps the ..data
// symlink directly inside WatchedDirectory (the move Envoy watches for),
// after which the cert filename resolves to the new bundle. Envoy's actual
// reload behavior is out of unit-test reach and belongs to e2e.
func TestTlsSecret_ProjectedVolumeRotation(t *testing.T) {
	dir := t.TempDir()
	certA := "serving-cert-a"
	certB := "serving-cert-b"
	certPath := filepath.Join(dir, "credential-bundle.pem")
	bundleA := makeServingBundle(t, certA)
	bundleB := makeServingBundle(t, certB)

	const tsDirA = "..2026_07_25_00_00_00.0000000001"
	const tsDirB = "..2026_07_25_00_00_00.0000000002"
	writeProjectedVolume(t, dir, tsDirA, bundleA)

	server := NewXdsServer(18000)
	server.SetTlsConfig(8443, certPath)
	tlsCert := server.buildTlsSecret().GetTlsCertificate()

	chainPath := tlsCert.GetCertificateChain().GetFilename()
	if got := readServingCN(t, chainPath); got != certA {
		t.Fatalf("Expected initial bundle to serve %q, got %q", certA, got)
	}

	swapPath := filepath.Join(tlsCert.GetWatchedDirectory().GetPath(), dataDirName)
	before, err := os.Readlink(swapPath)
	if err != nil {
		t.Fatalf("The rotation symlink is not a direct child of WatchedDirectory: %v", err)
	}

	rotateProjectedVolume(t, dir, tsDirB, tsDirA, bundleB)

	after, err := os.Readlink(swapPath)
	if err != nil {
		t.Fatalf("The rotation symlink left WatchedDirectory after rotation: %v", err)
	}
	if after == before {
		t.Fatalf("Rotation did not retarget the %s symlink (still %q); an in-place write would not trigger Envoy's reload", dataDirName, after)
	}
	if got := readServingCN(t, chainPath); got != certB {
		t.Fatalf("Expected rotated bundle to serve %q, got %q", certB, got)
	}
}

// makeServingBundle returns a podCertificate-style PEM bundle: a PKCS8
// private key followed by a self-signed serving cert with the given CN.
func makeServingBundle(t *testing.T, cn string) []byte {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: cn},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create serving certificate: %v", err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatalf("marshal PKCS8 key: %v", err)
	}
	return append(
		pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}),
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})...,
	)
}

// readServingCN loads the bundle as a key pair (the same file for cert and
// key, as Envoy does) and returns the leaf's common name.
func readServingCN(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read bundle %s: %v", path, err)
	}
	pair, err := tls.X509KeyPair(data, data)
	if err != nil {
		t.Fatalf("load bundle %s as key pair: %v", path, err)
	}
	leaf, err := x509.ParseCertificate(pair.Certificate[0])
	if err != nil {
		t.Fatalf("parse leaf certificate from %s: %v", path, err)
	}
	return leaf.Subject.CommonName
}

// writeProjectedVolume lays dir out like a kubelet projected volume:
// payload in a timestamped dir, reached through the ..data symlink.
func writeProjectedVolume(t *testing.T, dir, tsDir string, bundle []byte) {
	t.Helper()
	if err := os.Mkdir(filepath.Join(dir, tsDir), 0o755); err != nil {
		t.Fatalf("create payload dir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, tsDir, "credential-bundle.pem"), bundle, 0o600); err != nil {
		t.Fatalf("write bundle payload: %v", err)
	}
	if err := os.Symlink(tsDir, filepath.Join(dir, dataDirName)); err != nil {
		t.Fatalf("create ..data symlink: %v", err)
	}
	if err := os.Symlink(filepath.Join(dataDirName, "credential-bundle.pem"), filepath.Join(dir, "credential-bundle.pem")); err != nil {
		t.Fatalf("create bundle symlink: %v", err)
	}
}

// rotateProjectedVolume swaps in a new payload the way kubelet's
// AtomicWriter does: rename a ..data_tmp symlink over ..data.
// https://github.com/kubernetes/kubernetes/blob/24a5b063a5f2b8d6c2d1d9279758109a7b75d4ad/pkg/volume/util/atomic_writer.go#L114-L119
func rotateProjectedVolume(t *testing.T, dir, newTsDir, oldTsDir string, bundle []byte) {
	t.Helper()
	if err := os.Mkdir(filepath.Join(dir, newTsDir), 0o755); err != nil {
		t.Fatalf("create new payload dir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, newTsDir, "credential-bundle.pem"), bundle, 0o600); err != nil {
		t.Fatalf("write new bundle payload: %v", err)
	}
	if err := os.Symlink(newTsDir, filepath.Join(dir, newDataDirName)); err != nil {
		t.Fatalf("create ..data_tmp symlink: %v", err)
	}
	if err := os.Rename(filepath.Join(dir, newDataDirName), filepath.Join(dir, dataDirName)); err != nil {
		t.Fatalf("swap ..data symlink: %v", err)
	}
	if err := os.RemoveAll(filepath.Join(dir, oldTsDir)); err != nil {
		t.Fatalf("remove old payload dir: %v", err)
	}
}

// TestUpstreamTransportSocket_DisablesSessionResumption checks that the
// actor-facing socket never resumes a TLS session. A resumed session carries
// the worker's leaf from the original handshake, and Envoy rejects it once
// that leaf expires.
func TestUpstreamTransportSocket_DisablesSessionResumption(t *testing.T) {
	server := NewXdsServer(18000)
	server.SetUpstreamTls("/run/bundle.pem", "/run/trust.pem")

	utc := &tlsv3.UpstreamTlsContext{}
	if err := server.buildUpstreamTransportSocket().GetTypedConfig().UnmarshalTo(utc); err != nil {
		t.Fatalf("Failed to unmarshal UpstreamTlsContext: %v", err)
	}
	// An unset field reads as 0 through GetValue but means Envoy's default of 1.
	if utc.GetMaxSessionKeys() == nil {
		t.Fatal("max_session_keys is unset, want 0")
	}
	if got := utc.GetMaxSessionKeys().GetValue(); got != 0 {
		t.Errorf("max_session_keys = %d, want 0", got)
	}
}

// TestUpstreamTransportSocket_DeliversCertsOverSds guards the actor-facing
// mTLS socket against inline file DataSources. Envoy reads those once, as the
// ORIGINAL_DST cluster warms, and caches the bytes for the process lifetime:
// with the certs inlined the 24h podidentity leaf expires in place and every
// actor dial fails the atunnel handshake, and a rotated ClusterTrustBundle is
// likewise never picked up.
func TestUpstreamTransportSocket_DeliversCertsOverSds(t *testing.T) {
	const (
		credPath  = "/run/podidentity.podcert.ate.dev/credential-bundle.pem"
		trustPath = "/run/podidentity.podcert.ate.dev/trust-bundle.pem"
	)

	server := NewXdsServer(18000)
	server.SetUpstreamTls(credPath, trustPath)

	ts := server.buildUpstreamTransportSocket()
	if ts == nil {
		t.Fatal("Expected an upstream transport socket when the credential bundle is configured")
	}
	utc := &tlsv3.UpstreamTlsContext{}
	if err := ts.GetTypedConfig().UnmarshalTo(utc); err != nil {
		t.Fatalf("Failed to unmarshal UpstreamTlsContext: %v", err)
	}
	common := utc.GetCommonTlsContext()

	if got := common.GetTlsCertificates(); len(got) != 0 {
		t.Errorf("Expected no inline TlsCertificates, got %d", len(got))
	}
	sds := common.GetTlsCertificateSdsSecretConfigs()
	if len(sds) != 1 {
		t.Fatalf("Expected 1 client cert SDS secret config, got %d", len(sds))
	}
	if got := sds[0].GetName(); got != UpstreamCertSecretName {
		t.Errorf("Expected SDS secret name '%s', got '%s'", UpstreamCertSecretName, got)
	}
	if sds[0].GetSdsConfig().GetAds() == nil {
		t.Error("Expected the client cert SDS config to use the ADS config source")
	}

	if common.GetValidationContext() != nil {
		t.Error("Expected no inline ValidationContext; the trusted CA must arrive over SDS")
	}
	combined := common.GetCombinedValidationContext()
	if combined == nil {
		t.Fatal("Expected a combined validation context carrying the SDS trust bundle")
	}
	if got := combined.GetDefaultValidationContext().GetTrustedCa().GetFilename(); got != "" {
		t.Errorf("Expected no inline TrustedCa filename, got '%s'", got)
	}
	if got := combined.GetValidationContextSdsSecretConfig().GetName(); got != UpstreamTrustSecretName {
		t.Errorf("Expected trust bundle SDS secret name '%s', got '%s'", UpstreamTrustSecretName, got)
	}
	if combined.GetValidationContextSdsSecretConfig().GetSdsConfig().GetAds() == nil {
		t.Error("Expected the trust bundle SDS config to use the ADS config source")
	}

	// The trust-domain matcher has to survive the move into the combined
	// context: it still holds if the per-request filter is ever skipped.
	sans := combined.GetDefaultValidationContext().GetMatchTypedSubjectAltNames()
	if len(sans) != 1 {
		t.Fatalf("Expected 1 SAN matcher, got %d", len(sans))
	}
	if got := sans[0].GetSanType(); got != tlsv3.SubjectAltNameMatcher_URI {
		t.Errorf("Expected a URI SAN matcher, got %v", got)
	}
	if got, want := sans[0].GetMatcher().GetPrefix(), "spiffe://cluster.local/"; got != want {
		t.Errorf("Expected SAN prefix '%s', got '%s'", want, got)
	}
}

// TestXdsServer_WorkerIdentityFilter checks every ext_proc HCM requires the
// routed worker's identity from atunnel, on both the HTTPS and CONNECT paths.
func TestXdsServer_WorkerIdentityFilter(t *testing.T) {
	hcmFilters := func(t *testing.T, l *listenerv3.Listener) []*hcmv3.HttpFilter {
		t.Helper()
		hcm := &hcmv3.HttpConnectionManager{}
		if err := l.GetFilterChains()[0].GetFilters()[0].GetTypedConfig().UnmarshalTo(hcm); err != nil {
			t.Fatalf("listener %s: unmarshal HCM: %v", l.GetName(), err)
		}
		return hcm.GetHttpFilters()
	}
	setsUpstreamSANs := func(t *testing.T, f *hcmv3.HttpFilter) *setfilterstatecommonv3.FilterStateValue {
		t.Helper()
		if f.GetName() != "envoy.filters.http.set_filter_state" {
			return nil
		}
		config := &setfilterstatev3.Config{}
		if err := f.GetTypedConfig().UnmarshalTo(config); err != nil {
			t.Fatalf("unmarshal set_filter_state: %v", err)
		}
		for _, v := range config.GetOnRequestHeaders() {
			if v.GetObjectKey() == "envoy.network.upstream_subject_alt_names" {
				return v
			}
		}
		return nil
	}

	for _, upstreamConnect := range []bool{false, true} {
		server := NewXdsServer(18000)
		server.SetConfig(50053, "127.0.0.1")
		server.SetConnectTLSPort(8444)
		setIngressTLS(server)
		server.SetUpstreamTls("/run/bundle.pem", "/run/trust.pem")
		server.SetUpstreamConnect(upstreamConnect)
		listeners := snapshotListeners(t, server)
		for _, name := range []string{IngressHTTPSListener, MainInternalName} {
			filters := hcmFilters(t, listeners[name])
			n := len(filters)
			if n < 2 || filters[n-1].GetName() != "envoy.filters.http.router" {
				t.Fatalf("upstreamConnect=%v listener %s: filters do not end with the router", upstreamConnect, name)
			}
			// Last before the router, so ext_proc has written the metadata.
			v := setsUpstreamSANs(t, filters[n-2])
			if v == nil {
				t.Fatalf("upstreamConnect=%v listener %s: filter before the router does not set the upstream SANs", upstreamConnect, name)
			}
			if got, want := v.GetFormatString().GetTextFormatSource().GetInlineString(), "%DYNAMIC_METADATA(envoy.filters.listener.original_dst:worker_spiffe_id)%"; got != want {
				t.Errorf("upstreamConnect=%v listener %s: upstream SANs = %q, want %q", upstreamConnect, name, got, want)
			}
			// ONCE carries it to the tunnel's own connection to atunnel.
			if got := v.GetSharedWithUpstream(); got != setfilterstatecommonv3.FilterStateValue_ONCE {
				t.Errorf("upstreamConnect=%v listener %s: shared with upstream = %v, want ONCE", upstreamConnect, name, got)
			}
			// A factory key would make set_filter_state build a plain string
			// that Envoy never reads as the SAN list.
			if got := v.GetFactoryKey(); got != "" {
				t.Errorf("upstreamConnect=%v listener %s: factory key = %q, want none", upstreamConnect, name, got)
			}
		}
	}

	// Without a trust bundle nothing is verified, so there is nothing to narrow.
	server := NewXdsServer(18000)
	server.SetConfig(50053, "127.0.0.1")
	setIngressTLS(server)
	server.SetUpstreamTls("/run/bundle.pem", "")
	for _, f := range hcmFilters(t, snapshotListeners(t, server)[IngressHTTPSListener]) {
		if setsUpstreamSANs(t, f) != nil {
			t.Error("upstream SANs set although atunnel's certificate is not verified")
		}
	}
}

// TestXdsServer_UpdateSnapshot_UpstreamSecrets checks the secrets the upstream
// socket references are actually published: an SDS reference to a secret
// missing from the snapshot leaves Envoy warming the cluster forever.
func TestXdsServer_UpdateSnapshot_UpstreamSecrets(t *testing.T) {
	const (
		credPath  = "/run/podidentity.podcert.ate.dev/credential-bundle.pem"
		trustPath = "/run/podidentity.podcert.ate.dev/trust-bundle.pem"
		bundleDir = "/run/podidentity.podcert.ate.dev"
	)

	t.Run("PublishedWhenConfigured", func(t *testing.T) {
		server := NewXdsServer(18000)
		server.SetConfig(50053, "127.0.0.1")
		setIngressTLS(server)
		server.SetUpstreamTls(credPath, trustPath)

		secrets := snapshotSecrets(t, server)

		cert, exists := secrets[UpstreamCertSecretName]
		if !exists {
			t.Fatalf("Secret '%s' is missing from snapshot secrets", UpstreamCertSecretName)
		}
		tlsCert := cert.GetTlsCertificate()
		if got := tlsCert.GetCertificateChain().GetFilename(); got != credPath {
			t.Errorf("Expected certificate chain filename '%s', got '%s'", credPath, got)
		}
		if got := tlsCert.GetPrivateKey().GetFilename(); got != credPath {
			t.Errorf("Expected private key filename '%s', got '%s'", credPath, got)
		}
		if got := tlsCert.GetWatchedDirectory().GetPath(); got != bundleDir {
			t.Errorf("Expected client cert watched directory '%s', got '%s'", bundleDir, got)
		}

		trust, exists := secrets[UpstreamTrustSecretName]
		if !exists {
			t.Fatalf("Secret '%s' is missing from snapshot secrets", UpstreamTrustSecretName)
		}
		validation := trust.GetValidationContext()
		if got := validation.GetTrustedCa().GetFilename(); got != trustPath {
			t.Errorf("Expected trusted CA filename '%s', got '%s'", trustPath, got)
		}
		if got := validation.GetWatchedDirectory().GetPath(); got != bundleDir {
			t.Errorf("Expected trust bundle watched directory '%s', got '%s'", bundleDir, got)
		}
	})

	t.Run("AbsentWhenUpstreamMtlsDisabled", func(t *testing.T) {
		server := NewXdsServer(18000)
		server.SetConfig(50053, "127.0.0.1")
		setIngressTLS(server)

		secrets := snapshotSecrets(t, server)
		for _, name := range []string{UpstreamCertSecretName, UpstreamTrustSecretName} {
			if _, exists := secrets[name]; exists {
				t.Errorf("Secret '%s' published although upstream mTLS is disabled", name)
			}
		}
	})

	t.Run("TrustSecretOmittedWithoutTrustBundle", func(t *testing.T) {
		server := NewXdsServer(18000)
		server.SetConfig(50053, "127.0.0.1")
		setIngressTLS(server)
		server.SetUpstreamTls(credPath, "")

		secrets := snapshotSecrets(t, server)
		if _, exists := secrets[UpstreamTrustSecretName]; exists {
			t.Errorf("Secret '%s' published without a trust bundle", UpstreamTrustSecretName)
		}
		if _, exists := secrets[UpstreamCertSecretName]; !exists {
			t.Errorf("Secret '%s' is missing from snapshot secrets", UpstreamCertSecretName)
		}
	})
}

// TestUpstreamCertSecret_ProjectedVolumeRotation is the client-cert twin of
// TestTlsSecret_ProjectedVolumeRotation: the podidentity bundle rotates the
// same way the servicedns one does, and the upstream secret has to follow it.
func TestUpstreamCertSecret_ProjectedVolumeRotation(t *testing.T) {
	dir := t.TempDir()
	certA := "upstream-client-cert-a"
	certB := "upstream-client-cert-b"
	credPath := filepath.Join(dir, "credential-bundle.pem")
	bundleA := makeServingBundle(t, certA)
	bundleB := makeServingBundle(t, certB)

	const tsDirA = "..2026_07_25_00_00_00.0000000001"
	const tsDirB = "..2026_07_25_00_00_00.0000000002"
	writeProjectedVolume(t, dir, tsDirA, bundleA)

	server := NewXdsServer(18000)
	server.SetUpstreamTls(credPath, "")
	tlsCert := server.buildUpstreamCertSecret().GetTlsCertificate()

	chainPath := tlsCert.GetCertificateChain().GetFilename()
	if got := readServingCN(t, chainPath); got != certA {
		t.Fatalf("Expected initial bundle to present %q, got %q", certA, got)
	}

	swapPath := filepath.Join(tlsCert.GetWatchedDirectory().GetPath(), dataDirName)
	before, err := os.Readlink(swapPath)
	if err != nil {
		t.Fatalf("The rotation symlink is not a direct child of WatchedDirectory: %v", err)
	}

	rotateProjectedVolume(t, dir, tsDirB, tsDirA, bundleB)

	after, err := os.Readlink(swapPath)
	if err != nil {
		t.Fatalf("The rotation symlink left WatchedDirectory after rotation: %v", err)
	}
	if after == before {
		t.Fatalf("Rotation did not retarget the %s symlink (still %q); an in-place write would not trigger Envoy's reload", dataDirName, after)
	}
	if got := readServingCN(t, chainPath); got != certB {
		t.Fatalf("Expected rotated bundle to present %q, got %q", certB, got)
	}
}

// snapshotSecrets publishes a snapshot and returns its SDS secrets by name.
func snapshotSecrets(t *testing.T, server *XdsServer) map[string]*tlsv3.Secret {
	t.Helper()
	if err := server.UpdateSnapshot(); err != nil {
		t.Fatalf("UpdateSnapshot failed: %v", err)
	}
	res, err := server.snapshot.GetSnapshot(NodeID)
	if err != nil {
		t.Fatalf("Failed to get snapshot: %v", err)
	}
	snap, ok := res.(*cachev3.Snapshot)
	if !ok {
		t.Fatalf("Snapshot doesn't conform to type *cachev3.Snapshot, got %T", res)
	}
	secrets := make(map[string]*tlsv3.Secret)
	for name, raw := range snap.GetResources(resourcev3.SecretType) {
		secret, ok := raw.(*tlsv3.Secret)
		if !ok {
			t.Fatalf("Secret '%s' doesn't conform to type *tlsv3.Secret, got %T", name, raw)
		}
		secrets[name] = secret
	}
	return secrets
}

func TestXdsServer_ExtProcCircuitBreaker(t *testing.T) {
	t.Run("DefaultCoversLotPlusHeadroom", func(t *testing.T) {
		x := NewXdsServer(0)
		got := x.buildCluster().GetCircuitBreakers().GetThresholds()[0].GetMaxRequests().GetValue()
		if got != uint32(defaultExtProcMaxRequests) {
			t.Errorf("default max_requests = %d, want %d", got, defaultExtProcMaxRequests)
		}
		if got < uint32(ingress.DefaultParkedRequestMax) {
			t.Errorf("default breaker (%d) below the default lot (%d): a full lot would be truncated by Envoy", got, ingress.DefaultParkedRequestMax)
		}
	})

	t.Run("SetterOverrides", func(t *testing.T) {
		x := NewXdsServer(0)
		x.SetExtProcMaxRequests(4096)
		got := x.buildCluster().GetCircuitBreakers().GetThresholds()[0].GetMaxRequests().GetValue()
		if got != 4096 {
			t.Errorf("max_requests after SetExtProcMaxRequests(4096) = %d, want 4096", got)
		}
	})

	t.Run("NonPositiveKeepsDefault", func(t *testing.T) {
		x := NewXdsServer(0)
		x.SetExtProcMaxRequests(0)
		got := x.buildCluster().GetCircuitBreakers().GetThresholds()[0].GetMaxRequests().GetValue()
		if got != uint32(defaultExtProcMaxRequests) {
			t.Errorf("max_requests after SetExtProcMaxRequests(0) = %d, want default %d", got, defaultExtProcMaxRequests)
		}
	})
}

func TestXdsServer_RouteTimeout(t *testing.T) {
	// routeAction digs out the one workload route buildRoutes emits, which is
	// where Envoy actually reads its timeouts.
	//
	// It pins the route to OriginalDstClusterName rather than trusting position:
	// that is the cluster carrying actor traffic to the worker's atunnel ingress.
	// A change that moves actor traffic onto some other route would otherwise
	// leave this passing while the timeouts govern a route nothing uses.
	routeAction := func(t *testing.T, x *XdsServer) *routev3.RouteAction {
		t.Helper()
		hosts := x.buildRoutes().GetVirtualHosts()
		if len(hosts) != 1 || len(hosts[0].GetRoutes()) != 1 {
			t.Fatalf("buildRoutes() = %d virtual hosts, want exactly 1 with 1 route", len(hosts))
		}
		for i, r := range hosts[0].GetRoutes() {
			action := r.GetRoute()
			if got := action.GetCluster(); got != OriginalDstClusterName {
				t.Fatalf("workload route[%d] targets cluster %q, want %q", i, got, OriginalDstClusterName)
			}
		}
		return hosts[0].GetRoutes()[0].GetRoute()
	}
	routeTimeout := func(t *testing.T, x *XdsServer) time.Duration {
		t.Helper()
		return routeAction(t, x).GetTimeout().AsDuration()
	}
	idleTimeout := func(t *testing.T, x *XdsServer) time.Duration {
		t.Helper()
		return routeAction(t, x).GetIdleTimeout().AsDuration()
	}

	t.Run("Default", func(t *testing.T) {
		if got := routeTimeout(t, NewXdsServer(0)); got != defaultRouteTimeout {
			t.Errorf("default route timeout = %v, want %v", got, defaultRouteTimeout)
		}
	})

	t.Run("SetterOverrides", func(t *testing.T) {
		// Deliberately not 5m: that is the default, so it would pass whether or
		// not the setter did anything. Lowering is also the direction an
		// operator capping turn length actually goes.
		x := NewXdsServer(0)
		x.SetRouteTimeout(30 * time.Second)
		if got := routeTimeout(t, x); got != 30*time.Second {
			t.Errorf("route timeout after SetRouteTimeout(30s) = %v, want 30s", got)
		}
	})

	// The flag cannot produce a zero: --route-timeout carries defaultRouteTimeout,
	// so an operator who never passes it gets the default, not 0. The guard is on the
	// setter because SetRouteTimeout is part of the type's API and reachable
	// from any caller, and because a zero here is the one value Envoy reads as
	// "no timeout at all" — a mis-set knob would silently turn every stuck
	// actor into a held-open request rather than failing visibly. The sibling
	// setters guard the same way.
	t.Run("NonPositiveKeepsDefault", func(t *testing.T) {
		for _, d := range []time.Duration{0, -time.Second} {
			x := NewXdsServer(0)
			x.SetRouteTimeout(d)
			if got := routeTimeout(t, x); got != defaultRouteTimeout {
				t.Errorf("route timeout after SetRouteTimeout(%v) = %v, want default %v", d, got, defaultRouteTimeout)
			}
		}
	})

	// The two timeouts bound different things: the route timeout bounds the
	// upstream response, the idle timeout bounds a stream with no activity on
	// it. A stream carrying no bytes while the actor works is idle by the second
	// measure even though the turn is progressing, so the ordering between them
	// decides which one a caller actually experiences. These pin that ordering:
	// the idle timer is a backstop that never fires first, and it is not
	// tightened below what applies today.
	t.Run("IdleTimeoutStaysAfterALongerRouteTimeout", func(t *testing.T) {
		x := NewXdsServer(0)
		x.SetRouteTimeout(30 * time.Minute)
		if got, want := idleTimeout(t, x), 30*time.Minute+routeIdleTimeoutMargin; got != want {
			t.Errorf("idle timeout with a 30m route timeout = %v, want %v: an idle timer at or below the route timeout would reset the stream first", got, want)
		}
	})

	t.Run("IdleTimeoutKeepsEnvoyDefaultWhenRouteTimeoutIsShorter", func(t *testing.T) {
		for _, d := range []time.Duration{10 * time.Second, time.Minute} {
			x := NewXdsServer(0)
			x.SetRouteTimeout(d)
			if got := idleTimeout(t, x); got != envoyDefaultStreamIdleTimeout {
				t.Errorf("idle timeout with a %v route timeout = %v, want %v (unchanged from Envoy's default)", d, got, envoyDefaultStreamIdleTimeout)
			}
		}
	})

	// The property the two cases above are instances of, checked across the
	// range rather than at the values that happen to be interesting today. The
	// default route timeout is 5m and so is Envoy's stream idle default, so
	// without a margin the two would coincide there and either could fire. An
	// idle-triggered end reaches the client as a torn stream where the route
	// timeout reaches it as a 504, and only one of those is diagnosable.
	t.Run("IdleTimeoutNeverFiresBeforeTheRouteTimeout", func(t *testing.T) {
		for _, d := range []time.Duration{0, 10 * time.Second, time.Minute, defaultRouteTimeout, 30 * time.Minute} {
			x := NewXdsServer(0)
			x.SetRouteTimeout(d) // non-positive keeps the default; see above
			action := routeAction(t, x)
			if action.GetIdleTimeout() == nil {
				t.Fatalf("SetRouteTimeout(%v): no idle timeout set on the workload route", d)
			}
			route, idle := action.GetTimeout().AsDuration(), action.GetIdleTimeout().AsDuration()
			if idle <= route {
				t.Errorf("SetRouteTimeout(%v): route timeout %v, idle timeout %v; the idle timer must be strictly later or the caller gets a reset instead of a 504", d, route, idle)
			}
		}
	})
}

// TestXdsServer_BuildOriginalDstCluster_UsesMetadataKey covers the fix for a
// header-mutation-only LB config: a header only works for HTTP traffic, so
// the ORIGINAL_DST cluster must resolve its destination from
// ingress.OriginalDstMetadataKey/ingress.OriginalDstAddressKey dynamic
// metadata instead (see buildOriginalDstCluster and
// ingress.Handler.HandleRequestHeaders).
func TestXdsServer_BuildOriginalDstCluster_UsesMetadataKey(t *testing.T) {
	x := NewXdsServer(18000)
	lbConfig := x.buildOriginalDstCluster().GetLbConfig().(*clusterv3.Cluster_OriginalDstLbConfig_).OriginalDstLbConfig
	if lbConfig.GetUseHttpHeader() {
		t.Error("UseHttpHeader must not be set: it only applies to HTTP traffic, and dynamic metadata is the mechanism ext_proc uses instead")
	}
	key := lbConfig.GetMetadataKey()
	if key.GetKey() != ingress.OriginalDstMetadataKey {
		t.Errorf("Expected MetadataKey.Key %q, got %q", ingress.OriginalDstMetadataKey, key.GetKey())
	}
	path := key.GetPath()
	if len(path) != 1 || path[0].GetKey() != ingress.OriginalDstAddressKey {
		t.Errorf("Expected MetadataKey.Path [%q], got %v", ingress.OriginalDstAddressKey, path)
	}
}

// TestXdsServer_ActorClusterProtocolOptions pins where downstream-protocol
// mirroring is allowed: only on the mTLS atunnel leg, where atunnel guards
// HTTP/1.1-only actors by downgrading non-gRPC HTTP/2 (see
// atunnelingress.protocolMirrorTransport). The legacy plaintext cluster dials the
// actor directly with no such guard, so it must carry no protocol options at
// all — Envoy's implicit HTTP/1.1.
func TestXdsServer_ActorClusterProtocolOptions(t *testing.T) {
	x := NewXdsServer(18000)

	if opts := x.buildOriginalDstCluster().GetTypedExtensionProtocolOptions(); len(opts) != 0 {
		t.Errorf("legacy plaintext actor cluster has protocol options %v, want none (implicit HTTP/1.1)", opts)
	}

	x.SetUpstreamTls("/run/bundle.pem", "/run/trust.pem")
	cluster := x.buildOriginalDstCluster()
	ts := cluster.GetTransportSocket()
	if ts == nil {
		t.Fatal("mTLS actor cluster is missing its transport socket")
	}
	// The upstream TLS context must NOT set alpn_protocols: with
	// use_downstream_protocol_config, Envoy already offers the single ALPN
	// matching each connection pool's protocol. A static ["h2","http/1.1"]
	// list would override that, and Go's atunnel server (which negotiates by
	// server preference) would pick h2 on connections belonging to the
	// HTTP/1.1 pool, breaking it.
	upstreamTls := &tlsv3.UpstreamTlsContext{}
	if err := ts.GetTypedConfig().UnmarshalTo(upstreamTls); err != nil {
		t.Fatalf("Failed to unmarshal UpstreamTlsContext: %v", err)
	}
	if alpn := upstreamTls.GetCommonTlsContext().GetAlpnProtocols(); len(alpn) != 0 {
		t.Errorf("upstream TLS context ALPN = %v, want none (per-pool ALPN comes from use_downstream_protocol_config)", alpn)
	}
	raw, ok := cluster.GetTypedExtensionProtocolOptions()[httpProtocolOptionsName]
	if !ok {
		t.Fatalf("mTLS actor cluster is missing %q protocol options", httpProtocolOptionsName)
	}
	protoOpts := &httpv3.HttpProtocolOptions{}
	if err := raw.UnmarshalTo(protoOpts); err != nil {
		t.Fatalf("Failed to unmarshal HttpProtocolOptions: %v", err)
	}
	downstream := protoOpts.GetUseDownstreamProtocolConfig()
	if downstream == nil {
		t.Fatalf("mTLS actor cluster protocol options = %v, want use_downstream_protocol_config", protoOpts)
	}
	if downstream.GetHttp2ProtocolOptions() == nil {
		t.Error("use_downstream_protocol_config must enable HTTP/2 so gRPC keeps trailers on the atunnel leg")
	}
}

// TestXdsServer_BuildRoutesWritesTargetPortHeader ensures every workload route,
// cached or not, overwrites the target-port header with the value from
// ext_proc's trusted metadata.
func TestXdsServer_BuildRoutesWritesTargetPortHeader(t *testing.T) {
	for _, ingressCache := range []bool{false, true} {
		t.Run("ingressCache="+strconv.FormatBool(ingressCache), func(t *testing.T) {
			x := NewXdsServer(18000)
			x.SetIngressCache(ingressCache, defaultIngressCacheConfig)
			routes := x.buildRoutes().GetVirtualHosts()[0].GetRoutes()
			want := 1
			if ingressCache {
				want = 2
			}
			if len(routes) != want {
				t.Fatalf("buildRoutes() = %d routes, want %d", len(routes), want)
			}

			for i, route := range routes {
				headers := route.GetRequestHeadersToAdd()
				if len(headers) != 1 {
					t.Fatalf("route[%d] adds request headers %v, want exactly one", i, headers)
				}
				header := headers[0]
				if got, want := header.GetHeader().GetKey(), atunnelingress.TargetPortHeader; got != want {
					t.Errorf("route[%d] header key = %q, want %q", i, got, want)
				}
				if got, want := header.GetHeader().GetValue(), "%DYNAMIC_METADATA(envoy.filters.listener.original_dst:port)%"; got != want {
					t.Errorf("route[%d] header value = %q, want %q", i, got, want)
				}
				if got, want := header.GetAppendAction(), corev3.HeaderValueOption_OVERWRITE_IF_EXISTS_OR_ADD; got != want {
					t.Errorf("route[%d] append action = %v, want %v", i, got, want)
				}
				if got, want := route.GetRequestHeadersToRemove(), []string{atenet.NoRouterReplayHeader}; !slices.Equal(got, want) {
					t.Errorf("route[%d] removes request headers %v, want %v", i, got, want)
				}
				if got, want := route.GetResponseHeadersToRemove(), []string{atenet.NotDeliveredHeader}; !slices.Equal(got, want) {
					t.Errorf("route[%d] removes response headers %v, want %v", i, got, want)
				}
			}
		})
	}
}

// TestXdsServer_BuildRoutes_EndpointCachedRoute verifies that, with the ingress
// cache enabled, the first route matches on the cache-hit dynamic metadata and
// disables ext_proc via per-route config.
func TestXdsServer_BuildRoutes_EndpointCachedRoute(t *testing.T) {
	x := NewXdsServer(18000)
	x.SetIngressCache(true, defaultIngressCacheConfig)
	routes := x.buildRoutes().GetVirtualHosts()[0].GetRoutes()
	if len(routes) != 2 {
		t.Fatalf("buildRoutes() = %d routes, want 2", len(routes))
	}

	cachedRoute := routes[0]
	if cachedRoute.GetMatch().GetPrefix() != "/" {
		t.Errorf("cached route match prefix = %q, want '/'", cachedRoute.GetMatch().GetPrefix())
	}
	if headers := cachedRoute.GetMatch().GetHeaders(); len(headers) != 0 {
		t.Errorf("cached route matches headers %v, want none: clients can forge headers", headers)
	}
	if !matchesCacheHit(cachedRoute) {
		t.Errorf("cached route dynamic metadata matchers = %v, want %s.%s = %q",
			cachedRoute.GetMatch().GetDynamicMetadata(), cacheHitMetadataNamespace, cacheHitMetadataKey, cacheHitMetadataValue)
	}

	perFilterConfig := cachedRoute.GetTypedPerFilterConfig()
	anyConfig, exists := perFilterConfig[httpExtProcFilterName]
	if !exists {
		t.Fatalf("cached route missing typed per-filter config for %q", httpExtProcFilterName)
	}
	extProcPerRoute := &extprocv3filter.ExtProcPerRoute{}
	if err := anyConfig.UnmarshalTo(extProcPerRoute); err != nil {
		t.Fatalf("failed to unmarshal ExtProcPerRoute: %v", err)
	}
	if !extProcPerRoute.GetDisabled() {
		t.Errorf("cached route ExtProcPerRoute disabled = false, want true")
	}

	fallbackRoute := routes[1]
	if fallbackRoute.GetMatch().GetPrefix() != "/" {
		t.Errorf("fallback route match prefix = %q, want '/'", fallbackRoute.GetMatch().GetPrefix())
	}
	if len(fallbackRoute.GetMatch().GetHeaders()) != 0 {
		t.Errorf("fallback route headers matchers = %v, want none", fallbackRoute.GetMatch().GetHeaders())
	}
	if _, exists := fallbackRoute.GetTypedPerFilterConfig()[httpExtProcFilterName]; exists {
		t.Errorf("fallback route should not have per-filter config for %q", httpExtProcFilterName)
	}
}

// TestXdsServer_BuildHcm_IngressCacheFilter verifies that, with the ingress
// cache enabled, the dynamic module filter is configured and inserted ahead of
// ext_proc in HCM.
func TestXdsServer_BuildHcm_IngressCacheFilter(t *testing.T) {
	x := NewXdsServer(18000)
	x.SetIngressCache(true, IngressCacheConfig{TTL: 30 * time.Second, MaxCachedActors: 500})
	hcmAny := x.buildHcm("test_prefix", false)
	hcm := &hcmv3.HttpConnectionManager{}
	if err := hcmAny.UnmarshalTo(hcm); err != nil {
		t.Fatalf("failed to unmarshal HCM: %v", err)
	}

	filters := hcm.GetHttpFilters()
	var dynamicModuleIdx, headerMutationIdx, extProcIdx int = -1, -1, -1
	var dynamicModuleFilter *hcmv3.HttpFilter

	for i, f := range filters {
		switch f.GetName() {
		case httpDynamicModulesFilterName:
			dynamicModuleIdx = i
			dynamicModuleFilter = f
		case httpHeaderMutationFilterName:
			headerMutationIdx = i
		case httpExtProcFilterName:
			extProcIdx = i
		}
	}

	if dynamicModuleIdx == -1 {
		t.Fatalf("HCM missing %q filter", httpDynamicModulesFilterName)
	}
	if headerMutationIdx == -1 {
		t.Fatalf("HCM missing %q filter", httpHeaderMutationFilterName)
	}
	if extProcIdx == -1 {
		t.Fatalf("HCM missing %q filter", httpExtProcFilterName)
	}
	if dynamicModuleIdx >= headerMutationIdx || headerMutationIdx >= extProcIdx {
		t.Errorf("expected filter order dynamic_modules (%d) < header_mutation (%d) < ext_proc (%d)", dynamicModuleIdx, headerMutationIdx, extProcIdx)
	}

	dmConfig := &httpdynamicmodulesv3.DynamicModuleFilter{}
	if err := dynamicModuleFilter.GetTypedConfig().UnmarshalTo(dmConfig); err != nil {
		t.Fatalf("failed to unmarshal dynamic module filter config: %v", err)
	}
	if dmConfig.GetDynamicModuleConfig().GetName() != ingressCacheDynamicModuleName {
		t.Errorf("dynamic module name = %q, want %q", dmConfig.GetDynamicModuleConfig().GetName(), ingressCacheDynamicModuleName)
	}
	if dmConfig.GetFilterName() != ingressCacheDynamicModuleName {
		t.Errorf("filter name = %q, want %q", dmConfig.GetFilterName(), ingressCacheDynamicModuleName)
	}
	filterConfig := &wrapperspb.StringValue{}
	if err := dmConfig.GetFilterConfig().UnmarshalTo(filterConfig); err != nil {
		t.Fatalf("failed to unmarshal filter config: %v", err)
	}
	if got, want := filterConfig.GetValue(), `{"cache_ttl_seconds":30,"max_cached_actors":500}`; got != want {
		t.Errorf("filter config = %s, want %s", got, want)
	}
}

func TestIngressCacheConfigValidate(t *testing.T) {
	tests := []struct {
		name    string
		cfg     IngressCacheConfig
		wantErr string // substring; empty means valid
	}{
		{name: "defaults", cfg: defaultIngressCacheConfig},
		{name: "zero TTL", cfg: IngressCacheConfig{TTL: 0, MaxCachedActors: 1}, wantErr: "--ingress-cache-ttl"},
		{name: "fractional TTL", cfg: IngressCacheConfig{TTL: 1500 * time.Millisecond, MaxCachedActors: 1}, wantErr: "--ingress-cache-ttl"},
		{name: "zero max cached actors", cfg: IngressCacheConfig{TTL: time.Second, MaxCachedActors: 0}, wantErr: "--ingress-cache-max-cached-actors"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.cfg.validate()
			if tt.wantErr == "" {
				if err != nil {
					t.Errorf("validate() = %v, want nil", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("validate() = %v, want an error containing %q", err, tt.wantErr)
			}
		})
	}
}

var defaultIngressCacheConfig = IngressCacheConfig{TTL: DefaultIngressCacheTTL, MaxCachedActors: DefaultIngressCacheMaxCachedActors}

// matchesCacheHit reports whether r matches exactly the cache-hit dynamic metadata.
func matchesCacheHit(r *routev3.Route) bool {
	m := r.GetMatch().GetDynamicMetadata()
	return len(m) == 1 &&
		m[0].GetFilter() == cacheHitMetadataNamespace &&
		len(m[0].GetPath()) == 1 && m[0].GetPath()[0].GetKey() == cacheHitMetadataKey &&
		m[0].GetValue().GetStringMatch().GetExact() == cacheHitMetadataValue
}

// TestXdsServer_IngressCacheDisabledByDefault verifies that without the
// IngressCache preview gate the router installs neither the ingress-cache
// filter nor any route that skips ext_proc, on either upstream transport.
func TestXdsServer_IngressCacheDisabledByDefault(t *testing.T) {
	for _, upstreamConnect := range []bool{false, true} {
		t.Run("upstreamConnect="+strconv.FormatBool(upstreamConnect), func(t *testing.T) {
			x := NewXdsServer(18000)
			x.SetUpstreamConnect(upstreamConnect)

			hcm := &hcmv3.HttpConnectionManager{}
			if err := x.buildHcm("test_prefix", false).UnmarshalTo(hcm); err != nil {
				t.Fatalf("failed to unmarshal HCM: %v", err)
			}
			var headerMutation *hcmv3.HttpFilter
			for _, f := range hcm.GetHttpFilters() {
				if f.GetName() == httpDynamicModulesFilterName {
					t.Errorf("HCM has %q filter with the ingress cache disabled", httpDynamicModulesFilterName)
				}
				if f.GetName() == httpHeaderMutationFilterName {
					headerMutation = f
				}
			}
			if headerMutation == nil {
				t.Fatalf("HCM missing %q filter with the ingress cache disabled", httpHeaderMutationFilterName)
			}
			hmCfg := &headermutationv3.HeaderMutation{}
			if err := headerMutation.GetTypedConfig().UnmarshalTo(hmCfg); err != nil {
				t.Fatalf("failed to unmarshal header_mutation config: %v", err)
			}
			trailers := hmCfg.GetMutations().GetResponseTrailersMutations()
			if len(trailers) != 1 || trailers[0].GetRemove() != atenet.NotDeliveredHeader {
				t.Errorf("header_mutation response_trailers_mutations = %v, want single remove of %q", trailers, atenet.NotDeliveredHeader)
			}

			for i, r := range x.buildRoutes().GetVirtualHosts()[0].GetRoutes() {
				if got := r.GetMatch().GetDynamicMetadata(); len(got) != 0 {
					t.Errorf("route[%d] matches dynamic metadata %v with the ingress cache disabled", i, got)
				}
				if _, ok := r.GetTypedPerFilterConfig()[httpExtProcFilterName]; ok {
					t.Errorf("route[%d] overrides %q with the ingress cache disabled", i, httpExtProcFilterName)
				}
			}
		})
	}
}

// TestBuildConnectRoutes_DisablesTimeout covers a real bug: unlike a
// WebSocket upgrade, Envoy never disables a route's timeout once a CONNECT
// tunnel is established, so an unset Timeout here would fall back to Envoy's
// global default of 15s and silently kill every CONNECT tunnel through this
// router after 15 seconds regardless of activity.
func TestBuildConnectRoutes_DisablesTimeout(t *testing.T) {
	route := buildConnectRoutes().GetVirtualHosts()[0].GetRoutes()[0]
	timeout := route.GetRoute().GetTimeout()
	if timeout == nil {
		t.Fatal("Expected an explicit Timeout, got nil (falls back to Envoy's 15s default)")
	}
	if timeout.AsDuration() != 0 {
		t.Errorf("Expected Timeout 0 (disabled), got %s", timeout.AsDuration())
	}
}

func TestXdsServer_SetOtlpCollector(t *testing.T) {
	// --otlp-collector-address defaults to OTEL_EXPORTER_OTLP_ENDPOINT, so the
	// URL forms that variable carries have to reduce to the bare host and port
	// an xDS SocketAddress accepts.
	tests := []struct {
		name     string
		addr     string
		wantHost string
		wantPort uint32
	}{
		{"HostPort", "collector.otel-system.svc:4317", "collector.otel-system.svc", 4317},
		{"HostOnlyDefaultsPort", "collector.otel-system.svc", "collector.otel-system.svc", 4317},
		{"HttpURL", "http://collector.otel-system.svc:4317", "collector.otel-system.svc", 4317},
		{"HttpURLNoPort", "http://collector.otel-system.svc", "collector.otel-system.svc", 4317},
		{"HttpURLTrailingSlash", "http://collector.otel-system.svc:4317/", "collector.otel-system.svc", 4317},
		{"HttpURLWithPath", "http://collector.otel-system.svc:4317/v1/traces", "collector.otel-system.svc", 4317},
		{"NonDefaultPort", "http://collector.otel-system.svc:14317", "collector.otel-system.svc", 14317},
		{"IPv6", "[::1]:4317", "::1", 4317},
		{"IPv6URL", "http://[::1]:4317", "::1", 4317},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			x := NewXdsServer(0)
			if err := x.SetOtlpCollector(tc.addr); err != nil {
				t.Fatalf("SetOtlpCollector(%q) failed: %v", tc.addr, err)
			}
			if x.otlpHost != tc.wantHost || x.otlpPort != tc.wantPort {
				t.Errorf("SetOtlpCollector(%q) = %q:%d, want %q:%d", tc.addr, x.otlpHost, x.otlpPort, tc.wantHost, tc.wantPort)
			}

			// The address only matters insofar as it reaches Envoy: it must
			// land in the tracer cluster's socket address, unaltered.
			sock := x.buildOtlpCollectorCluster().GetLoadAssignment().GetEndpoints()[0].GetLbEndpoints()[0].GetEndpoint().GetAddress().GetSocketAddress()
			if sock.GetAddress() != tc.wantHost || sock.GetPortValue() != tc.wantPort {
				t.Errorf("tracer cluster endpoint = %q:%d, want %q:%d", sock.GetAddress(), sock.GetPortValue(), tc.wantHost, tc.wantPort)
			}
		})
	}
}

func TestXdsServer_SetOtlpCollector_Rejects(t *testing.T) {
	// An endpoint Envoy cannot use has to be reported rather than silently
	// accepted: https downgraded to the plaintext tracer cluster would leak
	// spans, and a garbage port would yield a cluster that never connects.
	// Reporting it is as far as this layer goes — setOtlpCollector turns the
	// error into a warning and runs without Envoy tracing, never a startup
	// failure. See TestSetOtlpCollector.
	for _, tc := range []struct {
		name string
		addr string
	}{
		{"Https", "https://collector.otel-system.svc:4317"},
		{"UnknownScheme", "grpc://collector.otel-system.svc:4317"},
		{"NoHost", "http://:4317"},
		{"NonNumericPort", "collector.otel-system.svc:grpc"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := NewXdsServer(0).SetOtlpCollector(tc.addr); err == nil {
				t.Errorf("SetOtlpCollector(%q) succeeded, want error", tc.addr)
			}
		})
	}
}

func TestXdsServer_SetOtlpCollector_EmptyDisablesTracing(t *testing.T) {
	// Empty has to stay a working off switch: the router's own spans keep
	// flowing via OTEL_EXPORTER_OTLP_ENDPOINT, but Envoy emits none.
	x := NewXdsServer(0)
	setIngressTLS(x)
	if err := x.SetOtlpCollector(""); err != nil {
		t.Fatalf("SetOtlpCollector(\"\") failed: %v", err)
	}
	if tr := x.buildTracing(); tr != nil {
		t.Errorf("buildTracing() = %v, want nil when no collector is configured", tr)
	}
	if err := x.UpdateSnapshot(); err != nil {
		t.Fatalf("UpdateSnapshot failed: %v", err)
	}
	res, err := x.snapshot.GetSnapshot(NodeID)
	if err != nil {
		t.Fatalf("GetSnapshot failed: %v", err)
	}
	if _, ok := res.GetResources(resourcev3.ClusterType)[OtlpClusterName]; ok {
		t.Errorf("snapshot contains cluster %q, want it omitted when tracing is disabled", OtlpClusterName)
	}
}

func TestXdsServer_BuildTracingRandomSamplingFromPolicy(t *testing.T) {
	const collectorAddr = "collector.otel-system.svc:4317"

	tests := []struct {
		name        string
		collector   string
		percent     float64
		setPercent  bool
		wantTracing bool
		wantPercent float64
	}{
		{
			name:        "percent mirrors the resolved policy",
			collector:   collectorAddr,
			percent:     1,
			setPercent:  true,
			wantTracing: true,
			wantPercent: 1,
		},
		{
			name:        "full sampling",
			collector:   collectorAddr,
			percent:     100,
			setPercent:  true,
			wantTracing: true,
			wantPercent: 100,
		},
		{
			// A caller that never threads in a policy must fail toward no
			// root sampling, not toward 100%.
			name:        "setter never called defaults to zero",
			collector:   collectorAddr,
			wantTracing: true,
			wantPercent: 0,
		},
		{
			name:       "no collector yields no tracing block",
			percent:    100,
			setPercent: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			x := NewXdsServer(0)
			if err := x.SetOtlpCollector(tt.collector); err != nil {
				t.Fatalf("SetOtlpCollector(%q) failed: %v", tt.collector, err)
			}
			if tt.setPercent {
				x.SetTraceRootSamplingPercent(tt.percent)
			}
			tr := x.buildTracing()
			if (tr != nil) != tt.wantTracing {
				t.Fatalf("buildTracing() = %v, want tracing block: %v", tr, tt.wantTracing)
			}
			if !tt.wantTracing {
				return
			}
			if got := tr.GetRandomSampling().GetValue(); got != tt.wantPercent {
				t.Errorf("RandomSampling = %v, want %v", got, tt.wantPercent)
			}
		})
	}
}

func TestSnapshotVersionsUniqueAcrossRestarts(t *testing.T) {
	deployAndGetVersion := func(t *testing.T, x *XdsServer) string {
		t.Helper()
		if err := x.UpdateSnapshot(); err != nil {
			t.Fatalf("UpdateSnapshot: %v", err)
		}
		snap, err := x.snapshot.GetSnapshot(NodeID)
		if err != nil {
			t.Fatalf("GetSnapshot: %v", err)
		}
		return snap.GetVersion(resourcev3.ClusterType)
	}

	seen := map[string]bool{}
	first := NewXdsServer(0)
	setIngressTLS(first)
	for range 3 {
		v := deployAndGetVersion(t, first)
		if seen[v] {
			t.Fatalf("version %q minted twice by the same server", v)
		}
		seen[v] = true
	}

	restarted := NewXdsServer(0)
	setIngressTLS(restarted)
	for range 3 {
		v := deployAndGetVersion(t, restarted)
		if seen[v] {
			t.Fatalf("version %q reused after restart; Envoy holding that version would not receive the new config", v)
		}
		seen[v] = true
	}
}

// downstreamTLS extracts the DownstreamTlsContext from a listener's first
// filter chain.
func downstreamTLS(t *testing.T, raw any) *tlsv3.DownstreamTlsContext {
	t.Helper()
	l := raw.(*listenerv3.Listener)
	dtc := &tlsv3.DownstreamTlsContext{}
	if err := l.GetFilterChains()[0].GetTransportSocket().GetTypedConfig().UnmarshalTo(dtc); err != nil {
		t.Fatalf("Failed to unmarshal DownstreamTlsContext: %v", err)
	}
	return dtc
}

// TestXdsServer_ALPN pins the per-listener ALPN contract. The HTTPS ingress
// listener always offers h2 before http/1.1: gRPC over TLS requires a
// negotiated "h2", and the offer is unconditional because atunnel downgrades
// every non-gRPC request to HTTP/1.1 on the actor leg (see
// atunnelingress.protocolMirrorTransport and TestProtocolMirrorTransport), so an
// HTTP/1.1-only actor cannot tell what the client negotiated at the edge. The
// CONNECT-TLS listener stays ALPN-free: its clients speak HTTP/1.1 CONNECT,
// and an h2 offer there would move them onto extended CONNECT the tunnel path
// does not serve.
func TestXdsServer_ALPN(t *testing.T) {
	server := NewXdsServer(18000)
	server.SetConfig(50053, "127.0.0.1")
	setIngressTLS(server)
	server.SetConnectTLSPort(8444)
	if err := server.UpdateSnapshot(); err != nil {
		t.Fatalf("UpdateSnapshot failed: %v", err)
	}
	res, err := server.snapshot.GetSnapshot(NodeID)
	if err != nil {
		t.Fatalf("Failed to get snapshot: %v", err)
	}
	listeners := map[string]any{}
	for name, l := range res.(*cachev3.Snapshot).GetResources(resourcev3.ListenerType) {
		listeners[name] = l
	}

	// h2 first: ALPN is server-preference, and a client that can speak HTTP/2
	// must land on it rather than on http/1.1.
	alpn := downstreamTLS(t, listeners[IngressHTTPSListener]).GetCommonTlsContext().GetAlpnProtocols()
	if len(alpn) != 2 || alpn[0] != "h2" || alpn[1] != "http/1.1" {
		t.Errorf("HTTPS listener ALPN = %v, want [h2 http/1.1]", alpn)
	}
	if alpn := downstreamTLS(t, listeners["connect_terminate_tls"]).GetCommonTlsContext().GetAlpnProtocols(); len(alpn) != 0 {
		t.Errorf("CONNECT-TLS listener ALPN = %v, want none", alpn)
	}

	// The offer is only half the contract: the HCM must honor whatever ALPN
	// negotiated. An explicit HTTP1 codec here would turn every h2 client
	// into a connection error while the ALPN list still looked right.
	https := listeners[IngressHTTPSListener].(*listenerv3.Listener)
	hcm := &hcmv3.HttpConnectionManager{}
	if err := https.GetFilterChains()[0].GetFilters()[0].GetTypedConfig().UnmarshalTo(hcm); err != nil {
		t.Fatalf("Failed to unmarshal the HTTPS listener's HCM config: %v", err)
	}
	if hcm.GetCodecType() != hcmv3.HttpConnectionManager_AUTO {
		t.Errorf("HTTPS listener HCM codec = %v, want AUTO so the negotiated protocol is honored", hcm.GetCodecType())
	}
}

// snapshotListeners builds the snapshot and returns its listeners by name.
func snapshotListeners(t *testing.T, server *XdsServer) map[string]*listenerv3.Listener {
	t.Helper()
	if err := server.UpdateSnapshot(); err != nil {
		t.Fatalf("UpdateSnapshot failed: %v", err)
	}
	res, err := server.snapshot.GetSnapshot(NodeID)
	if err != nil {
		t.Fatalf("Failed to get snapshot: %v", err)
	}
	snap, ok := res.(*cachev3.Snapshot)
	if !ok {
		t.Fatalf("Snapshot doesn't conform to type *cachev3.Snapshot, got %T", res)
	}
	listeners := make(map[string]*listenerv3.Listener)
	for name, raw := range snap.GetResources(resourcev3.ListenerType) {
		l, ok := raw.(*listenerv3.Listener)
		if !ok {
			t.Fatalf("Listener '%s' doesn't conform to type *listenerv3.Listener, got %T", name, raw)
		}
		listeners[name] = l
	}
	return listeners
}

// downstreamTlsContext returns the DownstreamTlsContext of a listener's only
// filter chain.
func downstreamTlsContext(t *testing.T, l *listenerv3.Listener) *tlsv3.DownstreamTlsContext {
	t.Helper()
	chains := l.GetFilterChains()
	if len(chains) != 1 {
		t.Fatalf("Listener '%s': expected 1 filter chain, got %d", l.GetName(), len(chains))
	}
	dtc := &tlsv3.DownstreamTlsContext{}
	if err := chains[0].GetTransportSocket().GetTypedConfig().UnmarshalTo(dtc); err != nil {
		t.Fatalf("Listener '%s': failed to unmarshal DownstreamTlsContext: %v", l.GetName(), err)
	}
	return dtc
}

func TestXdsServer_UpdateSnapshot_DownstreamClientAuth(t *testing.T) {
	const (
		certPath  = "/run/servicedns.podcert.ate.dev/credential-bundle.pem"
		caPath    = "/run/podidentity.podcert.ate.dev/trust-bundle.pem"
		bundleDir = "/run/podidentity.podcert.ate.dev"
	)
	allowed := []string{
		"spiffe://cluster.local/ns/demo/sa/client",
		"spiffe://cluster.local/ns/other/sa/client",
	}
	tlsListeners := []string{IngressHTTPSListener, "connect_terminate_tls"}

	server := NewXdsServer(18000)
	server.SetConfig(50053, "127.0.0.1")
	server.SetConnectTLSPort(8444)
	server.SetTlsConfig(8443, certPath)
	server.SetDownstreamClientAuth(caPath, allowed)

	listeners := snapshotListeners(t, server)
	for _, name := range tlsListeners {
		l, exists := listeners[name]
		if !exists {
			t.Fatalf("TLS listener '%s' is missing from snapshot listeners", name)
		}
		dtc := downstreamTlsContext(t, l)
		if !dtc.GetRequireClientCertificate().GetValue() {
			t.Errorf("Listener '%s': require_client_certificate = false, want true", name)
		}
		combined := dtc.GetCommonTlsContext().GetCombinedValidationContext()
		if combined == nil {
			t.Fatalf("Listener '%s': expected a combined validation context", name)
		}
		if got := combined.GetValidationContextSdsSecretConfig().GetName(); got != IngressClientTrustSecretName {
			t.Errorf("Listener '%s': validation SDS secret = '%s', want '%s'", name, got, IngressClientTrustSecretName)
		}
		if combined.GetValidationContextSdsSecretConfig().GetSdsConfig().GetAds() == nil {
			t.Errorf("Listener '%s': expected the validation SDS config to use the ADS config source", name)
		}
		matchers := combined.GetDefaultValidationContext().GetMatchTypedSubjectAltNames()
		if len(matchers) != len(allowed) {
			t.Fatalf("Listener '%s': expected %d SAN matchers, got %d", name, len(allowed), len(matchers))
		}
		for i, m := range matchers {
			if m.GetSanType() != tlsv3.SubjectAltNameMatcher_URI {
				t.Errorf("Listener '%s': matcher %d SAN type = %v, want URI", name, i, m.GetSanType())
			}
			if got := m.GetMatcher().GetExact(); got != allowed[i] {
				t.Errorf("Listener '%s': matcher %d exact = '%s', want '%s'", name, i, got, allowed[i])
			}
		}
	}

	secrets := snapshotSecrets(t, server)
	trust, exists := secrets[IngressClientTrustSecretName]
	if !exists {
		t.Fatalf("Secret '%s' is missing from snapshot secrets", IngressClientTrustSecretName)
	}
	validation := trust.GetValidationContext()
	if got := validation.GetTrustedCa().GetFilename(); got != caPath {
		t.Errorf("Expected trusted CA filename '%s', got '%s'", caPath, got)
	}
	if got := validation.GetWatchedDirectory().GetPath(); got != bundleDir {
		t.Errorf("Expected client CA watched directory '%s', got '%s'", bundleDir, got)
	}
}

// A TLS listener without client authentication would let any client reach any
// actor. With no allowlist UpdateSnapshot serves no TLS listener, and with an
// allowlist but no CA it refuses to build one.
func TestXdsServer_UpdateSnapshot_TLSListenerWithoutClientAuth(t *testing.T) {
	for _, tc := range []struct {
		name           string
		httpsPort      int
		connectTLSPort int
		caPath         string
		allowed        []string
		wantErr        bool
	}{
		{name: "HTTPS without allowlist", httpsPort: 8443, caPath: "/run/podidentity.podcert.ate.dev/trust-bundle.pem"},
		{name: "CONNECT-TLS without allowlist", connectTLSPort: 8444, caPath: "/run/podidentity.podcert.ate.dev/trust-bundle.pem"},
		{name: "HTTPS without CA", httpsPort: 8443, allowed: []string{"spiffe://cluster.local/ns/demo/sa/client"}, wantErr: true},
		{name: "CONNECT-TLS without CA", connectTLSPort: 8444, allowed: []string{"spiffe://cluster.local/ns/demo/sa/client"}, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := NewXdsServer(18000)
			server.SetConfig(50053, "127.0.0.1")
			server.SetConnectTLSPort(tc.connectTLSPort)
			server.SetTlsConfig(tc.httpsPort, "/run/servicedns.podcert.ate.dev/credential-bundle.pem")
			server.SetDownstreamClientAuth(tc.caPath, tc.allowed)
			if tc.wantErr {
				if err := server.UpdateSnapshot(); err == nil {
					t.Fatal("UpdateSnapshot succeeded, want an error")
				}
				return
			}
			listeners := snapshotListeners(t, server)
			for _, name := range []string{IngressHTTPSListener, "connect_terminate_tls"} {
				if _, exists := listeners[name]; exists {
					t.Errorf("TLS listener '%s' is served without an allowlist", name)
				}
			}
		})
	}
}
