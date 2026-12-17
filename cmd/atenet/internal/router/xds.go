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
	"crypto/rand"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"go.ate.dev/substrate/internal/atenet"
	"go.ate.dev/substrate/internal/installdefaults"

	accesslogv3 "github.com/envoyproxy/go-control-plane/envoy/config/accesslog/v3"
	clusterv3 "github.com/envoyproxy/go-control-plane/envoy/config/cluster/v3"
	mutationrulesv3 "github.com/envoyproxy/go-control-plane/envoy/config/common/mutation_rules/v3"
	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	endpointv3 "github.com/envoyproxy/go-control-plane/envoy/config/endpoint/v3"
	listenerv3 "github.com/envoyproxy/go-control-plane/envoy/config/listener/v3"
	routev3 "github.com/envoyproxy/go-control-plane/envoy/config/route/v3"
	tracev3 "github.com/envoyproxy/go-control-plane/envoy/config/trace/v3"
	streamaccesslogv3 "github.com/envoyproxy/go-control-plane/envoy/extensions/access_loggers/stream/v3"
	dynamicmodulesv3 "github.com/envoyproxy/go-control-plane/envoy/extensions/dynamic_modules/v3"
	setfilterstatecommonv3 "github.com/envoyproxy/go-control-plane/envoy/extensions/filters/common/set_filter_state/v3"
	httpdynamicmodulesv3 "github.com/envoyproxy/go-control-plane/envoy/extensions/filters/http/dynamic_modules/v3"
	extprocv3filter "github.com/envoyproxy/go-control-plane/envoy/extensions/filters/http/ext_proc/v3"
	headermutationv3 "github.com/envoyproxy/go-control-plane/envoy/extensions/filters/http/header_mutation/v3"
	routerv3 "github.com/envoyproxy/go-control-plane/envoy/extensions/filters/http/router/v3"
	setfilterstatev3 "github.com/envoyproxy/go-control-plane/envoy/extensions/filters/http/set_filter_state/v3"
	originaldstv3 "github.com/envoyproxy/go-control-plane/envoy/extensions/filters/listener/original_dst/v3"
	networkdynamicmodulesv3 "github.com/envoyproxy/go-control-plane/envoy/extensions/filters/network/dynamic_modules/v3"
	hcmv3 "github.com/envoyproxy/go-control-plane/envoy/extensions/filters/network/http_connection_manager/v3"
	setfilterstatenetworkv3 "github.com/envoyproxy/go-control-plane/envoy/extensions/filters/network/set_filter_state/v3"
	tcpproxyv3 "github.com/envoyproxy/go-control-plane/envoy/extensions/filters/network/tcp_proxy/v3"
	internalupstreamv3 "github.com/envoyproxy/go-control-plane/envoy/extensions/transport_sockets/internal_upstream/v3"
	rawbufferv3 "github.com/envoyproxy/go-control-plane/envoy/extensions/transport_sockets/raw_buffer/v3"
	tlsv3 "github.com/envoyproxy/go-control-plane/envoy/extensions/transport_sockets/tls/v3"
	httpv3 "github.com/envoyproxy/go-control-plane/envoy/extensions/upstreams/http/v3"
	clustergrpc "github.com/envoyproxy/go-control-plane/envoy/service/cluster/v3"
	discoverygrpc "github.com/envoyproxy/go-control-plane/envoy/service/discovery/v3"
	endpointgrpc "github.com/envoyproxy/go-control-plane/envoy/service/endpoint/v3"
	listenergrpc "github.com/envoyproxy/go-control-plane/envoy/service/listener/v3"
	routegrpc "github.com/envoyproxy/go-control-plane/envoy/service/route/v3"
	secretgrpc "github.com/envoyproxy/go-control-plane/envoy/service/secret/v3"
	matcherv3 "github.com/envoyproxy/go-control-plane/envoy/type/matcher/v3"
	metadatav3 "github.com/envoyproxy/go-control-plane/envoy/type/metadata/v3"
	typev3 "github.com/envoyproxy/go-control-plane/envoy/type/v3"
	"github.com/envoyproxy/go-control-plane/pkg/cache/types"
	cachev3 "github.com/envoyproxy/go-control-plane/pkg/cache/v3"
	resourcev3 "github.com/envoyproxy/go-control-plane/pkg/resource/v3"
	serverv3 "github.com/envoyproxy/go-control-plane/pkg/server/v3"

	"go.ate.dev/substrate/cmd/atenet/internal/router/extproc"
	"go.ate.dev/substrate/cmd/atenet/internal/router/ingress"
	atunnelingress "go.ate.dev/substrate/internal/atunnel/ingress"
)

const (
	NodeID               = "substrate-envoy-node"
	IngressHTTPSListener = "ingress_https_listener"
	RouteName            = "substrate_routes"
	ClusterName          = "ate-cluster"
	OtlpClusterName      = "otel_collector_cluster"
	HTTPSCertSecretName  = "https_serving_cert"

	// UpstreamCertSecretName and UpstreamTrustSecretName are the SDS secrets
	// backing the actor-facing mTLS transport socket: the podidentity client
	// cert the router presents to atunnel, and the CA bundle it validates
	// atunnel with. Both are delivered over SDS rather than inlined into the
	// transport socket so that Envoy re-reads them after kubelet rotates the
	// projected volume (see buildCertSecret).
	UpstreamCertSecretName  = "upstream_client_cert"
	UpstreamTrustSecretName = "upstream_trust_bundle"

	// IngressClientTrustSecretName is the SDS secret holding the CA bundle the
	// TLS ingress listeners verify client certificates against when client
	// authentication is on (see SetDownstreamClientAuth).
	IngressClientTrustSecretName = "ingress_client_trust_bundle"

	// httpProtocolOptionsName is the well-known extension key Envoy looks for in
	// a cluster's typed_extension_protocol_options. It must match the message's
	// full proto type name exactly; a typo is silently ignored rather than
	// rejected, so the options simply never take effect.
	httpProtocolOptionsName = "envoy.extensions.upstreams.http.v3.HttpProtocolOptions"

	// OriginalDstClusterName routes actor traffic to the worker's atunnel
	// ingress by the IP:port ext_proc reports in dynamic metadata (see
	// ingress.OriginalDstMetadataKey). Actor identity remains in explicit
	// request headers for atunnel to authorize.
	OriginalDstClusterName = "actor_original_dst"

	// With upstream CONNECT, requests go through an actor_tunnel cluster into
	// the actor_connect listener, which tunnels them to atunnel.
	ActorTunnelHTTP1ClusterName = "actor_tunnel_http1"
	ActorTunnelHTTP2ClusterName = "actor_tunnel_http2"
	ActorConnectName            = "actor_connect"

	WildcardIP         = "0.0.0.0"
	ConnectUpgradeType = "CONNECT"
	MainInternalName   = "main_internal"

	// httpExtProcFilterName is envoy.filters.http.ext_proc's own well-known
	// name, used as the HttpFilter.Name in buildHcm.
	httpExtProcFilterName = "envoy.filters.http.ext_proc"

	// httpHeaderMutationFilterName is envoy.filters.http.header_mutation's
	// well-known name, used in buildHcm to strip x-ate-not-delivered from
	// upstream response trailers unconditionally (even with IngressCache off).
	httpHeaderMutationFilterName = "envoy.filters.http.header_mutation"

	// httpDynamicModulesFilterName is envoy.filters.http.dynamic_modules's
	// well-known name, used as the HttpFilter.Name in buildHcm.
	httpDynamicModulesFilterName = "envoy.filters.http.dynamic_modules"

	// ingressCacheDynamicModuleName is the shared library and filter name for
	// the ingress-cache dynamic module.
	ingressCacheDynamicModuleName = "envoy_substrate_ingress_cache"

	// networkDynamicModulesFilterName is envoy.filters.network.dynamic_modules's
	// well-known name.
	networkDynamicModulesFilterName = "envoy.filters.network.dynamic_modules"

	// ingressCacheTunnelWatcherFilterName is the ingress-cache module's network
	// filter. It marks cache entries from what happens to the CONNECT tunnels
	// they route to, so the HTTP filter can tell a refused tunnel from one cut
	// off mid-request. It must load from the same library as the HTTP filter,
	// which shares its per-thread cache.
	ingressCacheTunnelWatcherFilterName = "tunnel_watcher"

	// DefaultIngressCacheTTL is --ingress-cache-ttl's default.
	DefaultIngressCacheTTL = 5 * time.Second
	// DefaultIngressCacheMaxCachedActors is --ingress-cache-max-cached-actors's default.
	DefaultIngressCacheMaxCachedActors = 10000

	// The ingress-cache dynamic module sets this dynamic metadata on a cache hit
	// so route selection picks the route that disables ext_proc. Clients can't
	// set dynamic metadata.
	cacheHitMetadataNamespace = "ate.ingress_cache"
	cacheHitMetadataKey       = "hit"
	cacheHitMetadataValue     = "true"
)

// defaultExtProcMessageTimeout is Envoy's per-message ext_proc response timeout
// when request parking is off. With parking on it must cover the park budget,
// otherwise Envoy abandons a parked request (500) long before the router does.
const defaultExtProcMessageTimeout = 5 * time.Second

// defaultExtProcMaxRequests is the circuit-breaker max_requests set on the
// ext_proc cluster: ingress.DefaultParkedRequestMax plus equal fast-path headroom, so a
// full parking lot cannot starve the millisecond-scale header exchanges of
// requests to already-running actors. See buildCluster.
const defaultExtProcMaxRequests = 2048

// defaultRouteTimeout is Envoy's end-to-end route timeout for workload traffic:
// the ceiling on a single request from the ingress listener to the actor's
// response. It bounds the actor's own handling time, not the resume that
// precedes it — parking and the ext_proc timeout cover that part.
//
// It is generous because the workloads this platform exists for are agents
// relaying a model completion, which holds the request open for the whole
// generation. A ceiling below that turns an ordinary turn into a 504 the
// caller cannot retry: the actor received the turn and is still working, so a
// retry runs it twice. gRPC server-streaming and bidi RPCs are bounded by the
// same ceiling and need the same headroom.
//
// This is not the drain sizing. See drainRouteBudget.
//
// TODO(liorlieberman): a high default is the blunt instrument, not the fix.
// Streaming and bidi RPCs need a ceiling this generous, and ordinary turns do
// not; a per-route timeout would give the first without imposing it on every
// workload. Tracked with the rest of the timeout consolidation in #1291.
const defaultRouteTimeout = 5 * time.Minute

// drainRouteBudget is how much in-flight route time the shutdown sequence
// plans for: the Envoy-drain window and the derived drain-timeout are both
// sized from it.
//
// It is deliberately a separate constant from defaultRouteTimeout, and
// deliberately not the configured --route-timeout. Shutdown has to fit inside
// terminationGracePeriodSeconds, so it cannot scale with a route ceiling set
// for the longest turn a workload might take; sizing it that way would stretch
// every rollout to the worst case and then be hard-killed by the kubelet
// anyway. The cost of the split is that a turn still running after this budget
// does not survive a drain. Operators who need long turns to survive one raise
// --drain-timeout and terminationGracePeriodSeconds together, which the router
// manifest documents.
const drainRouteBudget = 10 * time.Second

// envoyDefaultStreamIdleTimeout is the stream idle timeout Envoy applies when
// the HTTP connection manager does not set one. We never set it, so this is
// what governs today.
//
// It is a distinct limit from the route timeout: the route timeout bounds the
// upstream response time, while this bounds how long the stream may go with no
// encode/decode event at all. A turn that produces no bytes while the actor
// thinks — a non-streaming completion, or a request parked across a resume —
// is idle by this measure even though it is progressing, so without an
// override a route timeout above five minutes would never be reached. See
// routeIdleTimeout.
const envoyDefaultStreamIdleTimeout = 5 * time.Minute

// routeIdleTimeoutMargin holds the route-level idle timeout strictly later than
// the route timeout, so the response deadline is the limit that fires and the
// caller gets a 504 rather than a torn stream. Any positive gap would do; this
// one is wide enough to read as deliberate in a config dump.
const routeIdleTimeoutMargin = 30 * time.Second

// Filter state that carries the routing decision into actor_connect.
// tunnelKeyFilterStateKey is the only hashable value and Envoy pools tunnels by
// it, so a tunnel only carries one actor and port. A second hashable value
// would split the pool, since Envoy hashes them in map order.
const (
	tunnelKeyFilterStateKey    = "dev.ate.tunnel.key"
	tunnelWorkerFilterStateKey = "dev.ate.tunnel.worker"
	tunnelActorFilterStateKey  = "dev.ate.tunnel.actor"
	tunnelPortFilterStateKey   = "dev.ate.tunnel.port"
)

// connectPoolFilterStateKey is the only hashable value on the CONNECT chain.
// Envoy keys main_internal's connection pool by it, so a connection never
// carries another actor's or port's dev.ate.target.actor and
// dev.ate.connect.authority into a new tunnel. It is the only hashable value so
// Envoy has no order of hashes to split the pool on.
const connectPoolFilterStateKey = "dev.ate.connect.pool"

// upstreamSANsFilterStateKey is Envoy's list of SANs the upstream certificate
// must carry, on top of the cluster's matchers. It does not split the tunnel pool.
const upstreamSANsFilterStateKey = "envoy.network.upstream_subject_alt_names"

// trustDomainSPIFFEPrefix starts every SPIFFE ID in the pod certificates' trust
// domain.
const trustDomainSPIFFEPrefix = "spiffe://" + installdefaults.AteletTrustDomain + "/"

// tunnelCircuitBreakerLimit lifts Envoy's default of 1024 on the actor_tunnel
// clusters.
const tunnelCircuitBreakerLimit = 1048576

// actorConnectCircuitBreakerLimit lifts Envoy's default of 1024 on
// actor_connect.
const actorConnectCircuitBreakerLimit = 1048576

// tunnelIdleTimeout closes unused tunnels, which hold actor connections.
const tunnelIdleTimeout = 60 * time.Second

// workerClusterIdleTimeout closes idle upstream connections to workers on
// actor_connect and actor_original_dst. Kept much longer than tunnelIdleTimeout
// so active workloads do not thrash ORIGINAL_DST hosts and mTLS handshakes,
// while still reclaiming sockets, Envoy memory, and conntrack entries well
// before Envoy's 1-hour default.
const workerClusterIdleTimeout = 10 * time.Minute

// workerClusterCleanupInterval sets how often Envoy's ORIGINAL_DST worker
// clusters sweep unused hosts (default 5s), reducing PrioritySet broadcast
// churn on large worker fleets.
const workerClusterCleanupInterval = 60 * time.Second

// XdsServer implements an aggregated discovery service server for dynamic Envoy router nodes.
type XdsServer struct {
	xdsPort      int
	extprocPort  int
	extprocAddr  string
	snapshot     cachev3.SnapshotCache
	srv          serverv3.Server
	versionCount int64
	versionEpoch string

	mu sync.Mutex

	httpsPort      int
	connectTLSPort int
	certPath       string

	// Upstream (actor-facing) mTLS. When upstreamCredentialBundlePath is set, the
	// ORIGINAL_DST actor cluster dials the actor's in-worker atunnel ingress
	// server over mTLS: it presents this podidentity credential bundle as the
	// client cert and validates the atunnel server against upstreamTrustBundlePath.
	upstreamCredentialBundlePath string
	upstreamTrustBundlePath      string
	// upstreamConnect: see SetUpstreamConnect.
	upstreamConnect bool
	// ingressCache, ingressCacheConfig: see SetIngressCache.
	ingressCache       bool
	ingressCacheConfig IngressCacheConfig

	// Downstream (client-facing) mTLS. Every TLS ingress listener requires a
	// client certificate that chains to downstreamClientCAPath and carries
	// one of downstreamAllowedSPIFFEIDs as a URI SAN.
	downstreamClientCAPath     string
	downstreamAllowedSPIFFEIDs []string

	otlpHost string
	otlpPort uint32

	// traceRootSamplingPercent mirrors the router's resolved sampling policy
	// into Envoy's RandomSampling. Zero until Run sets it.
	traceRootSamplingPercent float64

	// extProcMessageTimeout bounds how long Envoy waits for the router's ext_proc
	// response. Must be >= the parking budget so parked requests aren't cut short.
	extProcMessageTimeout time.Duration

	// extProcMaxRequests is the circuit-breaker max_requests on the ext_proc
	// cluster — the hard ceiling on concurrent requests held open against the
	// router's processing server, parked requests included. Must be >= the
	// parking lot size (enforced at startup in Run).
	extProcMaxRequests uint32

	// routeTimeout is Envoy's end-to-end timeout on the workload route. Actors
	// that hold a request open for a long turn — an LLM streaming a response,
	// say — need this above the default or Envoy cuts the turn off with a 504.
	routeTimeout time.Duration
}

func NewXdsServer(xdsPort int) *XdsServer {
	cache := cachev3.NewSnapshotCache(true, cachev3.IDHash{}, nil)
	srv := serverv3.NewServer(context.Background(), cache, nil)

	return &XdsServer{
		xdsPort:               xdsPort,
		snapshot:              cache,
		srv:                   srv,
		versionEpoch:          strconv.FormatInt(time.Now().Unix(), 10) + "-" + rand.Text()[:8],
		extprocPort:           50051, // matches default extproc port
		extprocAddr:           "127.0.0.1",
		extProcMessageTimeout: defaultExtProcMessageTimeout,
		extProcMaxRequests:    defaultExtProcMaxRequests,
		routeTimeout:          defaultRouteTimeout,
	}
}

func (x *XdsServer) SetConfig(extprocPort int, extprocAddr string) {
	x.mu.Lock()
	defer x.mu.Unlock()
	x.extprocPort = extprocPort
	x.extprocAddr = extprocAddr
}

// SetConnectTLSPort sets the port of the TLS listener for CONNECT-tunneled
// traffic. Non-positive disables it.
func (x *XdsServer) SetConnectTLSPort(connectTLSPort int) {
	x.mu.Lock()
	defer x.mu.Unlock()
	x.connectTLSPort = connectTLSPort
}

// SetExtProcMessageTimeout sets how long Envoy waits for the router's ext_proc
// response. Call with (parking budget + margin) when parking is enabled so
// Envoy keeps a parked request open until the router itself decides. A
// non-positive value leaves the default unchanged.
func (x *XdsServer) SetExtProcMessageTimeout(d time.Duration) {
	x.mu.Lock()
	defer x.mu.Unlock()
	if d > 0 {
		x.extProcMessageTimeout = d
	}
}

// SetExtProcMaxRequests sets the circuit-breaker max_requests on the ext_proc
// cluster. Size it to the parking lot plus fast-path headroom (validated in
// Run()); a non-positive value leaves the default unchanged.
func (x *XdsServer) SetExtProcMaxRequests(n int) {
	x.mu.Lock()
	defer x.mu.Unlock()
	if n > 0 {
		x.extProcMaxRequests = uint32(n)
	}
}

// SetRouteTimeout sets Envoy's end-to-end timeout on the workload route.
// Lower it to cap how long a single turn may hold a request open, or raise it
// past the default for workloads whose turns run longer still. A non-positive
// value leaves the default unchanged.
func (x *XdsServer) SetRouteTimeout(d time.Duration) {
	x.mu.Lock()
	defer x.mu.Unlock()
	if d > 0 {
		x.routeTimeout = d
	}
}

// routeIdleTimeout resolves the route-level idle timeout that accompanies the
// route timeout. Caller must hold x.mu.
//
// The two bound different things and are not two spellings of one limit. The
// route timeout is an upper bound on the upstream response time; the idle
// timeout bounds how long the request's stream may go with no activity at all.
// The idle timer is the liveness backstop, and the route timeout is the
// deadline the caller is meant to observe.
//
// They do have to be ordered, because a turn that emits nothing while the actor
// works is idle by the second measure even though it is progressing. An idle
// timer at or below the route timeout resets such a stream before the ceiling
// the operator asked for is ever reached, and an idle reset arrives at the
// client as a torn stream rather than a 504. So the backstop is held a margin
// past the route timeout, and never tightened below the five minutes Envoy
// applies today.
func (x *XdsServer) routeIdleTimeout() time.Duration {
	if backstop := x.routeTimeout + routeIdleTimeoutMargin; backstop > envoyDefaultStreamIdleTimeout {
		return backstop
	}
	return envoyDefaultStreamIdleTimeout
}

func (x *XdsServer) SetTlsConfig(httpsPort int, certPath string) {
	x.mu.Lock()
	defer x.mu.Unlock()
	if httpsPort > 0 && certPath == "" {
		slog.Warn("HTTPS port configured without a certificate path; the HTTPS listener will not be served", slog.Int("port", httpsPort))
	}
	x.httpsPort = httpsPort
	x.certPath = certPath
}

// SetDownstreamClientAuth makes every TLS ingress listener require a client
// certificate signed by a CA in caPath whose URI SAN exactly matches one of
// allowedSPIFFEIDs. Envoy enforces this during the handshake, so a rejected
// client never reaches ext_proc. UpdateSnapshot serves no TLS listener when
// allowedSPIFFEIDs is empty, and fails if one is enabled without caPath.
func (x *XdsServer) SetDownstreamClientAuth(caPath string, allowedSPIFFEIDs []string) {
	x.mu.Lock()
	defer x.mu.Unlock()
	x.downstreamClientCAPath = caPath
	x.downstreamAllowedSPIFFEIDs = allowedSPIFFEIDs
}

// otlpDefaultPort is the OTLP/gRPC default port, used when the collector
// endpoint names no port.
const otlpDefaultPort = "4317"

// SetUpstreamTls configures actor-facing mTLS on the ORIGINAL_DST actor
// cluster. credentialBundlePath is the router's podidentity credential bundle
// (cert+key concatenated) presented to the actor's atunnel ingress server;
// trustBundlePath is the CA bundle used to validate that server. Empty
// credentialBundlePath leaves the upstream as plaintext.
func (x *XdsServer) SetUpstreamTls(credentialBundlePath, trustBundlePath string) {
	x.mu.Lock()
	defer x.mu.Unlock()
	x.upstreamCredentialBundlePath = credentialBundlePath
	x.upstreamTrustBundlePath = trustBundlePath
}

// upstreamValidated reports whether the router verifies atunnel's certificate.
func (x *XdsServer) upstreamValidated() bool {
	return x.upstreamCredentialBundlePath != "" && x.upstreamTrustBundlePath != ""
}

// SetUpstreamConnect makes actor traffic reach atunnel through CONNECT tunnels
// on atunnelingress.DefaultConnectPort, one per actor and port. It needs
// SetUpstreamTls, since that listener only accepts mTLS.
func (x *XdsServer) SetUpstreamConnect(enabled bool) {
	x.mu.Lock()
	defer x.mu.Unlock()
	x.upstreamConnect = enabled
}

// IngressCacheConfig is the ingress-cache filter's configuration.
type IngressCacheConfig struct {
	// TTL is how long a binding is served from the cache. It's a whole number
	// of seconds.
	TTL time.Duration
	// MaxCachedActors is the most actors cached per Envoy worker thread. Each
	// thread has its own cache.
	MaxCachedActors int
}

// validate checks the flags cfg comes from.
func (cfg IngressCacheConfig) validate() error {
	if cfg.TTL < time.Second || cfg.TTL%time.Second != 0 {
		return fmt.Errorf("--ingress-cache-ttl must be a whole number of seconds, at least 1s, got %s", cfg.TTL)
	}
	if cfg.MaxCachedActors < 1 {
		return fmt.Errorf("--ingress-cache-max-cached-actors must be at least 1, got %d", cfg.MaxCachedActors)
	}
	return nil
}

// SetIngressCache installs the ingress-cache filter, configured by cfg, and,
// for each workload route, a copy that matches the cache-hit dynamic metadata and skips
// ext_proc. With upstream CONNECT it also installs the tunnel_watcher network
// filter on actor_connect. When disabled, none of these exist, so every
// request is resolved by ext_proc.
func (x *XdsServer) SetIngressCache(enabled bool, cfg IngressCacheConfig) {
	x.mu.Lock()
	defer x.mu.Unlock()
	x.ingressCache = enabled
	x.ingressCacheConfig = cfg
}

// ingressCacheFilterConfig is the ingress-cache module's JSON filter config
// (Config in cmd/dataplane/envoy/dynamic-modules/ingress-cache/src/config.rs).
// Envoy passes a StringValue to the module without the wrapper.
func (x *XdsServer) ingressCacheFilterConfig() *anypb.Any {
	cfg, err := json.Marshal(struct {
		CacheTTLSeconds int64 `json:"cache_ttl_seconds"`
		MaxCachedActors int   `json:"max_cached_actors"`
	}{
		CacheTTLSeconds: int64(x.ingressCacheConfig.TTL / time.Second),
		MaxCachedActors: x.ingressCacheConfig.MaxCachedActors,
	})
	if err != nil {
		panic(fmt.Sprintf("marshaling the ingress-cache filter config: %v", err))
	}
	return newAny(wrapperspb.String(string(cfg)))
}

// SetOtlpCollector enables Envoy-side tracing pointed at the OTLP gRPC
// collector. addr empty disables tracing. See normalizeOtlpCollector for the
// accepted forms.
func (x *XdsServer) SetOtlpCollector(addr string) error {
	if addr == "" {
		x.DisableOtlpCollector()
		return nil
	}
	// normalizeOtlpCollector reads nothing off x, so it runs unlocked.
	host, port, err := normalizeOtlpCollector(addr)
	if err != nil {
		return err
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	x.otlpHost = host
	x.otlpPort = port
	return nil
}

// DisableOtlpCollector turns Envoy-side tracing off. The router's own exporter
// is independent of this and keeps reporting spans.
func (x *XdsServer) DisableOtlpCollector() {
	x.mu.Lock()
	defer x.mu.Unlock()
	x.otlpHost = ""
	x.otlpPort = 0
}

// SetTraceRootSamplingPercent sets the RandomSampling percent Envoy applies to
// requests arriving without a traceparent. Derived from the router's resolved
// OTel sampling policy so the two root decisions cannot drift.
func (x *XdsServer) SetTraceRootSamplingPercent(p float64) {
	x.mu.Lock()
	defer x.mu.Unlock()
	x.traceRootSamplingPercent = p
}

// normalizeOtlpCollector resolves a collector endpoint to the bare host and
// numeric port an xDS SocketAddress requires (buildOtlpCollectorCluster).
//
// It accepts both a bare "host:port" and the URL form carried by
// OTEL_EXPORTER_OTLP_ENDPOINT, which is where --otlp-collector-address gets
// its default: Envoy's tracer reaches the collector through a named cluster,
// and a cluster endpoint has no room for a scheme or a path. Port defaults to
// otlpDefaultPort when omitted.
//
// https is rejected rather than downgraded — the tracer cluster carries no
// UpstreamTlsContext, so honoring it would mean shipping spans in plaintext to
// an endpoint that asked for TLS. Rejection here only means "Envoy cannot use
// this", not that the router should stop: the same endpoint is usable by the
// router's own exporter, so the caller warns and runs without Envoy-side
// tracing (see setOtlpCollector).
func normalizeOtlpCollector(addr string) (string, uint32, error) {
	hostport := addr
	if strings.Contains(addr, "://") {
		u, err := url.Parse(addr)
		if err != nil {
			return "", 0, fmt.Errorf("parse OTLP collector endpoint %q: %w", addr, err)
		}
		switch u.Scheme {
		case "http":
		case "https":
			return "", 0, fmt.Errorf("OTLP collector endpoint %q uses https, which Envoy-side tracing does not support: the tracer cluster is plaintext h2c. Point --otlp-collector-address at an http:// endpoint, or pass it empty to disable Envoy-side tracing", addr)
		default:
			return "", 0, fmt.Errorf("OTLP collector endpoint %q has unsupported scheme %q, want http", addr, u.Scheme)
		}
		if p := strings.Trim(u.Path, "/"); p != "" {
			// Envoy's OpenTelemetry tracer derives the gRPC method itself, so a
			// path here cannot be honored. Warn instead of failing: the OTLP
			// spec lets the signal-agnostic env var carry one.
			slog.Warn("Ignoring path in OTLP collector endpoint; Envoy-side tracing addresses the collector by host and port only",
				slog.String("endpoint", addr), slog.String("path", u.Path))
		}
		hostport = u.Host
	}

	host, portStr, err := net.SplitHostPort(hostport)
	if err != nil {
		host = strings.Trim(hostport, "[]")
		portStr = otlpDefaultPort
	}
	if host == "" {
		return "", 0, fmt.Errorf("OTLP collector endpoint %q names no host", addr)
	}
	port, err := strconv.ParseUint(portStr, 10, 32)
	if err != nil {
		return "", 0, fmt.Errorf("parse OTLP collector port from %q: %w", addr, err)
	}
	return host, uint32(port), nil
}

func (x *XdsServer) UpdateSnapshot() error {
	x.mu.Lock()
	defer x.mu.Unlock()

	// Without an allowlist no client may reach actors, so the TLS listeners
	// are not served. Envoy skips the SAN check when there are no matchers.
	clientsAllowed := len(x.downstreamAllowedSPIFFEIDs) > 0
	httpsEnabled := x.httpsPort > 0 && x.certPath != "" && clientsAllowed
	// The main_internal cluster and listener only exist to serve the CONNECT
	// listener.
	connectEnabled := x.connectTLSPort > 0 && x.certPath != "" && clientsAllowed
	if (httpsEnabled || connectEnabled) && x.downstreamClientCAPath == "" {
		return fmt.Errorf("TLS ingress listeners need a client CA: call SetDownstreamClientAuth")
	}

	x.versionCount++
	ver := x.versionEpoch + "-" + strconv.FormatInt(x.versionCount, 10)

	// Clusters
	clusters := []types.Resource{
		x.buildCluster(),
	}
	if x.upstreamConnect {
		clusters = append(clusters,
			buildActorTunnelCluster(ActorTunnelHTTP1ClusterName, false),
			buildActorTunnelCluster(ActorTunnelHTTP2ClusterName, true),
			x.buildActorConnectCluster(),
		)
	} else {
		clusters = append(clusters, x.buildOriginalDstCluster())
	}
	if connectEnabled {
		clusters = append(clusters, x.buildMainInternalCluster())
	}
	if x.otlpHost != "" {
		clusters = append(clusters, x.buildOtlpCollectorCluster())
	}

	// Routes. Only the HTTPS and main_internal listeners reference them.
	var routes []types.Resource
	if httpsEnabled || connectEnabled {
		routes = append(routes, x.buildRoutes())
	}

	// Listeners
	var listeners []types.Resource
	if x.upstreamConnect {
		listeners = append(listeners, buildActorConnectListener(x.ingressCache))
	}
	if connectEnabled {
		listeners = append(listeners, x.buildMainInternalListener())
	}
	var secrets []types.Resource
	if httpsEnabled {
		listeners = append(listeners, x.buildHttpsListener())
	}
	if connectEnabled {
		listeners = append(listeners, x.buildConnectTerminateTLSListener())
	}
	if httpsEnabled || connectEnabled {
		secrets = append(secrets, x.buildTlsSecret(), x.buildIngressClientTrustSecret())
	}
	// Mirrors buildUpstreamTransportSocket's gating: the actor-facing socket
	// exists only when the credential bundle is configured, and it references
	// the trust secret only when the trust bundle is too.
	if x.upstreamCredentialBundlePath != "" {
		secrets = append(secrets, x.buildUpstreamCertSecret())
		if x.upstreamTrustBundlePath != "" {
			secrets = append(secrets, x.buildUpstreamTrustSecret())
		}
	}

	// Snapshot
	snapshot, err := cachev3.NewSnapshot(ver, map[resourcev3.Type][]types.Resource{
		resourcev3.ClusterType:  clusters,
		resourcev3.RouteType:    routes,
		resourcev3.ListenerType: listeners,
		resourcev3.SecretType:   secrets,
	})

	if err != nil {
		return fmt.Errorf("failed to build xDS Snapshot: %w", err)
	}

	if err := snapshot.Consistent(); err != nil {
		return fmt.Errorf("snapshot evaluation failed integrity check: %w", err)
	}

	slog.Info("Deploying updated xDS configuration snapshot", slog.String("version", ver))
	return x.snapshot.SetSnapshot(context.Background(), NodeID, snapshot)
}

// Serve starts the xDS gRPC server. Callers must call UpdateSnapshot at
// least once before calling Serve.
func (x *XdsServer) Serve(ctx context.Context, lis net.Listener) error {
	grpcServer := grpc.NewServer(
		grpc.StatsHandler(otelgrpc.NewServerHandler()),
	)
	discoverygrpc.RegisterAggregatedDiscoveryServiceServer(grpcServer, x.srv)
	clustergrpc.RegisterClusterDiscoveryServiceServer(grpcServer, x.srv)
	endpointgrpc.RegisterEndpointDiscoveryServiceServer(grpcServer, x.srv)
	listenergrpc.RegisterListenerDiscoveryServiceServer(grpcServer, x.srv)
	routegrpc.RegisterRouteDiscoveryServiceServer(grpcServer, x.srv)
	secretgrpc.RegisterSecretDiscoveryServiceServer(grpcServer, x.srv)

	errChan := make(chan error, 1)
	go func() {
		if err := grpcServer.Serve(lis); err != nil {
			errChan <- err
		}
	}()

	select {
	case <-ctx.Done():
		// Hard stop, deliberately: ADS streams are open-ended, so GracefulStop
		// would block until Envoy disconnects — which during shutdown it only
		// does by dying. xDS clients treat a control-plane disconnect as benign
		// (reconnect with backoff, keep the last delivered config), and the
		// drain sequence only cancels this context after Envoy has drained.
		grpcServer.Stop()
		return nil
	case err := <-errChan:
		return err
	}
}

func (x *XdsServer) buildCluster() *clusterv3.Cluster {
	return &clusterv3.Cluster{
		Name:           ClusterName,
		ConnectTimeout: durationpb.New(250 * time.Millisecond),
		ClusterDiscoveryType: &clusterv3.Cluster_Type{
			Type: clusterv3.Cluster_STATIC,
		},
		LbPolicy: clusterv3.Cluster_ROUND_ROBIN,
		CircuitBreakers: &clusterv3.CircuitBreakers{
			Thresholds: []*clusterv3.CircuitBreakers_Thresholds{{
				Priority:    corev3.RoutingPriority_DEFAULT,
				MaxRequests: wrapperspb.UInt32(x.extProcMaxRequests),
			}},
		},
		LoadAssignment: &endpointv3.ClusterLoadAssignment{
			ClusterName: ClusterName,
			Endpoints: []*endpointv3.LocalityLbEndpoints{
				{
					LbEndpoints: []*endpointv3.LbEndpoint{
						{
							HostIdentifier: &endpointv3.LbEndpoint_Endpoint{
								Endpoint: &endpointv3.Endpoint{
									Address: &corev3.Address{
										Address: &corev3.Address_SocketAddress{
											SocketAddress: &corev3.SocketAddress{
												Address: x.extprocAddr,
												PortSpecifier: &corev3.SocketAddress_PortValue{
													PortValue: uint32(x.extprocPort),
												},
											},
										},
									},
								},
							},
						},
					},
				},
			},
		},
		TypedExtensionProtocolOptions: map[string]*anypb.Any{
			httpProtocolOptionsName: newAny(&httpv3.HttpProtocolOptions{
				UpstreamProtocolOptions: &httpv3.HttpProtocolOptions_ExplicitHttpConfig_{
					ExplicitHttpConfig: &httpv3.HttpProtocolOptions_ExplicitHttpConfig{
						ProtocolConfig: &httpv3.HttpProtocolOptions_ExplicitHttpConfig_Http2ProtocolOptions{},
					},
				},
			}),
		},
	}
}

// buildOtlpCollectorCluster builds a STRICT_DNS HTTP/2 cluster that
// targets the OTLP gRPC collector. Required when HCM tracing is enabled
// so Envoy has somewhere to ship spans.
func (x *XdsServer) buildOtlpCollectorCluster() *clusterv3.Cluster {
	return &clusterv3.Cluster{
		Name:           OtlpClusterName,
		ConnectTimeout: durationpb.New(1 * time.Second),
		ClusterDiscoveryType: &clusterv3.Cluster_Type{
			Type: clusterv3.Cluster_STRICT_DNS,
		},
		LbPolicy: clusterv3.Cluster_ROUND_ROBIN,
		LoadAssignment: &endpointv3.ClusterLoadAssignment{
			ClusterName: OtlpClusterName,
			Endpoints: []*endpointv3.LocalityLbEndpoints{
				{
					LbEndpoints: []*endpointv3.LbEndpoint{
						{
							HostIdentifier: &endpointv3.LbEndpoint_Endpoint{
								Endpoint: &endpointv3.Endpoint{
									Address: &corev3.Address{
										Address: &corev3.Address_SocketAddress{
											SocketAddress: &corev3.SocketAddress{
												Address: x.otlpHost,
												PortSpecifier: &corev3.SocketAddress_PortValue{
													PortValue: x.otlpPort,
												},
											},
										},
									},
								},
							},
						},
					},
				},
			},
		},
		TypedExtensionProtocolOptions: map[string]*anypb.Any{
			httpProtocolOptionsName: newAny(&httpv3.HttpProtocolOptions{
				UpstreamProtocolOptions: &httpv3.HttpProtocolOptions_ExplicitHttpConfig_{
					ExplicitHttpConfig: &httpv3.HttpProtocolOptions_ExplicitHttpConfig{
						ProtocolConfig: &httpv3.HttpProtocolOptions_ExplicitHttpConfig_Http2ProtocolOptions{},
					},
				},
			}),
		},
	}
}

// buildUpstreamTransportSocket returns the actor-facing mTLS transport socket
// for the ORIGINAL_DST actor cluster, or nil when upstream mTLS is not
// configured. The router presents its podidentity credential bundle as the
// client cert and validates the atunnel ingress server against the trust
// bundle. The cluster accepts any SPIFFE ID in the trust domain;
// workerIdentityFilterStateFilter narrows each connection to the routed worker.
//
// Both the client cert and the trust bundle are referenced as SDS secrets
// served by this same control plane over ADS, never inlined as file
// DataSources: Envoy reads an inline file once when the cluster warms and
// caches the bytes for the process lifetime, so an inlined podidentity leaf
// goes stale at its 24h expiry and every actor dial then fails the handshake.
func (x *XdsServer) buildUpstreamTransportSocket() *corev3.TransportSocket {
	if x.upstreamCredentialBundlePath == "" {
		return nil
	}

	commonTls := &tlsv3.CommonTlsContext{
		TlsCertificateSdsSecretConfigs: []*tlsv3.SdsSecretConfig{
			{
				Name:      UpstreamCertSecretName,
				SdsConfig: adsConfigSource(),
			},
		},
	}
	if x.upstreamTrustBundlePath != "" {
		// The trusted CA arrives over SDS (see buildUpstreamTrustSecret) so it
		// tracks ClusterTrustBundle rotation, while the SAN matcher stays
		// inline in the default context. Envoy merges the two, which is why
		// this is a combined rather than a plain SDS validation context.
		defaultCtx := &tlsv3.CertificateValidationContext{
			MatchTypedSubjectAltNames: []*tlsv3.SubjectAltNameMatcher{
				{
					SanType: tlsv3.SubjectAltNameMatcher_URI,
					Matcher: &matcherv3.StringMatcher{
						MatchPattern: &matcherv3.StringMatcher_Prefix{Prefix: trustDomainSPIFFEPrefix},
					},
				},
			},
		}
		commonTls.ValidationContextType = &tlsv3.CommonTlsContext_CombinedValidationContext{
			CombinedValidationContext: &tlsv3.CommonTlsContext_CombinedCertificateValidationContext{
				DefaultValidationContext: defaultCtx,
				ValidationContextSdsSecretConfig: &tlsv3.SdsSecretConfig{
					Name:      UpstreamTrustSecretName,
					SdsConfig: adsConfigSource(),
				},
			},
		}
	}

	// MaxSessionKeys 0 turns off TLS session resumption. On a resumed
	// handshake the worker sends no certificate, so Envoy checks the one it
	// saved earlier. That check fails after the worker rotates its
	// certificate and the old one expires.
	upstreamTls := &tlsv3.UpstreamTlsContext{
		CommonTlsContext: commonTls,
		MaxSessionKeys:   wrapperspb.UInt32(0),
	}
	upstreamTlsAny := newAny(upstreamTls)
	return &corev3.TransportSocket{
		Name: "envoy.transport_sockets.tls",
		ConfigType: &corev3.TransportSocket_TypedConfig{
			TypedConfig: upstreamTlsAny,
		},
	}
}

func rawBuffer() *corev3.TransportSocket {
	return &corev3.TransportSocket{
		Name:       "raw_buffer",
		ConfigType: &corev3.TransportSocket_TypedConfig{TypedConfig: newAny(&rawbufferv3.RawBuffer{})},
	}
}

// internalListenerAssignment points a cluster at an internal listener.
func internalListenerAssignment(clusterName, listenerName string) *endpointv3.ClusterLoadAssignment {
	return &endpointv3.ClusterLoadAssignment{
		ClusterName: clusterName,
		Endpoints: []*endpointv3.LocalityLbEndpoints{
			{
				LbEndpoints: []*endpointv3.LbEndpoint{
					{
						HostIdentifier: &endpointv3.LbEndpoint_Endpoint{
							Endpoint: &endpointv3.Endpoint{
								Address: &corev3.Address{
									Address: &corev3.Address_EnvoyInternalAddress{
										EnvoyInternalAddress: &corev3.EnvoyInternalAddress{
											AddressNameSpecifier: &corev3.EnvoyInternalAddress_ServerListenerName{
												ServerListenerName: listenerName,
											},
										},
									},
								},
							},
						},
					},
				},
			},
		},
	}
}

// MainInternalCluster is a simple cluster that sends traffic to the main_internal
// internal listener (used only for CONNECT requests).
func (x *XdsServer) buildMainInternalCluster() *clusterv3.Cluster {
	return &clusterv3.Cluster{
		Name: MainInternalName,
		ClusterDiscoveryType: &clusterv3.Cluster_Type{
			Type: clusterv3.Cluster_STATIC,
		},
		LoadAssignment: internalListenerAssignment(MainInternalName, MainInternalName),
		TransportSocket: &corev3.TransportSocket{
			Name: "internal_upstream",
			ConfigType: &corev3.TransportSocket_TypedConfig{
				TypedConfig: newAny(&internalupstreamv3.InternalUpstreamTransport{
					TransportSocket: rawBuffer(),
					PassthroughMetadata: []*internalupstreamv3.InternalUpstreamTransport_MetadataValueSource{
						{
							// The original_dst LISTENER FILTER's detected destination is
							// genuinely host-associated state (there is no real
							// SO_ORIGINAL_DST on this internal-listener hop), so Host kind
							// is correct here.
							Kind: &metadatav3.MetadataKind{
								Kind: &metadatav3.MetadataKind_Host_{},
							},
							Name: ingress.OriginalDstMetadataKey,
						},
					},
				}),
			},
		},
	}
}

// buildOriginalDstCluster dials the exact worker atunnel address supplied by
// ext_proc in dynamic metadata (see ingress.OriginalDstMetadataKey). It does
// not derive the destination from :authority. mTLS to atunnel is applied via
// the shared upstream transport socket (SPIFFE URI validation).
func (x *XdsServer) buildOriginalDstCluster() *clusterv3.Cluster {
	httpOpts := &httpv3.HttpProtocolOptions{
		CommonHttpProtocolOptions: &corev3.HttpProtocolOptions{
			IdleTimeout: durationpb.New(workerClusterIdleTimeout),
		},
		// Without upstream mTLS there is no atunnel leg to carry HTTP/2, so
		// legacy plaintext stays on HTTP/1.1. Envoy requires an
		// upstream_protocol_options oneof whenever HttpProtocolOptions is set.
		UpstreamProtocolOptions: &httpv3.HttpProtocolOptions_ExplicitHttpConfig_{
			ExplicitHttpConfig: &httpv3.HttpProtocolOptions_ExplicitHttpConfig{
				ProtocolConfig: &httpv3.HttpProtocolOptions_ExplicitHttpConfig_HttpProtocolOptions{
					HttpProtocolOptions: &corev3.Http1ProtocolOptions{},
				},
			},
		},
	}

	cluster := &clusterv3.Cluster{
		Name:               OriginalDstClusterName,
		ConnectTimeout:     durationpb.New(5 * time.Second),
		CleanupInterval:    durationpb.New(workerClusterCleanupInterval),
		UpstreamBindConfig: notSentLowatBindConfig(),
		ClusterDiscoveryType: &clusterv3.Cluster_Type{
			Type: clusterv3.Cluster_ORIGINAL_DST,
		},
		LbPolicy: clusterv3.Cluster_CLUSTER_PROVIDED,
		LbConfig: &clusterv3.Cluster_OriginalDstLbConfig_{
			OriginalDstLbConfig: &clusterv3.Cluster_OriginalDstLbConfig{
				MetadataKey: &metadatav3.MetadataKey{
					Key: ingress.OriginalDstMetadataKey,
					Path: []*metadatav3.MetadataKey_PathSegment{
						{Segment: &metadatav3.MetadataKey_PathSegment_Key{Key: ingress.OriginalDstAddressKey}},
					},
				},
			},
		},
	}

	if ts := x.buildUpstreamTransportSocket(); ts != nil {
		cluster.TransportSocket = ts
		// Mirror the downstream protocol to atunnel so HTTP/2 requests stay
		// HTTP/2 and gRPC keeps trailers and streaming end to end. atunnel
		// gates its own actor leg: it forwards HTTP/2 only for gRPC and
		// downgrades everything else, so an HTTP/2 client cannot break an
		// HTTP/1.1-only actor.
		httpOpts.UpstreamProtocolOptions = &httpv3.HttpProtocolOptions_UseDownstreamProtocolConfig{
			UseDownstreamProtocolConfig: &httpv3.HttpProtocolOptions_UseDownstreamHttpConfig{
				HttpProtocolOptions:  &corev3.Http1ProtocolOptions{},
				Http2ProtocolOptions: &corev3.Http2ProtocolOptions{},
			},
		}
	}

	cluster.TypedExtensionProtocolOptions = map[string]*anypb.Any{
		httpProtocolOptionsName: newAny(httpOpts),
	}

	return cluster
}

// buildActorTunnelCluster feeds the actor_connect listener, one tunnel per
// connection. The actor receives this protocol as is, so it is fixed per
// cluster: HTTP/2 for gRPC, HTTP/1.1 otherwise.
func buildActorTunnelCluster(name string, http2 bool) *clusterv3.Cluster {
	explicit := &httpv3.HttpProtocolOptions_ExplicitHttpConfig{
		ProtocolConfig: &httpv3.HttpProtocolOptions_ExplicitHttpConfig_HttpProtocolOptions{
			HttpProtocolOptions: &corev3.Http1ProtocolOptions{},
		},
	}
	if http2 {
		explicit.ProtocolConfig = &httpv3.HttpProtocolOptions_ExplicitHttpConfig_Http2ProtocolOptions{
			Http2ProtocolOptions: &corev3.Http2ProtocolOptions{},
		}
	}
	return &clusterv3.Cluster{
		Name: name,
		ClusterDiscoveryType: &clusterv3.Cluster_Type{
			Type: clusterv3.Cluster_STATIC,
		},
		LoadAssignment: internalListenerAssignment(name, ActorConnectName),
		TransportSocket: &corev3.TransportSocket{
			Name: "internal_upstream",
			ConfigType: &corev3.TransportSocket_TypedConfig{
				TypedConfig: newAny(&internalupstreamv3.InternalUpstreamTransport{
					TransportSocket: rawBuffer(),
				}),
			},
		},
		CircuitBreakers: &clusterv3.CircuitBreakers{
			Thresholds: []*clusterv3.CircuitBreakers_Thresholds{{
				Priority:           corev3.RoutingPriority_DEFAULT,
				MaxConnections:     wrapperspb.UInt32(tunnelCircuitBreakerLimit),
				MaxPendingRequests: wrapperspb.UInt32(tunnelCircuitBreakerLimit),
				MaxRequests:        wrapperspb.UInt32(tunnelCircuitBreakerLimit),
			}},
		},
		TypedExtensionProtocolOptions: map[string]*anypb.Any{
			httpProtocolOptionsName: newAny(&httpv3.HttpProtocolOptions{
				CommonHttpProtocolOptions: &corev3.HttpProtocolOptions{
					IdleTimeout: durationpb.New(tunnelIdleTimeout),
				},
				UpstreamProtocolOptions: &httpv3.HttpProtocolOptions_ExplicitHttpConfig_{
					ExplicitHttpConfig: explicit,
				},
			}),
		},
	}
}

// buildActorConnectCluster dials atunnel's CONNECT port on the worker that
// actor_connect puts in filter state. HTTP/2 lets a worker's tunnels share a
// connection.
func (x *XdsServer) buildActorConnectCluster() *clusterv3.Cluster {
	return &clusterv3.Cluster{
		Name:               ActorConnectName,
		ConnectTimeout:     durationpb.New(5 * time.Second),
		CleanupInterval:    durationpb.New(workerClusterCleanupInterval),
		UpstreamBindConfig: notSentLowatBindConfig(),
		ClusterDiscoveryType: &clusterv3.Cluster_Type{
			Type: clusterv3.Cluster_ORIGINAL_DST,
		},
		LbPolicy: clusterv3.Cluster_CLUSTER_PROVIDED,
		LbConfig: &clusterv3.Cluster_OriginalDstLbConfig_{
			OriginalDstLbConfig: &clusterv3.Cluster_OriginalDstLbConfig{
				UpstreamPortOverride: wrapperspb.UInt32(atunnelingress.DefaultConnectPort),
			},
		},
		TransportSocket: x.buildUpstreamTransportSocket(),
		CircuitBreakers: &clusterv3.CircuitBreakers{
			Thresholds: []*clusterv3.CircuitBreakers_Thresholds{{
				Priority:           corev3.RoutingPriority_DEFAULT,
				MaxConnections:     wrapperspb.UInt32(actorConnectCircuitBreakerLimit),
				MaxPendingRequests: wrapperspb.UInt32(actorConnectCircuitBreakerLimit),
				MaxRequests:        wrapperspb.UInt32(actorConnectCircuitBreakerLimit),
			}},
		},
		TypedExtensionProtocolOptions: map[string]*anypb.Any{
			httpProtocolOptionsName: newAny(&httpv3.HttpProtocolOptions{
				CommonHttpProtocolOptions: &corev3.HttpProtocolOptions{
					IdleTimeout: durationpb.New(workerClusterIdleTimeout),
				},
				UpstreamProtocolOptions: &httpv3.HttpProtocolOptions_ExplicitHttpConfig_{
					ExplicitHttpConfig: &httpv3.HttpProtocolOptions_ExplicitHttpConfig{
						ProtocolConfig: &httpv3.HttpProtocolOptions_ExplicitHttpConfig_Http2ProtocolOptions{
							Http2ProtocolOptions: &corev3.Http2ProtocolOptions{},
						},
					},
				},
			}),
		},
	}
}

func (x *XdsServer) buildRoutes() *routev3.RouteConfiguration {
	var routes []*routev3.Route
	if x.upstreamConnect {
		routes = x.buildActorTunnelRoutes()
	} else {
		routes = x.withCachedRoute(&routev3.Route{
			Match: &routev3.RouteMatch{
				PathSpecifier: &routev3.RouteMatch_Prefix{
					Prefix: "/",
				},
			},
			Action: &routev3.Route_Route{
				Route: x.workloadRouteAction(OriginalDstClusterName),
			},
			RequestHeadersToAdd: []*corev3.HeaderValueOption{
				{
					Header: &corev3.HeaderValue{
						Key: atunnelingress.TargetPortHeader,
						Value: fmt.Sprintf("%%DYNAMIC_METADATA(%s:%s)%%",
							ingress.OriginalDstMetadataKey, ingress.OriginalDstPortKey),
					},
					AppendAction: corev3.HeaderValueOption_OVERWRITE_IF_EXISTS_OR_ADD,
				},
			},
			RequestHeadersToRemove: []string{atenet.NoRouterReplayHeader},
			// Strips the actor's header. The ingress-cache filter sets its own
			// after the router has applied this.
			ResponseHeadersToRemove: []string{atenet.NotDeliveredHeader},
		})
	}
	return &routev3.RouteConfiguration{
		Name: RouteName,
		VirtualHosts: []*routev3.VirtualHost{
			{
				Name:    "local_service",
				Domains: []string{"*"},
				Routes:  routes,
			},
		},
	}
}

// withCachedRoute returns a pair of routes: a copy of r that matches the
// cache-hit dynamic metadata and disables ext_proc, followed by r itself.
// Without the ingress cache it returns r alone, so no route skips ext_proc.
func (x *XdsServer) withCachedRoute(r *routev3.Route) []*routev3.Route {
	if !x.ingressCache {
		return []*routev3.Route{r}
	}
	cached := proto.Clone(r).(*routev3.Route)
	cached.Match.DynamicMetadata = []*matcherv3.MetadataMatcher{{
		Filter: cacheHitMetadataNamespace,
		Path: []*matcherv3.MetadataMatcher_PathSegment{{
			Segment: &matcherv3.MetadataMatcher_PathSegment_Key{Key: cacheHitMetadataKey},
		}},
		Value: &matcherv3.ValueMatcher{
			MatchPattern: &matcherv3.ValueMatcher_StringMatch{
				StringMatch: &matcherv3.StringMatcher{
					MatchPattern: &matcherv3.StringMatcher_Exact{Exact: cacheHitMetadataValue},
				},
			},
		},
	}}
	cached.TypedPerFilterConfig = map[string]*anypb.Any{
		httpExtProcFilterName: newAny(&extprocv3filter.ExtProcPerRoute{
			Override: &extprocv3filter.ExtProcPerRoute_Disabled{
				Disabled: true,
			},
		}),
	}
	return []*routev3.Route{cached, r}
}

func (x *XdsServer) workloadRouteAction(cluster string) *routev3.RouteAction {
	return &routev3.RouteAction{
		ClusterSpecifier: &routev3.RouteAction_Cluster{
			Cluster: cluster,
		},
		// Two separate limits: Timeout bounds the upstream response,
		// IdleTimeout bounds a stream with no activity on it, and
		// routeIdleTimeout keeps the second from firing before the
		// first. This route also serves CONNECT-tunneled traffic
		// re-injected via main_internal, where Envoy applies Timeout to
		// the whole tunnel lifetime, so a long-lived tunnel needs
		// --route-timeout raised like a long LLM turn does.
		Timeout:     durationpb.New(x.routeTimeout),
		IdleTimeout: durationpb.New(x.routeIdleTimeout()),
	}
}

// buildActorTunnelRoutes sends gRPC over HTTP/2 and everything else over
// HTTP/1.1, so HTTP/1.1-only actors keep working. A route can't see the
// client's protocol, so gRPC-shaped HTTP/1.1 requests go out as HTTP/2 too.
func (x *XdsServer) buildActorTunnelRoutes() []*routev3.Route {
	route := func(cluster string, headers ...*routev3.HeaderMatcher) *routev3.Route {
		return &routev3.Route{
			Match: &routev3.RouteMatch{
				PathSpecifier: &routev3.RouteMatch_Prefix{
					Prefix: "/",
				},
				Headers: headers,
			},
			Action: &routev3.Route_Route{
				Route: x.workloadRouteAction(cluster),
			},
			// Nothing past this point strips these before the actor.
			RequestHeadersToRemove: []string{atenet.TargetActorHeader, atenet.NoRouterReplayHeader},
			// atunnel relays tunneled responses as raw bytes and can't strip
			// these headers. Its own rejections fail the CONNECT directly and
			// never reach this route.
			ResponseHeadersToRemove: []string{atunnelingress.StaleAssignmentHeader, atenet.NotDeliveredHeader},
		}
	}
	grpcHeaders := []*routev3.HeaderMatcher{
		{
			Name: ":method",
			HeaderMatchSpecifier: &routev3.HeaderMatcher_StringMatch{
				StringMatch: &matcherv3.StringMatcher{
					MatchPattern: &matcherv3.StringMatcher_Exact{Exact: "POST"},
				},
			},
		},
		{
			Name: "content-type",
			HeaderMatchSpecifier: &routev3.HeaderMatcher_StringMatch{
				StringMatch: &matcherv3.StringMatcher{
					MatchPattern: &matcherv3.StringMatcher_SafeRegex{
						SafeRegex: &matcherv3.RegexMatcher{Regex: `(?i)^application/grpc([+;].*)?$`},
					},
				},
			},
		},
	}
	routes := x.withCachedRoute(route(ActorTunnelHTTP2ClusterName, grpcHeaders...))
	return append(routes, x.withCachedRoute(route(ActorTunnelHTTP1ClusterName))...)
}

func (x *XdsServer) buildMainInternalListener() *listenerv3.Listener {
	return &listenerv3.Listener{
		Name: MainInternalName,
		ListenerSpecifier: &listenerv3.Listener_InternalListener{
			InternalListener: &listenerv3.Listener_InternalListenerConfig{},
		},
		// A single, unconditional HTTP chain: every CONNECT-tunneled protocol
		// this router understands is HTTP, so there is nothing left for a
		// FilterChainMatcher to key off of.
		FilterChains: []*listenerv3.FilterChain{
			{
				Filters: []*listenerv3.Filter{
					{
						Name: "envoy.filters.network.http_connection_manager",
						ConfigType: &listenerv3.Filter_TypedConfig{
							TypedConfig: x.buildHcm("main_internal", false),
						},
					},
				},
			},
		},
		// buildMainInternalCluster's PassthroughMetadata reads this filter's
		// Host-kind filter state and forwards it to the actor connection.
		ListenerFilters: []*listenerv3.ListenerFilter{
			{
				Name: "envoy.filters.listener.original_dst",
				ConfigType: &listenerv3.ListenerFilter_TypedConfig{
					TypedConfig: newAny(&originaldstv3.OriginalDst{}),
				},
			},
		},
	}
}

// filterStateValue sets key from format. An empty factory means the one
// registered under key.
func filterStateValue(key, factory, format string, shared setfilterstatecommonv3.FilterStateValue_SharedWithUpstream) *setfilterstatecommonv3.FilterStateValue {
	return &setfilterstatecommonv3.FilterStateValue{
		Key: &setfilterstatecommonv3.FilterStateValue_ObjectKey{
			ObjectKey: key,
		},
		FactoryKey: factory,
		Value: &setfilterstatecommonv3.FilterStateValue_FormatString{
			FormatString: &corev3.SubstitutionFormatString{
				Format: &corev3.SubstitutionFormatString_TextFormatSource{
					TextFormatSource: &corev3.DataSource{
						Specifier: &corev3.DataSource_InlineString{
							InlineString: format,
						},
					},
				},
			},
		},
		SharedWithUpstream: shared,
	}
}

func setFilterStateHTTPFilter(values ...*setfilterstatecommonv3.FilterStateValue) *hcmv3.HttpFilter {
	return &hcmv3.HttpFilter{
		Name: "envoy.filters.http.set_filter_state",
		ConfigType: &hcmv3.HttpFilter_TypedConfig{
			TypedConfig: newAny(&setfilterstatev3.Config{
				OnRequestHeaders: values,
			}),
		},
	}
}

// actorRoutingFilterStateFilter captures the actor routing header so
// main_internal can read it across the CONNECT internal-listener hop. With
// captureAuthority it also captures the authority, and pools the hop by both.
func actorRoutingFilterStateFilter(captureAuthority bool) *hcmv3.HttpFilter {
	once := setfilterstatecommonv3.FilterStateValue_ONCE
	actor := "%CEL(request.headers['" + atenet.TargetActorHeader + "'])%"
	values := []*setfilterstatecommonv3.FilterStateValue{
		filterStateValue(extproc.TargetActorFilterStateKey, "envoy.string", actor, once),
	}
	if captureAuthority {
		authority := "%REQ(" + extproc.AuthorityHeader + ")%"
		values = append(values,
			filterStateValue(extproc.ConnectAuthorityFilterStateKey, "envoy.string", authority, once),
			// ParseTargetActor only accepts atespace/name labels, so the actor
			// never contains "|" and the first "|" splits the key unambiguously.
			filterStateValue(connectPoolFilterStateKey, "envoy.hashable_string", actor+"|"+authority, once))
	}
	return setFilterStateHTTPFilter(values...)
}

// actorTunnelFilterStateFilter copies ext_proc's routing decision into filter
// state. It must run after ext_proc, which overwrites the actor header with the
// checked value.
func actorTunnelFilterStateFilter() *hcmv3.HttpFilter {
	worker := "%DYNAMIC_METADATA(" + ingress.OriginalDstMetadataKey + ":" + ingress.OriginalDstAddressKey + ")%"
	actor := "%REQ(" + atenet.TargetActorHeader + ")%"
	port := "%DYNAMIC_METADATA(" + ingress.OriginalDstMetadataKey + ":" + ingress.OriginalDstPortKey + ")%"
	once := setfilterstatecommonv3.FilterStateValue_ONCE
	return setFilterStateHTTPFilter(
		filterStateValue(tunnelKeyFilterStateKey, "envoy.hashable_string", worker+"|"+actor+"|"+port, once),
		filterStateValue(tunnelWorkerFilterStateKey, "envoy.string", worker, once),
		filterStateValue(tunnelActorFilterStateKey, "envoy.string", actor, once),
		filterStateValue(tunnelPortFilterStateKey, "envoy.string", port, once),
	)
}

// workerIdentityFilterStateFilter requires atunnel's certificate to carry the
// worker SPIFFE ID ext_proc resolved. Sharing it once with the upstream also
// covers the CONNECT tunnel's connection; missing metadata becomes "-", which
// never matches.
func workerIdentityFilterStateFilter() *hcmv3.HttpFilter {
	workerID := "%DYNAMIC_METADATA(" + ingress.OriginalDstMetadataKey + ":" + ingress.WorkerSPIFFEIDKey + ")%"
	return setFilterStateHTTPFilter(
		filterStateValue(upstreamSANsFilterStateKey, "", workerID, setfilterstatecommonv3.FilterStateValue_ONCE),
	)
}

// notDeliveredTrailerStripFilter strips x-ate-not-delivered from upstream
// HTTP/2 response trailers unconditionally (even with IngressCache disabled),
// since Route.ResponseHeadersToRemove only covers response headers. Placed
// between the ingress-cache filter and ext_proc so on the encode path it runs
// before the ingress-cache filter (leaving the filter's own header intact).
func notDeliveredTrailerStripFilter() *hcmv3.HttpFilter {
	return &hcmv3.HttpFilter{
		Name: httpHeaderMutationFilterName,
		ConfigType: &hcmv3.HttpFilter_TypedConfig{
			TypedConfig: newAny(&headermutationv3.HeaderMutation{
				Mutations: &headermutationv3.Mutations{
					ResponseTrailersMutations: []*mutationrulesv3.HeaderMutation{
						{
							Action: &mutationrulesv3.HeaderMutation_Remove{
								Remove: atenet.NotDeliveredHeader,
							},
						},
					},
				},
			}),
		},
	}
}

// buildActorConnectListener turns each connection from an actor_tunnel cluster
// into a CONNECT to atunnel, which takes the port from the authority and
// ignores the host. With ingressCache, the tunnel_watcher network filter
// runs ahead of tcp_proxy.
func buildActorConnectListener(ingressCache bool) *listenerv3.Listener {
	listener := &listenerv3.Listener{
		Name: ActorConnectName,
		ListenerSpecifier: &listenerv3.Listener_InternalListener{
			InternalListener: &listenerv3.Listener_InternalListenerConfig{},
		},
		FilterChains: []*listenerv3.FilterChain{
			{
				Filters: []*listenerv3.Filter{
					{
						// Set here so the address stays out of the tunnel
						// pool's key.
						Name: "envoy.filters.network.set_filter_state",
						ConfigType: &listenerv3.Filter_TypedConfig{
							TypedConfig: newAny(&setfilterstatenetworkv3.Config{
								OnNewConnection: []*setfilterstatecommonv3.FilterStateValue{
									filterStateValue(extproc.OriginalDstFilterStateKey, "",
										"%FILTER_STATE("+tunnelWorkerFilterStateKey+":PLAIN)%",
										setfilterstatecommonv3.FilterStateValue_NONE),
								},
							}),
						},
					},
					{
						Name: "envoy.filters.network.tcp_proxy",
						ConfigType: &listenerv3.Filter_TypedConfig{
							TypedConfig: newAny(&tcpproxyv3.TcpProxy{
								StatPrefix: ActorConnectName,
								ClusterSpecifier: &tcpproxyv3.TcpProxy_Cluster{
									Cluster: ActorConnectName,
								},
								TunnelingConfig: &tcpproxyv3.TcpProxy_TunnelingConfig{
									Hostname: "actor:%FILTER_STATE(" + tunnelPortFilterStateKey + ":PLAIN)%",
									HeadersToAdd: []*corev3.HeaderValueOption{
										{
											Header: &corev3.HeaderValue{
												Key:   atenet.TargetActorHeader,
												Value: "%FILTER_STATE(" + tunnelActorFilterStateKey + ":PLAIN)%",
											},
											AppendAction: corev3.HeaderValueOption_OVERWRITE_IF_EXISTS_OR_ADD,
										},
									},
									// Logs why atunnel refused a CONNECT; the
									// client only sees a 503.
									PropagateResponseHeaders: true,
								},
								// Off, so tunnelIdleTimeout and the route
								// timeouts always fire first.
								IdleTimeout: durationpb.New(0),
								AccessLog:   stdoutAccessLog(tunnelAccessLogFormat),
							}),
						},
					},
				},
			},
		},
	}
	if ingressCache {
		chain := listener.GetFilterChains()[0]
		proxy := chain.Filters[len(chain.Filters)-1]
		chain.Filters = append(chain.Filters[:len(chain.Filters)-1], ingressCacheTunnelWatcherFilter(), proxy)
	}
	return listener
}

// ingressCacheTunnelWatcherFilter is the ingress-cache module's network filter for
// actor_connect. It must run ahead of tcp_proxy to see the tunnel close; see
// ingressCacheTunnelWatcherFilterName.
func ingressCacheTunnelWatcherFilter() *listenerv3.Filter {
	return &listenerv3.Filter{
		Name: networkDynamicModulesFilterName,
		ConfigType: &listenerv3.Filter_TypedConfig{
			TypedConfig: newAny(&networkdynamicmodulesv3.DynamicModuleNetworkFilter{
				DynamicModuleConfig: &dynamicmodulesv3.DynamicModuleConfig{
					Name: ingressCacheDynamicModuleName,
				},
				FilterName: ingressCacheTunnelWatcherFilterName,
			}),
		},
	}
}

func (x *XdsServer) buildConnectTerminateHCM(statPrefix string) *anypb.Any {
	routerAny := newAny(&routerv3.Router{})
	hcm := newAny(&hcmv3.HttpConnectionManager{
		StatPrefix:        statPrefix,
		GenerateRequestId: &wrapperspb.BoolValue{Value: true},
		Tracing:           x.buildTracing(),
		// TODO: this format is not very useful for CONNECT requests.
		// Need to customize it to surface useful information
		AccessLog: stdoutAccessLog(accessLogFormat),
		RouteSpecifier: &hcmv3.HttpConnectionManager_RouteConfig{
			RouteConfig: buildConnectRoutes(),
		},
		UpgradeConfigs: []*hcmv3.HttpConnectionManager_UpgradeConfig{
			{
				UpgradeType: ConnectUpgradeType,
			},
			{
				UpgradeType: "websocket",
			},
		},
		CodecType: hcmv3.HttpConnectionManager_AUTO,
		HttpFilters: []*hcmv3.HttpFilter{
			actorRoutingFilterStateFilter(true),
			{
				Name: "envoy.filters.http.router",
				ConfigType: &hcmv3.HttpFilter_TypedConfig{
					TypedConfig: routerAny,
				},
			},
		},
		Http2ProtocolOptions: &corev3.Http2ProtocolOptions{
			AllowConnect: true,
		},
	})

	return hcm
}

func buildConnectRoutes() *routev3.RouteConfiguration {
	return &routev3.RouteConfiguration{
		Name: "default",
		VirtualHosts: []*routev3.VirtualHost{
			{
				Name:    "default",
				Domains: []string{"*"},
				Routes: []*routev3.Route{
					{
						Match: &routev3.RouteMatch{
							PathSpecifier: &routev3.RouteMatch_ConnectMatcher_{},
						},
						Action: &routev3.Route_Route{
							Route: &routev3.RouteAction{
								UpgradeConfigs: []*routev3.RouteAction_UpgradeConfig{
									{
										UpgradeType:   ConnectUpgradeType,
										ConnectConfig: &routev3.RouteAction_UpgradeConfig_ConnectConfig{},
									},
								},
								ClusterSpecifier: &routev3.RouteAction_Cluster{
									Cluster: MainInternalName,
								},
								// Envoy applies the route timeout to a CONNECT tunnel's whole
								// lifetime, not just its headers; left at Envoy's 15s default
								// this would silently kill every tunnel after 15s. 0 disables
								// it -- the tunnel's lifetime is bounded by idle timeout,
								// drain, and the peers themselves.
								Timeout: durationpb.New(0),
							},
						},
					},
				},
			},
		},
	}
}

// buildHcm builds the HTTP ext_proc-fronted HCM shared by the ingress_https and
// main_internal listeners. captureActorRouting preserves
// the actor routing header across CONNECT re-entry.
func (x *XdsServer) buildHcm(statPrefix string, captureActorRouting bool) *anypb.Any {
	extProcConfig := newAny(&extprocv3filter.ExternalProcessor{
		GrpcService: &corev3.GrpcService{
			TargetSpecifier: &corev3.GrpcService_EnvoyGrpc_{
				EnvoyGrpc: &corev3.GrpcService_EnvoyGrpc{
					ClusterName: ClusterName,
				},
			},
			Timeout: durationpb.New(x.extProcMessageTimeout),
		},
		MutationRules: &mutationrulesv3.HeaderMutationRules{
			AllowAllRouting: &wrapperspb.BoolValue{Value: true},
		},
		// Bound how long Envoy waits for the router's ext_proc response. Must
		// cover the parking budget (see SetExtProcMessageTimeout): a parked
		// request is held open here until the router itself resolves or sheds it.
		MessageTimeout: durationpb.New(x.extProcMessageTimeout),
		ProcessingMode: &extprocv3filter.ProcessingMode{
			RequestHeaderMode:   extprocv3filter.ProcessingMode_SEND,
			ResponseHeaderMode:  extprocv3filter.ProcessingMode_SKIP,
			RequestBodyMode:     extprocv3filter.ProcessingMode_NONE,
			ResponseBodyMode:    extprocv3filter.ProcessingMode_NONE,
			RequestTrailerMode:  extprocv3filter.ProcessingMode_SKIP,
			ResponseTrailerMode: extprocv3filter.ProcessingMode_SKIP,
		},
		RequestAttributes: []string{
			extproc.TargetActorFilterStateAttribute,
			extproc.ConnectAuthorityFilterStateAttribute,
		},
		MetadataOptions: &extprocv3filter.MetadataOptions{
			ForwardingNamespaces: &extprocv3filter.MetadataOptions_MetadataNamespaces{
				Untyped: []string{ingress.OriginalDstMetadataKey},
			},
			ReceivingNamespaces: &extprocv3filter.MetadataOptions_MetadataNamespaces{
				Untyped: []string{ingress.OriginalDstMetadataKey},
			},
		},
	})

	routerAny := newAny(&routerv3.Router{})

	httpFilters := []*hcmv3.HttpFilter{}
	if captureActorRouting {
		httpFilters = append(httpFilters, actorRoutingFilterStateFilter(false))
	}
	if x.ingressCache {
		httpFilters = append(httpFilters, &hcmv3.HttpFilter{
			Name: httpDynamicModulesFilterName,
			ConfigType: &hcmv3.HttpFilter_TypedConfig{
				TypedConfig: newAny(&httpdynamicmodulesv3.DynamicModuleFilter{
					DynamicModuleConfig: &dynamicmodulesv3.DynamicModuleConfig{
						Name: ingressCacheDynamicModuleName,
					},
					FilterName:   ingressCacheDynamicModuleName,
					FilterConfig: x.ingressCacheFilterConfig(),
				}),
			},
		})
	}
	httpFilters = append(httpFilters,
		notDeliveredTrailerStripFilter(),
		&hcmv3.HttpFilter{
			Name: httpExtProcFilterName,
			ConfigType: &hcmv3.HttpFilter_TypedConfig{
				TypedConfig: extProcConfig,
			},
		},
	)
	if x.upstreamConnect {
		httpFilters = append(httpFilters, actorTunnelFilterStateFilter())
	}
	if x.upstreamValidated() {
		httpFilters = append(httpFilters, workerIdentityFilterStateFilter())
	}
	httpFilters = append(httpFilters, &hcmv3.HttpFilter{
		Name: "envoy.filters.http.router",
		ConfigType: &hcmv3.HttpFilter_TypedConfig{
			TypedConfig: routerAny,
		},
	})

	hcm := newAny(&hcmv3.HttpConnectionManager{
		StatPrefix:        statPrefix,
		GenerateRequestId: &wrapperspb.BoolValue{Value: true},
		UpgradeConfigs: []*hcmv3.HttpConnectionManager_UpgradeConfig{
			{UpgradeType: "websocket"},
		},
		Tracing:     x.buildTracing(),
		AccessLog:   stdoutAccessLog(accessLogFormat),
		HttpFilters: httpFilters,
		RouteSpecifier: &hcmv3.HttpConnectionManager_Rds{
			Rds: &hcmv3.Rds{
				RouteConfigName: RouteName,
				ConfigSource: &corev3.ConfigSource{
					ResourceApiVersion: corev3.ApiVersion_V3,
					ConfigSourceSpecifier: &corev3.ConfigSource_Ads{
						Ads: &corev3.AggregatedConfigSource{},
					},
				},
			},
		},
	})
	return hcm
}

// buildTracing returns the HCM Tracing block that points Envoy at the
// configured OTLP gRPC collector. Returns nil when no collector is set,
// in which case Envoy emits no spans on its own.
//
// RandomSampling is the root decision for requests arriving without a
// traceparent. Requests already sampled by the caller (kubectl-ate --trace,
// load generators) are continued regardless of the percent, and downstream
// ParentBased samplers keep the decision end to end.
func (x *XdsServer) buildTracing() *hcmv3.HttpConnectionManager_Tracing {
	if x.otlpHost == "" {
		return nil
	}
	otelConfig := newAny(&tracev3.OpenTelemetryConfig{
		GrpcService: &corev3.GrpcService{
			TargetSpecifier: &corev3.GrpcService_EnvoyGrpc_{
				EnvoyGrpc: &corev3.GrpcService_EnvoyGrpc{
					ClusterName: OtlpClusterName,
				},
			},
		},
		ServiceName: "atenet-router-envoy",
	})
	return &hcmv3.HttpConnectionManager_Tracing{
		RandomSampling: &typev3.Percent{Value: x.traceRootSamplingPercent},
		Provider: &tracev3.Tracing_Http{
			Name: "envoy.tracers.opentelemetry",
			ConfigType: &tracev3.Tracing_Http_TypedConfig{
				TypedConfig: otelConfig,
			},
		},
	}
}

// dualStackAdditionalAddresses returns the IPv6 half of a dual-stack ingress
// listener, to pair with a primary 0.0.0.0 socket on the same port. Ipv4Compat
// stays false: clearing IPV6_V6ONLY would collide with that primary.
func dualStackAdditionalAddresses(port int) []*listenerv3.AdditionalAddress {
	return []*listenerv3.AdditionalAddress{
		{
			Address: &corev3.Address{
				Address: &corev3.Address_SocketAddress{
					SocketAddress: &corev3.SocketAddress{
						Address:    "::",
						Ipv4Compat: false,
						PortSpecifier: &corev3.SocketAddress_PortValue{
							PortValue: uint32(port),
						},
					},
				},
			},
		},
	}
}

// buildDownstreamTlsTransportSocket returns the downstream TLS transport
// socket shared by every TLS-terminating listener: it serves the SDS-fetched
// certificate at HTTPSCertSecretName (see buildTlsSecret), which UpdateSnapshot
// includes whenever any TLS listener (HTTPS or CONNECT-TLS) is configured.
// alpnProtocols, when non-empty, is offered during the handshake; empty
// advertises nothing, leaving clients on HTTP/1.1.
//
// The socket requires a client certificate that chains to the CA bundle and
// carries one of the allowed SPIFFE IDs (see SetDownstreamClientAuth). As on
// the upstream side, the CA bundle arrives over SDS so it tracks
// ClusterTrustBundle rotation, while the SPIFFE ID matchers stay inline in
// the default context.
func (x *XdsServer) buildDownstreamTlsTransportSocket(alpnProtocols []string) *corev3.TransportSocket {
	sanMatchers := make([]*tlsv3.SubjectAltNameMatcher, 0, len(x.downstreamAllowedSPIFFEIDs))
	for _, id := range x.downstreamAllowedSPIFFEIDs {
		sanMatchers = append(sanMatchers, &tlsv3.SubjectAltNameMatcher{
			SanType: tlsv3.SubjectAltNameMatcher_URI,
			Matcher: &matcherv3.StringMatcher{
				MatchPattern: &matcherv3.StringMatcher_Exact{Exact: id},
			},
		})
	}
	tlsConfig := &tlsv3.DownstreamTlsContext{
		RequireClientCertificate: wrapperspb.Bool(true),
		CommonTlsContext: &tlsv3.CommonTlsContext{
			AlpnProtocols: alpnProtocols,
			TlsCertificateSdsSecretConfigs: []*tlsv3.SdsSecretConfig{
				{
					Name:      HTTPSCertSecretName,
					SdsConfig: adsConfigSource(),
				},
			},
			ValidationContextType: &tlsv3.CommonTlsContext_CombinedValidationContext{
				CombinedValidationContext: &tlsv3.CommonTlsContext_CombinedCertificateValidationContext{
					DefaultValidationContext: &tlsv3.CertificateValidationContext{
						MatchTypedSubjectAltNames: sanMatchers,
					},
					ValidationContextSdsSecretConfig: &tlsv3.SdsSecretConfig{
						Name:      IngressClientTrustSecretName,
						SdsConfig: adsConfigSource(),
					},
				},
			},
		},
	}
	tlsConfigAny := newAny(tlsConfig)
	return &corev3.TransportSocket{
		Name: "envoy.transport_sockets.tls",
		ConfigType: &corev3.TransportSocket_TypedConfig{
			TypedConfig: tlsConfigAny,
		},
	}
}

func (x *XdsServer) buildHttpsListener() *listenerv3.Listener {
	hcm := x.buildHcm("ingress_https", true)

	// gRPC requires a negotiated "h2"; http/1.1 keeps plain HTTPS clients
	// working alongside it. HTTP/1.1-only actors are safe either way: atunnel
	// downgrades every non-gRPC request to HTTP/1.1 on the actor leg (see
	// atunnelingress.protocolMirrorTransport), so offering h2 at the edge cannot
	// change what an actor receives.
	alpn := []string{"h2", "http/1.1"}

	return &listenerv3.Listener{
		Name:          IngressHTTPSListener,
		SocketOptions: notSentLowatSocketOptions(),
		Address: &corev3.Address{
			Address: &corev3.Address_SocketAddress{
				SocketAddress: &corev3.SocketAddress{
					Address: WildcardIP,
					PortSpecifier: &corev3.SocketAddress_PortValue{
						PortValue: uint32(x.httpsPort),
					},
				},
			},
		},
		AdditionalAddresses: dualStackAdditionalAddresses(x.httpsPort),
		FilterChains: []*listenerv3.FilterChain{
			{
				Filters: []*listenerv3.Filter{
					{
						Name: "envoy.filters.network.http_connection_manager",
						ConfigType: &listenerv3.Filter_TypedConfig{
							TypedConfig: hcm,
						},
					},
				},
				TransportSocket: x.buildDownstreamTlsTransportSocket(alpn),
			},
		},
	}
}

// buildConnectTerminateTLSListener terminates CONNECT tunnels from clients.
// It is downstream TLS-wrapped like buildHttpsListener, sharing the same
// SDS-fetched certificate.
func (x *XdsServer) buildConnectTerminateTLSListener() *listenerv3.Listener {
	hcm := x.buildConnectTerminateHCM("connect_terminate_tls")

	return &listenerv3.Listener{
		Name:          "connect_terminate_tls",
		SocketOptions: notSentLowatSocketOptions(),
		Address: &corev3.Address{
			Address: &corev3.Address_SocketAddress{
				SocketAddress: &corev3.SocketAddress{
					Address: WildcardIP,
					PortSpecifier: &corev3.SocketAddress_PortValue{
						PortValue: uint32(x.connectTLSPort),
					},
				},
			},
		},
		AdditionalAddresses: dualStackAdditionalAddresses(x.connectTLSPort),
		FilterChains: []*listenerv3.FilterChain{
			{
				Filters: []*listenerv3.Filter{
					{
						Name: "envoy.filters.network.http_connection_manager",
						ConfigType: &listenerv3.Filter_TypedConfig{
							TypedConfig: hcm,
						},
					},
				},
				// No ALPN: CONNECT-TLS clients speak HTTP/1.1 CONNECT
				// today, and the HTTPS listener's h2 offer deliberately
				// leaves this listener alone.
				TransportSocket: x.buildDownstreamTlsTransportSocket(nil),
			},
		},
	}
}

// adsConfigSource points an SDS secret reference at this control plane's own
// ADS stream, which the Envoy bootstrap already establishes.
func adsConfigSource() *corev3.ConfigSource {
	return &corev3.ConfigSource{
		ConfigSourceSpecifier: &corev3.ConfigSource_Ads{
			Ads: &corev3.AggregatedConfigSource{},
		},
		ResourceApiVersion: corev3.ApiVersion_V3,
	}
}

// buildCertSecret returns the SDS secret named name, serving the credential
// bundle at path.
func buildCertSecret(name, path string) *tlsv3.Secret {
	return &tlsv3.Secret{
		Name: name,
		Type: &tlsv3.Secret_TlsCertificate{
			TlsCertificate: &tlsv3.TlsCertificate{
				// The pod certificate is projected as a single PEM bundle
				// holding both the cert chain and the private key, so both
				// DataSources point at the same file.
				CertificateChain: &corev3.DataSource{
					Specifier: &corev3.DataSource_Filename{
						Filename: path,
					},
				},
				PrivateKey: &corev3.DataSource{
					Specifier: &corev3.DataSource_Filename{
						Filename: path,
					},
				},
				// By specifying WatchedDirectory, we tell envoy to watch changes to the mounted pod certificate file.
				// See documentation in https://pkg.go.dev/github.com/envoyproxy/go-control-plane/envoy/extensions/transport_sockets/tls/v3#:~:text=This%20only%20applies%20when%20a%20%E2%80%9CTlsCertificate%E2%80%9C%20is%20delivered%20by%20SDS
				WatchedDirectory: &corev3.WatchedDirectory{
					Path: filepath.Dir(path),
				},
			},
		},
	}
}

func (x *XdsServer) buildTlsSecret() *tlsv3.Secret {
	return buildCertSecret(HTTPSCertSecretName, x.certPath)
}

// buildUpstreamCertSecret serves the podidentity credential bundle the router
// presents to the actor's atunnel ingress server.
func (x *XdsServer) buildUpstreamCertSecret() *tlsv3.Secret {
	return buildCertSecret(UpstreamCertSecretName, x.upstreamCredentialBundlePath)
}

// buildUpstreamTrustSecret serves the CA bundle the router validates the
// atunnel ingress server against. WatchedDirectory applies to a validation
// context for the same reason it does to a certificate: the podidentity
// ClusterTrustBundle is a projected volume, and without the watch Envoy keeps
// the CA set it read at cluster warm-up and rejects certificates issued by a
// rotated CA with "unknown CA".
func (x *XdsServer) buildUpstreamTrustSecret() *tlsv3.Secret {
	return buildTrustSecret(UpstreamTrustSecretName, x.upstreamTrustBundlePath)
}

// buildIngressClientTrustSecret serves the CA bundle the TLS ingress listeners
// verify client certificates against. It is watched for the same reason as
// buildUpstreamTrustSecret.
func (x *XdsServer) buildIngressClientTrustSecret() *tlsv3.Secret {
	return buildTrustSecret(IngressClientTrustSecretName, x.downstreamClientCAPath)
}

// buildTrustSecret returns the SDS secret named name, serving the CA bundle at
// path as a validation context.
func buildTrustSecret(name, path string) *tlsv3.Secret {
	return &tlsv3.Secret{
		Name: name,
		Type: &tlsv3.Secret_ValidationContext{
			ValidationContext: &tlsv3.CertificateValidationContext{
				TrustedCa: &corev3.DataSource{
					Specifier: &corev3.DataSource_Filename{
						Filename: path,
					},
				},
				WatchedDirectory: &corev3.WatchedDirectory{
					Path: filepath.Dir(path),
				},
			},
		},
	}
}

// accessLogFormat is Envoy's default access log format with the request
// path logged without its query string. Actor traffic can carry credentials
// in the query (API keys, signed URL tokens, OAuth codes), and these lines
// land in the cluster log backend.
const accessLogFormat = `[%START_TIME%] "%REQ(:METHOD)% %PATH(NQ:ORIG_OR_PATH)% %PROTOCOL%" ` +
	`%RESPONSE_CODE% %RESPONSE_FLAGS% %BYTES_RECEIVED% %BYTES_SENT% %DURATION% ` +
	`%RESP(X-ENVOY-UPSTREAM-SERVICE-TIME)% "%REQ(X-FORWARDED-FOR)%" "%REQ(USER-AGENT)%" ` +
	`"%REQ(X-REQUEST-ID)%" "%REQ(:AUTHORITY)%" "%UPSTREAM_HOST%"` + "\n"

// tunnelAccessLogFormat logs each tunnel when it closes, with atunnel's CONNECT
// response.
const tunnelAccessLogFormat = `[%START_TIME%] tunnel actor=%FILTER_STATE(` + tunnelActorFilterStateKey + `:PLAIN)% ` +
	`port=%FILTER_STATE(` + tunnelPortFilterStateKey + `:PLAIN)% "%UPSTREAM_HOST%" %RESPONSE_FLAGS% ` +
	`connect_response=%FILTER_STATE(envoy.tcp_proxy.propagate_response_headers:TYPED)% ` +
	`%BYTES_RECEIVED% %BYTES_SENT% %DURATION%` + "\n"

// stdoutAccessLog returns a stdout access log that writes format.
func stdoutAccessLog(format string) []*accesslogv3.AccessLog {
	return []*accesslogv3.AccessLog{
		{
			Name: "envoy.access_loggers.stdout",
			ConfigType: &accesslogv3.AccessLog_TypedConfig{
				TypedConfig: newAny(&streamaccesslogv3.StdoutAccessLog{
					AccessLogFormat: &streamaccesslogv3.StdoutAccessLog_LogFormat{
						LogFormat: &corev3.SubstitutionFormatString{
							Format: &corev3.SubstitutionFormatString_TextFormatSource{
								TextFormatSource: &corev3.DataSource{
									Specifier: &corev3.DataSource_InlineString{InlineString: format},
								},
							},
						},
					},
				}),
			},
		},
	}
}

func newAny(msg proto.Message) *anypb.Any {
	aMsg, _ := anypb.New(msg)
	return aMsg
}
