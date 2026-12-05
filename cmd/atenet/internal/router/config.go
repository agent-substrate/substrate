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
	"fmt"
	"slices"
	"time"

	"github.com/spiffe/go-spiffe/v2/spiffeid"

	"go.ate.dev/substrate/cmd/atenet/internal/router/ingress"
	"go.ate.dev/substrate/internal/preview"
	"go.ate.dev/substrate/internal/serverboot/pprofserver"
)

type atenetRouter string

const (
	atenetRouterEnvoy        atenetRouter = "envoy"
	atenetRouterAgentgateway atenetRouter = "agentgateway"
)

// Mode selects which ext_proc directions an atenet instance serves. One binary
// implements both, as two handlers behind the same ext_proc mux, but a
// deployment usually fronts one dataplane proxy and only needs the matching
// direction: ingress and egress scale independently, so they run as separate
// Deployments (atenet-router and atenet-egress).
//
// The mode is a floor on what an instance will answer, not just a hint. The mux
// refuses a direction it has no handler for rather than falling back to the
// other one, and an egress-only instance also skips the ingress control plane
// (the xDS server), which is what lets it run without any Kubernetes access
// at all.
type Mode string

const (
	// ModeIngress serves actor-addressed traffic arriving at the ingress
	// gateway, and runs the ingress control plane — the xDS server — that
	// configures its dataplane. Only the Envoy dataplane takes configuration
	// from it; agentgateway is statically configured.
	ModeIngress Mode = "ingress"
	// ModeEgress serves actor CONNECTs leaving through the egress gateway.
	// Nothing else runs: the egress gateway is statically configured, so there
	// is no xDS server and no Kubernetes client.
	ModeEgress Mode = "egress"
)

// ServesIngress reports whether this mode answers ingress requests. It also
// gates the ingress control plane: the xDS server that configures the ingress
// dataplane (Envoy only).
func (m Mode) ServesIngress() bool { return m == ModeIngress }

// ServesEgress reports whether this mode answers egress CONNECTs.
func (m Mode) ServesEgress() bool { return m == ModeEgress }

// ingressAuthConfig holds the client authentication settings for the ingress
// dataplane's listeners. Every client must present a certificate that chains
// to ClientCAFile and carries one of AllowedSPIFFEIDs as a URI SAN. Envoy
// enforces both during the TLS handshake.
type ingressAuthConfig struct {
	// ClientCAFile is the PEM bundle of CAs allowed to sign client
	// certificates. Envoy reads it, so it must be mounted in the Envoy
	// container at the same path.
	ClientCAFile string
	// AllowedSPIFFEIDs is the exact set of SPIFFE IDs allowed to connect to
	// actors. When it is empty, the dataplane serves no traffic.
	//
	// Entries are complete SPIFFE IDs, like
	// `spiffe://mytrustdomain.com/foo/bar/baz`.
	AllowedSPIFFEIDs []string
}

// authConfig holds the router's mTLS settings for dialing ateapi.
type authConfig struct {
	AteapiCAFile         string
	AteapiClientCertPath string
	AteapiServerName     string
}

// credentialProviderConfig holds the egress gateway's connections to the
// credential providers the MITM-leg injection resolves secrets through. Names,
// Addresses and ServerNames pair up by position; the rest configures the mTLS
// the gateway dials every provider with. See cmd/atenet/internal/router/egress.
type credentialProviderConfig struct {
	// Names are the providers this gateway serves, as ate-secret://
	// prefixes; a policy credential URI naming any other provider is refused.
	// A lone empty name disables the check (dev only).
	Names []string
	// Addresses are the providers' gRPC dial targets. None disables injection.
	Addresses []string
	// CAFile is the CA the provider's serving certificate must chain to.
	// Required unless Insecure is set.
	CAFile string
	// ClientCert is the credential bundle presented to the provider as the
	// client certificate. Required unless Insecure is set.
	ClientCert string
	// ServerNames are the SAN/SNI expected on each provider's serving
	// certificate. Empty leaves them all unset.
	ServerNames []string
	// Insecure dials the provider without TLS; explicit development-only opt-in.
	Insecure bool
}

// validate checks that the repeated provider flags pair up.
func (p credentialProviderConfig) validate() error {
	if len(p.Names) != len(p.Addresses) {
		return fmt.Errorf("got %d --credential-provider-name for %d --credential-provider-address, want one per address", len(p.Names), len(p.Addresses))
	}
	if len(p.ServerNames) != 0 && len(p.ServerNames) != len(p.Addresses) {
		return fmt.Errorf("got %d --credential-provider-server-name for %d --credential-provider-address, want one per address or none", len(p.ServerNames), len(p.Addresses))
	}
	for i, name := range p.Names {
		if p.Addresses[i] == "" {
			return fmt.Errorf("--credential-provider-address must not be empty")
		}
		if name == "" && len(p.Names) > 1 {
			return fmt.Errorf("an empty --credential-provider-name serves every credential URI, so it must be the only provider")
		}
		if slices.Contains(p.Names[:i], name) {
			return fmt.Errorf("--credential-provider-name %q repeats", name)
		}
	}
	return nil
}

// routerConfig holds deployment setup and endpoint options for the router node instance.
type routerConfig struct {
	// Mode is the one traffic direction this instance serves. Required.
	Mode         Mode
	AtenetRouter string
	Namespace    string
	// RouterServiceName is the Service name of this atenet-router in the
	// operations namespace, used by /statusz to look up its own ClusterIP.
	// Defaults to installdefaults.RouterServiceName.
	RouterServiceName string
	Kubeconfig        string
	AteapiAddr        string
	XdsPort           int
	ExtprocPort       int
	ExtprocAddr       string
	StatusPort        int
	StatusAddr        string
	HealthInterval    time.Duration
	HttpsPort         int
	// ConnectTLSPort is the listener port for CONNECT-tunneled traffic.
	// Non-positive disables the listener.
	ConnectTLSPort int
	EnvoyCertPath  string

	// UpstreamCredentialBundlePath is the router's podidentity credential bundle
	// (cert+key) presented as the client cert when dialing the actor's atunnel
	// ingress server over mTLS. UpstreamTrustBundlePath is the CA bundle used to
	// validate that server. Empty UpstreamCredentialBundlePath disables upstream mTLS.
	UpstreamCredentialBundlePath string
	UpstreamTrustBundlePath      string
	// UpstreamConnect tunnels actor traffic to atunnel's CONNECT listener.
	UpstreamConnect bool

	// ActorIdentityCAFile is the PEM trust bundle for the actor-identity CA,
	// used by the egress gateway's ext_proc sidecar to verify the actor client
	// certificates atunnel presents on egress CONNECTs. Only that deployment
	// sets it; empty leaves egress authentication unconfigured, which makes
	// every egress CONNECT fail closed and is correct for an ingress-only
	// router (it never sees the egress listener).
	ActorIdentityCAFile string
	// EgressPolicyCacheTTL is how long the egress handler reuses a fetched
	// EgressPolicy, and so how long a policy change takes to bite. 0 disables
	// the cache.
	EgressPolicyCacheTTL time.Duration
	// ClientCertSDSPath is the unix socket the egress gateway serves upstream
	// client certificates on, for its Envoy's on-demand SDS. Empty turns
	// client certificates off: every request whose rule selects one is denied.
	ClientCertSDSPath string

	// Gates are the router's preview gates.
	Gates *preview.Gates

	// IngressCache configures the ingress-cache filter. It only applies with
	// the IngressCache preview gate.
	IngressCache IngressCacheConfig

	// CredentialProvider configures egress credential injection on the MITM leg.
	// Only the egress gateway sets it, and only when injection is enabled: a
	// CredentialProvider with no Addresses leaves the injector disabled, so a
	// request that needs an injection is denied. See egress.Handler.
	CredentialProvider credentialProviderConfig
	// TokenExchangeCAFile holds PEM certificates the egress gateway trusts for
	// token exchange endpoints, in addition to the system roots.
	TokenExchangeCAFile string

	LogLevel    string
	MetricsAddr string
	HealthAddr  string
	Pprof       *pprofserver.Config
	// OtlpCollectorAddress is the OTLP gRPC collector that Envoy reports
	// tracing spans to, as host:port or an http:// URL. It defaults to
	// OTEL_EXPORTER_OTLP_ENDPOINT — Envoy gets its whole configuration over
	// xDS and never reads the router's environment, so the router has to relay
	// the address on its behalf. Empty disables Envoy-side tracing; the
	// router's own exporter still reads the env var directly. An address Envoy
	// cannot use disables Envoy-side tracing rather than failing startup — see
	// setOtlpCollector.
	OtlpCollectorAddress string

	Auth authConfig

	// IngressAuth configures client authentication on the ingress listeners.
	IngressAuth ingressAuthConfig

	// RouteTimeout is Envoy's end-to-end timeout on the workload route: the
	// ceiling on one request from the ingress listener to the actor's response.
	// It bounds the actor's own handling time, not the resume that precedes it
	// — parking and the ext_proc timeout cover that. A non-positive value
	// leaves Envoy on defaultRouteTimeout. It does not size shutdown; see
	// drainRouteBudget.
	RouteTimeout time.Duration

	// ParkedRequest configures request parking: hold and retry requests whose
	// actor cannot be served immediately due to transient worker-pool
	// saturation, instead of failing fast. A non-positive Max disables parking.
	// Ingress-only: egress never resumes an actor.
	ParkedRequest ingress.ParkedRequestConfig

	// ExtProcMaxRequests is the circuit-breaker max_requests Envoy applies to
	// the ext_proc cluster. Every parked request holds one slot for its entire
	// wait, so this must be >= ParkedRequest.Max (validated at startup); the
	// excess is fast-path headroom for requests to already-running actors.
	// 0 derives it from the parking lot — see extProcMaxRequests.
	ExtProcMaxRequests int

	// DrainDelay is how long the router serves after SIGTERM before draining,
	// allowing readiness flip propagation to Service endpoints. DrainTimeout
	// bounds the ext_proc drain (0 derives it automatically — see drainTimeout).
	DrainDelay   time.Duration
	DrainTimeout time.Duration

	// EnvoyAdminAddr is the Envoy admin interface the drain sequence drives
	// (healthcheck/fail, drain_listeners, stats polling). Same-pod loopback.
	EnvoyAdminAddr string

	// DrainCompleteFile is the marker file written once shutdown completes,
	// releasing the dataplane container's preStop hook on the shared emptyDir.
	// Removed at startup to defuse stale markers. Empty disables the handshake.
	DrainCompleteFile string
}

func (c routerConfig) atenetRouter() atenetRouter {
	if c.AtenetRouter == "" {
		return atenetRouterEnvoy
	}
	return atenetRouter(c.AtenetRouter)
}

// extProcMaxRequestsFloor is the minimum derived circuit breaker — Envoy's own
// default max_requests — so a small (or disabled) parking lot still leaves
// ordinary fast-path capacity.
const extProcMaxRequestsFloor = 1024

// extProcMaxRequests resolves the effective ext_proc circuit breaker: an
// explicit positive flag wins; 0 derives twice the parking lot, giving
// fast-path headroom equal to the lot itself, floored at
// extProcMaxRequestsFloor.
func (c routerConfig) extProcMaxRequests() int {
	if c.ExtProcMaxRequests > 0 {
		return c.ExtProcMaxRequests
	}
	derived := 2 * c.ParkedRequest.Max
	if derived < extProcMaxRequestsFloor {
		derived = extProcMaxRequestsFloor
	}
	return derived
}

// drainTimeoutMargin is the slack added on top of the bounded in-flight work
// when deriving the drain timeout, mirroring the +5s Envoy ext_proc
// MessageTimeout margin so the router always sheds before a hard cut.
const drainTimeoutMargin = 5 * time.Second

// drainTimeout resolves the effective ext_proc drain deadline: an explicit
// flag wins; 0 derives park budget + drainRouteBudget + margin. The derivation
// deliberately ignores the route timeout, configured or default, so a route
// ceiling sized for the longest turn a workload might take cannot stretch
// shutdown past the pod's grace period (see drainRouteBudget); operators pair a
// long route timeout with an explicit --drain-timeout instead.
func (c routerConfig) drainTimeout(parkCfg ingress.ParkedRequestConfig) time.Duration {
	if c.DrainTimeout > 0 {
		return c.DrainTimeout
	}
	return parkCfg.Budget + drainRouteBudget + drainTimeoutMargin
}

// validate rejects flag combinations that would make the router misbehave
// rather than merely differ.
func (c routerConfig) validate() error {
	switch c.atenetRouter() {
	case atenetRouterEnvoy, atenetRouterAgentgateway:
	default:
		return fmt.Errorf("--atenet-dataplane must be %q or %q, got %q", atenetRouterEnvoy, atenetRouterAgentgateway, c.AtenetRouter)
	}
	switch c.Mode {
	case ModeIngress, ModeEgress:
	default:
		return fmt.Errorf("--mode must be %q or %q, got %q", ModeIngress, ModeEgress, c.Mode)
	}
	if err := c.ParkedRequest.Validate(); err != nil {
		return err
	}
	if err := c.validateIngressAuth(); err != nil {
		return err
	}
	if err := c.CredentialProvider.validate(); err != nil {
		return err
	}
	if err := c.Pprof.Validate(); err != nil {
		return err
	}

	if c.ExtProcMaxRequests < 0 {
		return fmt.Errorf("--extproc-max-requests must not be negative, got %d (0 derives it from --parked-request-max)", c.ExtProcMaxRequests)
	}
	if c.ExtProcMaxRequests > 0 && c.ParkedRequest.Max > 0 && c.ExtProcMaxRequests < c.ParkedRequest.Max {
		return fmt.Errorf("--extproc-max-requests (%d) must be >= --parked-request-max (%d): a circuit breaker below the parking lot silently truncates it with Envoy-generated 503s",
			c.ExtProcMaxRequests, c.ParkedRequest.Max)
	}
	// Only the Envoy ingress router uses this flag; agentgateway always uses CONNECT.
	if c.UpstreamConnect && c.UpstreamCredentialBundlePath == "" && c.Mode.ServesIngress() && c.atenetRouter() == atenetRouterEnvoy {
		return fmt.Errorf("--upstream-connect (on by default) requires --upstream-credential-bundle: atunnel's CONNECT listener accepts only mTLS. Set --upstream-connect=false to dial atunnel without it")
	}
	if c.EgressPolicyCacheTTL < 0 {
		return fmt.Errorf("--egress-policy-cache-ttl must not be negative, got %s (0 disables the cache)", c.EgressPolicyCacheTTL)
	}
	if c.ClientCertSDSPath != "" && (!c.Mode.ServesEgress() || c.atenetRouter() != atenetRouterEnvoy) {
		return fmt.Errorf("--client-cert-sds-uds-path only applies to the egress gateway with the Envoy dataplane")
	}
	if c.DrainDelay < 0 {
		return fmt.Errorf("--drain-delay must not be negative, got %s", c.DrainDelay)
	}
	if c.DrainTimeout < 0 {
		return fmt.Errorf("--drain-timeout must not be negative, got %s (0 derives it from --parked-request-budget)", c.DrainTimeout)
	}
	if c.DrainTimeout > 0 && c.ParkedRequest.Enabled() && c.DrainTimeout < c.ParkedRequest.Normalized().Budget {
		return fmt.Errorf("--drain-timeout (%s) must be >= --parked-request-budget (%s): a drain shorter than the parking budget resets parked requests on shutdown instead of letting them finish",
			c.DrainTimeout, c.ParkedRequest.Normalized().Budget)
	}
	return nil
}

// validateIngressAuth rejects an Envoy ingress configuration with no TLS
// listener, or one whose clients cannot be authenticated. Agentgateway's
// listeners come from its static configuration, so the router has none to
// check.
func (c routerConfig) validateIngressAuth() error {
	if !c.Mode.ServesIngress() || c.atenetRouter() != atenetRouterEnvoy {
		return nil
	}
	if c.EnvoyCertPath == "" {
		return fmt.Errorf("--envoy-cert-path is required: without a serving certificate there is no TLS listener")
	}
	if c.HttpsPort <= 0 && c.ConnectTLSPort <= 0 {
		return fmt.Errorf("--port-https or --port-connect-tls is required: there is no TLS listener")
	}
	if c.IngressAuth.ClientCAFile == "" {
		return fmt.Errorf("--ingress-client-ca-file is required")
	}
	for _, id := range c.IngressAuth.AllowedSPIFFEIDs {
		if _, err := spiffeid.FromString(id); err != nil {
			return fmt.Errorf("--ingress-allowed-spiffe-ids: %q is not a valid SPIFFE ID: %w", id, err)
		}
	}
	return nil
}
