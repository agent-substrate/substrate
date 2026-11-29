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

package ateclient

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"strings"
	"sync"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/clustertrustbundle"
	"go.ate.dev/substrate/internal/installdefaults"
	"go.ate.dev/substrate/internal/portforward"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.40.0"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	authv1 "k8s.io/api/authentication/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	metricsv1beta1 "k8s.io/metrics/pkg/client/clientset/versioned"
)

// NamespaceEnv overrides the namespace the client looks for substrate in. The
// client runs outside the cluster, so it has no downward API to read and no pod
// namespace to fall back on.
const NamespaceEnv = "ATE_NAMESPACE"

// APIServiceEnv and ClientServiceAccountEnv override the ateapi Service and the
// ServiceAccount the client mints its token from. A deployment that prefixes
// resource names changes both, and the client has no way to discover that from
// outside the cluster.
const (
	APIServiceEnv           = "ATE_API_SERVICE_NAME"
	ClientServiceAccountEnv = "ATE_CLIENT_SERVICE_ACCOUNT"
)

// apiServiceName is the Service that fronts ateapi.
func apiServiceName() string {
	if n := os.Getenv(APIServiceEnv); n != "" {
		return n
	}
	return installdefaults.APIServiceName
}

// clientServiceAccount is the ServiceAccount the bearer token is minted from.
func clientServiceAccount() string {
	if n := os.Getenv(ClientServiceAccountEnv); n != "" {
		return n
	}
	return installdefaults.ClientServiceAccount
}

// FallbackPrincipal is the principal a client authenticates as when it is
// given no token file: the ServiceAccount it mints a token from. Every caller
// relying on the fallback is this same principal.
func FallbackPrincipal() string {
	return fmt.Sprintf("system:serviceaccount:%s:%s", systemNamespace(), clientServiceAccount())
}

// systemNamespace is the namespace the client expects ateapi to be running in.
func systemNamespace() string {
	if ns := os.Getenv(NamespaceEnv); ns != "" {
		return ns
	}
	return installdefaults.SystemNamespace
}

// apiServerName is the in-cluster DNS name of the ateapi Service. It is both the
// name checked on ateapi's serving cert and the audience of the bearer token
// minted for it, so it has to track the namespace ateapi actually runs in.
func apiServerName() string {
	return fmt.Sprintf("%s.%s.svc", apiServiceName(), systemNamespace())
}

const (
	// serviceDNSSignerName and liveBundleSelector mirror the
	// clusterTrustBundle projected-volume sources that in-cluster clients
	// mount to verify ateapi's serving cert.
	serviceDNSSignerName = "servicedns.podcert.ate.dev/identity"
	liveBundleSelector   = "podcert.ate.dev/canarying=live"
)

// Client wraps the gRPC ControlClient and ensures the port-forward connection is closed when done.
type Client struct {
	ateapi.ControlClient
	conn           *grpc.ClientConn
	cancel         func()
	tracerProvider *sdktrace.TracerProvider
}

// Close closes the underlying gRPC connection and stops the port-forwarder.

// roundRobinServiceConfig spreads RPCs over every address the resolver returns.
// ateapi is a headless Service, so that is one address per replica, and gRPC's
// default of pick_first would send an entire client's traffic to whichever one
// it connected to first. internal/ateapiauth dials with the same policy.
const roundRobinServiceConfig = `{"loadBalancingConfig": [{"round_robin":{}}]}`

func (c *Client) Close() {
	if c.tracerProvider != nil {
		// Best practice to ensure clean provider shutdown, even though we skip exporters for clients.
		_ = c.tracerProvider.Shutdown(context.Background())
	}
	if c.conn != nil {
		c.conn.Close()
	}
	if c.cancel != nil {
		c.cancel()
	}
}

// WorkerService returns a WorkerService client on the same connection. Only
// atelet is permitted to call WorkerService; this exists so tests can check
// that other callers are rejected.
func (c *Client) WorkerService() ateapi.WorkerServiceClient {
	return ateapi.NewWorkerServiceClient(c.conn)
}

// NewClient creates a new Ate API client. If endpoint is empty, it automatically
// port-forwards to the ate-api-server pod in substrate's system namespace.
// extraOpts are appended to the options used to dial the server.
func NewClient(ctx context.Context, kubeconfigPath, k8sContext, endpoint, tokenFile string, traceEnabled bool, extraOpts ...grpc.DialOption) (*Client, error) {
	tp, err := initTracing(ctx, traceEnabled)
	if err != nil {
		return nil, fmt.Errorf("failed to initialize tracing: %w", err)
	}

	var cli *Client
	if endpoint != "" {
		cli, err = dialDirect(ctx, kubeconfigPath, k8sContext, endpoint, tokenFile, traceEnabled, extraOpts...)
	} else {
		cli, err = dialPortForward(ctx, kubeconfigPath, k8sContext, tokenFile, traceEnabled, extraOpts...)
	}

	if err != nil {
		if tp != nil {
			_ = tp.Shutdown(ctx)
		}
		return nil, err
	}

	cli.tracerProvider = tp
	return cli, nil
}

func dialDirect(ctx context.Context, kubeconfigPath, k8sContext, endpoint, tokenFile string, traceEnabled bool, extraOpts ...grpc.DialOption) (*Client, error) {
	config, err := LoadKubeConfig(kubeconfigPath, k8sContext)
	if err != nil {
		return nil, fmt.Errorf("failed to load kubeconfig: %w", err)
	}

	// Older clusters use the deprecated beta ClusterTrustBundle API.
	// Suppress its warnings when falling back from v1.
	config.WarningHandlerWithContext = &rest.NoWarnings{}

	clientset, err := kubernetes.NewForConfig(config)
	if err != nil {
		return nil, fmt.Errorf("failed to create k8s client: %w", err)
	}

	tokenOpt, err := explicitTokenDialOption(tokenFile)
	if err != nil {
		return nil, err
	}

	// Verify the server before attaching the bearer token below: the token
	// must never be sent over an unauthenticated channel.
	tlsCfg, err := serverTLSConfig(ctx, clientset, apiServerName())
	if err != nil {
		return nil, err
	}

	if tokenOpt == nil {
		tokenOpt, err = serviceAccountTokenDialOption(ctx, clientset)
		if err != nil {
			return nil, err
		}
	}

	var opts []grpc.DialOption
	opts = append(opts, grpc.WithTransportCredentials(credentials.NewTLS(tlsCfg)))
	opts = append(opts, grpc.WithStatsHandler(otelgrpc.NewClientHandler()))
	opts = append(opts, grpc.WithDefaultServiceConfig(roundRobinServiceConfig))
	opts = append(opts, tokenOpt)

	if traceEnabled {
		opts = append(opts, grpc.WithChainUnaryInterceptor(newTraceInterceptor()))
	}
	opts = append(opts, extraOpts...)

	conn, err := grpc.NewClient(endpoint, opts...)
	if err != nil {
		return nil, fmt.Errorf("failed to dial manual endpoint: %w", err)
	}
	return &Client{
		ControlClient: ateapi.NewControlClient(conn),
		conn:          conn,
		cancel:        func() {},
	}, nil
}

// LoadKubeConfig loads a Kubernetes client configuration from the specified kubeconfig path and context.
func LoadKubeConfig(kubeconfigPath, k8sContext string) (*rest.Config, error) {
	loadingRules := clientcmd.NewDefaultClientConfigLoadingRules()
	loadingRules.ExplicitPath = kubeconfigPath
	configOverrides := &clientcmd.ConfigOverrides{CurrentContext: k8sContext}
	cfg, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(loadingRules, configOverrides).ClientConfig()
	if clientcmd.IsEmptyConfig(err) {
		return nil, clientcmd.NewEmptyConfigError(`no Kubernetes cluster context configured; check "kubectl config get-contexts" and "kubectl config use-context", or pass --kubeconfig / --context`)
	}
	return cfg, err
}

func dialPortForward(ctx context.Context, kubeconfigPath, k8sContext, tokenFile string, traceEnabled bool, extraOpts ...grpc.DialOption) (*Client, error) {
	config, err := LoadKubeConfig(kubeconfigPath, k8sContext)
	if err != nil {
		return nil, fmt.Errorf("failed to load kubeconfig: %w", err)
	}

	// Older clusters use the deprecated beta ClusterTrustBundle API.
	// Suppress its warnings when falling back from v1.
	config.WarningHandlerWithContext = &rest.NoWarnings{}

	clientset, err := kubernetes.NewForConfig(config)
	if err != nil {
		return nil, fmt.Errorf("failed to create k8s client: %w", err)
	}

	tokenOpt, err := explicitTokenDialOption(tokenFile)
	if err != nil {
		return nil, err
	}

	// TODO: Should we special-case a LoadBalancer "api" Service and dial its
	// address directly instead of port-forwarding?
	localPort, stopForward, err := portforward.ServicePortForward(ctx, config, clientset, systemNamespace(), apiServiceName(), 443)
	if err != nil {
		return nil, err
	}
	localEndpoint := fmt.Sprintf("127.0.0.1:%d", localPort)

	tlsCfg, err := serverTLSConfig(ctx, clientset, apiServerName())
	if err != nil {
		stopForward()
		return nil, err
	}

	if tokenOpt == nil {
		tokenOpt, err = serviceAccountTokenDialOption(ctx, clientset)
		if err != nil {
			stopForward()
			return nil, err
		}
	}

	var opts []grpc.DialOption
	opts = append(opts, grpc.WithTransportCredentials(credentials.NewTLS(tlsCfg)))
	opts = append(opts, grpc.WithStatsHandler(otelgrpc.NewClientHandler()))
	opts = append(opts, tokenOpt)

	if traceEnabled {
		opts = append(opts, grpc.WithChainUnaryInterceptor(newTraceInterceptor()))
	}
	opts = append(opts, extraOpts...)

	conn, err := grpc.NewClient(localEndpoint, opts...)
	if err != nil {
		stopForward()
		return nil, fmt.Errorf("failed to dial gRPC over tunnel: %w", err)
	}

	return &Client{
		ControlClient: ateapi.NewControlClient(conn),
		conn:          conn,
		cancel:        stopForward,
	}, nil
}

// serverTLSConfig verifies a Service's servicedns serving certificate for
// serverName.
func serverTLSConfig(ctx context.Context, clientset kubernetes.Interface, serverName string) (*tls.Config, error) {
	bundles, err := clustertrustbundle.NewClient(clientset, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to discover ClusterTrustBundle API: %w", err)
	}
	ctbs, err := bundles.List(ctx, metav1.ListOptions{
		LabelSelector: liveBundleSelector,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to list ClusterTrustBundles: %w", err)
	}

	pool := x509.NewCertPool()
	found := false
	for _, ctb := range ctbs.Items {
		if ctb.Spec.SignerName != serviceDNSSignerName {
			continue
		}
		if !pool.AppendCertsFromPEM([]byte(ctb.Spec.TrustBundle)) {
			return nil, fmt.Errorf("ClusterTrustBundle %q contains no valid certificates", ctb.ObjectMeta.Name)
		}
		found = true
	}
	if !found {
		return nil, fmt.Errorf("no live ClusterTrustBundle found for signer %q", serviceDNSSignerName)
	}

	return &tls.Config{
		MinVersion: tls.VersionTLS13,
		RootCAs:    pool,
		ServerName: serverName,
	}, nil
}

// explicitTokenDialOption returns per-RPC credentials for an explicit
// --token-file flag ("-" for stdin, or a file path), or (nil, nil) when
// tokenFile is empty.
func explicitTokenDialOption(tokenFile string) (grpc.DialOption, error) {
	if tokenFile == "" {
		return nil, nil
	}
	if tokenFile == "-" {
		creds, err := readBearerToken(os.Stdin)
		if err != nil {
			return nil, fmt.Errorf("read bearer token from stdin: %w", err)
		}
		return grpc.WithPerRPCCredentials(creds), nil
	}
	creds, err := fileBearerTokenCredentials(tokenFile)
	if err != nil {
		return nil, err
	}
	return grpc.WithPerRPCCredentials(creds), nil
}

// serviceAccountTokenDialOption mints an ate-client ServiceAccount token when
// no token file is configured.
//
// The minted token authenticates as FallbackPrincipal, not as whoever runs
// the client: anyone Kubernetes RBAC lets create a token for that
// ServiceAccount gets the same identity, and whatever it is granted.
func serviceAccountTokenDialOption(ctx context.Context, clientset *kubernetes.Clientset) (grpc.DialOption, error) {
	expirationSeconds := int64(3600)
	tokenRequest := &authv1.TokenRequest{
		Spec: authv1.TokenRequestSpec{
			Audiences:         []string{apiServerName()},
			ExpirationSeconds: &expirationSeconds,
		},
	}
	token, err := clientset.CoreV1().ServiceAccounts(systemNamespace()).CreateToken(ctx, clientServiceAccount(), tokenRequest, metav1.CreateOptions{})
	if err != nil {
		return nil, fmt.Errorf("failed to request ateapi bearer token: %w", err)
	}
	if token.Status.Token == "" {
		return nil, fmt.Errorf("failed to request ateapi bearer token: token response was empty")
	}
	return grpc.WithPerRPCCredentials(bearerTokenCreds(token.Status.Token)), nil
}

// maxBearerTokenBytes bounds token reads above any practical JWT or HTTP/2
// authorization header so accidental files such as /dev/zero or large binaries
// fail quickly without exhausting memory.
const maxBearerTokenBytes = 64 << 10

// fileBearerTokenCredentials opens and validates tokenPath upfront so missing
// or malformed token files fail before dialing. Regular files (including
// symlinks to projected tokens) are re-read per RPC for rotation; non-regular
// files and fd paths (/dev/stdin, /dev/fd/*, /proc/self/fd/*) are read once.
func fileBearerTokenCredentials(tokenPath string) (credentials.PerRPCCredentials, error) {
	f, err := os.Open(tokenPath)
	if err != nil {
		return nil, fmt.Errorf("read bearer token file %q: %w", tokenPath, err)
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		return nil, fmt.Errorf("read bearer token file %q: %w", tokenPath, err)
	}
	creds, err := readBearerToken(f)
	if err != nil {
		return nil, fmt.Errorf("bearer token file %q: %w", tokenPath, err)
	}
	if !info.Mode().IsRegular() || isFDPath(tokenPath) {
		return creds, nil
	}
	return fileBearerTokenCreds(tokenPath), nil
}

// isFDPath reports whether p refers to a process file-descriptor path. Opening
// these paths on macOS shares the underlying file offset, so they must be read
// once even when the descriptor points to a regular file.
func isFDPath(p string) bool {
	cleaned := path.Clean(p)
	return cleaned == "/dev/stdin" ||
		strings.HasPrefix(cleaned, "/dev/fd/") ||
		strings.HasPrefix(cleaned, "/proc/self/fd/") ||
		strings.HasPrefix(cleaned, "/proc/thread-self/fd/")
}

// parseBearerToken trims surrounding whitespace and rejects empty tokens or
// bytes outside printable ASCII (0x21..0x7E).
func parseBearerToken(raw []byte) (string, error) {
	token := strings.TrimSpace(string(raw))
	if token == "" {
		return "", errors.New("token is empty")
	}
	for i := range len(token) {
		if token[i] < 0x21 || token[i] > 0x7E {
			return "", errors.New("must be a single printable ASCII token without whitespace")
		}
	}
	return token, nil
}

func readBearerToken(r io.Reader) (bearerTokenCreds, error) {
	b, err := io.ReadAll(io.LimitReader(r, maxBearerTokenBytes+1))
	if err != nil {
		return "", err
	}
	if len(b) > maxBearerTokenBytes {
		return "", fmt.Errorf("token exceeds %d bytes", maxBearerTokenBytes)
	}
	token, err := parseBearerToken(b)
	if err != nil {
		return "", err
	}
	return bearerTokenCreds(token), nil
}

type bearerTokenCreds string

func (c bearerTokenCreds) GetRequestMetadata(_ context.Context, _ ...string) (map[string]string, error) {
	if c == "" {
		return nil, fmt.Errorf("bearer token is empty")
	}
	return map[string]string{"authorization": "Bearer " + string(c)}, nil
}

func (c bearerTokenCreds) RequireTransportSecurity() bool { return true }

type fileBearerTokenCreds string

func (c fileBearerTokenCreds) GetRequestMetadata(_ context.Context, _ ...string) (map[string]string, error) {
	f, err := os.Open(string(c))
	if err != nil {
		return nil, fmt.Errorf("read bearer token file %q: %w", c, err)
	}
	defer f.Close()
	creds, err := readBearerToken(f)
	if err != nil {
		return nil, fmt.Errorf("bearer token file %q: %w", c, err)
	}
	return creds.GetRequestMetadata(context.Background())
}

func (c fileBearerTokenCreds) RequireTransportSecurity() bool { return true }

// initTracing returns (nil, nil) when tracing is disabled: the OTel globals
// stay noop so no traceparent is injected, the server roots the trace, and the
// server side sampling ratio applies. A NeverSample provider here would
// instead pin every ParentBased sampler downstream to not sampled.
func initTracing(ctx context.Context, enabled bool) (*sdktrace.TracerProvider, error) {
	if !enabled {
		return nil, nil
	}

	res, err := resource.New(ctx,
		resource.WithSchemaURL(semconv.SchemaURL),
		resource.WithAttributes(
			semconv.UserAgentOriginal("kubectl-ate"),
		),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to create resource: %w", err)
	}

	tp := sdktrace.NewTracerProvider(
		sdktrace.WithResource(res),
		sdktrace.WithSampler(sdktrace.AlwaysSample()),
	)
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.TraceContext{})

	return tp, nil
}

func newTraceInterceptor() grpc.UnaryClientInterceptor {
	var once sync.Once
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		tracer := otel.Tracer("kubectl-ate")
		ctx, span := tracer.Start(ctx, method)
		defer span.End()

		once.Do(func() {
			fmt.Fprintf(os.Stderr, "Tracing enabled. Trace ID: %s\n", span.SpanContext().TraceID().String())
		})

		return invoker(ctx, method, req, reply, cc, opts...)
	}
}

// NewMetricsClientset creates a new Kubernetes Metrics Clientset using the provided kubeconfig path and context.
func NewMetricsClientset(kubeconfigPath, k8sContext string) (*metricsv1beta1.Clientset, error) {
	config, err := LoadKubeConfig(kubeconfigPath, k8sContext)
	if err != nil {
		return nil, err
	}
	return metricsv1beta1.NewForConfig(config)
}
