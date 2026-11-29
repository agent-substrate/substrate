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
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os/signal"
	"strconv"
	"syscall"

	secretservice "github.com/envoyproxy/go-control-plane/envoy/service/secret/v3"
	"github.com/spf13/cobra"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/client/config"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/api/credprovider/v1"
	"go.ate.dev/substrate/cmd/atenet/internal/router/egress"
	"go.ate.dev/substrate/cmd/atenet/internal/router/egress/actorjwt"
	"go.ate.dev/substrate/cmd/atenet/internal/router/egress/tokenexchange"
	"go.ate.dev/substrate/cmd/atenet/internal/router/extproc"
	"go.ate.dev/substrate/cmd/atenet/internal/router/ingress"
	"go.ate.dev/substrate/cmd/atenet/internal/sdsmint"
	"go.ate.dev/substrate/internal/ateapiauth"
	"go.ate.dev/substrate/internal/credbundle"
	"go.ate.dev/substrate/internal/k8sresolver"
	"go.ate.dev/substrate/internal/preview"
	"go.ate.dev/substrate/internal/serverboot"
	"go.ate.dev/substrate/internal/serverboot/pprofserver"
	"go.ate.dev/substrate/internal/version"
)

// dataPlaneTraceRatio is the default root sampling fraction for parentless
// data plane requests; OTEL_TRACES_SAMPLER / OTEL_TRACES_SAMPLER_ARG override it.
const dataPlaneTraceRatio = 0.01

// RouterServer instantiates and coordinates runtime threads executing system modules.
type RouterServer struct {
	cfg routerConfig

	Cmd       *cobra.Command
	clientset kubernetes.Interface
	apiClient ateapi.ControlClient
	// extprocSrv is the ext_proc mux. Which handler it carries, ingress or
	// egress, follows cfg.Mode.
	extprocSrv *extproc.Server
	// ingressHandler is the ingress handler registered on extprocSrv, kept for
	// the status page's parking snapshot. Nil in egress-only mode.
	ingressHandler *ingress.Handler
	health         *routerHealth
}

func NewRouterServer(cfg routerConfig) (*RouterServer, error) {
	if cfg.Gates == nil {
		return nil, errors.New("routerConfig.Gates must be set")
	}
	var clientset kubernetes.Interface

	// Only ingress needs Kubernetes: the EndpointSlice resolver for the ateapi
	// connection, the health checker, and the status page read from it. An
	// egress-only instance is pure ext_proc and deliberately runs without any
	// cluster access at all, so do not even build the client — in-cluster
	// config would only fail for want of RBAC.
	if cfg.Mode.ServesIngress() {
		k8sCfg, err := config.GetConfig()
		if err != nil {
			if cfg.Kubeconfig != "" {
				k8sCfg, err = clientcmd.BuildConfigFromFlags("", cfg.Kubeconfig)
				if err != nil {
					return nil, fmt.Errorf("failed to read config from path %s: %w", cfg.Kubeconfig, err)
				}
			} else {
				return nil, fmt.Errorf("unable to establish Kubernetes configuration parameters: %w", err)
			}
		}
		slog.Info("Connecting to Kubernetes API server", slog.String("host", k8sCfg.Host))

		clientset, err = kubernetes.NewForConfig(k8sCfg)
		if err != nil {
			return nil, fmt.Errorf("failed to initialize core client: %w", err)
		}
	}

	return &RouterServer{
		cfg:       cfg,
		clientset: clientset,
	}, nil
}

func (s *RouterServer) Run(ctx context.Context) error {
	// shutdownCtx signals SIGTERM/SIGINT; kept separate from the work context
	// so in-flight ext_proc streams (parked requests, most of all) are not
	// cancelled the moment the signal arrives. drainOnShutdown drives the
	// shutdown sequence: readiness flip → route-drain delay → dataplane drain →
	// ext_proc drain → stop the rest.
	shutdownCtx, stopSignals := signal.NotifyContext(ctx, syscall.SIGINT, syscall.SIGTERM)
	defer stopSignals()

	ctx, cancelWork := context.WithCancel(ctx)
	defer cancelWork()

	// Validate the configuration before doing any other work, so a bad flag
	// combination fails fast — no tracing, metrics, or connections are set up
	// for a router that is about to refuse to start. The parking config is
	// resolved once here so every consumer — the resumer's retry loop, the
	// Envoy ext_proc timeout, and the drain timeout — sees the same effective
	// values.
	if err := s.cfg.validate(); err != nil {
		return fmt.Errorf("invalid router configuration: %w", err)
	}
	parkCfg := s.cfg.ParkedRequest.Normalized()

	// The drain-complete marker persists container restarts (emptyDir); a stale
	// one would release the dataplane container's preStop hook the moment a
	// later drain begins.
	removeStaleDrainMarker(ctx, s.cfg.DrainCompleteFile)

	serverboot.InitLogger()
	if err := serverboot.SetLogLevel(s.cfg.LogLevel); err != nil {
		return err
	}
	slog.InfoContext(ctx, "atenet router starting", slog.String("version", version.Version))

	// Tracing must be initialized before constructing the ateapi gRPC client
	// below, because otelgrpc.NewClientHandler captures the global
	// TracerProvider at construction time. Resolved once so the router's SDK
	// sampler and Envoy's RandomSampling percent cannot drift.
	serviceName := "atenet-router"
	if s.cfg.Mode == ModeEgress {
		serviceName = "atenet-egress"
	}
	sampling := serverboot.ResolveTraceSampling(ctx, serverboot.ParentRatioSampling(dataPlaneTraceRatio))
	tp, err := serverboot.InitTracing(ctx, serverboot.TracingOptions{
		ServiceName: serviceName,
		Sampling:    sampling,
	})
	if err != nil {
		return fmt.Errorf("failed to initialize tracing: %w", err)
	}
	defer serverboot.ShutdownProvider("TracerProvider", tp.Shutdown)

	mp, err := serverboot.InitMetrics(ctx, serviceName)
	if err != nil {
		return fmt.Errorf("failed to initialize metrics: %w", err)
	}
	defer serverboot.ShutdownProvider("MeterProvider", mp.Shutdown)

	// readiness flips to not-ready on SIGTERM so /readyz reports 503 while the
	// pod drains — dropping it from the Service endpoints — while /healthz
	// stays 200 for liveness.
	readiness := &serverboot.Readiness{}
	go serverboot.StartMetricsServer(ctx, s.cfg.MetricsAddr)
	go pprofserver.Start(ctx, s.cfg.Pprof)
	go serverboot.StartHealthServer(ctx, s.cfg.HealthAddr, readiness)

	dialOpts, err := ateapiauth.DialOptions(ateapiauth.ClientConfig{
		CAFile:           s.cfg.Auth.AteapiCAFile,
		ServerName:       s.cfg.Auth.AteapiServerName,
		ClientCredBundle: s.cfg.Auth.AteapiClientCertPath,
	})
	if err != nil {
		return fmt.Errorf("building ateapi dial options: %w", err)
	}
	if s.clientset != nil {
		dialOpts = append(dialOpts, grpc.WithResolvers(k8sresolver.NewBuilder(s.clientset)))
	}
	dialOpts = append(dialOpts, grpc.WithStatsHandler(otelgrpc.NewClientHandler()))
	// atenet acts for the system, not a user, so it always opts in to the
	// preview features the server enables.
	dialOpts = append(dialOpts, preview.DialOptionsWithOptIn()...)
	conn, err := grpc.NewClient(
		s.cfg.AteapiAddr,
		dialOpts...,
	)
	if err != nil {
		return fmt.Errorf("failed to establish grpc channel to ateapi client: %w", err)
	}
	slog.InfoContext(ctx, "Connecting to ateapi", slog.String("address", s.cfg.AteapiAddr))
	s.apiClient = ateapi.NewControlClient(conn)

	slog.InfoContext(ctx, "Starting substrate router subsystem",
		slog.String("mode", string(s.cfg.Mode)),
		slog.String("atenet_router", string(s.cfg.atenetRouter())))

	g, ctx := errgroup.WithContext(ctx)

	// Register the handler for the direction this instance serves. The mux
	// refuses any direction missing from this map, so the mode is enforced here
	// rather than merely advertised.
	handlers := extproc.Handlers{}
	var clientCerts *egress.ClientCertificates
	if s.cfg.Mode.ServesIngress() {
		parkMetrics, err := ingress.NewParkingMetrics()
		if err != nil {
			return fmt.Errorf("failed to create parking metrics: %w", err)
		}
		s.ingressHandler = ingress.New(s.apiClient, parkCfg, parkMetrics)
		handlers[s.ingressHandler.Direction()] = s.ingressHandler
	}
	if s.cfg.Mode.ServesEgress() {
		// Load the actor-identity CA up front so a missing or unusable bundle
		// fails startup, rather than turning into a 503 on the first actor
		// egress attempt. The handler reloads it when the file changes. An
		// unset flag leaves the handler with no roots, which denies every
		// CONNECT — see egress.New.
		var loadActorIdentityRoots func() (*x509.CertPool, error)
		if s.cfg.ActorIdentityCAFile != "" {
			loadActorIdentityRoots = credbundle.PoolLoader(s.cfg.ActorIdentityCAFile)
			if _, err := loadActorIdentityRoots(); err != nil {
				return fmt.Errorf("loading --actor-identity-ca-file: %w", err)
			}
		}
		// Enable egress credential injection when a credential provider address
		// is set: dial the provider over mTLS and hand the client to the handler.
		// With no address the handler gets no provider, and a request matching
		// an injection-requiring rule is denied (see egress.applyEffects).
		providers := map[string]credprovider.CredentialProviderClient{}
		for i, address := range s.cfg.CredentialProvider.Addresses {
			providerName, err := egress.ProviderName(s.cfg.CredentialProvider.Names[i])
			if err != nil {
				return fmt.Errorf("--credential-provider-name: %w", err)
			}
			var serverName string
			if len(s.cfg.CredentialProvider.ServerNames) > 0 {
				serverName = s.cfg.CredentialProvider.ServerNames[i]
			}
			providerConn, err := egress.DialProvider(ctx, egress.ProviderDialConfig{
				Address:    address,
				CAFile:     s.cfg.CredentialProvider.CAFile,
				ClientCert: s.cfg.CredentialProvider.ClientCert,
				ServerName: serverName,
				Insecure:   s.cfg.CredentialProvider.Insecure,
			})
			if err != nil {
				return fmt.Errorf("dial credential provider: %w", err)
			}
			defer providerConn.Close()
			providers[providerName] = credprovider.NewCredentialProviderClient(providerConn)
			slog.InfoContext(ctx, "egress credential injection enabled",
				slog.String("provider", address),
				slog.String("provider_name", providerName))
		}

		tokenClient, err := tokenexchange.New(s.cfg.TokenExchangeCAFile)
		if err != nil {
			return fmt.Errorf("loading --token-exchange-ca-file: %w", err)
		}
		actorJWTs := actorjwt.New(s.apiClient)
		tokenBroker := tokenexchange.NewBroker(actorJWTs, tokenClient)

		if s.cfg.ClientCertSDSPath != "" {
			clientCerts = egress.NewClientCertificates(s.apiClient)
		}
		egressHandler, err := egress.New(s.apiClient, loadActorIdentityRoots, s.cfg.EgressPolicyCacheTTL, providers, actorJWTs, tokenBroker, clientCerts, otel.Meter(serviceName))
		if err != nil {
			return fmt.Errorf("failed to create egress handler: %w", err)
		}
		handlers[egressHandler.Direction()] = egressHandler
	}

	if s.extprocSrv == nil {
		routeDuration, err := extproc.NewRouteDurationHistogram(otel.Meter(serviceName))
		if err != nil {
			return fmt.Errorf("failed to create route-duration histogram: %w", err)
		}
		s.extprocSrv = extproc.NewServer(s.cfg.ExtprocPort, routeDuration, handlers)
	}

	s.health = newRouterHealth(s.cfg.HealthInterval, s.clientset, s.apiClient, s.cfg)

	// Bound before the background servers below start, so a bad
	// --status-address fails startup without leaving them running.
	var statusListener net.Listener
	if s.cfg.StatusPort > 0 {
		statusListener, err = s.cfg.listenStatus()
		if err != nil {
			return err
		}
		defer statusListener.Close()
	}

	// The ingress control plane — the xDS server — configures the *ingress*
	// dataplane. The egress gateway is statically configured, so an egress-only
	// instance does not run it.
	if s.cfg.Mode.ServesIngress() {
		if err := s.startDataplane(ctx, g, parkCfg, sampling.RootSamplingPercent()); err != nil {
			return err
		}
	}

	// Start periodic service checking logic
	g.Go(func() error {
		slog.InfoContext(ctx, "Starting periodic health checker", slog.Duration("interval", s.cfg.HealthInterval))
		s.health.Start(ctx)
		return nil
	})

	// Start ExtProc Server. Driven by the drain sequence rather than context
	// cancel: ext_proc is failClosed, so it must outlive the dataplane's drain.
	extprocGRPC := s.extprocSrv.NewGRPCServer()

	// The ext_proc answers name client certificates Envoy fetches here, so when
	// this server fails ext_proc stops with it and Run returns the error.
	if clientCerts != nil {
		lis, err := sdsmint.Listen(s.cfg.ClientCertSDSPath)
		if err != nil {
			return fmt.Errorf("listen on ClientCertSDSPath: %w", err)
		}
		sdsServer := grpc.NewServer()
		secretservice.RegisterSecretDiscoveryServiceServer(sdsServer, sdsmint.NewServer(clientCerts, sdsmint.ServerOptions{}))
		slog.InfoContext(ctx, "serving upstream client certificates", slog.String("path", s.cfg.ClientCertSDSPath))
		g.Go(func() error {
			if err := sdsServer.Serve(lis); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
				extprocGRPC.Stop()
				return fmt.Errorf("serving client certificates: %w", err)
			}
			return nil
		})
		g.Go(func() error {
			// A hard stop: Envoy holds SDS streams open for as long as it
			// runs, so a graceful stop would wait for Envoy to exit.
			<-ctx.Done()
			sdsServer.Stop()
			return nil
		})
	}
	g.Go(func() error {
		// Bind the address the dataplane dials the ext_proc server on, which
		// defaults to loopback (--extproc-address 127.0.0.1). The dataplane is
		// co-located in the same pod and always dials over loopback, so binding
		// loopback keeps the ext_proc server unreachable from other pods on the
		// flat pod network, where nothing authenticates the caller. Readiness is
		// probed via /readyz on the health port, not this one, so a loopback bind
		// does not break it. An empty address binds every interface.
		extprocListenAddr := net.JoinHostPort(s.cfg.ExtprocAddr, strconv.Itoa(s.cfg.ExtprocPort))
		slog.InfoContext(ctx, "Starting ExtProc Server", slog.String("address", extprocListenAddr))
		lis, err := net.Listen("tcp", extprocListenAddr)
		if err != nil {
			return fmt.Errorf("failed to listen on extproc address %q: %w", extprocListenAddr, err)
		}
		defer lis.Close()

		// Serve returns nil after Stop/GracefulStop.
		return extprocGRPC.Serve(lis)
	})

	// Start HTTP status endpoint
	if statusListener != nil {
		mux := http.NewServeMux()
		mux.HandleFunc("/statusz", s.handleStatusz)

		httpServer := &http.Server{
			Handler: otelhttp.NewHandler(mux, "/"),
		}

		g.Go(func() error {
			go func() {
				if err := httpServer.Serve(statusListener); err != nil && !errors.Is(err, http.ErrServerClosed) {
					slog.ErrorContext(ctx, "status HTTP server exited unexpectedly", slog.Any("err", err))
				}
			}()
			<-ctx.Done()
			return httpServer.Close()
		})
	}

	// Only the Envoy dataplane offers the router an active drain hook (its
	// admin API); agentgateway manages its own termination, so no drainer is
	// wired and the sequence proceeds straight to the ext_proc drain.
	var dataplane dataplaneDrainer
	if s.cfg.atenetRouter() == atenetRouterEnvoy {
		dataplane = newEnvoyDrainer(s.cfg.EnvoyAdminAddr)
	}
	abandonDrain := make(chan struct{})
	drainDone := drainOnShutdown(shutdownCtx, drainParams{
		readiness:       readiness,
		delay:           s.cfg.DrainDelay,
		dataplane:       dataplane,
		dataplaneWindow: drainRouteBudget + drainTimeoutMargin,
		extproc:         extprocGRPC,
		timeout:         s.cfg.drainTimeout(parkCfg),
		stopRest: func() {
			// Written first so the dataplane container's preStop hook (polling
			// this marker on the shared emptyDir) releases as soon as nothing
			// client-visible remains; then stop the remaining subsystems.
			writeDrainMarker(ctx, s.cfg.DrainCompleteFile)
			cancelWork()
		},
		abandon: abandonDrain,
	})

	err = g.Wait()
	if err != nil && shutdownCtx.Err() == nil {
		// A subsystem failed with no shutdown under way.
		close(abandonDrain)
		<-drainDone
		return err
	}
	<-drainDone
	slog.InfoContext(ctx, "Shutdown complete")
	return err
}

// setOtlpCollector points Envoy's tracer at the configured collector, and
// gives up on Envoy-side tracing if the address is one Envoy cannot use.
//
// It never fails the router. The address defaults to
// OTEL_EXPORTER_OTLP_ENDPOINT, which the router's own exporter reads too and
// which legitimately carries forms Envoy's plaintext tracer cluster cannot
// reach — an https collector, most of all. Refusing to start would take the
// xDS control plane for every ingress Envoy down over a tracing endpoint that
// works fine for its other reader. Losing Envoy's spans is the smaller
// failure, so take it and say so loudly.
func setOtlpCollector(ctx context.Context, xdsSrv *XdsServer, addr string) {
	if err := xdsSrv.SetOtlpCollector(addr); err != nil {
		slog.WarnContext(ctx, "Envoy-side tracing disabled: the OTLP collector address is not one Envoy can use. The router's own spans are unaffected; set --otlp-collector-address to point Envoy at a plaintext collector",
			slog.String("address", addr), slog.Any("err", err))
		xdsSrv.DisableOtlpCollector()
	}
}
