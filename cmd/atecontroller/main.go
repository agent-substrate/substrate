// Copyright 2026 The Agent Substrate Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"path"
	"time"

	"github.com/go-logr/logr"
	"github.com/spf13/pflag"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"go.ate.dev/substrate/api/ateapi/v1"
	atev1 "go.ate.dev/substrate/api/infra/k8s/ate/v1"
	"go.ate.dev/substrate/cmd/atecontroller/internal/controllers"
	"go.ate.dev/substrate/cmd/atecontroller/internal/workersync"
	"go.ate.dev/substrate/internal/ateapiauth"
	"go.ate.dev/substrate/internal/cachesync"
	"go.ate.dev/substrate/internal/egresspolicy"
	"go.ate.dev/substrate/internal/installdefaults"
	"go.ate.dev/substrate/internal/k8sresolver"
	"go.ate.dev/substrate/internal/preview"
	"go.ate.dev/substrate/internal/serverboot"
	"go.ate.dev/substrate/internal/serverboot/pprofserver"
	"go.ate.dev/substrate/internal/version"
	"go.ate.dev/substrate/pkg/client/clientset/versioned"
	"go.ate.dev/substrate/pkg/client/informers/externalversions"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/kubernetes"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/cache"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	// Import all Kubernetes client auth plugins (e.g. Azure, GCP, OIDC, etc.)
	_ "k8s.io/client-go/plugin/pkg/client/auth"
)

var (
	scheme   = runtime.NewScheme()
	setupLog = ctrl.Log.WithName("setup")

	ateAPIConnSpec = pflag.String("ateapi-conn-spec", "k8s:///api.ate-system.svc:443", "")

	watchNamespace = pflag.String("watch-namespace", "", "Namespace containing the WorkerPools to manage. Empty watches all namespaces. Does not change the system namespace or cluster-scoped resources.")

	showVersion  = pflag.Bool("version", false, "Print version and exit.")
	logLevelFlag = pflag.String("log-level", "info", "Minimum log level: debug, info, warn, or error.")
	previewFlags = pflag.StringSlice("preview", nil, "Preview gates to enable.")
	pprofCfg     = pprofserver.RegisterFlags(pflag.CommandLine)

	otelEndpoint = pflag.String("otel-exporter-otlp-endpoint", os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT"),
		"OTLP endpoint set on worker pods, which export to it directly when their node's atelet serves no OTLP relay. Defaults to the controller's own OTEL_EXPORTER_OTLP_ENDPOINT.")

	otelMetricExportInterval = pflag.String("otel-metric-export-interval", os.Getenv("OTEL_METRIC_EXPORT_INTERVAL"),
		"Metric export interval in milliseconds set on worker pods. Empty keeps the OTel SDK's 60s default. Defaults to the controller's own OTEL_METRIC_EXPORT_INTERVAL.")

	otelMetricExportTimeout = pflag.String("otel-metric-export-timeout", os.Getenv("OTEL_METRIC_EXPORT_TIMEOUT"),
		"Per-export timeout in milliseconds set on worker pods. Empty keeps the OTel SDK's 30s default. Defaults to the controller's own OTEL_METRIC_EXPORT_TIMEOUT.")

	otelTracesSampler = pflag.String("otel-traces-sampler", os.Getenv("OTEL_TRACES_SAMPLER"),
		"Trace sampler set on worker pods. Empty keeps the ateworker binary's default. Defaults to the controller's own OTEL_TRACES_SAMPLER.")

	otelTracesSamplerArg = pflag.String("otel-traces-sampler-arg", os.Getenv("OTEL_TRACES_SAMPLER_ARG"),
		"Trace sampler argument set on worker pods, ignored unless --otel-traces-sampler is set. Defaults to the controller's own OTEL_TRACES_SAMPLER_ARG.")

	otelLogsExporter = pflag.String("otel-logs-exporter", os.Getenv("ATE_WORKER_OTEL_LOGS_EXPORTER"),
		"Logs exporter set on worker pods, with OTEL_LOGS_EXPORTER's values. Empty keeps the ateworker binary's default, none. Defaults to the controller's ATE_WORKER_OTEL_LOGS_EXPORTER, not its own OTEL_LOGS_EXPORTER.")

	otelTracesExporter = pflag.String("otel-traces-exporter", os.Getenv("ATE_WORKER_OTEL_TRACES_EXPORTER"),
		"Traces exporter set on worker pods, with OTEL_TRACES_EXPORTER's values. Empty keeps the ateworker binary's otlp default. Defaults to the controller's ATE_WORKER_OTEL_TRACES_EXPORTER, not its own OTEL_TRACES_EXPORTER.")

	otelMetricsExporter = pflag.String("otel-metrics-exporter", os.Getenv("ATE_WORKER_OTEL_METRICS_EXPORTER"),
		"Metrics exporter set on worker pods, with OTEL_METRICS_EXPORTER's values. Empty keeps the ateworker binary's otlp default. Defaults to the controller's ATE_WORKER_OTEL_METRICS_EXPORTER, not its own OTEL_METRICS_EXPORTER.")

	ateletServiceAccount = pflag.String("atelet-service-account", installdefaults.AteletServiceAccount, "ServiceAccount atelet runs as. It is the service-account segment of the SPIFFE ID each worker's atunnel expects on the credential broker, so it has to match what the deployment actually creates.")
	routerServiceAccount = pflag.String("router-service-account", installdefaults.RouterServiceAccount, "ServiceAccount atenet-router runs as. It is the service-account segment of the SPIFFE ID each worker's atunnel accepts on actor ingress, unless --worker-ingress-allowed-spiffe-ids is set, so it has to match what the deployment actually creates.")

	workerIngressAllowedSPIFFEIDs = pflag.StringSlice("worker-ingress-allowed-spiffe-ids", nil, "Comma-separated SPIFFE IDs of the ingress routers that each worker's atunnel admits on actor ingress, in place of the ID that --router-service-account gives, as spiffe://"+installdefaults.AteletTrustDomain+"/ns/<namespace>/sa/<service account>. Set it for an ingress router that replaces atenet-router, or beside it. An empty value admits no router. A change rolls every WorkerPool.")

	ateapiCAFile     = pflag.String("ateapi-ca-file", ateapiauth.DefaultServiceAccountCAFile, "PEM file with CAs trusted to verify the ateapi server cert.")
	ateapiServerName = pflag.String("ateapi-server-name", "", "SNI / hostname expected on the ateapi server cert. Optional.")
	ateapiClientCert = pflag.String("ateapi-client-cert", "", "Credential bundle presented as the client certificate when dialing ateapi. Required.")

	workerSyncConcurrency = pflag.Int("worker-sync-concurrency", 2, "Number of concurrent worker goroutines reconciling worker pods into the Worker registry. Defaults to 2.")

	dnsEgressPolicy = pflag.String("dns-egress-policy", "", "DNS egress policy enforcement mode propagated to worker pods (must be "+egresspolicy.DNSEgressPolicyEnforceInAtunnel+").")

	workerPprof = pflag.Bool("worker-pprof", false,
		"Enable net/http/pprof on :6060 and gRPC method goroutine labels on worker pods. Defaults to ATE_WORKER_PPROF. Never enable pprof on a cluster that serves real actors.")

	workerPprofMutexFraction = pflag.Int("worker-pprof-mutex-fraction", 0,
		"Mutex contention sampling rate (ATE_PPROF_MUTEX_FRACTION) set on worker pods when --worker-pprof is enabled. Defaults to ATE_WORKER_PPROF_MUTEX_FRACTION.")

	workerPprofBlockRate = pflag.Int("worker-pprof-block-rate", 0,
		"Blocking profile rate in nanoseconds (ATE_PPROF_BLOCK_RATE) set on worker pods when --worker-pprof is enabled. Defaults to ATE_WORKER_PPROF_BLOCK_RATE.")
)

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(atev1.AddToScheme(scheme)) // Register our CRD
}

const (
	serviceName = "atecontroller"

	// metricsPullAddr is the manager's metrics listener, and metricsOffAddr
	// turns it off.
	metricsPullAddr = ":8080"
	metricsOffAddr  = "0"

	// cacheSyncTimeout bounds the startup wait for the worker-sync caches.
	cacheSyncTimeout = time.Minute
)

// logr verbosity V(n) maps to slog level -n, so V(1) stays below Info until
// --log-level=debug. logr carries no context, so these records have no trace IDs.
func newControllerRuntimeLogger(h slog.Handler) logr.Logger {
	return logr.FromSlogHandler(h)
}

// metricsBindAddr is the manager's metrics address. servePull is whether
// OTEL_METRICS_EXPORTER leaves the listener on.
func metricsBindAddr(servePull bool) string {
	if servePull {
		return metricsPullAddr
	}
	return metricsOffAddr
}

// managerOptions configures the controller-runtime manager.
func managerOptions(watchNamespace, systemNamespace string, servePull bool) ctrl.Options {
	return ctrl.Options{
		Scheme:  scheme,
		Metrics: metricsserver.Options{BindAddress: metricsBindAddr(servePull)},
		Cache:   controllers.CacheOptions(watchNamespace, systemNamespace),
	}
}

func main() {
	pflag.Parse()
	if *showVersion {
		fmt.Println(version.String())
		return
	}
	ctx := context.Background()
	serverboot.InitLogger()
	if err := serverboot.SetLogLevel(*logLevelFlag); err != nil {
		serverboot.Fatal(ctx, "Invalid --log-level", err)
	}
	previewGates, err := preview.New(*previewFlags...)
	if err != nil {
		serverboot.Fatal(ctx, "Invalid --preview", err)
	}
	if err := serverboot.ValidateWatchNamespace(*watchNamespace); err != nil {
		serverboot.Fatal(ctx, "Invalid --watch-namespace", err)
	}
	slog.InfoContext(ctx, "Resolved workload watch scope", "watch-namespace", *watchNamespace, "all-namespaces", *watchNamespace == "")
	if err := pprofCfg.Validate(); err != nil {
		serverboot.Fatal(ctx, "Invalid pprof configuration", err)
	}
	if err := loadFlagsFromEnv(); err != nil {
		serverboot.Fatal(ctx, "Invalid worker pprof configuration", err)
	}
	slog.InfoContext(ctx, "atecontroller starting", slog.String("version", version.Version))
	ctrl.SetLogger(newControllerRuntimeLogger(slog.Default().Handler()))

	if *workerSyncConcurrency <= 0 {
		setupLog.Error(nil, "invalid flag", "flag", "--worker-sync-concurrency", "reason", "must be positive", "value", *workerSyncConcurrency)
		os.Exit(1)
	}
	if err := egresspolicy.ValidateDNSEgressPolicy(*dnsEgressPolicy); err != nil {
		setupLog.Error(err, "invalid flag", "flag", "--dns-egress-policy", "value", *dnsEgressPolicy)
		os.Exit(1)
	}

	// Both providers must be registered before the ateapi client below:
	// otelgrpc.NewClientHandler captures the global tracer and meter providers at
	// construction, so a later init leaves it bound to the no-op ones.
	tp, err := serverboot.InitTracing(ctx, serverboot.TracingOptions{
		ServiceName: serviceName,
		Sampling:    serverboot.ResolveTraceSampling(ctx, serverboot.ParentRatioSampling(serverboot.ControlPlaneTraceRatio)),
	})
	if err != nil {
		serverboot.Fatal(ctx, "Failed to initialize tracing", err)
	}
	defer serverboot.ShutdownProvider("TracerProvider", tp.Shutdown)

	// controller-runtime records reconcile, workqueue, and runtime metrics into its
	// own Prometheus registry. OTEL_METRICS_EXPORTER picks where they go: the
	// OTLP push, which pads the bridged queue histograms so the Telemetry API
	// accepts idle ones, and the manager's scrape listener.
	mp, servePull, err := serverboot.InitMetricsBridged(ctx, serviceName, ctrlmetrics.Registry, padEmptyExponentialHistograms)
	if err != nil {
		serverboot.Fatal(ctx, "Failed to initialize metrics", err)
	}
	defer serverboot.ShutdownProvider("MeterProvider", mp.Shutdown)
	slog.InfoContext(ctx, "Metrics listener", slog.Bool("enabled", servePull), slog.String("addr", metricsBindAddr(servePull)))
	go pprofserver.Start(ctx, pprofCfg)

	k8sConfig := ctrl.GetConfigOrDie()
	k8sClient, err := kubernetes.NewForConfig(k8sConfig)
	if err != nil {
		setupLog.Error(err, "creating kubernetes client for ateapi dialer")
		os.Exit(1)
	}
	ateClient, err := versioned.NewForConfig(k8sConfig)
	if err != nil {
		setupLog.Error(err, "creating ate clientset for the worker syncer")
		os.Exit(1)
	}

	dialOpts, err := ateapiauth.DialOptions(ateapiauth.ClientConfig{
		CAFile:           *ateapiCAFile,
		ServerName:       *ateapiServerName,
		ClientCredBundle: *ateapiClientCert,
	})
	if err != nil {
		setupLog.Error(err, "building ateapi dial options")
		os.Exit(1)
	}
	dialOpts = append(dialOpts, grpc.WithResolvers(k8sresolver.NewBuilder(k8sClient)))
	dialOpts = append(dialOpts, grpc.WithStatsHandler(otelgrpc.NewClientHandler()))
	// atecontroller acts for the system, not a user, so it always opts in to
	// the preview features the server enables.
	dialOpts = append(dialOpts, preview.DialOptionsWithOptIn()...)

	ateapiConn, err := grpc.NewClient(*ateAPIConnSpec, dialOpts...)
	if err != nil {
		setupLog.Error(err, "Error creating grpc connection to ate api")
		os.Exit(1)
	}

	ateapiClient := ateapi.NewControlClient(ateapiConn)

	// Empty ServiceAccounts would not fail here: path.Join drops the empty
	// segment, yielding identities that parse but match nothing, so every
	// worker would reject both of its peers with no hint at the cause.
	for flag, value := range map[string]string{"--atelet-service-account": *ateletServiceAccount, "--router-service-account": *routerServiceAccount} {
		if value == "" {
			setupLog.Error(nil, "invalid flag", "flag", flag, "reason", "must not be empty")
			os.Exit(1)
		}
	}

	if err := validateWorkerIngressAllowedSPIFFEIDs(*workerIngressAllowedSPIFFEIDs); err != nil {
		setupLog.Error(err, "invalid flag", "flag", "--worker-ingress-allowed-spiffe-ids")
		os.Exit(1)
	}

	systemNamespace := installdefaults.NamespaceFromPodEnv()
	mgr, err := ctrl.NewManager(k8sConfig, managerOptions(*watchNamespace, systemNamespace, servePull))
	if err != nil {
		setupLog.Error(err, "unable to start manager")
		os.Exit(1)
	}

	if err = (&controllers.WorkerPoolReconciler{
		Client:                   mgr.GetClient(),
		Scheme:                   mgr.GetScheme(),
		OTelEndpoint:             *otelEndpoint,
		OTelMetricExportInterval: *otelMetricExportInterval,
		OTelMetricExportTimeout:  *otelMetricExportTimeout,
		OTelTracesSampler:        *otelTracesSampler,
		OTelTracesSamplerArg:     *otelTracesSamplerArg,
		OTelLogsExporter:         *otelLogsExporter,
		OTelTracesExporter:       *otelTracesExporter,
		OTelMetricsExporter:      *otelMetricsExporter,
		WorkerPprof: controllers.WorkerPprofSettings{
			Enabled:       *workerPprof,
			MutexFraction: *workerPprofMutexFraction,
			BlockRate:     *workerPprofBlockRate,
		},
		SystemNamespace:               systemNamespace,
		AteletServiceAccount:          *ateletServiceAccount,
		WorkerIngressAllowedSPIFFEIDs: resolveWorkerIngressAllowedSPIFFEIDs(pflag.CommandLine, *workerIngressAllowedSPIFFEIDs, systemNamespace, *routerServiceAccount),
		DNSEgressPolicy:               *dnsEgressPolicy,
		PreviewGates:                  previewGates.Enabled(),
		Recorder:                      mgr.GetEventRecorder("workerpool-controller"),
		APIReader:                     mgr.GetAPIReader(),
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "unable to create controller", "controller", "WorkerPool")
		os.Exit(1)
	}

	if err = (&controllers.SandboxConfigProtectionReconciler{
		Client:         mgr.GetClient(),
		APIReader:      mgr.GetAPIReader(),
		WatchNamespace: *watchNamespace,
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "unable to create controller", "controller", "SandboxConfigProtection")
		os.Exit(1)
	}

	if err = (&controllers.NetworkPolicyReconciler{
		Client:          mgr.GetClient(),
		Scheme:          mgr.GetScheme(),
		SystemNamespace: systemNamespace,
		Recorder:        mgr.GetEventRecorder("networkpolicy-controller"),
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "unable to create controller", "controller", "NetPolicy")
		os.Exit(1)
	}

	if err = (&controllers.EgressMITMTrustReconciler{
		Client:          mgr.GetClient(),
		SystemNamespace: systemNamespace,
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "unable to create controller", "controller", "EgressMITMTrust")
		os.Exit(1)
	}

	//+kubebuilder:scaffold:builder

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		setupLog.Error(err, "unable to set up health check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		setupLog.Error(err, "unable to set up ready check")
		os.Exit(1)
	}

	runCtx := ctrl.SetupSignalHandler()

	// The worker syncer runs on informers of its own rather than the manager's
	// shared cache. It needs a resync to sweep for registry records that drifted
	// without a pod event, and an informer's resync period is a property of the
	// informer, so asking the shared cache for one would impose it on every other
	// controller here too.
	ateFactory := externalversions.NewSharedInformerFactoryWithOptions(ateClient, 0, externalversions.WithNamespace(*watchNamespace))
	workerPoolInformer := ateFactory.Ate().V1().WorkerPools()
	workerPodInformerFactory, workerPodInformer := workersync.WorkerPodInformer(k8sClient, *watchNamespace)

	// Start registers the informer event handlers, so it has to run before the
	// factory does: the initial list then synthesizes an Add for every pod that
	// already exists, and no explicit startup re-list is needed.
	workersync.NewWorkerPoolSyncer(ateapiClient, k8sClient.CoreV1(), k8sClient.AppsV1(), workerPodInformer, workerPoolInformer.Informer(), *watchNamespace, *workerSyncConcurrency).Start(runCtx)

	workerPodInformerFactory.Start(runCtx.Done())
	ateFactory.Start(runCtx.Done())
	// Fatal, like the manager's own caches: controller-runtime fails the
	// process a cache misses its CacheSyncTimeout in, and a controller blind
	// to workers has nothing to run half-alive for.
	if err := cachesync.WaitForCacheSync(runCtx, cacheSyncTimeout, map[string]cache.InformerSynced{
		"worker Pods": workerPodInformer.HasSynced,
		"WorkerPools": workerPoolInformer.Informer().HasSynced,
	}); err != nil {
		setupLog.Error(err, "worker-sync caches not synced")
		os.Exit(1)
	}

	setupLog.Info("starting manager")
	if err := mgr.Start(runCtx); err != nil {
		setupLog.Error(err, "problem running manager")
		os.Exit(1)
	}
}

// validateWorkerIngressAllowedSPIFFEIDs returns an error unless each of ids
// is the SPIFFE ID of a pod certificate. atunnel compares the whole ID, and it
// trusts only pod certificates, so it would admit no router under an ID of
// another form.
func validateWorkerIngressAllowedSPIFFEIDs(ids []string) error {
	for _, identity := range ids {
		id, err := spiffeid.FromString(identity)
		if err != nil {
			return fmt.Errorf("%q is not a SPIFFE ID: %w", identity, err)
		}
		// A SPIFFE ID holds no empty path segment, so each * is a name.
		if ok, _ := path.Match("/ns/*/sa/*", id.Path()); !ok || id.TrustDomain().Name() != installdefaults.AteletTrustDomain {
			return fmt.Errorf("%q is not the SPIFFE ID of a pod certificate, spiffe://%s/ns/<namespace>/sa/<service account>", identity, installdefaults.AteletTrustDomain)
		}
	}
	return nil
}

// resolveWorkerIngressAllowedSPIFFEIDs returns the SPIFFE IDs of the ingress
// routers that each worker's atunnel admits. When fs got
// --worker-ingress-allowed-spiffe-ids, they are ids, the value of the flag,
// which can be empty. Else the one ID is that of routerServiceAccount in
// systemNamespace.
func resolveWorkerIngressAllowedSPIFFEIDs(fs *pflag.FlagSet, ids []string, systemNamespace, routerServiceAccount string) []string {
	if fs.Changed("worker-ingress-allowed-spiffe-ids") {
		return ids
	}
	return []string{installdefaults.SPIFFEID(systemNamespace, routerServiceAccount)}
}

func loadFlagsFromEnv() error {
	if err := serverboot.ApplyEnvFlags(pflag.CommandLine, []serverboot.EnvFlag{
		{Flag: "worker-pprof", Env: "ATE_WORKER_PPROF"},
		{Flag: "worker-pprof-mutex-fraction", Env: "ATE_WORKER_PPROF_MUTEX_FRACTION"},
		{Flag: "worker-pprof-block-rate", Env: "ATE_WORKER_PPROF_BLOCK_RATE"},
	}); err != nil {
		return err
	}
	if *workerPprofMutexFraction < 0 {
		return fmt.Errorf("--worker-pprof-mutex-fraction (ATE_WORKER_PPROF_MUTEX_FRACTION) must not be negative, got %d", *workerPprofMutexFraction)
	}
	if *workerPprofBlockRate < 0 {
		return fmt.Errorf("--worker-pprof-block-rate (ATE_WORKER_PPROF_BLOCK_RATE) must not be negative, got %d", *workerPprofBlockRate)
	}
	return nil
}
