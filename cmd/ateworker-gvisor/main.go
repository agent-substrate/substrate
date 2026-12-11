//go:build linux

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

package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unsafe"

	"cloud.google.com/go/compute/metadata"
	"github.com/spf13/pflag"
	atev1 "go.ate.dev/substrate/api/infra/k8s/ate/v1"
	"go.ate.dev/substrate/cmd/ateworker-gvisor/internal/cgroupstats"
	"go.ate.dev/substrate/internal/actorlock"
	"go.ate.dev/substrate/internal/actorlog"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/ateinterceptors"
	"go.ate.dev/substrate/internal/ateworker"
	"go.ate.dev/substrate/internal/ateworker/actornet"
	"go.ate.dev/substrate/internal/ateworker/cgroup"
	"go.ate.dev/substrate/internal/ateworker/memborrow"
	"go.ate.dev/substrate/internal/ateworker/phaselog"
	"go.ate.dev/substrate/internal/ateworker/pid1"
	"go.ate.dev/substrate/internal/ateworker/register"
	"go.ate.dev/substrate/internal/ateworkervalidation"
	"go.ate.dev/substrate/internal/atunnel"
	"go.ate.dev/substrate/internal/bootid"
	"go.ate.dev/substrate/internal/imagecache"
	"go.ate.dev/substrate/internal/nodepath"
	"go.ate.dev/substrate/internal/ocispec"
	"go.ate.dev/substrate/internal/otlprelay"
	"go.ate.dev/substrate/internal/preview"
	"go.ate.dev/substrate/internal/proto/ateworkerpb"
	"go.ate.dev/substrate/internal/resources"
	"go.ate.dev/substrate/internal/serverboot"
	"go.ate.dev/substrate/internal/serverboot/pprofserver"
	"go.ate.dev/substrate/internal/sizing"
	"go.ate.dev/substrate/internal/snapshotcache"
	"go.ate.dev/substrate/internal/version"
	"go.ate.dev/substrate/internal/wakeupprobe"
	"go.ate.dev/substrate/internal/workerstats"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/apimachinery/pkg/util/wait"
)

func checkCoreTagsSupported() bool {
	var cookie uint64
	_, _, errno := unix.Syscall6(
		unix.SYS_PRCTL,
		unix.PR_SCHED_CORE,
		unix.PR_SCHED_CORE_GET,
		0,
		unix.PR_SCHED_CORE_SCOPE_THREAD,
		uintptr(unsafe.Pointer(&cookie)),
		0,
	)
	switch errno {
	case 0:
		return true
	case unix.EINVAL, unix.ENOSYS, unix.ENODEV:
		return false
	default:
		panic(fmt.Sprintf("prctl(PR_SCHED_CORE_GET) failed: %v", errno))
	}
}

func flagsConfigPath() string {
	path := "internal_flags.json"
	if koDataPath := os.Getenv("KO_DATA_PATH"); koDataPath != "" {
		path = filepath.Join(koDataPath, path)
	}
	return path
}

var (
	podUID = pflag.String("pod-uid", "", "The UID of the current pod")
	podIPs = pflag.String("pod-ips", "", "The comma-separated IPs of the current pod")

	tunnelConfig = atunnel.RegisterFlags(pflag.CommandLine)
	pprofCfg     = pprofserver.RegisterFlags(pflag.CommandLine)

	readinessListenAddress = pflag.String("readiness-listen-address", "0.0.0.0:8080", "Address for the HTTP /readyz and /healthz probes")
	maxActors              = pflag.Int("max-actors", 1000, "How many actors this worker will host at once")
	usageSampleInterval    = pflag.Duration("usage-sample-interval", time.Minute, "How often the ateworker samples the resource usage of its actors. Each sample writes an ate.actor.usage_sampled record per actor, and GetActiveWorkloadStats serves the latest.")

	showVersion  = pflag.Bool("version", false, "Print version and exit.")
	logLevelFlag = pflag.String("log-level", "info", "Minimum log level: debug, info, warn, or error.")
	previewFlags = pflag.StringSlice("preview", nil, "Preview gates to enable.")

	otlpRelaySocket = pflag.String("otlp-relay-socket", nodepath.AteletOTLPSocketPath(),
		"Unix socket of atelet's OTLP relay to export telemetry through, keeping it off the pod network. Empty, or absent at startup, exports directly to OTEL_EXPORTER_OTLP_ENDPOINT instead.")
)

// minUsageSampleInterval is the floor of --usage-sample-interval, the same as
// atelet's poll interval floor.
const minUsageSampleInterval = 50 * time.Second

// workloadGracePeriod is the whole budget for draining the worker on shutdown.
// It needs to stay significantly less than the K8s termination grace period
// for the ateworker, so the escalation to SIGKILL happens here rather than as a
// kubelet SIGKILL of ateworker itself.
const workloadGracePeriod = 30 * time.Minute

// workerMaxProcs caps GOMAXPROCS of the worker on hosts with more CPUs, so it
// holds few idle threads there (see pid1.Options). The worker waits for runsc
// and proxies its actors' traffic. Procs are later scaled as actors get
// created.
const workerMaxProcs = 16

func main() {
	pid1.RunIfPID1(pid1.Options{MaxProcs: workerMaxProcs})
	pflag.Parse()
	if *showVersion {
		fmt.Println(version.String())
		return
	}

	ctx := context.Background()

	if err := do(ctx); err != nil {
		slog.ErrorContext(ctx, "Error while executing", slog.Any("err", err))
		os.Exit(1)
	}
}

func do(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	syncedWriter := actorlog.NewSyncedWriter(os.Stdout)
	serverboot.InitLoggerWithWriter(syncedWriter)
	if err := serverboot.SetLogLevel(*logLevelFlag); err != nil {
		return err
	}
	previewGates, err := preview.New(*previewFlags...)
	if err != nil {
		return fmt.Errorf("invalid --preview: %w", err)
	}
	if err := pprofCfg.Validate(); err != nil {
		return fmt.Errorf("invalid pprof configuration: %w", err)
	}

	slog.InfoContext(ctx, "ateworker booting", slog.String("version", version.Version))
	if *maxActors < 0 {
		return fmt.Errorf("--max-actors must not be negative, got %d", *maxActors)
	}
	if *usageSampleInterval < minUsageSampleInterval {
		return fmt.Errorf("--usage-sample-interval must be at least %v, got %v", minUsageSampleInterval, *usageSampleInterval)
	}
	bootID, err := bootid.Read(bootid.Path)
	if err != nil {
		return err
	}

	const serviceName = "ateworker-gvisor"
	// Export through atelet's node-local relay when it is there, so telemetry
	// never touches the worker pod's network. A nil conn means it is not, and
	// the providers fall back to OTEL_EXPORTER_OTLP_ENDPOINT, and export
	// nothing without one.
	//
	// A relay that cannot be dialed is logged rather than fatal, matching both
	// ends of the same decision: Dial already treats an absent socket as a
	// fallback rather than an error, and atelet logs and keeps going when it
	// cannot serve the relay at all. What is lost here is the node-local export
	// path, not the ateworker's ability to run actors, and failing the worker pod
	// over its telemetry route would turn a misconfigured flag into an outage.
	relayConn, err := otlprelay.Dial(ctx, *otlpRelaySocket)
	if err != nil {
		slog.ErrorContext(ctx, "Failed to connect to the OTLP relay; falling back to the OTLP endpoint, if one is set",
			slog.String("socket", *otlpRelaySocket), slog.Any("err", err))
	}
	if relayConn != nil {
		defer relayConn.Close()
	}

	tp, err := serverboot.InitTracing(ctx, serverboot.TracingOptions{
		ServiceName:  serviceName,
		Sampling:     serverboot.ResolveTraceSampling(ctx, serverboot.ParentRatioSampling(serverboot.ControlPlaneTraceRatio)),
		ExporterConn: relayConn,
		// So the spans say which path they took, including when relayConn is nil
		// because the dial above failed and this ateworker exports directly or not at all.
		RelayCapable: true,
	})
	if err != nil {
		serverboot.Fatal(ctx, "Failed to initialize tracing", err)
	}
	defer serverboot.ShutdownProvider("TracerProvider", tp.Shutdown)

	mp, err := serverboot.InitMetricsPushOnlyVia(ctx, serviceName, relayConn)
	if err != nil {
		serverboot.Fatal(ctx, "Failed to initialize metrics", err)
	}
	defer serverboot.ShutdownProvider("MeterProvider", mp.Shutdown)
	go pprofserver.Start(ctx, pprofCfg)

	lp, err := serverboot.InitLogging(ctx, serverboot.LoggingOptions{
		ServiceName:  serviceName,
		Exporter:     serverboot.ResolveLogsExporter(ctx),
		ExporterConn: relayConn,
		RelayCapable: true,
	})
	if err != nil {
		serverboot.Fatal(ctx, "Failed to initialize logging", err)
	}
	// Nil when there is nothing to export.
	if lp != nil {
		defer serverboot.ShutdownProvider("LoggerProvider", lp.Shutdown)
	}

	// Create ateworker dir
	ateworkerDir := nodepath.WorkerPath(*podUID)
	if err := resources.ValidateWorkerPodUID(*podUID); err != nil {
		return fmt.Errorf("in resources.ValidateWorkerPodUID: %w", err)
	}
	// atelet owns the directory and the sandbox runtimes file in it; only the
	// socket below is this process's. Both outlive a container restart.
	if err := os.MkdirAll(ateworkerDir, 0o700); err != nil {
		return fmt.Errorf("in os.MkdirAll(%q): %w", ateworkerDir, err)
	}

	// Prepare the pod cgroup so runsc can create per-actor-container leaves under
	// it with real accounting.
	if err := cgroup.Delegate(ctx); err != nil {
		return fmt.Errorf("while setting up cgroup delegation: %w", err)
	}
	removeStaleCheckpointCgroups(ctx, defaultCgroupRoot)

	// Clean up any old socket.
	sockPath := nodepath.WorkerSocketPath(*podUID)
	if err := os.RemoveAll(sockPath); err != nil {
		return fmt.Errorf("while removing %q: %w", sockPath, err)
	}

	lis, err := net.Listen("unix", sockPath)
	if err != nil {
		return fmt.Errorf("while opening unix socket: %w", err)
	}
	defer func() {
		if err := os.Remove(sockPath); err != nil && !errors.Is(err, os.ErrNotExist) {
			slog.ErrorContext(ctx, "Failed to remove the ateworker socket on shutdown", slog.Any("err", err))
		}
	}()

	flags, err := newFlagStore(ctx, flagsConfigPath())
	if err != nil {
		return err
	}

	workerPodIPs := register.ParsePodIPs(*podIPs)
	ipv6ActorNetworking := previewGates.IsEnabled(preview.GateActorIPv6)
	families, err := actornet.IPFamiliesForPodIPs(workerPodIPs, ipv6ActorNetworking)
	if err != nil {
		return err
	}
	actorLogger := actorlog.NewActorLogger(syncedWriter, metadata.OnGCE())
	tunnel, err := atunnel.Start(ctx, *tunnelConfig, actornet.ActorHTTPUpstream, mp.Meter(serviceName))
	if err != nil {
		return err
	}
	ateworkerService := NewService(tunnel, actorLogger, *maxActors, flags, bootID, families)
	ateworkerService.throttleMemory = cgroup.PSIEnabled(defaultCgroupRoot)
	if !ateworkerService.throttleMemory {
		slog.WarnContext(ctx, "Kernel has no cgroup memory pressure (PSI), so sandboxes keep memory.max and an OOM kill in one can restart the worker")
	}
	// The controller sets both from the downward API.
	pool := workerstats.Pool{Namespace: os.Getenv("POD_NAMESPACE"), Name: os.Getenv("WORKER_POOL_NAME")}
	if pool.Namespace == "" || pool.Name == "" {
		slog.WarnContext(ctx, "Worker pool unknown; usage records will name no pool", slog.Any("pool", pool))
	}
	usageStdout := workerstats.NewStdoutHandler(syncedWriter)
	defer usageStdout.Close()
	ateworkerService.usage = workerstats.NewUsageEmitter(lp, usageStdout, pool)
	defer workerstats.StartSampler(ctx, *usageSampleInterval, func(ctx context.Context) { ateworkerService.sweepUsage(ctx) })()
	if ateworkerService.throttleMemory {
		go ateworkerService.watchMemory(ctx)
	}

	svr := grpc.NewServer(
		grpc.StatsHandler(otelgrpc.NewServerHandler()),
		grpc.UnaryInterceptor(ateinterceptors.InternalServerUnaryInterceptor),
	)
	ateworkerpb.RegisterWorkerServer(svr, ateworkerService)
	reflection.Register(svr)
	var sandboxRuntimes register.SandboxRuntimes
	readiness := &serverboot.Readiness{}
	readiness.AddCheck("registered", ateworkerService.epoch.Registered)
	readiness.AddCheck("sandbox-runtimes", sandboxRuntimes.Reported)

	// Trap SIGTERM (sent by the kubelet at the start of the pod's termination
	// grace period) and propagate it into the sandbox so the actor can save its
	// state and exit cleanly before the grace period expires.
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGTERM)
	go func() {
		sig := <-sigCh
		slog.InfoContext(ctx, "Received signal; beginning graceful shutdown", slog.String("signal", sig.String()))
		readiness.MarkNotReady()
		// Use a fresh context: the do() context is torn down on return, but the
		// shutdown must outlive it until the sandbox has stopped.
		ateworkerService.gracefulShutdown(context.Background())
		// Stop the server gracefully. This blocks until all in-flight RPCs have completed.
		svr.GracefulStop()
	}()

	// Report what this worker can supply and the sandbox runtimes it can run.
	// Nothing else tells the control plane, which places no Actor here until it
	// lands, so a worker that cannot report is one that will sit idle forever.
	// Report retries every failure it can outlast, including the window before
	// the Worker record exists; anything that reaches here is a misconfiguration
	// no restart-in-place will fix.
	reportConfig := register.ReportConfig{
		SocketPath:           nodepath.WorkerSupportSocket,
		CredentialBundlePath: tunnelConfig.CredentialBundle,
		TrustBundlePath:      tunnelConfig.TrustBundle,
		AteletSPIFFEID:       tunnelConfig.BrokerIdentity,
		Actors:               *maxActors,
		PodIPs:               workerPodIPs,
		MemoryReservedBytes:  memoryReservedBytes,
		SandboxClass:         string(atev1.SandboxClassGvisor),
		RuntimesFile:         nodepath.WorkerSandboxRuntimesPath(*podUID),
	}
	if reporter, err := register.NewCrashReporter(reportConfig); err != nil {
		slog.ErrorContext(ctx, "Crashed actors will not be reported", slog.Any("err", err))
	} else {
		ateworkerService.crashReporter = reporter
	}
	go func() {
		err := register.Report(ctx, reportConfig, &ateworkerService.epoch, &sandboxRuntimes)
		if err != nil && ctx.Err() == nil {
			serverboot.Fatal(ctx, "Failed to register worker", err)
		}
	}()

	go serverboot.StartHealthServer(ctx, *readinessListenAddress, readiness)

	if err := svr.Serve(lis); err != nil {
		return fmt.Errorf("while serving: %w", err)
	}

	return nil
}

const (
	rpcRunWorkload        = "RunWorkload"
	rpcRestoreWorkload    = "RestoreWorkload"
	rpcCheckpointWorkload = "CheckpointWorkload"
)

// workloadSession captures the in-memory metadata for the workload currently running
// in the sandbox, so the SIGTERM handler knows which containers to signal and
// wait on during graceful shutdown. The sandbox runs one workload at a time.
type workloadSession struct {
	rcmd       containerRuntime
	containers []string
}

// AteWorkerService is a service for shepherding single microvm.
type AteWorkerService struct {
	ateworkerpb.UnimplementedWorkerServer

	// Serializes lifecycle RPCs per actor.
	locks *actorlock.Locks
	// Tracks lifecycle RPCs so shutdown can wait for them.
	inFlight *actorlock.InFlight
	// crashReporter reports actors whose sandbox died. Nil if it could not be
	// set up.
	crashReporter crashReporter
	// bootID is the node's boot ID, recorded with each completed checkpoint so
	// a retry after a reboot does not reuse it.
	bootID string

	// Guards actors and draining against concurrent stats reads.
	actorsMu sync.RWMutex
	// Keyed by actor UID.
	actors map[string]*hostedActor
	// Actors undergoing network cleanup still count against capacity.
	draining  int
	maxActors int
	// procs resizes GOMAXPROCS. Nil if pid1 didn't cap it.
	procs *procScaler

	actorLogger *actorlog.ActorLogger
	tunnel      *atunnel.Tunnel
	// usage writes the usage records. Nil writes none.
	usage *workerstats.UsageEmitter

	// shuttingDown is set once SIGTERM has been received. While true, new
	// workload RPCs are rejected with codes.Unavailable.
	shuttingDown atomic.Bool

	// epoch is the epoch this process registered with. It starts no workload
	// before registering.
	epoch register.Epoch

	// cgroupRoot is where the sandbox's cgroup v2 leaves live: the worker pod's
	// own cgroup scope, which cgroup.Delegate prepares. A field rather
	// than a constant so tests can point GetWorkloadStats at a fixture tree.
	cgroupRoot string

	// throttleMemory is set when sandboxes get memory.high in place of
	// memory.max, with watchMemory killing the ones stuck there.
	throttleMemory bool

	// readSandboxCgroup overrides cgroupstats.Read when set. Only tests set it:
	// it is the seam that lets them interleave a lifecycle transition with the
	// stats handlers' lock-free read, the way containerStatsReader does for the
	// micro-VM runtime. nil means the real read.
	readSandboxCgroup func(dir string) (cgroupstats.Sample, error)

	// terminateDead overrides terminateWorkload for a sandbox that died, when
	// set. Only tests set it: the real teardown needs the tunnel. nil means
	// terminateWorkload.
	terminateDead func(ctx context.Context, actorRef resources.ActorRef, actorUID, runscPath string, actorDirs *ateworkerpb.ActorDirs, containers []*ateworkerpb.Container, sandboxExited bool) error

	// flags holds the watched JSON flag configuration.
	flags    *flagStore
	families actornet.IPFamilies

	// checkpointWrites holds a slot per checkpoint writing its page cache,
	// which memoryReservedBytes budgets for.
	checkpointWrites chan struct{}
	// exitChecks holds a slot per container exit check that runs.
	exitChecks chan struct{}
	borrow     *memborrow.Ledger

	// enableCoreTags indicates whether the host kernel supports core tagging.
	enableCoreTags bool
}

var _ ateworkerpb.WorkerServer = (*AteWorkerService)(nil)

// NewService creates a new AteWorkerService.
func NewService(tunnel *atunnel.Tunnel, actorLogger *actorlog.ActorLogger, maxActors int, flags *flagStore, bootID string, families actornet.IPFamilies) *AteWorkerService {
	s := &AteWorkerService{
		locks:            actorlock.New(),
		inFlight:         actorlock.NewInFlight(),
		actors:           map[string]*hostedActor{},
		maxActors:        maxActors,
		procs:            newProcScaler(),
		tunnel:           tunnel,
		actorLogger:      actorLogger,
		cgroupRoot:       defaultCgroupRoot,
		flags:            flags,
		families:         families,
		checkpointWrites: make(chan struct{}, checkpointWriteSlots),
		exitChecks:       make(chan struct{}, containerExitChecks),
		bootID:           bootID,
		enableCoreTags:   checkCoreTagsSupported(),
	}
	s.borrow = &memborrow.Ledger{Unbooked: s.unbookedMemory}
	return s
}

// beginRPC registers before checking the drain flag so shutdown cannot miss it.
func (s *AteWorkerService) beginRPC(actorUID, name string) (func(), error) {
	release := s.inFlight.Add(actorUID, name)
	if err := s.rejectIfDraining(); err != nil {
		release()
		return nil, err
	}
	return release, nil
}

// rejectIfDraining returns a codes.Unavailable error if ateworker has begun graceful
// shutdown.
func (s *AteWorkerService) rejectIfDraining() error {
	if s.shuttingDown.Load() {
		return apierror.Unavailable("worker draining: not accepting new workloads")
	}
	return nil
}

// gracefulShutdown propagates SIGTERM into the sandbox and waits for the application's
// containers to exit.
func (s *AteWorkerService) gracefulShutdown(ctx context.Context) {
	s.shuttingDown.Store(true)

	// One deadline covers the whole drain. Waiting for the lock and waiting out
	// SIGTERM below both run against it, so the two phases split a single grace
	// period rather than each getting one: an RPC that burns most of the budget
	// leaves the containers only the remainder, and the total stays bounded by
	// workloadGracePeriod however the time falls between them.
	deadline := time.Now().Add(workloadGracePeriod)

	// Let in-flight boots, restores and checkpoints finish before stopping
	// containers. Canceling a boot or restore would crash an actor that has
	// not served yet.
	waitCtx, waitCancel := context.WithDeadline(ctx, deadline)
	defer waitCancel()
	if !s.inFlight.WaitIdle(waitCtx) {
		slog.ErrorContext(ctx, "Giving up waiting for in-flight RPCs during graceful shutdown",
			slog.Any("rpcs", s.inFlight.Names()))
	}
	sessions := s.hostedSessions()

	if len(sessions) == 0 {
		slog.InfoContext(ctx, "No active workload at shutdown; exiting cleanly")
		return
	}

	// The kill below ends every activation still hosted. Read each while its
	// sandbox runs, and write its final record once the containers are gone.
	hosted := s.hostedActors()
	for _, h := range hosted {
		s.readFinal(ctx, h)
	}

	var wg sync.WaitGroup
	for _, session := range sessions {
		for _, name := range session.containers {
			wg.Add(1)
			go func(rcmd containerRuntime, containerName string) {
				defer wg.Done()
				if err := killContainer(ctx, rcmd, containerName, deadline); err != nil {
					slog.WarnContext(ctx, "Failed to kill container during shutdown", slog.String("container", containerName), slog.Any("err", err))
				}
			}(session.rcmd, name)
		}
	}
	wg.Wait()
	for _, h := range hosted {
		s.recordFinal(ctx, h)
	}

	slog.InfoContext(ctx, "Shutting down")
}

// containerKillTimeout bounds the post-SIGKILL wait, so a completely broken
// gVisor cannot hold shutdown open indefinitely. It is deliberately not drawn
// from the grace period: by this point the container has already had its
// allowance and the deadline has passed. A var so tests can shorten it.
var containerKillTimeout = 5 * time.Second

// containerRuntime is the slice of *runsc that stopping and tearing down
// containers needs. Narrowed to an interface so that code can be exercised
// without executing runsc.
type containerRuntime interface {
	cmdKill(ctx context.Context, containerName, signal string) error
	cmdWait(ctx context.Context, containerName string) error
	cmdDelete(ctx context.Context, containerNames ...string) error
}

// killContainer stops a container by sending SIGTERM, waiting until deadline, and
// escalating to SIGKILL if necessary. deadline is the shared drain deadline, so a
// caller that has already spent most of the grace period elsewhere leaves the
// container only what is left of it.
func killContainer(ctx context.Context, rcmd containerRuntime, name string, deadline time.Time) error {
	// Propagate SIGTERM to the application container so it can save state and close connections.
	// If the actor installed no SIGTERM handler it terminates immediately.
	slog.InfoContext(ctx, "Sending SIGTERM to container", slog.String("container", name))
	if err := rcmd.cmdKill(ctx, name, "SIGTERM"); err != nil {
		slog.ErrorContext(ctx, "Failed to propagate SIGTERM to container", slog.String("container", name), slog.Any("err", err))
		return fmt.Errorf("failed to propagate SIGTERM to container %q: %w", name, err)
	}

	done := make(chan error, 1)
	go func() {
		done <- rcmd.cmdWait(ctx, name)
	}()

	sigTermCtx, sigTermCtxCancel := context.WithDeadline(ctx, deadline)
	defer sigTermCtxCancel()

	err := waitContainerStop(sigTermCtx, done)
	if err == nil {
		slog.InfoContext(ctx, "Container exited successfully", slog.String("container", name))
		return nil
	}

	// If the error was not due to context timeout or cancellation, it means the wait command
	// itself failed, so we return the error and do not escalate to SIGKILL. AteWorker shutting down
	// will kill the containers.
	if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled) {
		return fmt.Errorf("wait failed: %w", err)
	}

	// If the parent context was cancelled or exceeded return immediately
	if ctx.Err() != nil {
		return ctx.Err()
	}

	// sigTermCtx hit the drain deadline. Send SIGKILL.
	slog.WarnContext(ctx, "Grace period expired; killing container", slog.String("container", name))
	if err := rcmd.cmdKill(ctx, name, "SIGKILL"); err != nil {
		slog.WarnContext(ctx, "Failed to send SIGKILL to container (it might have already exited)", slog.String("container", name), slog.Any("err", err))
	}

	killCtx, cancel := context.WithTimeout(ctx, containerKillTimeout)
	defer cancel()

	err = waitContainerStop(killCtx, done)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return fmt.Errorf("container %q failed to exit even after SIGKILL: %w", name, err)
		}
		if errors.Is(err, context.Canceled) {
			return err
		}
	}

	slog.InfoContext(ctx, "Container exited after SIGKILL", slog.String("container", name))
	return nil
}

// waitContainerStop waits for container exit or context termination.
func waitContainerStop(ctx context.Context, done <-chan error) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case err := <-done:
		return err
	}
}

func containerNames(containers []*ateworkerpb.Container) []string {
	names := make([]string, 0, len(containers))
	for _, c := range containers {
		names = append(names, c.GetName())
	}
	return names
}

// validateRunscPath ensures we only execute runsc from the actor's own
// sandbox assets dir, where atelet staged it. The dir is derived from the
// actor UID here and the request's sandbox_assets_dir must match it, so a
// request cannot name a root of its own choosing. actorDirs must have passed
// the generated validator.
func validateRunscPath(actorUID string, actorDirs *ateworkerpb.ActorDirs, p string) error {
	root := actorDirs.GetSandboxAssetsDir()
	errs := resources.ValidateSandboxAssetsDir(actorUID, root, field.NewPath("actor_dirs", "sandbox_assets_dir"))
	if len(errs) == 0 {
		errs = resources.ValidateRuntimeAssetPath(root, p, field.NewPath("runsc_path"))
	}
	return resources.ToAPIError(errs)
}

// supportedFidelities are the snapshot fidelities this runtime serves.
var supportedFidelities = []ateworkerpb.SnapshotFidelity{
	ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_VOLUMES,
	ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS,
	ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY,
}

// validateFidelity rejects a checkpoint or restore request whose fidelity
// this runtime cannot serve.
func validateFidelity(fidelity ateworkerpb.SnapshotFidelity) error {
	errs := resources.ValidateSnapshotFidelity(fidelity, supportedFidelities, field.NewPath("fidelity"))
	return resources.ToAPIError(errs)
}

func (s *AteWorkerService) RunWorkload(ctx context.Context, req *ateworkerpb.RunWorkloadRequest) (resp *ateworkerpb.RunWorkloadResponse, retErr error) {
	if err := ateworkervalidation.ValidateRunWorkloadRequest(ctx, req); err != nil {
		return nil, err
	}
	epoch, err := s.epoch.Require()
	if err != nil {
		return nil, err
	}
	if err := validateRunscPath(req.GetActorUid(), req.GetActorDirs(), req.GetRunscPath()); err != nil {
		return nil, err
	}
	if !s.locks.Lock(ctx, req.GetActorUid()) {
		return nil, fmt.Errorf("gave up waiting for the actor's lock: %w", ctx.Err())
	}
	defer s.locks.Unlock(req.GetActorUid())
	release, err := s.beginRPC(req.GetActorUid(), rpcRunWorkload)
	if err != nil {
		return nil, err
	}
	defer release()
	// Kill a leftover sentry before resetting its records, so a failed kill
	// leaves them for TerminateWorkload to delete the sandbox.
	stale := s.lookupActor(req.GetActorUid())
	if err := s.removeStaleSandbox(ctx, req.GetActorUid(), containerNames(req.GetSpec().GetContainers())); err != nil {
		return nil, err
	}
	defer func() {
		if retErr != nil {
			s.releaseStopped(ctx, stale, req.GetActorDirs())
		}
	}()
	if err := resetRunscStateAndPidFileDirs(req.GetActorDirs()); err != nil {
		return nil, err
	}

	if err := s.tunnel.Deactivate(ctx, workerstats.ActorAttributionFromRequest(req)); err != nil {
		return nil, err
	}

	attribution := workerstats.ActorAttributionFromRequest(req)
	s.actorLogger.EmitLifecycleLog(ctx, "Actor starting", attribution)

	// Contract with atelet:
	//
	//   * Correct runsc version is downloaded and placed on disk.
	//   * The OCI bundles of the application containers are set up.

	egress, err := s.tunnel.PrepareEgress(ctx, workerstats.ActorAttributionFromRequest(req), req.GetEgressGateway())
	if err != nil {
		return nil, err
	}
	// Publish attribution before boot so stats can include startup usage.
	hosted, err := s.hostActor(ctx, attribution, req.GetActivationUid(), req.GetActorDirs(), sizing.FromLimits(req.GetResources().GetLimits()).MemoryBytes)
	if err != nil {
		return nil, err
	}
	rcmd := &runsc{
		path:           req.GetRunscPath(),
		actorUID:       req.GetActorUid(),
		actorDirs:      req.GetActorDirs(),
		size:           sizing.FromLimits(req.GetResources().GetLimits()),
		durableVolumes: durableVolumeNames(req.GetSpec()),
		containers:     req.GetSpec().GetContainers(),
		flags:          s.flags,
		enableCoreTags: s.enableCoreTags,
	}
	var containersToDelete []string
	defer func() {
		if retErr != nil {
			if hosted.memory.Killed() {
				retErr = fmt.Errorf("killed for exceeding its memory limit: %w", retErr)
			}
			cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
			defer cancel()
			if err := s.tunnel.Deactivate(cleanupCtx, workerstats.ActorAttributionFromRequest(req)); err != nil {
				slog.WarnContext(cleanupCtx, "Failed to deactivate actor networking after Run failure", slog.Any("err", err))
			}
			stopped, err := s.teardownContainers(cleanupCtx, req.GetActorUid(), req.GetActorDirs(), containerNames(req.GetSpec().GetContainers()), func() error {
				return deleteContainers(cleanupCtx, rcmd, containersToDelete)
			})
			if err != nil {
				slog.WarnContext(cleanupCtx, "Failed to clean up runsc containers after Run failure",
					"actorUID", req.GetActorUid(), "err", err)
			}
			if !stopped {
				retErr = errors.Join(retErr, err)
				s.retryTermination(hosted, req.GetActorDirs(), req.GetSpec().GetContainers())
				return
			}
			if err := s.unhostActor(cleanupCtx, req.GetActorUid()); err != nil {
				slog.WarnContext(cleanupCtx, "Failed to clean up actor network after Run failure", slog.Any("err", err))
			}
		}
	}()
	if err := s.borrow.Wait(ctx); err != nil {
		return nil, err
	}
	// Egress is activated before the sandbox starts, ingress is activated after
	// the wakeup probe (see tunnel.Tunnel.ActivateEgress).
	if err := s.tunnel.ActivateEgress(attribution, egress); err != nil {
		return nil, err
	}
	containersToDelete = append(containersToDelete, ocispec.SandboxID)
	// Attribute the sandbox's runsc CLI output to the actor.
	pw, err := s.actorLogger.StartJSONLogPipe(attribution, ocispec.SandboxID)
	if err != nil {
		return nil, fmt.Errorf("while starting sandbox log pipe: %w", err)
	}
	defer pw.Close()
	if err := rcmd.cmdCreate(ctx, pw, ocispec.SandboxID, nil); err != nil {
		return nil, fmt.Errorf("while creating the sandbox: %w", err)
	}
	s.pinSandbox(ctx, hosted, req.GetActorDirs())
	s.throttleSandboxMemory(ctx, hosted)
	if err := rcmd.cmdStart(ctx, pw, ocispec.SandboxID); err != nil {
		return nil, fmt.Errorf("while starting the sandbox: %w", err)
	}

	// Create and start each application container, each with its own log pipe so
	// every line is tagged with the originating container (ate.actor.container.name).
	// The bundle rootfs is composed here, as an overlay of the node's cached
	// image layers plus the bundle's private upper. atelet runs with no
	// capabilities, so ateworker mounts it, and runsc's gofer resolves the
	// mount in this pod's mount namespace.
	for _, ac := range req.GetSpec().GetContainers() {
		pw, err := s.startContainerLogs(hosted, rcmd, ac.GetName())
		if err != nil {
			return nil, fmt.Errorf("while starting json log pipe for %q: %w", ac.GetName(), err)
		}
		defer pw.Close()
		if err := setupAppRootfs(req.GetActorDirs(), ac.GetName()); err != nil {
			return nil, fmt.Errorf("while composing %q rootfs: %w", ac.GetName(), err)
		}
		containersToDelete = append(containersToDelete, ac.GetName())
		if err := rcmd.cmdCreate(ctx, pw, ac.GetName(), nil); err != nil {
			return nil, fmt.Errorf("while creating %q application container: %w", ac.GetName(), err)
		}
		if err := rcmd.cmdStart(ctx, pw, ac.GetName()); err != nil {
			return nil, fmt.Errorf("while starting %q application container: %w", ac.GetName(), err)
		}
	}

	// Block until every wakeup-probe-enabled container reports 200.
	if err := wakeupprobe.WaitAll(ctx, req.GetSpec().GetContainers(), actornet.ActorVethIP, wakeupprobe.DialFunc(s.sandboxDialer(req.GetActorUid()))); err != nil {
		return nil, fmt.Errorf("while waiting for container wakeup probe: %w", err)
	}
	if err := s.tunnel.ActivateIngress(attribution, s.sandboxDialer(req.GetActorUid())); err != nil {
		return nil, err
	}

	s.actorLogger.EmitLifecycleLog(ctx, "Actor started", attribution)
	s.setSession(req.GetActorUid(), &workloadSession{rcmd: rcmd, containers: containerNames(req.GetSpec().GetContainers())})
	s.recordInitial(ctx, hosted)
	s.watchSandbox(ctx, hosted, req.GetRunscPath(), req.GetActorDirs(), req.GetSpec().GetContainers())

	return &ateworkerpb.RunWorkloadResponse{WorkerEpoch: epoch}, nil
}

// Allow checkpointing even if the pod is shutting down. This will allow actors
// (or the harness) to suspend on shutdown.
func (s *AteWorkerService) CheckpointWorkload(ctx context.Context, req *ateworkerpb.CheckpointWorkloadRequest) (_ *ateworkerpb.CheckpointWorkloadResponse, err error) {
	if err := ateworkervalidation.ValidateCheckpointWorkloadRequest(ctx, req); err != nil {
		return nil, err
	}
	// Taken before the lock, so prep covers the wait for it.
	tStart := time.Now()
	if err := validateFidelity(req.GetFidelity()); err != nil {
		return nil, err
	}
	if err := validateRunscPath(req.GetActorUid(), req.GetActorDirs(), req.GetRunscPath()); err != nil {
		return nil, err
	}
	if !s.locks.Lock(ctx, req.GetActorUid()) {
		return nil, fmt.Errorf("gave up waiting for the actor's lock: %w", ctx.Err())
	}
	defer s.locks.Unlock(req.GetActorUid())

	hosted := s.lookupActor(req.GetActorUid())
	if hosted == nil || hosted.checkpointed {
		if resp := ateworker.ReuseCheckpoint(req.GetActorDirs().GetCheckpointDir(), s.bootID, req.GetFidelity()); resp != nil {
			slog.InfoContext(ctx, "Reusing completed checkpoint from previous attempt", slog.String("actorUID", req.GetActorUid()))
			return resp, nil
		}
	}
	if hosted != nil && hosted.stopping.Load() {
		return nil, apierror.FailedPrecondition("actor is stopping and has no reusable checkpoint")
	}

	ctx, cancel := ateworker.CheckpointContext(ctx)
	defer cancel()
	defer s.inFlight.Add(req.GetActorUid(), rpcCheckpointWorkload)()

	// Per-phase timing, recorded on the way out so a failed checkpoint still
	// reports the phases it completed, and the failing step its elapsed time.
	attribution := workerstats.ActorAttributionFromRequest(req)
	fidelity := req.GetFidelity()
	var timing checkpointTiming
	tLast := tStart
	defer func() {
		timing.total = time.Since(tStart)
		phaselog.LogSnapshotPhases(ctx, "Checkpoint timing breakdown", attribution, fidelity,
			phaselog.CheckpointDurationKey, err, timing.phases())
	}()

	if err := s.tunnel.Deactivate(ctx, attribution); err != nil {
		return nil, err
	}

	s.actorLogger.EmitLifecycleLog(ctx, "Actor checkpointing", attribution)
	// Read before the snapshot: a checkpoint stops the sandbox, and its
	// cgroup with it. The final record waits for the teardown.
	if hosted != nil {
		s.readFinal(ctx, hosted)
	}

	// Contract with atelet:
	//
	//   * After we exit, atelet will upload checkpoint to GCS
	//   * After we exit, atelet will tear down OCI bundles and reset the actor directory.

	// Checkpoint only saves state; no sizing is applied, so size is left zero.
	rcmd := &runsc{
		path:           req.GetRunscPath(),
		actorUID:       req.GetActorUid(),
		actorDirs:      req.GetActorDirs(),
		flags:          s.flags,
		enableCoreTags: s.enableCoreTags,
	}

	checkpointPath := req.GetActorDirs().GetCheckpointDir()
	// Clear any partial files from a previous failed attempt.
	if err := os.RemoveAll(checkpointPath); err != nil {
		return nil, fmt.Errorf("while clearing checkpoint directory: %w", err)
	}
	err = os.MkdirAll(checkpointPath, 0o700)
	timing.prep = lap(&tLast)
	if err != nil {
		return nil, fmt.Errorf("while creating checkpoint directory: %w", err)
	}

	containers := req.GetSpec().GetContainers()
	durablePaths := durableFSCheckpointPaths(containers)
	var sandboxExited bool

	// Retain the actor until cleanup succeeds, even if the snapshot is ready.
	terminate := func() error {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()
		err := s.terminateWorkload(cleanupCtx, attribution.Ref, attribution.UID, req.GetRunscPath(), req.GetActorDirs(), containers, sandboxExited)
		if err != nil {
			slog.WarnContext(cleanupCtx, "failed to terminate workload after checkpoint",
				slog.String("actor", attribution.Ref.String()),
				slog.String("actorUID", attribution.UID),
				slog.Any("err", err))
			if hosted != nil && s.lookupActor(attribution.UID) == hosted {
				s.retryTermination(hosted, req.GetActorDirs(), containers)
			}
		}
		timing.teardown = lap(&tLast)
		s.recordFinalIfEnded(cleanupCtx, hosted)
		return err
	}

	fsPaths := slices.Concat(rootfsFSCheckpointPaths(containers), durablePaths)
	var sandbox *sandboxProcess
	if hosted != nil {
		sandbox = hosted.sandbox
	}
	if sandbox == nil {
		// never pinned: fall back to the pidfile, still better than
		// cleaning up before the sandbox exits
		var err error
		if sandbox, err = openSandboxProcess(req.GetActorDirs()); err != nil {
			slog.WarnContext(ctx, "Cannot watch the sandbox exit after checkpoint", slog.Any("err", err))
		} else {
			defer sandbox.Close()
		}
	}
	var checkpointFn func(context.Context) error
	switch fidelity {
	case ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_VOLUMES:
		if len(durablePaths) == 0 {
			return nil, fmt.Errorf("no durable-dir volumes found for VOLUMES snapshot")
		}
		checkpointFn = func(ctx context.Context) error {
			// Set before the checkpoint stops the sandbox, as for MEMORY.
			if hosted != nil {
				hosted.stopping.Store(true)
			}
			err := rcmd.cmdFsCheckpoint(ctx, ocispec.SandboxID, checkpointPath, durablePaths)
			if err != nil {
				if hosted != nil {
					hosted.stopping.Store(false)
				}
				timing.fsCheckpoint = lap(&tLast)
				return fmt.Errorf("while checkpointing durable-dir volumes: %w", err)
			}
			sandboxExited = waitSandboxExited(ctx, sandbox)
			timing.fsCheckpoint = lap(&tLast)
			return nil
		}
	case ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS:
		checkpointFn = func(ctx context.Context) error {
			// Set before the checkpoint stops the sandbox, as for MEMORY.
			if hosted != nil {
				hosted.stopping.Store(true)
			}
			err := rcmd.cmdFsCheckpoint(ctx, ocispec.SandboxID, checkpointPath, fsPaths)
			if err != nil {
				if hosted != nil {
					hosted.stopping.Store(false)
				}
				timing.fsCheckpoint = lap(&tLast)
				return fmt.Errorf("while checkpointing container filesystems: %w", err)
			}
			sandboxExited = waitSandboxExited(ctx, sandbox)
			timing.fsCheckpoint = lap(&tLast)
			return nil
		}
	case ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY:
		// Checkpoint the sandbox, splitting container rootfs overlays into the
		// rootfs bundle and durable-dir volumes into <checkpointPath>/fs when
		// present.
		checkpointFn = func(ctx context.Context) error {
			if hosted != nil {
				hosted.stopping.Store(true)
			}
			err := rcmd.cmdCheckpoint(ctx, ocispec.SandboxID, checkpointPath, fsPaths)
			if err != nil {
				// the actor may stay RUNNING, so its sandbox dying is a crash
				// again, including if this checkpoint stopped it
				if hosted != nil {
					hosted.stopping.Store(false)
				}
				timing.checkpoint = lap(&tLast)
				return fmt.Errorf("while checkpointing the sandbox: %w", err)
			}
			sandboxExited = waitSandboxExited(ctx, sandbox)
			timing.checkpoint = lap(&tLast)
			return nil
		}
	default:
		return nil, fmt.Errorf("unsupported snapshot fidelity: %v", fidelity)
	}
	if s.checkpointWrites != nil {
		select {
		case s.checkpointWrites <- struct{}{}:
		case <-ctx.Done():
			return nil, fmt.Errorf("while waiting to checkpoint: %w", ctx.Err())
		}
	}
	// the sentry leaves its sandbox leaf for the checkpoint cgroup
	var memoryLimit uint64
	if hosted != nil {
		memoryLimit = hosted.memory.Pause()
	}
	cacheHigh, borrowed := s.checkpointCacheLimit(hosted, req.GetActorUid())
	err = checkpointIsolated(ctx, s.cgroupRoot, req.GetActorUid(), cacheHigh, req.GetActorDirs(), checkpointFn, terminate)
	if s.checkpointWrites != nil {
		<-s.checkpointWrites
	}
	if err != nil {
		if hosted != nil {
			hosted.memory.Resume(memoryLimit)
		}
		s.borrow.Return(borrowed)
		return nil, err
	}
	if hosted != nil {
		hosted.checkpointed = true
	}

	// Report exactly the files runsc wrote so atelet ships precisely this set
	// (checkpoint.img and its page files, plus the fs/ and rootfs/ bundle files),
	// rather than a hardcoded list.
	snapshotFiles, err := listSnapshotFiles(checkpointPath)
	if err != nil {
		s.borrow.Return(borrowed)
		return nil, fmt.Errorf("while listing checkpoint files: %w", err)
	}
	// the borrowed page cache is returned once it is clean, and reclaimable
	written := make([]string, len(snapshotFiles))
	for i, f := range snapshotFiles {
		written[i] = filepath.Join(checkpointPath, f)
	}
	if err := snapshotcache.StartWriteback(written, s.checkpointFlush(cacheHigh, borrowed), func() { s.borrow.Return(borrowed) }); err != nil {
		s.borrow.Return(borrowed)
		slog.WarnContext(ctx, "Failed to start checkpoint writeback", slog.String("actorUID", req.GetActorUid()), slog.Any("err", err))
	}
	durableFiles := durableSnapshotFiles(snapshotFiles)

	s.actorLogger.EmitLifecycleLog(ctx, "Actor checkpointed", attribution)

	resp := &ateworkerpb.CheckpointWorkloadResponse{SnapshotFiles: snapshotFiles, DataSnapshotFiles: durableFiles}
	if err := ateworker.RecordCheckpoint(checkpointPath, s.bootID, fidelity, resp); err != nil {
		slog.WarnContext(ctx, "Failed to record checkpoint completion marker", slog.String("actorUID", req.GetActorUid()), slog.Any("err", err))
	}
	return resp, nil
}

// waitSandboxExited reports whether the checkpointed sandbox has exited.
func waitSandboxExited(ctx context.Context, sandbox *sandboxProcess) bool {
	if sandbox == nil {
		return false
	}
	if err := sandbox.waitExited(ctx, sandboxExitTimeout); err != nil {
		slog.WarnContext(ctx, "Sandbox did not exit after checkpoint", slog.Any("err", err))
		return false
	}
	return true
}

// listSnapshotFiles returns the (relative) names of regular files directly under
// dir, dir/fs, and dir/rootfs, which atelet ships to object storage as the
// snapshot.
func listSnapshotFiles(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var files []string
	for _, e := range entries {
		if e.Type().IsRegular() {
			files = append(files, e.Name())
		}
	}
	for _, sub := range []string{resources.FSCheckpointSubdir, resources.RootfsCheckpointSubdir} {
		subEntries, err := os.ReadDir(filepath.Join(dir, sub))
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
		for _, e := range subEntries {
			if e.Type().IsRegular() {
				files = append(files, filepath.Join(sub, e.Name()))
			}
		}
	}
	sort.Strings(files)
	return files, nil
}

// stopContainers stops the actor's application containers. The sandbox is left
// running: cleanupContainers deletes the others through it before deleting it
// last. runsc kill does not apply to a sandbox with no root container.
func stopContainers(ctx context.Context, rcmd containerRuntime, containers []*ateworkerpb.Container) {
	for _, ctr := range containers {
		_ = rcmd.cmdKill(ctx, ctr.GetName(), "SIGKILL")
		_ = rcmd.cmdWait(ctx, ctr.GetName())
	}
}

func cleanupContainers(ctx context.Context, rcmd containerRuntime, containers []*ateworkerpb.Container) error {
	// Application containers first, the sandbox last.
	names := make([]string, 0, len(containers)+1)
	for _, ctr := range containers {
		names = append(names, ctr.GetName())
	}
	names = append(names, ocispec.SandboxID)

	if err := rcmd.cmdDelete(ctx, names...); err != nil {
		return fmt.Errorf("while deleting containers %q: %w", names, err)
	}

	return nil
}

const (
	cleanupRetryInterval = time.Second
	cleanupRetryBudget   = 10 * time.Minute
)

// retryTermination only cleans resources in this worker's namespaces.
// Shared runtime files may already belong to a newer execution on another worker.
func (s *AteWorkerService) retryTermination(hosted *hostedActor, actorDirs *ateworkerpb.ActorDirs, containers []*ateworkerpb.Container) {
	hosted.cleanupOnce.Do(func() {
		ctx, cancel := context.WithTimeout(hosted.ctx, cleanupRetryBudget)
		go func() {
			defer cancel()
			uid := hosted.attribution.UID
			wait.UntilWithContext(ctx, func(ctx context.Context) {
				if !s.locks.Lock(ctx, uid) {
					return
				}
				defer s.locks.Unlock(uid)
				if ctx.Err() != nil || s.lookupActor(uid) != hosted {
					return
				}
				// An attempt already running finishes under its own cleanup timeouts.
				cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
				defer cancel()
				if err := s.killSandbox(cleanupCtx, uid, containerNames(containers)); err != nil {
					slog.WarnContext(cleanupCtx, "Failed to retry actor cleanup", slog.String("actorUID", uid), slog.Any("err", err))
					return
				}
				// The sandbox has stopped, so a failed unmount does not keep its slot.
				if err := detachActorMounts(actorDirs); err != nil {
					slog.WarnContext(cleanupCtx, "Failed to unmount actor runtime", slog.String("actorUID", uid), slog.Any("err", err))
				}
				if err := s.unhostActor(cleanupCtx, uid); err != nil {
					slog.WarnContext(cleanupCtx, "Failed to clean up actor network", slog.String("actorUID", uid), slog.Any("err", err))
				}
				if hosted.session != nil {
					s.recordFinalIfEnded(cleanupCtx, hosted)
				}
			}, cleanupRetryInterval)
			if errors.Is(ctx.Err(), context.DeadlineExceeded) && s.lookupActor(uid) == hosted {
				slog.ErrorContext(ctx, "Actor cleanup retry budget exhausted", slog.String("actorUID", uid), slog.Duration("retryBudget", cleanupRetryBudget))
			}
		}()
	})
}

func (s *AteWorkerService) RestoreWorkload(ctx context.Context, req *ateworkerpb.RestoreWorkloadRequest) (resp *ateworkerpb.RestoreWorkloadResponse, retErr error) {
	if err := ateworkervalidation.ValidateRestoreWorkloadRequest(ctx, req); err != nil {
		return nil, err
	}
	epoch, err := s.epoch.Require()
	if err != nil {
		return nil, err
	}
	// Taken before the lock, so prep covers the wait for it.
	tStart := time.Now()
	if err := validateFidelity(req.GetFidelity()); err != nil {
		return nil, err
	}
	if err := validateRunscPath(req.GetActorUid(), req.GetActorDirs(), req.GetRunscPath()); err != nil {
		return nil, err
	}
	if !s.locks.Lock(ctx, req.GetActorUid()) {
		return nil, fmt.Errorf("gave up waiting for the actor's lock: %w", ctx.Err())
	}
	defer s.locks.Unlock(req.GetActorUid())

	// Per-phase timing, recorded on the way out so a failed restore still
	// reports the phases it completed, and the failing step its elapsed time.
	// Registered ahead of the failure cleanup below, so on failure the total
	// includes that cleanup; the record is marked by error.type either way.
	attribution := workerstats.ActorAttributionFromRequest(req)
	fidelity := req.GetFidelity()
	containers := req.GetSpec().GetContainers()
	var timing restoreTiming
	tLast := tStart
	defer func() {
		timing.total = time.Since(tStart)
		attrs := phaselog.SnapshotPhaseAttrs(attribution, fidelity, phaselog.RestoreDurationKey, retErr, timing.phases())
		attrs = append(attrs, slog.Int(containerCountKey, len(containers)))
		slog.LogAttrs(ctx, slog.LevelInfo, "Restore timing breakdown", attrs...)
	}()

	release, err := s.beginRPC(req.GetActorUid(), rpcRestoreWorkload)
	if err != nil {
		return nil, err
	}
	defer release()
	// Same order as RunWorkload.
	stale := s.lookupActor(req.GetActorUid())
	if err := s.removeStaleSandbox(ctx, req.GetActorUid(), containerNames(containers)); err != nil {
		return nil, err
	}
	defer func() {
		if retErr != nil {
			s.releaseStopped(ctx, stale, req.GetActorDirs())
		}
	}()
	if err := resetRunscStateAndPidFileDirs(req.GetActorDirs()); err != nil {
		return nil, err
	}

	err = s.tunnel.Deactivate(ctx, attribution)
	timing.prep = lap(&tLast)
	if err != nil {
		return nil, err
	}

	s.actorLogger.EmitLifecycleLog(ctx, "Actor restoring", attribution)

	// Contract with atelet:
	//
	//   * Correct runsc version is downloaded and placed on disk.
	//   * The OCI bundles of the application containers are set up.
	//   * Checkpoint downloaded and placed on disk

	egress, err := s.tunnel.PrepareEgress(ctx, attribution, req.GetEgressGateway())
	timing.egressPrepare = lap(&tLast)
	if err != nil {
		return nil, err
	}
	hosted, err := s.hostActor(ctx, attribution, req.GetActivationUid(), req.GetActorDirs(), sizing.FromLimits(req.GetResources().GetLimits()).MemoryBytes)
	timing.netSetup = lap(&tLast)
	if err != nil {
		return nil, err
	}
	rcmd := &runsc{
		path:           req.GetRunscPath(),
		actorUID:       req.GetActorUid(),
		actorDirs:      req.GetActorDirs(),
		size:           sizing.FromLimits(req.GetResources().GetLimits()),
		durableVolumes: durableVolumeNames(req.GetSpec()),
		containers:     req.GetSpec().GetContainers(),
		flags:          s.flags,
		enableCoreTags: s.enableCoreTags,
	}
	var containersToDelete []string
	defer func() {
		if retErr != nil {
			if hosted.memory.Killed() {
				retErr = fmt.Errorf("killed for exceeding its memory limit: %w", retErr)
			}
			cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
			defer cancel()
			if err := s.tunnel.Deactivate(cleanupCtx, attribution); err != nil {
				slog.WarnContext(cleanupCtx, "Failed to deactivate actor networking after Restore failure", slog.Any("err", err))
			}
			stopped, err := s.teardownContainers(cleanupCtx, req.GetActorUid(), req.GetActorDirs(), containerNames(containers), func() error {
				return deleteContainers(cleanupCtx, rcmd, containersToDelete)
			})
			if err != nil {
				slog.WarnContext(cleanupCtx, "Failed to clean up runsc containers after Restore failure",
					"actorUID", req.GetActorUid(), "err", err)
			}
			if !stopped {
				retErr = errors.Join(retErr, err)
				s.retryTermination(hosted, req.GetActorDirs(), containers)
				return
			}
			if err := s.unhostActor(cleanupCtx, req.GetActorUid()); err != nil {
				slog.WarnContext(cleanupCtx, "Failed to clean up actor network after Restore failure", slog.Any("err", err))
			}
		}
	}()
	if err := s.borrow.Wait(ctx); err != nil {
		return nil, err
	}
	err = s.tunnel.ActivateEgress(attribution, egress)
	timing.activate = lap(&tLast)
	if err != nil {
		return nil, err
	}
	checkpointDir := req.GetActorDirs().GetRestoreDir()
	restoreArgs, err := fsRestoreArgs(checkpointDir, fidelity)
	if err != nil {
		return nil, err
	}

	// Attribute the sandbox's runsc CLI output to the actor.
	pw, err := s.actorLogger.StartJSONLogPipe(attribution, ocispec.SandboxID)
	if err != nil {
		return nil, fmt.Errorf("while starting sandbox log pipe: %w", err)
	}
	defer pw.Close()
	switch fidelity {
	case ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_VOLUMES, ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS:
		// Create and start the sandbox (cold boot with filesystem checkpoint bundles restored)
		containersToDelete = append(containersToDelete, ocispec.SandboxID)
		err := rcmd.cmdCreate(ctx, pw, ocispec.SandboxID, restoreArgs)
		timing.sandboxCreate = lap(&tLast)
		if err != nil {
			return nil, fmt.Errorf("while creating the sandbox: %w", err)
		}
		s.pinSandbox(ctx, hosted, req.GetActorDirs())
		s.throttleSandboxMemory(ctx, hosted)
		err = rcmd.cmdStart(ctx, pw, ocispec.SandboxID)
		timing.sandboxRestore = lap(&tLast)
		if err != nil {
			return nil, fmt.Errorf("while starting the sandbox: %w", err)
		}
	case ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY:
		// Create and restore the sandbox (restores process state and filesystem checkpoint bundles)
		containersToDelete = append(containersToDelete, ocispec.SandboxID)
		err := rcmd.cmdCreate(ctx, pw, ocispec.SandboxID, restoreArgs)
		timing.sandboxCreate = lap(&tLast)
		if err != nil {
			return nil, fmt.Errorf("while creating the sandbox: %w", err)
		}
		s.pinSandbox(ctx, hosted, req.GetActorDirs())
		s.throttleSandboxMemory(ctx, hosted)
		err = rcmd.cmdRestore(ctx, pw, ocispec.SandboxID, checkpointDir)
		timing.sandboxRestore = lap(&tLast)
		if err != nil {
			return nil, fmt.Errorf("while restoring the sandbox: %w", err)
		}
	}

	// Create and restore each application container, each with its own log pipe so
	// every line is tagged with the originating container (ate.actor.container.name).
	// app_create includes starting that pipe.
	for _, ac := range containers {
		pw, err := s.startContainerLogs(hosted, rcmd, ac.GetName())
		timing.appCreate += lap(&tLast)
		if err != nil {
			return nil, fmt.Errorf("while starting json log pipe for %q: %w", ac.GetName(), err)
		}
		defer pw.Close()
		err = setupAppRootfs(req.GetActorDirs(), ac.GetName())
		timing.appRootfs += lap(&tLast)
		if err != nil {
			return nil, fmt.Errorf("while composing %q rootfs: %w", ac.GetName(), err)
		}
		containersToDelete = append(containersToDelete, ac.GetName())
		err = rcmd.cmdCreate(ctx, pw, ac.GetName(), nil)
		timing.appCreate += lap(&tLast)
		if err != nil {
			return nil, fmt.Errorf("while creating %q application container: %w", ac.GetName(), err)
		}
		switch fidelity {
		case ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_VOLUMES, ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS:
			err = rcmd.cmdStart(ctx, pw, ac.GetName())
			timing.appRestore += lap(&tLast)
			if err != nil {
				return nil, fmt.Errorf("while starting %q application container: %w", ac.GetName(), err)
			}
		case ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY:
			err = rcmd.cmdRestore(ctx, pw, ac.GetName(), checkpointDir)
			timing.appRestore += lap(&tLast)
			if err != nil {
				return nil, fmt.Errorf("while restoring %q application container: %w", ac.GetName(), err)
			}
		}
	}

	// Block until every wakeup-probe-enabled container reports 200.
	err = wakeupprobe.WaitAll(ctx, containers, actornet.ActorVethIP, wakeupprobe.DialFunc(s.sandboxDialer(req.GetActorUid())))
	timing.wakeupProbe = lap(&tLast)
	if err != nil {
		return nil, fmt.Errorf("while waiting for container wakeup probe: %w", err)
	}
	err = s.tunnel.ActivateIngress(attribution, s.sandboxDialer(req.GetActorUid()))
	timing.activate += lap(&tLast)
	if err != nil {
		return nil, err
	}
	dropActorCheckpointCacheAsync(hosted.ctx, req.GetActorUid(), checkpointDir, req.GetPreserveRestoreDir(), func(waitCtx context.Context) error {
		if fidelity == ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY {
			if err := rcmd.cmdWaitRestore(waitCtx, ocispec.SandboxID); err != nil {
				return err
			}
		}
		if len(restoreArgs) > 0 {
			for _, ctr := range fsRestoreContainers(fidelity, containers) {
				if err := rcmd.cmdWaitFSRestore(waitCtx, ctr); err != nil {
					return err
				}
			}
		}
		return nil
	})

	s.actorLogger.EmitLifecycleLog(ctx, "Actor restored", attribution)
	s.setSession(req.GetActorUid(), &workloadSession{rcmd: rcmd, containers: containerNames(containers)})
	s.recordInitial(ctx, hosted)
	s.watchSandbox(ctx, hosted, req.GetRunscPath(), req.GetActorDirs(), containers)

	return &ateworkerpb.RestoreWorkloadResponse{WorkerEpoch: epoch}, nil
}

func (s *AteWorkerService) TerminateWorkload(ctx context.Context, req *ateworkerpb.TerminateWorkloadRequest) (*ateworkerpb.TerminateWorkloadResponse, error) {
	if err := ateworkervalidation.ValidateTerminateWorkloadRequest(ctx, req); err != nil {
		return nil, err
	}
	if err := validateRunscPath(req.GetActorUid(), req.GetActorDirs(), req.GetRunscPath()); err != nil {
		return nil, err
	}
	if !s.locks.Lock(ctx, req.GetActorUid()) {
		return nil, fmt.Errorf("gave up waiting for the actor's lock: %w", ctx.Err())
	}
	defer s.locks.Unlock(req.GetActorUid())

	attribution := workerstats.ActorAttributionFromRequest(req)

	err := s.endActivation(ctx, s.lookupActor(attribution.UID), s.readFinal, func() error {
		return s.terminateWorkload(ctx, attribution.Ref, attribution.UID, req.GetRunscPath(), req.GetActorDirs(), req.GetSpec().GetContainers(), false)
	})
	if err != nil {
		return nil, fmt.Errorf("failed to terminate workload: %w", err)
	}

	s.actorLogger.EmitLifecycleLog(ctx, "Actor terminated", attribution)

	return &ateworkerpb.TerminateWorkloadResponse{}, nil
}

func (s *AteWorkerService) terminateWorkload(ctx context.Context, actorRef resources.ActorRef, actorUID, runscPath string, actorDirs *ateworkerpb.ActorDirs, containers []*ateworkerpb.Container, sandboxExited bool) error {
	if hosted := s.lookupActor(actorUID); hosted != nil {
		hosted.stopping.Store(true)
	}
	var errs []error
	if err := s.tunnel.Deactivate(ctx, resources.ActorAttribution{Ref: actorRef, UID: actorUID}); err != nil {
		errs = append(errs, fmt.Errorf("while deactivating actor networking: %w", err))
	}

	rcmd := &runsc{
		path:           runscPath,
		actorUID:       actorUID,
		actorDirs:      actorDirs,
		flags:          s.flags,
		enableCoreTags: s.enableCoreTags,
	}

	// Detached from the caller: a deadline mid-`runsc delete` would leave the
	// container without its record and the actor unrecoverable.
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	stopped, err := s.teardownContainers(cleanupCtx, actorUID, actorDirs, containerNames(containers), func() error {
		return terminateContainers(cleanupCtx, rcmd, containers, sandboxExited)
	})
	if err != nil {
		errs = append(errs, fmt.Errorf("while cleaning up runsc containers: %w", err))
	}
	if !stopped {
		return errors.Join(errs...)
	}

	if err := s.unhostActor(ctx, actorUID); err != nil {
		errs = append(errs, fmt.Errorf("while cleaning up actor network: %w", err))
	}

	return errors.Join(errs...)
}

func terminateContainers(ctx context.Context, rcmd containerRuntime, containers []*ateworkerpb.Container, sandboxExited bool) error {
	// Stop any live containers before their bundles can be removed.
	if !sandboxExited {
		stopContainers(ctx, rcmd, containers)
	}
	return cleanupContainers(ctx, rcmd, containers)
}

// deleteContainers deletes the given runsc containers, last first, and
// returns every failure.
func deleteContainers(ctx context.Context, rcmd containerRuntime, containers []string) error {
	var errs []error
	for _, container := range slices.Backward(containers) {
		if err := rcmd.cmdDelete(ctx, container); err != nil {
			errs = append(errs, fmt.Errorf("while deleting %q container: %w", container, err))
		}
	}
	return errors.Join(errs...)
}

// teardownContainers verifies execution has stopped before releasing runtime
// state. runsc delete can succeed after a failed delete erased its records.
// stopped reports whether the worker can release the actor's slot.
func (s *AteWorkerService) teardownContainers(ctx context.Context, actorUID string, actorDirs *ateworkerpb.ActorDirs, containers []string, del func() error) (stopped bool, err error) {
	if hosted := s.lookupActor(actorUID); hosted != nil {
		hosted.stopping.Store(true)
	}
	err = del()
	if err != nil {
		slog.WarnContext(ctx, "Failed to delete runsc containers, killing the sandbox",
			slog.String("actorUID", actorUID), slog.Any("err", err))
	}
	// A hung delete can use up ctx, and the kills still need to run.
	if killErr := s.killSandbox(context.WithoutCancel(ctx), actorUID, containers); killErr != nil {
		return false, errors.Join(err, killErr)
	}
	return true, releaseContainers(actorDirs)
}

// killSandbox kills the sentry and removes the cgroup leaves of the sandbox
// and of the application containers, which runsc delete would have removed.
func (s *AteWorkerService) killSandbox(ctx context.Context, actorUID string, containers []string) error {
	hosted := s.lookupActor(actorUID)
	if hosted != nil {
		hosted.stopping.Store(true)
	}
	// During a checkpoint the sentry sits in the checkpoint cgroup.
	var errs []error
	if err := s.removeExecutionLeaf(ctx, checkpointCgroupDir(s.cgroupRoot, actorUID)); err != nil {
		errs = append(errs, err)
	}
	for _, name := range slices.Concat([]string{sandboxCgroupContainer}, containers) {
		if err := s.removeExecutionLeaf(ctx, s.containerLeaf(actorUID, name)); err != nil {
			errs = append(errs, err)
		}
	}
	if len(errs) == 0 && hosted != nil && hosted.sandbox != nil {
		// cgroup.events can report empty before the pidfd becomes readable.
		return hosted.sandbox.waitExited(ctx, cleanupSandboxExitTimeout)
	}
	return errors.Join(errs...)
}

// releaseContainers resets runsc's state and pid file dirs, since the actor
// may resume on another worker and this one may never see another Run or
// Restore for it. It detaches the rootfs overlays, which otherwise stay
// mounted in this namespace until atelet removes the bundle dir.
func releaseContainers(actorDirs *ateworkerpb.ActorDirs) error {
	var errs []error
	if err := resetRunscStateAndPidFileDirs(actorDirs); err != nil {
		errs = append(errs, fmt.Errorf("while resetting runsc state and pid file dirs: %w", err))
	}
	if err := imagecache.UnmountBundlesUnder(actorDirs.GetOciBundleDir()); err != nil {
		errs = append(errs, fmt.Errorf("while unmounting bundle rootfs overlays: %w", err))
	}
	return errors.Join(errs...)
}
