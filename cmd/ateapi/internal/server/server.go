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

// Package server builds ate-api's gRPC server and the background work it
// depends on. ate-api's main and the functional-test harness both build the
// server here, so the tests run what production runs. Only main calls
// controlapi.RegisterActorCrashes, because it sets a package global that the
// harness's parallel servers would race on.
package server

import (
	"context"
	"fmt"
	"time"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/api/objectstore/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/apiauthn"
	"go.ate.dev/substrate/cmd/ateapi/internal/authz"
	"go.ate.dev/substrate/cmd/ateapi/internal/controlapi"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/cmd/ateapi/internal/workercache"
	"go.ate.dev/substrate/cmd/ateapi/internal/workerservice"
	"go.ate.dev/substrate/internal/ateinterceptors"
	"go.ate.dev/substrate/internal/cachesync"
	"go.ate.dev/substrate/internal/localca"
	"go.ate.dev/substrate/internal/localjwtauthority"
	"go.ate.dev/substrate/internal/preview"
	"go.ate.dev/substrate/internal/volume"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel/metric"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/reflection"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
)

// maxRPCDeadline is the max deadline for all RPC methods exposed by this server.
const maxRPCDeadline = 10 * time.Minute

// callerDetachedMethods are the actor lifecycle RPCs. Each commits a
// transitional state (RESUMING, SUSPENDING, REVERTING or DELETING) and then
// calls atelet. A call that stopped there with its caller would leave the actor
// in that state, with its worker, until a later call.
var callerDetachedMethods = map[string]bool{
	ateapi.Control_ResumeActor_FullMethodName:  true,
	ateapi.Control_SuspendActor_FullMethodName: true,
	ateapi.Control_RevertActor_FullMethodName:  true,
	ateapi.Control_DeleteActor_FullMethodName:  true,
}

// detachCallerUnaryInterceptor runs the handlers of callerDetachedMethods
// without the caller's cancellation and deadline. Their context ends at
// maxRPCDeadline, the longest a caller can wait for one, or when stop ends.
// In-process callers, such as the ActorTemplateReconciler, do not pass through
// it and keep their own context.
func detachCallerUnaryInterceptor(stop context.Context) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if !callerDetachedMethods[info.FullMethod] {
			return handler(ctx, req)
		}
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), maxRPCDeadline)
		defer cancel()
		stopAfter := context.AfterFunc(stop, cancel)
		defer stopAfter()
		return handler(ctx, req)
	}
}

// cacheSyncTimeout bounds the startup wait for required Kubernetes caches.
const cacheSyncTimeout = time.Minute

// Config is what the server takes from its environment.
type Config struct {
	Store store.Interface
	// KubeClient is the clientset for built-in Kubernetes resources, such as
	// atelet pods.
	KubeClient kubernetes.Interface

	// AteletNamespace is where the atelet pods run.
	AteletNamespace string
	// AteletSPIFFEID is the identity atelet presents, both on its serving
	// certificate and on the client certificate it calls WorkerService with.
	AteletSPIFFEID string
	// AteletClientCredBundle and PodIdentityCACerts configure the mTLS ate-api
	// dials atelet with.
	AteletClientCredBundle string
	PodIdentityCACerts     string
	// AteletDialerOptions customize how atelet is dialed.
	AteletDialerOptions []controlapi.DialerOption

	ServerCreds credentials.TransportCredentials
	Authn       apiauthn.ServerConfig
	Authorizer  *authz.Authorizer

	ObjectStorePlugin objectstore.ControlProviderClient
	SnapshotLocation  string

	ActorJWTIssuer      string
	ActorJWTAuthorities localjwtauthority.Pool
	ActorIDCAs          localca.Pool

	DefaultEgressGatewayAddress string
	TemplateResyncInterval      time.Duration
	TemplateReconcilerWorkers   int
	IncludeErrorDebugInfo       bool
	PreviewGates                *preview.Gates

	Meter metric.Meter
}

// Server is ate-api's control plane server.
type Server struct {
	GRPC *grpc.Server

	// stopDetached cancels the context of the handlers that
	// detachCallerUnaryInterceptor keeps running after their callers.
	stopDetached context.CancelFunc

	controlSrv                 *controlapi.RPCService
	templateReconciler         *controlapi.ActorTemplateReconciler
	workerAssignmentReconciler *controlapi.WorkerAssignmentReconciler
}

// New builds the server. It starts the worker cache and the informers, which
// run until ctx ends. startupCtx bounds how long startup may wait for sync.
// Caller must start the reconcilers with StartReconcilers and serve with GRPC.
func New(ctx, startupCtx context.Context, cfg Config) (*Server, error) {
	if err := apiauthn.ValidateServerConfig(cfg.Authn); err != nil {
		return nil, fmt.Errorf("invalid auth config: %w", err)
	}
	if cfg.PreviewGates == nil {
		return nil, fmt.Errorf("PreviewGates must be set")
	}

	workerCache := workercache.New(cfg.Store, 5*time.Minute)
	if err := workerCache.Start(ctx); err != nil {
		return nil, fmt.Errorf("seeding the worker cache: %w", err)
	}

	ateletPodInformerFactory, ateletPodInformer := controlapi.AteletInformer(cfg.KubeClient, cfg.AteletNamespace)

	ateletPodInformerFactory.Start(ctx.Done())

	if err := cachesync.WaitForCacheSync(startupCtx, cacheSyncTimeout, requiredKubernetesCaches(ateletPodInformer)); err != nil {
		return nil, fmt.Errorf("syncing required Kubernetes caches: %w", err)
	}

	if err := controlapi.RegisterWorkerCount(cfg.Meter, workerCache.Workers); err != nil {
		return nil, fmt.Errorf("registering the worker-count metric: %w", err)
	}
	if err := controlapi.RegisterWorkerResources(cfg.Meter, workerCache.Workers); err != nil {
		return nil, fmt.Errorf("registering the worker resource metrics: %w", err)
	}
	instruments, err := controlapi.NewInstruments(cfg.Meter)
	if err != nil {
		return nil, fmt.Errorf("creating metric instruments: %w", err)
	}

	dialerOpts := append([]controlapi.DialerOption{
		controlapi.WithNodeGetter(func(ctx context.Context, nodeName string) error {
			_, err := cfg.KubeClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
			return err
		}),
	}, cfg.AteletDialerOptions...)
	ateletDialer := controlapi.NewAteletDialer(ateletPodInformer.GetIndexer(), cfg.AteletSPIFFEID, cfg.AteletClientCredBundle, cfg.PodIdentityCACerts, dialerOpts...)

	controlSrv, controlImpl := controlapi.NewRPCService(
		cfg.Store,
		workerCache,
		ateletDialer,
		instruments,
		cfg.DefaultEgressGatewayAddress,
		make(map[string]volume.VolumePluginControlPlane),
		cfg.ObjectStorePlugin,
		cfg.ActorJWTIssuer,
		cfg.ActorJWTAuthorities,
		cfg.ActorIDCAs,
		cfg.SnapshotLocation,
		cfg.PreviewGates,
	)

	methodGates, err := controlapi.PreviewMethodGates(ateapi.File_api_ateapi_v1_ateapi_proto.Services())
	if err != nil {
		return nil, fmt.Errorf("invalid preview gate on a method: %w", err)
	}

	// The context of the handlers that outlive their callers ends with ctx, or
	// earlier at Stop.
	detachedCtx, stopDetached := context.WithCancel(ctx)
	unaryInterceptors := []grpc.UnaryServerInterceptor{
		apiauthn.UnaryServerInterceptor(cfg.Authn),
		ateinterceptors.MaxDeadlineUnaryInterceptor(maxRPCDeadline),
		ateinterceptors.NewServerUnaryInterceptor(cfg.IncludeErrorDebugInfo),
		authz.UnaryServerInterceptor(cfg.Authorizer),
		ateinterceptors.RejectUnknownFieldsUnaryInterceptor,
		cfg.PreviewGates.UnaryServerInterceptor(methodGates),
		detachCallerUnaryInterceptor(detachedCtx),
	}

	mux := grpc.NewServer(
		grpc.Creds(cfg.ServerCreds),
		grpc.StatsHandler(otelgrpc.NewServerHandler()),
		// Close connections after an hour to allow for any
		// client that doesn't use Kubernetes endpoint resolvers
		// to eventually reobtain backend IPs. https://github.com/grpc/grpc/issues/12295
		grpc.KeepaliveParams(keepalive.ServerParameters{
			MaxConnectionAge:      1 * time.Hour,
			MaxConnectionAgeGrace: maxRPCDeadline + time.Minute,
		}),
		// Clients ping every minute while an RPC waits. The default
		// MinTime of 5 minutes would close their connections during long RPCs.
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
			MinTime: 30 * time.Second,
		}),
		grpc.ChainUnaryInterceptor(unaryInterceptors...),
		grpc.ChainStreamInterceptor(
			apiauthn.StreamServerInterceptor(cfg.Authn),
			authz.StreamServerInterceptor(),
			preview.StreamServerInterceptor,
		),
	)
	reflection.Register(mux)
	ateapi.RegisterControlServer(mux, controlSrv)
	ateapi.RegisterWorkerServiceServer(mux, workerservice.New(cfg.Store, controlSrv, cfg.AteletSPIFFEID, cfg.ActorIDCAs, cfg.ActorJWTIssuer, cfg.ActorJWTAuthorities, cfg.PreviewGates))

	// Drive stored ActorTemplates through the golden actor flow.
	templateReconciler, err := controlapi.NewActorTemplateReconciler(controlImpl, controlSrv, cfg.TemplateResyncInterval, cfg.TemplateReconcilerWorkers)
	if err != nil {
		stopDetached()
		return nil, fmt.Errorf("creating actor template reconciler: %w", err)
	}

	return &Server{
		GRPC:               mux,
		stopDetached:       stopDetached,
		controlSrv:         controlSrv,
		templateReconciler: templateReconciler,
		// Crash the Actors lost when a Worker's worker restarts.
		workerAssignmentReconciler: controlapi.NewWorkerAssignmentReconciler(cfg.Store, workerCache, cfg.PreviewGates),
	}, nil
}

// StartReconcilers starts the reconcilers, which run until ctx ends.
func (s *Server) StartReconcilers(ctx context.Context) {
	s.templateReconciler.Start(ctx)
	s.workerAssignmentReconciler.Start(ctx)
}

// Stop cancels the context of the handlers that outlived their callers, which
// GRPC.Stop does not cancel, and then calls GRPC.Stop. It does not wait for
// handlers to return.
func (s *Server) Stop() {
	s.stopDetached()
	s.GRPC.Stop()
}

// Close releases resources held by the server after gRPC serving stops.
func (s *Server) Close() {
	s.controlSrv.Close()
}

func requiredKubernetesCaches(ateletPods cache.SharedIndexInformer) map[string]cache.InformerSynced {
	return map[string]cache.InformerSynced{
		"atelet Pods": ateletPods.HasSynced,
	}
}
