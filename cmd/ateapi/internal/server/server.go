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
	"strings"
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
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
)

// maxRPCDeadline is the max deadline for all RPC methods exposed by this server.
const maxRPCDeadline = 10 * time.Minute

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
	// ActorCountInterval is how often the leader counts actors for
	// ate.actor.count.
	ActorCountInterval    time.Duration
	IncludeErrorDebugInfo bool
	PreviewGates          *preview.Gates

	Meter metric.Meter
}

// Server is ate-api's control plane server.
type Server struct {
	GRPC *grpc.Server

	controlSrv                 *controlapi.RPCService
	ateletDialer               *controlapi.AteletDialer
	templateReconciler         *controlapi.ActorTemplateReconciler
	workerAssignmentReconciler *controlapi.WorkerAssignmentReconciler
	actorCounter               *controlapi.ActorCounter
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
	actorCountInterval := cfg.ActorCountInterval
	if actorCountInterval <= 0 {
		actorCountInterval = controlapi.DefaultActorCountInterval
	}
	actorCounter := controlapi.NewActorCounter(cfg.Store, actorCountInterval)
	if err := controlapi.RegisterActorCounts(cfg.Meter, actorCounter); err != nil {
		return nil, fmt.Errorf("registering the actor count metrics: %w", err)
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

	ateletAuthorizer, err := authz.NewAteletAuthorizer(cfg.AteletSPIFFEID, controlapi.ActorLocator{Store: cfg.Store})
	if err != nil {
		return nil, fmt.Errorf("creating the atelet authorizer: %w", err)
	}

	unaryInterceptors := []grpc.UnaryServerInterceptor{
		apiauthn.UnaryServerInterceptor(cfg.Authn),
		ateinterceptors.MaxDeadlineUnaryInterceptor(maxRPCDeadline),
		ateinterceptors.NewServerUnaryInterceptor(cfg.IncludeErrorDebugInfo),
		authz.UnaryServerInterceptor(cfg.Authorizer, ateletAuthorizer),
		ateinterceptors.NewRejectUnknownFieldsUnaryInterceptor(skipUnknownStatusField),
		cfg.PreviewGates.UnaryServerInterceptor(methodGates),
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
		return nil, fmt.Errorf("creating actor template reconciler: %w", err)
	}

	return &Server{
		GRPC:               mux,
		controlSrv:         controlSrv,
		ateletDialer:       ateletDialer,
		templateReconciler: templateReconciler,
		// Crash the Actors lost when a Worker's worker restarts.
		workerAssignmentReconciler: controlapi.NewWorkerAssignmentReconciler(cfg.Store, workerCache, cfg.PreviewGates),
		actorCounter:               actorCounter,
	}, nil
}

// StartReconcilers starts the reconcilers, which run until ctx ends.
func (s *Server) StartReconcilers(ctx context.Context) {
	s.templateReconciler.Start(ctx)
	s.workerAssignmentReconciler.Start(ctx)
	s.actorCounter.Start(ctx)
}

// Close releases resources held by the server after gRPC serving stops.
func (s *Server) Close() {
	s.controlSrv.Close()
	s.ateletDialer.Close()
}

func requiredKubernetesCaches(ateletPods cache.SharedIndexInformer) map[string]cache.InformerSynced {
	return map[string]cache.InformerSynced{
		"atelet Pods": ateletPods.HasSynced,
	}
}

var controlUpdateMethodPrefix = "/" + ateapi.Control_ServiceDesc.ServiceName + "/Update"

// skipUnknownStatusField reports whether fd is the status field of a resource
// on a Control Update RPC. Read-modify-write clients send the resource
// returned by Get back to Update, so skipping status keeps Update working
// against older replicas when a newer replica populates a new status field.
func skipUnknownStatusField(fullMethod string, fd protoreflect.FieldDescriptor) bool {
	if !strings.HasPrefix(fullMethod, controlUpdateMethodPrefix) {
		return false
	}
	if !proto.HasExtension(fd.ContainingMessage().Options(), ateapi.E_Resource) {
		return false
	}
	return fd.Name() == "status"
}
