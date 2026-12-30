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
	"maps"
	"sync"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/api/objectstore/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/cmd/ateapi/internal/workercache"
	"go.ate.dev/substrate/internal/localca"
	"go.ate.dev/substrate/internal/localjwtauthority"
	"go.ate.dev/substrate/internal/preview"
	"go.ate.dev/substrate/internal/resources"
	"go.ate.dev/substrate/internal/volume"
)

// RPCService implements ateapi.ControlServer and provides the implementation of
// the RPC service.
//
// Methods on this service should be as light as possible, delegating to the
// ServiceImpl for business logic and invariants.
type RPCService struct {
	ateapi.UnimplementedControlServer
	impl                serviceStore
	workerCache         *workercache.Cache
	dialer              *AteletDialer
	actorWorkflow       *ActorWorkflow
	workerWorkflow      *WorkerWorkflow
	instruments         *Instruments
	staticVolumePlugins map[string]volume.VolumePluginControlPlane
	mu                  sync.RWMutex
	closed              bool
	csiPluginGen        uint64
	csiPlugins          map[string]*csiPluginEntry
	objectStorePlugin   objectstore.ControlProviderClient
	gates               *preview.Gates

	actorJWTIssuer string
	actorIDJWTPool localjwtauthority.Pool
	actorIDCAPool  localca.Pool
}

var _ ateapi.ControlServer = (*RPCService)(nil)

// VolumePluginRegistry defines the interface for dynamic CSI plugin resolution.
// Callers must invoke the returned release function when finished with the plugin.
type VolumePluginRegistry interface {
	GetPlugin(ctx context.Context, name string) (volume.VolumePluginControlPlane, func(), error)
}

// NewRPCService creates an instance of the ControlServer service. This is what
// implements the outward-facing RPC interface. It also returns the ServiceImpl
// the service uses, for in-process writers such as the ActorTemplateReconciler.
//
// instruments may be nil; the record helpers no-op.
//
// objectStorePlugin may be nil, which leaves external snapshots in place instead
// of copying and releasing them. Only tests that never reach those steps pass
// nil; ate-api always builds one.
//
// actorJWTIssuer is copied verbatim into the iss claim of every actor JWT.
//
// snapshotLocation is ate-api-server's cluster-wide --snapshot-location; see
// resolveSnapshotLocation.
//
// gates are ate-api-server's preview gates.
func NewRPCService(
	persistence store.Interface,
	workerCache *workercache.Cache,
	dialer *AteletDialer,
	instruments *Instruments,
	egressGatewayAddress string,
	volumePlugins map[string]volume.VolumePluginControlPlane,
	objectStorePlugin objectstore.ControlProviderClient,
	actorJWTIssuer string,
	actorIDJWTPool localjwtauthority.Pool,
	actorIDCAPool localca.Pool,
	snapshotLocation string,
	gates *preview.Gates,
) (*RPCService, *ServiceImpl) {
	impl := newServiceImpl(persistence, gates)
	impl.clusterSnapshotLocation = snapshotLocation
	s := &RPCService{
		impl:                impl,
		workerCache:         workerCache,
		dialer:              dialer,
		instruments:         instruments,
		staticVolumePlugins: maps.Clone(volumePlugins),
		csiPlugins:          make(map[string]*csiPluginEntry),
		objectStorePlugin:   objectStorePlugin,
		actorJWTIssuer:      actorJWTIssuer,
		actorIDJWTPool:      actorIDJWTPool,
		gates:               gates,
		actorIDCAPool:       actorIDCAPool,
	}
	s.actorWorkflow = NewActorWorkflow(impl, workerCache, dialer, instruments, egressGatewayAddress, s, objectStorePlugin, gates)
	s.actorWorkflow.clusterSnapshotLocation = snapshotLocation
	s.workerWorkflow = NewWorkerWorkflow(impl, dialer, gates)
	impl.pluginRegistry = s
	return s, impl
}

// serviceStore enumerates the exact storage methods needed by
// the control API and nothing more.
type serviceStore interface {
	CreateActor(ctx context.Context, actor *ateapi.Actor) (*ateapi.Actor, error)
	GetActor(ctx context.Context, actorRef resources.ActorRef) (*ateapi.Actor, error)
	UpdateActor(ctx context.Context, actorRef resources.ActorRef, precondition store.Precondition, mutate func(toUpdate *ateapi.Actor) error) (*ateapi.Actor, error)
	ListActors(ctx context.Context, atespace string, opts store.ListOptions) (store.ListResponse[*ateapi.Actor], error)
	CreateEgressPolicy(ctx context.Context, actorRef resources.ActorRef, policy *ateapi.EgressPolicy) (*ateapi.EgressPolicy, error)
	GetEgressPolicy(ctx context.Context, actorRef resources.ActorRef) (*ateapi.EgressPolicy, error)
	UpdateEgressPolicy(ctx context.Context, actorRef resources.ActorRef, precondition store.Precondition, mutate func(*ateapi.EgressPolicy) error) (*ateapi.EgressPolicy, error)
	DeleteEgressPolicy(ctx context.Context, actorRef resources.ActorRef, precondition store.Precondition) (*ateapi.EgressPolicy, error)
	GetTag(ctx context.Context, tagRef resources.TagRef) (*ateapi.Tag, error)
	ListTags(ctx context.Context, atespace string, opts store.ListOptions) (store.ListResponse[*ateapi.Tag], error)
	UpdateTag(ctx context.Context, tagRef resources.TagRef, precondition store.Precondition, mutate func(toUpdate *ateapi.Tag) error) (*ateapi.Tag, error)
	DeleteTag(ctx context.Context, tagRef resources.TagRef, precondition store.Precondition) (*ateapi.Tag, error)
	GetExternalVolumeSnapshot(ctx context.Context, ref resources.ExternalVolumeSnapshotRef) (*ateapi.ExternalVolumeSnapshot, error)
	ListExternalVolumeSnapshots(ctx context.Context, atespace string, opts store.ListOptions) (store.ListResponse[*ateapi.ExternalVolumeSnapshot], error)
	ListExternalVolumeSnapshotsByTag(ctx context.Context, tagRef resources.TagRef, tagUID string) ([]*ateapi.ExternalVolumeSnapshot, error)
	UpdateExternalVolumeSnapshot(ctx context.Context, ref resources.ExternalVolumeSnapshotRef, precondition store.Precondition, mutate func(toUpdate *ateapi.ExternalVolumeSnapshot) error) (*ateapi.ExternalVolumeSnapshot, error)
	CreateExternalVolume(ctx context.Context, volume *ateapi.ExternalVolume) (*ateapi.ExternalVolume, error)
	GetExternalVolume(ctx context.Context, volumeRef resources.ExternalVolumeRef) (*ateapi.ExternalVolume, error)
	ListExternalVolumes(ctx context.Context, atespace string, opts store.ListOptions) (store.ListResponse[*ateapi.ExternalVolume], error)
	ListUsableExternalVolumes(ctx context.Context, atespace string, opts store.ListOptions) (store.ListResponse[resources.ExternalVolumeRef], error)
	DeleteExternalVolume(ctx context.Context, volumeRef resources.ExternalVolumeRef, precondition store.Precondition) (*ateapi.ExternalVolume, error)
	CreateExternalVolumeReferencePolicy(ctx context.Context, volumeRef resources.ExternalVolumeRef, policy *ateapi.ReferencePolicy) (*ateapi.ReferencePolicy, error)
	GetExternalVolumeReferencePolicy(ctx context.Context, volumeRef resources.ExternalVolumeRef) (*ateapi.ReferencePolicy, error)
	UpdateExternalVolumeReferencePolicy(ctx context.Context, volumeRef resources.ExternalVolumeRef, precondition store.Precondition, mutate func(*ateapi.ReferencePolicy) error) (*ateapi.ReferencePolicy, error)
	DeleteExternalVolumeReferencePolicy(ctx context.Context, volumeRef resources.ExternalVolumeRef, precondition store.Precondition) (*ateapi.ReferencePolicy, error)
	CreateAtespace(ctx context.Context, atespace *ateapi.Atespace) (*ateapi.Atespace, error)
	GetAtespace(ctx context.Context, name string) (*ateapi.Atespace, error)
	ListAtespaces(ctx context.Context, opts store.ListOptions) (store.ListResponse[*ateapi.Atespace], error)
	DeleteAtespace(ctx context.Context, name string, precondition store.Precondition) (*ateapi.Atespace, error)
	CreateCSIDriver(ctx context.Context, driver *ateapi.CsiDriver) (*ateapi.CsiDriver, error)
	GetCSIDriver(ctx context.Context, name string) (*ateapi.CsiDriver, error)
	GetCSIDriverByDriverName(ctx context.Context, driverName string) (*ateapi.CsiDriver, error)
	ListCSIDrivers(ctx context.Context, opts store.ListOptions) (store.ListResponse[*ateapi.CsiDriver], error)
	UpdateCSIDriver(ctx context.Context, name string, precondition store.Precondition, mutate func(toUpdate *ateapi.CsiDriver) error) (*ateapi.CsiDriver, error)
	DeleteCSIDriver(ctx context.Context, name string, precondition store.Precondition) (*ateapi.CsiDriver, error)
	CreateExternalVolumeClass(ctx context.Context, class *ateapi.ExternalVolumeClass) (*ateapi.ExternalVolumeClass, error)
	GetExternalVolumeClass(ctx context.Context, name string) (*ateapi.ExternalVolumeClass, error)
	ListExternalVolumeClasses(ctx context.Context, opts store.ListOptions) (store.ListResponse[*ateapi.ExternalVolumeClass], error)
	DeleteExternalVolumeClass(ctx context.Context, name string, precondition store.Precondition) (*ateapi.ExternalVolumeClass, error)
	CreateGlobalAccessPolicy(ctx context.Context, policy *ateapi.AccessPolicy) (*ateapi.AccessPolicy, error)
	GetGlobalAccessPolicy(ctx context.Context) (*ateapi.AccessPolicy, error)
	UpdateGlobalAccessPolicy(ctx context.Context, precondition store.Precondition, mutate func(*ateapi.AccessPolicy) error) (*ateapi.AccessPolicy, error)
	CreateAtespaceAccessPolicy(ctx context.Context, name string, policy *ateapi.AccessPolicy) (*ateapi.AccessPolicy, error)
	GetAtespaceAccessPolicy(ctx context.Context, name string) (*ateapi.AccessPolicy, error)
	UpdateAtespaceAccessPolicy(ctx context.Context, name string, precondition store.Precondition, mutate func(*ateapi.AccessPolicy) error) (*ateapi.AccessPolicy, error)
	DeleteAtespaceAccessPolicy(ctx context.Context, name string, precondition store.Precondition) (*ateapi.AccessPolicy, error)
	CreateActorTemplate(ctx context.Context, template *ateapi.ActorTemplate) (*ateapi.ActorTemplate, error)
	GetActorTemplate(ctx context.Context, templateRef resources.ActorTemplateRef) (*ateapi.ActorTemplate, error)
	ListActorTemplates(ctx context.Context, atespace string, opts store.ListOptions) (store.ListResponse[*ateapi.ActorTemplate], error)
	DeleteActorTemplate(ctx context.Context, templateRef resources.ActorTemplateRef, precondition store.Precondition) (*ateapi.ActorTemplate, error)
	ListWorkers(ctx context.Context, opts store.ListOptions) (store.ListResponse[*ateapi.Worker], error)
	GetWorker(ctx context.Context, name string) (*ateapi.Worker, error)
	ListWorkerAssignments(ctx context.Context, workerName string, opts store.ListOptions) (store.ListResponse[*ateapi.ActorAssignment], error)
	CreateWorker(ctx context.Context, worker *ateapi.Worker) (*ateapi.Worker, error)
	UpdateWorker(ctx context.Context, name string, precondition store.Precondition, mutate func(toUpdate *ateapi.Worker) error) (*ateapi.Worker, error)
	AcquireLease(ctx context.Context, key string) (*store.Lease, error)
}

// ServiceImpl implements store.Interface and provides the "middleware" layer
// between the RPC and storage layers.  It enforces invariants and validation
// rules, and may implement additional logic beyond the storage layer.
//
// Methods on this service should hold most of the logic.
type ServiceImpl struct {
	// This field is explicitly named to prevent accidentally satisfying
	// methods we need to trap.
	store store.Interface

	// clusterSnapshotLocation is ate-api-server's --snapshot-location; see
	// resolveSnapshotLocation.
	clusterSnapshotLocation string

	gates          *preview.Gates
	pluginRegistry VolumePluginRegistry
}

var _ store.Interface = (*ServiceImpl)(nil)

// newServiceImpl creates an instance of the service's middleware
// implementation layer.
func newServiceImpl(
	persistence store.Interface,
	gates *preview.Gates,
) *ServiceImpl {
	s := &ServiceImpl{
		store: persistence,
		gates: gates,
	}
	return s
}

// Pass-through.
func (s *ServiceImpl) AcquireLease(ctx context.Context, key string) (*store.Lease, error) {
	return s.store.AcquireLease(ctx, key)
}
