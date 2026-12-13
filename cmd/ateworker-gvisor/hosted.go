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
	"fmt"
	"log/slog"
	"net"
	"sync/atomic"
	"time"

	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/ateworker/actornet"
	"go.ate.dev/substrate/internal/ateworker/cgroup"
	"go.ate.dev/substrate/internal/atunnel/fakeip"
	"go.ate.dev/substrate/internal/atunnel/ingress"
	"go.ate.dev/substrate/internal/proto/ateworkerpb"
	"go.ate.dev/substrate/internal/resources"
	"go.ate.dev/substrate/internal/workerstats"
)

// hostedActor holds one actor's attribution, network, and runtime state.
type hostedActor struct {
	// Attribution is available during boot.
	attribution resources.ActorAttribution
	// activationUID identifies this run or restore. Immutable after admission.
	activationUID string
	network       *actornet.SandboxSession
	// Set once the containers exist.
	session *workloadSession
	// usage is this activation's epoch, CPU baseline, and latest sample.
	usage *workerstats.Activation
	// leaf is used to read the stats of the leaf cgroup.
	leaf leafUsage
	// deadReported keeps the usage sweep to one warning per activation.
	deadReported atomic.Bool
	// ctx is canceled when the actor is replaced or unhosted.
	ctx    context.Context
	cancel context.CancelFunc
	// stopping is set before ateworker itself stops the sandbox, so watchSandbox
	// can tell that exit from a crash.
	stopping atomic.Bool
	// sandbox pins the sandbox process from the moment runsc creates it, so
	// nothing that waits on it later can be fooled by a reused pid. Nil if it
	// could not be pinned. Set once, under the actor's lock.
	sandbox *sandboxProcess
	// memoryBytes is the actor's memory limit, what it books on the worker.
	memoryBytes int64
	// memory kills the sandbox once it is stuck at its memory.high.
	memory cgroup.MemoryGuard
	// memoryHigh is the sandbox leaf's memory.high (or "max" for none), once
	// throttleSandboxMemory left the leaf without memory.max.
	// Set under the actor's lock.
	memoryHigh string
	// fakeIPs is the actor's fake address table, saved with its checkpoint.
	// Nil for an actor that has none.
	fakeIPs *fakeip.Table
}

// admitActor reserves capacity before network setup. An actor that is already
// hosted keeps its slot; its old network is returned for the caller to close.
func (s *AteWorkerService) admitActor(attribution resources.ActorAttribution, activationUID string, memoryBytes int64, fakeIPs *fakeip.Table) (*hostedActor, *actornet.SandboxSession, error) {
	s.actorsMu.Lock()
	defer s.actorsMu.Unlock()
	var stale *actornet.SandboxSession
	if old, ok := s.actors[attribution.UID]; ok {
		stale = old.network
		old.cancel()
		// the old activation's sandbox exiting from here on is not a crash
		old.stopping.Store(true)
		if old.sandbox != nil {
			old.sandbox.Close()
			old.sandbox = nil
		}
	} else if len(s.actors)+s.draining >= s.maxActors {
		return nil, nil, apierror.ResourceExhausted("worker is full: %d actors", s.maxActors)
	}
	// The sandbox cgroup is new with every activation, so its counters start
	// at zero.
	ctx, cancel := context.WithCancel(context.Background())
	hosted := &hostedActor{attribution: attribution, activationUID: activationUID, usage: workerstats.NewActivation(time.Now(), false), ctx: ctx, cancel: cancel, memoryBytes: memoryBytes, fakeIPs: fakeIPs}
	s.actors[attribution.UID] = hosted
	s.procs.resize(len(s.actors))
	return hosted, stale, nil
}

// hostActor sets up the actor's network, replacing any stale one. memoryBytes
// is what the actor books. fakeIPs is the actor's fake address table, or nil
// for an actor that has none.
func (s *AteWorkerService) hostActor(ctx context.Context, attribution resources.ActorAttribution, activationUID string, actorDirs *ateworkerpb.ActorDirs, memoryBytes int64, fakeIPs *fakeip.Table) (*hostedActor, error) {
	uid := attribution.UID

	hosted, stale, err := s.admitActor(attribution, activationUID, memoryBytes, fakeIPs)
	if err != nil {
		return nil, err
	}
	// evict drops the reservation when network setup fails.
	evict := func() {
		hosted.cancel()
		s.actorsMu.Lock()
		delete(s.actors, uid)
		s.procs.resize(len(s.actors))
		s.actorsMu.Unlock()
	}
	if stale != nil {
		if err := stale.Close(ctx); err != nil {
			evict()
			return nil, fmt.Errorf("while clearing stale state for actor %s: %w", uid, err)
		}
	}

	session, err := actornet.ServeSandbox(ctx, actornet.SandboxNetworkConfig{
		ActorUID:   uid,
		Veth:       true,
		EgressPort: s.tunnel.EgressPort,
		DNSPolicy:  s.tunnel.ActorEgressPolicy(attribution),
		Families:   s.families,
		FakeIPs:    s.tunnel.ServedFakeIPs(fakeIPs),
	}, s.tunnel.Egress, s.tunnel.DNSRelay)
	if err != nil {
		evict()
		return nil, fmt.Errorf("while setting up the sandbox network: %w", err)
	}

	s.actorsMu.Lock()
	hosted.network = session
	s.actorsMu.Unlock()
	return hosted, nil
}

// unhostActor removes an actor and its network. Repeated calls are safe.
func (s *AteWorkerService) unhostActor(ctx context.Context, actorUID string) error {
	s.actorsMu.Lock()
	hosted, ok := s.actors[actorUID]
	delete(s.actors, actorUID)
	s.procs.resize(len(s.actors))
	if ok {
		// Retain capacity until network cleanup completes.
		s.draining++
	}
	s.actorsMu.Unlock()
	if !ok {
		return nil
	}
	hosted.cancel()
	defer func() {
		s.actorsMu.Lock()
		s.draining--
		s.actorsMu.Unlock()
	}()

	s.actorsMu.Lock()
	if hosted.sandbox != nil {
		hosted.sandbox.Close()
		hosted.sandbox = nil
	}
	s.actorsMu.Unlock()
	if hosted.network == nil {
		return nil
	}
	if err := hosted.network.Close(ctx); err != nil {
		slog.WarnContext(ctx, "Failed to remove the sandbox network", slog.Any("err", err))
		return err
	}
	return nil
}

// pinSandbox pins the actor's sandbox, which runsc has just created.
func (s *AteWorkerService) pinSandbox(ctx context.Context, hosted *hostedActor, actorDirs *ateworkerpb.ActorDirs) {
	sandbox, err := openSandboxProcess(actorDirs)
	if err != nil {
		slog.WarnContext(ctx, "Cannot pin the sandbox process", slog.String("actorUID", hosted.attribution.UID), slog.Any("err", err))
		return
	}
	s.actorsMu.Lock()
	hosted.sandbox = sandbox
	s.actorsMu.Unlock()
}

// lookupActor returns the actor or nil without taking its lifecycle lock.
func (s *AteWorkerService) lookupActor(actorUID string) *hostedActor {
	s.actorsMu.RLock()
	defer s.actorsMu.RUnlock()
	return s.actors[actorUID]
}

// hostedActors returns a snapshot of the actor map.
func (s *AteWorkerService) hostedActors() []*hostedActor {
	s.actorsMu.RLock()
	defer s.actorsMu.RUnlock()
	out := make([]*hostedActor, 0, len(s.actors))
	for _, hosted := range s.actors {
		out = append(out, hosted)
	}
	return out
}

// hostedSessions returns the runsc sessions for shutdown.
func (s *AteWorkerService) hostedSessions() []*workloadSession {
	s.actorsMu.RLock()
	defer s.actorsMu.RUnlock()
	var out []*workloadSession
	for _, hosted := range s.actors {
		if hosted.session != nil {
			out = append(out, hosted.session)
		}
	}
	return out
}

// setSession records the runsc state for an actor once its containers exist.
func (s *AteWorkerService) setSession(actorUID string, session *workloadSession) {
	s.actorsMu.Lock()
	defer s.actorsMu.Unlock()
	if hosted, ok := s.actors[actorUID]; ok {
		hosted.session = session
	}
}

// sandboxDialer looks up the actor on each dial.
func (s *AteWorkerService) sandboxDialer(actorUID string) ingress.DialFunc {
	return func(ctx context.Context, network, address string) (net.Conn, error) {
		s.actorsMu.RLock()
		var session *actornet.SandboxSession
		if hosted := s.actors[actorUID]; hosted != nil {
			session = hosted.network
		}
		s.actorsMu.RUnlock()
		if session == nil {
			return nil, fmt.Errorf("actor %s is not hosted here", actorUID)
		}
		return session.Dialer()(ctx, network, address)
	}
}
