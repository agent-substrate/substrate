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
	"time"

	"go.ate.dev/substrate/cmd/ateworker-microvm/internal/kata"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/ateworker/actornet"
	"go.ate.dev/substrate/internal/ateworker/cgroup"
	"go.ate.dev/substrate/internal/atunnel/ingress"
	"go.ate.dev/substrate/internal/netns"
	"go.ate.dev/substrate/internal/resources"
	"go.ate.dev/substrate/internal/workerstats"
)

// hostedActor holds one actor's attribution, network, and runtime state.
type hostedActor struct {
	// Immutable after admission.
	attribution resources.ActorAttribution

	// Mutable fields are guarded by actorsMu.
	network *actornet.SandboxSession
	// Nil until boot publishes the VM.
	vm *runningActor
	// Nil when no guest stats connection is available.
	guest *guestStatsTarget

	// usage is this activation's epoch, CPU baseline, and latest sample.
	// Immutable after admission.
	usage *workerstats.Activation
	// memoryBytes is the actor's memory limit, what it books on the worker.
	// Immutable after admission.
	memoryBytes int64
}

// admitActor reserves capacity before network setup. An actor that is already
// hosted keeps its slot; its old network is returned for the caller to close.
// resumesGuest is true when the activation resumes a guest from a snapshot,
// whose CPU counters come back with it. memoryBytes is what the actor books.
func (s *AteWorkerService) admitActor(attribution resources.ActorAttribution, resumesGuest bool, memoryBytes int64) (*hostedActor, *actornet.SandboxSession, error) {
	s.actorsMu.Lock()
	defer s.actorsMu.Unlock()
	var stale *actornet.SandboxSession
	if old, ok := s.actors[attribution.UID]; ok {
		stale = old.network
	} else if len(s.actors)+s.draining >= s.maxActors {
		return nil, nil, apierror.ResourceExhausted("worker is full: %d actors", s.maxActors)
	}
	hosted := &hostedActor{attribution: attribution, usage: workerstats.NewActivation(time.Now(), resumesGuest), memoryBytes: memoryBytes}
	s.actors[attribution.UID] = hosted
	return hosted, stale, nil
}

// hostActor sets up the actor's network, replacing any stale one. resumesGuest
// and memoryBytes are as for admitActor.
func (s *AteWorkerService) hostActor(ctx context.Context, attribution resources.ActorAttribution, resumesGuest bool, memoryBytes int64) (*hostedActor, error) {
	uid := attribution.UID

	hosted, stale, err := s.admitActor(attribution, resumesGuest, memoryBytes)
	if err != nil {
		return nil, err
	}
	if stale != nil {
		if err := stale.Close(ctx); err != nil {
			s.actorsMu.Lock()
			delete(s.actors, uid)
			s.actorsMu.Unlock()
			return nil, fmt.Errorf("while clearing stale state for actor %s: %w", uid, err)
		}
	}

	// The tap and atunnel share a namespace; the guest owns the other end.
	session, err := actornet.ServeSandbox(ctx, actornet.SandboxNetworkConfig{
		ActorUID:   uid,
		EgressPort: s.tunnel.EgressPort,
		DNSPolicy:  s.tunnel.ActorEgressPolicy(attribution),
		Families:   s.families,
	}, s.tunnel.Egress, s.tunnel.DNSRelay)
	if err != nil {
		s.actorsMu.Lock()
		delete(s.actors, uid)
		s.actorsMu.Unlock()
		return nil, fmt.Errorf("while setting up the sandbox network: %w", err)
	}

	s.actorsMu.Lock()
	hosted.network = session
	s.actorsMu.Unlock()
	return hosted, nil
}

// cleanupSandboxState kills what is left of the actor's host processes and
// clears its sandbox directories.
func (s *AteWorkerService) cleanupSandboxState(ctx context.Context, actorUID string) {
	killCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	if err := cgroup.KillActorLeaf(killCtx, actorUID); err != nil {
		slog.WarnContext(ctx, "Failed to kill the actor's leftover processes", slog.Any("err", err))
	}
	cancel()
	kata.CleanupSandboxState(ctx, actorUID)
}

// openActorLeaf opens the leaf the actor's virtiofsd and cloud-hypervisor run
// in, at the actor's lifecycle CPU limit (see cgroup.LifecycleMilliCPU) until
// capActorCPU.
func (s *AteWorkerService) openActorLeaf(p actorBootParams) (*cgroup.ActorLeaf, error) {
	return cgroup.OpenActorLeaf(p.actorUID, cgroup.LifecycleMilliCPU(p.size.MilliCPU), s.leafMemoryHigh(p.size.MemoryBytes))
}

// capActorCPU puts the actor's own CPU limit on its leaf. The worker does this
// before the wakeup probe: from then on the guest runs the actor's own work, and
// the actor decides when its probe passes.
func capActorCPU(actorUID string, milliCPU int64) error {
	if err := cgroup.SetActorLeafCPU(actorUID, milliCPU); err != nil {
		return fmt.Errorf("while applying the actor's CPU limit: %w", err)
	}
	return nil
}

// raiseActorCPU puts the lifecycle CPU limit back on the actor's leaf, before
// the worker snapshots or stops a guest that runs none of the actor's work.
// cloud-hypervisor frees guest RAM on its way out, charged to the leaf.
func raiseActorCPU(ctx context.Context, actorUID string, milliCPU int64) {
	if err := cgroup.SetActorLeafCPU(actorUID, cgroup.LifecycleMilliCPU(milliCPU)); err != nil {
		slog.WarnContext(ctx, "Working under the actor's CPU limit", slog.String("id", actorUID), slog.Any("err", err))
	}
}

// unhostActor removes an actor, its network, and its cgroup. Repeated calls are
// safe. The caller must stop the VM first.
func (s *AteWorkerService) unhostActor(ctx context.Context, actorUID string) error {
	s.actorsMu.Lock()
	hosted, ok := s.actors[actorUID]
	delete(s.actors, actorUID)
	if ok {
		// Retain capacity until network cleanup completes.
		s.draining++
	}
	s.actorsMu.Unlock()
	if !ok {
		return nil
	}
	defer func() {
		s.actorsMu.Lock()
		s.draining--
		s.actorsMu.Unlock()
	}()

	if err := cgroup.RemoveActorLeaf(actorUID); err != nil {
		slog.WarnContext(ctx, "Failed to remove the actor's cgroup", slog.Any("err", err))
	}
	if hosted.network == nil {
		return nil
	}
	if err := hosted.network.Close(ctx); err != nil {
		slog.WarnContext(ctx, "Failed to remove the sandbox network", slog.Any("err", err))
		return err
	}
	return nil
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

// setRunningVM publishes the live micro-VM for an actor.
func (s *AteWorkerService) setRunningVM(actorUID string, vm *runningActor) {
	s.actorsMu.Lock()
	defer s.actorsMu.Unlock()
	if hosted, ok := s.actors[actorUID]; ok {
		hosted.vm = vm
	}
}

// runningVM is the live micro-VM for an actor, or nil.
func (s *AteWorkerService) runningVM(actorUID string) *runningActor {
	hosted := s.lookupActor(actorUID)
	if hosted == nil {
		return nil
	}
	s.actorsMu.RLock()
	defer s.actorsMu.RUnlock()
	return hosted.vm
}

// setGuestStats sets or clears the actor's stats target.
func (s *AteWorkerService) setGuestStats(actorUID string, guest *guestStatsTarget) {
	s.actorsMu.Lock()
	defer s.actorsMu.Unlock()
	if hosted, ok := s.actors[actorUID]; ok {
		hosted.guest = guest
	}
}

// guestOf is h's stats target, or nil.
func (s *AteWorkerService) guestOf(h *hostedActor) *guestStatsTarget {
	s.actorsMu.RLock()
	defer s.actorsMu.RUnlock()
	return h.guest
}

// sandboxNetNS is where an actor's tap and atunnel's sockets live, or -1.
func (s *AteWorkerService) sandboxNetNS(actorUID string) netns.Handle {
	hosted := s.lookupActor(actorUID)
	if hosted == nil {
		return -1
	}
	s.actorsMu.RLock()
	defer s.actorsMu.RUnlock()
	if hosted.network == nil {
		return -1
	}
	return hosted.network.Network.GatewayNetNS
}

// sandboxDialer connects through the actor's gateway namespace.
func (s *AteWorkerService) sandboxDialer(actorUID string) ingress.DialFunc {
	return func(ctx context.Context, network, address string) (net.Conn, error) {
		s.actorsMu.RLock()
		hosted := s.actors[actorUID]
		var session *actornet.SandboxSession
		if hosted != nil {
			session = hosted.network
		}
		s.actorsMu.RUnlock()
		if session == nil {
			return nil, fmt.Errorf("actor %s is not hosted here", actorUID)
		}
		return session.Dialer()(ctx, network, address)
	}
}
