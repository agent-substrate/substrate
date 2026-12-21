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

package atunnel

import (
	"context"
	"fmt"
	"log/slog"
	"net"

	"go.ate.dev/substrate/internal/ateattr"
	"go.ate.dev/substrate/internal/atunnel/dns"
	"go.ate.dev/substrate/internal/atunnel/fakeip"
	"go.ate.dev/substrate/internal/netns"
	"go.ate.dev/substrate/internal/resources"
)

type actorCorrelation struct {
	fakeIPs *fakeip.Map
	// restored is true between Restore and BindSandbox so Deactivate can clear
	// an unused restore without dropping a live map that Checkpoint still needs.
	restored bool
}

// ActorSandbox binds one actor's egress proxy and DNS relay into its sandbox
// network namespace. Call Close once the sandbox stops serving.
type ActorSandbox struct {
	tunnel *Tunnel
	actor  resources.ActorAttribution
	state  *actorCorrelation
	served *fakeip.Map
}

// BindSandbox prepares the egress and DNS bindings for one activation of actor.
// It consumes any state loaded by Restore, or creates a fresh fake address map
// when the EgressTCPHostnameRules preview gate is enabled.
func (t *Tunnel) BindSandbox(actor resources.ActorAttribution) *ActorSandbox {
	t.correlationsMu.Lock()
	var st *actorCorrelation
	if cur := t.correlations[actor.UID]; cur != nil && cur.restored {
		cur.restored = false
		st = cur
	} else if t.dnsCorrelation {
		if t.correlations == nil {
			t.correlations = make(map[string]*actorCorrelation)
		}
		st = &actorCorrelation{fakeIPs: fakeip.New(fakeIPsLogger(actor))}
		t.correlations[actor.UID] = st
	} else {
		delete(t.correlations, actor.UID)
	}
	t.correlationsMu.Unlock()

	var served *fakeip.Map
	if t.dnsCorrelation && st != nil {
		served = st.fakeIPs
	}
	return &ActorSandbox{
		tunnel: t,
		actor:  actor,
		state:  st,
		served: served,
	}
}

// Bind binds the actor's egress proxy and returns its listener serve function.
func (s *ActorSandbox) Bind(actorUID string) (func(context.Context, net.Listener) error, error) {
	if s.tunnel.Egress == nil {
		return nil, nil
	}
	return s.tunnel.Egress.Bind(actorUID, s.served)
}

// ServeDNS serves the actor's sandbox DNS inside ns using policy. With
// --doh-to-pep the actor's egress PEP answers the queries, and with
// --dns-egress-policy=enforce-in-pep it also checks them, so policy is unused.
func (s *ActorSandbox) ServeDNS(ctx context.Context, ns netns.Handle, policy dns.PolicySource) (*dns.Server, error) {
	if s.tunnel.DNSRelay == nil {
		return nil, nil
	}
	if exchanger := s.tunnel.ActorDNSExchanger(s.actor); exchanger != nil {
		return s.tunnel.DNSRelay.ServeDoH(ctx, ns, exchanger, policy, s.tunnel.DNSPolicyInPEP(), s.served)
	}
	return s.tunnel.DNSRelay.Serve(ctx, ns, policy, s.served)
}

// Close releases this activation's correlation state if it is still current for
// the actor.
func (s *ActorSandbox) Close() {
	if s.state == nil {
		return
	}
	s.tunnel.correlationsMu.Lock()
	if s.tunnel.correlations[s.actor.UID] == s.state {
		delete(s.tunnel.correlations, s.actor.UID)
	}
	s.tunnel.correlationsMu.Unlock()
}

// Restore loads an actor's persisted atunnel state from dir before its sandbox
// network starts. Missing state is not an error.
//
// A worker without the EgressTCPHostnameRules gate loads a saved fake address map too,
// without serving it, so Checkpoint carries it into the next snapshot. A map
// that cannot be loaded fails the restore so kept addresses cannot be assigned
// to different names.
func (t *Tunnel) Restore(actor resources.ActorAttribution, dir string) error {
	m, err := fakeip.Load(dir, fakeIPsLogger(actor))
	if err != nil {
		return fmt.Errorf("loading the actor's fake addresses: %w", err)
	}
	t.correlationsMu.Lock()
	defer t.correlationsMu.Unlock()
	if m == nil {
		delete(t.correlations, actor.UID)
		return nil
	}
	if t.correlations == nil {
		t.correlations = make(map[string]*actorCorrelation)
	}
	t.correlations[actor.UID] = &actorCorrelation{fakeIPs: m, restored: true}
	return nil
}

// Checkpoint writes an actor's persisted atunnel state into dir and returns
// the names of the snapshot files written, or nil if there is nothing to save.
func (t *Tunnel) Checkpoint(ctx context.Context, actor resources.ActorAttribution, dir string) []string {
	t.correlationsMu.Lock()
	var m *fakeip.Map
	if st := t.correlations[actor.UID]; st != nil {
		m = st.fakeIPs
	}
	t.correlationsMu.Unlock()
	if m == nil {
		return nil
	}
	file, err := m.Save(dir)
	if err != nil {
		// Not a reason to fail the checkpoint. The actor's next activation
		// starts a new map.
		slog.LogAttrs(ctx, slog.LevelError, "Could not save the actor's fake addresses",
			append(ateattr.ActorLogAttrs(actor), slog.Any("err", err))...)
		return nil
	}
	if file == "" {
		return nil
	}
	return []string{file}
}

func (t *Tunnel) discardUnboundRestore(actorUID string) {
	t.correlationsMu.Lock()
	if st := t.correlations[actorUID]; st != nil && st.restored {
		delete(t.correlations, actorUID)
	}
	t.correlationsMu.Unlock()
}

// fakeIPsLogger returns the logger for actor's fake address map.
func fakeIPsLogger(actor resources.ActorAttribution) *slog.Logger {
	return slog.New(slog.Default().Handler().WithAttrs(ateattr.ActorLogAttrs(actor)))
}
