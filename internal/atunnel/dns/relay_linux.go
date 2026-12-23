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

package dns

import (
	"context"
	"fmt"
	"net"
	"strconv"

	"go.ate.dev/substrate/internal/atunnel/fakeip"
	"go.ate.dev/substrate/internal/netns"
)

// Serve serves UDP and TCP DNS in the sandbox's local gateway namespace. It
// checks each query against the actor's egress policy and forwards the
// allowed ones to the upstream resolvers. With fakeIPs, A and AAAA queries
// for names matched by a tcp rule get a fake address.
func (r *Relay) Serve(ctx context.Context, ns netns.Handle, policy PolicySource, fakeIPs *fakeip.Map) (*Server, error) {
	netC, err := r.listen(ctx, ns)
	if err != nil {
		return nil, err
	}
	return r.serveOn(ctx, netC, policy, fakeIPs)
}

// ServeDoH serves UDP and TCP DNS in the sandbox's local gateway namespace
// and contacts no resolver: the actor's egress PEP answers each query through
// exchanger. Queries are checked against the actor's egress policy first, as
// in Serve, unless policyInPEP leaves that to the PEP. fakeIPs is as in Serve;
// with policyInPEP the PEP reports which names matched a tcp rule.
func (r *Relay) ServeDoH(ctx context.Context, ns netns.Handle, exchanger Exchanger, policy PolicySource, policyInPEP bool, fakeIPs *fakeip.Map) (*Server, error) {
	netC, err := r.listen(ctx, ns)
	if err != nil {
		return nil, err
	}
	srv, err := r.serveDoHOn(ctx, netC, exchanger, policy, policyInPEP, fakeIPs)
	if err != nil {
		_ = netC.udp.Close()
		_ = netC.tcpListener.Close()
		return nil, err
	}
	return srv, nil
}

// listen opens the actor-facing DNS sockets in the namespace ns.
func (r *Relay) listen(ctx context.Context, ns netns.Handle) (*netConn, error) {
	// Bind the wildcard because the microVM tap's gateway address is added later.
	address := net.JoinHostPort("0.0.0.0", strconv.Itoa(dnsPort))

	netC := netConn{
		dialer:       *r.dialer,
		listenPacket: r.listenPacket,
	}

	if err := netns.Do(ctx, ns, func(context.Context) error {
		pc, err := net.ListenPacket("udp", address)
		if err != nil {
			return fmt.Errorf("while opening the actor DNS socket: %w", err)
		}
		netC.udp = pc
		l, err := net.Listen("tcp", address)
		if err != nil {
			_ = pc.Close()
			return fmt.Errorf("while opening the actor DNS listener: %w", err)
		}
		netC.tcpListener = l
		return nil
	}); err != nil {
		return nil, err
	}

	return &netC, nil
}
