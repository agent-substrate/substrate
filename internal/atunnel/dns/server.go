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
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync"

	"go.ate.dev/substrate/internal/atunnel/fakeip"
)

type serverConfig struct {
	upstreams []string
	// policy supplies the actor's egress policy, which each query is checked
	// against. Nil refuses every query.
	policy PolicySource
	// metrics counts the policy decisions. Nil records nothing.
	metrics *metrics
	// fakeIPs holds fake addresses for names matched by a tcp rule. Nil
	// answers every query with real addresses.
	fakeIPs *fakeip.Map
}

type netConn struct {
	dialer       net.Dialer
	listenPacket func(network, address string) (net.PacketConn, error)
	udp          net.PacketConn
	tcpListener  net.Listener
}

// Server is one sandbox's running DNS relay, returned by [Relay.Serve].
type Server struct {
	n *netConn

	limiter         *limiter
	pendingRequests *pendingRequests
	dns             *dnsHandler
	udp             *udpHandler
	tcp             *tcpHandler

	stopServing context.CancelFunc
	closeOnce   sync.Once
	closeErr    error
	serving     sync.WaitGroup
}

// newServer binds the sockets and starts serving goroutines.
func newServer(
	ctx context.Context,
	config *serverConfig,
	netC *netConn,
) (*Server, error) {
	// Detached from the activation RPC's context but cancelable so teardown
	// drops queries still in flight and releases the actor's sockets.
	serveCtx, stopServing := context.WithCancel(context.WithoutCancel(ctx))

	udpAddrs := make([]*net.UDPAddr, 0, len(config.upstreams))
	for _, u := range config.upstreams {
		if addr, err := net.ResolveUDPAddr("udp", u); err == nil {
			udpAddrs = append(udpAddrs, addr)
		}
	}

	s := &Server{
		stopServing: stopServing,
		n:           netC,
		limiter:     newLimiter(),
	}

	pool := newUDPConnPool(netC.listenPacket)
	s.pendingRequests = newPendingRequests(s.limiter, pool)
	// The check fetches with serveCtx, so that Stop cancels one in progress.
	allow, useFake := egressPolicyCheck(serveCtx, config.policy)
	s.dns = newDNSHandler(s.pendingRequests, s.limiter, allow, useFake, config.metrics, config.fakeIPs)
	s.udp = newUDPHandler(netC.udp, pool, udpAddrs, s.dns, s.pendingRequests)
	s.tcp = newTCPHandler(config.upstreams, netC.tcpListener, netC.dialer, s.dns, s.limiter)

	s.serving.Add(2)
	go func() {
		defer s.serving.Done()
		if err := s.udp.serve(serveCtx); err != nil {
			slog.WarnContext(ctx, "Actor DNS socket stopped", slog.Any("err", err))
		}
	}()
	go func() {
		defer s.serving.Done()
		if err := s.tcp.serve(serveCtx); err != nil {
			slog.WarnContext(ctx, "Actor DNS listener stopped", slog.Any("err", err))
		}
	}()

	return s, nil
}

// newDoHServer serves the actor's DNS through the egress PEP: queries go to
// it through exchanger, and no upstream resolver is contacted. Queries are
// checked against config.policy first unless policyInPEP is set.
func newDoHServer(ctx context.Context, config *serverConfig, netC *netConn, exchanger Exchanger, policyInPEP bool) (*Server, error) {
	if exchanger == nil {
		return nil, errors.New("dns: a DNS exchanger is required")
	}
	// Detached from the activation RPC's context, as in newServer.
	serveCtx, stopServing := context.WithCancel(context.WithoutCancel(ctx))

	s := &Server{
		stopServing: stopServing,
		n:           netC,
		limiter:     newLimiter(),
	}
	var (
		allow   queryPolicy
		useFake fakeAddressPolicy
	)
	// A relay that checks no policy counts no policy decisions.
	metrics := config.metrics.withoutQueries()
	if !policyInPEP {
		// The check fetches with serveCtx, so that Stop cancels one in progress.
		allow, useFake = egressPolicyCheck(serveCtx, config.policy)
		metrics = config.metrics
	}
	doh := newDoHHandler(netC.udp, netC.tcpListener, s.limiter, exchanger, newDNSHandler(nil, s.limiter, allow, useFake, metrics, config.fakeIPs), policyInPEP)
	s.dns = doh.dns

	s.serving.Add(2)
	go func() {
		defer s.serving.Done()
		if err := doh.serveUDP(serveCtx); err != nil {
			slog.WarnContext(ctx, "Actor DNS socket stopped", slog.Any("err", err))
		}
	}()
	go func() {
		defer s.serving.Done()
		if err := doh.serveTCP(serveCtx); err != nil {
			slog.WarnContext(ctx, "Actor DNS listener stopped", slog.Any("err", err))
		}
	}()

	return s, nil
}

// Stop cancels in-flight queries and connections, closes the sockets, and
// waits for the serving goroutines to exit or ctx to expire.
func (s *Server) Stop(ctx context.Context) error {
	s.closeOnce.Do(func() {
		// Cancel first: closing the sockets alone leaves the queries already
		// being resolved holding the relay.
		s.stopServing()
		closers := []io.Closer{s.n.udp, s.n.tcpListener}
		if s.udp != nil {
			closers = append(closers, s.udp.pool)
		}
		for _, c := range closers {
			if c == nil {
				continue
			}
			if err := c.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
				s.closeErr = errors.Join(s.closeErr, err)
			}
		}
	})
	stopped := make(chan struct{})
	go func() {
		s.serving.Wait()
		close(stopped)
	}()
	select {
	case <-stopped:
		return s.closeErr
	case <-ctx.Done():
		return errors.Join(s.closeErr, fmt.Errorf("dns: waiting for relay to stop: %w", ctx.Err()))
	}
}
