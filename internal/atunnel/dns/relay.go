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
	"log/slog"
	"net"
	"net/netip"
	"time"

	"go.opentelemetry.io/otel/metric"

	"go.ate.dev/substrate/internal/atunnel/fakeip"
)

const (
	// dnsPort is the relay port on the sandbox's gateway.
	dnsPort = 53

	// dnsExchangeTimeout bounds each upstream attempt.
	dnsExchangeTimeout = 5 * time.Second
)

// Relay validates and forwards UDP and TCP DNS queries to the worker pod's
// resolvers. It listens in the sandbox's gateway netns and dials from the
// worker's netns.
type Relay struct {
	upstreams []string

	// dialer reaches upstream resolvers from the worker namespace.
	dialer *net.Dialer
	// listenPacket opens upstream UDP sockets in the worker namespace.
	listenPacket func(network, address string) (net.PacketConn, error)

	metrics *metrics
}

// NewRelay reads nameservers from resolvConfPath and forwards to each on port 53.
// It reports its metrics on meter.
func NewRelay(resolvConfPath string, meter metric.Meter) (*Relay, error) {
	upstreams, err := resolvConfNameservers(resolvConfPath)
	if err != nil {
		return nil, err
	}
	r, err := NewRelayForUpstreams(upstreams)
	if err != nil {
		return nil, err
	}
	if r.metrics, err = newMetrics(meter); err != nil {
		return nil, err
	}
	return r, nil
}

func normalizeAddr(addr net.Addr) string {
	if addr == nil {
		return ""
	}
	switch a := addr.(type) {
	case *net.UDPAddr:
		ap := a.AddrPort()
		return netip.AddrPortFrom(ap.Addr().Unmap(), ap.Port()).String()
	case *net.TCPAddr:
		ap := a.AddrPort()
		return netip.AddrPortFrom(ap.Addr().Unmap(), ap.Port()).String()
	default:
		return normalizeAddrString(addr.String())
	}
}

func normalizeAddrString(s string) string {
	if ap, err := netip.ParseAddrPort(s); err == nil {
		return netip.AddrPortFrom(ap.Addr().Unmap(), ap.Port()).String()
	}
	return s
}

// NewRelayForUpstreams forwards to upstreams, each "host:port", tried in order.
func NewRelayForUpstreams(upstreams []string) (*Relay, error) {
	if len(upstreams) == 0 {
		return nil, fmt.Errorf("dns: at least one upstream resolver is required")
	}
	for _, u := range upstreams {
		if _, _, err := net.SplitHostPort(u); err != nil {
			return nil, fmt.Errorf("dns: invalid upstream resolver %q: %w", u, err)
		}
		if _, err := net.ResolveUDPAddr("udp", u); err != nil {
			return nil, fmt.Errorf("dns: invalid upstream resolver %q: %w", u, err)
		}
	}

	slog.Info("DNS relay configured", slog.Any("upstreams", upstreams))

	return &Relay{
		upstreams:    upstreams,
		dialer:       &net.Dialer{Timeout: dnsExchangeTimeout},
		listenPacket: net.ListenPacket,
	}, nil
}

// serveOn serves DNS on netC's sockets, which the caller has already bound,
// and dials upstreams with netC's dialer.
func (r *Relay) serveOn(ctx context.Context, netC *netConn, policy PolicySource, fakeIPs *fakeip.Map) (*Server, error) {
	return newServer(ctx, &serverConfig{upstreams: r.upstreams, policy: policy, metrics: r.metrics, fakeIPs: fakeIPs}, netC)
}

// serveDoHOn serves DNS on netC through the egress PEP. See Relay.ServeDoH.
func (r *Relay) serveDoHOn(ctx context.Context, netC *netConn, exchanger Exchanger, policy PolicySource, policyInPEP bool, fakeIPs *fakeip.Map) (*Server, error) {
	return newDoHServer(ctx, &serverConfig{policy: policy, metrics: r.metrics, fakeIPs: fakeIPs}, netC, exchanger, policyInPEP)
}
