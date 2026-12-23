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

package actornet

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/netip"
	"sync"

	"go.ate.dev/substrate/internal/atunnel/dns"
	"go.ate.dev/substrate/internal/netns"
	"go.ate.dev/substrate/internal/nodepath"

	"github.com/google/nftables"
	"github.com/google/nftables/binaryutil"
	"github.com/google/nftables/expr"
	"github.com/vishvananda/netlink"
	"golang.org/x/sys/unix"
)

// SandboxNetwork holds a sandbox's runtime and gateway namespaces.
type SandboxNetwork struct {
	// ActorUID is the Actor resource's UID. It names the namespaces, so a
	// teardown can find them again.
	ActorUID string
	// RuntimeNetNS is what the sandbox runs in, whichever runtime that is: the
	// micro-VM's tap lives here, and gVisor claims every interface here and
	// moves their addresses into its own stack.
	RuntimeNetNS netns.Handle
	// GatewayNetNS holds the sandbox's default gateway, DNS relay, and atunnel
	// sockets. This is local to the sandbox, not the external egress gateway.
	// For microVMs it shares RuntimeNetNS.
	//
	// TODO: we hope gVisor can take that same single-namespace shape soon,
	// once runsc can be given one interface rather than claiming every
	// interface in the namespace it runs in.
	GatewayNetNS netns.Handle
}

func (n *SandboxNetwork) holdsNetNS() bool { return n.RuntimeNetNS > 0 }

// SandboxNetworkConfig describes one actor's private networking.
type SandboxNetworkConfig struct {
	ActorUID string
	// Families selects IPv4 or dual-stack networking. Zero defaults to IPv4.
	Families IPFamilies

	// Veth separates gVisor's interfaces from the kernel-owned gateway.
	// MicroVMs use a tap in a single namespace instead.
	Veth bool

	// EgressPort is where atunnel serves this actor. Every TCP connection the
	// actor makes is redirected to it, whatever port it was aimed at.
	EgressPort uint16

	// DNSPolicy supplies the egress policy the actor's DNS queries are checked
	// against. Nil refuses every query. Unused when the egress PEP enforces
	// the DNS policy (--dns-egress-policy=enforce-in-pep).
	DNSPolicy dns.PolicySource
}

// SetupSandboxNetwork creates isolated networking with fixed sandbox addresses.
// gVisor uses a veth pair across runtime and gateway namespaces because it takes
// over every interface in its namespace. MicroVMs use a tap in one namespace.
// nftables at the sandbox's default gateway redirect outbound TCP to atunnel, preserving
// SO_ORIGINAL_DST. Traffic to the gateway address is not redirected, so DNS
// over UDP and TCP reaches the relay's own sockets.
func SetupSandboxNetwork(ctx context.Context, cfg SandboxNetworkConfig) (_ *SandboxNetwork, retErr error) {
	actorUID := cfg.ActorUID
	if actorUID == "" {
		return nil, fmt.Errorf("actornet: actor UID is required")
	}
	if cfg.Families == 0 {
		cfg.Families = IPv4
	}
	if cfg.Families&^(IPv4|IPv6) != 0 {
		return nil, fmt.Errorf("actornet: invalid IP families %d", cfg.Families)
	}
	if !cfg.Families.Has(IPv4) {
		return nil, fmt.Errorf("actornet: IPv4 actor networking is required")
	}

	actorNSName := nodepath.ActorNetNSName(actorUID)
	actorNS, err := netns.CreateNamed(actorNSName)
	if err != nil {
		return nil, fmt.Errorf("while creating the actor netns %s: %w", actorNSName, err)
	}
	defer func() {
		if retErr != nil {
			actorNS.Close()
			_ = netns.RemoveNamed(actorNSName)
		}
	}()
	if err := netns.Do(ctx, actorNS, prepareNamespace); err != nil {
		return nil, err
	}

	// Without a veth, atunnel shares the namespace with the runtime's tap.
	atunnelNS := actorNS
	if cfg.Veth {
		outer, err := setupVethPair(ctx, cfg, actorNS)
		if err != nil {
			return nil, err
		}
		defer func() {
			if retErr != nil {
				outer.Close()
				_ = netns.RemoveNamed(SandboxGatewayNetNSName(cfg.ActorUID))
			}
		}()
		atunnelNS = outer
	}
	if err := installEgressRules(atunnelNS, cfg.EgressPort, cfg.Families); err != nil {
		return nil, err
	}

	return &SandboxNetwork{
		ActorUID:     actorUID,
		RuntimeNetNS: actorNS,
		GatewayNetNS: atunnelNS,
	}, nil
}

// prepareNamespace pins sandboxSysctls and brings up lo. It must run before
// the namespace has any link but lo: a link copies conf/default when it is
// created, and a later write to conf/default does not reach links whose
// settings the node had set explicitly.
func prepareNamespace(context.Context) error {
	if err := netns.SetSysctls(sandboxSysctls...); err != nil {
		return err
	}
	// lo carries the namespace's own traffic. gVisor builds the actor's
	// loopback from it.
	return linkUp("lo")
}

// sandboxSysctls are set in every sandbox namespace, in this order. A new
// namespace copies its IPv4 conf/all and conf/default from the node, where
// kube-proxy and CNI plugins set their own values, and takes the kernel's
// IPv6 defaults. Neither suits a link with an untrusted actor on the other end.
var sandboxSysctls = []netns.Sysctl{
	// atunnel answers the actor's DNS on 53, and the worker holds no
	// CAP_NET_BIND_SERVICE. Per-namespace, so it grants nothing outside.
	{Key: "net/ipv4/ip_unprivileged_port_start", Value: "0"},
	// Nothing in a sandbox namespace routes. The forward chain in
	// installEgressRules backs this up.
	{Key: "net/ipv4/conf/all/forwarding", Value: "0"},
	{Key: "net/ipv4/conf/default/forwarding", Value: "0"},
	{Key: "net/ipv6/conf/all/forwarding", Value: "0"},
	{Key: "net/ipv6/conf/default/forwarding", Value: "0"},
	// conf/all/accept_redirects defaults to 1 and the kernel sets it back to
	// 1 whenever conf/all/forwarding changes to 0, so it comes after
	// forwarding. With forwarding off the kernel takes ICMP redirects when
	// either conf/all or the interface allows them.
	{Key: "net/ipv4/conf/all/accept_redirects", Value: "0"},
	{Key: "net/ipv4/conf/default/accept_redirects", Value: "0"},
	// kube-proxy's iptables mode enables this on nodes. It would deliver
	// actor packets addressed to 127.0.0.0/8 to sockets in the gateway
	// namespace.
	{Key: "net/ipv4/conf/all/route_localnet", Value: "0"},
	{Key: "net/ipv4/conf/default/route_localnet", Value: "0"},
	// Drop packets from the actor that claim a gateway address as their
	// source, carry a source route, or come from outside the /30.
	{Key: "net/ipv4/conf/all/accept_local", Value: "0"},
	{Key: "net/ipv4/conf/default/accept_local", Value: "0"},
	{Key: "net/ipv4/conf/all/accept_source_route", Value: "0"},
	{Key: "net/ipv4/conf/default/accept_source_route", Value: "0"},
	{Key: "net/ipv4/conf/all/rp_filter", Value: "1"},
	{Key: "net/ipv4/conf/default/rp_filter", Value: "1"},
	// Don't take router advertisements or redirects from the actor. IPv6
	// reads both only from the link's own copy, which it takes from
	// conf/default when the link is created.
	{Key: "net/ipv6/conf/default/accept_ra", Value: "0"},
	{Key: "net/ipv6/conf/default/accept_redirects", Value: "0"},
}

// setupVethPair creates the gateway namespace and the veth pair joining it to
// actorNS. The caller owns the returned handle and its name.
func setupVethPair(ctx context.Context, cfg SandboxNetworkConfig, actorNS netns.Handle) (_ netns.Handle, retErr error) {
	gatewayNSName := SandboxGatewayNetNSName(cfg.ActorUID)
	outer, err := netns.CreateNamed(gatewayNSName)
	if err != nil {
		return 0, fmt.Errorf("while creating the outer netns %s: %w", gatewayNSName, err)
	}
	defer func() {
		if retErr != nil {
			outer.Close()
			_ = netns.RemoveNamed(gatewayNSName)
		}
	}()

	// Keep the kernel-owned peer outside gVisor's namespace.
	if err := netns.Do(ctx, outer, func(ctx context.Context) error {
		if err := prepareNamespace(ctx); err != nil {
			return err
		}
		veth := &netlink.Veth{
			LinkAttrs: netlink.LinkAttrs{Name: gatewayVethName, NumTxQueues: 1, NumRxQueues: 1},
			PeerName:  ActorVethName,
			// Create the peer directly in the actor's namespace. Moving a
			// netdev across namespaces afterwards costs several times the
			// whole setup, all of it under the global RTNL lock, and this
			// runs on the resume path.
			PeerNamespace: netlink.NsFd(int(actorNS)),
		}
		if err := netlink.LinkAdd(veth); err != nil {
			return fmt.Errorf("while creating the veth pair: %w", err)
		}
		atSide, err := netlink.LinkByName(gatewayVethName)
		if err != nil {
			return err
		}
		if err := netlink.AddrReplace(atSide, HostVethAddr); err != nil {
			return fmt.Errorf("while assigning the atunnel-side IPv4 address: %w", err)
		}
		if cfg.Families.Has(IPv6) {
			if err := netlink.AddrReplace(atSide, HostVethIPv6Addr); err != nil {
				return fmt.Errorf("while assigning the atunnel-side IPv6 address: %w", err)
			}
		}
		if err := netlink.LinkSetUp(atSide); err != nil {
			return err
		}
		return nil
	}); err != nil {
		return 0, err
	}

	// gVisor imports these addresses and routes into its network stack.
	if err := netns.Do(ctx, actorNS, func(context.Context) error {
		eth0, err := netlink.LinkByName(ActorVethName)
		if err != nil {
			return err
		}
		if err := netlink.AddrReplace(eth0, ActorVethAddr); err != nil {
			return fmt.Errorf("while assigning the actor IPv4 address: %w", err)
		}
		if cfg.Families.Has(IPv6) {
			if err := netlink.AddrReplace(eth0, ActorVethIPv6Addr); err != nil {
				return fmt.Errorf("while assigning the actor IPv6 address: %w", err)
			}
		}
		if err := netlink.LinkSetUp(eth0); err != nil {
			return err
		}
		if err := netlink.RouteReplace(&netlink.Route{LinkIndex: eth0.Attrs().Index, Gw: ActorVethGwIP}); err != nil {
			return err
		}
		if cfg.Families.Has(IPv6) {
			if err := netlink.RouteReplace(&netlink.Route{LinkIndex: eth0.Attrs().Index, Gw: ActorVethIPv6GwIP}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return 0, err
	}
	return outer, nil
}

func linkUp(name string) error {
	link, err := netlink.LinkByName(name)
	if err != nil {
		return err
	}
	return netlink.LinkSetUp(link)
}

// installEgressRules filters both IP families, then redirects enabled families'
// TCP egress to atunnel. The actor's own subnet is excluded so ingress replies
// and DNS reach their local sockets.
func installEgressRules(ns netns.Handle, egressPort uint16, families IPFamilies) error {
	const (
		icmpDestinationUnreachable                  = 0
		icmpDestinationAdministrativelyProhibited   = 13
		icmpv6DestinationAdministrativelyProhibited = 1
		icmpv6NeighborSolicitation                  = 135
		icmpv6NeighborAdvertisement                 = 136
	)

	if egressPort == 0 {
		return fmt.Errorf("actornet: atunnel egress port is required")
	}
	c, err := nftables.New(nftables.WithNetNSFd(int(ns)))
	if err != nil {
		return fmt.Errorf("while opening nftables in the actor namespace: %w", err)
	}
	defer func() { _ = c.CloseLasting() }()

	for _, family := range []struct {
		flag        IPFamilies
		tableFamily nftables.TableFamily
		name        string
		addressLen  uint32
		dstOffset   uint32
		rejectCode  uint8
		subnet      netip.Prefix
		linkLocal   netip.Prefix
	}{
		{IPv4, nftables.TableFamilyIPv4, "worker-actor", 4, 16, icmpDestinationAdministrativelyProhibited, netip.MustParsePrefix(ActorVethSubnet), netip.MustParsePrefix("169.254.0.0/16")},
		{IPv6, nftables.TableFamilyIPv6, "worker-actor-v6", 16, 24, icmpv6DestinationAdministrativelyProhibited, netip.MustParsePrefix(ActorVethIPv6Subnet), netip.MustParsePrefix("fe80::/10")},
	} {
		table := c.AddTable(&nftables.Table{Family: family.tableFamily, Name: family.name})
		// Backs up the forwarding sysctls: nothing in this namespace is routed.
		dropPolicy := nftables.ChainPolicyDrop
		c.AddChain(&nftables.Chain{
			Name: "forward", Table: table, Type: nftables.ChainTypeFilter,
			Hooknum: nftables.ChainHookForward, Priority: nftables.ChainPriorityFilter,
			Policy: &dropPolicy,
		})
		filter := c.AddChain(&nftables.Chain{
			Name: "disallowed-egress", Table: table, Type: nftables.ChainTypeFilter,
			Hooknum: nftables.ChainHookPrerouting, Priority: nftables.ChainPriorityRaw,
		})
		// Accept the actor subnet and IPv6 neighbor discovery, reject link-local
		// and non-TCP traffic, then redirect other TCP traffic to atunnel.
		subnetMask := net.CIDRMask(family.subnet.Bits(), int(family.addressLen*8))
		subnetBase := family.subnet.Addr().AsSlice()
		c.AddRule(&nftables.Rule{Table: table, Chain: filter, Exprs: []expr.Any{
			&expr.Payload{DestRegister: 1, Base: expr.PayloadBaseNetworkHeader, Offset: family.dstOffset, Len: family.addressLen},
			&expr.Bitwise{SourceRegister: 1, DestRegister: 1, Len: family.addressLen, Mask: subnetMask, Xor: make([]byte, family.addressLen)},
			&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: subnetBase},
			&expr.Verdict{Kind: expr.VerdictAccept},
		}})
		if family.flag == IPv6 {
			for _, messageType := range []byte{icmpv6NeighborSolicitation, icmpv6NeighborAdvertisement} {
				expressions := append(l4ProtocolEqual(unix.IPPROTO_ICMPV6),
					&expr.Payload{DestRegister: 1, Base: expr.PayloadBaseTransportHeader, Offset: 0, Len: 1},
					&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: []byte{messageType}},
					&expr.Verdict{Kind: expr.VerdictAccept},
				)
				c.AddRule(&nftables.Rule{Table: table, Chain: filter, Exprs: expressions})
			}
		}
		linkLocalMask := net.CIDRMask(family.linkLocal.Bits(), int(family.addressLen*8))
		c.AddRule(&nftables.Rule{Table: table, Chain: filter, Exprs: []expr.Any{
			&expr.Payload{DestRegister: 1, Base: expr.PayloadBaseNetworkHeader, Offset: family.dstOffset, Len: family.addressLen},
			&expr.Bitwise{SourceRegister: 1, DestRegister: 1, Len: family.addressLen, Mask: linkLocalMask, Xor: make([]byte, family.addressLen)},
			&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: family.linkLocal.Addr().AsSlice()},
			&expr.Reject{Type: unix.NFT_REJECT_ICMP_UNREACH, Code: family.rejectCode},
		}})
		c.AddRule(&nftables.Rule{Table: table, Chain: filter, Exprs: append(l4ProtocolNotEqual(unix.IPPROTO_TCP),
			&expr.Reject{Type: unix.NFT_REJECT_ICMP_UNREACH, Code: icmpDestinationUnreachable},
		)})

		if !families.Has(family.flag) {
			continue
		}
		prerouting := c.AddChain(&nftables.Chain{
			Name: "prerouting", Table: table, Type: nftables.ChainTypeNAT,
			Hooknum: nftables.ChainHookPrerouting, Priority: nftables.ChainPriorityNATDest,
		})
		expressions := []expr.Any{
			&expr.Payload{DestRegister: 1, Base: expr.PayloadBaseNetworkHeader, Offset: family.dstOffset, Len: family.addressLen},
			&expr.Bitwise{SourceRegister: 1, DestRegister: 1, Len: family.addressLen, Mask: subnetMask, Xor: make([]byte, family.addressLen)},
			&expr.Cmp{Op: expr.CmpOpNeq, Register: 1, Data: subnetBase},
		}
		expressions = append(expressions, l4ProtocolEqual(unix.IPPROTO_TCP)...)
		expressions = append(expressions,
			&expr.Immediate{Register: 1, Data: binaryutil.BigEndian.PutUint16(egressPort)},
			&expr.Redir{RegisterProtoMin: 1},
		)
		c.AddRule(&nftables.Rule{Table: table, Chain: prerouting, Exprs: expressions})
	}

	if err := c.Flush(); err != nil {
		return fmt.Errorf("while installing the actor egress redirect: %w", err)
	}
	return nil
}

// gatewayVethName is the veth peer in the gateway namespace.
const gatewayVethName = "atside"

// SandboxGatewayNetNSName names the namespace holding the veth peer and atunnel's
// sockets for one actor.
func SandboxGatewayNetNSName(actorUID string) string {
	return nodepath.ActorNetNSName(actorUID) + "-at"
}

// CleanupSandboxNetwork closes namespace handles and removes their names.
func CleanupSandboxNetwork(network *SandboxNetwork) error {
	if network == nil {
		return nil
	}
	var errs error
	// Compare before Close sets the handle to -1; microVMs share one descriptor.
	separateNS := network.GatewayNetNS != network.RuntimeNetNS
	if network.holdsNetNS() {
		if err := network.RuntimeNetNS.Close(); err != nil {
			errs = errors.Join(errs, fmt.Errorf("while closing the sandbox netns: %w", err))
		}
	}
	if separateNS && network.GatewayNetNS > 0 {
		if err := network.GatewayNetNS.Close(); err != nil {
			errs = errors.Join(errs, fmt.Errorf("while closing the gateway netns: %w", err))
		}
	}
	// Deleting the namespaces takes any veth pair with them.
	for _, name := range []string{nodepath.ActorNetNSName(network.ActorUID), SandboxGatewayNetNSName(network.ActorUID)} {
		if err := netns.RemoveNamed(name); err != nil {
			errs = errors.Join(errs, fmt.Errorf("while deleting netns %s: %w", name, err))
		}
	}
	return errs
}

// sandboxTunnel binds an actor's egress proxy and DNS relay into its sandbox
// gateway namespace. Satisfied by *atunnel.ActorSandbox; an interface so this
// package does not depend on atunnel.
type sandboxTunnel interface {
	Bind(actorUID string) (func(context.Context, net.Listener) error, error)
	ServeDNS(ctx context.Context, ns netns.Handle, policy dns.PolicySource) (*dns.Server, error)
	Close()
}

// serveSandboxEgress serves redirected TCP in the gateway namespace.
// Closing the returned listeners stops accepting new connections.
func serveSandboxEgress(ctx context.Context, tunnel sandboxTunnel, actorUID string, ns netns.Handle, ports []uint16) ([]io.Closer, []func(), error) {
	listeners, err := netns.Listen(ctx, ns, ports)
	if err != nil {
		return nil, nil, fmt.Errorf("while opening actor egress listeners: %w", err)
	}
	// Bound before anything is served, so a connection accepted here cannot
	// pick up a later activation's credentials.
	serveBound, err := tunnel.Bind(actorUID)
	if err != nil || serveBound == nil {
		for _, listener := range listeners {
			_ = listener.Close()
		}
		return nil, nil, err
	}
	serve := make([]func(), 0, len(listeners))
	closers := make([]io.Closer, 0, len(listeners))
	for _, l := range listeners {
		closers = append(closers, l)
		serve = append(serve, func() {
			// Background rather than the caller's context: these outlive the
			// activation and are stopped by closing the listener.
			if err := serveBound(context.Background(), l); err != nil {
				slog.WarnContext(ctx, "Sandbox egress listener stopped", slog.Any("err", err))
			}
		})
	}
	return closers, serve, nil
}

// SandboxSession owns a sandbox's network and serving sockets.
type SandboxSession struct {
	Network *SandboxNetwork

	mu          sync.Mutex
	dns         *dns.Server
	sockets     []io.Closer
	closeTunnel func()
	// serving counts the egress goroutines, so Close can wait for them rather
	// than just closing their sockets. dns.Server waits for its own.
	serving sync.WaitGroup
}

// ServeSandbox builds a sandbox's network and serves egress and DNS from its
// gateway namespace. A nil tunnel leaves both unserved, which fails closed.
// DNS queries are checked against the policy cfg.DNSPolicy supplies, unless
// the egress PEP enforces the DNS policy.
func ServeSandbox(ctx context.Context, cfg SandboxNetworkConfig, tunnel sandboxTunnel) (_ *SandboxSession, retErr error) {
	network, err := SetupSandboxNetwork(ctx, cfg)
	if err != nil {
		if tunnel != nil {
			tunnel.Close()
		}
		return nil, err
	}
	session := &SandboxSession{Network: network}
	if tunnel != nil {
		session.closeTunnel = tunnel.Close
	}
	defer func() {
		if retErr != nil {
			_ = session.Close(ctx)
		}
	}()

	if tunnel != nil {
		dnsServer, err := tunnel.ServeDNS(ctx, network.GatewayNetNS, cfg.DNSPolicy)
		if err != nil {
			return nil, err
		}
		session.dns = dnsServer

		// Egress last: its binding is released by the serve goroutine, so nothing
		// may fail between binding and starting it.
		closers, serveEgress, err := serveSandboxEgress(ctx, tunnel, cfg.ActorUID, network.GatewayNetNS, []uint16{cfg.EgressPort})
		if err != nil {
			return nil, err
		}
		session.sockets = append(session.sockets, closers...)
		// Started here rather than inside the helper so the session owns them
		// and Close can report when they have stopped.
		for _, fn := range serveEgress {
			session.serving.Add(1)
			go func() {
				defer session.serving.Done()
				fn()
			}()
		}
	}
	return session, nil
}

// Close cancels the work in flight, closes the sockets, waits for the serving
// goroutines, then removes the namespaces. ctx bounds only the wait; the
// namespaces go either way, since leaving them wedges the next activation.
// Idempotent, and every step's error is returned.
func (s *SandboxSession) Close(ctx context.Context) error {
	s.mu.Lock()
	dnsServer, sockets, network, closeTunnel := s.dns, s.sockets, s.Network, s.closeTunnel
	s.dns, s.sockets, s.Network, s.closeTunnel = nil, nil, nil, nil
	s.mu.Unlock()

	var errs error
	for _, c := range sockets {
		if err := c.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			errs = errors.Join(errs, err)
		}
	}
	if dnsServer != nil {
		errs = errors.Join(errs, dnsServer.Stop(ctx))
	}

	stopped := make(chan struct{})
	go func() {
		s.serving.Wait()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-ctx.Done():
		errs = errors.Join(errs, fmt.Errorf("while waiting for the sandbox's serving goroutines: %w", ctx.Err()))
	}

	if closeTunnel != nil {
		closeTunnel()
	}
	if network != nil {
		errs = errors.Join(errs, CleanupSandboxNetwork(network))
	}
	return errs
}

// SessionHolder is the one sandbox session a worker is serving, for the workers
// to share what is otherwise the same locking, replacement and dialing in both.
type SessionHolder struct {
	mu      sync.Mutex
	session *SandboxSession
}

// Replace closes whatever session is held and installs next. A previous
// actor's session can still be here if its teardown never ran, and overwriting
// it would leak both namespaces, their /run/netns mounts and the goroutines
// serving them.
func (h *SessionHolder) Replace(ctx context.Context, next *SandboxSession) error {
	if err := h.Close(ctx); err != nil {
		return fmt.Errorf("while releasing the previous sandbox network: %w", err)
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.session = next
	return nil
}

// Session is what is held, or nil between activations.
func (h *SessionHolder) Session() *SandboxSession {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.session
}

// Close releases the held session, if any.
func (h *SessionHolder) Close(ctx context.Context) error {
	h.mu.Lock()
	session := h.session
	h.session = nil
	h.mu.Unlock()
	if session == nil {
		return nil
	}
	return session.Close(ctx)
}

// Dialer reaches whichever sandbox is held when the dial happens.
func (h *SessionHolder) Dialer() func(context.Context, string, string) (net.Conn, error) {
	return func(ctx context.Context, network, address string) (net.Conn, error) {
		session := h.Session()
		if session == nil {
			return nil, errors.New("no actor is active on this worker")
		}
		return session.Dialer()(ctx, network, address)
	}
}

// Dialer reaches the sandbox from the gateway namespace, the only place its
// address is routable.
func (s *SandboxSession) Dialer() func(context.Context, string, string) (net.Conn, error) {
	return func(ctx context.Context, network, address string) (net.Conn, error) {
		s.mu.Lock()
		if s.Network == nil {
			s.mu.Unlock()
			return nil, net.ErrClosed
		}
		fd, err := unix.FcntlInt(uintptr(s.Network.GatewayNetNS), unix.F_DUPFD_CLOEXEC, 0)
		s.mu.Unlock()
		if err != nil {
			return nil, fmt.Errorf("while retaining the sandbox namespace: %w", err)
		}
		ns := netns.Handle(fd)
		defer ns.Close()
		return netns.Dialer(ns)(ctx, network, address)
	}
}
