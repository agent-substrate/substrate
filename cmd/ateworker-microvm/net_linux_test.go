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
	"testing"

	"github.com/vishvananda/netlink"

	"go.ate.dev/substrate/internal/ateworker/actornet"
	"go.ate.dev/substrate/internal/atunnel"
	"go.ate.dev/substrate/internal/atunnel/egress"
	"go.ate.dev/substrate/internal/linuxsys"
	"go.ate.dev/substrate/internal/netns"
	"go.ate.dev/substrate/internal/nodepath"
	"go.ate.dev/substrate/internal/resources"
	"go.ate.dev/substrate/internal/roottest"
)

// Hosting an actor that is already hosted replaces its network rather than
// failing on the namespace name it still holds.
func TestHostActorReplacesSameActor(t *testing.T) {
	roottest.Require(t, "creates network namespaces")
	ctx := context.Background()
	egressProxy, err := egress.New(linuxsys.TCPOriginalDestination)
	if err != nil {
		t.Fatal(err)
	}
	service := &AteWorkerService{
		tunnel:    &atunnel.Tunnel{Egress: egressProxy, EgressPort: 15001},
		actors:    map[string]*hostedActor{},
		maxActors: 1,
	}
	const actorUID = "microvm-network-replace"
	t.Cleanup(func() {
		if err := service.unhostActor(ctx, actorUID); err != nil {
			t.Error(err)
		}
	})
	for range 2 {
		if _, err := service.hostActor(ctx, resources.ActorAttribution{UID: actorUID}, false, 0, nil); err != nil {
			t.Fatal(err)
		}
	}
	named, err := netns.GetFromName(nodepath.ActorNetNSName(actorUID))
	if err != nil {
		t.Fatalf("opening replacement namespace by name: %v", err)
	}
	defer named.Close()
	if !named.Equal(service.sandboxNetNS(actorUID)) {
		t.Fatal("namespace name does not refer to the replacement")
	}
}

// tapNetNS gives a test its own namespace to build a tap in.
func tapNetNS(t *testing.T, name string) netns.Handle {
	t.Helper()
	ns, err := netns.CreateNamed(name)
	if err != nil {
		t.Fatalf("creating namespace: %v", err)
	}
	t.Cleanup(func() {
		ns.Close()
		_ = netns.RemoveNamed(name)
	})
	return ns
}

// The tap is the micro-VM's whole boundary: cloud-hypervisor adopts the
// descriptors, and the kernel keeps the interface side, carrying the gateway
// address and the MAC the guest's snapshot froze into its ARP cache.
func TestSetupActorTap(t *testing.T) {
	roottest.Require(t, "creates network namespaces and tap devices")
	ctx := context.Background()
	ns := tapNetNS(t, "microvm-tap-test")

	fds, err := setupActorTap(ctx, ns, "tap0_kata", 1, actornet.IPv4|actornet.IPv6)
	if err != nil {
		t.Fatalf("setupActorTap: %v", err)
	}
	t.Cleanup(func() {
		for _, f := range fds {
			_ = f.Close()
		}
	})
	if len(fds) != 1 {
		t.Errorf("got %d descriptors, want one per queue pair", len(fds))
	}

	if err := netns.Do(ctx, ns, func(context.Context) error {
		link, err := netlink.LinkByName("tap0_kata")
		if err != nil {
			return err
		}
		if got := link.Attrs().HardwareAddr.String(); got != gatewayMAC {
			t.Errorf("tap MAC = %s, want the fixed %s the guest's frozen ARP entry names", got, gatewayMAC)
		}
		if link.Attrs().Flags&1 == 0 { // net.FlagUp
			t.Error("tap is down")
		}
		if got := link.Attrs().MTU; got != actorTapMTU {
			t.Errorf("tap MTU = %d, want %d, the value the guest was snapshotted against", got, actorTapMTU)
		}
		addrs, err := netlink.AddrList(link, netlink.FAMILY_ALL)
		if err != nil {
			return err
		}
		found := map[string]struct{}{}
		for _, a := range addrs {
			found[a.IPNet.String()] = struct{}{}
		}
		for _, want := range []*netlink.Addr{actornet.HostVethAddr, actornet.HostVethIPv6Addr} {
			if _, ok := found[want.IPNet.String()]; !ok {
				t.Errorf("tap addresses = %v, want gateway %s", addrs, want)
			}
		}
		neighbors, err := netlink.NeighList(link.Attrs().Index, netlink.FAMILY_ALL)
		if err != nil {
			return err
		}
		foundNeighbors := map[string]bool{}
		for _, neighbor := range neighbors {
			if neighbor.HardwareAddr.String() == actorGuestMAC && neighbor.State == netlink.NUD_PERMANENT {
				foundNeighbors[neighbor.IP.String()] = true
			}
		}
		for _, want := range []string{actornet.ActorVethIP, actornet.ActorVethIPv6} {
			if !foundNeighbors[want] {
				t.Errorf("tap neighbors = %v, want %s at %s permanent", neighbors, want, actorGuestMAC)
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("inspecting the tap: %v", err)
	}

	if got := actorTapMTUOf(ctx, ns, "tap0_kata"); got != actorTapMTU {
		t.Errorf("actorTapMTUOf = %d, want %d", got, actorTapMTU)
	}
}

// A restore rebuilds the tap in a namespace that may still hold the previous
// one, and cloud-hypervisor needs fresh descriptors for its fd-backed
// virtio-net either way.
func TestSetupActorTapReplacesALeftover(t *testing.T) {
	roottest.Require(t, "creates network namespaces and tap devices")
	ctx := context.Background()
	ns := tapNetNS(t, "microvm-tap-replace")

	first, err := setupActorTap(ctx, ns, "tap0_kata", 1, actornet.IPv4)
	if err != nil {
		t.Fatalf("first setupActorTap: %v", err)
	}
	for _, f := range first {
		defer f.Close()
	}

	second, err := setupActorTap(ctx, ns, "tap0_kata", 2, actornet.IPv4)
	if err != nil {
		t.Fatalf("second setupActorTap over a leftover: %v", err)
	}
	for _, f := range second {
		defer f.Close()
	}
	if len(second) != 2 {
		t.Errorf("got %d descriptors, want one per queue pair", len(second))
	}
	if first[0].Fd() == second[0].Fd() {
		t.Error("the replacement reused the first tap's descriptor")
	}
}
