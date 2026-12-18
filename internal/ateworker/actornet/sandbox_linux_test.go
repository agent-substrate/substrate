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
	"io/fs"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/nftables"
	"github.com/google/nftables/expr"
	"github.com/vishvananda/netlink"
	"go.ate.dev/substrate/internal/nodepath"
	"golang.org/x/sys/unix"

	"go.ate.dev/substrate/internal/netns"
	"go.ate.dev/substrate/internal/roottest"
	"go.ate.dev/substrate/internal/testgolden"
)

const testEgressPort = 15001

func TestSandboxSessionDialerAfterClose(t *testing.T) {
	session := &SandboxSession{}
	dial := session.Dialer()
	if err := session.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := dial(context.Background(), "tcp", "127.0.0.1:1"); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("dial after close: got %v, want closed", err)
	}
}

func TestSandboxSessionDialerConcurrentClose(t *testing.T) {
	roottest.Require(t, "creates network namespaces")
	session, err := ServeSandbox(context.Background(), SandboxNetworkConfig{
		ActorUID: "concurrent-close", EgressPort: testEgressPort,
	}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = session.Close(context.Background()) })
	dial := session.Dialer()
	start := make(chan struct{})
	var workers sync.WaitGroup
	for range 32 {
		workers.Add(1)
		go func() {
			defer workers.Done()
			<-start
			for range 32 {
				conn, err := dial(context.Background(), "udp", "127.0.0.1:9")
				if err != nil {
					if !errors.Is(err, net.ErrClosed) {
						t.Errorf("dial during close: %v", err)
					}
					return
				}
				_ = conn.Close()
			}
		}()
	}
	close(start)
	if err := session.Close(context.Background()); err != nil {
		t.Error(err)
	}
	workers.Wait()
}

func TestSetupSandboxNetwork(t *testing.T) {
	roottest.Require(t, "creates network namespaces")
	ctx := context.Background()

	type actor struct {
		net  *testSandboxNetwork
		body string
	}
	actors := map[string]*actor{}
	for _, uid := range []string{"11111111-1111-1111-1111-111111111111", "22222222-2222-2222-2222-222222222222"} {
		n, err := setupTestSandboxNetwork(t, ctx, SandboxNetworkConfig{ActorUID: uid, Veth: true, EgressPort: testEgressPort})
		if err != nil {
			t.Fatalf("SetupSandboxNetwork(%s): %v", uid, err)
		}

		// The actor's app, bound where a real one binds, inside its namespace.
		var lis net.Listener
		if err := netns.Do(ctx, n.actorNS, func(context.Context) error {
			l, err := net.Listen("tcp", net.JoinHostPort(ActorVethIP, "80"))
			lis = l
			return err
		}); err != nil {
			t.Fatalf("actor %s listen: %v", uid, err)
		}
		t.Cleanup(func() { lis.Close() })
		body := "i-am-" + uid[:8]
		go http.Serve(lis, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			io.WriteString(w, body)
		}))
		actors[uid] = &actor{net: n, body: body}
	}

	// Reaching each actor is a matter of which namespace the dial is made from.
	for uid, a := range actors {
		client := &http.Client{Transport: &http.Transport{DialContext: netns.Dialer(a.net.actorNS)}, Timeout: 5 * time.Second}
		resp, err := client.Get((&url.URL{Scheme: "http", Host: net.JoinHostPort(ActorVethIP, "80")}).String())
		if err != nil {
			t.Fatalf("reaching actor %s: %v", uid, err)
		}
		got, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if string(got) != a.body {
			t.Errorf("actor %s answered %q, want %q", uid, got, a.body)
		}
	}

	// Sandbox addresses must not be reachable from the worker namespace.
	direct := &http.Client{Timeout: 2 * time.Second}
	if _, err := direct.Get("http://" + net.JoinHostPort(ActorVethIP, "80")); err == nil {
		t.Error("the worker namespace reached an actor directly; addresses are not isolated")
	}
}

func TestSetupSandboxNetworkRejectsIPv6Only(t *testing.T) {
	_, err := SetupSandboxNetwork(context.Background(), SandboxNetworkConfig{
		ActorUID: "ipv6-only", EgressPort: testEgressPort, Families: IPv6,
	})
	if err == nil || !strings.Contains(err.Error(), "IPv4 actor networking is required") {
		t.Fatalf("SetupSandboxNetwork() error = %v, want IPv4 requirement", err)
	}
}

func TestSetupSandboxNetworkUsesSelectedFamilies(t *testing.T) {
	roottest.Require(t, "creates network namespaces")
	ctx := context.Background()
	for _, tc := range []struct {
		name     string
		uid      string
		families IPFamilies
		want4    bool
		want6    bool
	}{
		{"IPv4", "14141414-1414-1414-1414-141414141414", IPv4, true, false},
		{"dual stack", "46464646-4646-4646-4646-464646464646", IPv4 | IPv6, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n, err := SetupSandboxNetwork(ctx, SandboxNetworkConfig{
				ActorUID: tc.uid, Veth: true, EgressPort: testEgressPort, Families: tc.families,
			})
			if err != nil {
				t.Fatalf("SetupSandboxNetwork: %v", err)
			}
			t.Cleanup(func() { CleanupSandboxNetwork(n) })

			if err := netns.Do(ctx, n.NetNS, func(context.Context) error {
				link, err := netlink.LinkByName(ActorVethName)
				if err != nil {
					return err
				}
				addrs, err := netlink.AddrList(link, netlink.FAMILY_ALL)
				if err != nil {
					return err
				}
				got4, got6 := false, false
				for _, addr := range addrs {
					if addr.IP.To4() != nil {
						if addr.IP.String() == ActorVethIP {
							got4 = true
						}
						continue
					}
					if addr.IP.String() == ActorVethIPv6 {
						got6 = true
						if addr.Flags&unix.IFA_F_TENTATIVE != 0 {
							t.Error("actor IPv6 address is tentative")
						}
					}
				}
				if got4 != tc.want4 || got6 != tc.want6 {
					t.Errorf("actor addresses include IPv4=%v IPv6=%v, want IPv4=%v IPv6=%v", got4, got6, tc.want4, tc.want6)
				}
				routes, err := netlink.RouteList(link, netlink.FAMILY_ALL)
				if err != nil {
					return err
				}
				default4, default6 := false, false
				for _, route := range routes {
					if route.Gw == nil {
						continue
					}
					if route.Dst != nil {
						ones, _ := route.Dst.Mask.Size()
						if ones != 0 {
							continue
						}
					}
					if route.Gw.To4() != nil {
						default4 = true
					} else {
						default6 = true
					}
				}
				if default4 != tc.want4 || default6 != tc.want6 {
					t.Errorf("default routes include IPv4=%v IPv6=%v, want IPv4=%v IPv6=%v", default4, default6, tc.want4, tc.want6)
				}
				return nil
			}); err != nil {
				t.Fatalf("inspecting actor network: %v", err)
			}
		})
	}
}

func TestActorEgressIsFailClosedWithoutAtunnel(t *testing.T) {
	roottest.Require(t, "creates network namespaces")
	ctx := context.Background()

	n, err := setupTestSandboxNetwork(t, ctx, SandboxNetworkConfig{
		ActorUID: "33333333-3333-3333-3333-333333333333", Veth: true, EgressPort: testEgressPort,
	})
	if err != nil {
		t.Fatalf("SetupSandboxNetwork: %v", err)
	}

	for _, destination := range []string{"93.184.216.34:443", "93.184.216.34:8080"} {
		if err := netns.Do(ctx, n.actorNS, func(context.Context) error {
			c, err := net.DialTimeout("tcp", destination, 3*time.Second)
			if err != nil {
				return err
			}
			c.Close()
			return nil
		}); err == nil {
			t.Errorf("the actor reached %s with no atunnel listening; egress is not fail-closed", destination)
		}
	}
}

func TestIngressCrossesThePairWhileEgressIsCaptured(t *testing.T) {
	roottest.Require(t, "creates network namespaces")
	ctx := context.Background()

	n, err := setupTestSandboxNetwork(t, ctx, SandboxNetworkConfig{ActorUID: "44444444-4444-4444-4444-444444444444", Veth: true, EgressPort: testEgressPort})
	if err != nil {
		t.Fatalf("SetupSandboxNetwork: %v", err)
	}

	var app net.Listener
	if err := netns.Do(ctx, n.actorNS, func(context.Context) error {
		l, e := net.Listen("tcp", net.JoinHostPort(ActorVethIP, "80"))
		app = l
		return e
	}); err != nil {
		t.Fatalf("actor listen: %v", err)
	}
	defer app.Close()
	go func() {
		for {
			c, e := app.Accept()
			if e != nil {
				return
			}
			io.WriteString(c, "the-actor")
			c.Close()
		}
	}()

	dial := netns.Dialer(n.NetNS)
	c, err := dial(ctx, "tcp", net.JoinHostPort(ActorVethIP, "80"))
	if err != nil {
		t.Fatalf("ingress dial: %v", err)
	}
	got, _ := io.ReadAll(c)
	c.Close()
	if string(got) != "the-actor" {
		t.Errorf("ingress reached %q, want %q", got, "the-actor")
	}

	// An unopened port must be refused, not redirected to atunnel.
	cctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if c2, e := dial(cctx, "tcp", net.JoinHostPort(ActorVethIP, "81")); e == nil {
		c2.Close()
		t.Error("a port with no listener was accepted, so ingress is not reaching the sandbox")
	}
}

// This tests namespace setup only; testing microVM egress requires a tap.
func TestSetupSandboxNetworkWithoutVeth(t *testing.T) {
	roottest.Require(t, "creates network namespaces")
	ctx := context.Background()

	n, err := setupTestSandboxNetwork(t, ctx, SandboxNetworkConfig{
		ActorUID:   "77777777-7777-7777-7777-777777777777",
		EgressPort: testEgressPort,
	})
	if err != nil {
		t.Fatalf("SetupSandboxNetwork: %v", err)
	}

	if n.NetNS != n.actorNS {
		t.Errorf("got a second namespace (%v vs %v); this shape needs one", n.NetNS, n.actorNS)
	}

	// No veth was built, so nothing but lo is here until the tap arrives.
	if err := netns.Do(ctx, n.actorNS, func(context.Context) error {
		links, err := netlink.LinkList()
		if err != nil {
			return err
		}
		for _, l := range links {
			if l.Attrs().Name != "lo" {
				t.Errorf("unexpected interface %q in the actor namespace", l.Attrs().Name)
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("listing links: %v", err)
	}
}

func TestSetupSucceedsOverALeftoverNamespace(t *testing.T) {
	roottest.Require(t, "creates network namespaces")
	ctx := context.Background()
	const uid = "aaaaaaaa-0000-0000-0000-00000000000a"
	cfg := SandboxNetworkConfig{ActorUID: uid, Veth: true, EgressPort: testEgressPort}

	first, err := SetupSandboxNetwork(ctx, cfg)
	if err != nil {
		t.Fatalf("first SetupSandboxNetwork: %v", err)
	}
	// Simulate interrupted teardown by leaving the namespace names mounted.
	first.NetNS.Close()
	if _, err := os.Stat("/var/run/netns/" + nodepath.ActorNetNSName(uid)); err != nil {
		t.Fatalf("expected leftover netns: %v", err)
	}

	second, err := SetupSandboxNetwork(ctx, cfg)
	if err != nil {
		t.Fatalf("the actor is wedged by its own leftover namespace: %v", err)
	}
	t.Cleanup(func() { CleanupSandboxNetwork(second) })

	if err := netns.Do(ctx, second.NetNS, func(context.Context) error {
		if _, err := netlink.LinkByName(ActorVethName); err != nil {
			return fmt.Errorf("actor interface missing after reuse: %w", err)
		}
		return nil
	}); err != nil {
		t.Error(err)
	}
}

// Check from the gateway: a successful UDP send from the actor does not prove delivery.
func TestActorUDPHasNowhereToGoBeyondTheNamespacePair(t *testing.T) {
	roottest.Require(t, "creates network namespaces")
	ctx := context.Background()

	n, err := setupTestSandboxNetwork(t, ctx, SandboxNetworkConfig{
		ActorUID: "bbbbbbbb-0000-0000-0000-00000000000b", Veth: true, EgressPort: testEgressPort,
	})
	if err != nil {
		t.Fatalf("SetupSandboxNetwork: %v", err)
	}

	for _, destination := range []string{"93.184.216.34:443", "93.184.216.34:53"} {
		if err := netns.Do(ctx, n.NetNS, func(context.Context) error {
			c, err := net.Dial("udp", destination)
			if err != nil {
				return err
			}
			defer c.Close()
			_, err = c.Write([]byte("probe"))
			return err
		}); err == nil {
			t.Errorf("the atunnel namespace can reach %s over UDP; actor UDP could follow it out", destination)
		}
	}
}

func TestCleanupClosesEachDescriptorOnce(t *testing.T) {
	roottest.Require(t, "creates network namespaces")
	network, err := SetupSandboxNetwork(context.Background(), SandboxNetworkConfig{
		ActorUID:   "close-once",
		EgressPort: 15001,
	})
	if err != nil {
		t.Fatal(err)
	}

	// A second close of the same descriptor reports EBADF.
	if err := CleanupSandboxNetwork(network); err != nil {
		t.Fatalf("CleanupSandboxNetwork closed a descriptor twice: %v", err)
	}
}

// slowEgress holds its serving goroutine open until released, so a test can
// tell whether Close waits for serving to stop or merely closes the sockets.
type slowEgress struct{ release chan struct{} }

func (e *slowEgress) Bind(string) (func(context.Context, net.Listener) error, error) {
	return func(_ context.Context, l net.Listener) error {
		<-e.release
		return l.Close()
	}, nil
}

// Close's contract is that serving has stopped when it returns, not just that
// the sockets are shut: a caller tearing an actor down needs the worker's
// capacity back.
func TestSessionCloseWaitsForServingToStop(t *testing.T) {
	roottest.Require(t, "creates network namespaces")
	egress := &slowEgress{release: make(chan struct{})}
	session, err := ServeSandbox(context.Background(), SandboxNetworkConfig{
		ActorUID: "close-waits", EgressPort: testEgressPort,
	}, egress, nil)
	if err != nil {
		t.Fatal(err)
	}

	returned := make(chan error, 1)
	go func() { returned <- session.Close(context.Background()) }()
	select {
	case <-returned:
		t.Fatal("Close returned while the session was still serving")
	case <-time.After(250 * time.Millisecond):
	}

	close(egress.release)
	select {
	case err := <-returned:
		if err != nil {
			t.Errorf("Close: %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Error("Close did not return after serving stopped")
	}
}

// A caller that cannot wait forever gets its deadline back as an error, and
// the namespaces are still removed -- leaving them would wedge the next
// activation of this actor.
func TestSessionCloseReportsAWaitItCouldNotFinish(t *testing.T) {
	roottest.Require(t, "creates network namespaces")
	egress := &slowEgress{release: make(chan struct{})}
	defer close(egress.release)
	session, err := ServeSandbox(context.Background(), SandboxNetworkConfig{
		ActorUID: "close-deadline", EgressPort: testEgressPort,
	}, egress, nil)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if err := session.Close(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Close = %v, want the deadline reported", err)
	}
	if _, err := netns.GetFromName(nodepath.ActorNetNSName("close-deadline")); err == nil {
		t.Error("the namespace survived a Close whose wait timed out")
	}
}

// Both sandbox shapes turn forwarding off and drop at the forward hook, whatever
// the node's own setting is.
func TestSandboxNamespacesDoNotForward(t *testing.T) {
	roottest.Require(t, "creates network namespaces")
	ctx := context.Background()

	for _, tc := range []struct {
		name string
		uid  string
		veth bool
	}{
		{"veth", "cccccccc-0000-0000-0000-00000000000c", true},
		{"tap", "dddddddd-0000-0000-0000-00000000000d", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n, err := SetupSandboxNetwork(ctx, SandboxNetworkConfig{ActorUID: tc.uid, Veth: tc.veth, EgressPort: testEgressPort, Families: IPv4})
			if err != nil {
				t.Fatalf("SetupSandboxNetwork: %v", err)
			}
			t.Cleanup(func() { CleanupSandboxNetwork(n) })

			if err := netns.Do(ctx, n.NetNS, func(context.Context) error {
				for _, key := range []string{
					"net/ipv4/conf/all/forwarding",
					"net/ipv4/conf/default/forwarding",
				} {
					b, err := os.ReadFile("/proc/sys/" + key)
					if err != nil {
						return err
					}
					if got := strings.TrimSpace(string(b)); got != "0" {
						t.Errorf("%s = %s in the sandbox namespace, want 0", key, got)
					}
				}
				return nil
			}); err != nil {
				t.Fatalf("reading forwarding sysctls: %v", err)
			}

			c, err := nftables.New(nftables.WithNetNSFd(int(n.NetNS)))
			if err != nil {
				t.Fatal(err)
			}
			chains, err := c.ListChains()
			if err != nil {
				t.Fatal(err)
			}
			dropping := map[nftables.TableFamily]bool{}
			filtering := map[nftables.TableFamily]bool{}
			redirecting := map[nftables.TableFamily]bool{}
			for _, ch := range chains {
				if ch.Hooknum != nil && *ch.Hooknum == *nftables.ChainHookForward &&
					ch.Policy != nil && *ch.Policy == nftables.ChainPolicyDrop {
					dropping[ch.Table.Family] = true
				}
				filtering[ch.Table.Family] = filtering[ch.Table.Family] || ch.Name == "disallowed-egress"
				redirecting[ch.Table.Family] = redirecting[ch.Table.Family] || ch.Name == "prerouting"
			}
			for _, family := range []nftables.TableFamily{nftables.TableFamilyIPv4, nftables.TableFamilyIPv6} {
				if !dropping[family] {
					t.Errorf("no forward-hook chain with a drop policy for family %v", family)
				}
				if !filtering[family] {
					t.Errorf("no disallowed-egress chain for family %v", family)
				}
			}
			if !redirecting[nftables.TableFamilyIPv4] {
				t.Error("no IPv4 egress redirect")
			}
			if redirecting[nftables.TableFamilyIPv6] {
				t.Error("IPv6 egress redirect installed on an IPv4-only worker")
			}
		})
	}
}

func TestEgressRules(t *testing.T) {
	roottest.Require(t, "creates network namespaces")
	n, err := SetupSandboxNetwork(context.Background(), SandboxNetworkConfig{
		ActorUID: "eeeeeeee-1111-1111-1111-111111111111", EgressPort: testEgressPort, Families: IPv4 | IPv6,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { CleanupSandboxNetwork(n) })

	c, err := nftables.New(nftables.WithNetNSFd(int(n.NetNS)))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.CloseLasting() }()

	for _, tc := range []struct {
		name  string
		table *nftables.Table
	}{
		{name: "ipv4", table: &nftables.Table{Family: nftables.TableFamilyIPv4, Name: "worker-actor"}},
		{name: "ipv6", table: &nftables.Table{Family: nftables.TableFamilyIPv6, Name: "worker-actor-v6"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var got strings.Builder
			for _, chainName := range []string{"disallowed-egress", "prerouting"} {
				rules, err := c.GetRules(tc.table, &nftables.Chain{Table: tc.table, Name: chainName})
				if err != nil {
					t.Fatalf("getting %s/%s rules: %v", tc.table.Name, chainName, err)
				}
				for _, rule := range rules {
					fmt.Fprintf(&got, "%s/%s: %s\n", tc.table.Name, chainName, nftRuleString(rule))
				}
			}

			testgolden.Check(t, "egress-rules-"+tc.name+".golden", []byte(got.String()))
		})
	}
}

// nftRuleString returns a stable test-only description of nftables expressions,
// such as "payload network 16:4 -> r1; cmp r1 == a9fe1100".
func nftRuleString(rule *nftables.Rule) string {
	parts := make([]string, 0, len(rule.Exprs))
	for _, expression := range rule.Exprs {
		switch e := expression.(type) {
		case *expr.Payload:
			base := fmt.Sprint(e.Base)
			switch e.Base {
			case expr.PayloadBaseNetworkHeader:
				base = "network"
			case expr.PayloadBaseTransportHeader:
				base = "transport"
			}
			parts = append(parts, fmt.Sprintf("payload %s %d:%d -> r%d", base, e.Offset, e.Len, e.DestRegister))
		case *expr.Bitwise:
			parts = append(parts, fmt.Sprintf("bitwise r%d len %d mask %x xor %x -> r%d", e.SourceRegister, e.Len, e.Mask, e.Xor, e.DestRegister))
		case *expr.Meta:
			key := fmt.Sprint(e.Key)
			if e.Key == expr.MetaKeyL4PROTO {
				key = "l4proto"
			}
			parts = append(parts, fmt.Sprintf("meta %s -> r%d", key, e.Register))
		case *expr.Cmp:
			op := fmt.Sprint(e.Op)
			switch e.Op {
			case expr.CmpOpEq:
				op = "=="
			case expr.CmpOpNeq:
				op = "!="
			}
			parts = append(parts, fmt.Sprintf("cmp r%d %s %x", e.Register, op, e.Data))
		case *expr.Verdict:
			verdict := fmt.Sprint(e.Kind)
			if e.Kind == expr.VerdictAccept {
				verdict = "accept"
			}
			parts = append(parts, "verdict "+verdict)
		case *expr.Reject:
			parts = append(parts, fmt.Sprintf("reject type %d code %d", e.Type, e.Code))
		case *expr.Immediate:
			parts = append(parts, fmt.Sprintf("immediate %x -> r%d", e.Data, e.Register))
		case *expr.Redir:
			parts = append(parts, fmt.Sprintf("redirect port r%d", e.RegisterProtoMin))
		default:
			parts = append(parts, fmt.Sprintf("%T", expression))
		}
	}
	return strings.Join(parts, "; ")
}

// A new namespace copies conf/all and conf/default from the node, and a link
// copies conf/default when it is created. Both shapes end up with the pinned
// values on every link they add.
func TestSandboxNamespacesDoNotInheritNodeSettings(t *testing.T) {
	roottest.Require(t, "creates network namespaces")
	ctx := context.Background()

	// Settings the kernel reads from the link's own copy, alone or combined
	// with conf/all by OR or max, so a link seeded from the node's
	// conf/default would undo them. rp_filter=2 on a link wins over all=1.
	perLink := map[string]string{
		"forwarding":       "0",
		"accept_redirects": "0",
		"route_localnet":   "0",
		"accept_local":     "0",
		"rp_filter":        "1",
	}
	// IPv6 reads these only from the link's own copy.
	perLinkV6 := map[string]string{
		"forwarding":       "0",
		"accept_ra":        "0",
		"accept_redirects": "0",
	}
	for _, tc := range []struct {
		name string
		uid  string
		veth bool
	}{
		{"veth", "a0a0a0a0-0000-0000-0000-00000000000a", true},
		{"tap", "b0b0b0b0-0000-0000-0000-00000000000b", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n, err := SetupSandboxNetwork(ctx, SandboxNetworkConfig{ActorUID: tc.uid, Veth: tc.veth, EgressPort: testEgressPort})
			if err != nil {
				t.Fatalf("SetupSandboxNetwork: %v", err)
			}
			t.Cleanup(func() { CleanupSandboxNetwork(n) })

			// A link added after setup, as the microVM tap is.
			if err := netns.Do(ctx, n.NetNS, func(context.Context) error {
				if err := netlink.LinkAdd(&netlink.Veth{LinkAttrs: netlink.LinkAttrs{Name: "late0"}, PeerName: "late1"}); err != nil {
					return err
				}
				for _, name := range []string{"late0", "late1"} {
					if err := linkUp(name); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				t.Fatalf("adding a late link: %v", err)
			}

			if err := netns.Do(ctx, n.NetNS, func(context.Context) error {
				want := map[string]string{}
				for _, s := range sandboxSysctls {
					want[s.Key] = s.Value
				}
				links, err := netlink.LinkList()
				if err != nil {
					return err
				}
				for _, l := range links {
					name := l.Attrs().Name
					// lo predates the sysctls.
					if l.Attrs().Flags&net.FlagLoopback != 0 {
						continue
					}
					for key, value := range perLink {
						want["net/ipv4/conf/"+name+"/"+key] = value
					}
					for key, value := range perLinkV6 {
						want["net/ipv6/conf/"+name+"/"+key] = value
					}
				}
				for key, value := range want {
					b, err := os.ReadFile("/proc/sys/" + key)
					if errors.Is(err, fs.ErrNotExist) && strings.HasPrefix(key, "net/ipv6/") {
						continue
					}
					if err != nil {
						return err
					}
					if got := strings.TrimSpace(string(b)); got != value {
						t.Errorf("%s = %s, want %s", key, got, value)
					}
				}
				return nil
			}); err != nil {
				t.Fatalf("reading sysctls: %v", err)
			}
		})
	}
}

// Adds a second link to the gateway namespace and checks that actor UDP is not
// routed onto it, even after the test turns forwarding back on. Deleting the
// forward chain at the end confirms the probe would see a routed packet.
func TestGatewayDoesNotRouteActorTrafficOverAStrayLink(t *testing.T) {
	roottest.Require(t, "creates network namespaces")
	ctx := context.Background()

	n, err := setupTestSandboxNetwork(t, ctx, SandboxNetworkConfig{
		ActorUID: "eeeeeeee-0000-0000-0000-00000000000e", Veth: true, EgressPort: testEgressPort,
	})
	if err != nil {
		t.Fatalf("SetupSandboxNetwork: %v", err)
	}

	// Delete disallowed-egress so its prerouting reject does not shadow the
	// forwarding sysctl and forward chain checks below.
	table := &nftables.Table{Family: nftables.TableFamilyIPv4, Name: "worker-actor"}
	c, err := nftables.New(nftables.WithNetNSFd(int(n.NetNS)))
	if err != nil {
		t.Fatal(err)
	}
	disallowedEgress := &nftables.Chain{Table: table, Name: "disallowed-egress"}
	c.FlushChain(disallowedEgress)
	c.DelChain(disallowedEgress)
	if err := c.Flush(); err != nil {
		_ = c.CloseLasting()
		t.Fatalf("removing disallowed-egress chain: %v", err)
	}
	_ = c.CloseLasting()

	probeNSName := fmt.Sprintf("actornet-forward-probe-%d", os.Getpid())
	probeNS, err := netns.CreateNamed(probeNSName)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		probeNS.Close()
		_ = netns.RemoveNamed(probeNSName)
	})

	gwAddr, probeAddr := MustParseAddr("10.99.0.1/30"), MustParseAddr("10.99.0.2/30")
	if err := netns.Do(ctx, n.NetNS, func(context.Context) error {
		if err := netlink.LinkAdd(&netlink.Veth{
			LinkAttrs: netlink.LinkAttrs{Name: "stray0"}, PeerName: "stray1",
			PeerNamespace: netlink.NsFd(int(probeNS)),
		}); err != nil {
			return err
		}
		l, err := netlink.LinkByName("stray0")
		if err != nil {
			return err
		}
		if err := netlink.AddrReplace(l, gwAddr); err != nil {
			return err
		}
		return netlink.LinkSetUp(l)
	}); err != nil {
		t.Fatalf("adding the stray link: %v", err)
	}

	var probe net.PacketConn
	if err := netns.Do(ctx, probeNS, func(context.Context) error {
		l, err := netlink.LinkByName("stray1")
		if err != nil {
			return err
		}
		if err := netlink.AddrReplace(l, probeAddr); err != nil {
			return err
		}
		if err := netlink.LinkSetUp(l); err != nil {
			return err
		}
		// A return route, so reverse-path filtering in the probe can't hide a forward.
		if err := netlink.RouteReplace(&netlink.Route{
			LinkIndex: l.Attrs().Index, Dst: MustParseAddr(ActorVethSubnet).IPNet, Gw: gwAddr.IP,
		}); err != nil {
			return err
		}
		probe, err = net.ListenPacket("udp4", "10.99.0.2:9999")
		return err
	}); err != nil {
		t.Fatalf("setting up the probe: %v", err)
	}
	t.Cleanup(func() { probe.Close() })

	arrives := func(wait time.Duration) bool {
		t.Helper()
		if err := netns.Do(ctx, n.actorNS, func(context.Context) error {
			c, err := net.Dial("udp4", "10.99.0.2:9999")
			if err != nil {
				return err
			}
			defer c.Close()
			_, err = c.Write([]byte("routed"))
			return err
		}); err != nil {
			t.Fatalf("sending from the actor: %v", err)
		}
		_ = probe.SetReadDeadline(time.Now().Add(wait))
		buf := make([]byte, 16)
		_, _, err := probe.ReadFrom(buf)
		return err == nil
	}

	if arrives(200 * time.Millisecond) {
		t.Fatal("the gateway namespace routed actor traffic as set up")
	}

	if err := netns.Do(ctx, n.NetNS, func(context.Context) error {
		return os.WriteFile("/proc/sys/net/ipv4/conf/all/forwarding", []byte("1\n"), 0o644)
	}); err != nil {
		t.Fatalf("re-enabling forwarding: %v", err)
	}
	if arrives(200 * time.Millisecond) {
		t.Fatal("the gateway namespace routed actor traffic once forwarding was re-enabled; the forward chain is not dropping")
	}

	c, err = nftables.New(nftables.WithNetNSFd(int(n.NetNS)))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.CloseLasting() }()
	c.DelChain(&nftables.Chain{Name: "forward", Table: table})
	if err := c.Flush(); err != nil {
		t.Fatalf("removing the forward chain: %v", err)
	}
	if !arrives(5 * time.Second) {
		t.Fatal("the probe saw nothing even with forwarding on and no forward chain; this test cannot detect routing")
	}
}

type testSandboxNetwork struct {
	*SandboxNetwork
	actorNS netns.Handle
}

// setupTestSandboxNetwork uses a Linux namespace in place of gVisor's netstack.
func setupTestSandboxNetwork(t *testing.T, ctx context.Context, cfg SandboxNetworkConfig) (*testSandboxNetwork, error) {
	t.Helper()
	n, err := SetupSandboxNetwork(ctx, cfg)
	if err != nil {
		return nil, err
	}
	t.Cleanup(func() {
		if err := CleanupSandboxNetwork(n); err != nil {
			t.Error(err)
		}
	})
	if !cfg.Veth {
		return &testSandboxNetwork{SandboxNetwork: n, actorNS: n.NetNS}, nil
	}
	guestName := nodepath.ActorNetNSName(cfg.ActorUID) + "-guest"
	guest, err := netns.CreateNamed(guestName)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		guest.Close()
		_ = netns.RemoveNamed(guestName)
	})
	if err := netns.Do(ctx, n.NetNS, func(context.Context) error {
		eth0, err := netlink.LinkByName(ActorVethName)
		if err != nil {
			return err
		}
		addrs, err := netlink.AddrList(eth0, netlink.FAMILY_V4)
		if err != nil {
			return err
		}
		for _, addr := range addrs {
			if err := netlink.AddrDel(eth0, &addr); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := n.ActivateGateway(ctx); err != nil {
		t.Fatal(err)
	}
	if err := netns.Do(ctx, n.NetNS, func(context.Context) error {
		eth0, err := netlink.LinkByName(ActorVethName)
		if err != nil {
			return err
		}
		return netlink.LinkSetNsFd(eth0, int(guest))
	}); err != nil {
		t.Fatal(err)
	}
	if err := netns.Do(ctx, guest, func(ctx context.Context) error {
		if err := prepareNamespace(ctx); err != nil {
			return err
		}
		eth0, err := netlink.LinkByName(ActorVethName)
		if err != nil {
			return err
		}
		if err := netlink.AddrReplace(eth0, ActorVethAddr); err != nil {
			return err
		}
		if cfg.Families.Has(IPv6) {
			if err := netlink.AddrReplace(eth0, ActorVethIPv6Addr); err != nil {
				return err
			}
		}
		if err := netlink.LinkSetUp(eth0); err != nil {
			return err
		}
		if err := netlink.RouteReplace(&netlink.Route{LinkIndex: eth0.Attrs().Index, Gw: ActorVethGwIP}); err != nil {
			return err
		}
		if cfg.Families.Has(IPv6) {
			return netlink.RouteReplace(&netlink.Route{LinkIndex: eth0.Attrs().Index, Gw: ActorVethIPv6GwIP})
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return &testSandboxNetwork{SandboxNetwork: n, actorNS: guest}, nil
}

func TestVethSharesNamespaceWithGateway(t *testing.T) {
	roottest.Require(t, "creates network namespaces")
	ctx := context.Background()
	n, err := SetupSandboxNetwork(ctx, SandboxNetworkConfig{ActorUID: "single-netns", Veth: true, EgressPort: testEgressPort})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := CleanupSandboxNetwork(n); err != nil {
			t.Error(err)
		}
	})
	if err := n.ActivateGateway(ctx); err == nil {
		t.Fatal("activated gateway before runsc imported eth0")
	}
	if err := netns.Do(ctx, n.NetNS, func(context.Context) error {
		gateway, err := netlink.LinkByName(gatewayVethName)
		if err != nil {
			return err
		}
		addrs, err := netlink.AddrList(gateway, netlink.FAMILY_ALL)
		if err != nil {
			return err
		}
		if len(addrs) != 0 {
			return fmt.Errorf("atside has addresses before runsc: %v", addrs)
		}
		eth0, err := netlink.LinkByName(ActorVethName)
		if err != nil {
			return err
		}
		return netlink.AddrDel(eth0, ActorVethAddr)
	}); err != nil {
		t.Fatal(err)
	}
	if err := n.ActivateGateway(ctx); err != nil {
		t.Fatal(err)
	}
	if err := netns.Do(ctx, n.NetNS, func(context.Context) error {
		gateway, err := netlink.LinkByName(gatewayVethName)
		if err != nil {
			return err
		}
		addrs, err := netlink.AddrList(gateway, netlink.FAMILY_V4)
		if err != nil {
			return err
		}
		if len(addrs) != 1 || !addrs[0].IP.Equal(HostVethAddr.IP) {
			return fmt.Errorf("gateway addresses: %v", addrs)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
