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

package egress

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"
)

func TestRankGateways(t *testing.T) {
	pods := []netip.Addr{
		netip.MustParseAddr("10.0.0.1"),
		netip.MustParseAddr("10.0.0.2"),
		netip.MustParseAddr("10.0.0.3"),
		netip.MustParseAddr("10.0.0.4"),
	}

	// The order is a contract between worker versions. A change here moves
	// actors to other gateway pods while workers of both versions run.
	t.Run("order is fixed for a key", func(t *testing.T) {
		addrs := append(slices.Clone(pods), netip.MustParseAddr("fd00::1"), netip.MustParseAddr("fd00::2"))
		want := []netip.Addr{
			netip.MustParseAddr("10.0.0.3"),
			netip.MustParseAddr("10.0.0.2"),
			netip.MustParseAddr("10.0.0.1"),
			netip.MustParseAddr("10.0.0.4"),
			netip.MustParseAddr("fd00::1"),
			netip.MustParseAddr("fd00::2"),
		}
		if got := rankGateways("team/actor-2", addrs); !slices.Equal(got, want) {
			t.Errorf("rankGateways() = %v, want %v", got, want)
		}
	})

	t.Run("sequential keys split evenly over adjacent addresses", func(t *testing.T) {
		const keys = 1000
		first := map[netip.Addr]int{}
		for i := range keys {
			first[rankGateways(fmt.Sprintf("team/actor-%04d", i), pods)[0]]++
		}
		for _, pod := range pods {
			// An even split is 25% each.
			if n := first[pod]; n < keys/5 || n > keys*3/10 {
				t.Errorf("%v ranks first for %d of %d keys, want 20%% to 30%%", pod, n, keys)
			}
		}
	})

	t.Run("input order does not matter", func(t *testing.T) {
		reversed := slices.Clone(pods)
		slices.Reverse(reversed)
		if got, want := rankGateways("team/actor", reversed), rankGateways("team/actor", pods); !slices.Equal(got, want) {
			t.Errorf("rankGateways(reversed) = %v, want %v", got, want)
		}
	})

	t.Run("removing an address keeps the order of the rest", func(t *testing.T) {
		for i := range 100 {
			key := fmt.Sprintf("team/actor-%d", i)
			ranked := rankGateways(key, pods)
			for _, removed := range pods {
				rest := slices.DeleteFunc(slices.Clone(pods), func(a netip.Addr) bool { return a == removed })
				want := slices.DeleteFunc(slices.Clone(ranked), func(a netip.Addr) bool { return a == removed })
				if got := rankGateways(key, rest); !slices.Equal(got, want) {
					t.Fatalf("rankGateways(%q) without %v = %v, want %v", key, removed, got, want)
				}
			}
		}
	})

	t.Run("IPv4 ranks ahead of IPv6", func(t *testing.T) {
		addrs := []netip.Addr{
			netip.MustParseAddr("fd00::1"),
			netip.MustParseAddr("::ffff:10.0.0.1"),
			netip.MustParseAddr("fd00::2"),
			netip.MustParseAddr("10.0.0.2"),
		}
		for i := range 100 {
			got := rankGateways(fmt.Sprintf("team/actor-%d", i), addrs)
			// The IPv4-mapped address ranks, and is dialed, as IPv4.
			wantV4 := []netip.Addr{netip.MustParseAddr("10.0.0.1"), netip.MustParseAddr("10.0.0.2")}
			wantV6 := []netip.Addr{netip.MustParseAddr("fd00::1"), netip.MustParseAddr("fd00::2")}
			gotV4, gotV6 := slices.Clone(got[:2]), slices.Clone(got[2:])
			slices.SortFunc(gotV4, netip.Addr.Compare)
			slices.SortFunc(gotV6, netip.Addr.Compare)
			if !slices.Equal(gotV4, wantV4) || !slices.Equal(gotV6, wantV6) {
				t.Fatalf("rankGateways() = %v, want %v in some order, then %v in some order", got, wantV4, wantV6)
			}
		}
	})

	t.Run("an address that repeats ranks once", func(t *testing.T) {
		addrs := []netip.Addr{pods[0], pods[1], netip.MustParseAddr("::ffff:10.0.0.1"), pods[1]}
		if got, want := rankGateways("team/actor", addrs), rankGateways("team/actor", pods[:2]); !slices.Equal(got, want) {
			t.Errorf("rankGateways() = %v, want %v", got, want)
		}
	})
}

// gatewayDialer is a dialFunc that records the addresses it is asked for and
// answers each one as its behavior says.
type gatewayDialer struct {
	// refuse lists the addresses that refuse the connection.
	refuse []string
	// hang lists the addresses that never answer.
	hang []string
	// delay is how long an accepting address takes to connect.
	delay time.Duration

	mu     sync.Mutex
	dialed []string
}

func (d *gatewayDialer) dial(ctx context.Context, _, address string) (net.Conn, error) {
	d.mu.Lock()
	d.dialed = append(d.dialed, address)
	d.mu.Unlock()
	switch {
	case slices.Contains(d.refuse, address):
		return nil, &net.OpError{Op: "dial", Net: "tcp", Addr: testTCPAddr(address), Err: syscall.ECONNREFUSED}
	case slices.Contains(d.hang, address):
		<-ctx.Done()
		return nil, &net.OpError{Op: "dial", Net: "tcp", Addr: testTCPAddr(address), Err: ctx.Err()}
	}
	select {
	case <-time.After(d.delay):
	case <-ctx.Done():
		return nil, &net.OpError{Op: "dial", Net: "tcp", Addr: testTCPAddr(address), Err: ctx.Err()}
	}
	conn, peer := net.Pipe()
	_ = peer.Close()
	return conn, nil
}

func (d *gatewayDialer) addresses() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Clone(d.dialed)
}

func testTCPAddr(address string) net.Addr {
	return net.TCPAddrFromAddrPort(netip.MustParseAddrPort(address))
}

// testPods returns n addresses: format with 1 to n.
func testPods(format string, n int) []netip.Addr {
	var pods []netip.Addr
	for i := 1; i <= n; i++ {
		pods = append(pods, netip.MustParseAddr(fmt.Sprintf(format, i)))
	}
	return pods
}

// testRanked returns addrs with the gateway port, in the order the client
// under test ranks them.
func testRanked(addrs []netip.Addr) []string {
	var ranked []string
	for _, addr := range rankGateways("team/actor", addrs) {
		ranked = append(ranked, net.JoinHostPort(addr.String(), "443"))
	}
	return ranked
}

// testFivePods returns five pods with an address of each family, IPv4 first,
// and the addresses one dial tries: the three top-ranked of each family.
func testFivePods() (pods []netip.Addr, tried []string) {
	v4, v6 := testPods("10.0.0.%d", 5), testPods("fd00::%d", 5)
	return slices.Concat(v4, v6), slices.Concat(testRanked(v4)[:3], testRanked(v6)[:3])
}

// newGatewayDialClient returns a client that resolves gateway.test to addrs
// and dials through dialer.
func newGatewayDialClient(addrs []netip.Addr, lookupErr error, dialer *gatewayDialer) *Client {
	return &Client{
		gatewayAddress: "gateway.test:443",
		gatewayHost:    "gateway.test",
		gatewayPort:    "443",
		shardKey:       "team/actor",
		log:            slog.New(slog.DiscardHandler),
		lookup: func(context.Context, string) ([]netip.Addr, error) {
			return addrs, lookupErr
		},
		dialContext: dialer.dial,
	}
}

func TestDialGateway(t *testing.T) {
	pods := testPods("10.0.0.%d", 3)
	// ranked is the order the client under test dials pods in.
	ranked := testRanked(pods)
	// dualStack is two pods with an address of each family, in dial order.
	dualStackPods := append(slices.Clone(pods[:2]), netip.MustParseAddr("fd00::1"), netip.MustParseAddr("fd00::2"))
	dualStack := testRanked(dualStackPods)
	// One dial of fivePods tries the addresses in five.
	fivePods, five := testFivePods()
	fiveV4 := fivePods[:5]
	lookupErr := &net.DNSError{Err: "no such host", Name: "gateway.test", IsNotFound: true}

	for _, tt := range []struct {
		name       string
		addrs      []netip.Addr
		lookupErr  error
		refuse     []string
		wantDialed []string
		// wantErr lists what the error must mention. Empty means the dial
		// must succeed.
		wantErr []string
	}{
		{
			name:       "one address is dialed",
			addrs:      pods[:1],
			wantDialed: []string{"10.0.0.1:443"},
		},
		{
			// One gateway reachable over both families, such as a dual-stack
			// ClusterIP Service. The family the resolver lists first is
			// dialed, by address, so the name is not resolved again.
			name:       "one address of each family dials the first resolved, IPv4",
			addrs:      []netip.Addr{pods[0], netip.MustParseAddr("fd00::1")},
			wantDialed: []string{"10.0.0.1:443"},
		},
		{
			name:       "one address of each family dials the first resolved, IPv6",
			addrs:      []netip.Addr{netip.MustParseAddr("fd00::1"), pods[0]},
			wantDialed: []string{"[fd00::1]:443"},
		},
		{
			name:       "one address of each family, the first refuses",
			addrs:      []netip.Addr{netip.MustParseAddr("fd00::1"), pods[0]},
			refuse:     []string{"[fd00::1]:443"},
			wantDialed: []string{"[fd00::1]:443", "10.0.0.1:443"},
		},
		{
			// As net.Dialer does, the error is the first family's.
			name:       "one address of each family, both refuse",
			addrs:      []netip.Addr{netip.MustParseAddr("fd00::1"), pods[0]},
			refuse:     []string{"[fd00::1]:443", "10.0.0.1:443"},
			wantDialed: []string{"[fd00::1]:443", "10.0.0.1:443"},
			wantErr:    []string{"[fd00::1]:443"},
		},
		{
			name:       "every IPv4 address is dialed before an IPv6 address",
			addrs:      dualStackPods,
			refuse:     dualStack[:2],
			wantDialed: dualStack[:3],
		},
		{
			name:       "the top-ranked address is dialed",
			addrs:      pods,
			wantDialed: ranked[:1],
		},
		{
			name:       "a refused address moves on to the next",
			addrs:      pods,
			refuse:     ranked[:2],
			wantDialed: ranked,
		},
		{
			name:       "the error names every address that failed",
			addrs:      pods,
			refuse:     ranked,
			wantDialed: ranked,
			wantErr:    ranked,
		},
		{
			name:       "one family is tried up to three addresses",
			addrs:      fiveV4,
			refuse:     testRanked(fiveV4),
			wantDialed: five[:3],
			wantErr:    five[:3],
		},
		{
			name:       "each of two families is tried up to three addresses",
			addrs:      fivePods,
			refuse:     testRanked(fivePods),
			wantDialed: five,
			wantErr:    five,
		},
		{
			name:      "a failed lookup dials nothing",
			lookupErr: lookupErr,
			wantErr:   []string{"gateway.test", "no such host"},
		},
		{
			name:    "an empty answer dials nothing",
			wantErr: []string{"gateway.test", "no addresses"},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			// In a bubble, the fallback delay of a dual-stack host runs on
			// the bubble's clock.
			synctest.Test(t, func(t *testing.T) {
				dialer := &gatewayDialer{refuse: tt.refuse}
				client := newGatewayDialClient(tt.addrs, tt.lookupErr, dialer)

				conn, err := client.dialGateway(t.Context())
				if conn != nil {
					_ = conn.Close()
				}
				if len(tt.wantErr) == 0 && err != nil {
					t.Fatalf("dialGateway() = %v, want success", err)
				}
				if len(tt.wantErr) > 0 && err == nil {
					t.Fatalf("dialGateway() succeeded, want an error mentioning %q", tt.wantErr)
				}
				for _, want := range tt.wantErr {
					if !strings.Contains(err.Error(), want) {
						t.Errorf("dialGateway() = %q, want it to mention %q", err, want)
					}
				}
				if got := dialer.addresses(); !slices.Equal(got, tt.wantDialed) {
					t.Errorf("dialed %v, want %v", got, tt.wantDialed)
				}
			})
		})
	}

	t.Run("a refusal is still errors.Is the cause", func(t *testing.T) {
		client := newGatewayDialClient(pods, nil, &gatewayDialer{refuse: ranked})
		if _, err := client.dialGateway(t.Context()); !errors.Is(err, syscall.ECONNREFUSED) {
			t.Errorf("dialGateway() = %v, want errors.Is ECONNREFUSED", err)
		}
	})

	t.Run("a cancelled dial stops at the address it was on", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			dialer := &gatewayDialer{hang: ranked}
			client := newGatewayDialClient(pods, nil, dialer)
			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan error, 1)
			go func() {
				_, err := client.dialGateway(ctx)
				done <- err
			}()
			synctest.Wait()
			cancel()
			if err := <-done; !errors.Is(err, context.Canceled) {
				t.Errorf("dialGateway() = %v, want context.Canceled", err)
			}
			if got := dialer.addresses(); !slices.Equal(got, ranked[:1]) {
				t.Errorf("dialed %v, want %v", got, ranked[:1])
			}
		})
	})
}

func TestDialGatewayAttemptTimeout(t *testing.T) {
	pods := testPods("10.0.0.%d", 3)
	ranked := testRanked(pods)
	// One dial of fivePods tries the addresses in five.
	fivePods, five := testFivePods()

	for _, tt := range []struct {
		name       string
		addrs      []netip.Addr
		hang       []string
		delay      time.Duration
		wantDialed []string
		want       time.Duration
	}{
		{
			name:       "an address that never answers costs one attempt timeout",
			addrs:      pods,
			hang:       ranked[:1],
			wantDialed: ranked[:2],
			want:       dialAttemptTimeout,
		},
		{
			// A host with one address, such as a single-stack ClusterIP
			// Service, keeps the whole time its caller allows.
			name:       "one slow address has no attempt timeout",
			addrs:      pods[:1],
			delay:      3 * dialAttemptTimeout,
			wantDialed: []string{"10.0.0.1:443"},
			want:       3 * dialAttemptTimeout,
		},
		{
			name:       "the last address has no attempt timeout",
			addrs:      pods,
			hang:       ranked[:2],
			delay:      3 * dialAttemptTimeout,
			wantDialed: ranked,
			want:       5 * dialAttemptTimeout,
		},
		{
			name:       "IPv6 is tried after three IPv4 addresses that never answer",
			addrs:      fivePods,
			hang:       five[:3],
			wantDialed: five[:4],
			want:       3 * dialAttemptTimeout,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				dialer := &gatewayDialer{hang: tt.hang, delay: tt.delay}
				client := newGatewayDialClient(tt.addrs, nil, dialer)

				start := time.Now()
				conn, err := client.dialGateway(t.Context())
				if err != nil {
					t.Fatalf("dialGateway() = %v, want success", err)
				}
				_ = conn.Close()
				if got := time.Since(start); got != tt.want {
					t.Errorf("dialGateway() took %v, want %v", got, tt.want)
				}
				if got := dialer.addresses(); !slices.Equal(got, tt.wantDialed) {
					t.Errorf("dialed %v, want %v", got, tt.wantDialed)
				}
			})
		})
	}
}

// One address of each family is one gateway. The two race as net.Dialer races
// a dual-stack host.
func TestDialGatewayDualStack(t *testing.T) {
	// The resolver lists IPv6 first, so IPv6 is the family that starts.
	addrs := []netip.Addr{netip.MustParseAddr("fd00::1"), netip.MustParseAddr("10.0.0.1")}
	const first, second = "[fd00::1]:443", "10.0.0.1:443"

	for _, tt := range []struct {
		name       string
		hang       []string
		refuse     []string
		delay      time.Duration
		wantDialed []string
		want       time.Duration
	}{
		{
			name:       "the first family connects before the other starts",
			delay:      fallbackDelay - time.Millisecond,
			wantDialed: []string{first},
			want:       fallbackDelay - time.Millisecond,
		},
		{
			name:       "the other family starts after the fallback delay",
			hang:       []string{first},
			wantDialed: []string{first, second},
			want:       fallbackDelay,
		},
		{
			name:       "the other family starts at once when the first refuses",
			refuse:     []string{first},
			wantDialed: []string{first, second},
		},
		{
			// Neither address has an attempt timeout: the first family still
			// wins when it answers first, however long it takes.
			name:       "a slow first family wins when it answers first",
			delay:      3 * dialAttemptTimeout,
			wantDialed: []string{first, second},
			want:       3 * dialAttemptTimeout,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				dialer := &gatewayDialer{hang: tt.hang, refuse: tt.refuse, delay: tt.delay}
				client := newGatewayDialClient(addrs, nil, dialer)

				start := time.Now()
				conn, err := client.dialGateway(t.Context())
				if err != nil {
					t.Fatalf("dialGateway() = %v, want success", err)
				}
				_ = conn.Close()
				if got := time.Since(start); got != tt.want {
					t.Errorf("dialGateway() took %v, want %v", got, tt.want)
				}
				// Let the losing dial see its cancelled context.
				synctest.Wait()
				if got := dialer.addresses(); !slices.Equal(got, tt.wantDialed) {
					t.Errorf("dialed %v, want %v", got, tt.wantDialed)
				}
			})
		})
	}

	t.Run("the dial that loses is cancelled, and its connection closed", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			client := newGatewayDialClient(addrs, nil, &gatewayDialer{})
			lostClosed := make(chan struct{})
			client.dialContext = func(ctx context.Context, _, address string) (net.Conn, error) {
				conn, peer := net.Pipe()
				_ = peer.Close()
				if address == first {
					// Long enough for the other family to start.
					time.Sleep(2 * fallbackDelay)
					return conn, nil
				}
				// A connect can complete while it is being cancelled.
				<-ctx.Done()
				return &closeNotifyingConn{Conn: conn, closed: lostClosed}, nil
			}

			conn, err := client.dialGateway(t.Context())
			if err != nil {
				t.Fatalf("dialGateway() = %v, want success", err)
			}
			_ = conn.Close()
			synctest.Wait()
			select {
			case <-lostClosed:
			default:
				t.Error("the losing dial was not cancelled, or its connection is still open")
			}
		})
	})
}
