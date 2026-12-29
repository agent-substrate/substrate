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
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"slices"
	"time"
)

// dialAttemptTimeout is the longest a TCP connect to a gateway address may
// take.
const dialAttemptTimeout = 2 * time.Second

// dialAttemptsPerFamily is how many addresses of each IP family one dial
// tries. It keeps a family that does not answer from using the time the other
// needs. With two families, five attempts that time out take all of
// tunnelOpenTimeout.
const dialAttemptsPerFamily = 3

// fallbackDelay is how long the first address family of a dual-stack gateway
// has to connect before the other starts. It is net.Dialer's default.
const fallbackDelay = 300 * time.Millisecond

// lookupFunc resolves a host to its addresses.
type lookupFunc func(ctx context.Context, host string) ([]netip.Addr, error)

// lookupGateway resolves host with the process resolver. A headless Service
// answers with one address per ready gateway pod.
func lookupGateway(ctx context.Context, host string) ([]netip.Addr, error) {
	return net.DefaultResolver.LookupNetIP(ctx, "ip", host)
}

// withLookup overrides how the client resolves the gateway host. It exists so
// tests can return a fixed address list.
func withLookup(lookup lookupFunc) clientOption {
	return func(c *Client) {
		if lookup != nil {
			c.lookup = lookup
		}
	}
}

// rankGateways orders addrs for key by rendezvous hash: each address gets a
// weight from the key and the address, and the highest weight comes first.
// Callers with the same key and addresses get the same order, whatever order
// the addresses arrive in. Removing an address leaves the order of the others
// unchanged, so only the keys that ranked it first move.
//
// IPv4 addresses rank ahead of IPv6. On a dual-stack cluster a gateway pod has
// an address of each family, and this keeps a pod from appearing twice before
// every pod has been tried once. An address that repeats ranks once.
func rankGateways(key string, addrs []netip.Addr) []netip.Addr {
	type weighted struct {
		addr   netip.Addr
		weight uint64
	}
	ranked := make([]weighted, len(addrs))
	for i, addr := range addrs {
		// The resolver returns an IPv4 literal in its IPv6-mapped form.
		addr = addr.Unmap()
		ranked[i] = weighted{addr: addr, weight: gatewayWeight(key, addr)}
	}
	slices.SortFunc(ranked, func(a, b weighted) int {
		if a.addr.Is4() != b.addr.Is4() {
			if a.addr.Is4() {
				return -1
			}
			return 1
		}
		if c := cmp.Compare(b.weight, a.weight); c != 0 {
			return c
		}
		return a.addr.Compare(b.addr)
	})
	out := make([]netip.Addr, len(ranked))
	for i, w := range ranked {
		out[i] = w.addr
	}
	// Equal addresses have equal weights, so the sort put them together.
	return slices.Compact(out)
}

// gatewayWeight is the first 8 bytes of the SHA-256 of key, a zero byte and
// addr. Workers of every version must compute the same weight, or an actor
// that moves between them gets a different gateway pod.
func gatewayWeight(key string, addr netip.Addr) uint64 {
	h := sha256.New()
	h.Write([]byte(key))
	h.Write([]byte{0})
	h.Write([]byte(addr.String()))
	return binary.BigEndian.Uint64(h.Sum(nil))
}

// dialOrder returns the addresses of ranked that one dial tries: the first
// dialAttemptsPerFamily of each family.
func dialOrder(ranked []netip.Addr) []netip.Addr {
	// rankGateways puts IPv4 first.
	n4 := 0
	for n4 < len(ranked) && ranked[n4].Is4() {
		n4++
	}
	v4, v6 := ranked[:n4], ranked[n4:]
	return slices.Concat(v4[:min(len(v4), dialAttemptsPerFamily)], v6[:min(len(v6), dialAttemptsPerFamily)])
}

// dialGateway resolves the gateway host and connects to the first address
// that accepts, of those dialOrder picks, in the order rankGateways gives for
// the client's shard key. A connect that fails, or that takes longer than
// dialAttemptTimeout, moves on to the next address. The last address has no
// attempt timeout, so a host with one address is dialed under ctx alone.
func (c *Client) dialGateway(ctx context.Context) (net.Conn, error) {
	addrs, err := c.lookup(ctx, c.gatewayHost)
	if err != nil {
		return nil, err
	}
	if len(addrs) == 0 {
		return nil, fmt.Errorf("lookup %s: no addresses", c.gatewayHost)
	}
	ranked := rankGateways(c.shardKey, addrs)
	if len(ranked) == 2 && ranked[0].Is4() != ranked[1].Is4() {
		// One address of each family is one gateway reachable both ways, such
		// as a dual-stack ClusterIP Service. Race the two families as
		// net.Dialer does for a dual-stack host, starting with the family the
		// resolver lists first.
		primary, fallback := ranked[0], ranked[1]
		if addrs[0].Unmap() != primary {
			primary, fallback = fallback, primary
		}
		return c.dialDualStack(ctx, primary, fallback)
	}
	tried := dialOrder(ranked)
	var failed error
	for i, addr := range tried {
		address := net.JoinHostPort(addr.String(), c.gatewayPort)
		attemptCtx, cancel := ctx, context.CancelFunc(func() {})
		if i < len(tried)-1 {
			attemptCtx, cancel = context.WithTimeout(ctx, dialAttemptTimeout)
		}
		conn, err := c.dialContext(attemptCtx, "tcp", address)
		cancel()
		if err == nil {
			if failed != nil {
				c.log.LogAttrs(ctx, slog.LevelWarn, "atunnel connected to a lower-ranked egress gateway address",
					slog.String("gateway", address), slog.Any("err", failed))
			}
			return conn, nil
		}
		if failed == nil {
			failed = err
		} else {
			failed = fmt.Errorf("%w; %w", failed, err)
		}
		if ctx.Err() != nil {
			break
		}
	}
	return nil, failed
}

// dialDualStack connects to primary or fallback, whichever accepts first.
// fallback starts when primary fails, or after fallbackDelay. Neither has an
// attempt timeout. It follows dialParallel in net/dial.go, which is what
// dialing the gateway by name would run.
func (c *Client) dialDualStack(ctx context.Context, primary, fallback netip.Addr) (net.Conn, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	type result struct {
		conn    net.Conn
		err     error
		primary bool
	}
	results := make(chan result)
	returned := make(chan struct{})
	defer close(returned)
	dial := func(addr netip.Addr, isPrimary bool) {
		conn, err := c.dialContext(ctx, "tcp", net.JoinHostPort(addr.String(), c.gatewayPort))
		select {
		case results <- result{conn: conn, err: err, primary: isPrimary}:
		case <-returned:
			// The other address won.
			if conn != nil {
				_ = conn.Close()
			}
		}
	}

	go dial(primary, true)
	timer := time.NewTimer(fallbackDelay)
	defer timer.Stop()
	var primaryErr error
	var primaryDone, fallbackDone bool
	for {
		select {
		case <-timer.C:
			go dial(fallback, false)
		case r := <-results:
			if r.err == nil {
				return r.conn, nil
			}
			if r.primary {
				primaryErr, primaryDone = r.err, true
			} else {
				fallbackDone = true
			}
			if primaryDone && fallbackDone {
				return nil, primaryErr
			}
			if r.primary && timer.Stop() {
				// fallback has not started. Start it now.
				timer.Reset(0)
			}
		}
	}
}
