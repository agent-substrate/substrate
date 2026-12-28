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

package fakeip

import (
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"net/netip"
)

// defaultPrefix and defaultPrefix6 are the IPv4 (RFC 2544) and IPv6 (RFC 5180)
// benchmarking ranges fake addresses come from.
var (
	defaultPrefix  = netip.MustParsePrefix("198.18.0.0/15")
	defaultPrefix6 = netip.MustParsePrefix("2001:2::/48")
)

// pool hands out usable addresses sequentially from a single prefix, starting
// at a random address and wrapping once until every usable address has been
// given out.
type pool struct {
	prefix    netip.Prefix
	first     netip.Addr
	last      netip.Addr
	start     netip.Addr
	next      netip.Addr
	exhausted bool
	ranOut    bool
}

// newPool returns a pool over prefix with a random starting address.
func newPool(prefix netip.Prefix) pool {
	prefix = prefix.Masked()
	first, last := usableBounds(prefix)
	// A random start makes it unlikely that addresses an actor kept from an
	// older, lost map collide with names this map gives out.
	start := randomUsable(prefix, first, last)
	return pool{
		prefix: prefix,
		first:  first,
		last:   last,
		start:  start,
		next:   start,
	}
}

// newPoolAt returns a pool over prefix positioned at start and next.
func newPoolAt(prefix netip.Prefix, start, next netip.Addr, exhausted bool) (pool, error) {
	prefix = prefix.Masked()
	first, last := usableBounds(prefix)
	p := pool{
		prefix:    prefix,
		first:     first,
		last:      last,
		start:     start,
		next:      next,
		exhausted: exhausted,
	}
	if !p.usable(start) || !p.usable(next) {
		return pool{}, fmt.Errorf("cursor %s -> %s is outside %s", start, next, prefix)
	}
	if exhausted && start != next {
		return pool{}, fmt.Errorf("marked exhausted with start %s and next %s", start, next)
	}
	return p, nil
}

// usableBounds returns the first and last handable addresses in prefix,
// skipping the network (all-zeros) and top (all-ones) addresses.
func usableBounds(prefix netip.Prefix) (netip.Addr, netip.Addr) {
	first := prefix.Addr().Next()
	last := lastAddr(prefix).Prev()
	if !first.IsValid() || !last.IsValid() || first.Compare(last) > 0 {
		panic(fmt.Sprintf("fakeip: prefix %s has no usable addresses", prefix))
	}
	return first, last
}

// lastAddr returns the highest address in prefix.
func lastAddr(prefix netip.Prefix) netip.Addr {
	prefix = prefix.Masked()
	raw := prefix.Addr().AsSlice()
	bits := prefix.Bits()
	for i := bits / 8; i < len(raw); i++ {
		if i == bits/8 {
			raw[i] |= byte(0xff >> (bits % 8))
		} else {
			raw[i] = 0xff
		}
	}
	addr, _ := netip.AddrFromSlice(raw)
	return addr
}

// randomUsable picks a uniform random address in [first, last] within prefix.
func randomUsable(prefix netip.Prefix, first, last netip.Addr) netip.Addr {
	prefix = prefix.Masked()
	base := prefix.Addr().AsSlice()
	bits := prefix.Bits()
	raw := make([]byte, len(base))
	for {
		copy(raw, base)
		var rnd [16]byte
		binary.LittleEndian.PutUint64(rnd[:8], rand.Uint64())
		binary.LittleEndian.PutUint64(rnd[8:], rand.Uint64())
		for i := bits / 8; i < len(raw); i++ {
			mask := byte(0xff)
			if i == bits/8 {
				mask = byte(0xff >> (bits % 8))
			}
			raw[i] = (raw[i] &^ mask) | (rnd[i] & mask)
		}
		addr, _ := netip.AddrFromSlice(raw)
		if addr.Compare(first) >= 0 && addr.Compare(last) <= 0 {
			return addr
		}
	}
}

// contains reports whether addr is inside the pool's prefix.
func (p *pool) contains(addr netip.Addr) bool {
	return p.prefix.Contains(addr.Unmap())
}

// usable reports whether addr is a handable address in the pool's exact family.
func (p *pool) usable(addr netip.Addr) bool {
	return p.prefix.Contains(addr) && addr.Compare(p.first) >= 0 && addr.Compare(p.last) <= 0
}

// allocate returns the next address that has not been given out yet.
func (p *pool) allocate() (netip.Addr, bool) {
	if p.exhausted {
		return netip.Addr{}, false
	}
	addr := p.next
	if p.next == p.last {
		p.next = p.first
	} else {
		p.next = p.next.Next()
	}
	if p.next == p.start {
		p.exhausted = true
	}
	return addr, true
}

// wasAllocated reports whether addr falls in the portion of the pool already
// handed out between start and next.
func (p *pool) wasAllocated(addr netip.Addr) bool {
	if !p.usable(addr) {
		return false
	}
	if p.exhausted {
		return true
	}
	switch p.start.Compare(p.next) {
	case 0:
		return false
	case -1:
		return addr.Compare(p.start) >= 0 && addr.Compare(p.next) < 0
	default:
		return addr.Compare(p.start) >= 0 || addr.Compare(p.next) < 0
	}
}
