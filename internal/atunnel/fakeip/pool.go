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
	"net/netip"
)

// pool and pool6 are the IPv4 (RFC 2544) and IPv6 (RFC 5180) benchmarking
// ranges fake addresses come from, sized identically so one index addresses both.
var (
	pool  = netip.MustParsePrefix("198.18.0.0/15")
	pool6 = netip.MustParsePrefix("2001:2::/111")
)

// poolSize is the number of addresses in pool and pool6.
const poolSize = 1 << 17

// Contains reports whether addr is in the IPv4 or IPv6 fake address range.
func Contains(addr netip.Addr) bool {
	addr = addr.Unmap()
	return pool.Contains(addr) || pool6.Contains(addr)
}

// addressAt returns the IPv4 address at position index in pool.
func addressAt(index uint32) netip.Addr {
	first := pool.Addr().As4()
	var address [4]byte
	binary.BigEndian.PutUint32(address[:], binary.BigEndian.Uint32(first[:])+index)
	return netip.AddrFrom4(address)
}

// address6At returns the IPv6 address at position index in pool6.
func address6At(index uint32) netip.Addr {
	address := pool6.Addr().As16()
	base := binary.BigEndian.Uint32(address[12:])
	binary.BigEndian.PutUint32(address[12:], base+index)
	return netip.AddrFrom16(address)
}

// indexOf returns the pool position of a fake IPv4 or IPv6 address.
func indexOf(addr netip.Addr) (uint32, bool) {
	addr = addr.Unmap()
	switch {
	case pool.Contains(addr):
		first, address := pool.Addr().As4(), addr.As4()
		return binary.BigEndian.Uint32(address[:]) - binary.BigEndian.Uint32(first[:]), true
	case pool6.Contains(addr):
		first, address := pool6.Addr().As16(), addr.As16()
		return binary.BigEndian.Uint32(address[12:]) - binary.BigEndian.Uint32(first[12:]), true
	default:
		return 0, false
	}
}

// usable reports whether the address at index can be handed out. Addresses
// ending in .0 and .255 are left out because some network stacks treat them as
// network and broadcast addresses.
func usable(index uint32) bool {
	last := byte(index)
	return last != 0 && last != 255
}
