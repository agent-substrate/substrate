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
	"log/slog"
	"net/netip"
	"testing"
)

func TestContains(t *testing.T) {
	m := New(slog.Default())
	tests := []struct {
		addr string
		want bool
	}{
		{"198.18.0.0", true},
		{"198.18.0.1", true},
		{"198.19.255.255", true},
		{"::ffff:198.18.0.1", true},
		{"2001:2::", true},
		{"2001:2::1", true},
		{"2001:2:0:ffff:ffff:ffff:ffff:ffff", true},
		{"2001:2:1::", false},
		{"2001:2::1%eth0", false},
		{"198.17.255.255", false},
		{"198.20.0.0", false},
		{"169.254.17.1", false},
		{"10.0.0.1", false},
		{"2001:db8::1", false},
	}
	for _, tc := range tests {
		t.Run(tc.addr, func(t *testing.T) {
			if got := m.Contains(netip.MustParseAddr(tc.addr)); got != tc.want {
				t.Errorf("Contains(%s) = %v, want %v", tc.addr, got, tc.want)
			}
		})
	}
	if m.Contains(netip.Addr{}) {
		t.Error("Contains reports the zero Addr as a fake address")
	}
	var nilMap *Map
	if nilMap.Contains(netip.MustParseAddr("198.18.0.1")) {
		t.Error("nil Map.Contains reported true")
	}
}

func TestUsableBoundsAndLastAddr(t *testing.T) {
	tests := []struct {
		prefix    string
		wantFirst string
		wantLast  string
	}{
		{"198.18.0.0/15", "198.18.0.1", "198.19.255.254"},
		{"198.18.0.0/30", "198.18.0.1", "198.18.0.2"},
		{"2001:2::/48", "2001:2::1", "2001:2:0:ffff:ffff:ffff:ffff:fffe"},
		{"2001:2::/64", "2001:2::1", "2001:2::ffff:ffff:ffff:fffe"},
		{"2001:2::/126", "2001:2::1", "2001:2::2"},
	}
	for _, tc := range tests {
		t.Run(tc.prefix, func(t *testing.T) {
			prefix := netip.MustParsePrefix(tc.prefix)
			first, last := usableBounds(prefix)
			if first != netip.MustParseAddr(tc.wantFirst) {
				t.Errorf("first = %s, want %s", first, tc.wantFirst)
			}
			if last != netip.MustParseAddr(tc.wantLast) {
				t.Errorf("last = %s, want %s", last, tc.wantLast)
			}
			end := lastAddr(prefix)
			if !prefix.Contains(end) || prefix.Contains(end.Next()) {
				t.Errorf("lastAddr(%s) = %s, not the end of the prefix", prefix, end)
			}
		})
	}
}

func TestPoolUsableIncludesInnerZeroAnd255(t *testing.T) {
	p := newPool(defaultPrefix)
	for _, addr := range []string{"198.18.0.1", "198.18.0.255", "198.18.1.0", "198.19.255.254"} {
		if !p.usable(netip.MustParseAddr(addr)) {
			t.Errorf("usable(%s) = false, want true", addr)
		}
	}
	for _, addr := range []string{"198.18.0.0", "198.19.255.255", "::ffff:198.18.0.1", "2001:2::1"} {
		if p.usable(netip.MustParseAddr(addr)) {
			t.Errorf("usable(%s) = true, want false", addr)
		}
	}

	p6 := newPool(defaultPrefix6)
	for _, addr := range []string{"2001:2::1", "2001:2:0:1::", "2001:2:0:ffff:ffff:ffff:ffff:fffe"} {
		if !p6.usable(netip.MustParseAddr(addr)) {
			t.Errorf("usable(%s) = false, want true", addr)
		}
	}
	for _, addr := range []string{"2001:2::", "2001:2:0:ffff:ffff:ffff:ffff:ffff", "2001:2:1::", "2001:2::1%eth0"} {
		if p6.usable(netip.MustParseAddr(addr)) {
			t.Errorf("usable(%s) = true, want false", addr)
		}
	}
}

func TestPoolWrapsAndCarriesAcrossIPv6Hextets(t *testing.T) {
	p, err := newPoolAt(defaultPrefix6, netip.MustParseAddr("2001:2:0:0:ffff:ffff:ffff:ffff"), netip.MustParseAddr("2001:2:0:0:ffff:ffff:ffff:ffff"), false)
	if err != nil {
		t.Fatal(err)
	}
	first, ok := p.allocate()
	if !ok || first != netip.MustParseAddr("2001:2:0:0:ffff:ffff:ffff:ffff") {
		t.Fatalf("first allocate = %s, %v", first, ok)
	}
	second, ok := p.allocate()
	if !ok || second != netip.MustParseAddr("2001:2:0:1::") {
		t.Fatalf("second allocate = %s, %v; want carry into 4th hextet 2001:2:0:1::", second, ok)
	}

	// Stepping past the last usable address wraps to the first usable address.
	atEnd, err := newPoolAt(defaultPrefix6, netip.MustParseAddr("2001:2:0:ffff:ffff:ffff:ffff:fffe"), netip.MustParseAddr("2001:2:0:ffff:ffff:ffff:ffff:fffe"), false)
	if err != nil {
		t.Fatal(err)
	}
	a1, ok := atEnd.allocate()
	if !ok || a1 != netip.MustParseAddr("2001:2:0:ffff:ffff:ffff:ffff:fffe") {
		t.Fatalf("allocate at end = %s, %v", a1, ok)
	}
	a2, ok := atEnd.allocate()
	if !ok || a2 != netip.MustParseAddr("2001:2::1") {
		t.Fatalf("allocate after wrap = %s, %v; want 2001:2::1", a2, ok)
	}
}
