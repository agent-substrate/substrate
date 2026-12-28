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
	"bytes"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/netip"
	"slices"
	"strings"
	"sync"
	"testing"
)

func mustPoolAt(t *testing.T, prefix netip.Prefix, start, next netip.Addr, exhausted bool) pool {
	t.Helper()
	p, err := newPoolAt(prefix, start, next, exhausted)
	if err != nil {
		t.Fatalf("newPoolAt(%s): %v", prefix, err)
	}
	return p
}

// mustAddress returns the IPv4 address m gives name, failing the test if the
// IPv4 pool has none left.
func mustAddress(t *testing.T, m *Map, name string) netip.Addr {
	t.Helper()
	addr, outcome := m.Address(name)
	if outcome == Exhausted {
		t.Fatalf("Address(%q) found no address left", name)
	}
	return addr
}

// mustAddress6 returns the IPv6 address m gives name, failing the test if the
// IPv6 pool has none left.
func mustAddress6(t *testing.T, m *Map, name string) netip.Addr {
	t.Helper()
	addr, outcome := m.Address6(name)
	if outcome == Exhausted {
		t.Fatalf("Address6(%q) found no address left", name)
	}
	return addr
}

func TestAddressIsStablePerName(t *testing.T) {
	m := newMap(slog.Default(), 8,
		mustPoolAt(t, defaultPrefix, netip.MustParseAddr("198.18.0.1"), netip.MustParseAddr("198.18.0.1"), false),
		mustPoolAt(t, defaultPrefix6, netip.MustParseAddr("2001:2::1"), netip.MustParseAddr("2001:2::1"), false),
	)
	first := mustAddress(t, m, "api.example.com")
	first6 := mustAddress6(t, m, "api.example.com")
	other6 := mustAddress6(t, m, "db.example.com")
	other := mustAddress(t, m, "db.example.com")
	if first == other || first6 == other6 {
		t.Fatalf("two names share an address: v4=%s/%s v6=%s/%s", first, other, first6, other6)
	}
	if again := mustAddress(t, m, "api.example.com"); again != first {
		t.Fatalf("the address of api.example.com changed from %s to %s", first, again)
	}
	if again6 := mustAddress6(t, m, "api.example.com"); again6 != first6 {
		t.Fatalf("the IPv6 address of api.example.com changed from %s to %s", first6, again6)
	}
	for _, addr := range []netip.Addr{first, first6, other, other6} {
		if !m.Contains(addr) {
			t.Errorf("Contains(%s) = false, want true", addr)
		}
	}
}

func TestFamiliesAreIndependent(t *testing.T) {
	m := newMap(slog.Default(), 8,
		mustPoolAt(t, defaultPrefix, netip.MustParseAddr("198.18.0.1"), netip.MustParseAddr("198.18.0.1"), false),
		mustPoolAt(t, defaultPrefix6, netip.MustParseAddr("2001:2::1"), netip.MustParseAddr("2001:2::1"), false),
	)
	// Querying A for a name does not allocate or resolve an IPv6 address for it.
	a4 := mustAddress(t, m, "v4only.example.com")
	if got, ok := m.Name(a4); !ok || got != "v4only.example.com" {
		t.Fatalf("Name(%s) = %q, %v", a4, got, ok)
	}
	if got, ok := m.Name(netip.MustParseAddr("2001:2::1")); ok {
		t.Fatalf("Name(2001:2::1) = %q, want unallocated", got)
	}

	// Querying AAAA for another name allocates the first IPv6 address independently.
	a6 := mustAddress6(t, m, "v6only.example.com")
	if a6 != netip.MustParseAddr("2001:2::1") {
		t.Fatalf("Address6(v6only) = %s, want 2001:2::1", a6)
	}
	if got, ok := m.Name(a6); !ok || got != "v6only.example.com" {
		t.Fatalf("Name(%s) = %q, %v", a6, got, ok)
	}
}

func TestName(t *testing.T) {
	m := newMap(slog.Default(), 8,
		mustPoolAt(t, defaultPrefix, netip.MustParseAddr("198.18.0.1"), netip.MustParseAddr("198.18.0.1"), false),
		mustPoolAt(t, defaultPrefix6, netip.MustParseAddr("2001:2::1"), netip.MustParseAddr("2001:2::1"), false),
	)
	addr := mustAddress(t, m, "api.example.com")
	addr6 := mustAddress6(t, m, "api.example.com")

	tests := []struct {
		name     string
		addr     netip.Addr
		wantName string
		wantOK   bool
	}{
		{name: "known IPv4 address", addr: addr, wantName: "api.example.com", wantOK: true},
		{name: "known IPv4 address, IPv4-mapped", addr: netip.AddrFrom16(addr.As16()), wantName: "api.example.com", wantOK: true},
		{name: "known IPv6 address", addr: addr6, wantName: "api.example.com", wantOK: true},
		{name: "IPv6 address with zone", addr: addr6.WithZone("eth0")},
		{name: "fake IPv4 address no name holds", addr: addr.Next()},
		{name: "fake IPv6 address no name holds", addr: addr6.Next()},
		{name: "address outside the IPv4 pool", addr: netip.MustParseAddr("93.184.216.34")},
		{name: "address outside the IPv6 pool", addr: netip.MustParseAddr("2001:db8::1")},
		{name: "IPv6 address past the /48 range", addr: netip.MustParseAddr("2001:2:1::1")},
		{name: "zero address", addr: netip.Addr{}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := m.Name(tc.addr)
			if got != tc.wantName || ok != tc.wantOK {
				t.Errorf("Name(%s) = %q, %v, want %q, %v", tc.addr, got, ok, tc.wantName, tc.wantOK)
			}
		})
	}
}

func TestFullMapForgetsNameUsedLongestAgo(t *testing.T) {
	tests := []struct {
		name string
		// touch uses an entry after a, b and c were added in that order.
		touch      func(m *Map, a, a6 netip.Addr)
		wantForgot string
	}{
		{name: "nothing used since", touch: func(*Map, netip.Addr, netip.Addr) {}, wantForgot: "a.example.com"},
		{name: "IPv4 lookup of the name", touch: func(m *Map, _, _ netip.Addr) { m.Address("a.example.com") }, wantForgot: "b.example.com"},
		{name: "IPv6 lookup of the name", touch: func(m *Map, _, _ netip.Addr) { m.Address6("a.example.com") }, wantForgot: "b.example.com"},
		{name: "connection to the IPv4 address", touch: func(m *Map, a, _ netip.Addr) { m.Name(a) }, wantForgot: "b.example.com"},
		{name: "connection to the IPv6 address", touch: func(m *Map, _, a6 netip.Addr) { m.Name(a6) }, wantForgot: "b.example.com"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			m := newMap(slog.Default(), 3, newPool(defaultPrefix), newPool(defaultPrefix6))
			addresses := map[string]netip.Addr{}
			addresses6 := map[string]netip.Addr{}
			for _, name := range []string{"a.example.com", "b.example.com", "c.example.com"} {
				addresses[name] = mustAddress(t, m, name)
				addresses6[name] = mustAddress6(t, m, name)
			}
			// Dual-stack entries share one slot per name, so 3 names fill capacity 3.
			if m.recent.Len() != 3 {
				t.Fatalf("len = %d, want 3", m.recent.Len())
			}
			tc.touch(m, addresses["a.example.com"], addresses6["a.example.com"])
			mustAddress(t, m, "d.example.com")

			for name, addr := range addresses {
				addr6 := addresses6[name]
				got, ok := m.Name(addr)
				got6, ok6 := m.Name(addr6)
				if name == tc.wantForgot {
					if ok || ok6 {
						t.Errorf("Name(%s)=%q,%v Name(%s)=%q,%v, want both forgotten", addr, got, ok, addr6, got6, ok6)
					}
					continue
				}
				if !ok || got != name || !ok6 || got6 != name {
					t.Errorf("Name(%s)=%q,%v Name(%s)=%q,%v, want %q", addr, got, ok, addr6, got6, ok6, name)
				}
			}
		})
	}
}

// A client may still hold the address of a forgotten name, so the name gets a
// new one when it is looked up again and the old one stays unused.
func TestForgottenNameGetsNewAddress(t *testing.T) {
	m := newMap(slog.Default(), 1, newPool(defaultPrefix), newPool(defaultPrefix6))
	first := mustAddress(t, m, "a.example.com")
	mustAddress(t, m, "b.example.com")
	if again := mustAddress(t, m, "a.example.com"); again == first {
		t.Fatalf("a.example.com got %s back after losing it", first)
	}
	if name, ok := m.Name(first); ok {
		t.Fatalf("Name(%s) = %q, want the address to stay unused", first, name)
	}
}

func TestAddressIsGivenOutOnce(t *testing.T) {
	const usableIPv4 = (1 << 17) - 2
	m := newMap(slog.Default(), 4, newPool(defaultPrefix), newPool(defaultPrefix6))
	seen := make(map[netip.Addr]bool, usableIPv4)
	for i := range usableIPv4 {
		addr := mustAddress(t, m, fmt.Sprintf("host-%d.example.com", i))
		if seen[addr] {
			t.Fatalf("name %d got %s, which an earlier name had", i, addr)
		}
		if !m.pool4.usable(addr) {
			t.Fatalf("name %d got the unusable address %s", i, addr)
		}
		seen[addr] = true
	}

	// Every usable IPv4 address has been given out, so a new name gets none.
	if addr, outcome := m.Address("one-more.example.com"); outcome != Exhausted {
		t.Fatalf("Address() = %s, want none left", addr)
	}
	// The names the map still holds keep theirs, and IPv6 still allocates.
	last := fmt.Sprintf("host-%d.example.com", usableIPv4-1)
	addr, outcome := m.Address(last)
	if outcome == Exhausted {
		t.Fatalf("Address(%q) found none, want the address it already had", last)
	}
	if name, ok := m.Name(addr); !ok || name != last {
		t.Fatalf("Name(%s) = %q, %v, want %q", addr, name, ok, last)
	}
	addr6 := mustAddress6(t, m, "one-more.example.com")
	if name, ok := m.Name(addr6); !ok || name != "one-more.example.com" {
		t.Fatalf("Name(%s) = %q, %v, want one-more.example.com", addr6, name, ok)
	}
}

func TestIPv4ExhaustionDoesNotAffectIPv6OrEvict(t *testing.T) {
	small4 := newPool(netip.MustParsePrefix("198.18.0.0/30")) // 2 usable: .1, .2
	m := newMap(slog.Default(), 2, small4, newPool(defaultPrefix6))

	a4 := mustAddress(t, m, "a.example.com")
	b4 := mustAddress(t, m, "b.example.com")
	b6 := mustAddress6(t, m, "b.example.com")

	// A failed IPv4 lookup for a brand-new name must not evict a.example.com or insert c.
	if addr, outcome := m.Address("c.example.com"); outcome != Exhausted {
		t.Fatalf("Address(c) = %s, want exhausted", addr)
	}
	if got, ok := m.Name(a4); !ok || got != "a.example.com" {
		t.Fatalf("a.example.com was evicted after failed Address(c): %q, %v", got, ok)
	}
	if _, ok := m.byName["c.example.com"]; ok {
		t.Fatal("failed Address(c) inserted an empty entry")
	}

	// IPv6 still allocates for c (evicting the oldest entry, b, since Name(a4) touched a),
	// and a failed IPv4 lookup on c keeps c's IPv6 address intact.
	c6 := mustAddress6(t, m, "c.example.com")
	if addr, outcome := m.Address("c.example.com"); outcome != Exhausted {
		t.Fatalf("Address(c) = %s, want exhausted", addr)
	}
	if got, ok := m.Name(c6); !ok || got != "c.example.com" {
		t.Fatalf("c.example.com lost IPv6 after failed IPv4 lookup: %q, %v", got, ok)
	}
	if got, ok := m.Name(a4); !ok || got != "a.example.com" {
		t.Fatalf("a.example.com IPv4 = %q, %v, want a.example.com", got, ok)
	}
	if _, ok := m.Name(b4); ok {
		t.Fatal("b.example.com IPv4 should have been evicted when c was added")
	}
	if _, ok := m.Name(b6); ok {
		t.Fatal("b.example.com IPv6 should have been evicted when c was added")
	}
}

func TestRunningOutWarnsOnce(t *testing.T) {
	var logs bytes.Buffer
	small4 := newPool(netip.MustParsePrefix("198.18.0.0/30"))
	small6 := newPool(netip.MustParsePrefix("2001:2::/126"))
	m := newMap(slog.New(slog.NewTextHandler(&logs, nil)), capacity, small4, small6)
	mustAddress(t, m, "a.example.com")
	mustAddress(t, m, "b.example.com")
	if logs.Len() != 0 {
		t.Fatalf("the map logged before running out:\n%s", logs.String())
	}

	for i := range 3 {
		if addr, outcome := m.Address(fmt.Sprintf("new-%d.example.com", i)); outcome != Exhausted {
			t.Fatalf("Address() = %s, want none left", addr)
		}
	}
	if got := strings.Count(logs.String(), "level=WARN"); got != 1 {
		t.Fatalf("the map logged %d warnings after IPv4 ran out, want 1:\n%s", got, logs.String())
	}

	mustAddress6(t, m, "a.example.com")
	mustAddress6(t, m, "b.example.com")
	for i := range 3 {
		if addr, outcome := m.Address6(fmt.Sprintf("new6-%d.example.com", i)); outcome != Exhausted {
			t.Fatalf("Address6() = %s, want none left", addr)
		}
	}
	if got := strings.Count(logs.String(), "level=WARN"); got != 2 {
		t.Fatalf("the map logged %d warnings after both pools ran out, want 2:\n%s", got, logs.String())
	}
}

// mapModel is a simple model to check Map against: its names, most recently
// used first, and every address it ever saw given out.
type mapModel struct {
	capacity  int
	names     []string
	addresses map[string]netip.Addr
	givenOut  map[netip.Addr]bool
}

func (m *mapModel) use(name string) {
	if i := slices.Index(m.names, name); i >= 0 {
		m.names = slices.Delete(m.names, i, i+1)
	}
	m.names = slices.Insert(m.names, 0, name)
}

// address records that Map returned got for name and reports what is wrong
// with it, if anything.
func (m *mapModel) address(name string, got netip.Addr) error {
	if want, ok := m.addresses[name]; ok {
		m.use(name)
		if got != want {
			return fmt.Errorf("address of %s changed from %s to %s", name, want, got)
		}
		return nil
	}
	if m.givenOut[got] {
		return fmt.Errorf("%s got %s, which was given out before", name, got)
	}
	if len(m.names) == m.capacity {
		oldest := m.names[len(m.names)-1]
		m.names = m.names[:len(m.names)-1]
		delete(m.addresses, oldest)
	}
	m.givenOut[got] = true
	m.addresses[name] = got
	m.use(name)
	return nil
}

// name returns what Map.Name should return for addr.
func (m *mapModel) name(addr netip.Addr) (string, bool) {
	for name, held := range m.addresses {
		if held == addr {
			m.use(name)
			return name, true
		}
	}
	return "", false
}

func TestMapMatchesModel(t *testing.T) {
	const (
		mapCapacity = 8
		steps       = 20000
	)
	m := newMap(slog.Default(), mapCapacity, newPool(defaultPrefix), newPool(defaultPrefix6))
	model := &mapModel{capacity: mapCapacity, addresses: map[string]netip.Addr{}, givenOut: map[netip.Addr]bool{}}
	// More names than the map holds, so names are forgotten and come back.
	names := make([]string, 3*mapCapacity)
	for i := range names {
		names[i] = fmt.Sprintf("host-%d.example.com", i)
	}
	var issued []netip.Addr

	for step := range steps {
		if len(issued) == 0 || rand.IntN(2) == 0 {
			name := names[rand.IntN(len(names))]
			got := mustAddress(t, m, name)
			if err := model.address(name, got); err != nil {
				t.Fatalf("step %d: %v", step, err)
			}
			issued = append(issued, got)
			continue
		}
		addr := issued[rand.IntN(len(issued))]
		gotName, gotOK := m.Name(addr)
		wantName, wantOK := model.name(addr)
		if gotName != wantName || gotOK != wantOK {
			t.Fatalf("step %d: Name(%s) = %q, %v, want %q, %v", step, addr, gotName, gotOK, wantName, wantOK)
		}
	}
}

func TestMapConcurrentUse(t *testing.T) {
	m := newMap(slog.Default(), 16, newPool(defaultPrefix), newPool(defaultPrefix6))
	var wg sync.WaitGroup
	for worker := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 2000 {
				name := fmt.Sprintf("host-%d.example.com", (worker+i)%32)
				addr, outcome := m.Address(name)
				if outcome == Exhausted {
					t.Errorf("Address(%q) found no address left", name)
					return
				}
				if got, ok := m.Name(addr); ok && got != name {
					t.Errorf("Name(%s) = %q, want %q", addr, got, name)
					return
				}
				addr6, outcome := m.Address6(name)
				if outcome == Exhausted {
					t.Errorf("Address6(%q) found no address left", name)
					return
				}
				if got, ok := m.Name(addr6); ok && got != name {
					t.Errorf("Name(%s) = %q, want %q", addr6, got, name)
					return
				}
			}
		}()
	}
	wg.Wait()
}
