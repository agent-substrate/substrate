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
	"container/list"
	"log/slog"
	"net/netip"
	"sync"
)

// capacity is how many names a map holds. It bounds the worker memory one
// actor's lookups can take.
const capacity = 4096

// Map correlates domain names and synthetic IP addresses for one actor. It is
// safe for concurrent use.
type Map struct {
	mu     sync.Mutex
	byName map[string]*list.Element
	byAddr map[netip.Addr]*list.Element
	// recent holds every *entry, most recently used first.
	recent   *list.List
	pool4    pool
	pool6    pool
	capacity int
	// log carries the actor's attributes, so warnings identify which actor ran out.
	log *slog.Logger
}

// entry is one name and the fake addresses handed out for it (zero if a family
// has not been requested).
type entry struct {
	name  string
	addr4 netip.Addr
	addr6 netip.Addr
}

// New returns an empty map that logs to log.
func New(log *slog.Logger) *Map {
	return newMap(log, capacity, newPool(defaultPrefix), newPool(defaultPrefix6))
}

func newMap(log *slog.Logger, capacity int, pool4, pool6 pool) *Map {
	return &Map{
		log:      log,
		byName:   make(map[string]*list.Element),
		byAddr:   make(map[netip.Addr]*list.Element),
		recent:   list.New(),
		pool4:    pool4,
		pool6:    pool6,
		capacity: capacity,
	}
}

// Contains reports whether addr is in this map's IPv4 or IPv6 fake address range.
func (m *Map) Contains(addr netip.Addr) bool {
	if m == nil {
		return false
	}
	return m.pool4.contains(addr) || m.pool6.contains(addr)
}

type addressFamily uint8

const (
	familyIPv4 addressFamily = iota
	familyIPv6
)

func (f addressFamily) String() string {
	if f == familyIPv6 {
		return "IPv6"
	}
	return "IPv4"
}

// LookupOutcome describes a lookup for one hostname and address family.
type LookupOutcome uint8

const (
	Existing  LookupOutcome = iota // The name already had an address in this family.
	Allocated                      // A new address fit without evicting a name.
	Evicted                        // Allocating the address displaced another name.
	Exhausted                      // This family has no unused addresses left.
)

// Address returns the fake IPv4 address of name, allocating one if it has none.
// It returns a zero address on Exhausted.
func (m *Map) Address(name string) (netip.Addr, LookupOutcome) {
	return m.addressFor(name, familyIPv4)
}

// Address6 returns the fake IPv6 address of name, allocating one if it has
// none. It returns a zero address on Exhausted.
func (m *Map) Address6(name string) (netip.Addr, LookupOutcome) {
	return m.addressFor(name, familyIPv6)
}

func (m *Map) addressFor(name string, family addressFamily) (netip.Addr, LookupOutcome) {
	m.mu.Lock()
	defer m.mu.Unlock()

	p := &m.pool4
	if family == familyIPv6 {
		p = &m.pool6
	}

	if element, ok := m.byName[name]; ok {
		e := element.Value.(*entry)
		existing := e.addr4
		if family == familyIPv6 {
			existing = e.addr6
		}
		if existing.IsValid() {
			m.recent.MoveToFront(element)
			return existing, Existing
		}
		addr, ok := m.allocate(p, family)
		if !ok {
			return netip.Addr{}, Exhausted
		}
		if family == familyIPv6 {
			e.addr6 = addr
		} else {
			e.addr4 = addr
		}
		m.byAddr[addr] = element
		m.recent.MoveToFront(element)
		return addr, Allocated
	}

	addr, ok := m.allocate(p, family)
	if !ok {
		return netip.Addr{}, Exhausted
	}
	outcome := Allocated
	if m.recent.Len() >= m.capacity {
		outcome = Evicted
		oldest := m.recent.Remove(m.recent.Back()).(*entry)
		delete(m.byName, oldest.name)
		if oldest.addr4.IsValid() {
			delete(m.byAddr, oldest.addr4)
		}
		if oldest.addr6.IsValid() {
			delete(m.byAddr, oldest.addr6)
		}
	}
	e := &entry{name: name}
	if family == familyIPv6 {
		e.addr6 = addr
	} else {
		e.addr4 = addr
	}
	m.add(e)
	return addr, outcome
}

func (m *Map) allocate(p *pool, family addressFamily) (netip.Addr, bool) {
	addr, ok := p.allocate()
	if ok {
		return addr, true
	}
	// Once per pool, since every new name the actor looks up lands here from now on.
	if !p.ranOut {
		p.ranOut = true
		if m.log != nil {
			m.log.Warn("The actor has used up its fake DNS addresses; names it has not looked up before now resolve to their real addresses",
				slog.String("family", family.String()))
		}
	}
	return netip.Addr{}, false
}

// Name returns the name addr was given to, for either its IPv4 or IPv6 fake
// address. It reports false for an unknown or evicted address.
func (m *Map) Name(addr netip.Addr) (string, bool) {
	if !m.Contains(addr) {
		return "", false
	}
	addr = addr.Unmap()
	m.mu.Lock()
	defer m.mu.Unlock()
	element, ok := m.byAddr[addr]
	if !ok {
		return "", false
	}
	m.recent.MoveToFront(element)
	return element.Value.(*entry).name, true
}

// add records e as the most recently used entry.
func (m *Map) add(e *entry) {
	element := m.recent.PushFront(e)
	m.byName[e.name] = element
	if e.addr4.IsValid() {
		m.byAddr[e.addr4] = element
	}
	if e.addr6.IsValid() {
		m.byAddr[e.addr6] = element
	}
}
