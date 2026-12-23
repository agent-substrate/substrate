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

package dns

import (
	"errors"
	"net/netip"

	"golang.org/x/net/dns/dnsmessage"

	"go.ate.dev/substrate/internal/atunnel/dns/protocol"
	"go.ate.dev/substrate/internal/atunnel/fakeip"
	"go.ate.dev/substrate/internal/egresspolicy"
)

// fakeAddressTTL is how many seconds a resolver may cache a fake address. The
// table keeps the address until the name is evicted, whatever the TTL. A short
// TTL makes a client that honors it pick up the new address soon after that.
const fakeAddressTTL = 30

// withFakeAddress replaces an upstream A or AAAA response with a fake address
// when the name matches a tcp rule, so atunnel can tunnel connections by name.
func (h *dnsHandler) withFakeAddress(raw []byte, hdr dnsmessage.Header, q dnsmessage.Question, p *dnsmessage.Parser) []byte {
	return h.withFakeAddressFor(raw, hdr, q, p, h.useFake)
}

// withFakeAddressFor is withFakeAddress with useFake in place of the
// handler's own policy.
func (h *dnsHandler) withFakeAddressFor(raw []byte, hdr dnsmessage.Header, q dnsmessage.Question, p *dnsmessage.Parser, useFake fakeAddressPolicy) []byte {
	if h.fakeIPs == nil || hdr.RCode != dnsmessage.RCodeSuccess || q.Class != dnsmessage.ClassINET {
		return raw
	}
	if q.Type != dnsmessage.TypeA && q.Type != dnsmessage.TypeAAAA {
		return raw
	}
	name, isHostname := egresspolicy.NormalizeHostname(q.Name.String())
	if !isHostname || !useFake(name) {
		return raw
	}
	tunneled, err := resolvesToTunneledAddress(p, q.Type)
	if err != nil || !tunneled {
		return raw
	}
	var (
		addr    netip.Addr
		outcome fakeip.LookupOutcome
	)
	if q.Type == dnsmessage.TypeAAAA {
		addr, outcome = h.fakeIPs.Address6(name)
	} else {
		addr, outcome = h.fakeIPs.Address(name)
	}
	h.metrics.recordLookup(q.Type, outcome)
	if outcome == fakeip.Exhausted {
		// Connections to the real addresses are tunneled by address instead.
		return raw
	}
	return protocol.AddressPacket(hdr, q, addr, fakeAddressTTL)
}

// resolvesToTunneledAddress reports whether the answers p is about to read
// hold qtype records whose addresses are all tunneled. Loopback, link-local,
// and unspecified addresses never leave the sandbox, so they keep real answers.
func resolvesToTunneledAddress(p *dnsmessage.Parser, qtype dnsmessage.Type) (bool, error) {
	if err := p.SkipAllQuestions(); err != nil {
		return false, err
	}
	found := false
	for {
		answer, err := p.AnswerHeader()
		if errors.Is(err, dnsmessage.ErrSectionDone) {
			return found, nil
		}
		if err != nil {
			return false, err
		}
		if answer.Type != qtype {
			if err := p.SkipAnswer(); err != nil {
				return false, err
			}
			continue
		}
		var addr netip.Addr
		switch qtype {
		case dnsmessage.TypeA:
			record, err := p.AResource()
			if err != nil {
				return false, err
			}
			addr = netip.AddrFrom4(record.A)
		case dnsmessage.TypeAAAA:
			record, err := p.AAAAResource()
			if err != nil {
				return false, err
			}
			// Unmap so IPv4-mapped loopback or link-local records are skipped too.
			addr = netip.AddrFrom16(record.AAAA).Unmap()
		}
		if addr.IsLoopback() || addr.IsLinkLocalUnicast() || addr.IsUnspecified() {
			return false, nil
		}
		found = true
	}
}
