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
	"bytes"
	"encoding/binary"
	"net"
	"testing"

	"golang.org/x/net/dns/dnsmessage"

	"go.ate.dev/substrate/internal/atunnel/dns/protocol"
	"go.ate.dev/substrate/internal/proto/ateletpb"
)

// FuzzDNSHandlerRequest checks that any DNS query forwarded by onUDPRequest or
// onTCPRequest is uncompressed, has no trailing bytes, and parses to the exact
// policy-checked question even after transaction ID rewrites.
func FuzzDNSHandlerRequest(f *testing.F) {
	exampleWire := []byte{7, 'e', 'x', 'a', 'm', 'p', 'l', 'e', 3, 'c', 'o', 'm', 0}
	compressedHeaderWire := []byte{7, 'e', 'x', 'a', 'm', 'p', 'l', 'e', 0xc0, 0x00}
	otherWire := []byte{5, 'o', 't', 'h', 'e', 'r', 3, 'c', 'o', 'm', 0}
	emptyOPT := []byte{
		0x00,       // root
		0x00, 0x29, // TYPE=OPT
		0x04, 0xd0, // UDP size=1232
		0x00, 0x00, 0x80, 0x00,
		0x00, 0x00, // RDLENGTH=0
	}
	cookieOPT := []byte{
		0x00,       // root
		0x00, 0x29, // TYPE=OPT
		0x04, 0xd0, // UDP size=1232
		0x00, 0x00, 0x80, 0x00,
		0x00, 0x0c, // RDLENGTH=12
		0x00, 0x0a, // Code=10 (COOKIE)
		0x00, 0x08, // Length=8
		1, 2, 3, 4, 5, 6, 7, 8,
	}

	f.Add(uint16(0x1234), uint16(0x0100), uint16(0), uint16(0), uint16(0), exampleWire, []byte(nil))
	f.Add(uint16(0x0000), uint16(0x0100), uint16(0), uint16(0), uint16(0), compressedHeaderWire, []byte(nil))
	f.Add(uint16(0x5678), uint16(0x0130), uint16(0), uint16(0), uint16(1), otherWire, emptyOPT)
	f.Add(uint16(0x9abc), uint16(0x0100), uint16(0), uint16(0), uint16(1), exampleWire, cookieOPT)
	f.Add(uint16(0xdef0), uint16(0x07f2), uint16(0), uint16(0), uint16(1), exampleWire, cookieOPT)

	eval := newEvaluator(&ateletpb.EgressPolicy{
		Rules: []*ateletpb.EgressRule{{
			Https: &ateletpb.EgressDestinations{Hostnames: []string{"*"}},
		}},
	})
	policyAllows := func(q dnsmessage.Question) bool {
		return eval.allowsHostname(q.Name.String())
	}

	clientAddr := &net.UDPAddr{IP: net.ParseIP("169.254.17.2"), Port: 54321}
	upstreams := []string{"10.96.0.10:53"}

	var (
		allowCalled bool
		checkedQ    dnsmessage.Question
	)
	allow := func(q dnsmessage.Question) bool {
		allowCalled = true
		checkedQ = q
		return policyAllows(q)
	}
	lim := newLimiter()
	pending := newPendingRequests(lim, newFakeUDPConnPool())
	h := newDNSHandler(pending, lim, allow, nil, nil, nil)

	f.Fuzz(func(t *testing.T, id, flags, anCount, nsCount, arCount uint16, qnameWire, trailing []byte) {
		raw := make([]byte, 0, 12+len(qnameWire)+4+len(trailing))
		raw = binary.BigEndian.AppendUint16(raw, id)
		raw = binary.BigEndian.AppendUint16(raw, flags)
		raw = binary.BigEndian.AppendUint16(raw, 1) // QDCOUNT=1
		raw = binary.BigEndian.AppendUint16(raw, anCount)
		raw = binary.BigEndian.AppendUint16(raw, nsCount)
		raw = binary.BigEndian.AppendUint16(raw, arCount)
		raw = append(raw, qnameWire...)
		raw = append(raw, 0x00, 0x01, 0x00, 0x01) // QTYPE=A, QCLASS=IN
		raw = append(raw, trailing...)
		if len(raw) > maxDatagramSize {
			return
		}

		allowCalled = false
		checkedQ = dnsmessage.Question{}
		if act := h.onUDPRequest(bytes.Clone(raw), clientAddr, upstreams); act.kind == actionForward {
			defer pending.clearAll()
			if !allowCalled {
				t.Fatal("onUDPRequest forwarded a query without invoking policy")
			}
			checkForwardedQuery(t, "UDP", act.payload, checkedQ, policyAllows)
			entry, ok := pending.entries[act.upstreamID]
			if !ok {
				t.Fatalf("onUDPRequest forwarded upstreamID %#x without recording a pending entry", act.upstreamID)
			}
			checkForwardedQuery(t, "UDP failover copy", entry.rawQuery, checkedQ, policyAllows)
			pending.clearAll()
		}
		if got := lim.inFlight.occupied(); got != 0 {
			t.Fatalf("inFlight slots = %d after UDP request handling, want 0", got)
		}

		allowCalled = false
		checkedQ = dnsmessage.Question{}
		if act := h.onTCPRequest(bytes.Clone(raw)); act.kind == actionForward {
			if !allowCalled {
				t.Fatal("onTCPRequest forwarded a query without invoking policy")
			}
			checkForwardedQuery(t, "TCP", act.payload, checkedQ, policyAllows)
		}
	})
}

func checkForwardedQuery(t *testing.T, transport string, payload []byte, wantQ dnsmessage.Question, allow queryPolicy) {
	t.Helper()
	if len(payload) < 12 || payload[2]&^0x01 != 0 || payload[3]&^0x30 != 0 {
		t.Fatalf("forwarded %s packet has non-query header flags: %x", transport, payload[:min(len(payload), 4)])
	}
	for _, txnID := range []uint16{binary.BigEndian.Uint16(payload[0:2]), 0xc000, 0xc02a} {
		pkt := bytes.Clone(payload)
		protocol.SetTxnID(pkt, txnID)
		got, err := protocol.ParseQuery(pkt)
		if err != nil {
			t.Fatalf("forwarded %s packet (id=%#x) failed ParseQuery: %v", transport, txnID, err)
		}
		cq := canonicalizeQuestion(got.Question())
		if cq != wantQ {
			t.Fatalf("forwarded %s question mutated (id=%#x): got %q, want %q", transport, txnID, cq.Name.String(), wantQ.Name.String())
		}
		if !allow(cq) {
			t.Fatalf("forwarded %s question %q violates egress policy", transport, cq.Name.String())
		}
	}
}
