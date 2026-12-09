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

	"go.ate.dev/substrate/internal/atunnel/dns/protocol"
	"golang.org/x/net/dns/dnsmessage"
)

func buildTestMessage(t *testing.T, hdr dnsmessage.Header, questions []dnsmessage.Question) []byte {
	t.Helper()
	b := dnsmessage.NewBuilder(nil, hdr)
	if len(questions) > 0 {
		if err := b.StartQuestions(); err != nil {
			t.Fatal(err)
		}
		for _, q := range questions {
			if err := b.Question(q); err != nil {
				t.Fatal(err)
			}
		}
	}
	msg, err := b.Finish()
	if err != nil {
		t.Fatal(err)
	}
	return msg
}

// checkUncacheableNegativeAnswer checks that the rest of the reply p is
// parsing carries an SOA record that forbids caching the negative answer.
func checkUncacheableNegativeAnswer(t *testing.T, parser *dnsmessage.Parser) {
	t.Helper()
	if err := parser.SkipAllQuestions(); err != nil {
		t.Fatalf("skipping questions: %v", err)
	}
	if err := parser.SkipAllAnswers(); err != nil {
		t.Fatalf("skipping answers: %v", err)
	}
	authorities, err := parser.AllAuthorities()
	if err != nil {
		t.Fatalf("parsing authorities: %v", err)
	}
	if len(authorities) != 1 {
		t.Fatalf("authorities = %+v, want one SOA record", authorities)
	}
	soa, ok := authorities[0].Body.(*dnsmessage.SOAResource)
	if !ok {
		t.Fatalf("authority record = %T, want *dnsmessage.SOAResource", authorities[0].Body)
	}
	if authorities[0].Header.TTL != 0 || soa.MinTTL != 0 {
		t.Errorf("SOA TTL = %d, MINIMUM = %d; want both 0 so the answer is not cached", authorities[0].Header.TTL, soa.MinTTL)
	}
}

func TestDNSHandlerOnRequestDrop(t *testing.T) {
	lim := &limiter{
		inFlight:    &limiterSlots{max: 1},
		connections: &limiterSlots{max: 1},
	}
	pending := newPendingRequests(lim, newFakeUDPConnPool())
	h := newDNSHandler(pending, lim, nil, nil, nil, nil)
	upstreams := []string{"10.96.0.10:53"}

	// 1. Short packet (< 12 bytes).
	if act := h.onUDPRequest([]byte{1, 2, 3, 4}, nil, upstreams); act.kind != actionDrop {
		t.Errorf("short UDP packet action = %v, want actionDrop", act.kind)
	}
	if act := h.onTCPRequest([]byte{1, 2, 3, 4}); act.kind != actionDrop {
		t.Errorf("short TCP packet action = %v, want actionDrop", act.kind)
	}

	// 2. Packet with QR == 1 (response bit set).
	resp := dnsAnswer(dnsQuery(0x1234), 0)
	if act := h.onUDPRequest(resp, nil, upstreams); act.kind != actionDrop {
		t.Errorf("QR=1 UDP packet action = %v, want actionDrop", act.kind)
	}
	if act := h.onTCPRequest(resp); act.kind != actionDrop {
		t.Errorf("QR=1 TCP packet action = %v, want actionDrop", act.kind)
	}

	// 3. Rate-limited (inFlight full) drops UDP requests.
	lim.inFlight.tryAcquire()
	defer lim.inFlight.release()
	if act := h.onUDPRequest(dnsQuery(0x1234), nil, upstreams); act.kind != actionDrop {
		t.Errorf("rate-limited UDP packet action = %v, want actionDrop", act.kind)
	}
}

func TestDNSHandlerOnRequestSynthesizedReplies(t *testing.T) {
	lim := newLimiter()
	pending := newPendingRequests(lim, newFakeUDPConnPool())
	allow := func(q dnsmessage.Question) bool {
		return q.Name.String() != "blocked.example.com." && q.Type != dnsmessage.TypeTXT
	}
	h := newDNSHandler(pending, lim, allow, nil, nil, nil)
	upstreams := []string{"10.96.0.10:53"}

	qExample := dnsmessage.Question{
		Name:  dnsmessage.MustNewName("example.com."),
		Type:  dnsmessage.TypeA,
		Class: dnsmessage.ClassINET,
	}

	tests := []struct {
		name      string
		raw       []byte
		wantRCode dnsmessage.RCode
	}{
		{
			name: "QDCOUNT == 0 -> FORMERR",
			raw: buildTestMessage(t, dnsmessage.Header{
				ID:               0x1001,
				RecursionDesired: true,
			}, nil),
			wantRCode: dnsmessage.RCodeFormatError,
		},
		{
			name: "QDCOUNT == 2 -> FORMERR",
			raw: buildTestMessage(t, dnsmessage.Header{
				ID:               0x1002,
				RecursionDesired: true,
			}, []dnsmessage.Question{qExample, qExample}),
			wantRCode: dnsmessage.RCodeFormatError,
		},
		{
			name: "malformed question name -> FORMERR",
			raw: []byte{
				0x10, 0x03, 0x01, 0x00,
				0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
				0x10, 'a', 'b', // label length 16 but truncated
			},
			wantRCode: dnsmessage.RCodeFormatError,
		},
		{
			name: "compressed QNAME pointing into header -> FORMERR",
			raw: []byte{
				0x00, 0x00, 0x01, 0x00,
				0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
				7, 'e', 'x', 'a', 'm', 'p', 'l', 'e',
				0xc0, 0x00,
				0x00, 0x01, 0x00, 0x01,
			},
			wantRCode: dnsmessage.RCodeFormatError,
		},
		{
			name: "trailing bytes after question -> FORMERR",
			raw: append(
				buildTestMessage(t, dnsmessage.Header{
					ID:               0x1009,
					RecursionDesired: true,
				}, []dnsmessage.Question{qExample}),
				0x00,
			),
			wantRCode: dnsmessage.RCodeFormatError,
		},
		{
			name: "non-zero ANCOUNT -> FORMERR",
			raw: func() []byte {
				b := buildTestMessage(t, dnsmessage.Header{
					ID:               0x100a,
					RecursionDesired: true,
				}, []dnsmessage.Question{qExample})
				binary.BigEndian.PutUint16(b[6:8], 1)
				return b
			}(),
			wantRCode: dnsmessage.RCodeFormatError,
		},
		{
			name: "non-zero NSCOUNT -> FORMERR",
			raw: func() []byte {
				b := buildTestMessage(t, dnsmessage.Header{
					ID:               0x100b,
					RecursionDesired: true,
				}, []dnsmessage.Question{qExample})
				binary.BigEndian.PutUint16(b[8:10], 1)
				return b
			}(),
			wantRCode: dnsmessage.RCodeFormatError,
		},
		{
			name: "ARCOUNT == 2 -> FORMERR",
			raw: func() []byte {
				var optHdr dnsmessage.ResourceHeader
				if err := optHdr.SetEDNS0(1232, dnsmessage.RCodeSuccess, false); err != nil {
					t.Fatal(err)
				}
				b := dnsmessage.NewBuilder(nil, dnsmessage.Header{ID: 0x100c, RecursionDesired: true})
				if err := b.StartQuestions(); err != nil {
					t.Fatal(err)
				}
				if err := b.Question(qExample); err != nil {
					t.Fatal(err)
				}
				if err := b.StartAdditionals(); err != nil {
					t.Fatal(err)
				}
				if err := b.OPTResource(optHdr, dnsmessage.OPTResource{}); err != nil {
					t.Fatal(err)
				}
				if err := b.OPTResource(optHdr, dnsmessage.OPTResource{}); err != nil {
					t.Fatal(err)
				}
				msg, err := b.Finish()
				if err != nil {
					t.Fatal(err)
				}
				return msg
			}(),
			wantRCode: dnsmessage.RCodeFormatError,
		},
		{
			name: "non-OPT additional record -> FORMERR",
			raw: func() []byte {
				b := dnsmessage.NewBuilder(nil, dnsmessage.Header{ID: 0x100d, RecursionDesired: true})
				if err := b.StartQuestions(); err != nil {
					t.Fatal(err)
				}
				if err := b.Question(qExample); err != nil {
					t.Fatal(err)
				}
				if err := b.StartAdditionals(); err != nil {
					t.Fatal(err)
				}
				if err := b.AResource(
					dnsmessage.ResourceHeader{Name: dnsmessage.MustNewName("example.com."), Class: dnsmessage.ClassINET, TTL: 60},
					dnsmessage.AResource{A: [4]byte{127, 0, 0, 1}},
				); err != nil {
					t.Fatal(err)
				}
				msg, err := b.Finish()
				if err != nil {
					t.Fatal(err)
				}
				return msg
			}(),
			wantRCode: dnsmessage.RCodeFormatError,
		},
		{
			name: "trailing bytes after OPT -> FORMERR",
			raw: func() []byte {
				var optHdr dnsmessage.ResourceHeader
				if err := optHdr.SetEDNS0(1232, dnsmessage.RCodeSuccess, false); err != nil {
					t.Fatal(err)
				}
				b := dnsmessage.NewBuilder(nil, dnsmessage.Header{ID: 0x100e, RecursionDesired: true})
				if err := b.StartQuestions(); err != nil {
					t.Fatal(err)
				}
				if err := b.Question(qExample); err != nil {
					t.Fatal(err)
				}
				if err := b.StartAdditionals(); err != nil {
					t.Fatal(err)
				}
				if err := b.OPTResource(optHdr, dnsmessage.OPTResource{}); err != nil {
					t.Fatal(err)
				}
				msg, err := b.Finish()
				if err != nil {
					t.Fatal(err)
				}
				return append(msg, 0x00)
			}(),
			wantRCode: dnsmessage.RCodeFormatError,
		},
		{
			name: "OPT option overflows RDLENGTH -> FORMERR",
			raw: func() []byte {
				msg := buildTestMessage(t, dnsmessage.Header{
					ID:               0x100f,
					RecursionDesired: true,
				}, []dnsmessage.Question{qExample})
				binary.BigEndian.PutUint16(msg[10:12], 1)
				return append(msg,
					0x00,       // root
					0x00, 0x29, // TYPE=OPT
					0x04, 0xd0, // UDP size=1232
					0x00, 0x00, 0x00, 0x00,
					0x00, 0x06, // RDLENGTH=6
					0x00, 0x0a, // Code=10
					0x00, 0x08, // Option len=8 (exceeds RDLENGTH)
					0x01, 0x02,
				)
			}(),
			wantRCode: dnsmessage.RCodeFormatError,
		},
		{
			name: "non-zero OpCode -> NOTIMP",
			raw: buildTestMessage(t, dnsmessage.Header{
				ID:               0x1004,
				OpCode:           1, // IQUERY
				RecursionDesired: true,
			}, []dnsmessage.Question{qExample}),
			wantRCode: dnsmessage.RCodeNotImplemented,
		},
		{
			name: "QTYPE AXFR -> NOTIMP",
			raw: buildTestMessage(t, dnsmessage.Header{
				ID:               0x1005,
				RecursionDesired: true,
			}, []dnsmessage.Question{{
				Name:  dnsmessage.MustNewName("example.com."),
				Type:  dnsmessage.TypeAXFR,
				Class: dnsmessage.ClassINET,
			}}),
			wantRCode: dnsmessage.RCodeNotImplemented,
		},
		{
			name: "QTYPE IXFR -> NOTIMP",
			raw: buildTestMessage(t, dnsmessage.Header{
				ID:               0x1006,
				RecursionDesired: true,
			}, []dnsmessage.Question{{
				Name:  dnsmessage.MustNewName("example.com."),
				Type:  protocol.TypeIXFR,
				Class: dnsmessage.ClassINET,
			}}),
			wantRCode: dnsmessage.RCodeNotImplemented,
		},
		{
			name: "disallowed domain -> NXDOMAIN",
			raw: buildTestMessage(t, dnsmessage.Header{
				ID:               0x1007,
				RecursionDesired: true,
			}, []dnsmessage.Question{{
				Name:  dnsmessage.MustNewName("Blocked.Example.COM."),
				Type:  dnsmessage.TypeA,
				Class: dnsmessage.ClassINET,
			}}),
			wantRCode: dnsmessage.RCodeNameError,
		},
		{
			name: "disallowed record type -> NXDOMAIN",
			raw: buildTestMessage(t, dnsmessage.Header{
				ID:               0x1008,
				RecursionDesired: true,
			}, []dnsmessage.Question{{
				Name:  dnsmessage.MustNewName("example.com."),
				Type:  dnsmessage.TypeTXT,
				Class: dnsmessage.ClassINET,
			}}),
			wantRCode: dnsmessage.RCodeNameError,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			wantID := binary.BigEndian.Uint16(tc.raw[0:2])
			for _, act := range []action{
				h.onUDPRequest(tc.raw, nil, upstreams),
				h.onTCPRequest(tc.raw),
			} {
				if act.kind != actionReply {
					t.Fatalf("action.kind = %v, want actionReply", act.kind)
				}
				var p dnsmessage.Parser
				hdr, err := p.Start(act.payload)
				if err != nil {
					t.Fatalf("parsing synthesized reply: %v", err)
				}
				if hdr.ID != wantID {
					t.Errorf("reply ID = %#x, want %#x", hdr.ID, wantID)
				}
				if !hdr.Response {
					t.Error("reply QR = false, want true")
				}
				if hdr.RCode != tc.wantRCode {
					t.Errorf("reply RCode = %v, want %v", hdr.RCode, tc.wantRCode)
				}
				if hdr.RCode == dnsmessage.RCodeNameError {
					checkUncacheableNegativeAnswer(t, &p)
				}
				if got := lim.inFlight.occupied(); got != 0 {
					t.Errorf("inFlight slots = %d after synthesized reply, want 0", got)
				}
			}
		})
	}
}

func TestDNSHandlerUDPForwardAndResponseValidation(t *testing.T) {
	lim := newLimiter()
	pending := newPendingRequests(lim, newFakeUDPConnPool())
	h := newDNSHandler(pending, lim, nil, nil, nil, nil)

	upstream1 := &net.UDPAddr{IP: net.ParseIP("10.96.0.10"), Port: 53}
	upstream2 := &net.UDPAddr{IP: net.ParseIP("10.96.0.11"), Port: 53}
	wrongUpstream := &net.UDPAddr{IP: net.ParseIP("10.96.0.99"), Port: 53}
	clientAddr := &net.UDPAddr{IP: net.ParseIP("169.254.0.2"), Port: 54321}

	// Send query with mixed-case QNAME to verify case-insensitive RFC 4343 matching.
	query := buildTestMessage(t, dnsmessage.Header{
		ID:               0xbeef,
		RecursionDesired: true,
	}, []dnsmessage.Question{{
		Name:  dnsmessage.MustNewName("ExAmPlE.CoM."),
		Type:  dnsmessage.TypeA,
		Class: dnsmessage.ClassINET,
	}})

	act := h.onUDPRequest(bytes.Clone(query), clientAddr, []string{upstream1.String(), upstream2.String()})
	if act.kind != actionForward {
		t.Fatalf("onUDPRequest kind = %v, want actionForward", act.kind)
	}
	rewritten := act.payload
	upstreamID := act.upstreamID
	if gotID := binary.BigEndian.Uint16(rewritten[0:2]); gotID != upstreamID {
		t.Fatalf("payload ID = %#x, want upstreamID %#x", gotID, upstreamID)
	}

	// 1. Response with QR == 0 is dropped.
	if res := h.onUDPResponse(rewritten, upstream1, act.conn); res.kind != actionDrop {
		t.Errorf("QR=0 response kind = %v, want actionDrop", res.kind)
	}

	// 2. Response from unexpected upstream address is dropped without evicting pending request.
	validResp := dnsAnswer(rewritten, 0)
	if res := h.onUDPResponse(validResp, wrongUpstream, act.conn); res.kind != actionDrop {
		t.Errorf("wrong upstream source kind = %v, want actionDrop", res.kind)
	}

	// 2b. Response arriving on a different UDP socket than the one recorded is dropped.
	if res := h.onUDPResponse(validResp, upstream1, &fakePacketConn{}); res.kind != actionDrop {
		t.Errorf("wrong socket response kind = %v, want actionDrop", res.kind)
	}

	// 3. Response with wrong transaction ID is dropped.
	wrongIDResp := bytes.Clone(validResp)
	binary.BigEndian.PutUint16(wrongIDResp[0:2], upstreamID^0xffff)
	if res := h.onUDPResponse(wrongIDResp, upstream1, act.conn); res.kind != actionDrop {
		t.Errorf("wrong ID response kind = %v, want actionDrop", res.kind)
	}

	// 4. Response with mismatched QNAME is dropped.
	wrongQNameResp := buildTestMessage(t, dnsmessage.Header{
		ID:       upstreamID,
		Response: true,
	}, []dnsmessage.Question{{
		Name:  dnsmessage.MustNewName("other.com."),
		Type:  dnsmessage.TypeA,
		Class: dnsmessage.ClassINET,
	}})
	if res := h.onUDPResponse(wrongQNameResp, upstream1, act.conn); res.kind != actionDrop {
		t.Errorf("wrong QNAME response kind = %v, want actionDrop", res.kind)
	}

	// 5. Response with mismatched QTYPE is dropped.
	wrongQTypeResp := buildTestMessage(t, dnsmessage.Header{
		ID:       upstreamID,
		Response: true,
	}, []dnsmessage.Question{{
		Name:  dnsmessage.MustNewName("example.com."),
		Type:  dnsmessage.TypeAAAA,
		Class: dnsmessage.ClassINET,
	}})
	if res := h.onUDPResponse(wrongQTypeResp, upstream1, act.conn); res.kind != actionDrop {
		t.Errorf("wrong QTYPE response kind = %v, want actionDrop", res.kind)
	}

	// 6. SERVFAIL from upstream1 triggers ActionFailover to upstream2.
	servFailResp := dnsAnswer(rewritten, byte(dnsmessage.RCodeServerFailure))
	failoverAct := h.onUDPResponse(servFailResp, upstream1, act.conn)
	if failoverAct.kind != actionFailover {
		t.Fatalf("SERVFAIL on first upstream kind = %v, want actionFailover", failoverAct.kind)
	}
	if failoverAct.upstreamIdx != 1 {
		t.Errorf("failover upstreamIdx = %d, want 1", failoverAct.upstreamIdx)
	}
	if got := lim.inFlight.occupied(); got != 1 {
		t.Errorf("inFlight slots during failover = %d, want 1", got)
	}

	// 7. Valid response from upstream2 (with different QNAME casing) delivers and restores clientRequestID.
	lowerResp := buildTestMessage(t, dnsmessage.Header{
		ID:       upstreamID,
		Response: true,
		RCode:    dnsmessage.RCodeSuccess,
	}, []dnsmessage.Question{{
		Name:  dnsmessage.MustNewName("example.com."),
		Type:  dnsmessage.TypeA,
		Class: dnsmessage.ClassINET,
	}})
	deliverAct := h.onUDPResponse(lowerResp, upstream2, act.conn)
	if deliverAct.kind != actionDeliver {
		t.Fatalf("valid response on second upstream kind = %v, want actionDeliver", deliverAct.kind)
	}
	if gotID := binary.BigEndian.Uint16(deliverAct.payload[0:2]); gotID != 0xbeef {
		t.Errorf("delivered ID = %#x, want 0xbeef", gotID)
	}
	if deliverAct.clientAddr != clientAddr {
		t.Errorf("delivered clientAddr = %v, want %v", deliverAct.clientAddr, clientAddr)
	}
	if got := lim.inFlight.occupied(); got != 0 {
		t.Errorf("inFlight slots after delivery = %d, want 0", got)
	}
}

func TestDNSHandlerTCPForwardAndResponseValidation(t *testing.T) {
	lim := newLimiter()
	pending := newPendingRequests(lim, newFakeUDPConnPool())
	h := newDNSHandler(pending, lim, nil, nil, nil, nil)

	query := dnsQuery(0xbeef)
	act := h.onTCPRequest(bytes.Clone(query))
	if act.kind != actionForward {
		t.Fatalf("onTCPRequest kind = %v, want actionForward", act.kind)
	}
	// TCP does not rewrite the transaction ID or record into pendingRequests.
	if !bytes.Equal(act.payload, query) {
		t.Errorf("onTCPRequest modified query payload")
	}
	if len(pending.entries) != 0 || lim.inFlight.occupied() != 0 {
		t.Errorf("onTCPRequest touched pendingRequests (%d entries) or inFlight (%d slots)", len(pending.entries), lim.inFlight.occupied())
	}

	// Invalid responses are dropped.
	if res := h.onTCPResponse([]byte{1, 2, 3}); res.kind != actionDrop {
		t.Errorf("short TCP response kind = %v, want actionDrop", res.kind)
	}
	if res := h.onTCPResponse(query); res.kind != actionDrop {
		t.Errorf("QR=0 TCP response kind = %v, want actionDrop", res.kind)
	}

	// Valid response is delivered unmodified.
	resp := dnsAnswer(query, 0)
	deliverAct := h.onTCPResponse(resp)
	if deliverAct.kind != actionDeliver {
		t.Fatalf("valid TCP response kind = %v, want actionDeliver", deliverAct.kind)
	}
	if !bytes.Equal(deliverAct.payload, resp) {
		t.Errorf("delivered TCP response differs from input")
	}
}

func TestDNSHandlerForwardSanitizesAndPreservesEDNS0(t *testing.T) {
	lim := newLimiter()
	pending := newPendingRequests(lim, newFakeUDPConnPool())
	h := newDNSHandler(pending, lim, nil, nil, nil, nil)

	upstream1 := &net.UDPAddr{IP: net.ParseIP("10.96.0.10"), Port: 53}
	upstream2 := &net.UDPAddr{IP: net.ParseIP("10.96.0.11"), Port: 53}
	clientAddr := &net.UDPAddr{IP: net.ParseIP("169.254.0.2"), Port: 54321}

	var optHdr dnsmessage.ResourceHeader
	if err := optHdr.SetEDNS0(1232, dnsmessage.RCodeSuccess, true); err != nil {
		t.Fatal(err)
	}
	wantCookie := []byte{1, 2, 3, 4, 5, 6, 7, 8}
	wantQ := dnsmessage.Question{
		Name:  dnsmessage.MustNewName("ExAmPlE.CoM."),
		Type:  dnsmessage.TypeA,
		Class: dnsmessage.ClassINET,
	}

	buildEDNS0Query := func(t *testing.T, hdr dnsmessage.Header) []byte {
		t.Helper()
		b := dnsmessage.NewBuilder(nil, hdr)
		if err := b.StartQuestions(); err != nil {
			t.Fatal(err)
		}
		if err := b.Question(wantQ); err != nil {
			t.Fatal(err)
		}
		if err := b.StartAdditionals(); err != nil {
			t.Fatal(err)
		}
		if err := b.OPTResource(optHdr, dnsmessage.OPTResource{
			Options: []dnsmessage.Option{{Code: 10, Data: wantCookie}},
		}); err != nil {
			t.Fatal(err)
		}
		raw, err := b.Finish()
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}

	checkPacket := func(t *testing.T, pkt []byte, wantID uint16) {
		t.Helper()
		got, err := protocol.ParseQuery(pkt)
		if err != nil {
			t.Fatalf("forwarded packet failed ParseQuery: %v", err)
		}
		if got.Question() != wantQ {
			t.Errorf("question = %+v, want %+v", got.Question(), wantQ)
		}
		if pkt[2]&^0x01 != 0 || pkt[3]&^0x30 != 0 {
			t.Errorf("forwarded header bytes 2..3 = %02x %02x, want clean query flags", pkt[2], pkt[3])
		}

		var p dnsmessage.Parser
		hdr, err := p.Start(pkt)
		if err != nil {
			t.Fatalf("p.Start() error = %v", err)
		}
		wantHdr := dnsmessage.Header{
			ID:               wantID,
			RecursionDesired: true,
			AuthenticData:    true,
			CheckingDisabled: true,
		}
		if hdr != wantHdr {
			t.Errorf("header = %+v, want %+v", hdr, wantHdr)
		}
		if err := p.SkipAllQuestions(); err != nil {
			t.Fatalf("SkipAllQuestions() error = %v", err)
		}
		if err := p.SkipAllAnswers(); err != nil {
			t.Fatalf("SkipAllAnswers() error = %v", err)
		}
		if err := p.SkipAllAuthorities(); err != nil {
			t.Fatalf("SkipAllAuthorities() error = %v", err)
		}
		gotOptHdr, err := p.AdditionalHeader()
		if err != nil {
			t.Fatalf("AdditionalHeader() error = %v", err)
		}
		if gotOptHdr.Class != 1232 || !gotOptHdr.DNSSECAllowed() {
			t.Errorf("OPT class=%d DO=%v, want 1232 true", gotOptHdr.Class, gotOptHdr.DNSSECAllowed())
		}
		gotOptBody, err := p.OPTResource()
		if err != nil {
			t.Fatalf("OPTResource() error = %v", err)
		}
		if len(gotOptBody.Options) != 1 || gotOptBody.Options[0].Code != 10 || !bytes.Equal(gotOptBody.Options[0].Data, wantCookie) {
			t.Errorf("OPT options = %+v, want cookie %x", gotOptBody.Options, wantCookie)
		}
	}

	t.Run("well-formed query forwards without copying", func(t *testing.T) {
		origRaw := buildEDNS0Query(t, dnsmessage.Header{
			ID:               0x4242,
			RecursionDesired: true,
			AuthenticData:    true,
			CheckingDisabled: true,
		})

		udpRaw := bytes.Clone(origRaw)
		udpAct := h.onUDPRequest(udpRaw, clientAddr, []string{upstream1.String(), upstream2.String()})
		if udpAct.kind != actionForward {
			t.Fatalf("onUDPRequest kind = %v, want actionForward", udpAct.kind)
		}
		if &udpAct.payload[0] != &udpRaw[0] {
			t.Error("onUDPRequest copied an already well-formed query")
		}
		checkPacket(t, udpAct.payload, udpAct.upstreamID)

		failoverAct := h.onUDPResponse(dnsAnswer(udpAct.payload, byte(dnsmessage.RCodeServerFailure)), upstream1, udpAct.conn)
		if failoverAct.kind != actionFailover {
			t.Fatalf("SERVFAIL failover kind = %v, want actionFailover", failoverAct.kind)
		}
		checkPacket(t, failoverAct.payload, udpAct.upstreamID)
		pending.clearAll()

		tcpRaw := bytes.Clone(origRaw)
		tcpAct := h.onTCPRequest(tcpRaw)
		if tcpAct.kind != actionForward {
			t.Fatalf("onTCPRequest kind = %v, want actionForward", tcpAct.kind)
		}
		if &tcpAct.payload[0] != &tcpRaw[0] {
			t.Error("onTCPRequest copied an already well-formed query")
		}
		checkPacket(t, tcpAct.payload, 0x4242)
	})

	t.Run("non-query header flags are cleared on a copy", func(t *testing.T) {
		origRaw := buildEDNS0Query(t, dnsmessage.Header{
			ID:               0x4242,
			Authoritative:    true,
			Truncated:        true,
			RecursionDesired: true,
			AuthenticData:    true,
			CheckingDisabled: true,
		})
		origRaw[3] |= 0x40 // reserved Z bit

		udpRaw := bytes.Clone(origRaw)
		udpAct := h.onUDPRequest(udpRaw, clientAddr, []string{upstream1.String(), upstream2.String()})
		if udpAct.kind != actionForward {
			t.Fatalf("onUDPRequest kind = %v, want actionForward", udpAct.kind)
		}
		if &udpAct.payload[0] == &udpRaw[0] {
			t.Error("onUDPRequest reused caller slice when clearing header flags")
		}
		if !bytes.Equal(udpRaw, origRaw) {
			t.Error("onUDPRequest mutated caller input slice when clearing header flags")
		}
		checkPacket(t, udpAct.payload, udpAct.upstreamID)

		// Failover on SERVFAIL must reuse the sanitized EDNS0 query.
		failoverAct := h.onUDPResponse(dnsAnswer(udpAct.payload, byte(dnsmessage.RCodeServerFailure)), upstream1, udpAct.conn)
		if failoverAct.kind != actionFailover {
			t.Fatalf("SERVFAIL failover kind = %v, want actionFailover", failoverAct.kind)
		}
		checkPacket(t, failoverAct.payload, udpAct.upstreamID)
		pending.clearAll()

		tcpRaw := bytes.Clone(origRaw)
		tcpAct := h.onTCPRequest(tcpRaw)
		if tcpAct.kind != actionForward {
			t.Fatalf("onTCPRequest kind = %v, want actionForward", tcpAct.kind)
		}
		if &tcpAct.payload[0] == &tcpRaw[0] {
			t.Error("onTCPRequest reused caller slice when clearing header flags")
		}
		if !bytes.Equal(tcpRaw, origRaw) {
			t.Error("onTCPRequest mutated caller input slice when clearing header flags")
		}
		checkPacket(t, tcpAct.payload, 0x4242)
	})
}
