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
	"context"
	"encoding/binary"
	"errors"
	"log/slog"
	"net"
	"net/netip"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/net/dns/dnsmessage"

	"go.ate.dev/substrate/internal/atunnel/dns/protocol"
	"go.ate.dev/substrate/internal/atunnel/fakeip"
	"go.ate.dev/substrate/internal/proto/ateletpb"
)

// exchangerFunc is the egress PEP, as the relay sees it.
type exchangerFunc func(ctx context.Context, query []byte) ([]byte, error)

func (f exchangerFunc) ExchangeDNS(ctx context.Context, query []byte) (protocol.DoHAnswer, error) {
	msg, err := f(ctx, query)
	return protocol.DoHAnswer{Message: msg}, err
}

// serveDoHLoopback runs the relay on loopback sockets with the egress PEP
// enforcing the policy, and stops it on cleanup.
func serveDoHLoopback(t *testing.T, exchanger Exchanger) (srv *Server, udpAddr, tcpAddr net.Addr) {
	t.Helper()
	return serveDoHLoopbackWithPolicy(t, exchanger, nil, true, nil)
}

// serveDoHLoopbackWithPolicy runs the relay on loopback sockets, answering
// through exchanger. The relay has an upstream resolver that fails the test
// if it is ever asked: with an exchanger nothing may reach it.
func serveDoHLoopbackWithPolicy(t *testing.T, exchanger Exchanger, policy PolicySource, policyInPEP bool, fakeIPs *fakeip.Map) (srv *Server, udpAddr, tcpAddr net.Addr) {
	t.Helper()
	return serveDoHLoopbackWithMetrics(t, exchanger, policy, policyInPEP, fakeIPs, nil)
}

// serveDoHLoopbackWithMetrics is serveDoHLoopbackWithPolicy with the relay
// reporting on m.
func serveDoHLoopbackWithMetrics(t *testing.T, exchanger Exchanger, policy PolicySource, policyInPEP bool, fakeIPs *fakeip.Map, m *metrics) (srv *Server, udpAddr, tcpAddr net.Addr) {
	t.Helper()
	upstream := newFakeResolver(t, func([]byte) []byte {
		t.Error("the relay asked an upstream resolver; with an exchanger every query goes to the PEP")
		return nil
	})
	relay, err := NewRelayForUpstreams([]string{upstream})
	if err != nil {
		t.Fatal(err)
	}
	relay.metrics = m
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		pc.Close()
		t.Fatal(err)
	}
	srv, err = relay.serveDoHOn(context.Background(), &netConn{udp: pc, tcpListener: lis}, exchanger, policy, policyInPEP, fakeIPs)
	if err != nil {
		pc.Close()
		lis.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srv.Stop(context.Background()) })
	return srv, pc.LocalAddr(), lis.Addr()
}

func dialDoHRelayUDP(t *testing.T, exchanger Exchanger) net.Conn {
	t.Helper()
	_, udpAddr, _ := serveDoHLoopback(t, exchanger)
	conn, err := net.Dial("udp", udpAddr.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return conn
}

func dialDoHRelayTCP(t *testing.T, exchanger Exchanger) net.Conn {
	t.Helper()
	_, _, tcpAddr := serveDoHLoopback(t, exchanger)
	conn, err := net.Dial("tcp", tcpAddr.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	return conn
}

// queryFor builds a query for name with the given ID and type, with an EDNS
// OPT record advertising udpSize when it is not 0.
func queryFor(t *testing.T, id uint16, name string, qtype dnsmessage.Type, udpSize uint16) []byte {
	t.Helper()
	b := dnsmessage.NewBuilder(nil, dnsmessage.Header{ID: id, RecursionDesired: true})
	b.EnableCompression()
	if err := b.StartQuestions(); err != nil {
		t.Fatal(err)
	}
	if err := b.Question(dnsmessage.Question{Name: dnsmessage.MustNewName(name), Type: qtype, Class: dnsmessage.ClassINET}); err != nil {
		t.Fatal(err)
	}
	if udpSize != 0 {
		if err := b.StartAdditionals(); err != nil {
			t.Fatal(err)
		}
		var rh dnsmessage.ResourceHeader
		if err := rh.SetEDNS0(int(udpSize), dnsmessage.RCodeSuccess, false); err != nil {
			t.Fatal(err)
		}
		if err := b.OPTResource(rh, dnsmessage.OPTResource{}); err != nil {
			t.Fatal(err)
		}
	}
	msg, err := b.Finish()
	if err != nil {
		t.Fatal(err)
	}
	return msg
}

// answerWithTXT answers query with rcode NOERROR and one TXT record of about
// size bytes, so tests can make answers of a chosen length.
func answerWithTXT(t *testing.T, query []byte, size int) []byte {
	t.Helper()
	var p dnsmessage.Parser
	hdr, err := p.Start(query)
	if err != nil {
		t.Fatal(err)
	}
	q, err := p.Question()
	if err != nil {
		t.Fatal(err)
	}
	hdr.Response = true
	hdr.RecursionAvailable = true
	b := dnsmessage.NewBuilder(nil, hdr)
	b.EnableCompression()
	if err := b.StartQuestions(); err != nil {
		t.Fatal(err)
	}
	if err := b.Question(q); err != nil {
		t.Fatal(err)
	}
	if err := b.StartAnswers(); err != nil {
		t.Fatal(err)
	}
	var txt []string
	for ; size > 0; size -= 200 {
		txt = append(txt, string(bytes.Repeat([]byte("x"), min(size, 200))))
	}
	if err := b.TXTResource(dnsmessage.ResourceHeader{Name: q.Name, Class: dnsmessage.ClassINET, TTL: 60}, dnsmessage.TXTResource{TXT: txt}); err != nil {
		t.Fatal(err)
	}
	msg, err := b.Finish()
	if err != nil {
		t.Fatal(err)
	}
	return msg
}

func rcodeOf(msg []byte) dnsmessage.RCode { return dnsmessage.RCode(msg[3] & 0x0f) }

func idOf(msg []byte) uint16 { return binary.BigEndian.Uint16(msg[0:2]) }

func readFrameWithin(t *testing.T, conn net.Conn) []byte {
	t.Helper()
	msg, err := protocol.ReadTCPFrame(conn)
	if err != nil {
		t.Fatalf("reading the relay's TCP answer: %v", err)
	}
	return msg
}

// The relay is a translator: the query reaches the PEP as the actor wrote it
// except for the ID, and the PEP's answer reaches the actor unchanged except
// for the ID. That holds for whatever the PEP answers in DNS: a real answer,
// an NXDOMAIN for a blocked name, or an error code.
func TestDoHRelayPassesThePEPAnswerThrough(t *testing.T) {
	for _, tc := range []struct {
		name  string
		rcode byte
	}{
		{name: "answer", rcode: byte(dnsmessage.RCodeSuccess)},
		{name: "blocked by policy", rcode: byte(dnsmessage.RCodeNameError)},
		{name: "resolution failed", rcode: byte(dnsmessage.RCodeServerFailure)},
		{name: "refused", rcode: byte(dnsmessage.RCodeRefused)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var sent atomic.Pointer[[]byte]
			conn := dialDoHRelayUDP(t, exchangerFunc(func(_ context.Context, query []byte) ([]byte, error) {
				sent.Store(&query)
				return append(dnsAnswer(query, tc.rcode), "extra records"...), nil
			}))

			query := dnsQuery(0xbeef)
			if _, err := conn.Write(query); err != nil {
				t.Fatal(err)
			}
			got := readWithin(t, conn)

			wantSent := bytes.Clone(query)
			protocol.SetTxnID(wantSent, 0)
			if q := sent.Load(); q == nil || !bytes.Equal(*q, wantSent) {
				t.Errorf("the PEP was sent %x, want the query with ID 0: %x", q, wantSent)
			}
			want := append(dnsAnswer(query, tc.rcode), "extra records"...)
			if !bytes.Equal(got, want) {
				t.Errorf("the actor got %x, want the PEP's answer with its own ID: %x", got, want)
			}
		})
	}
}

// When the relay enforces the policy, it answers NXDOMAIN for a name the
// policy does not allow without asking the PEP, over UDP and TCP, and sends
// the PEP only the allowed names. Without a policy it refuses every name.
func TestDoHRelayEnforcesPolicyBeforeThePEP(t *testing.T) {
	allowOne := staticPolicy{policy: &ateletpb.EgressPolicy{Rules: []*ateletpb.EgressRule{{
		Http: &ateletpb.EgressDestinations{Hostnames: []string{"allowed.example"}},
	}}}}
	for _, tc := range []struct {
		name        string
		policy      PolicySource
		wantAllowed dnsmessage.RCode
	}{
		{"policy allows one name", allowOne, dnsmessage.RCodeSuccess},
		{"no policy source", nil, dnsmessage.RCodeNameError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var mu sync.Mutex
			var asked []string
			exchanger := exchangerFunc(func(_ context.Context, query []byte) ([]byte, error) {
				var p dnsmessage.Parser
				if _, err := p.Start(query); err == nil {
					if q, err := p.Question(); err == nil {
						mu.Lock()
						asked = append(asked, q.Name.String())
						mu.Unlock()
					}
				}
				return dnsAnswer(query, 0), nil
			})
			_, udpAddr, tcpAddr := serveDoHLoopbackWithPolicy(t, exchanger, tc.policy, false, nil)
			udp, err := net.Dial("udp", udpAddr.String())
			if err != nil {
				t.Fatal(err)
			}
			defer udp.Close()
			tcp, err := net.Dial("tcp", tcpAddr.String())
			if err != nil {
				t.Fatal(err)
			}
			defer tcp.Close()
			if err := tcp.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
				t.Fatal(err)
			}

			for name, want := range map[string]dnsmessage.RCode{
				"allowed.example.": tc.wantAllowed,
				"blocked.example.": dnsmessage.RCodeNameError,
			} {
				query := queryFor(t, 7, name, dnsmessage.TypeA, 0)
				if _, err := udp.Write(query); err != nil {
					t.Fatal(err)
				}
				if got := rcodeOf(readWithin(t, udp)); got != want {
					t.Errorf("UDP %s: rcode = %v, want %v", name, got, want)
				}
				if err := protocol.WriteTCPFrame(tcp, query); err != nil {
					t.Fatal(err)
				}
				if got := rcodeOf(readFrameWithin(t, tcp)); got != want {
					t.Errorf("TCP %s: rcode = %v, want %v", name, got, want)
				}
			}

			mu.Lock()
			defer mu.Unlock()
			for _, name := range asked {
				if name != "allowed.example." {
					t.Errorf("the PEP was asked for %s, which the relay must refuse itself", name)
				}
			}
			wantAsked := 0
			if tc.wantAllowed == dnsmessage.RCodeSuccess {
				wantAsked = 2
			}
			if len(asked) != wantAsked {
				t.Errorf("the PEP was asked %d times, want %d", len(asked), wantAsked)
			}
		})
	}
}

// correlatingPEP answers every query with rcode and, on NOERROR, the records
// of answers. It sets the correlate header when correlate is set.
type correlatingPEP struct {
	t         *testing.T
	rcode     dnsmessage.RCode
	answers   func(name string) []dnsmessage.Resource
	correlate bool
}

func (pep correlatingPEP) ExchangeDNS(_ context.Context, query []byte) (protocol.DoHAnswer, error) {
	var p dnsmessage.Parser
	hdr, err := p.Start(query)
	if err != nil {
		return protocol.DoHAnswer{}, err
	}
	q, err := p.Question()
	if err != nil {
		return protocol.DoHAnswer{}, err
	}
	hdr.RCode = pep.rcode
	var answers []dnsmessage.Resource
	if pep.rcode == dnsmessage.RCodeSuccess {
		answers = pep.answers(q.Name.String())
	}
	return protocol.DoHAnswer{Message: upstreamResponse(pep.t, hdr, q, answers...), Correlate: pep.correlate}, nil
}

// An A or AAAA answer from the PEP for a name matched by a tcp rule gets a
// fake address, as an upstream resolver's answer does, over UDP and TCP. The
// relay's policy says which names those are, or the PEP's answer when the PEP
// enforces the policy.
func TestDoHRelayGivesFakeAddresses(t *testing.T) {
	policy := staticPolicy{policy: &ateletpb.EgressPolicy{Rules: []*ateletpb.EgressRule{
		{Tcp: &ateletpb.EgressDestinations{Hostnames: []string{"db.example"}}},
		{Https: &ateletpb.EgressDestinations{Hostnames: []string{"api.example"}}},
	}}}
	real := func(name string) []dnsmessage.Resource {
		return []dnsmessage.Resource{aRecord(name, realAddress)}
	}
	real6 := func(name string) []dnsmessage.Resource {
		return []dnsmessage.Resource{aaaaRecord(name, realAddress6)}
	}
	loopback := func(name string) []dnsmessage.Resource {
		return []dnsmessage.Resource{aRecord(name, [4]byte{127, 0, 0, 1})}
	}
	for _, tc := range []struct {
		name        string
		policyInPEP bool
		noFakeIPs   bool
		pep         correlatingPEP
		query       string
		qtype       dnsmessage.Type
		wantRCode   dnsmessage.RCode
		wantReal    netip.Addr
	}{
		{name: "relay policy, tcp name", pep: correlatingPEP{answers: real}, query: "db.example."},
		{name: "relay policy, tcp name, AAAA", pep: correlatingPEP{answers: real6}, query: "db.example.", qtype: dnsmessage.TypeAAAA},
		{name: "relay policy, https name", pep: correlatingPEP{answers: real}, query: "api.example.", wantReal: netip.AddrFrom4(realAddress)},
		{name: "relay policy ignores the PEP header", pep: correlatingPEP{answers: real, correlate: true}, query: "api.example.", wantReal: netip.AddrFrom4(realAddress)},
		{name: "relay policy, name does not exist", pep: correlatingPEP{rcode: dnsmessage.RCodeNameError}, query: "db.example.", wantRCode: dnsmessage.RCodeNameError},
		{name: "relay policy, loopback answer", pep: correlatingPEP{answers: loopback}, query: "db.example.", wantReal: netip.AddrFrom4([4]byte{127, 0, 0, 1})},
		{name: "relay policy, no fake addresses", noFakeIPs: true, pep: correlatingPEP{answers: real}, query: "db.example.", wantReal: netip.AddrFrom4(realAddress)},
		{name: "PEP policy, header set", policyInPEP: true, pep: correlatingPEP{answers: real, correlate: true}, query: "db.example."},
		{name: "PEP policy, header not set", policyInPEP: true, pep: correlatingPEP{answers: real}, query: "db.example.", wantReal: netip.AddrFrom4(realAddress)},
		{name: "PEP policy, no fake addresses", policyInPEP: true, noFakeIPs: true, pep: correlatingPEP{answers: real, correlate: true}, query: "db.example.", wantReal: netip.AddrFrom4(realAddress)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.pep.t = t
			if tc.qtype == 0 {
				tc.qtype = dnsmessage.TypeA
			}
			var fakeIPs *fakeip.Map
			if !tc.noFakeIPs {
				fakeIPs = fakeip.New(slog.Default())
			}
			_, udpAddr, tcpAddr := serveDoHLoopbackWithPolicy(t, tc.pep, policy, tc.policyInPEP, fakeIPs)
			udp, err := net.Dial("udp", udpAddr.String())
			if err != nil {
				t.Fatal(err)
			}
			defer udp.Close()
			tcp, err := net.Dial("tcp", tcpAddr.String())
			if err != nil {
				t.Fatal(err)
			}
			defer tcp.Close()
			if err := tcp.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
				t.Fatal(err)
			}

			query := queryFor(t, 7, tc.query, tc.qtype, 0)
			if _, err := udp.Write(query); err != nil {
				t.Fatal(err)
			}
			if err := protocol.WriteTCPFrame(tcp, query); err != nil {
				t.Fatal(err)
			}
			for transport, answer := range map[string][]byte{"UDP": readWithin(t, udp), "TCP": readFrameWithin(t, tcp)} {
				if got := rcodeOf(answer); got != tc.wantRCode {
					t.Fatalf("%s: rcode = %v, want %v", transport, got, tc.wantRCode)
				}
				if tc.wantRCode != dnsmessage.RCodeSuccess {
					continue
				}
				addr := singleAddress(t, answer, 7, tc.qtype)
				if tc.wantReal.IsValid() {
					if addr != tc.wantReal {
						t.Errorf("%s: answer address = %v, want the PEP's %v", transport, addr, tc.wantReal)
					}
					continue
				}
				if name, ok := fakeIPs.Name(addr); !ok || name != "db.example" {
					t.Errorf("%s: answer address %v maps to %q, %v; want the fake address of db.example", transport, addr, name, ok)
				}
			}
		})
	}
}

// A relay that leaves the policy to the PEP counts no policy decisions, and
// still counts the fake addresses it gives.
func TestDoHRelayWithPolicyInPEPCountsLookupsOnly(t *testing.T) {
	m, reader := lookupMetrics(t)
	pep := correlatingPEP{t: t, correlate: true, answers: func(name string) []dnsmessage.Resource {
		return []dnsmessage.Resource{aRecord(name, realAddress)}
	}}
	_, udpAddr, _ := serveDoHLoopbackWithMetrics(t, pep, nil, true, fakeip.New(slog.Default()), m)
	udp, err := net.Dial("udp", udpAddr.String())
	if err != nil {
		t.Fatal(err)
	}
	defer udp.Close()
	if _, err := udp.Write(queryFor(t, 7, "db.example.", dnsmessage.TypeA, 0)); err != nil {
		t.Fatal(err)
	}
	if got := rcodeOf(readWithin(t, udp)); got != dnsmessage.RCodeSuccess {
		t.Fatalf("rcode = %v, want NOERROR", got)
	}
	checkLookups(t, reader, map[string]int64{"ipv4/allocated": 1})
	if got := collectQueries(t, reader); len(got) != 0 {
		t.Errorf("ate.dns.queries = %v, want nothing counted", got)
	}
}

// The relay applies no policy of its own when the PEP enforces it: a name is
// refused only if the PEP refuses it.
func TestDoHRelayAppliesNoPolicy(t *testing.T) {
	var asked atomic.Int32
	conn := dialDoHRelayUDP(t, exchangerFunc(func(_ context.Context, query []byte) ([]byte, error) {
		asked.Add(1)
		return dnsAnswer(query, 0), nil
	}))
	// _sip._tcp is not a hostname, and the policy-enforcing relay denies it
	// under any policy.
	for _, name := range []string{"anything.example.", "_sip._tcp.example.com."} {
		if _, err := conn.Write(queryFor(t, 1, name, dnsmessage.TypeSRV, 0)); err != nil {
			t.Fatal(err)
		}
		if got := rcodeOf(readWithin(t, conn)); got != dnsmessage.RCodeSuccess {
			t.Errorf("%s: rcode = %v, want the PEP's NOERROR", name, got)
		}
	}
	if got := asked.Load(); got != 2 {
		t.Errorf("the PEP was asked %d times, want 2", got)
	}
}

// Anything that is not a valid answer to the question, an error from the PEP
// included, reaches the actor as SERVFAIL: something went wrong and a retry
// may help. The actor never sees the PEP's bytes in that case.
func TestDoHRelayAnswersServerFailureWithoutAUsableAnswer(t *testing.T) {
	otherQuestion := func(query []byte) []byte {
		answer := dnsAnswer(query, 0)
		answer[13] ^= 0x01 // another name of the same length
		return answer
	}
	for _, tc := range []struct {
		name     string
		exchange func(query []byte) ([]byte, error)
	}{
		{name: "HTTP failure", exchange: func([]byte) ([]byte, error) { return nil, errors.New("gateway answered 503") }},
		{name: "empty body", exchange: func([]byte) ([]byte, error) { return nil, nil }},
		{name: "not DNS", exchange: func([]byte) ([]byte, error) { return []byte("<html>"), nil }},
		{name: "a query, not a response", exchange: func(q []byte) ([]byte, error) { return q, nil }},
		{name: "another question", exchange: func(q []byte) ([]byte, error) { return otherQuestion(q), nil }},
		{name: "another type", exchange: func(q []byte) ([]byte, error) {
			a := dnsAnswer(q, 0)
			a[len(a)-3] = 28
			return a, nil
		}},
		{name: "another ID", exchange: func(q []byte) ([]byte, error) {
			a := dnsAnswer(q, 0)
			protocol.SetTxnID(a, 7)
			return a, nil
		}},
		{name: "truncated question", exchange: func(q []byte) ([]byte, error) { return dnsAnswer(q, 0)[:20], nil }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn := dialDoHRelayUDP(t, exchangerFunc(func(_ context.Context, query []byte) ([]byte, error) {
				return tc.exchange(query)
			}))
			query := dnsQuery(0x1234)
			if _, err := conn.Write(query); err != nil {
				t.Fatal(err)
			}
			got := readWithin(t, conn)
			if want := dnsAnswer(query, byte(dnsmessage.RCodeServerFailure)); !bytes.Equal(got[:2], want[:2]) || rcodeOf(got) != dnsmessage.RCodeServerFailure || !bytes.Equal(got[12:], want[12:]) {
				t.Errorf("the actor got %x, want SERVFAIL for its question: %x", got, want)
			}
		})
	}
}

// The PEP has the exchange timeout to answer; after it the actor gets
// SERVFAIL, not silence.
func TestDoHRelayAnswersServerFailureWhenThePEPIsSilent(t *testing.T) {
	lim := newLimiter()
	h := newDoHHandler(nil, nil, lim, exchangerFunc(func(ctx context.Context, _ []byte) ([]byte, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}), newDNSHandler(nil, lim, nil, nil, nil, nil), true)
	h.exchangeTimeout = 20 * time.Millisecond
	query := dnsQuery(9)
	hdr, question, act := h.dns.onRequestCommon(query)
	if act.kind != actionForward {
		t.Fatalf("onRequestCommon() = %v, want forward", act.kind)
	}
	started := time.Now()
	got := h.exchange(context.Background(), query, query, hdr, question)
	if rcodeOf(got) != dnsmessage.RCodeServerFailure || idOf(got) != 9 {
		t.Errorf("exchange() = %x, want SERVFAIL with ID 9", got)
	}
	if elapsed := time.Since(started); elapsed > 2*time.Second {
		t.Errorf("exchange() took %v, want about the 20ms exchange timeout", elapsed)
	}
	if dnsExchangeTimeout != 5*time.Second {
		t.Errorf("dnsExchangeTimeout = %v; the contract gives the PEP 5 seconds", dnsExchangeTimeout)
	}
}

// Queries the relay can refuse on form alone never reach the PEP, as in the
// policy-enforcing mode.
func TestDoHRelayAnswersMalformedQueriesItself(t *testing.T) {
	var asked atomic.Int32
	conn := dialDoHRelayUDP(t, exchangerFunc(func(_ context.Context, query []byte) ([]byte, error) {
		asked.Add(1)
		return dnsAnswer(query, 0), nil
	}))

	twoQuestions := dnsQuery(1)
	twoQuestions[5] = 2
	notQuery := dnsQuery(2)
	notQuery[2] |= 0x28 // opcode UPDATE
	for _, tc := range []struct {
		name  string
		query []byte
		want  dnsmessage.RCode
	}{
		{name: "two questions", query: twoQuestions, want: dnsmessage.RCodeFormatError},
		{name: "not a QUERY", query: notQuery, want: dnsmessage.RCodeNotImplemented},
		{name: "zone transfer", query: queryFor(t, 3, "example.com.", dnsmessage.TypeAXFR, 0), want: dnsmessage.RCodeNotImplemented},
	} {
		if _, err := conn.Write(tc.query); err != nil {
			t.Fatal(err)
		}
		if got := rcodeOf(readWithin(t, conn)); got != tc.want {
			t.Errorf("%s: rcode = %v, want %v", tc.name, got, tc.want)
		}
	}
	if got := asked.Load(); got != 0 {
		t.Errorf("the PEP was asked %d times, want 0", got)
	}
}

// DoH has no size limit below 64 KiB, UDP does. An answer the actor cannot
// take over UDP is cut to its question with TC set, so the actor asks again
// over TCP, where it gets the whole answer.
func TestDoHRelayTruncatesAnswersThatDoNotFitUDP(t *testing.T) {
	exchanger := exchangerFunc(func(_ context.Context, query []byte) ([]byte, error) {
		return answerWithTXT(t, query, 1500), nil
	})
	_, udpAddr, tcpAddr := serveDoHLoopback(t, exchanger)
	udp, err := net.Dial("udp", udpAddr.String())
	if err != nil {
		t.Fatal(err)
	}
	defer udp.Close()

	for _, tc := range []struct {
		name          string
		udpSize       uint16
		wantTruncated bool
	}{
		{name: "no EDNS: 512 bytes", udpSize: 0, wantTruncated: true},
		{name: "EDNS 1232", udpSize: 1232, wantTruncated: true},
		{name: "EDNS below the minimum is 512", udpSize: 100, wantTruncated: true},
		{name: "EDNS 4096", udpSize: 4096, wantTruncated: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			query := queryFor(t, 0x4242, "big.example.com.", dnsmessage.TypeTXT, tc.udpSize)
			if _, err := udp.Write(query); err != nil {
				t.Fatal(err)
			}
			got := readWithin(t, udp)
			var p dnsmessage.Parser
			hdr, err := p.Start(got)
			if err != nil {
				t.Fatalf("parsing the answer: %v", err)
			}
			if hdr.ID != 0x4242 || !hdr.Response || hdr.RCode != dnsmessage.RCodeSuccess {
				t.Errorf("header = %+v, want a NOERROR response with the actor's ID", hdr)
			}
			if hdr.Truncated != tc.wantTruncated {
				t.Errorf("TC = %v, want %v (answer is %d bytes)", hdr.Truncated, tc.wantTruncated, len(got))
			}
			q, err := p.Question()
			if err != nil || q.Name.String() != "big.example.com." || q.Type != dnsmessage.TypeTXT {
				t.Errorf("question = %v (err %v), want the one asked", q, err)
			}
			if tc.wantTruncated && len(got) > 512 {
				t.Errorf("truncated answer is %d bytes, want it to fit any client", len(got))
			}
		})
	}

	tcp, err := net.Dial("tcp", tcpAddr.String())
	if err != nil {
		t.Fatal(err)
	}
	defer tcp.Close()
	_ = tcp.SetDeadline(time.Now().Add(5 * time.Second))
	if err := protocol.WriteTCPFrame(tcp, queryFor(t, 7, "big.example.com.", dnsmessage.TypeTXT, 0)); err != nil {
		t.Fatal(err)
	}
	got := readFrameWithin(t, tcp)
	if len(got) < 1500 || got[2]&0x02 != 0 {
		t.Errorf("over TCP the answer is %d bytes with TC=%v, want all of it", len(got), got[2]&0x02 != 0)
	}
}

// Over TCP, queries on one connection are sent to the PEP concurrently and
// answered as the PEP answers, each under its own ID.
func TestDoHRelayTCPAnswersOutOfOrder(t *testing.T) {
	releaseSlow := make(chan struct{})
	conn := dialDoHRelayTCP(t, exchangerFunc(func(ctx context.Context, query []byte) ([]byte, error) {
		// The query for a TXT record is held until the other is answered.
		if query[len(query)-3] == byte(dnsmessage.TypeTXT) {
			select {
			case <-releaseSlow:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		return dnsAnswer(query, 0), nil
	}))

	slow := queryFor(t, 1, "example.com.", dnsmessage.TypeTXT, 0)
	fast := queryFor(t, 2, "example.com.", dnsmessage.TypeA, 0)
	for _, q := range [][]byte{slow, fast} {
		if err := protocol.WriteTCPFrame(conn, q); err != nil {
			t.Fatal(err)
		}
	}
	if got := readFrameWithin(t, conn); !bytes.Equal(got, dnsAnswer(fast, 0)) {
		t.Fatalf("first answer = %x, want the fast query's", got)
	}
	close(releaseSlow)
	if got := readFrameWithin(t, conn); !bytes.Equal(got, dnsAnswer(slow, 0)) {
		t.Fatalf("second answer = %x, want the slow query's", got)
	}
}

// An actor has maxInFlight queries waiting for the PEP at most. Over UDP the
// rest are dropped, as in the policy-enforcing mode; over TCP, where a
// silent drop would leave the actor waiting, they get SERVFAIL.
func TestDoHRelayLimitsQueriesInFlight(t *testing.T) {
	release := make(chan struct{})
	var asked atomic.Int32
	exchanger := exchangerFunc(func(ctx context.Context, query []byte) ([]byte, error) {
		asked.Add(1)
		select {
		case <-release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		return dnsAnswer(query, 0), nil
	})
	srv, udpAddr, tcpAddr := serveDoHLoopback(t, exchanger)
	udp, err := net.Dial("udp", udpAddr.String())
	if err != nil {
		t.Fatal(err)
	}
	defer udp.Close()

	for i := range maxInFlight + 10 {
		if _, err := udp.Write(dnsQuery(uint16(i))); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, "the in-flight limit to be reached", func() bool {
		return asked.Load() == maxInFlight && srv.limiter.inFlight.occupied() == maxInFlight
	})

	tcp, err := net.Dial("tcp", tcpAddr.String())
	if err != nil {
		t.Fatal(err)
	}
	defer tcp.Close()
	_ = tcp.SetDeadline(time.Now().Add(5 * time.Second))
	if err := protocol.WriteTCPFrame(tcp, dnsQuery(0x7777)); err != nil {
		t.Fatal(err)
	}
	if got := readFrameWithin(t, tcp); rcodeOf(got) != dnsmessage.RCodeServerFailure || idOf(got) != 0x7777 {
		t.Errorf("TCP query over the limit got %x, want SERVFAIL", got)
	}

	close(release)
	answered := 0
	_ = udp.SetReadDeadline(time.Now().Add(5 * time.Second))
	buf := make([]byte, maxDatagramSize)
	for answered < maxInFlight {
		if _, err := udp.Read(buf); err != nil {
			t.Fatalf("after %d answers: %v", answered, err)
		}
		answered++
	}
	_ = udp.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
	if n, err := udp.Read(buf); err == nil {
		t.Errorf("got an answer (%x) to a query over the limit, want it dropped", buf[:n])
	}
	if got := asked.Load(); got != maxInFlight {
		t.Errorf("the PEP was asked %d times, want %d", got, maxInFlight)
	}
	waitFor(t, "the in-flight slots to be released", func() bool { return srv.limiter.inFlight.occupied() == 0 })
}

// Stopping the relay ends the queries waiting for the PEP and returns.
func TestDoHRelayStopCancelsQueriesInFlight(t *testing.T) {
	started := make(chan struct{}, 2)
	var canceled sync.WaitGroup
	canceled.Add(2)
	srv, udpAddr, tcpAddr := serveDoHLoopback(t, exchangerFunc(func(ctx context.Context, _ []byte) ([]byte, error) {
		started <- struct{}{}
		<-ctx.Done()
		canceled.Done()
		return nil, ctx.Err()
	}))
	udp, err := net.Dial("udp", udpAddr.String())
	if err != nil {
		t.Fatal(err)
	}
	defer udp.Close()
	if _, err := udp.Write(dnsQuery(1)); err != nil {
		t.Fatal(err)
	}
	tcp, err := net.Dial("tcp", tcpAddr.String())
	if err != nil {
		t.Fatal(err)
	}
	defer tcp.Close()
	if err := protocol.WriteTCPFrame(tcp, dnsQuery(2)); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		select {
		case <-started:
		case <-time.After(5 * time.Second):
			t.Fatal("the queries did not reach the PEP")
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Stop(ctx); err != nil {
		t.Fatalf("Stop() error = %v", err)
	}
	canceled.Wait()
}

func TestDoHRelayRefusesTCPConnectionsBeyondItsLimit(t *testing.T) {
	srv, _, tcpAddr := serveDoHLoopback(t, exchangerFunc(func(_ context.Context, query []byte) ([]byte, error) {
		return dnsAnswer(query, 0), nil
	}))
	var conns []net.Conn
	defer func() {
		for _, c := range conns {
			c.Close()
		}
	}()
	for range maxConnections {
		c, err := net.Dial("tcp", tcpAddr.String())
		if err != nil {
			t.Fatal(err)
		}
		conns = append(conns, c)
	}
	waitFor(t, "the connection limit to be reached", func() bool {
		return srv.limiter.connections.occupied() == maxConnections
	})

	extra, err := net.Dial("tcp", tcpAddr.String())
	if err != nil {
		t.Fatal(err)
	}
	defer extra.Close()
	_ = extra.SetDeadline(time.Now().Add(5 * time.Second))
	_ = protocol.WriteTCPFrame(extra, dnsQuery(1))
	if _, err := protocol.ReadTCPFrame(extra); err == nil {
		t.Error("a connection over the limit was answered, want it closed")
	}

	// The connections within the limit still work.
	_ = conns[0].SetDeadline(time.Now().Add(5 * time.Second))
	if err := protocol.WriteTCPFrame(conns[0], dnsQuery(5)); err != nil {
		t.Fatal(err)
	}
	if got := readFrameWithin(t, conns[0]); rcodeOf(got) != dnsmessage.RCodeSuccess {
		t.Errorf("answer on a connection within the limit = %x", got)
	}
}

func TestServeDoHRequiresAnExchanger(t *testing.T) {
	relay, err := NewRelayForUpstreams([]string{"127.0.0.1:53"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := relay.serveDoHOn(context.Background(), &netConn{}, nil, nil, true, nil); err == nil {
		t.Error("serveDoHOn() with no exchanger succeeded, want an error")
	}
}

func TestUDPPayloadSize(t *testing.T) {
	for _, tc := range []struct {
		name  string
		query []byte
		want  int
	}{
		{name: "no OPT", query: queryFor(t, 1, "example.com.", dnsmessage.TypeA, 0), want: 512},
		{name: "OPT 1232", query: queryFor(t, 1, "example.com.", dnsmessage.TypeA, 1232), want: 1232},
		{name: "OPT 65535", query: queryFor(t, 1, "example.com.", dnsmessage.TypeA, 65535), want: 65535},
		{name: "OPT below the minimum", query: queryFor(t, 1, "example.com.", dnsmessage.TypeA, 1), want: 512},
		{name: "not DNS", query: []byte("junk"), want: 512},
	} {
		if got := udpPayloadSize(tc.query); got != tc.want {
			t.Errorf("%s: udpPayloadSize() = %d, want %d", tc.name, got, tc.want)
		}
	}
}
