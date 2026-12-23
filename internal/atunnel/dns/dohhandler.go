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
	"fmt"
	"log/slog"
	"net"
	"sync"
	"time"

	"golang.org/x/net/dns/dnsmessage"

	"go.ate.dev/substrate/internal/atunnel/dns/protocol"
)

// minUDPPayloadSize is the largest response a client that sent no EDNS OPT
// record accepts over UDP (RFC 1035 section 4.2.1).
const minUDPPayloadSize = 512

// Exchanger sends one DNS query to the actor's egress PEP and returns its
// answer. An error means the PEP gave no usable answer.
type Exchanger interface {
	ExchangeDNS(ctx context.Context, query []byte) (protocol.DoHAnswer, error)
}

// dohHandler serves an actor's DNS through the egress PEP. It resolves
// nothing: each query it does not refuse is handed to the PEP through the
// Exchanger and the PEP's answer is returned to the actor. Whatever the PEP
// answers in DNS, an NXDOMAIN for a blocked name included, passes through
// unchanged, except that an A or AAAA answer for a name matched by a tcp rule
// gets a fake address as in withFakeAddress. When the PEP gives no usable
// answer the actor gets SERVFAIL.
type dohHandler struct {
	actorSock net.PacketConn
	listener  net.Listener
	// dns validates queries, answers NXDOMAIN for the names the relay's
	// policy does not allow when the relay enforces it, and gives fake
	// addresses. It has no upstream state.
	dns       *dnsHandler
	limiter   *limiter
	exchanger Exchanger
	// policyInPEP takes which names matched a tcp rule from the PEP's
	// answers: the relay holds no policy to tell.
	policyInPEP bool

	// exchangeTimeout bounds the wait for the PEP's answer to one query.
	exchangeTimeout time.Duration
	// tcpTimeout closes an actor TCP connection that stays idle.
	tcpTimeout time.Duration
}

func newDoHHandler(actorSock net.PacketConn, listener net.Listener, lim *limiter, exchanger Exchanger, dns *dnsHandler, policyInPEP bool) *dohHandler {
	return &dohHandler{
		actorSock:       actorSock,
		listener:        listener,
		dns:             dns,
		limiter:         lim,
		exchanger:       exchanger,
		policyInPEP:     policyInPEP,
		exchangeTimeout: dnsExchangeTimeout,
		tcpTimeout:      defaultConnectionTimeout,
	}
}

// exchange returns the response to give the actor for a query that passed
// onRequestCommon: the PEP's answer, or SERVFAIL. raw is the actor's packet
// and validated is the query onRequestCommon returned to forward, which is
// what the PEP gets.
func (h *dohHandler) exchange(ctx context.Context, raw, validated []byte, hdr dnsmessage.Header, question dnsmessage.Question) []byte {
	// ID 0, as RFC 8484 section 4.1 asks: HTTP pairs the answer with the
	// request, and identical queries stay identical on the wire.
	query := bytes.Clone(validated)
	protocol.SetTxnID(query, 0)

	exchangeCtx, cancel := context.WithTimeout(ctx, h.exchangeTimeout)
	defer cancel()
	answer, err := h.exchanger.ExchangeDNS(exchangeCtx, query)
	var (
		p         dnsmessage.Parser
		answerHdr dnsmessage.Header
		answered  dnsmessage.Question
	)
	if err == nil {
		answerHdr, answered, err = checkPEPAnswer(answer.Message, question, &p)
	}
	if err != nil {
		if ctx.Err() == nil {
			slog.WarnContext(ctx, "dns relay: no usable answer from the egress PEP; answering SERVFAIL", slog.Any("err", err))
		}
		return serverFailure(raw, hdr)
	}
	useFake := h.dns.useFake
	if h.policyInPEP {
		useFake = func(string) bool { return answer.Correlate }
	}
	out := h.dns.withFakeAddressFor(answer.Message, answerHdr, answered, &p, useFake)
	protocol.SetTxnID(out, hdr.ID)
	return out
}

// checkPEPAnswer returns the header and question of answer, and leaves p
// after the question. It fails unless answer is a DNS response, with the ID
// the query was sent with, to the question that was asked.
func checkPEPAnswer(answer []byte, question dnsmessage.Question, p *dnsmessage.Parser) (dnsmessage.Header, dnsmessage.Question, error) {
	if !protocol.ResponseSanityCheck(answer) {
		return dnsmessage.Header{}, dnsmessage.Question{}, errors.New("not a DNS response with one question")
	}
	if id := binary.BigEndian.Uint16(answer[0:2]); id != 0 {
		return dnsmessage.Header{}, dnsmessage.Question{}, fmt.Errorf("DNS response has ID %d, want 0", id)
	}
	hdr, err := p.Start(answer)
	if err != nil {
		return dnsmessage.Header{}, dnsmessage.Question{}, fmt.Errorf("malformed DNS response: %w", err)
	}
	q, err := p.Question()
	if err != nil {
		return dnsmessage.Header{}, dnsmessage.Question{}, fmt.Errorf("malformed DNS response: %w", err)
	}
	if canonicalizeQuestion(q) != question {
		return dnsmessage.Header{}, dnsmessage.Question{}, errors.New("DNS response answers a different question")
	}
	return hdr, q, nil
}

// serverFailure returns a SERVFAIL response to the query raw, echoing its
// question as the actor wrote it.
func serverFailure(raw []byte, hdr dnsmessage.Header) []byte {
	var question *dnsmessage.Question
	var p dnsmessage.Parser
	if _, err := p.Start(raw); err == nil {
		if q, err := p.Question(); err == nil {
			question = &q
		}
	}
	return protocol.ErrorPacket(hdr, dnsmessage.RCodeServerFailure, question)
}

// udpPayloadSize returns the largest UDP response the sender of query
// accepts: the size in its EDNS OPT record, and at least 512 bytes.
func udpPayloadSize(query []byte) int {
	var p dnsmessage.Parser
	if _, err := p.Start(query); err != nil {
		return minUDPPayloadSize
	}
	if p.SkipAllQuestions() != nil || p.SkipAllAnswers() != nil || p.SkipAllAuthorities() != nil {
		return minUDPPayloadSize
	}
	for {
		rh, err := p.AdditionalHeader()
		if err != nil {
			return minUDPPayloadSize
		}
		if rh.Type == dnsmessage.TypeOPT {
			// An OPT record carries the payload size in its CLASS field.
			return max(int(rh.Class), minUDPPayloadSize)
		}
		if p.SkipAdditional() != nil {
			return minUDPPayloadSize
		}
	}
}

// fitUDP returns answer if the sender of query accepts it over UDP, else the
// same response cut down to its question with the TC bit set, which tells
// the actor to ask again over TCP.
func fitUDP(query, answer []byte) []byte {
	if len(answer) <= udpPayloadSize(query) {
		return answer
	}
	var p dnsmessage.Parser
	hdr, err := p.Start(answer)
	if err == nil {
		hdr.Truncated = true
		b := dnsmessage.NewBuilder(nil, hdr)
		if q, qErr := p.Question(); qErr == nil && b.StartQuestions() == nil && b.Question(q) == nil {
			if out, fErr := b.Finish(); fErr == nil {
				return out
			}
		}
	}
	// Could not rebuild it: the header alone, with no records.
	out := bytes.Clone(answer[:min(len(answer), 12)])
	if len(out) == 12 {
		out[2] |= 0x02
		clear(out[4:12])
	}
	return out
}

func (h *dohHandler) writeUDP(ctx context.Context, payload []byte, to net.Addr) {
	if _, err := h.actorSock.WriteTo(payload, to); err != nil && ctx.Err() == nil && !errors.Is(err, net.ErrClosed) {
		slog.WarnContext(ctx, "dns relay: could not return a DNS answer", slog.Any("err", err))
	}
}

// serveUDP answers the actor's UDP queries until ctx is canceled or the
// socket closes. At most maxInFlight queries wait for the PEP at once; the
// rest are dropped, as the policy-enforcing relay does.
func (h *dohHandler) serveUDP(ctx context.Context) error {
	var wg sync.WaitGroup
	defer wg.Wait()

	buf := make([]byte, maxDatagramSize)
	for {
		n, from, err := h.actorSock.ReadFrom(buf)
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return nil
			}
			return fmt.Errorf("dns relay: reading actor DNS query: %w", err)
		}
		raw := bytes.Clone(buf[:n])
		hdr, question, act := h.dns.onRequestCommon(raw)
		switch act.kind {
		case actionDrop:
			continue
		case actionReply:
			h.writeUDP(ctx, act.payload, from)
		case actionForward:
			if !h.limiter.inFlight.tryAcquire() {
				slog.DebugContext(ctx, "dns relay dropped query; too many in flight")
				continue
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer h.limiter.inFlight.release()
				h.writeUDP(ctx, fitUDP(raw, h.exchange(ctx, raw, act.payload, hdr, question)), from)
			}()
		}
	}
}

// serveTCP accepts the actor's TCP DNS connections until ctx is canceled or
// the listener closes.
func (h *dohHandler) serveTCP(ctx context.Context) error {
	var wg sync.WaitGroup
	defer wg.Wait()

	for {
		conn, err := h.listener.Accept()
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return nil
			}
			return fmt.Errorf("dns: accepting actor DNS connection: %w", err)
		}
		if !h.limiter.connections.tryAcquire() {
			slog.DebugContext(ctx, "dns relay: refusing connection, at limit")
			_ = conn.Close()
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer h.limiter.connections.release()
			h.onConnect(ctx, conn)
		}()
	}
}

// onConnect answers the queries of one actor TCP connection. Queries are
// exchanged with the PEP concurrently, so answers may come back in a
// different order than the queries (RFC 7766 section 6.2.1.1).
func (h *dohHandler) onConnect(ctx context.Context, conn net.Conn) {
	// Deferred calls run last to first: wait for the answers in flight,
	// then close the connection.
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()
	var wg sync.WaitGroup
	defer wg.Wait()

	client := &tcpClientConn{conn: conn}
	for {
		// One deadline for reads and writes: an idle connection is closed,
		// and an actor that stops reading cannot hold an answer forever.
		_ = conn.SetDeadline(time.Now().Add(h.tcpTimeout))
		raw, err := protocol.ReadTCPFrame(conn)
		if err != nil {
			return
		}
		hdr, question, act := h.dns.onRequestCommon(raw)
		switch act.kind {
		case actionDrop:
			slog.DebugContext(ctx, "dns relay: dropping request and closing stream")
			return
		case actionReply:
			if err := client.writeFrame(act.payload); err != nil {
				return
			}
		case actionForward:
			if !h.limiter.inFlight.tryAcquire() {
				// A stream cannot drop one query silently: the actor
				// would wait for it. SERVFAIL lets it retry.
				if err := client.writeFrame(serverFailure(raw, hdr)); err != nil {
					return
				}
				continue
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer h.limiter.inFlight.release()
				answer := h.exchange(ctx, raw, act.payload, hdr, question)
				if err := client.writeFrame(answer); err != nil && ctx.Err() == nil && !errors.Is(err, net.ErrClosed) {
					slog.DebugContext(ctx, "dns relay: could not return a TCP DNS answer", slog.Any("err", err))
				}
			}()
		}
	}
}
