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
	"log/slog"
	"net"
	"time"

	"go.ate.dev/substrate/internal/atunnel/dns/protocol"
	"go.ate.dev/substrate/internal/atunnel/fakeip"
	"golang.org/x/net/dns/dnsmessage"
)

// actionKind describes the transport-agnostic decision returned by the DNS
// protocol handler.
type actionKind string

const (
	// actionDrop the DNS packet.
	actionDrop actionKind = "Drop"
	// actionReply immediately to the Actor request.
	actionReply actionKind = "Reply"
	// actionForward the packet upstream.
	actionForward actionKind = "Forward"
	// actionFailover to send the request to the next upstream.
	actionFailover actionKind = "Failover"
	// actionDeliver the DNS response to the Actor.
	actionDeliver actionKind = "Deliver"
)

// action is the decision returned by onUDPRequest, onUDPResponse,
// onTCPRequest, and onTCPResponse.
type action struct {
	kind        actionKind
	payload     []byte
	upstreamID  uint16
	clientAddr  net.Addr
	upstreamIdx int
	conn        net.PacketConn
}

// queryPolicy decides whether a parsed DNS question is permitted.
type queryPolicy func(q dnsmessage.Question) bool

// fakeAddressPolicy reports whether a resolved hostname should get a fake address.
type fakeAddressPolicy func(hostname string) bool

// dnsHandler inspects DNS requests and responses and returns transport-agnostic
// routing decisions.
type dnsHandler struct {
	pending *pendingRequests
	limiter *limiter
	allow   queryPolicy
	useFake fakeAddressPolicy
	metrics *metrics
	// fakeIPs holds fake addresses for names matched by a tcp rule. Nil
	// answers every query with real addresses.
	fakeIPs *fakeip.Map
}

func newDNSHandler(pending *pendingRequests, lim *limiter, allow queryPolicy, useFake fakeAddressPolicy, metrics *metrics, fakeIPs *fakeip.Map) *dnsHandler {
	if allow == nil {
		allow = func(dnsmessage.Question) bool { return true }
	}
	if useFake == nil {
		useFake = func(string) bool { return false }
	}
	return &dnsHandler{
		pending: pending,
		limiter: lim,
		allow:   allow,
		useFake: useFake,
		metrics: metrics,
		fakeIPs: fakeIPs,
	}
}

// onRequestCommon checks packet structure and policy, returning actionDrop,
// actionReply (with a synthesized error response), or actionForward (with an
// uncompressed query) along with the parsed header and canonicalized question.
func (h *dnsHandler) onRequestCommon(raw []byte) (dnsmessage.Header, dnsmessage.Question, action) {
	if !protocol.RequestSanityCheck(raw) {
		return dnsmessage.Header{}, dnsmessage.Question{}, action{kind: actionDrop}
	}

	var p dnsmessage.Parser
	hdr, err := p.Start(raw)
	if err != nil {
		return hdr, dnsmessage.Question{}, errReplyAction(hdr, dnsmessage.RCodeFormatError, nil)
	}

	// OpCode must be QUERY (== 0).
	if hdr.OpCode != 0 {
		var qPtr *dnsmessage.Question
		if protocol.QDCount(raw) == 1 {
			if q, qErr := p.Question(); qErr == nil {
				qPtr = &q
			}
		}
		return hdr, dnsmessage.Question{}, errReplyAction(hdr, dnsmessage.RCodeNotImplemented, qPtr)
	}

	query, err := protocol.ParseQuery(raw)
	if err != nil {
		return hdr, dnsmessage.Question{}, errReplyAction(hdr, dnsmessage.RCodeFormatError, nil)
	}

	q := query.Question()
	// Question type must be supported.
	if q.Type == dnsmessage.TypeAXFR || q.Type == protocol.TypeIXFR {
		return hdr, dnsmessage.Question{}, errReplyAction(hdr, dnsmessage.RCodeNotImplemented, &q)
	}

	// Check with query policy callout. A disallowed name results in an NXDOMAIN.
	//
	// Note: NXDOMAIN seems to interact better with application stacks than other
	// error codes such as REFUSED.
	cq := canonicalizeQuestion(q)
	allowed := h.allow(cq)
	h.metrics.recordQuery(allowed)
	if !allowed {
		return hdr, dnsmessage.Question{}, action{
			kind:    actionReply,
			payload: protocol.NXDomainPacket(hdr, q),
		}
	}

	// ParseQuery already rejected compressed QNAMEs and trailing bytes, so
	// transaction ID rewrites on bytes 0..1 cannot alter the question. Wire
	// returns raw directly when query flags are clean, or a copy with
	// non-query header flags cleared.
	return hdr, cq, action{
		kind:    actionForward,
		payload: query.Wire(),
	}
}

// onUDPRequest inspects an incoming UDP DNS query packet from the actor and
// returns whether to drop it, reply immediately with a synthesized error, or
// record and forward it to an upstream resolver. When forwarding an already
// well-formed query, onUDPRequest may rewrite raw[0:2] in place.
func (h *dnsHandler) onUDPRequest(raw []byte, clientAddr net.Addr, upstreams []string) action {
	if !h.limiter.inFlight.tryAcquire() {
		slog.Debug("dns relay dropped query; too many in flight")
		return action{kind: actionDrop}
	}

	forwarded := false
	defer func() {
		if !forwarded {
			h.limiter.inFlight.release()
		}
	}()

	hdr, cq, act := h.onRequestCommon(raw)
	if act.kind != actionForward {
		return act
	}

	// Set to true before calling record, which takes ownership of the in-flight slot.
	forwarded = true
	upstreamID, conn, ok := h.pending.record(act.payload, hdr.ID, cq, clientAddr, upstreams)
	if !ok {
		return action{kind: actionDrop}
	}

	return action{
		kind:       actionForward,
		payload:    act.payload,
		upstreamID: upstreamID,
		conn:       conn,
	}
}

// onUDPResponse validates an incoming UDP DNS response packet from an upstream
// resolver against pendingRequests and returns whether to drop it, fail over to
// the next upstream, or deliver it to the actor.
func (h *dnsHandler) onUDPResponse(raw []byte, from net.Addr, conn net.PacketConn) action {
	if !protocol.ResponseSanityCheck(raw) {
		return action{kind: actionDrop}
	}

	// Parse response.
	var p dnsmessage.Parser
	hdr, err := p.Start(raw)
	if err != nil {
		return action{kind: actionDrop}
	}
	q, err := p.Question()
	if err != nil {
		return action{kind: actionDrop}
	}

	h.pending.mu.Lock()
	defer h.pending.mu.Unlock()

	// Look for request in the pending table.
	entry, ok := h.pending.entries[hdr.ID]
	cq := canonicalizeQuestion(q)

	if !ok || entry.conn != conn || normalizeAddrString(entry.upstreams[entry.upstreamIdx]) != normalizeAddr(from) || entry.question != cq {
		// Response does not match any pending request.
		return action{kind: actionDrop}
	}

	// Check if we need to failover to the next upstream AND there are more
	// upstreams to try.
	if isFailoverRCode(hdr.RCode) && entry.upstreamIdx+1 < len(entry.upstreams) {
		entry.deferredResp = bytes.Clone(raw)
		entry.upstreamIdx++
		entry.expiry = time.Now().Add(h.pending.timeoutForAttempt(entry.upstreamIdx, len(entry.upstreams)))

		return action{
			kind:        actionFailover,
			payload:     bytes.Clone(entry.rawQuery),
			upstreamIdx: entry.upstreamIdx,
			conn:        entry.conn,
		}
	}

	// Forward response to Actor.
	clientID := entry.clientRequestID
	clientAddr := entry.clientAddr
	h.pending.deleteEntryLocked(hdr.ID)

	out := bytes.Clone(h.withFakeAddress(raw, hdr, q, &p))
	binary.BigEndian.PutUint16(out[0:2], clientID)

	return action{
		kind:       actionDeliver,
		payload:    out,
		clientAddr: clientAddr,
	}
}

// onTCPRequest inspects an incoming TCP DNS query frame from the actor and
// returns whether to drop it, reply immediately with a synthesized error, or
// forward a validated query on the connection's dedicated upstream stream.
func (h *dnsHandler) onTCPRequest(raw []byte) action {
	_, _, act := h.onRequestCommon(raw)
	return act
}

// onTCPResponse validates an incoming TCP DNS response frame from the
// connection's upstream stream and returns whether to drop or deliver it.
func (h *dnsHandler) onTCPResponse(raw []byte) action {
	if !protocol.ResponseSanityCheck(raw) {
		return action{kind: actionDrop}
	}
	var p dnsmessage.Parser
	hdr, err := p.Start(raw)
	if err != nil {
		return action{kind: actionDrop}
	}
	q, err := p.Question()
	if err != nil {
		return action{kind: actionDrop}
	}
	return action{
		kind:    actionDeliver,
		payload: h.withFakeAddress(raw, hdr, q, &p),
	}
}

// errReplyAction returns an Action for an error situation.
func errReplyAction(hdr dnsmessage.Header, rcode dnsmessage.RCode, q *dnsmessage.Question) action {
	return action{
		kind:    actionReply,
		payload: protocol.ErrorPacket(hdr, rcode, q),
	}
}

// isFailoverRCode returns true if the response error makes sense to try with
// the next DNS upstream server.
func isFailoverRCode(rcode dnsmessage.RCode) bool {
	switch rcode {
	case dnsmessage.RCodeServerFailure, dnsmessage.RCodeNotImplemented, dnsmessage.RCodeRefused:
		return true
	default:
		return false
	}
}

// canonicalizeQuestion normalizes the contents of the Question.
func canonicalizeQuestion(q dnsmessage.Question) dnsmessage.Question {
	for i := range int(q.Name.Length) {
		c := q.Name.Data[i]
		if 'A' <= c && c <= 'Z' {
			q.Name.Data[i] = c + ('a' - 'A')
		}
	}
	clear(q.Name.Data[q.Name.Length:])
	return q
}
