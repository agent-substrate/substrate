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

package protocol

import (
	"encoding/binary"
	"errors"

	"golang.org/x/net/dns/dnsmessage"
)

const (
	dnsHeaderLen = 12
	// maxWireNameLen is the maximum wire length of a DNS domain name in octets
	// (RFC 1035 section 2.3.4).
	maxWireNameLen = 255
	// optHeaderLen is the fixed wire length of an EDNS0 OPT record header
	// before RDATA: 1-byte root name, 2-byte type, 2-byte UDP payload size,
	// 4-byte extended RCODE and flags, and 2-byte RDLENGTH (RFC 6891 section 6.1.2).
	optHeaderLen = 11

	// TypeIXFR is the incremental zone transfer QTYPE (RFC 1995).
	TypeIXFR dnsmessage.Type = 251

	flagQuery    = 0
	flagResponse = 1
)

// qrFlag is the query (0) or response (1) bit
func qrFlag(raw []byte) int {
	if raw[2]&0x80 == 0 {
		return 0
	}
	return 1
}

// RequestSanityCheck filters out obviously invalid packets.
func RequestSanityCheck(raw []byte) bool {
	// DNS packets need to be at least 12 bytes.
	if len(raw) < dnsHeaderLen {
		return false
	}
	if qrFlag(raw) != flagQuery {
		return false
	}
	return true
}

// ResponseSanityCheck filters out obviously invalid packets.
func ResponseSanityCheck(raw []byte) bool {
	// DNS packets need to be at least 12 bytes.
	const dnsHeaderLen = 12
	if len(raw) < dnsHeaderLen {
		return false
	}
	if qrFlag(raw) != flagResponse {
		return false
	}
	if QDCount(raw) != 1 {
		return false
	}
	return true
}

// SetTxnID in the DNS packet.
func SetTxnID(raw []byte, id uint16) {
	binary.BigEndian.PutUint16(raw[0:2], id)
}

// QDCount returns the header question count from the raw packet.
func QDCount(raw []byte) uint16 {
	// +--+--+--+--+--+--+--+--+--+--+--+--+--+--+--+--+
	// |                  QDCOUNT                      |  bytes 4..5
	// +--+--+--+--+--+--+--+--+--+--+--+--+--+--+--+--+
	return binary.BigEndian.Uint16(raw[4:6])
}

// OPT holds a parsed EDNS0 OPT pseudo-record (RFC 6891).
type OPT struct {
	Header dnsmessage.ResourceHeader
	Body   dnsmessage.OPTResource
}

// Query holds a validated standard single-question DNS query and its optional
// EDNS0 OPT pseudo-record.
type Query struct {
	Header   dnsmessage.Header
	Question dnsmessage.Question
	OPT      *OPT
}

// ParseQuery validates and unpacks a standard single-question DNS query.
//
// It rejects responses, non-zero opcodes, non-unit question counts, compressed
// or overlong QNAMEs, non-empty answer or authority sections, additional
// records other than a single root EDNS0 OPT record with valid TLV framing,
// and trailing bytes.
func ParseQuery(raw []byte) (Query, error) {
	if err := validateQueryWire(raw); err != nil {
		return Query{}, err
	}

	var p dnsmessage.Parser
	hdr, err := p.Start(raw)
	if err != nil {
		return Query{}, err
	}
	q, err := p.Question()
	if err != nil {
		return Query{}, err
	}

	var opt *OPT
	if binary.BigEndian.Uint16(raw[10:12]) == 1 {
		if err := p.SkipAllQuestions(); err != nil {
			return Query{}, err
		}
		if err := p.SkipAllAnswers(); err != nil {
			return Query{}, err
		}
		if err := p.SkipAllAuthorities(); err != nil {
			return Query{}, err
		}
		optHdr, err := p.AdditionalHeader()
		if err != nil {
			return Query{}, err
		}
		optBody, err := p.OPTResource()
		if err != nil {
			return Query{}, err
		}
		opt = &OPT{Header: optHdr, Body: optBody}
	}

	return Query{
		Header:   hdr,
		Question: q,
		OPT:      opt,
	}, nil
}

// validateQueryWire checks the wire layout of a standard single-question DNS
// query before unpacking it with dnsmessage.Parser.
func validateQueryWire(raw []byte) error {
	if len(raw) < dnsHeaderLen {
		return errors.New("packet shorter than DNS header")
	}
	if qrFlag(raw) != flagQuery {
		return errors.New("packet is not a DNS query")
	}
	if (raw[2]>>3)&0x0f != 0 {
		return errors.New("query has non-zero opcode")
	}
	if QDCount(raw) != 1 {
		return errors.New("query must have exactly one question")
	}
	// Standard queries carry no answer or authority records.
	if binary.BigEndian.Uint16(raw[6:8]) != 0 || binary.BigEndian.Uint16(raw[8:10]) != 0 {
		return errors.New("query has non-empty answer or authority section")
	}
	arCount := binary.BigEndian.Uint16(raw[10:12])
	if arCount > 1 {
		return errors.New("query has more than one additional record")
	}

	// Walk QNAME from byte 12 and reject compression pointers (0xC0), reserved
	// label prefixes (0x40, 0x80), and names exceeding 255 wire octets.
	off := dnsHeaderLen
	for {
		if off >= len(raw) {
			return errors.New("truncated QNAME")
		}
		labelLen := int(raw[off])
		off++
		if labelLen == 0 {
			if off-dnsHeaderLen > maxWireNameLen {
				return errors.New("QNAME exceeds maximum wire length")
			}
			break
		}
		if labelLen&0xC0 != 0 {
			return errors.New("QNAME contains compressed or reserved label")
		}
		off += labelLen
		if off > len(raw) {
			return errors.New("truncated QNAME label")
		}
		if off-dnsHeaderLen > maxWireNameLen {
			return errors.New("QNAME exceeds maximum wire length")
		}
	}

	// QTYPE (2 bytes) + QCLASS (2 bytes).
	off += 4
	if off > len(raw) {
		return errors.New("truncated question type or class")
	}
	if arCount == 0 {
		if off != len(raw) {
			return errors.New("trailing bytes after question")
		}
		return nil
	}

	if off+optHeaderLen > len(raw) {
		return errors.New("truncated OPT record header")
	}
	if raw[off] != 0 {
		return errors.New("OPT owner name must be root")
	}
	if dnsmessage.Type(binary.BigEndian.Uint16(raw[off+1:off+3])) != dnsmessage.TypeOPT {
		return errors.New("additional record is not OPT")
	}
	rdLen := int(binary.BigEndian.Uint16(raw[off+9 : off+11]))
	off += optHeaderLen
	if off+rdLen != len(raw) {
		return errors.New("OPT RDLENGTH does not match remaining packet length")
	}

	// Validate each EDNS0 option TLV inside RDATA. dnsmessage's
	// unpackOPTResource does not verify that an option's length stays within
	// RDLENGTH.
	for off < len(raw) {
		if off+4 > len(raw) {
			return errors.New("truncated EDNS0 option header")
		}
		optLen := int(binary.BigEndian.Uint16(raw[off+2 : off+4]))
		off += 4 + optLen
		if off > len(raw) {
			return errors.New("EDNS0 option exceeds OPT RDLENGTH")
		}
	}
	return nil
}

// QueryPacket serializes a standard DNS query without name compression.
//
// It preserves q.Header.ID, the query flags (RD, AD, CD), q.Question, and the
// optional EDNS0 OPT record. Response and unused query header flags are
// cleared.
func QueryPacket(q Query) ([]byte, error) {
	queryHdr := dnsmessage.Header{
		ID:               q.Header.ID,
		RecursionDesired: q.Header.RecursionDesired,
		AuthenticData:    q.Header.AuthenticData,
		CheckingDisabled: q.Header.CheckingDisabled,
	}

	size := dnsHeaderLen + int(q.Question.Name.Length) + 1 + 4
	if q.OPT != nil {
		size += optHeaderLen
		for _, o := range q.OPT.Body.Options {
			size += 4 + len(o.Data)
		}
	}

	b := dnsmessage.NewBuilder(make([]byte, 0, size), queryHdr)
	if err := b.StartQuestions(); err != nil {
		return nil, err
	}
	if err := b.Question(q.Question); err != nil {
		return nil, err
	}
	if q.OPT != nil {
		if err := b.StartAdditionals(); err != nil {
			return nil, err
		}
		optHdr := q.OPT.Header
		optHdr.Name = dnsmessage.MustNewName(".")
		if err := b.OPTResource(optHdr, q.OPT.Body); err != nil {
			return nil, err
		}
	}
	return b.Finish()
}

// responseHeader returns the header of a synthesized response to a request
// with header hdr.
func responseHeader(hdr dnsmessage.Header, rcode dnsmessage.RCode) dnsmessage.Header {
	return dnsmessage.Header{
		ID:                 hdr.ID,
		Response:           true,
		OpCode:             hdr.OpCode,
		RecursionDesired:   hdr.RecursionDesired,
		RecursionAvailable: true,
		RCode:              rcode,
	}
}

// NXDomainPacket returns a serialized NXDOMAIN response to the question q.
//
// The authority section carries an SOA record for the root zone whose TTL and
// MINIMUM are both 0. Resolvers that cache negative answers take the cache
// lifetime from that record (RFC 2308 section 5), so they do not cache this
// one; without an SOA record some, such as dnspython, cache it indefinitely.
func NXDomainPacket(hdr dnsmessage.Header, q dnsmessage.Question) []byte {
	root := dnsmessage.MustNewName(".")
	b := dnsmessage.NewBuilder(nil, responseHeader(hdr, dnsmessage.RCodeNameError))
	if err := b.StartQuestions(); err != nil {
		return ErrorPacket(hdr, dnsmessage.RCodeNameError, &q)
	}
	if err := b.Question(q); err != nil {
		return ErrorPacket(hdr, dnsmessage.RCodeNameError, &q)
	}
	if err := b.StartAuthorities(); err != nil {
		return ErrorPacket(hdr, dnsmessage.RCodeNameError, &q)
	}
	if err := b.SOAResource(
		dnsmessage.ResourceHeader{Name: root, Class: dnsmessage.ClassINET, TTL: 0},
		dnsmessage.SOAResource{NS: root, MBox: root, MinTTL: 0},
	); err != nil {
		return ErrorPacket(hdr, dnsmessage.RCodeNameError, &q)
	}
	out, err := b.Finish()
	if err != nil {
		return ErrorPacket(hdr, dnsmessage.RCodeNameError, &q)
	}
	return out
}

// ErrorPacket returns a serialized DNS packet signaling an error.
func ErrorPacket(hdr dnsmessage.Header, rcode dnsmessage.RCode, q *dnsmessage.Question) []byte {
	b := dnsmessage.NewBuilder(nil, responseHeader(hdr, rcode))
	// Try to tack on the question, if possible.
	if q != nil {
		if err := b.StartQuestions(); err == nil {
			_ = b.Question(*q)
		}
	}

	out, err := b.Finish()
	if err == nil {
		return out
	}

	// Backstop reply: we had errors generating a response. Synthesize an empty
	// DNS response that matches the request instead.
	fallback := make([]byte, dnsHeaderLen)
	SetTxnID(fallback, hdr.ID)
	fallback[2] = 0x80 | (byte(hdr.OpCode)&0x0f)<<3
	if hdr.RecursionDesired {
		fallback[2] |= 0x01
	}
	fallback[3] = 0x80 | (byte(rcode) & 0x0f)

	return fallback
}
