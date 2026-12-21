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
	"bytes"
	"encoding/binary"
	"errors"
	"net/netip"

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

	// Allowed query header flag bits in bytes 2 and 3 (RFC 1035 section 4.1.1,
	// RFC 4035 section 3.2.2, RFC 6840 section 5.7):
	//   byte 2: QR(0x80) OpCode(0x78) AA(0x04) TC(0x02) RD(0x01) -> RD only
	//   byte 3: RA(0x80) Z(0x40)      AD(0x20) CD(0x10) RCode(0x0f) -> AD, CD
	queryFlagsByte2Mask = 0x01
	queryFlagsByte3Mask = 0x30

	// TypeIXFR is the incremental zone transfer QTYPE (RFC 1995).
	TypeIXFR dnsmessage.Type = 251

	flagQuery    = 0
	flagResponse = 1
)

// DNS over HTTPS (RFC 8484), spoken to the egress PEP with --doh-to-pep.
const (
	// DoHPath is the request path of a DoH query.
	DoHPath = "/dns-query"
	// DoHQueryParam carries the base64url DNS message of a DoH GET.
	DoHQueryParam = "dns"
	// DoHMediaType is the media type of a DNS message over HTTP.
	DoHMediaType = "application/dns-message"
	// MaxMessageSize is the largest DNS message: its length is 16 bits on
	// TCP, and DoH inherits the bound.
	MaxMessageSize = 65535
	// DoHCorrelateHeader is the response header a PEP that enforces the DNS
	// policy sets to "true" when the name matched a tcp rule.
	DoHCorrelateHeader = "Ate-Dns-Correlate"
)

// DoHAnswer is the egress PEP's answer to one DoH query.
type DoHAnswer struct {
	// Message is the DNS message.
	Message []byte
	// Correlate reports that the PEP set DoHCorrelateHeader.
	Correlate bool
}

// qrFlag is the query (0) or response (1) bit
func qrFlag(raw []byte) int {
	if raw[2]&0x80 == 0 {
		return 0
	}
	return 1
}

// opCode returns the 4-bit header opcode from byte 2 of raw.
func opCode(raw []byte) dnsmessage.OpCode {
	return dnsmessage.OpCode((raw[2] >> 3) & 0x0f)
}

// hasCleanQueryFlags reports whether header bytes 2..3 contain only standard
// query flags (RD, AD, CD), with QR, OpCode, AA, TC, RA, Z, and RCode all zero.
func hasCleanQueryFlags(raw []byte) bool {
	return raw[2]&^queryFlagsByte2Mask == 0 && raw[3]&^queryFlagsByte3Mask == 0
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

// anCount returns the header answer count from the raw packet.
func anCount(raw []byte) uint16 {
	// +--+--+--+--+--+--+--+--+--+--+--+--+--+--+--+--+
	// |                  ANCOUNT                      |  bytes 6..7
	// +--+--+--+--+--+--+--+--+--+--+--+--+--+--+--+--+
	return binary.BigEndian.Uint16(raw[6:8])
}

// nsCount returns the header authority (name server) count from the raw packet.
func nsCount(raw []byte) uint16 {
	// +--+--+--+--+--+--+--+--+--+--+--+--+--+--+--+--+
	// |                  NSCOUNT                      |  bytes 8..9
	// +--+--+--+--+--+--+--+--+--+--+--+--+--+--+--+--+
	return binary.BigEndian.Uint16(raw[8:10])
}

// arCount returns the header additional record count from the raw packet.
func arCount(raw []byte) uint16 {
	// +--+--+--+--+--+--+--+--+--+--+--+--+--+--+--+--+
	// |                  ARCOUNT                      |  bytes 10..11
	// +--+--+--+--+--+--+--+--+--+--+--+--+--+--+--+--+
	return binary.BigEndian.Uint16(raw[10:12])
}

// Query holds a validated standard single-question DNS query.
type Query struct {
	question dnsmessage.Question
	raw      []byte
}

// Question returns the parsed DNS question.
func (q Query) Question() dnsmessage.Question {
	return q.question
}

// Wire returns the query in uncompressed wire format.
//
// When q was parsed from a packet with clean query header flags (only RD, AD,
// and CD may be set), Wire returns the retained input slice without copying.
// Otherwise it returns a copy with disallowed header flags cleared.
func (q Query) Wire() []byte {
	if len(q.raw) < dnsHeaderLen {
		return nil
	}
	if hasCleanQueryFlags(q.raw) {
		return q.raw
	}
	out := bytes.Clone(q.raw)
	out[2] &= queryFlagsByte2Mask
	out[3] &= queryFlagsByte3Mask
	return out
}

// ParseQuery validates and unpacks a standard single-question DNS query.
//
// It rejects responses, non-zero opcodes, non-unit question counts, compressed
// or overlong QNAMEs, non-empty answer or authority sections, additional
// records other than a single root EDNS0 OPT record with valid TLV framing,
// and trailing bytes. The returned Query retains raw; callers must not modify
// raw before calling Wire.
func ParseQuery(raw []byte) (Query, error) {
	if err := validateQueryWire(raw); err != nil {
		return Query{}, err
	}

	var p dnsmessage.Parser
	if _, err := p.Start(raw); err != nil {
		return Query{}, err
	}
	q, err := p.Question()
	if err != nil {
		return Query{}, err
	}

	return Query{
		question: q,
		raw:      raw,
	}, nil
}

// checkQueryLabel checks that the QNAME label segment at offset is valid and
// returns the next offset and whether the root terminator was reached.
//
// A label is valid if:
// - It is within bounds and keeps the QNAME within RFC 1035's 255-octet wire limit.
// - It is not an indirect reference (0xC0) or reserved label prefix (0x40, 0x80).
func checkQueryLabel(raw []byte, offset int) (int, bool, error) {
	if offset >= len(raw) {
		return 0, false, errors.New("truncated QNAME")
	}
	labelLen := int(raw[offset])
	offset++
	if labelLen == 0 {
		if offset-dnsHeaderLen > maxWireNameLen {
			return 0, false, errors.New("QNAME exceeds maximum wire length")
		}
		return offset, true, nil
	}
	if labelLen&0xC0 != 0 {
		return 0, false, errors.New("QNAME contains compressed or reserved label")
	}
	offset += labelLen
	if offset > len(raw) {
		return 0, false, errors.New("truncated QNAME label")
	}
	if offset-dnsHeaderLen > maxWireNameLen {
		return 0, false, errors.New("QNAME exceeds maximum wire length")
	}
	return offset, false, nil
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
	// DNS query MUST have opcode == 0.
	if opCode(raw) != 0 {
		return errors.New("query has non-zero opcode")
	}
	// https://www.rfc-editor.org/info/rfc9619/#name-updates-to-rfc-1035
	if QDCount(raw) != 1 {
		return errors.New("query must have exactly one question")
	}
	// Standard queries carry no answer or authority records.
	if anCount(raw) != 0 || nsCount(raw) != 0 {
		return errors.New("query has non-empty answer or authority section")
	}
	additionalCount := arCount(raw)
	if additionalCount > 1 {
		return errors.New("query has more than one additional record")
	}

	// Walk QNAME from byte 12 and reject compressed, reserved, or overlong names.
	off := dnsHeaderLen
	for {
		var done bool
		var err error
		off, done, err = checkQueryLabel(raw, off)
		if err != nil {
			return err
		}
		if done {
			break
		}
	}

	// QTYPE (2 bytes) + QCLASS (2 bytes).
	off += 4
	if off > len(raw) {
		return errors.New("truncated question type or class")
	}
	if additionalCount == 0 {
		if off != len(raw) {
			return errors.New("trailing bytes after question")
		}
		return nil
	}

	// ARCOUNT == 1 carries a single EDNS0 OPT pseudo-record (RFC 6891) in the
	// additional section.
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

	// Validate each EDNS0 option TLV inside RDATA (RFC 6891 section 6.1.2).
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

// AddressPacket returns a serialized response that answers an A or AAAA
// question q with addr, to a request or an upstream response with header hdr.
func AddressPacket(hdr dnsmessage.Header, q dnsmessage.Question, addr netip.Addr, ttl uint32) []byte {
	addr = addr.Unmap()
	b := dnsmessage.NewBuilder(nil, responseHeader(hdr, dnsmessage.RCodeSuccess))
	b.EnableCompression()
	if err := b.StartQuestions(); err != nil {
		return ErrorPacket(hdr, dnsmessage.RCodeServerFailure, &q)
	}
	if err := b.Question(q); err != nil {
		return ErrorPacket(hdr, dnsmessage.RCodeServerFailure, &q)
	}
	if err := b.StartAnswers(); err != nil {
		return ErrorPacket(hdr, dnsmessage.RCodeServerFailure, &q)
	}
	resHdr := dnsmessage.ResourceHeader{Name: q.Name, Class: dnsmessage.ClassINET, TTL: ttl}
	var err error
	switch {
	case q.Type == dnsmessage.TypeA && addr.Is4():
		err = b.AResource(resHdr, dnsmessage.AResource{A: addr.As4()})
	case q.Type == dnsmessage.TypeAAAA && addr.Is6():
		err = b.AAAAResource(resHdr, dnsmessage.AAAAResource{AAAA: addr.As16()})
	default:
		return ErrorPacket(hdr, dnsmessage.RCodeServerFailure, &q)
	}
	if err != nil {
		return ErrorPacket(hdr, dnsmessage.RCodeServerFailure, &q)
	}
	out, err := b.Finish()
	if err != nil {
		return ErrorPacket(hdr, dnsmessage.RCodeServerFailure, &q)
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
