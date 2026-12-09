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
	"net/netip"
	"strings"
	"testing"

	"golang.org/x/net/dns/dnsmessage"
)

func TestRequestSanityCheck(t *testing.T) {
	tests := []struct {
		name string
		raw  []byte
		want bool
	}{
		{
			name: "nil slice",
			raw:  nil,
			want: false,
		},
		{
			name: "empty slice",
			raw:  []byte{},
			want: false,
		},
		{
			name: "short packet (11 bytes)",
			raw:  make([]byte, 11),
			want: false,
		},
		{
			name: "valid 12-byte query (QR=0)",
			raw:  make([]byte, 12),
			want: true,
		},
		{
			name: "valid query with non-QR bits set in byte 2",
			raw: []byte{
				0x12, 0x34, 0x7f, 0x00,
				0x00, 0x01, 0x00, 0x00,
				0x00, 0x00, 0x00, 0x00,
			},
			want: true,
		},
		{
			name: "response packet (QR=1)",
			raw: []byte{
				0x12, 0x34, 0x80, 0x00,
				0x00, 0x01, 0x00, 0x00,
				0x00, 0x00, 0x00, 0x00,
			},
			want: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := RequestSanityCheck(tc.raw); got != tc.want {
				t.Errorf("RequestSanityCheck(%x) = %v, want %v", tc.raw, got, tc.want)
			}
		})
	}
}

func TestResponseSanityCheck(t *testing.T) {
	tests := []struct {
		name string
		raw  []byte
		want bool
	}{
		{
			name: "nil slice",
			raw:  nil,
			want: false,
		},
		{
			name: "short packet (11 bytes)",
			raw:  make([]byte, 11),
			want: false,
		},
		{
			name: "query packet (QR=0) with QDCOUNT=1",
			raw: []byte{
				0x12, 0x34, 0x00, 0x00,
				0x00, 0x01, 0x00, 0x00,
				0x00, 0x00, 0x00, 0x00,
			},
			want: false,
		},
		{
			name: "response packet (QR=1) with QDCOUNT=0",
			raw: []byte{
				0x12, 0x34, 0x80, 0x00,
				0x00, 0x00, 0x00, 0x00,
				0x00, 0x00, 0x00, 0x00,
			},
			want: false,
		},
		{
			name: "response packet (QR=1) with QDCOUNT=2",
			raw: []byte{
				0x12, 0x34, 0x80, 0x00,
				0x00, 0x02, 0x00, 0x00,
				0x00, 0x00, 0x00, 0x00,
			},
			want: false,
		},
		{
			name: "valid response packet (QR=1, QDCOUNT=1)",
			raw: []byte{
				0x12, 0x34, 0x81, 0x80,
				0x00, 0x01, 0x00, 0x01,
				0x00, 0x00, 0x00, 0x00,
			},
			want: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := ResponseSanityCheck(tc.raw); got != tc.want {
				t.Errorf("ResponseSanityCheck(%x) = %v, want %v", tc.raw, got, tc.want)
			}
		})
	}
}

func TestQDCount(t *testing.T) {
	tests := []struct {
		qdCount uint16
	}{
		{0},
		{1},
		{2},
		{0x1234},
		{0xffff},
	}

	for _, tc := range tests {
		var raw [12]byte
		binary.BigEndian.PutUint16(raw[4:6], tc.qdCount)
		if got := QDCount(raw[:]); got != tc.qdCount {
			t.Errorf("QDCount() = %#x, want %#x", got, tc.qdCount)
		}
	}
}

func TestSetTxnID(t *testing.T) {
	var raw [12]byte
	SetTxnID(raw[:], 0xcafe)
	if got := binary.BigEndian.Uint16(raw[0:2]); got != 0xcafe {
		t.Errorf("SetTxnID wrote %#x, want 0xcafe", got)
	}
}

func validQueryWire(mods ...func([]byte) []byte) []byte {
	msg := []byte{
		0x12, 0x34, // ID
		0x01, 0x00, // RD=1
		0x00, 0x01, // QDCOUNT=1
		0x00, 0x00, // ANCOUNT=0
		0x00, 0x00, // NSCOUNT=0
		0x00, 0x00, // ARCOUNT=0
		7, 'e', 'x', 'a', 'm', 'p', 'l', 'e',
		3, 'c', 'o', 'm',
		0,
		0x00, 0x01, // QTYPE=A
		0x00, 0x01, // QCLASS=IN
	}
	for _, m := range mods {
		msg = m(msg)
	}
	return msg
}

func appendOPTWire(msg []byte, rdata []byte) []byte {
	binary.BigEndian.PutUint16(msg[10:12], 1) // ARCOUNT=1
	msg = append(msg,
		0x00,       // root owner name
		0x00, 0x29, // TYPE=OPT (41)
		0x04, 0xd0, // UDP payload size=1232
		0x00, 0x00, 0x80, 0x00, // version=0, DO=1
	)
	msg = binary.BigEndian.AppendUint16(msg, uint16(len(rdata)))
	return append(msg, rdata...)
}

func parseOPTForTest(t *testing.T, raw []byte) (dnsmessage.ResourceHeader, dnsmessage.OPTResource) {
	t.Helper()
	var p dnsmessage.Parser
	if _, err := p.Start(raw); err != nil {
		t.Fatalf("p.Start() error = %v", err)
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
	optHdr, err := p.AdditionalHeader()
	if err != nil {
		t.Fatalf("AdditionalHeader() error = %v", err)
	}
	optBody, err := p.OPTResource()
	if err != nil {
		t.Fatalf("OPTResource() error = %v", err)
	}
	return optHdr, optBody
}

// reserializeWithBuilder unpacks a validated query and rebuilds it from scratch
// with dnsmessage.Builder (compression disabled) to cross-check Query.Wire.
func reserializeWithBuilder(t *testing.T, raw []byte) []byte {
	t.Helper()
	var p dnsmessage.Parser
	hdr, err := p.Start(raw)
	if err != nil {
		t.Fatalf("p.Start() error = %v", err)
	}
	q, err := p.Question()
	if err != nil {
		t.Fatalf("p.Question() error = %v", err)
	}
	b := dnsmessage.NewBuilder(nil, dnsmessage.Header{
		ID:               hdr.ID,
		RecursionDesired: hdr.RecursionDesired,
		AuthenticData:    hdr.AuthenticData,
		CheckingDisabled: hdr.CheckingDisabled,
	})
	if err := b.StartQuestions(); err != nil {
		t.Fatalf("StartQuestions() error = %v", err)
	}
	if err := b.Question(q); err != nil {
		t.Fatalf("Question() error = %v", err)
	}
	if arCount(raw) == 1 {
		optHdr, optBody := parseOPTForTest(t, raw)
		if err := b.StartAdditionals(); err != nil {
			t.Fatalf("StartAdditionals() error = %v", err)
		}
		if err := b.OPTResource(optHdr, optBody); err != nil {
			t.Fatalf("OPTResource() error = %v", err)
		}
	}
	out, err := b.Finish()
	if err != nil {
		t.Fatalf("Finish() error = %v", err)
	}
	return out
}

func TestHeaderCountHelpers(t *testing.T) {
	var raw [12]byte
	binary.BigEndian.PutUint16(raw[4:6], 0x1111)
	binary.BigEndian.PutUint16(raw[6:8], 0x2222)
	binary.BigEndian.PutUint16(raw[8:10], 0x3333)
	binary.BigEndian.PutUint16(raw[10:12], 0x4444)

	if got := QDCount(raw[:]); got != 0x1111 {
		t.Errorf("QDCount() = %#x, want 0x1111", got)
	}
	if got := anCount(raw[:]); got != 0x2222 {
		t.Errorf("anCount() = %#x, want 0x2222", got)
	}
	if got := nsCount(raw[:]); got != 0x3333 {
		t.Errorf("nsCount() = %#x, want 0x3333", got)
	}
	if got := arCount(raw[:]); got != 0x4444 {
		t.Errorf("arCount() = %#x, want 0x4444", got)
	}
}

func TestCheckQueryLabel(t *testing.T) {
	hdr := make([]byte, dnsHeaderLen)

	tests := []struct {
		name     string
		raw      []byte
		offset   int
		wantOff  int
		wantDone bool
		wantErr  bool
	}{
		{
			name:     "valid label",
			raw:      append(bytes.Clone(hdr), 3, 'c', 'o', 'm', 0),
			offset:   dnsHeaderLen,
			wantOff:  dnsHeaderLen + 4,
			wantDone: false,
		},
		{
			name:     "root terminator",
			raw:      append(bytes.Clone(hdr), 0),
			offset:   dnsHeaderLen,
			wantOff:  dnsHeaderLen + 1,
			wantDone: true,
		},
		{
			name:     "root terminator at exact 255-octet boundary",
			raw:      append(make([]byte, dnsHeaderLen+maxWireNameLen-1), 0),
			offset:   dnsHeaderLen + maxWireNameLen - 1,
			wantOff:  dnsHeaderLen + maxWireNameLen,
			wantDone: true,
		},
		{
			name:    "root terminator past 255-octet boundary",
			raw:     append(make([]byte, dnsHeaderLen+maxWireNameLen), 0),
			offset:  dnsHeaderLen + maxWireNameLen,
			wantErr: true,
		},
		{
			name:    "offset at end of slice",
			raw:     bytes.Clone(hdr),
			offset:  dnsHeaderLen,
			wantErr: true,
		},
		{
			name:    "indirect reference (0xC0)",
			raw:     append(bytes.Clone(hdr), 0xc0, 0x00),
			offset:  dnsHeaderLen,
			wantErr: true,
		},
		{
			name:    "reserved prefix (0x40)",
			raw:     append(bytes.Clone(hdr), 0x41, 'a', 0),
			offset:  dnsHeaderLen,
			wantErr: true,
		},
		{
			name:    "reserved prefix (0x80)",
			raw:     append(bytes.Clone(hdr), 0x81, 'a', 0),
			offset:  dnsHeaderLen,
			wantErr: true,
		},
		{
			name:    "truncated label bytes",
			raw:     append(bytes.Clone(hdr), 5, 'a', 'b'),
			offset:  dnsHeaderLen,
			wantErr: true,
		},
		{
			name:    "label extends past 255-octet wire limit",
			raw:     append(make([]byte, dnsHeaderLen+maxWireNameLen-2), 2, 'a', 'b', 0),
			offset:  dnsHeaderLen + maxWireNameLen - 2,
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			gotOff, gotDone, err := checkQueryLabel(tc.raw, tc.offset)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("checkQueryLabel() error = nil, want non-nil (off=%d, done=%v)", gotOff, gotDone)
				}
				return
			}
			if err != nil {
				t.Fatalf("checkQueryLabel() unexpected error: %v", err)
			}
			if gotOff != tc.wantOff || gotDone != tc.wantDone {
				t.Errorf("checkQueryLabel() = (%d, %v), want (%d, %v)", gotOff, gotDone, tc.wantOff, tc.wantDone)
			}
		})
	}
}

func TestParseQuery(t *testing.T) {
	nsidOpt := []byte{
		0x00, 0x03, // Code=3 (NSID)
		0x00, 0x00, // Length=0
	}
	cookieOpt := []byte{
		0x00, 0x0a, // Code=10 (COOKIE)
		0x00, 0x08, // Length=8
		1, 2, 3, 4, 5, 6, 7, 8,
	}

	// Build a valid query with the given label lengths to test the 255-octet
	// wire QNAME boundary (RFC 1035 section 2.3.4).
	queryWithLabelLens := func(lens ...int) []byte {
		msg := []byte{
			0x12, 0x34, 0x01, 0x00,
			0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
		}
		for _, n := range lens {
			msg = append(msg, byte(n))
			msg = append(msg, bytes.Repeat([]byte{'a'}, n)...)
		}
		return append(msg, 0x00, 0x00, 0x01, 0x00, 0x01)
	}

	tests := []struct {
		name      string
		raw       []byte
		wantErr   bool
		wantQName string
		wantOpts  int
	}{
		{
			name:      "valid uncompressed query",
			raw:       validQueryWire(),
			wantQName: "example.com.",
		},
		{
			name: "valid root query",
			raw: []byte{
				0x12, 0x34, 0x01, 0x00,
				0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
				0x00,       // root QNAME
				0x00, 0x02, // QTYPE=NS
				0x00, 0x01, // QCLASS=IN
			},
			wantQName: ".",
		},
		{
			name: "valid max wire QNAME length (255 octets)",
			// 4 labels: (1+63)*3 + (1+61) + 1(root) = 255 wire octets.
			raw: queryWithLabelLens(63, 63, 63, 61),
		},
		{
			name: "QNAME exceeds max wire length (256 octets)",
			// 4 labels: (1+63)*3 + (1+62) + 1(root) = 256 wire octets.
			raw:     queryWithLabelLens(63, 63, 63, 62),
			wantErr: true,
		},
		{
			name:      "valid query with empty OPT",
			raw:       validQueryWire(func(b []byte) []byte { return appendOPTWire(b, nil) }),
			wantQName: "example.com.",
			wantOpts:  0,
		},
		{
			name:      "valid query with zero-length OPT option",
			raw:       validQueryWire(func(b []byte) []byte { return appendOPTWire(b, nsidOpt) }),
			wantQName: "example.com.",
			wantOpts:  1,
		},
		{
			name: "valid query with multiple OPT options",
			raw: validQueryWire(func(b []byte) []byte {
				return appendOPTWire(b, append(bytes.Clone(nsidOpt), cookieOpt...))
			}),
			wantQName: "example.com.",
			wantOpts:  2,
		},
		{
			name:    "short packet",
			raw:     make([]byte, 11),
			wantErr: true,
		},
		{
			name: "response packet (QR == 1)",
			raw: validQueryWire(func(b []byte) []byte {
				b[2] |= 0x80
				return b
			}),
			wantErr: true,
		},
		{
			name: "non-zero OpCode",
			raw: validQueryWire(func(b []byte) []byte {
				b[2] |= 0x08 // OpCode = 1 (IQUERY)
				return b
			}),
			wantErr: true,
		},
		{
			name: "QDCOUNT 0",
			raw: validQueryWire(func(b []byte) []byte {
				binary.BigEndian.PutUint16(b[4:6], 0)
				return b[:12]
			}),
			wantErr: true,
		},
		{
			name: "QDCOUNT 2",
			raw: validQueryWire(func(b []byte) []byte {
				binary.BigEndian.PutUint16(b[4:6], 2)
				return append(b, b[12:]...)
			}),
			wantErr: true,
		},
		{
			name: "non-zero ANCOUNT",
			raw: validQueryWire(func(b []byte) []byte {
				binary.BigEndian.PutUint16(b[6:8], 1)
				return b
			}),
			wantErr: true,
		},
		{
			name: "non-zero NSCOUNT",
			raw: validQueryWire(func(b []byte) []byte {
				binary.BigEndian.PutUint16(b[8:10], 1)
				return b
			}),
			wantErr: true,
		},
		{
			name: "ARCOUNT 2",
			raw: validQueryWire(func(b []byte) []byte {
				b = appendOPTWire(b, nil)
				b = append(b, b[len(b)-11:]...)
				binary.BigEndian.PutUint16(b[10:12], 2)
				return b
			}),
			wantErr: true,
		},
		{
			name: "compressed QNAME pointer to header",
			raw: []byte{
				0x00, 0x00, 0x01, 0x00,
				0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
				7, 'e', 'x', 'a', 'm', 'p', 'l', 'e',
				0xc0, 0x00,
				0x00, 0x01, 0x00, 0x01,
			},
			wantErr: true,
		},
		{
			name: "reserved label prefix 0x40",
			raw: []byte{
				0x12, 0x34, 0x01, 0x00,
				0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
				0x41, 'a', 0x00,
				0x00, 0x01, 0x00, 0x01,
			},
			wantErr: true,
		},
		{
			name: "reserved label prefix 0x80",
			raw: []byte{
				0x12, 0x34, 0x01, 0x00,
				0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
				0x81, 'a', 0x00,
				0x00, 0x01, 0x00, 0x01,
			},
			wantErr: true,
		},
		{
			name: "label containing embedded dot",
			raw: []byte{
				0x12, 0x34, 0x01, 0x00,
				0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
				3, 'a', '.', 'b', 0x00,
				0x00, 0x01, 0x00, 0x01,
			},
			wantErr: true,
		},
		{
			name: "unterminated QNAME (missing root byte)",
			raw: []byte{
				0x12, 0x34, 0x01, 0x00,
				0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
				3, 'c', 'o', 'm',
			},
			wantErr: true,
		},
		{
			name: "truncated QNAME label",
			raw: []byte{
				0x12, 0x34, 0x01, 0x00,
				0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
				10, 'a', 'b',
			},
			wantErr: true,
		},
		{
			name:    "truncated QTYPE/QCLASS",
			raw:     validQueryWire(func(b []byte) []byte { return b[:len(b)-1] }),
			wantErr: true,
		},
		{
			name:    "trailing byte after question",
			raw:     validQueryWire(func(b []byte) []byte { return append(b, 0x00) }),
			wantErr: true,
		},
		{
			name: "compressed OPT owner name",
			raw: validQueryWire(func(b []byte) []byte {
				binary.BigEndian.PutUint16(b[10:12], 1)
				return append(b,
					0xc0, 0x18, // pointer to root byte of QNAME
					0x00, 0x29, // TYPE=OPT
					0x04, 0xd0,
					0x00, 0x00, 0x00, 0x00,
					0x00, 0x00,
				)
			}),
			wantErr: true,
		},
		{
			name: "non-OPT additional record",
			raw: validQueryWire(func(b []byte) []byte {
				binary.BigEndian.PutUint16(b[10:12], 1)
				return append(b,
					0x00,
					0x00, 0x01, // TYPE=A
					0x00, 0x01, // CLASS=IN
					0x00, 0x00, 0x00, 0x3c,
					0x00, 0x04,
					127, 0, 0, 1,
				)
			}),
			wantErr: true,
		},
		{
			name: "truncated OPT header",
			raw: validQueryWire(func(b []byte) []byte {
				b = appendOPTWire(b, nil)
				return b[:len(b)-1]
			}),
			wantErr: true,
		},
		{
			name: "trailing byte after OPT",
			raw: validQueryWire(func(b []byte) []byte {
				return append(appendOPTWire(b, nil), 0x00)
			}),
			wantErr: true,
		},
		{
			name: "OPT RDLENGTH exceeds packet length",
			raw: validQueryWire(func(b []byte) []byte {
				b = appendOPTWire(b, cookieOpt)
				return b[:len(b)-1]
			}),
			wantErr: true,
		},
		{
			name: "OPT option truncated header",
			raw: validQueryWire(func(b []byte) []byte {
				return appendOPTWire(b, []byte{0x00, 0x0a})
			}),
			wantErr: true,
		},
		{
			name: "OPT option length exceeds RDLENGTH",
			raw: validQueryWire(func(b []byte) []byte {
				return appendOPTWire(b, []byte{0x00, 0x0a, 0x00, 0x08, 1, 2})
			}),
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ParseQuery(tc.raw)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("ParseQuery() error = nil, want non-nil (got %+v)", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("ParseQuery() unexpected error: %v", err)
			}
			if tc.wantQName != "" && got.Question().Name.String() != tc.wantQName {
				t.Errorf("Question().Name = %q, want %q", got.Question().Name.String(), tc.wantQName)
			}

			// Fast path returns the retained slice without copying and must
			// match a full dnsmessage.Builder re-serialization byte-for-byte.
			wire := got.Wire()
			if &wire[0] != &tc.raw[0] {
				t.Error("Wire() allocated a new slice for an already well-formed query")
			}
			rebuilt := reserializeWithBuilder(t, tc.raw)
			if !bytes.Equal(wire, rebuilt) {
				t.Errorf("fast-path wire bytes differ from re-serialized query:\ngot:  %x\nwant: %x", wire, rebuilt)
			}

			if arCount(tc.raw) == 1 {
				_, optBody := parseOPTForTest(t, wire)
				if len(optBody.Options) != tc.wantOpts {
					t.Errorf("len(OPT.Options) = %d, want %d", len(optBody.Options), tc.wantOpts)
				}
			}
		})
	}
}

func TestQueryWire(t *testing.T) {
	q := dnsmessage.Question{
		Name:  dnsmessage.MustNewName("ExAmPlE.CoM."),
		Type:  dnsmessage.TypeAAAA,
		Class: dnsmessage.ClassINET,
	}
	wantCookie := []byte{1, 2, 3, 4, 5, 6, 7, 8}

	buildQuery := func(t *testing.T, id uint16, byte2, byte3 byte, withOPT bool) []byte {
		t.Helper()
		b := dnsmessage.NewBuilder(nil, dnsmessage.Header{ID: id})
		if err := b.StartQuestions(); err != nil {
			t.Fatal(err)
		}
		if err := b.Question(q); err != nil {
			t.Fatal(err)
		}
		if withOPT {
			var optHdr dnsmessage.ResourceHeader
			if err := optHdr.SetEDNS0(1232, dnsmessage.RCodeSuccess, true); err != nil {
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
		}
		pkt, err := b.Finish()
		if err != nil {
			t.Fatal(err)
		}
		pkt[2] = byte2
		pkt[3] = byte3
		return pkt
	}

	t.Run("header flags", func(t *testing.T) {
		tests := []struct {
			name         string
			byte2        byte
			byte3        byte
			wantZeroCopy bool
			wantByte2    byte
			wantByte3    byte
		}{
			{
				name:         "none",
				byte2:        0x00,
				byte3:        0x00,
				wantZeroCopy: true,
				wantByte2:    0x00,
				wantByte3:    0x00,
			},
			{
				name:         "RD allowed",
				byte2:        0x01,
				byte3:        0x00,
				wantZeroCopy: true,
				wantByte2:    0x01,
				wantByte3:    0x00,
			},
			{
				name:         "AD allowed",
				byte2:        0x00,
				byte3:        0x20,
				wantZeroCopy: true,
				wantByte2:    0x00,
				wantByte3:    0x20,
			},
			{
				name:         "CD allowed",
				byte2:        0x00,
				byte3:        0x10,
				wantZeroCopy: true,
				wantByte2:    0x00,
				wantByte3:    0x10,
			},
			{
				name:         "RD+AD+CD allowed",
				byte2:        0x01,
				byte3:        0x30,
				wantZeroCopy: true,
				wantByte2:    0x01,
				wantByte3:    0x30,
			},
			{
				name:         "AA cleared",
				byte2:        0x04,
				byte3:        0x00,
				wantZeroCopy: false,
				wantByte2:    0x00,
				wantByte3:    0x00,
			},
			{
				name:         "TC cleared",
				byte2:        0x02,
				byte3:        0x00,
				wantZeroCopy: false,
				wantByte2:    0x00,
				wantByte3:    0x00,
			},
			{
				name:         "RA cleared",
				byte2:        0x00,
				byte3:        0x80,
				wantZeroCopy: false,
				wantByte2:    0x00,
				wantByte3:    0x00,
			},
			{
				name:         "Z cleared",
				byte2:        0x00,
				byte3:        0x40,
				wantZeroCopy: false,
				wantByte2:    0x00,
				wantByte3:    0x00,
			},
			{
				name:         "RCode 1 cleared",
				byte2:        0x00,
				byte3:        0x01,
				wantZeroCopy: false,
				wantByte2:    0x00,
				wantByte3:    0x00,
			},
			{
				name:         "RCode 0xf cleared",
				byte2:        0x00,
				byte3:        0x0f,
				wantZeroCopy: false,
				wantByte2:    0x00,
				wantByte3:    0x00,
			},
			{
				name:         "all disallowed bits cleared while preserving RD+AD+CD",
				byte2:        0x07, // AA|TC|RD
				byte3:        0xff, // RA|Z|AD|CD|RCode(0xf)
				wantZeroCopy: false,
				wantByte2:    0x01,
				wantByte3:    0x30,
			},
		}

		for _, withOPT := range []bool{false, true} {
			optLabel := "no-OPT"
			if withOPT {
				optLabel = "with-OPT"
			}
			for _, tc := range tests {
				t.Run(optLabel+"/"+tc.name, func(t *testing.T) {
					raw := buildQuery(t, 0x4242, tc.byte2, tc.byte3, withOPT)
					origRaw := bytes.Clone(raw)

					parsed, err := ParseQuery(raw)
					if err != nil {
						t.Fatalf("ParseQuery() error = %v", err)
					}

					pkt := parsed.Wire()
					if tc.wantZeroCopy {
						if &pkt[0] != &raw[0] {
							t.Fatal("Wire() copied an already well-formed query")
						}
					} else {
						if &pkt[0] == &raw[0] {
							t.Fatal("Wire() reused raw slice for query with non-query header flags")
						}
						if !bytes.Equal(raw, origRaw) {
							t.Error("Wire() mutated caller input slice")
						}
					}

					if pkt[2] != tc.wantByte2 || pkt[3] != tc.wantByte3 {
						t.Errorf("Wire() header bytes 2..3 = %02x %02x, want %02x %02x", pkt[2], pkt[3], tc.wantByte2, tc.wantByte3)
					}
					if !hasCleanQueryFlags(pkt) {
						t.Errorf("Wire() header bytes 2..3 = %02x %02x, want clean query flags", pkt[2], pkt[3])
					}
					if want := reserializeWithBuilder(t, origRaw); !bytes.Equal(pkt, want) {
						t.Errorf("Wire() bytes differ from dnsmessage.Builder:\ngot:  %x\nwant: %x", pkt, want)
					}
				})
			}
		}
	})

	t.Run("txn ID rewrite preserves question and EDNS0 OPT", func(t *testing.T) {
		for _, tc := range []struct {
			name  string
			byte2 byte
			byte3 byte
		}{
			{name: "well-formed", byte2: 0x01, byte3: 0x30},
			{name: "dirty-flags", byte2: 0x07, byte3: 0xff},
		} {
			t.Run(tc.name, func(t *testing.T) {
				raw := buildQuery(t, 0x4242, tc.byte2, tc.byte3, true)
				parsed, err := ParseQuery(raw)
				if err != nil {
					t.Fatalf("ParseQuery() error = %v", err)
				}
				pkt := parsed.Wire()

				// Rewriting bytes 0..1 to a compression-pointer value must leave
				// the parsed question and EDNS0 OPT unchanged.
				SetTxnID(pkt, 0xc02a)

				reparsed, err := ParseQuery(pkt)
				if err != nil {
					t.Fatalf("ParseQuery() after SetTxnID error = %v", err)
				}
				if reparsed.Question() != q {
					t.Errorf("question = %+v, want %+v", reparsed.Question(), q)
				}

				var p dnsmessage.Parser
				hdr, err := p.Start(pkt)
				if err != nil {
					t.Fatalf("p.Start() error = %v", err)
				}
				wantHdr := dnsmessage.Header{
					ID:               0xc02a,
					RecursionDesired: true,
					AuthenticData:    true,
					CheckingDisabled: true,
				}
				if hdr != wantHdr {
					t.Errorf("header = %+v, want %+v", hdr, wantHdr)
				}

				optHdr, optBody := parseOPTForTest(t, pkt)
				if optHdr.Name.String() != "." || optHdr.Type != dnsmessage.TypeOPT {
					t.Errorf("OPT header name/type = %v %v, want . TypeOPT", optHdr.Name, optHdr.Type)
				}
				if optHdr.Class != 1232 || !optHdr.DNSSECAllowed() {
					t.Errorf("OPT class=%d DO=%v, want 1232 true", optHdr.Class, optHdr.DNSSECAllowed())
				}
				if len(optBody.Options) != 1 || optBody.Options[0].Code != 10 || !bytes.Equal(optBody.Options[0].Data, wantCookie) {
					t.Errorf("OPT options = %+v, want cookie %x", optBody.Options, wantCookie)
				}
			})
		}
	})

	t.Run("zero-value query returns nil", func(t *testing.T) {
		if got := (Query{}).Wire(); got != nil {
			t.Errorf("Query{}.Wire() = %x, want nil", got)
		}
	})
}

func TestErrorPacket(t *testing.T) {
	validQ := dnsmessage.Question{
		Name:  dnsmessage.MustNewName("example.com."),
		Type:  dnsmessage.TypeA,
		Class: dnsmessage.ClassINET,
	}

	t.Run("with valid question", func(t *testing.T) {
		reqHdr := dnsmessage.Header{
			ID:               0xabcd,
			OpCode:           0,
			RecursionDesired: true,
		}
		pkt := ErrorPacket(reqHdr, dnsmessage.RCodeRefused, &validQ)

		var p dnsmessage.Parser
		gotHdr, err := p.Start(pkt)
		if err != nil {
			t.Fatalf("p.Start() unexpected error: %v", err)
		}
		if gotHdr.ID != reqHdr.ID {
			t.Errorf("ID = %#x, want %#x", gotHdr.ID, reqHdr.ID)
		}
		if !gotHdr.Response {
			t.Error("Response = false, want true")
		}
		if gotHdr.OpCode != reqHdr.OpCode {
			t.Errorf("OpCode = %v, want %v", gotHdr.OpCode, reqHdr.OpCode)
		}
		if !gotHdr.RecursionDesired {
			t.Error("RecursionDesired = false, want true")
		}
		if !gotHdr.RecursionAvailable {
			t.Error("RecursionAvailable = false, want true")
		}
		if gotHdr.RCode != dnsmessage.RCodeRefused {
			t.Errorf("RCode = %v, want %v", gotHdr.RCode, dnsmessage.RCodeRefused)
		}

		questions, err := p.AllQuestions()
		if err != nil {
			t.Fatalf("p.AllQuestions() unexpected error: %v", err)
		}
		if len(questions) != 1 || questions[0] != validQ {
			t.Errorf("questions = %+v, want [%+v]", questions, validQ)
		}
	})

	t.Run("with nil question", func(t *testing.T) {
		reqHdr := dnsmessage.Header{
			ID:               0x1234,
			OpCode:           1,
			RecursionDesired: false,
		}
		pkt := ErrorPacket(reqHdr, dnsmessage.RCodeNotImplemented, nil)

		var p dnsmessage.Parser
		gotHdr, err := p.Start(pkt)
		if err != nil {
			t.Fatalf("p.Start() unexpected error: %v", err)
		}
		if gotHdr.ID != reqHdr.ID {
			t.Errorf("ID = %#x, want %#x", gotHdr.ID, reqHdr.ID)
		}
		if !gotHdr.Response {
			t.Error("Response = false, want true")
		}
		if gotHdr.OpCode != reqHdr.OpCode {
			t.Errorf("OpCode = %v, want %v", gotHdr.OpCode, reqHdr.OpCode)
		}
		if gotHdr.RecursionDesired {
			t.Error("RecursionDesired = true, want false")
		}
		if !gotHdr.RecursionAvailable {
			t.Error("RecursionAvailable = false, want true")
		}
		if gotHdr.RCode != dnsmessage.RCodeNotImplemented {
			t.Errorf("RCode = %v, want %v", gotHdr.RCode, dnsmessage.RCodeNotImplemented)
		}

		questions, err := p.AllQuestions()
		if err != nil {
			t.Fatalf("p.AllQuestions() unexpected error: %v", err)
		}
		if len(questions) != 0 {
			t.Errorf("len(questions) = %d, want 0", len(questions))
		}
	})

	t.Run("with unencodable question falls back to empty question section", func(t *testing.T) {
		// Zero-value Name (Length == 0, non-canonical) causes Builder.Question to fail,
		// but Builder.Finish still succeeds with 0 questions.
		badQ := dnsmessage.Question{
			Type:  dnsmessage.TypeA,
			Class: dnsmessage.ClassINET,
		}
		reqHdr := dnsmessage.Header{
			ID:               0x4321,
			RecursionDesired: true,
		}
		pkt := ErrorPacket(reqHdr, dnsmessage.RCodeFormatError, &badQ)

		var p dnsmessage.Parser
		gotHdr, err := p.Start(pkt)
		if err != nil {
			t.Fatalf("p.Start() unexpected error: %v", err)
		}
		if gotHdr.ID != reqHdr.ID {
			t.Errorf("ID = %#x, want %#x", gotHdr.ID, reqHdr.ID)
		}
		if gotHdr.RCode != dnsmessage.RCodeFormatError {
			t.Errorf("RCode = %v, want %v", gotHdr.RCode, dnsmessage.RCodeFormatError)
		}
		if qd := QDCount(pkt); qd != 0 {
			t.Errorf("QDCount = %d, want 0", qd)
		}
	})
}

func TestNXDomainPacket(t *testing.T) {
	q := dnsmessage.Question{
		Name:  dnsmessage.MustNewName("blocked.example.com."),
		Type:  dnsmessage.TypeA,
		Class: dnsmessage.ClassINET,
	}
	reqHdr := dnsmessage.Header{ID: 0xabcd, RecursionDesired: true}
	pkt := NXDomainPacket(reqHdr, q)

	var p dnsmessage.Parser
	gotHdr, err := p.Start(pkt)
	if err != nil {
		t.Fatalf("p.Start() unexpected error: %v", err)
	}
	if gotHdr.ID != reqHdr.ID {
		t.Errorf("ID = %#x, want %#x", gotHdr.ID, reqHdr.ID)
	}
	if !gotHdr.Response || !gotHdr.RecursionDesired || !gotHdr.RecursionAvailable {
		t.Errorf("header = %+v, want QR, RD, and RA set", gotHdr)
	}
	if gotHdr.RCode != dnsmessage.RCodeNameError {
		t.Errorf("RCode = %v, want %v", gotHdr.RCode, dnsmessage.RCodeNameError)
	}
	questions, err := p.AllQuestions()
	if err != nil {
		t.Fatalf("p.AllQuestions() unexpected error: %v", err)
	}
	if len(questions) != 1 || questions[0] != q {
		t.Errorf("questions = %+v, want [%+v]", questions, q)
	}
	answers, err := p.AllAnswers()
	if err != nil {
		t.Fatalf("p.AllAnswers() unexpected error: %v", err)
	}
	if len(answers) != 0 {
		t.Errorf("answers = %+v, want none", answers)
	}

	// The SOA record's TTL and MINIMUM bound how long a resolver may cache the
	// negative answer (RFC 2308 section 5); both must be 0.
	authorities, err := p.AllAuthorities()
	if err != nil {
		t.Fatalf("p.AllAuthorities() unexpected error: %v", err)
	}
	if len(authorities) != 1 {
		t.Fatalf("authorities = %+v, want one SOA record", authorities)
	}
	soaHdr := authorities[0].Header
	soa, ok := authorities[0].Body.(*dnsmessage.SOAResource)
	if !ok {
		t.Fatalf("authority record = %T, want *dnsmessage.SOAResource", authorities[0].Body)
	}
	if soaHdr.Name.String() != "." || soaHdr.Class != dnsmessage.ClassINET {
		t.Errorf("SOA owner/class = %v %v, want . ClassINET", soaHdr.Name, soaHdr.Class)
	}
	if soaHdr.TTL != 0 {
		t.Errorf("SOA TTL = %d, want 0", soaHdr.TTL)
	}
	if soa.MinTTL != 0 {
		t.Errorf("SOA MINIMUM = %d, want 0", soa.MinTTL)
	}
}

func TestNXDomainPacketUnencodableQuestion(t *testing.T) {
	// A zero-value Name cannot be encoded; the reply is still NXDOMAIN.
	badQ := dnsmessage.Question{Type: dnsmessage.TypeA, Class: dnsmessage.ClassINET}
	reqHdr := dnsmessage.Header{ID: 0x4321}
	pkt := NXDomainPacket(reqHdr, badQ)

	var p dnsmessage.Parser
	gotHdr, err := p.Start(pkt)
	if err != nil {
		t.Fatalf("p.Start() unexpected error: %v", err)
	}
	if gotHdr.ID != reqHdr.ID {
		t.Errorf("ID = %#x, want %#x", gotHdr.ID, reqHdr.ID)
	}
	if gotHdr.RCode != dnsmessage.RCodeNameError {
		t.Errorf("RCode = %v, want %v", gotHdr.RCode, dnsmessage.RCodeNameError)
	}
}

func TestAddressPacket(t *testing.T) {
	longName := strings.Repeat(strings.Repeat("a", 63)+".", 3) + strings.Repeat("b", 61) + "."
	addr4 := netip.MustParseAddr("198.18.0.5")
	addr6 := netip.MustParseAddr("2001:2::5")
	tests := []struct {
		name  string
		qname string
		qtype dnsmessage.Type
		addr  netip.Addr
	}{
		{name: "IPv4 short name", qname: "db.example.com.", qtype: dnsmessage.TypeA, addr: addr4},
		// Resolvers that randomize the case of a query expect it back as sent.
		{name: "IPv4 mixed case name", qname: "Db.ExAmPlE.cOm.", qtype: dnsmessage.TypeA, addr: addr4},
		{name: "IPv4 longest name", qname: longName, qtype: dnsmessage.TypeA, addr: addr4},
		{name: "IPv6 short name", qname: "db.example.com.", qtype: dnsmessage.TypeAAAA, addr: addr6},
		{name: "IPv6 longest name", qname: longName, qtype: dnsmessage.TypeAAAA, addr: addr6},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			q := dnsmessage.Question{Name: dnsmessage.MustNewName(tc.qname), Type: tc.qtype, Class: dnsmessage.ClassINET}
			// The header of an upstream response the answer replaces.
			hdr := dnsmessage.Header{ID: 0xabcd, Response: true, RecursionDesired: true, Authoritative: true, AuthenticData: true, Truncated: true}
			pkt := AddressPacket(hdr, q, tc.addr, 30)

			if len(pkt) > 512 {
				t.Errorf("response is %d bytes, want at most 512", len(pkt))
			}
			var p dnsmessage.Parser
			gotHdr, err := p.Start(pkt)
			if err != nil {
				t.Fatalf("p.Start() unexpected error: %v", err)
			}
			wantHdr := dnsmessage.Header{ID: 0xabcd, Response: true, RecursionDesired: true, RecursionAvailable: true}
			if gotHdr != wantHdr {
				t.Errorf("header = %+v, want %+v", gotHdr, wantHdr)
			}
			questions, err := p.AllQuestions()
			if err != nil {
				t.Fatalf("p.AllQuestions() unexpected error: %v", err)
			}
			if len(questions) != 1 || questions[0] != q {
				t.Errorf("questions = %+v, want [%+v]", questions, q)
			}
			answers, err := p.AllAnswers()
			if err != nil {
				t.Fatalf("p.AllAnswers() unexpected error: %v", err)
			}
			if len(answers) != 1 {
				t.Fatalf("answers = %+v, want one address record", answers)
			}
			if tc.addr.Is4() {
				wantAnswerHdr := dnsmessage.ResourceHeader{Name: q.Name, Type: dnsmessage.TypeA, Class: dnsmessage.ClassINET, TTL: 30, Length: 4}
				if answers[0].Header != wantAnswerHdr {
					t.Errorf("answer header = %+v, want %+v", answers[0].Header, wantAnswerHdr)
				}
				if a, ok := answers[0].Body.(*dnsmessage.AResource); !ok || a.A != tc.addr.As4() {
					t.Errorf("answer = %+v, want the A record %v", answers[0].Body, tc.addr)
				}
			} else {
				wantAnswerHdr := dnsmessage.ResourceHeader{Name: q.Name, Type: dnsmessage.TypeAAAA, Class: dnsmessage.ClassINET, TTL: 30, Length: 16}
				if answers[0].Header != wantAnswerHdr {
					t.Errorf("answer header = %+v, want %+v", answers[0].Header, wantAnswerHdr)
				}
				if aaaa, ok := answers[0].Body.(*dnsmessage.AAAAResource); !ok || aaaa.AAAA != tc.addr.As16() {
					t.Errorf("answer = %+v, want the AAAA record %v", answers[0].Body, tc.addr)
				}
			}
			authorities, err := p.AllAuthorities()
			if err != nil {
				t.Fatalf("p.AllAuthorities() unexpected error: %v", err)
			}
			additionals, err := p.AllAdditionals()
			if err != nil {
				t.Fatalf("p.AllAdditionals() unexpected error: %v", err)
			}
			if len(authorities) != 0 || len(additionals) != 0 {
				t.Errorf("authorities = %+v, additionals = %+v, want none", authorities, additionals)
			}
		})
	}
}

func TestAddressPacketUnencodableQuestion(t *testing.T) {
	// A zero-value Name, invalid address, or mismatched family cannot be
	// encoded; reply SERVFAIL.
	badQ := dnsmessage.Question{Type: dnsmessage.TypeA, Class: dnsmessage.ClassINET}
	goodA := dnsmessage.Question{Name: dnsmessage.MustNewName("db.example.com."), Type: dnsmessage.TypeA, Class: dnsmessage.ClassINET}
	goodAAAA := dnsmessage.Question{Name: dnsmessage.MustNewName("db.example.com."), Type: dnsmessage.TypeAAAA, Class: dnsmessage.ClassINET}
	for _, tc := range []struct {
		name string
		q    dnsmessage.Question
		addr netip.Addr
	}{
		{name: "unencodable question", q: badQ, addr: netip.MustParseAddr("198.18.0.5")},
		{name: "invalid address", q: goodA, addr: netip.Addr{}},
		{name: "IPv6 address for A question", q: goodA, addr: netip.MustParseAddr("2001:2::5")},
		{name: "IPv4 address for AAAA question", q: goodAAAA, addr: netip.MustParseAddr("198.18.0.5")},
		{name: "IPv4-mapped address for AAAA question", q: goodAAAA, addr: netip.MustParseAddr("::ffff:198.18.0.5")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pkt := AddressPacket(dnsmessage.Header{ID: 0x4321}, tc.q, tc.addr, 30)
			var p dnsmessage.Parser
			gotHdr, err := p.Start(pkt)
			if err != nil {
				t.Fatalf("p.Start() unexpected error: %v", err)
			}
			if gotHdr.ID != 0x4321 || gotHdr.RCode != dnsmessage.RCodeServerFailure {
				t.Errorf("header = %+v, want ID 0x4321 and SERVFAIL", gotHdr)
			}
		})
	}
}
