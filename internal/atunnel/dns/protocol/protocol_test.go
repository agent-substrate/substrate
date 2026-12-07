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
			if tc.wantQName != "" && got.Question.Name.String() != tc.wantQName {
				t.Errorf("Question.Name = %q, want %q", got.Question.Name.String(), tc.wantQName)
			}
			if binary.BigEndian.Uint16(tc.raw[10:12]) == 1 {
				if got.OPT == nil {
					t.Fatal("OPT = nil, want non-nil")
				}
				if len(got.OPT.Body.Options) != tc.wantOpts {
					t.Errorf("len(OPT.Options) = %d, want %d", len(got.OPT.Body.Options), tc.wantOpts)
				}
			} else if got.OPT != nil {
				t.Errorf("OPT = %+v, want nil", got.OPT)
			}
		})
	}
}

func TestQueryPacket(t *testing.T) {
	q := dnsmessage.Question{
		Name:  dnsmessage.MustNewName("ExAmPlE.CoM."),
		Type:  dnsmessage.TypeAAAA,
		Class: dnsmessage.ClassINET,
	}

	t.Run("sanitizes header and preserves query flags and question case", func(t *testing.T) {
		inHdr := dnsmessage.Header{
			ID:                 0x4242,
			Response:           true,
			OpCode:             2,
			Authoritative:      true,
			Truncated:          true,
			RecursionDesired:   true,
			RecursionAvailable: true,
			AuthenticData:      true,
			CheckingDisabled:   true,
			RCode:              dnsmessage.RCodeServerFailure,
		}

		pkt, err := QueryPacket(Query{Header: inHdr, Question: q})
		if err != nil {
			t.Fatalf("QueryPacket() error = %v", err)
		}

		// Rewriting bytes 0..1 to a compression-pointer value must leave the
		// parsed question unchanged.
		SetTxnID(pkt, 0xc02a)

		got, err := ParseQuery(pkt)
		if err != nil {
			t.Fatalf("ParseQuery() error = %v", err)
		}
		wantHdr := dnsmessage.Header{
			ID:               0xc02a,
			RecursionDesired: true,
			AuthenticData:    true,
			CheckingDisabled: true,
		}
		if got.Header != wantHdr {
			t.Errorf("header = %+v, want %+v", got.Header, wantHdr)
		}
		if got.Question != q {
			t.Errorf("question = %+v, want %+v", got.Question, q)
		}
		if got.OPT != nil {
			t.Errorf("OPT = %+v, want nil", got.OPT)
		}
	})

	t.Run("preserves EDNS0 OPT header and options", func(t *testing.T) {
		var optHdr dnsmessage.ResourceHeader
		if err := optHdr.SetEDNS0(1232, dnsmessage.RCodeSuccess, true); err != nil {
			t.Fatalf("SetEDNS0() error = %v", err)
		}
		wantCookie := []byte{1, 2, 3, 4, 5, 6, 7, 8}
		opt := &OPT{
			Header: optHdr,
			Body: dnsmessage.OPTResource{
				Options: []dnsmessage.Option{{Code: 10, Data: wantCookie}},
			},
		}

		pkt, err := QueryPacket(Query{
			Header:   dnsmessage.Header{ID: 0x1234, RecursionDesired: true},
			Question: q,
			OPT:      opt,
		})
		if err != nil {
			t.Fatalf("QueryPacket() error = %v", err)
		}

		got, err := ParseQuery(pkt)
		if err != nil {
			t.Fatalf("ParseQuery() error = %v", err)
		}
		if got.OPT == nil {
			t.Fatal("OPT = nil, want non-nil")
		}
		if got.OPT.Header.Name.String() != "." || got.OPT.Header.Type != dnsmessage.TypeOPT {
			t.Errorf("OPT header name/type = %v %v, want . TypeOPT", got.OPT.Header.Name, got.OPT.Header.Type)
		}
		if got.OPT.Header.Class != 1232 || !got.OPT.Header.DNSSECAllowed() {
			t.Errorf("OPT class=%d DO=%v, want 1232 true", got.OPT.Header.Class, got.OPT.Header.DNSSECAllowed())
		}
		if len(got.OPT.Body.Options) != 1 || got.OPT.Body.Options[0].Code != 10 || !bytes.Equal(got.OPT.Body.Options[0].Data, wantCookie) {
			t.Errorf("OPT options = %+v, want cookie %x", got.OPT.Body.Options, wantCookie)
		}
	})

	t.Run("rejects unencodable question", func(t *testing.T) {
		badQ := dnsmessage.Question{Type: dnsmessage.TypeA, Class: dnsmessage.ClassINET}
		if _, err := QueryPacket(Query{Header: dnsmessage.Header{ID: 0x1234}, Question: badQ}); err == nil {
			t.Error("QueryPacket() error = nil, want non-nil for empty QNAME")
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
