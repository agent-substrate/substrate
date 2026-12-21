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

package main

import (
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	"golang.org/x/net/dns/dnsmessage"

	"go.ate.dev/substrate/internal/atunnel/dns/protocol"
)

func TestDNSQueryURL(t *testing.T) {
	target, err := dnsQueryURL("gateway.example:443", "name.example.")
	if err != nil {
		t.Fatalf("dnsQueryURL() error = %v", err)
	}
	u, err := url.Parse(target)
	if err != nil {
		t.Fatalf("url.Parse(%q) error = %v", target, err)
	}
	if u.Host != "gateway.example:443" || u.Path != protocol.DoHPath {
		t.Errorf("dnsQueryURL() = %q, want host gateway.example:443 and path %s", target, protocol.DoHPath)
	}
	query, err := base64.RawURLEncoding.DecodeString(u.Query().Get(protocol.DoHQueryParam))
	if err != nil {
		t.Fatalf("query parameter is not unpadded base64url: %v", err)
	}
	var p dnsmessage.Parser
	header, err := p.Start(query)
	if err != nil {
		t.Fatalf("query does not parse: %v", err)
	}
	question, err := p.Question()
	if err != nil {
		t.Fatalf("query has no question: %v", err)
	}
	if header.ID != 0 || question.Name.String() != "name.example." || question.Type != dnsmessage.TypeA {
		t.Errorf("query = ID %d, %s %s; want ID 0, name.example. A", header.ID, question.Name, question.Type)
	}

	if _, err := dnsQueryURL("gateway.example:443", "name.example"); err == nil {
		t.Error("dnsQueryURL() accepted a name without a trailing dot")
	}
}

func TestExchangeReportsStatusAndRCode(t *testing.T) {
	answer := func(rcode dnsmessage.RCode) []byte {
		b := dnsmessage.NewBuilder(nil, dnsmessage.Header{Response: true, RCode: rcode})
		if err := b.StartQuestions(); err != nil {
			t.Fatal(err)
		}
		question := dnsmessage.Question{Name: dnsmessage.MustNewName("name.example."), Type: dnsmessage.TypeA, Class: dnsmessage.ClassINET}
		if err := b.Question(question); err != nil {
			t.Fatal(err)
		}
		msg, err := b.Finish()
		if err != nil {
			t.Fatal(err)
		}
		return msg
	}
	tests := []struct {
		name      string
		status    int
		body      []byte
		wantRCode string
	}{
		{name: "blocked name", status: http.StatusOK, body: answer(dnsmessage.RCodeNameError), wantRCode: dnsmessage.RCodeNameError.String()},
		{name: "allowed name", status: http.StatusOK, body: answer(dnsmessage.RCodeSuccess), wantRCode: dnsmessage.RCodeSuccess.String()},
		{name: "not a DNS message", status: http.StatusOK, body: []byte("no"), wantRCode: "none"},
		{name: "refused request", status: http.StatusForbidden, body: answer(dnsmessage.RCodeSuccess), wantRCode: "none"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if got := r.Header.Get("Accept"); got != protocol.DoHMediaType {
					t.Errorf("Accept = %q, want %q", got, protocol.DoHMediaType)
				}
				w.WriteHeader(tc.status)
				_, _ = w.Write(tc.body)
			}))
			defer server.Close()

			status, rcode, err := exchange(t.Context(), server.Client(), server.URL)
			if err != nil {
				t.Fatalf("exchange() error = %v", err)
			}
			if status != tc.status || rcode != tc.wantRCode {
				t.Errorf("exchange() = %d, %q; want %d, %q", status, rcode, tc.status, tc.wantRCode)
			}
		})
	}
}
