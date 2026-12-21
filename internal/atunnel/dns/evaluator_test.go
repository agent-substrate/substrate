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
	"testing"

	"go.ate.dev/substrate/internal/proto/ateletpb"
)

func TestEvaluator(t *testing.T) {
	if (*evaluator)(nil).allowsHostname("example.com.") {
		t.Error("nil evaluator allowed a hostname")
	}
	if (*evaluator)(nil).fakesHostname("example.com.") {
		t.Error("nil evaluator faked a hostname")
	}

	tests := []struct {
		name    string
		policy  *ateletpb.EgressPolicy
		allowed []string
		blocked []string
		faked   []string
		notFake []string
	}{
		{
			name:    "nil policy",
			policy:  nil,
			blocked: []string{"example.com.", "api.example.com.", "."},
			notFake: []string{"example.com.", "api.example.com."},
		},
		{
			name:    "empty policy",
			policy:  &ateletpb.EgressPolicy{},
			blocked: []string{"example.com.", "api.example.com.", "."},
			notFake: []string{"example.com."},
		},
		{
			name:    "rule with no protocol",
			policy:  &ateletpb.EgressPolicy{Rules: []*ateletpb.EgressRule{{}}},
			blocked: []string{"example.com.", "api.example.com."},
			notFake: []string{"example.com."},
		},
		{
			name: "exact host across http, https, tls_passthrough, and tcp",
			policy: &ateletpb.EgressPolicy{Rules: []*ateletpb.EgressRule{
				{Http: &ateletpb.EgressDestinations{Hostnames: []string{"http.example.com"}}},
				{Https: &ateletpb.EgressDestinations{Hostnames: []string{"https.example.com"}}},
				{TlsPassthrough: &ateletpb.EgressDestinations{Hostnames: []string{"tls.example.com"}}},
				{Tcp: &ateletpb.EgressDestinations{Hostnames: []string{"tcp.example.com"}}},
			}},
			allowed: []string{
				"http.example.com.",
				"http.example.com",
				"HTTP.Example.COM.",
				"https.example.com.",
				"tls.example.com.",
				"tcp.example.com.",
				"TCP.Example.COM.",
			},
			blocked: []string{
				"example.com.",
				"sub.http.example.com.",
				"sub.tcp.example.com.",
				"other.example.com.",
				"http.example.com..",
				".",
				"",
			},
			faked: []string{
				"tcp.example.com.",
				"tcp.example.com",
				"TCP.Example.COM.",
			},
			notFake: []string{
				"http.example.com.",
				"https.example.com.",
				"tls.example.com.",
				"sub.tcp.example.com.",
				"other.example.com.",
			},
		},
		{
			// A name covered by both https and tcp must still be faked regardless
			// of rule order.
			name: "mixed https then tcp on the same name",
			policy: &ateletpb.EgressPolicy{Rules: []*ateletpb.EgressRule{
				{Https: &ateletpb.EgressDestinations{Hostnames: []string{"github.com", "*.example.com"}}},
				{Tcp: &ateletpb.EgressDestinations{Hostnames: []string{"github.com", "db.example.com"}}},
			}},
			allowed: []string{"github.com.", "db.example.com.", "api.example.com."},
			faked:   []string{"github.com.", "GITHUB.COM.", "db.example.com."},
			notFake: []string{"api.example.com.", "example.com."},
		},
		{
			name: "mixed tcp then https on the same name",
			policy: &ateletpb.EgressPolicy{Rules: []*ateletpb.EgressRule{
				{Tcp: &ateletpb.EgressDestinations{Hostnames: []string{"github.com", "db.example.com"}}},
				{Https: &ateletpb.EgressDestinations{Hostnames: []string{"github.com", "*.example.com"}}},
			}},
			allowed: []string{"github.com.", "db.example.com.", "api.example.com."},
			faked:   []string{"github.com.", "GITHUB.COM.", "db.example.com."},
			notFake: []string{"api.example.com.", "example.com."},
		},
		{
			name: "tcp wildcards are ignored",
			policy: &ateletpb.EgressPolicy{Rules: []*ateletpb.EgressRule{{
				Tcp: &ateletpb.EgressDestinations{Hostnames: []string{"*", "*.example.com", "db.example.com"}},
			}}},
			allowed: []string{"db.example.com."},
			blocked: []string{"api.example.com.", "other.org."},
			faked:   []string{"db.example.com."},
			notFake: []string{"api.example.com.", "other.org."},
		},
		{
			name: "leftmost-label wildcard",
			policy: &ateletpb.EgressPolicy{Rules: []*ateletpb.EgressRule{{
				Https: &ateletpb.EgressDestinations{Hostnames: []string{"*.example.com"}},
			}}},
			allowed: []string{
				"api.example.com.",
				"API.Example.COM.",
				"a-b.example.com.",
				"1.example.com.",
			},
			blocked: []string{
				"example.com.",
				"a.b.example.com.",
				"notexample.com.",
				".example.com.",
				"_dmarc.example.com.",
				"-bad.example.com.",
			},
			notFake: []string{"api.example.com."},
		},
		{
			name: "star wildcard",
			policy: &ateletpb.EgressPolicy{Rules: []*ateletpb.EgressRule{{
				Http: &ateletpb.EgressDestinations{Hostnames: []string{"*"}},
			}}},
			allowed: []string{
				"example.com.",
				"api.example.com.",
				"a.b.c.example.org.",
				"xn--bcher-kva.example.",
			},
			blocked: []string{
				"",
				".",
				"example.com..",
				"192.0.2.1.",
				"01.2.3.4.",
				"_dmarc.example.com.",
				"bücher.example.",
			},
			notFake: []string{"example.com.", "api.example.com."},
		},
		{
			name: "invalid patterns are ignored while valid ones still match",
			policy: &ateletpb.EgressPolicy{Rules: []*ateletpb.EgressRule{{
				Http: &ateletpb.EgressDestinations{Hostnames: []string{
					"BAD.EXAMPLE.COM",
					"*.",
					"https://bad.example.com",
					"good.example.com",
					"*.wild.example.com",
				}},
			}}},
			allowed: []string{
				"good.example.com.",
				"a.wild.example.com.",
			},
			blocked: []string{
				"bad.example.com.",
				"wild.example.com.",
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			eval := newEvaluator(tc.policy)
			for _, qname := range tc.allowed {
				if !eval.allowsHostname(qname) {
					t.Errorf("allowsHostname(%q) = false, want true", qname)
				}
			}
			for _, qname := range tc.blocked {
				if eval.allowsHostname(qname) {
					t.Errorf("allowsHostname(%q) = true, want false", qname)
				}
			}
			for _, qname := range tc.faked {
				if !eval.fakesHostname(qname) {
					t.Errorf("fakesHostname(%q) = false, want true", qname)
				}
			}
			for _, qname := range tc.notFake {
				if eval.fakesHostname(qname) {
					t.Errorf("fakesHostname(%q) = true, want false", qname)
				}
			}
		})
	}
}
