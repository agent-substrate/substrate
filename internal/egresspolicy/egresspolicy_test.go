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

package egresspolicy

import (
	"net/netip"
	"slices"
	"testing"

	"go.ate.dev/substrate/api/ateapi/v1"
)

func httpRule(patterns ...string) *ateapi.EgressRule {
	return &ateapi.EgressRule{Http: &ateapi.HttpRule{Hostnames: patterns}}
}

func httpRuleOnPorts(ports *ateapi.Ports, patterns ...string) *ateapi.EgressRule {
	return &ateapi.EgressRule{Http: &ateapi.HttpRule{Hostnames: patterns, Ports: ports}}
}

func httpsRule(patterns ...string) *ateapi.EgressRule {
	return &ateapi.EgressRule{Https: &ateapi.HttpsRule{Hostnames: patterns}}
}

func passthroughRule(ports *ateapi.Ports, patterns ...string) *ateapi.EgressRule {
	return &ateapi.EgressRule{TlsPassthrough: &ateapi.TlsPassthroughRule{Hostnames: patterns, Ports: ports}}
}

func ports(numbers ...int32) *ateapi.Ports { return &ateapi.Ports{Numbers: numbers} }

func allPorts() *ateapi.Ports { return &ateapi.Ports{All: &ateapi.AllPorts{}} }

func policy(rules ...*ateapi.EgressRule) *ateapi.EgressPolicy {
	return &ateapi.EgressPolicy{Rules: rules}
}

func mustCompile(t *testing.T, p *ateapi.EgressPolicy) *Policy {
	t.Helper()
	compiled, errs := Compile(p)
	if len(errs) != 0 {
		t.Fatalf("Compile: %v", errs)
	}
	return compiled
}

func host(name string) Destination { return Destination{Hostname: name} }

func addr(ip string) Destination { return Destination{IP: netip.MustParseAddr(ip)} }

func TestParseHostnamePattern(t *testing.T) {
	valid := []string{
		"example.com",
		"api.example.com",
		"*.example.com",
		"*.com",
		"*",
		"a-b.example.com",
		"1.example.com",
		"xn--bcher-kva.example",
	}
	for _, raw := range valid {
		pattern, err := ParseHostnamePattern(raw)
		if err != nil {
			t.Errorf("ParseHostnamePattern(%q) = %v, want ok", raw, err)
			continue
		}
		if pattern.String() != raw {
			t.Errorf("ParseHostnamePattern(%q).String() = %q", raw, pattern.String())
		}
	}

	invalid := []string{
		"",
		"*.",
		"**",
		"API.EXAMPLE.COM",
		"example.com.",
		"192.0.2.1",
		"01.2.3.4",
		"example.123",
		"2001:db8::1",
		"example.com:443",
		"https://example.com",
		"api.*.example.com",
		"**.example.com",
		"*example.com",
		"foo..example.com",
		"-a.example.com",
		"bücher.example",
	}
	for _, raw := range invalid {
		if _, err := ParseHostnamePattern(raw); err == nil {
			t.Errorf("ParseHostnamePattern(%q) = ok, want error", raw)
		}
	}
}

func TestHostnamePatternMatches(t *testing.T) {
	tests := []struct {
		pattern  string
		hostname string
		want     bool
	}{
		{"example.com", "example.com", true},
		{"example.com", "api.example.com", false},
		{"example.com", "example.org", false},
		{"example.com", "notexample.com", false},
		{"*.example.com", "api.example.com", true},
		{"*.example.com", "example.com", false},
		{"*.example.com", "a.b.example.com", false},
		{"*.example.com", "notexample.com", false},
		{"*.example.com", ".example.com", false},
		{"*.com", "example.com", true},
		{"*.com", "com", false},
		{"*", "example.com", true},
		{"*", "a.b.example.com", true},
		{"*", "", false},
	}
	for _, tc := range tests {
		pattern, err := ParseHostnamePattern(tc.pattern)
		if err != nil {
			t.Fatalf("ParseHostnamePattern(%q): %v", tc.pattern, err)
		}
		if got := pattern.Matches(tc.hostname); got != tc.want {
			t.Errorf("%q.Matches(%q) = %v, want %v", tc.pattern, tc.hostname, got, tc.want)
		}
	}
}

func TestNormalizeAuthority(t *testing.T) {
	tests := []struct {
		authority string
		want      Destination
		wantErr   bool
	}{
		{authority: "example.com", want: host("example.com")},
		{authority: "example.com:8443", want: Destination{Hostname: "example.com", Port: 8443}},
		{authority: "API.Example.COM", want: host("api.example.com")},
		{authority: "example.com.", want: host("example.com")},
		{authority: "example.com.:443", want: Destination{Hostname: "example.com", Port: 443}},
		{authority: "192.0.2.1", want: addr("192.0.2.1")},
		{authority: "192.0.2.1:80", want: Destination{IP: netip.MustParseAddr("192.0.2.1"), Port: 80}},
		{authority: "[2001:db8::1]:443", want: Destination{IP: netip.MustParseAddr("2001:db8::1"), Port: 443}},
		{authority: "[2001:db8::1]", want: addr("2001:db8::1")},
		{authority: "2001:db8::1", want: addr("2001:db8::1")},
		{authority: "[::ffff:192.0.2.1]:80", want: Destination{IP: netip.MustParseAddr("192.0.2.1"), Port: 80}},
		{authority: "", wantErr: true},
		{authority: "example.com..", wantErr: true},
		{authority: "example.com:0", wantErr: true},
		{authority: "example.com:99999", wantErr: true},
		{authority: "example.com:https", wantErr: true},
		{authority: "[fe80::1%25eth0]:443", wantErr: true},
		{authority: "bücher.example", wantErr: true},
		{authority: "exa mple.com", wantErr: true},
		{authority: "http://example.com", wantErr: true},
		{authority: "example.com/path", wantErr: true},
		{authority: "_dmarc.example.com", wantErr: true},
	}
	for _, tc := range tests {
		got, err := NormalizeAuthority(tc.authority)
		if tc.wantErr {
			if err == nil {
				t.Errorf("NormalizeAuthority(%q) = %+v, want error", tc.authority, got)
			}
			continue
		}
		if err != nil {
			t.Errorf("NormalizeAuthority(%q): %v", tc.authority, err)
			continue
		}
		if got != tc.want {
			t.Errorf("NormalizeAuthority(%q) = %+v, want %+v", tc.authority, got, tc.want)
		}
	}
}

func TestNormalizeHostname(t *testing.T) {
	tests := []struct {
		raw    string
		want   string
		wantOK bool
	}{
		{raw: "example.com", want: "example.com", wantOK: true},
		{raw: "example.com.", want: "example.com", wantOK: true},
		{raw: "API.Example.COM.", want: "api.example.com", wantOK: true},
		{raw: "xn--bcher-kva.example.", want: "xn--bcher-kva.example", wantOK: true},
		{raw: "", wantOK: false},
		{raw: ".", wantOK: false},
		{raw: "example.com..", wantOK: false},
		{raw: "192.0.2.1", wantOK: false},
		{raw: "192.0.2.1.", wantOK: false},
		{raw: "01.2.3.4.", wantOK: false},
		{raw: "_dmarc.example.com.", wantOK: false},
		{raw: "bücher.example.", wantOK: false},
		{raw: "*.example.com", wantOK: false},
	}
	for _, tc := range tests {
		got, ok := NormalizeHostname(tc.raw)
		if ok != tc.wantOK || got != tc.want {
			t.Errorf("NormalizeHostname(%q) = (%q, %v), want (%q, %v)", tc.raw, got, ok, tc.want, tc.wantOK)
		}
	}
}

func TestTokenURLDestination(t *testing.T) {
	tests := []struct {
		raw    string
		want   Destination
		wantOK bool
	}{
		{raw: "https://sts.googleapis.com/v1/token", want: Destination{Hostname: "sts.googleapis.com", Port: 443}, wantOK: true},
		{raw: "https://STS.Example.com./token", want: Destination{Hostname: "sts.example.com", Port: 443}, wantOK: true},
		{raw: "https://sts.example.com:8443/token", want: Destination{Hostname: "sts.example.com", Port: 8443}, wantOK: true},
		{raw: "https://sts.example.com", want: Destination{Hostname: "sts.example.com", Port: 443}, wantOK: true},
		{raw: "http://sts.example.com/token"},
		{raw: "https://user:pass@sts.example.com/token"},
		{raw: "https://sts.example.com/token?audience=x"},
		{raw: "https://sts.example.com/token#frag"},
		{raw: "https://sts.example.com?"},
		{raw: "https://sts.example.com#"},
		{raw: "https://sts.example.com/token?#"},
		{raw: "https://192.0.2.1/token"},
		{raw: "https://[2001:db8::1]/token"},
		{raw: "https://sts.example.com:0/token"},
		{raw: "https://sts.example.com:99999/token"},
		{raw: "https:///token"},
		{raw: "sts.example.com/token"},
		{raw: ""},
	}
	for _, tc := range tests {
		got, ok := TokenURLDestination(tc.raw)
		if ok != tc.wantOK || got != tc.want {
			t.Errorf("TokenURLDestination(%q) = (%+v, %v), want (%+v, %v)", tc.raw, got, ok, tc.want, tc.wantOK)
		}
	}
}

func TestParseTCPHostname(t *testing.T) {
	for _, raw := range []string{"example.com", "db1.example.com", "xn--bcher-kva.example"} {
		pattern, err := ParseTCPHostname(raw)
		if err != nil {
			t.Errorf("ParseTCPHostname(%q) = %v, want ok", raw, err)
			continue
		}
		if !pattern.Matches(raw) {
			t.Errorf("ParseTCPHostname(%q) does not match itself", raw)
		}
	}
	for _, raw := range []string{"*", "*.example.com", "", "API.EXAMPLE.COM", "example.com.", "192.0.2.1", "example.com:22"} {
		if _, err := ParseTCPHostname(raw); err == nil {
			t.Errorf("ParseTCPHostname(%q) = ok, want error", raw)
		}
	}
}

func TestCompileTCPRule(t *testing.T) {
	tcp := &ateapi.EgressRule{Tcp: &ateapi.TcpRule{
		Hostnames: []string{"db.example.com", "*.example.com", "*"},
		Ports:     ports(5432),
	}}
	compiled, errs := Compile(policy(tcp, &ateapi.EgressRule{Tcp: &ateapi.TcpRule{Hostnames: []string{"ssh.example.com"}}}))
	if len(errs) != 3 {
		t.Fatalf("Compile errors = %v, want 3 (two wildcards, missing ports)", errs)
	}
	if compiled.RuleCount() != 2 {
		t.Errorf("RuleCount = %d, want 2", compiled.RuleCount())
	}
	if d := compiled.EvaluateRequest(Destination{Hostname: "db.example.com", Port: 5432}, false); d.Allowed {
		t.Errorf("tcp rule decided a cleartext request: %+v", d)
	}
	if d := compiled.EvaluateRequest(Destination{Hostname: "db.example.com", Port: 5432}, true); d.Allowed {
		t.Errorf("tcp rule decided an intercepted request: %+v", d)
	}
	if rules := compiled.SNIRules(5432); len(rules) != 0 {
		t.Errorf("SNIRules(5432) = %v, want none from a tcp rule", rules)
	}
}

func TestCompileReportsAndDropsInvalidEntries(t *testing.T) {
	compiled, errs := Compile(policy(
		httpRule("good.example.com", "BAD.example.com"),
		passthroughRule(ports(443, 0), "*"),
		passthroughRule(nil, "*"),
	))
	if len(errs) != 3 {
		t.Fatalf("Compile errors = %v, want 3", errs)
	}
	if compiled.RuleCount() != 3 {
		t.Errorf("RuleCount = %d, want 3", compiled.RuleCount())
	}
	if d := compiled.EvaluateRequest(host("good.example.com"), false); !d.Allowed || d.RuleIndex != 0 {
		t.Errorf("valid pattern of a partly invalid rule should still match, got %+v", d)
	}
	if d := compiled.EvaluateRequest(host("bad.example.com"), false); d.Allowed {
		t.Errorf("dropped pattern must not match, got %+v", d)
	}
}

func TestEvaluateRequest(t *testing.T) {
	effects := &ateapi.HttpRuleEffects{
		ReplaceHeaders: []*ateapi.CredentialHeader{{
			Header:        "authorization",
			Prefix:        "Bearer ",
			CredentialUri: "ate-secret://k8s/default/token",
		}},
	}
	tlsEffects := &ateapi.HttpsUpstreamTlsEffects{
		ClientCertificate: &ateapi.ClientCertificateSource{ActorCertificate: &ateapi.ActorClientCertificateSource{KeyType: ateapi.ActorCertificateKeyType_ACTOR_CERTIFICATE_KEY_TYPE_ECDSA_P384}},
	}
	withEffects := &ateapi.EgressRule{Https: &ateapi.HttpsRule{
		Hostnames:  []string{"api.example.com"},
		Effects:    effects,
		TlsEffects: tlsEffects,
	}}

	tests := []struct {
		name      string
		policy    *ateapi.EgressPolicy
		dest      Destination
		decrypted bool
		want      Decision
	}{
		{
			name:   "no rules denies",
			policy: policy(),
			dest:   host("example.com"),
			want:   Decision{RuleIndex: -1},
		},
		{
			name:   "exact hostname",
			policy: policy(httpRule("example.com")),
			dest:   host("example.com"),
			want:   Decision{Allowed: true, RuleIndex: 0},
		},
		{
			name:   "http rule does not match another name",
			policy: policy(httpRule("example.com")),
			dest:   host("example.org"),
			want:   Decision{RuleIndex: -1},
		},
		{
			name:   "wildcard hostname",
			policy: policy(httpRule("*.example.com")),
			dest:   host("api.example.com"),
			want:   Decision{Allowed: true, RuleIndex: 0},
		},
		{
			name:   "star matches every name",
			policy: policy(httpRule("*")),
			dest:   host("anything.example"),
			want:   Decision{Allowed: true, RuleIndex: 0},
		},
		{
			name:   "any pattern in the rule matches",
			policy: policy(httpRule("other.example", "example.com")),
			dest:   host("example.com"),
			want:   Decision{Allowed: true, RuleIndex: 0},
		},
		{
			name:   "star matches an ip literal",
			policy: policy(httpRule("*")),
			dest:   Destination{IP: netip.MustParseAddr("192.0.2.1"), Port: 80},
			want:   Decision{Allowed: true, RuleIndex: 0},
		},
		{
			name:   "a name does not match an ip literal",
			policy: policy(httpRule("example.com", "*.example.com")),
			dest:   Destination{IP: netip.MustParseAddr("192.0.2.1"), Port: 80},
			want:   Decision{RuleIndex: -1},
		},
		{
			name:   "an empty destination matches nothing",
			policy: policy(httpRule("*")),
			dest:   Destination{Port: 80},
			want:   Decision{RuleIndex: -1},
		},
		{
			name:   "http rule does not decide a decrypted request",
			policy: policy(httpRule("api.example.com")),
			dest:   host("api.example.com"), decrypted: true,
			want: Decision{RuleIndex: -1},
		},
		{
			name:   "https rule does not decide a cleartext request",
			policy: policy(httpsRule("api.example.com")),
			dest:   host("api.example.com"),
			want:   Decision{RuleIndex: -1},
		},
		{
			name:   "https rule decides a decrypted request and carries its effects",
			policy: policy(httpRule("api.example.com"), withEffects),
			dest:   host("api.example.com"), decrypted: true,
			want: Decision{Allowed: true, RuleIndex: 1, Effects: effects, TLSEffects: tlsEffects},
		},
		{
			name:   "passthrough rule never decides a request",
			policy: policy(passthroughRule(allPorts(), "*")),
			dest:   host("api.example.com"), decrypted: true,
			want: Decision{RuleIndex: -1},
		},
		{
			name:   "dialed port outside the rule",
			policy: policy(httpRuleOnPorts(ports(8080), "api.example.com")),
			dest:   Destination{Hostname: "api.example.com", Port: 80},
			want:   Decision{RuleIndex: -1},
		},
		{
			name:   "dialed port in the rule",
			policy: policy(httpRuleOnPorts(ports(8080), "api.example.com")),
			dest:   Destination{Hostname: "api.example.com", Port: 8080},
			want:   Decision{Allowed: true, RuleIndex: 0},
		},
		{
			name:   "default http port",
			policy: policy(httpRule("api.example.com")),
			dest:   Destination{Hostname: "api.example.com", Port: 80},
			want:   Decision{Allowed: true, RuleIndex: 0},
		},
		{
			name:   "default https port",
			policy: policy(httpsRule("api.example.com")),
			dest:   Destination{Hostname: "api.example.com", Port: 443}, decrypted: true,
			want: Decision{Allowed: true, RuleIndex: 0},
		},
		{
			name:   "any port",
			policy: policy(httpRuleOnPorts(allPorts(), "api.example.com")),
			dest:   Destination{Hostname: "api.example.com", Port: 8080},
			want:   Decision{Allowed: true, RuleIndex: 0},
		},
		{
			name:   "unknown dialed port is not enforced",
			policy: policy(httpRuleOnPorts(ports(8080), "api.example.com")),
			dest:   host("api.example.com"),
			want:   Decision{Allowed: true, RuleIndex: 0},
		},
		{
			name:   "exact pattern beats an earlier wildcard",
			policy: policy(httpRule("*.example.com"), httpRule("api.example.com")),
			dest:   host("api.example.com"),
			want:   Decision{Allowed: true, RuleIndex: 1},
		},
		{
			name:   "labeled wildcard beats an earlier star",
			policy: policy(httpRule("*"), httpRule("*.example.com")),
			dest:   host("api.example.com"),
			want:   Decision{Allowed: true, RuleIndex: 1},
		},
		{
			name:   "named port beats an earlier any port on the same pattern",
			policy: policy(httpRuleOnPorts(allPorts(), "api.example.com"), httpRuleOnPorts(ports(80), "api.example.com")),
			dest:   host("api.example.com"),
			want:   Decision{Allowed: true, RuleIndex: 1},
		},
		{
			name:   "name specificity outranks port specificity",
			policy: policy(httpRuleOnPorts(ports(80), "*.example.com"), httpRuleOnPorts(allPorts(), "api.example.com")),
			dest:   host("api.example.com"),
			want:   Decision{Allowed: true, RuleIndex: 1},
		},
		{
			name:   "a full tie keeps policy order",
			policy: policy(httpRule("*.example.com"), httpRule("*.example.com")),
			dest:   host("api.example.com"),
			want:   Decision{Allowed: true, RuleIndex: 0},
		},
		{
			// A rule ranks by its best matching pattern.
			name:   "a rule holding star and an exact name wins the exact name",
			policy: policy(httpRule("*", "api.google.com"), httpRule("*.google.com")),
			dest:   host("api.google.com"),
			want:   Decision{Allowed: true, RuleIndex: 0},
		},
		{
			name:   "a rule holding star and an exact name loses other names to a labeled wildcard",
			policy: policy(httpRule("*", "api.google.com"), httpRule("*.google.com")),
			dest:   host("admin.google.com"),
			want:   Decision{Allowed: true, RuleIndex: 1},
		},
		{
			name:   "empty rule matches nothing",
			policy: policy(&ateapi.EgressRule{}, httpRule("example.com")),
			dest:   host("example.com"),
			want:   Decision{Allowed: true, RuleIndex: 1},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := mustCompile(t, tc.policy).EvaluateRequest(tc.dest, tc.decrypted); got != tc.want {
				t.Errorf("EvaluateRequest(%+v, %v) = %+v, want %+v", tc.dest, tc.decrypted, got, tc.want)
			}
		})
	}
}

func httpsRuleOnPorts(ports *ateapi.Ports, patterns ...string) *ateapi.EgressRule {
	return &ateapi.EgressRule{Https: &ateapi.HttpsRule{Hostnames: patterns, Ports: ports}}
}

func TestSNIRules(t *testing.T) {
	mitm := func(patterns ...string) []SNIRule {
		rules := make([]SNIRule, len(patterns))
		for i, p := range patterns {
			rules[i] = SNIRule{Pattern: p, Mode: SNIModeMITM}
		}
		return rules
	}
	passthrough := func(patterns ...string) []SNIRule {
		rules := make([]SNIRule, len(patterns))
		for i, p := range patterns {
			rules[i] = SNIRule{Pattern: p, Mode: SNIModePassthrough}
		}
		return rules
	}
	tests := []struct {
		name   string
		policy *ateapi.EgressPolicy
		port   uint16
		want   []SNIRule
	}{
		{name: "no rules", policy: &ateapi.EgressPolicy{}, port: 443},
		{name: "http rules decide requests, not connections", policy: policy(httpRule("api.example.com")), port: 80},
		{name: "tls_passthrough on a named port", policy: policy(passthroughRule(ports(443), "tls.example.com", "*")), port: 443, want: passthrough("tls.example.com", "*")},
		{name: "tls_passthrough on all ports", policy: policy(passthroughRule(allPorts(), "tls.example.com")), port: 8443, want: passthrough("tls.example.com")},
		{name: "https on its default port", policy: policy(httpsRule("api.example.com", "*.example.org")), port: 443, want: mitm("api.example.com", "*.example.org")},
		{name: "https default port covers no other", policy: policy(httpsRule("api.example.com")), port: 8443},
		{name: "https on a named port", policy: policy(httpsRuleOnPorts(ports(8443, 9443), "api.example.com")), port: 9443, want: mitm("api.example.com")},
		{name: "https on all ports", policy: policy(httpsRuleOnPorts(allPorts(), "api.example.com")), port: 12345, want: mitm("api.example.com")},
		{
			name: "https and tls_passthrough rules for the dialed port",
			policy: policy(
				httpsRule("api.example.com"),
				httpsRuleOnPorts(ports(8443), "alt.example.com"),
				httpRule("plain.example.com"),
				passthroughRule(ports(443), "pinned.example.com"),
				passthroughRule(ports(8443), "other-pinned.example.com"),
			),
			port: 443,
			want: []SNIRule{
				{Pattern: "api.example.com", Mode: SNIModeMITM},
				{Pattern: "pinned.example.com", Mode: SNIModePassthrough},
			},
		},
		{
			// Name specificity outranks port specificity across https and tls_passthrough.
			name: "most specific first across https and tls_passthrough",
			policy: policy(
				httpsRule("*"),
				passthroughRule(allPorts(), "a.example.com"),
				httpsRule("*.example.com"),
				httpsRule("b.example.com"),
				passthroughRule(ports(443), "*.example.org"),
				httpsRuleOnPorts(allPorts(), "*.example.net"),
			),
			port: 443,
			want: []SNIRule{
				{Pattern: "b.example.com", Mode: SNIModeMITM},
				{Pattern: "a.example.com", Mode: SNIModePassthrough},
				{Pattern: "*.example.com", Mode: SNIModeMITM},
				{Pattern: "*.example.org", Mode: SNIModePassthrough},
				{Pattern: "*.example.net", Mode: SNIModeMITM},
				{Pattern: "*", Mode: SNIModeMITM},
			},
		},
		{
			// Patterns rank individually, not per rule, matching
			// EvaluateRequest.
			name:   "patterns of one rule are split by rank",
			policy: policy(httpsRule("*", "api.google.com"), httpsRule("*.google.com")),
			port:   443,
			want:   mitm("api.google.com", "*.google.com", "*"),
		},
		{
			name:   "ties keep policy order",
			policy: policy(httpsRule("b.example.com", "a.example.com"), passthroughRule(ports(443), "c.example.com")),
			port:   443,
			want: []SNIRule{
				{Pattern: "b.example.com", Mode: SNIModeMITM},
				{Pattern: "a.example.com", Mode: SNIModeMITM},
				{Pattern: "c.example.com", Mode: SNIModePassthrough},
			},
		},
		{name: "invalid patterns dropped", policy: policy(httpsRule("good.example.com", "not a hostname")), port: 443, want: mitm("good.example.com")},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			compiled, _ := Compile(tc.policy)
			if got := compiled.SNIRules(tc.port); !slices.Equal(got, tc.want) {
				t.Errorf("SNIRules(%d) = %v, want %v", tc.port, got, tc.want)
			}
		})
	}
}

func TestValidateDNSEgressPolicy(t *testing.T) {
	tests := []struct {
		mode    string
		wantErr bool
	}{
		{mode: DNSEgressPolicyEnforceInAtunnel, wantErr: false},
		{mode: "", wantErr: true},
		{mode: "unknown", wantErr: true},
	}
	for _, tc := range tests {
		err := ValidateDNSEgressPolicy(tc.mode)
		if (err != nil) != tc.wantErr {
			t.Errorf("ValidateDNSEgressPolicy(%q) error = %v, wantErr = %v", tc.mode, err, tc.wantErr)
		}
	}
}
