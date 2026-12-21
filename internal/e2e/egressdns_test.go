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

package e2e

import (
	"testing"
	"time"
)

func TestParseEgressDNSStats(t *testing.T) {
	const before = `# TYPE envoy_dynamicmodulescustom_ate_egress_dns_cache_hit counter
envoy_dynamicmodulescustom_ate_egress_dns_cache_hit{} 10
envoy_dynamicmodulescustom_ate_egress_dns_cache_miss{} 2
envoy_dynamicmodulescustom_ate_egress_cache_hit{} 99
envoy_http_ext_proc_egress_identity_streams_started{} 5
envoy_http_ext_proc_egress_policy_mitm_streams_started{} 70
`
	// A second pod's scrape is appended to the first's.
	const after = before + `envoy_dynamicmodulescustom_ate_egress_dns_cache_hit{} 300
envoy_dynamicmodulescustom_ate_egress_dns_allowed_total 200
envoy_dynamicmodulescustom_ate_egress_dns_blocked{} 100
envoy_dynamicmodulescustom_ate_egress_dns_servfail{} 1
envoy_http_ext_proc_egress_identity_streams_started{} 1
`
	got := ParseEgressDNSStats(after).Sub(ParseEgressDNSStats(before))
	want := EgressDNSStats{CacheHits: 300, Allowed: 200, Blocked: 100, ServFail: 1, IdentityExtProcCalls: 1}
	if got != want {
		t.Errorf("stats = %+v, want %+v", got, want)
	}
}

func TestParseEgressDNSCacheTTL(t *testing.T) {
	for _, tc := range []struct {
		config  string
		want    time.Duration
		wantErr bool
	}{
		{config: `value: '{"stage":"lookup","cache_ttl":"5s"}'`, want: 5 * time.Second},
		{config: `value: '{"stage":"lookup","cache_ttl":"30s"}'`, want: 30 * time.Second},
		{config: `value: '{"stage":"lookup","cache_ttl":"0s"}'`},
		{config: `value: '{"cache_ttl":"5s"}'`, wantErr: true},
		{config: `value: '{"stage":"lookup","cache_ttl":"soon"}'`, wantErr: true},
	} {
		got, err := parseEgressDNSCacheTTL("filter_config:\n  " + tc.config + "\n")
		if got != tc.want || (err != nil) != tc.wantErr {
			t.Errorf("parseEgressDNSCacheTTL(%s) = %v, %v; want %v, error %v", tc.config, got, err, tc.want, tc.wantErr)
		}
	}
}

func TestParseDNSEgressArgs(t *testing.T) {
	for _, tc := range []struct {
		args     []string
		wantMode string
		wantDoH  bool
	}{
		{[]string{"--a=b", "--dns-egress-policy=enforce-in-atunnel"}, "enforce-in-atunnel", false},
		{[]string{"--dns-egress-policy=enforce-in-atunnel", "--doh-to-pep"}, "enforce-in-atunnel", true},
		{[]string{"--doh-to-pep=true", "--dns-egress-policy=enforce-in-pep"}, "enforce-in-pep", true},
		{[]string{"--doh-to-pep=false", "--dns-egress-policy=enforce-in-atunnel"}, "enforce-in-atunnel", false},
		{[]string{"--a=b"}, "", false},
	} {
		mode, doh := parseDNSEgressArgs(tc.args)
		if mode != tc.wantMode || doh != tc.wantDoH {
			t.Errorf("parseDNSEgressArgs(%v) = %q, %v, want %q, %v", tc.args, mode, doh, tc.wantMode, tc.wantDoH)
		}
	}
}
