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
	"go.ate.dev/substrate/internal/egresspolicy"
	"go.ate.dev/substrate/internal/proto/ateletpb"
)

// evaluator decides whether a DNS hostname is allowed by an EgressPolicy's
// rules, and whether a tcp rule matches it for fake-address correlation.
type evaluator struct {
	patterns    []egresspolicy.HostnamePattern
	tcpPatterns []egresspolicy.HostnamePattern
}

// newEvaluator compiles the hostname patterns allowed by policy's rules. A nil
// policy, or one with no matching rules, allows nothing. Invalid patterns are
// ignored so they fail closed without breaking valid patterns alongside them.
func newEvaluator(policy *ateletpb.EgressPolicy) *evaluator {
	e := &evaluator{}
	seen := make(map[string]struct{})
	seenTCP := make(map[string]struct{})
	for _, rule := range policy.GetRules() {
		switch {
		case rule.GetHttp() != nil:
			addHostnamePatterns(&e.patterns, seen, rule.GetHttp().GetHostnames())
		case rule.GetHttps() != nil:
			addHostnamePatterns(&e.patterns, seen, rule.GetHttps().GetHostnames())
		case rule.GetTlsPassthrough() != nil:
			addHostnamePatterns(&e.patterns, seen, rule.GetTlsPassthrough().GetHostnames())
		case rule.GetTcp() != nil:
			hostnames := rule.GetTcp().GetHostnames()
			addHostnamePatterns(&e.patterns, seen, hostnames, egresspolicy.WithoutWildcards())
			addHostnamePatterns(&e.tcpPatterns, seenTCP, hostnames, egresspolicy.WithoutWildcards())
		}
	}
	return e
}

func addHostnamePatterns(dst *[]egresspolicy.HostnamePattern, seen map[string]struct{}, hostnames []string, opts ...egresspolicy.HostnamePatternOption) {
	for _, raw := range hostnames {
		if _, ok := seen[raw]; ok {
			continue
		}
		pattern, err := egresspolicy.ParseHostnamePattern(raw, opts...)
		if err != nil {
			continue
		}
		seen[raw] = struct{}{}
		*dst = append(*dst, pattern)
	}
}

// allowsHostname reports whether qname is a valid DNS hostname matched by at
// least one rule in the policy.
func (e *evaluator) allowsHostname(qname string) bool {
	if e == nil {
		return false
	}
	return matchesHostnamePattern(e.patterns, qname)
}

// fakesHostname reports whether qname is a valid DNS hostname matched by a tcp
// rule in the policy.
func (e *evaluator) fakesHostname(qname string) bool {
	if e == nil {
		return false
	}
	return matchesHostnamePattern(e.tcpPatterns, qname)
}

func matchesHostnamePattern(patterns []egresspolicy.HostnamePattern, qname string) bool {
	if len(patterns) == 0 {
		return false
	}
	host, ok := egresspolicy.NormalizeHostname(qname)
	if !ok {
		return false
	}
	for _, p := range patterns {
		if p.Matches(host) {
			return true
		}
	}
	return false
}
