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
	var seen, seenTCP map[string]struct{}
	for _, rule := range policy.GetRules() {
		var dest *ateletpb.EgressDestinations
		isTCP := false
		switch {
		case rule.GetHttp() != nil:
			dest = rule.GetHttp()
		case rule.GetHttps() != nil:
			dest = rule.GetHttps()
		case rule.GetTlsPassthrough() != nil:
			dest = rule.GetTlsPassthrough()
		case rule.GetTcp() != nil:
			dest = rule.GetTcp()
			isTCP = true
		default:
			continue
		}
		parse := egresspolicy.ParseHostnamePattern
		if isTCP {
			parse = egresspolicy.ParseTCPHostname
		}
		for _, raw := range dest.GetHostnames() {
			_, inSeen := seen[raw]
			_, inSeenTCP := seenTCP[raw]
			if inSeen && (!isTCP || inSeenTCP) {
				continue
			}
			pattern, err := parse(raw)
			if err != nil {
				continue
			}
			if isTCP && !inSeenTCP {
				if seenTCP == nil {
					seenTCP = make(map[string]struct{})
				}
				seenTCP[raw] = struct{}{}
				e.tcpPatterns = append(e.tcpPatterns, pattern)
			}
			if !inSeen {
				if seen == nil {
					seen = make(map[string]struct{})
				}
				seen[raw] = struct{}{}
				e.patterns = append(e.patterns, pattern)
			}
		}
	}
	return e
}

// allowsHostname reports whether qname is a valid DNS hostname matched by at
// least one rule in the policy.
func (e *evaluator) allowsHostname(qname string) bool {
	if e == nil {
		return false
	}
	return matchesAny(e.patterns, qname)
}

// fakesHostname reports whether qname is a valid DNS hostname matched by a tcp
// rule in the policy.
func (e *evaluator) fakesHostname(qname string) bool {
	if e == nil {
		return false
	}
	return matchesAny(e.tcpPatterns, qname)
}

func matchesAny(patterns []egresspolicy.HostnamePattern, qname string) bool {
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
