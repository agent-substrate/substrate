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

// Package egresspolicy evaluates an Actor's EgressPolicy against a
// destination. ateapi validates patterns with the same parser the gateway
// matches with, so the two cannot drift.
//
// Requests and tunnels a tcp rule relays are decided here; the dataplane
// receives the compiled policy without its tcp rules via Rules().
//
// The package is pure: no I/O, no logging.
package egresspolicy

import (
	"errors"
	"fmt"
	"net"
	"net/netip"
	"net/url"
	"slices"
	"strconv"
	"strings"

	"k8s.io/apimachinery/pkg/api/validate/content"

	"go.ate.dev/substrate/api/ateapi/v1"
)

// Destination is what a request is going to, as far as the leg evaluating it
// can tell: the Hostname it named, or the IP when it named a literal, and the
// port the actor dialed.
type Destination struct {
	// Hostname is the normalized DNS name: lowercase ASCII, no trailing dot.
	// Empty when the destination was not named by a hostname.
	Hostname string
	// IP is the address named instead of a hostname, when it was. Only the
	// "*" pattern matches it.
	IP netip.Addr
	// Port is the port the actor dialed, when the leg knows it. Zero when it
	// does not, in which case a rule's ports are not enforced. A port in a
	// request's authority is not this.
	Port uint16
}

// Decision is the outcome of evaluating a policy against a Destination.
type Decision struct {
	// Allowed reports whether some rule authorized the destination.
	Allowed bool
	// RuleIndex is the index of the deciding rule in the policy, or -1 when
	// nothing matched.
	RuleIndex int
	// Effects are the effects of the deciding rule, when it declares any.
	// Nil otherwise.
	Effects *ateapi.HttpRuleEffects
	// TLSEffects are the deciding https rule's upstream TLS settings, when it
	// declares any. Nil otherwise.
	TLSEffects *ateapi.HttpsUpstreamTlsEffects
}

// Policy is an EgressPolicy with its patterns and ports parsed once, ready to
// be evaluated many times.
type Policy struct {
	rules          []compiledRule
	dataplaneRules []Rule
}

type protocol int

const (
	protocolHTTP protocol = iota + 1
	protocolHTTPS
	protocolTLSPassthrough
	protocolTCP
)

type compiledRule struct {
	protocol protocol
	patterns []HostnamePattern
	// ports the rule names; anyPort when it names all of them.
	ports      []uint16
	anyPort    bool
	effects    *ateapi.HttpRuleEffects
	tlsEffects *ateapi.HttpsUpstreamTlsEffects
}

// Ports read for an http or https rule that names none. ateapi fills these
// in before storing a policy; the gateway repeats them so an unset field
// can only ever narrow a rule, never widen it.
const (
	defaultHTTPPort  uint16 = 80
	defaultHTTPSPort uint16 = 443
)

// Compile parses every pattern and port in policy. ateapi validates the
// same way, so nothing should fail here; an entry that does (an older
// ateapi accepted it) is dropped and reported, which fails closed because it
// only narrows an allow rule. The Policy is always usable.
func Compile(policy *ateapi.EgressPolicy) (*Policy, []error) {
	var errs []error
	compiled := &Policy{}
	for i, rule := range policy.GetRules() {
		var (
			cr          compiledRule
			member      string
			raw         []string
			ports       *ateapi.Ports
			defaultPort uint16
		)
		switch {
		case rule.GetHttp() != nil:
			cr.protocol, cr.effects = protocolHTTP, rule.GetHttp().GetEffects()
			member = "http"
			raw, ports, defaultPort = rule.GetHttp().GetHostnames(), rule.GetHttp().GetPorts(), defaultHTTPPort
		case rule.GetHttps() != nil:
			cr.protocol, cr.effects, cr.tlsEffects = protocolHTTPS, rule.GetHttps().GetEffects(), rule.GetHttps().GetTlsEffects()
			member = "https"
			raw, ports, defaultPort = rule.GetHttps().GetHostnames(), rule.GetHttps().GetPorts(), defaultHTTPSPort
		case rule.GetTlsPassthrough() != nil:
			cr.protocol = protocolTLSPassthrough
			member = "tls_passthrough"
			raw, ports = rule.GetTlsPassthrough().GetHostnames(), rule.GetTlsPassthrough().GetPorts()
		case rule.GetTcp() != nil:
			cr.protocol = protocolTCP
			member = "tcp"
			raw, ports = rule.GetTcp().GetHostnames(), rule.GetTcp().GetPorts()
		default:
			compiled.rules = append(compiled.rules, cr)
			continue
		}
		var parseOpts []HostnamePatternOption
		if cr.protocol == protocolTCP {
			parseOpts = []HostnamePatternOption{WithoutWildcards()}
		}
		for _, entry := range raw {
			pattern, err := ParseHostnamePattern(entry, parseOpts...)
			if err != nil {
				errs = append(errs, fmt.Errorf("rules[%d].%s.hostnames: %w", i, member, err))
				continue
			}
			cr.patterns = append(cr.patterns, pattern)
		}
		switch {
		case ports == nil && defaultPort == 0:
			errs = append(errs, fmt.Errorf("rules[%d].%s.ports: required", i, member))
		case ports == nil:
			cr.ports = []uint16{defaultPort}
		case ports.GetAll() != nil:
			cr.anyPort = true
		}
		for _, n := range ports.GetNumbers() {
			if n < 1 || n > 65535 {
				errs = append(errs, fmt.Errorf("rules[%d].%s.ports.numbers: %d is not a port number", i, member, n))
				continue
			}
			cr.ports = append(cr.ports, uint16(n))
		}
		compiled.rules = append(compiled.rules, cr)
	}
	compiled.dataplaneRules = buildDataplaneRules(compiled.rules)
	return compiled, errs
}

// RuleCount is the number of rules in the policy, dropped entries included.
// A policy with no rules can authorize nothing.
func (p *Policy) RuleCount() int { return len(p.rules) }

func (r compiledRule) matchesPort(port uint16) bool {
	return r.anyPort || slices.Contains(r.ports, port)
}

// Protocol is the traffic class a Rule matches. Values must match
// cmd/dataplane/envoy/dynamic-modules/egress-policy.
type Protocol string

const (
	// ProtocolHTTP matches cleartext HTTP requests.
	ProtocolHTTP Protocol = "http"
	// ProtocolHTTPS matches TLS ClientHello for MITM and requests inside it.
	ProtocolHTTPS Protocol = "https"
	// ProtocolTLSPassthrough forwards TLS without decryption.
	ProtocolTLSPassthrough Protocol = "tls_passthrough"
)

// Rule is one flattened hostname pattern from a compiled Policy, ordered by
// match specificity (exact before wildcard before "*", explicit ports before
// any_port, ties in policy order).
type Rule struct {
	Pattern    string   `json:"pattern"`
	Protocol   Protocol `json:"protocol"`
	Ports      []uint16 `json:"ports,omitempty"`
	AnyPort    bool     `json:"any_port,omitempty"`
	HasEffects bool     `json:"has_effects,omitempty"`
}

func buildDataplaneRules(compiled []compiledRule) []Rule {
	type ranked struct {
		rule Rule
		rank matchRank
	}
	var entries []ranked
	for _, rule := range compiled {
		var proto Protocol
		switch rule.protocol {
		case protocolHTTP:
			proto = ProtocolHTTP
		case protocolHTTPS:
			proto = ProtocolHTTPS
		case protocolTLSPassthrough:
			proto = ProtocolTLSPassthrough
		default:
			continue
		}
		hasEffects := rule.effects != nil || rule.tlsEffects != nil
		var ports []uint16
		if !rule.anyPort && len(rule.ports) > 0 {
			ports = slices.Clone(rule.ports)
			slices.Sort(ports)
			ports = slices.Compact(ports)
		}
		for _, pattern := range rule.patterns {
			entries = append(entries, ranked{
				rule: Rule{
					Pattern:    pattern.String(),
					Protocol:   proto,
					Ports:      ports,
					AnyPort:    rule.anyPort,
					HasEffects: hasEffects,
				},
				rank: matchRank{name: pattern.rank(), port: rule.portRank()},
			})
		}
	}
	slices.SortStableFunc(entries, func(a, b ranked) int {
		switch {
		case a.rank.beats(b.rank):
			return -1
		case b.rank.beats(a.rank):
			return 1
		}
		return 0
	})
	rules := make([]Rule, len(entries))
	for i, e := range entries {
		rules[i] = e.rule
	}
	return rules
}

// Rules returns the compiled rules across protocols and ports, sorted
// according to the API tie-breaking rules. The returned slice is always
// non-nil and independent of the Policy. tcp rules are left out: only
// EvaluateConnect decides them.
func (p *Policy) Rules() []Rule {
	if p == nil || len(p.dataplaneRules) == 0 {
		return []Rule{}
	}
	out := make([]Rule, len(p.dataplaneRules))
	for i, r := range p.dataplaneRules {
		r.Ports = slices.Clone(r.Ports)
		out[i] = r
	}
	return out
}

// TCPHostnames returns the hostnames of the tcp rules, sorted and without
// repeats. A DNS query for one of them is allowed, like a name Rules matches.
func (p *Policy) TCPHostnames() []string {
	if p == nil {
		return nil
	}
	var names []string
	for _, rule := range p.rules {
		if rule.protocol != protocolTCP {
			continue
		}
		for _, pattern := range rule.patterns {
			names = append(names, pattern.String())
		}
	}
	slices.Sort(names)
	return slices.Compact(names)
}

// EvaluateConnect decides a tunnel when it opens, on the name and port in the
// CONNECT, before any bytes. Every rule is ranked on them, and the tunnel is
// allowed only when a tcp rule is the single best match; the gateway then
// relays it to the name. Otherwise it is decided on what it sends, its SNI or
// its requests. A destination named by an IP never matches a tcp rule.
func (p *Policy) EvaluateConnect(dest Destination) Decision {
	none := Decision{RuleIndex: -1}
	if dest.Hostname == "" || dest.Port == 0 {
		return none
	}
	best, bestRank, tied := -1, matchRank{}, false
	for i, rule := range p.rules {
		if !rule.matchesPort(dest.Port) {
			continue
		}
		name, ok := rule.matchName(dest)
		if !ok {
			continue
		}
		rank := matchRank{name: name, port: rule.portRank()}
		switch {
		case best == -1 || rank.beats(bestRank):
			best, bestRank, tied = i, rank, false
		case !bestRank.beats(rank):
			tied = true
		}
	}
	// Admission rejects ties; should one slip through, the tunnel is sniffed.
	if best == -1 || tied || p.rules[best].protocol != protocolTCP {
		return none
	}
	return Decision{Allowed: true, RuleIndex: best}
}

// EvaluateRequest decides one request the gateway can read, on the name or
// address in its authority and the port the actor dialed. decrypted selects
// the https rules, for a request the gateway terminated TLS for; otherwise
// the http rules apply. A tls_passthrough or tcp rule never decides a request.
func (p *Policy) EvaluateRequest(dest Destination, decrypted bool) Decision {
	want := protocolHTTP
	if decrypted {
		want = protocolHTTPS
	}
	best, bestRank := Decision{RuleIndex: -1}, matchRank{}
	for i, rule := range p.rules {
		if rule.protocol != want || (dest.Port != 0 && !rule.matchesPort(dest.Port)) {
			continue
		}
		name, ok := rule.matchName(dest)
		if !ok {
			continue
		}
		rank := matchRank{name: name, port: rule.portRank()}
		if best.RuleIndex == -1 || rank.beats(bestRank) {
			best, bestRank = Decision{Allowed: true, RuleIndex: i, Effects: rule.effects, TLSEffects: rule.tlsEffects}, rank
		}
	}
	return best
}

// matchName reports whether any pattern matches dest, and how specific the
// best one is. A destination named by an IP literal is matched by "*" alone.
func (r compiledRule) matchName(dest Destination) (int, bool) {
	best, found := 0, false
	for _, pattern := range r.patterns {
		if !pattern.Matches(dest.Hostname) && !(pattern.any && dest.IP.IsValid()) {
			continue
		}
		if rank := pattern.rank(); !found || rank < best {
			best, found = rank, true
		}
	}
	return best, found
}

// Pattern ranks, most specific first. The API only distinguishes a pattern
// with a wildcard from one without; "*" ranks below a labeled wildcard so the
// two never tie.
const (
	rankExact = iota
	rankWildcard
	rankAny
)

// portRank is 0 for a rule that names its ports and 1 for all of them.
func (r compiledRule) portRank() int {
	if r.anyPort {
		return 1
	}
	return 0
}

// matchRank orders matches as the API describes: the name first, then the
// port, lower is more specific. Rules that tie keep policy order.
type matchRank struct{ name, port int }

func (m matchRank) beats(o matchRank) bool {
	if m.name != o.name {
		return m.name < o.name
	}
	return m.port < o.port
}

// HostnamePattern is one parsed host or SNI pattern: an exact name, a
// wildcard standing in for the whole leftmost label, or "*" for every name
// and every address.
type HostnamePattern struct {
	// name is the exact name, or the suffix after "*." for a wildcard.
	name     string
	wildcard bool
	any      bool
	// dotSuffix is "." + name, built once so Matches does not allocate per call.
	dotSuffix string
}

// HostnamePatternOption configures ParseHostnamePattern.
type HostnamePatternOption func(*hostnamePatternOptions)

type hostnamePatternOptions struct {
	withoutWildcards bool
}

// WithoutWildcards makes ParseHostnamePattern reject "*" and "*.example.com".
func WithoutWildcards() HostnamePatternOption {
	return func(o *hostnamePatternOptions) {
		o.withoutWildcards = true
	}
}

// ParseHostnamePattern parses a host or SNI pattern. A pattern is a lowercase
// DNS-1123 subdomain, optionally prefixed with "*." to match exactly one
// non-empty leftmost label, or "*" alone to match every name. IP literals,
// ports, URLs, trailing dots, and any other placement of "*" are rejected.
func ParseHostnamePattern(raw string, opts ...HostnamePatternOption) (HostnamePattern, error) {
	var cfg hostnamePatternOptions
	for _, opt := range opts {
		opt(&cfg)
	}
	var pattern HostnamePattern
	if raw == "*" {
		pattern = HostnamePattern{any: true}
	} else {
		name, wildcard := strings.CutPrefix(raw, "*.")
		if !isHostname(name) {
			return HostnamePattern{}, fmt.Errorf("%q is not a valid hostname pattern", raw)
		}
		pattern = HostnamePattern{name: name, wildcard: wildcard}
		if wildcard {
			pattern.dotSuffix = "." + name
		}
	}
	if cfg.withoutWildcards && pattern.rank() != rankExact {
		return HostnamePattern{}, fmt.Errorf("%q is a wildcard; exact hostnames only", raw)
	}
	return pattern, nil
}

// String returns the pattern in the form it was written.
func (p HostnamePattern) String() string {
	switch {
	case p.any:
		return "*"
	case p.wildcard:
		return "*." + p.name
	}
	return p.name
}

// Matches reports whether hostname, already normalized as by
// NormalizeAuthority, matches the pattern. "*.example.com" matches
// "api.example.com" but neither "example.com" nor "a.b.example.com"; "*"
// matches every name.
func (p HostnamePattern) Matches(hostname string) bool {
	switch {
	case hostname == "":
		return false
	case p.any:
		return true
	case !p.wildcard:
		return hostname == p.name
	}
	label, found := strings.CutSuffix(hostname, p.dotSuffix)
	return found && label != "" && !strings.Contains(label, ".")
}

func (p HostnamePattern) rank() int {
	switch {
	case p.any:
		return rankAny
	case p.wildcard:
		return rankWildcard
	}
	return rankExact
}

// NormalizeAuthority turns an :authority or Host value into a Destination:
// port split off, IP literal to IP, DNS name lowercased with one trailing dot
// removed and checked as a DNS-1123 subdomain. Anything else is an error, and
// the caller should deny.
func NormalizeAuthority(authority string) (Destination, error) {
	if authority == "" {
		return Destination{}, errors.New("authority is empty")
	}
	host := authority
	var port uint16
	if h, p, err := net.SplitHostPort(authority); err == nil {
		n, err := strconv.ParseUint(p, 10, 16)
		if err != nil || n == 0 {
			return Destination{}, fmt.Errorf("authority %q has an invalid port", authority)
		}
		host, port = h, uint16(n)
	} else if strings.HasPrefix(host, "[") && strings.HasSuffix(host, "]") {
		host = host[1 : len(host)-1]
	}

	if addr, err := netip.ParseAddr(host); err == nil {
		if addr.Zone() != "" {
			return Destination{}, fmt.Errorf("authority %q has an IPv6 zone", authority)
		}
		return Destination{IP: addr.Unmap(), Port: port}, nil
	}

	name, ok := NormalizeHostname(host)
	if !ok {
		return Destination{}, fmt.Errorf("authority %q is neither a DNS hostname nor an IP literal", authority)
	}
	return Destination{Hostname: name, Port: port}, nil
}

// NormalizeHostname turns raw into the canonical form HostnamePattern.Matches
// expects: ASCII lowercased, one trailing dot removed, and checked as a
// DNS-1123 subdomain whose last label is not all digits.
func NormalizeHostname(raw string) (string, bool) {
	name := lowerASCII(strings.TrimSuffix(raw, "."))
	if !isHostname(name) {
		return "", false
	}
	return name, true
}

// TokenURLDestination is the hostname and port a token exchange's token_url
// names, the port defaulting to 443. The URL must be https with a DNS
// hostname and no userinfo, query, or fragment.
func TokenURLDestination(raw string) (Destination, bool) {
	u, err := url.Parse(raw)
	// ForceQuery and the '#' check catch an empty query or fragment, which
	// url.Parse otherwise drops.
	if err != nil || u.Scheme != "https" || u.User != nil || u.RawQuery != "" || u.ForceQuery || strings.ContainsRune(raw, '#') {
		return Destination{}, false
	}
	name, ok := NormalizeHostname(u.Hostname())
	if !ok {
		return Destination{}, false
	}
	port := defaultHTTPSPort
	if p := u.Port(); p != "" {
		n, err := strconv.ParseUint(p, 10, 16)
		if err != nil || n == 0 {
			return Destination{}, false
		}
		port = uint16(n)
	}
	return Destination{Hostname: name, Port: port}, true
}

// isHostname reports whether name is a lowercase DNS-1123 subdomain whose last
// label is not all digits. RFC 1123 section 2.1 requires that, and it is what
// keeps a dotted-decimal address from passing as a name, including spellings
// like "01.2.3.4" that netip rejects but resolvers accept. IPv6 literals fail
// the subdomain check on their own.
func isHostname(name string) bool {
	if len(content.IsDNS1123Subdomain(name)) != 0 {
		return false
	}
	return !allDigits(name[strings.LastIndexByte(name, '.')+1:])
}

func allDigits(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// lowerASCII folds A-Z only. strings.ToLower would also fold non-ASCII onto
// ASCII letters (U+212A KELVIN SIGN onto "k") and let a non-ASCII spelling
// match a pattern for a different name.
func lowerASCII(s string) string {
	b := []byte(s)
	for i, c := range b {
		if c >= 'A' && c <= 'Z' {
			b[i] = c + ('a' - 'A')
		}
	}
	return string(b)
}

// DNSEgressPolicyEnforceInAtunnel is the --dns-egress-policy mode that
// enforces an Actor's EgressPolicy on DNS queries in the worker DNS relay.
const DNSEgressPolicyEnforceInAtunnel = "enforce-in-atunnel"

// DNSEgressPolicyEnforceInPEP is the --dns-egress-policy mode in which the
// worker DNS relay applies no policy and the Actor's egress PEP decides
// whether a name may be resolved. It requires --doh-to-pep, which is what
// sends the queries to the PEP.
const DNSEgressPolicyEnforceInPEP = "enforce-in-pep"

// DNSEgressPolicyModes describes the accepted --dns-egress-policy values, for
// flag help text.
const DNSEgressPolicyModes = DNSEgressPolicyEnforceInAtunnel + " or " + DNSEgressPolicyEnforceInPEP

// ValidateDNSEgressPolicy checks the --dns-egress-policy flag value.
func ValidateDNSEgressPolicy(mode string) error {
	switch mode {
	case "":
		return errors.New("--dns-egress-policy is required")
	case DNSEgressPolicyEnforceInAtunnel, DNSEgressPolicyEnforceInPEP:
		return nil
	default:
		return fmt.Errorf("unsupported --dns-egress-policy %q (must be %s)", mode, DNSEgressPolicyModes)
	}
}

// ValidateDNSEgress checks the --dns-egress-policy and --doh-to-pep flag
// values together. dohToPEP sends the DNS queries that leave the worker to
// the Actor's egress PEP as DNS over HTTPS (RFC 8484). A PEP that never
// receives the queries cannot enforce a policy on them.
func ValidateDNSEgress(mode string, dohToPEP bool) error {
	if err := ValidateDNSEgressPolicy(mode); err != nil {
		return err
	}
	if mode == DNSEgressPolicyEnforceInPEP && !dohToPEP {
		return fmt.Errorf("--dns-egress-policy=%s requires --doh-to-pep", DNSEgressPolicyEnforceInPEP)
	}
	return nil
}
