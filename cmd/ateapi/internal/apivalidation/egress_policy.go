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

package apivalidation

import (
	"context"
	"fmt"
	"net/url"
	"strings"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/egresspolicy"
	"go.ate.dev/substrate/internal/preview"
	"k8s.io/apimachinery/pkg/api/operation"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

func ValidateCreateActorEgressPolicyRequest(ctx context.Context, gates *preview.Gates, req *ateapi.CreateActorEgressPolicyRequest) field.ErrorList {
	op := MakeCreateOp(ctx, gates)
	return Validate_CreateActorEgressPolicyRequest(ctx, op, nil, req, nil)
}

func ValidateGetActorEgressPolicyRequest(ctx context.Context, gates *preview.Gates, req *ateapi.GetActorEgressPolicyRequest) field.ErrorList {
	op := MakeCreateOp(ctx, gates)
	return Validate_GetActorEgressPolicyRequest(ctx, op, nil, req, nil)
}

func ValidateUpdateActorEgressPolicyRequest(ctx context.Context, gates *preview.Gates, req *ateapi.UpdateActorEgressPolicyRequest) field.ErrorList {
	op := MakeCreateOp(ctx, gates)
	return Validate_UpdateActorEgressPolicyRequest(ctx, op, nil, req, nil)
}

func ValidateDeleteActorEgressPolicyRequest(ctx context.Context, gates *preview.Gates, req *ateapi.DeleteActorEgressPolicyRequest) field.ErrorList {
	op := MakeCreateOp(ctx, gates)
	return Validate_DeleteActorEgressPolicyRequest(ctx, op, nil, req, nil)
}

func ValidateEgressPolicyUpdate(ctx context.Context, gates *preview.Gates, p *field.Path, newVal, oldVal *ateapi.EgressPolicy) field.ErrorList {
	op := MakeUpdateOp(ctx, gates)
	return Validate_EgressPolicy(ctx, op, p, newVal, oldVal)
}

func ValidateCustom_CreateActorEgressPolicyRequest(_ context.Context, _ operation.Operation, p *field.Path, req, _ *ateapi.CreateActorEgressPolicyRequest) field.ErrorList {
	return validateEgressPolicyParentAtespace(req.GetActor(), req.GetEgressPolicy(), p)
}

func ValidateCustom_UpdateActorEgressPolicyRequest(_ context.Context, _ operation.Operation, p *field.Path, req, _ *ateapi.UpdateActorEgressPolicyRequest) field.ErrorList {
	return validateEgressPolicyParentAtespace(req.GetActor(), req.GetEgressPolicy(), p)
}

func validateEgressPolicyParentAtespace(actor *ateapi.ObjectRef, policy *ateapi.EgressPolicy, p *field.Path) field.ErrorList {
	if actor == nil || actor.Atespace == "" {
		return nil // regular DV will handle it
	}
	actorAtespace := actor.GetAtespace()
	if policy == nil || policy.Metadata == nil || policy.Metadata.Atespace == "" {
		return nil // regular DV will handle it
	}
	policyAtespace := policy.GetMetadata().GetAtespace()
	if actorAtespace != policyAtespace {
		return field.ErrorList{
			field.Invalid(p.Child("egress_policy", "metadata", "atespace"), policyAtespace, "must match actor.atespace"),
		}
	}
	return nil
}

// ValidateCustom_EgressPolicy_Rules rejects two rules that tie on a pattern
// and a port, whatever their protocols: the gateway would have no way to pick
// one. Defaults are applied before validation, so an http rule left on 80
// and an https rule left on 443 never tie. It also rejects a token exchange
// whose token_url no https rule allows.
func ValidateCustom_EgressPolicy_Rules(_ context.Context, _ operation.Operation, p *field.Path, rules, _ []*ateapi.EgressRule) field.ErrorList {
	type key struct {
		pattern string
		port    portKey
	}
	type match struct {
		rule int
		path *field.Path
	}
	var errs field.ErrorList
	seen := map[key]match{}
	for i, rule := range rules {
		member, patterns, ports := ruleMatchFields(rule)
		if member == "" {
			continue // handled by the union check
		}
		for j, pattern := range patterns {
			path := p.Index(i).Child(member, "hostnames").Index(j)
			for _, port := range portKeysOf(ports) {
				k := key{pattern, port}
				prior, ok := seen[k]
				switch {
				case !ok:
					seen[k] = match{rule: i, path: path}
				case prior.rule != i: // a repeat within one rule is reported by the set check
					errs = append(errs, field.Invalid(path, pattern, fmt.Sprintf("ties with %s on %s", prior.path, port)))
				}
			}
		}
	}
	return append(errs, validateTokenURLsAllowed(p, rules)...)
}

// maxTokenExchanges bounds the token_exchange entries in one policy, since
// each costs a pass over every rule here.
const maxTokenExchanges = 16

func validateTokenURLsAllowed(p *field.Path, rules []*ateapi.EgressRule) field.ErrorList {
	type tokenURL struct {
		path *field.Path
		raw  string
	}
	var urls []tokenURL
	for i, rule := range rules {
		for _, leg := range []struct {
			name    string
			headers []*ateapi.CredentialHeader
		}{
			{"http", rule.GetHttp().GetEffects().GetReplaceHeaders()},
			{"https", rule.GetHttps().GetEffects().GetReplaceHeaders()},
		} {
			for j, inj := range leg.headers {
				if src := inj.GetTokenExchange(); src != nil {
					path := p.Index(i).Child(leg.name, "effects", "replace_headers").Index(j).Child("token_exchange", "token_url")
					urls = append(urls, tokenURL{path, src.GetTokenUrl()})
				}
			}
		}
	}
	if len(urls) > maxTokenExchanges {
		tooMany := field.TooMany(p, len(urls), maxTokenExchanges)
		tooMany.Detail = fmt.Sprintf("at most %d replace_headers entries may set token_exchange", maxTokenExchanges)
		return field.ErrorList{tooMany}
	}
	if len(urls) == 0 {
		return nil
	}
	// Invalid patterns are reported by the hostname checks.
	policy, _ := egresspolicy.Compile(&ateapi.EgressPolicy{Rules: rules})
	var errs field.ErrorList
	for _, u := range urls {
		dest, ok := egresspolicy.TokenURLDestination(u.raw)
		if !ok {
			continue // reported by the token_url format check
		}
		if !policy.EvaluateRequest(dest, true).Allowed {
			errs = append(errs, field.Invalid(u.path, u.raw, "host and port must be allowed by an https rule in this policy"))
		}
	}
	return errs
}

func ValidateCustom_EgressPolicyTemplate_Rules(ctx context.Context, op operation.Operation, p *field.Path, rules, oldRules []*ateapi.EgressRule) field.ErrorList {
	return ValidateCustom_EgressPolicy_Rules(ctx, op, p, rules, oldRules)
}

// ruleMatchFields is what a rule matches on: the union member, its hostnames,
// and its ports. Everything is empty for a rule that sets no member.
func ruleMatchFields(rule *ateapi.EgressRule) (member string, hostnames []string, ports *ateapi.Ports) {
	switch {
	case rule.GetHttp() != nil:
		return "http", rule.GetHttp().GetHostnames(), rule.GetHttp().GetPorts()
	case rule.GetHttps() != nil:
		return "https", rule.GetHttps().GetHostnames(), rule.GetHttps().GetPorts()
	case rule.GetTlsPassthrough() != nil:
		return "tls_passthrough", rule.GetTlsPassthrough().GetHostnames(), rule.GetTlsPassthrough().GetPorts()
	}
	return "", nil, nil
}

// portKey is one thing a Ports matches: a port number, or every port. Its
// String reads as "port 443" or "every port" in messages.
type portKey struct {
	number int32
	all    bool
}

func portKeysOf(ports *ateapi.Ports) []portKey {
	if ports.GetAll() != nil {
		return []portKey{{all: true}}
	}
	keys := make([]portKey, 0, len(ports.GetNumbers()))
	for _, n := range ports.GetNumbers() {
		keys = append(keys, portKey{number: n})
	}
	return keys
}

func (k portKey) String() string {
	if k.all {
		return "every port"
	}
	return fmt.Sprintf("port %d", k.number)
}

func ValidateCustom_HttpRule_Hostnames(_ context.Context, _ operation.Operation, p *field.Path, patterns, _ []string) field.ErrorList {
	return validateHostnamePatterns(patterns, p)
}

func ValidateCustom_HttpsRule_Hostnames(_ context.Context, _ operation.Operation, p *field.Path, patterns, _ []string) field.ErrorList {
	return validateHostnamePatterns(patterns, p)
}

func ValidateCustom_TlsPassthroughRule_Hostnames(_ context.Context, _ operation.Operation, p *field.Path, patterns, _ []string) field.ErrorList {
	return validateHostnamePatterns(patterns, p)
}

func ValidateCustom_HttpRuleEffects(_ context.Context, _ operation.Operation, p *field.Path, effects, _ *ateapi.HttpRuleEffects) field.ErrorList {
	var errs field.ErrorList
	if len(effects.GetReplaceHeaders()) == 0 {
		errs = append(errs, field.Required(p, "at least one effect must be specified"))
	}
	return errs
}

func ValidateCustom_HttpRuleEffects_ReplaceHeaders(_ context.Context, _ operation.Operation, p *field.Path, injections, _ []*ateapi.CredentialHeader) field.ErrorList {
	var errs field.ErrorList
	seenHeaders := map[string]bool{}
	for i, inj := range injections {
		if inj == nil {
			continue // handled by DV
		}
		norm := strings.ToLower(inj.Header)
		if seenHeaders[norm] {
			errs = append(errs, field.Duplicate(p.Index(i).Child("header"), inj.Header))
		}
		seenHeaders[norm] = true
	}
	return errs
}

// Validation uses the parsers the egress gateway matches with, so what the
// API accepts and what the gateway can evaluate cannot drift apart.
func validateHostnamePatterns(patterns []string, p *field.Path) field.ErrorList {
	var errs field.ErrorList
	for i, raw := range patterns {
		errs = append(errs, validateHostnamePattern(raw, p.Index(i))...)
	}
	return errs
}

func validateHostnamePattern(raw string, p *field.Path) field.ErrorList {
	if raw == "" {
		return field.ErrorList{field.Required(p, "")}
	}
	if _, err := egresspolicy.ParseHostnamePattern(raw); err != nil {
		return field.ErrorList{
			field.Invalid(p, raw, `must be a DNS hostname, optionally with a complete leftmost-label wildcard, or "*"`),
		}
	}
	return nil
}

func ValidateCustom_CredentialHeader_CredentialUri(_ context.Context, _ operation.Operation, p *field.Path, uri, _ *string) field.ErrorList {
	if !validCredentialURI(*uri) {
		return field.ErrorList{
			field.Invalid(p, *uri, "must be ate-secret://<provider-class>/<provider-name>/<provider-specific-tail>"),
		}
	}
	return nil
}

func ValidateCustom_TokenExchangeSource_TokenUrl(_ context.Context, _ operation.Operation, p *field.Path, raw, _ *string) field.ErrorList {
	if _, ok := egresspolicy.TokenURLDestination(*raw); !ok {
		return field.ErrorList{
			field.Invalid(p, *raw, "must be an https URL with a DNS hostname and no userinfo, query, or fragment"),
		}
	}
	return nil
}

func ValidateCustom_TokenExchangeSource_Resources(_ context.Context, _ operation.Operation, p *field.Path, resources, _ []string) field.ErrorList {
	var errs field.ErrorList
	for i, raw := range resources {
		if !validResourceURI(raw) {
			errs = append(errs, field.Invalid(p.Index(i), raw, "must be an absolute URI without a fragment"))
		}
	}
	return errs
}

func ValidateCustom_TokenExchangeSource_Scopes(_ context.Context, _ operation.Operation, p *field.Path, scopes, _ []string) field.ErrorList {
	var errs field.ErrorList
	for i, scope := range scopes {
		if !validScopeToken(scope) {
			errs = append(errs, field.Invalid(p.Index(i), scope, `must be printable ASCII without spaces, '"', or '\'`))
		}
	}
	return errs
}

// reservedTokenExchangeParams are the RFC 8693 section 2.1 form parameters
// managed by structured fields on TokenExchangeSource.
var reservedTokenExchangeParams = map[string]bool{
	"grant_type":           true,
	"subject_token":        true,
	"subject_token_type":   true,
	"actor_token":          true,
	"actor_token_type":     true,
	"resource":             true,
	"audience":             true,
	"scope":                true,
	"requested_token_type": true,
}

func ValidateCustom_TokenExchangeSource_AdditionalParameters(_ context.Context, _ operation.Operation, p *field.Path, params, _ []*ateapi.FormEntry) field.ErrorList {
	var errs field.ErrorList
	for i, entry := range params {
		if entry == nil {
			continue
		}
		if reservedTokenExchangeParams[entry.Key] {
			errs = append(errs, field.Invalid(p.Index(i).Child("key"), entry.Key, "is a reserved RFC 8693 parameter name"))
		}
	}
	return errs
}

// validResourceURI reports whether raw is an RFC 3986 section 4.3 absolute URI
// without a fragment (RFC 8693 section 2.1).
func validResourceURI(raw string) bool {
	if raw == "" || strings.ContainsRune(raw, '#') || strings.ContainsAny(raw, " \t\r\n") {
		return false
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme == "" {
		return false
	}
	return u.Host != "" || u.Path != "" || u.Opaque != ""
}

// validScopeToken reports whether scope holds only RFC 6749 scope-token
// characters, which exclude the space that joins scopes in a request.
func validScopeToken(scope string) bool {
	for _, c := range []byte(scope) {
		if c < 0x21 || c > 0x7e || c == '"' || c == '\\' {
			return false
		}
	}
	return true
}

func validCredentialURI(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "ate-secret" || u.Host == "" || u.Host != u.Hostname() || u.User != nil || u.RawQuery != "" || u.Fragment != "" || len(validation.IsDNS1123Subdomain(u.Host)) != 0 {
		return false
	}
	escapedPath := u.EscapedPath()
	// Reject percent-encoding in the path of secret uri.
	if escapedPath != u.Path {
		return false
	}
	if !strings.HasPrefix(escapedPath, "/") || strings.HasSuffix(escapedPath, "/") {
		return false
	}
	parts := strings.Split(strings.TrimPrefix(escapedPath, "/"), "/")
	if len(parts) < 2 {
		return false
	}
	for _, part := range parts {
		if part == "" {
			return false
		}
	}
	return true
}
