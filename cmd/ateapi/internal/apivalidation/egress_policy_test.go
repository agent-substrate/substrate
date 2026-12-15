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
	"strings"
	"testing"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/defaults"
	"go.ate.dev/substrate/internal/preview"
	"go.ate.dev/substrate/internal/resources"
	"google.golang.org/protobuf/proto"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

func validEgressPolicy() *ateapi.EgressPolicy {
	return &ateapi.EgressPolicy{
		Metadata: &ateapi.ResourceMetadata{Atespace: testAtespace, Name: "default"},
		Rules: []*ateapi.EgressRule{{
			Http: &ateapi.HttpRule{
				Hostnames: []string{"api.example.com"},
				Effects: &ateapi.HttpRuleEffects{
					ReplaceHeaders: []*ateapi.CredentialHeader{{
						Header:        "Authorization",
						Prefix:        "Bearer ",
						CredentialUri: "ate-secret://kubernetes.io/provider/ns/name",
					}},
				},
			},
		}},
	}
}

// actorJWTHeader is an Authorization header replaced with a 900-second actor
// JWT for audiences.
func actorJWTHeader(audiences ...string) *ateapi.CredentialHeader {
	return &ateapi.CredentialHeader{
		Header:   "Authorization",
		Prefix:   "Bearer ",
		ActorJwt: &ateapi.ActorJwtSource{Audiences: audiences, ExpirationSeconds: 900},
	}
}

// tokenExchangeHeader is an Authorization header replaced with a token
// exchanged at tokenURL.
func tokenExchangeHeader(tokenURL string, scopes ...string) *ateapi.CredentialHeader {
	return &ateapi.CredentialHeader{
		Header: "Authorization",
		Prefix: "Bearer ",
		TokenExchange: &ateapi.TokenExchangeSource{
			TokenUrl:        tokenURL,
			SubjectActorJwt: &ateapi.ActorJwtSource{Audiences: []string{"https://sts.example.com"}, ExpirationSeconds: 900},
			Scopes:          scopes,
		},
	}
}

func TestValidateCreateActorEgressPolicyRequest(t *testing.T) {
	validReq := func() *ateapi.CreateActorEgressPolicyRequest {
		return &ateapi.CreateActorEgressPolicyRequest{
			Actor:        &ateapi.ObjectRef{Atespace: testAtespace, Name: "actor"},
			EgressPolicy: validEgressPolicy(),
		}
	}

	tests := []struct {
		name string
		req  *ateapi.CreateActorEgressPolicyRequest
		want field.ErrorList
	}{{
		name: "valid",
		req:  validReq(),
	}, {
		name: "HTTPS client certificate",
		req: func() *ateapi.CreateActorEgressPolicyRequest {
			r := validReq()
			r.EgressPolicy.Rules = []*ateapi.EgressRule{{Https: &ateapi.HttpsRule{
				Hostnames: []string{"api.example.com"},
				TlsEffects: &ateapi.HttpsUpstreamTlsEffects{
					ClientCertificate: &ateapi.ClientCertificateSource{ActorCertificate: &ateapi.ActorClientCertificateSource{KeyType: ateapi.ActorCertificateKeyType_ACTOR_CERTIFICATE_KEY_TYPE_ECDSA_P384}},
				},
			}}}
			return r
		}(),
	}, {
		name: "missing actor",
		req: func() *ateapi.CreateActorEgressPolicyRequest {
			r := validReq()
			r.Actor = nil
			return r
		}(),
		want: field.ErrorList{
			field.Required(field.NewPath("actor"), ""),
		},
	}, {
		name: "missing actor atespace",
		req: func() *ateapi.CreateActorEgressPolicyRequest {
			r := validReq()
			r.Actor.Atespace = ""
			return r
		}(),
		want: field.ErrorList{
			field.Required(field.NewPath("actor", "atespace"), ""),
		},
	}, {
		name: "invalid actor atespace",
		req: func() *ateapi.CreateActorEgressPolicyRequest {
			r := validReq()
			r.Actor.Atespace = "invalid value"
			return r
		}(),
		want: field.ErrorList{
			field.Invalid(field.NewPath("actor", "atespace"), nil, "").WithOrigin("format=k8s-short-name"),
			field.Invalid(field.NewPath("egress_policy", "metadata", "atespace"), nil, ""),
		},
	}, {
		name: "missing actor name",
		req: func() *ateapi.CreateActorEgressPolicyRequest {
			r := validReq()
			r.Actor.Name = ""
			return r
		}(),
		want: field.ErrorList{
			field.Required(field.NewPath("actor", "name"), ""),
		},
	}, {
		name: "invalid actor name",
		req: func() *ateapi.CreateActorEgressPolicyRequest {
			r := validReq()
			r.Actor.Name = "invalid value"
			return r
		}(),
		want: field.ErrorList{
			field.Invalid(field.NewPath("actor", "name"), nil, "").WithOrigin("format=k8s-short-name"),
		},
	}, {
		name: "missing policy",
		req: func() *ateapi.CreateActorEgressPolicyRequest {
			r := validReq()
			r.EgressPolicy = nil
			return r
		}(),
		want: field.ErrorList{
			field.Required(field.NewPath("egress_policy"), ""),
		},
	}, {
		name: "missing metadata",
		req: func() *ateapi.CreateActorEgressPolicyRequest {
			r := validReq()
			r.EgressPolicy.Metadata = nil
			return r
		}(),
		want: field.ErrorList{
			field.Required(field.NewPath("egress_policy", "metadata"), ""),
		},
	}, {
		name: "missing policy atespace",
		req: func() *ateapi.CreateActorEgressPolicyRequest {
			r := validReq()
			r.EgressPolicy.Metadata.Atespace = ""
			return r
		}(),
		want: field.ErrorList{
			field.Required(field.NewPath("egress_policy", "metadata", "atespace"), ""),
		},
	}, {
		name: "missing default name",
		req: func() *ateapi.CreateActorEgressPolicyRequest {
			r := validReq()
			r.EgressPolicy.Metadata.Name = ""
			return r
		}(),
		want: field.ErrorList{
			field.Required(field.NewPath("egress_policy", "metadata", "name"), ""),
		},
	}, {
		name: "wrong policy name",
		req: func() *ateapi.CreateActorEgressPolicyRequest {
			r := validReq()
			r.EgressPolicy.Metadata.Name = "other"
			return r
		}(),
		want: field.ErrorList{
			field.Invalid(field.NewPath("egress_policy", "metadata", "name"), "other", `must be "default"`).WithOrigin("format=ate-singleton-name"),
		},
	}, {
		name: "mismatched policy atespace",
		req: func() *ateapi.CreateActorEgressPolicyRequest {
			r := validReq()
			r.EgressPolicy.Metadata.Atespace = "other"
			return r
		}(),
		want: field.ErrorList{
			field.Invalid(field.NewPath("egress_policy", "metadata", "atespace"), "other", "must match actor.atespace"),
		},
	}}
	gates := preview.NewForTest(t, string(preview.GateEgressClientCertificates))
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assertValidateErr(t, ValidateCreateActorEgressPolicyRequest(context.Background(), gates, tc.req), tc.want)
		})
	}
}

func TestValidateClientCertificateSource(t *testing.T) {
	req := func(source *ateapi.ClientCertificateSource) *ateapi.CreateActorEgressPolicyRequest {
		return &ateapi.CreateActorEgressPolicyRequest{
			Actor: &ateapi.ObjectRef{Atespace: testAtespace, Name: "actor"},
			EgressPolicy: &ateapi.EgressPolicy{
				Metadata: &ateapi.ResourceMetadata{Atespace: testAtespace, Name: resources.SingletonName},
				Rules: []*ateapi.EgressRule{{Https: &ateapi.HttpsRule{
					Hostnames:  []string{"api.example.com"},
					TlsEffects: &ateapi.HttpsUpstreamTlsEffects{ClientCertificate: source}}}},
			},
		}
	}
	for _, tt := range []struct {
		name    string
		source  *ateapi.ClientCertificateSource
		wantErr bool
	}{
		{name: "actor certificate", source: &ateapi.ClientCertificateSource{ActorCertificate: &ateapi.ActorClientCertificateSource{KeyType: ateapi.ActorCertificateKeyType_ACTOR_CERTIFICATE_KEY_TYPE_ECDSA_P384}}},
		{name: "missing actor certificate key type", source: &ateapi.ClientCertificateSource{ActorCertificate: &ateapi.ActorClientCertificateSource{}}, wantErr: true},
		{name: "unknown actor certificate key type", source: &ateapi.ClientCertificateSource{ActorCertificate: &ateapi.ActorClientCertificateSource{KeyType: 2}}, wantErr: true},
		{name: "provider certificate", source: &ateapi.ClientCertificateSource{CredentialProviderBundle: &ateapi.ClientCertificateProviderBundle{CredentialUri: "ate-secret://k8s.io/default/ns/cert/client.pem"}}},
		{name: "missing client certificate", wantErr: true},
		{name: "missing source", source: &ateapi.ClientCertificateSource{}, wantErr: true},
		{name: "both sources", source: &ateapi.ClientCertificateSource{
			ActorCertificate:         &ateapi.ActorClientCertificateSource{KeyType: ateapi.ActorCertificateKeyType_ACTOR_CERTIFICATE_KEY_TYPE_ECDSA_P384},
			CredentialProviderBundle: &ateapi.ClientCertificateProviderBundle{CredentialUri: "ate-secret://k8s.io/default/ns/cert/client.pem"},
		}, wantErr: true},
		{name: "empty credential URI", source: &ateapi.ClientCertificateSource{CredentialProviderBundle: &ateapi.ClientCertificateProviderBundle{}}, wantErr: true},
		{name: "invalid provider URI", source: &ateapi.ClientCertificateSource{CredentialProviderBundle: &ateapi.ClientCertificateProviderBundle{CredentialUri: "https://example.com/client.pem"}}, wantErr: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			errs := ValidateCreateActorEgressPolicyRequest(context.Background(), preview.NewForTest(t, string(preview.GateEgressClientCertificates)), req(tt.source))
			if got := len(errs) != 0; got != tt.wantErr {
				t.Fatalf("validation errors = %v, want error = %v", errs, tt.wantErr)
			}
		})
	}
}

func TestValidateGetActorEgressPolicyRequest(t *testing.T) {
	validReq := func() *ateapi.GetActorEgressPolicyRequest {
		return &ateapi.GetActorEgressPolicyRequest{
			Actor: &ateapi.ObjectRef{Atespace: testAtespace, Name: "actor"},
			Name:  resources.SingletonName,
		}
	}
	tests := []struct {
		name string
		req  *ateapi.GetActorEgressPolicyRequest
		want field.ErrorList
	}{{
		name: "valid",
		req:  validReq(),
	}, {
		name: "missing actor",
		req:  &ateapi.GetActorEgressPolicyRequest{Name: resources.SingletonName},
		want: field.ErrorList{
			field.Required(field.NewPath("actor"), ""),
		},
	}, {
		name: "missing atespace",
		req: func() *ateapi.GetActorEgressPolicyRequest {
			r := validReq()
			r.Actor.Atespace = ""
			return r
		}(),
		want: field.ErrorList{
			field.Required(field.NewPath("actor", "atespace"), ""),
		},
	}, {
		name: "invalid atespace",
		req: func() *ateapi.GetActorEgressPolicyRequest {
			r := validReq()
			r.Actor.Atespace = "invalid value"
			return r
		}(),
		want: field.ErrorList{
			field.Invalid(field.NewPath("actor", "atespace"), nil, "").WithOrigin("format=k8s-short-name"),
		},
	}, {
		name: "missing name",
		req: func() *ateapi.GetActorEgressPolicyRequest {
			r := validReq()
			r.Actor.Name = ""
			return r
		}(),
		want: field.ErrorList{
			field.Required(field.NewPath("actor", "name"), ""),
		},
	}, {
		name: "invalid name",
		req: func() *ateapi.GetActorEgressPolicyRequest {
			r := validReq()
			r.Actor.Name = "invalid value"
			return r
		}(),
		want: field.ErrorList{
			field.Invalid(field.NewPath("actor", "name"), nil, "").WithOrigin("format=k8s-short-name"),
		},
	}, {
		name: "missing singleton name",
		req: func() *ateapi.GetActorEgressPolicyRequest {
			r := validReq()
			r.Name = ""
			return r
		}(),
		want: field.ErrorList{
			field.Required(field.NewPath("name"), ""),
		},
	}, {
		name: "wrong singleton name",
		req: func() *ateapi.GetActorEgressPolicyRequest {
			r := validReq()
			r.Name = "other"
			return r
		}(),
		want: field.ErrorList{
			field.Invalid(field.NewPath("name"), nil, "").WithOrigin("format=ate-singleton-name"),
		},
	}}
	gates := preview.NewForTest(t)
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assertValidateErr(t, ValidateGetActorEgressPolicyRequest(context.Background(), gates, tc.req), tc.want)
		})
	}
}

func TestValidateUpdateActorEgressPolicyRequest(t *testing.T) {
	validReq := func() *ateapi.UpdateActorEgressPolicyRequest {
		return &ateapi.UpdateActorEgressPolicyRequest{
			Actor:        &ateapi.ObjectRef{Atespace: testAtespace, Name: "actor"},
			EgressPolicy: validEgressPolicy(),
		}
	}
	tests := []struct {
		name string
		req  *ateapi.UpdateActorEgressPolicyRequest
		want field.ErrorList
	}{{
		name: "valid",
		req:  validReq(),
	}, {
		name: "missing actor",
		req: func() *ateapi.UpdateActorEgressPolicyRequest {
			r := validReq()
			r.Actor = nil
			return r
		}(),
		want: field.ErrorList{
			field.Required(field.NewPath("actor"), ""),
		},
	}, {
		name: "missing policy",
		req: func() *ateapi.UpdateActorEgressPolicyRequest {
			r := validReq()
			r.EgressPolicy = nil
			return r
		}(),
		want: field.ErrorList{
			field.Required(field.NewPath("egress_policy"), ""),
		},
	}, {
		name: "mismatched atespace",
		req: func() *ateapi.UpdateActorEgressPolicyRequest {
			r := validReq()
			r.EgressPolicy.Metadata.Atespace = "other"
			return r
		}(),
		want: field.ErrorList{
			field.Invalid(field.NewPath("egress_policy", "metadata", "atespace"), "other", "must match actor.atespace"),
		},
	}, {
		name: "invalid rule",
		req: func() *ateapi.UpdateActorEgressPolicyRequest {
			r := validReq()
			r.EgressPolicy.Rules[0].Http.Hostnames = nil
			return r
		}(),
		want: field.ErrorList{
			field.Required(field.NewPath("egress_policy", "rules").Index(0).Child("http", "hostnames"), ""),
		},
	}, {
		// An update has to fix an ill-formed URI, even one the policy already stores.
		name: "ill-formed credential URI",
		req: func() *ateapi.UpdateActorEgressPolicyRequest {
			r := validReq()
			r.EgressPolicy.Rules[0].Http.Effects.ReplaceHeaders[0].CredentialUri = "ATE-SECRET://kubernetes.io/provider/ns/name"
			return r
		}(),
		want: field.ErrorList{
			field.Invalid(field.NewPath("egress_policy", "rules").Index(0).Child("http", "effects", "replace_headers").Index(0).Child("credential_uri"), nil, ""),
		},
	}}
	gates := preview.NewForTest(t)
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assertValidateErr(t, ValidateUpdateActorEgressPolicyRequest(context.Background(), gates, tc.req), tc.want)
		})
	}
}

func TestValidateDeleteActorEgressPolicyRequest(t *testing.T) {
	validReq := func() *ateapi.DeleteActorEgressPolicyRequest {
		return &ateapi.DeleteActorEgressPolicyRequest{
			Actor: &ateapi.ObjectRef{Atespace: testAtespace, Name: "actor"},
			Name:  resources.SingletonName,
		}
	}
	tests := []struct {
		name string
		req  *ateapi.DeleteActorEgressPolicyRequest
		want field.ErrorList
	}{{
		name: "valid",
		req:  validReq(),
	}, {
		name: "missing actor",
		req:  &ateapi.DeleteActorEgressPolicyRequest{Name: resources.SingletonName},
		want: field.ErrorList{
			field.Required(field.NewPath("actor"), ""),
		},
	}, {
		name: "missing atespace",
		req: func() *ateapi.DeleteActorEgressPolicyRequest {
			r := validReq()
			r.Actor.Atespace = ""
			return r
		}(),
		want: field.ErrorList{
			field.Required(field.NewPath("actor", "atespace"), ""),
		},
	}, {
		name: "invalid atespace",
		req: func() *ateapi.DeleteActorEgressPolicyRequest {
			r := validReq()
			r.Actor.Atespace = "invalid value"
			return r
		}(),
		want: field.ErrorList{
			field.Invalid(field.NewPath("actor", "atespace"), nil, "").WithOrigin("format=k8s-short-name"),
		},
	}, {
		name: "missing name",
		req: func() *ateapi.DeleteActorEgressPolicyRequest {
			r := validReq()
			r.Actor.Name = ""
			return r
		}(),
		want: field.ErrorList{
			field.Required(field.NewPath("actor", "name"), ""),
		},
	}, {
		name: "invalid name",
		req: func() *ateapi.DeleteActorEgressPolicyRequest {
			r := validReq()
			r.Actor.Name = "invalid value"
			return r
		}(),
		want: field.ErrorList{
			field.Invalid(field.NewPath("actor", "name"), nil, "").WithOrigin("format=k8s-short-name"),
		},
	}, {
		name: "missing singleton name",
		req: func() *ateapi.DeleteActorEgressPolicyRequest {
			r := validReq()
			r.Name = ""
			return r
		}(),
		want: field.ErrorList{
			field.Required(field.NewPath("name"), ""),
		},
	}, {
		name: "wrong singleton name",
		req: func() *ateapi.DeleteActorEgressPolicyRequest {
			r := validReq()
			r.Name = "other"
			return r
		}(),
		want: field.ErrorList{
			field.Invalid(field.NewPath("name"), nil, "").WithOrigin("format=ate-singleton-name"),
		},
	}}
	gates := preview.NewForTest(t)
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assertValidateErr(t, ValidateDeleteActorEgressPolicyRequest(context.Background(), gates, tc.req), tc.want)
		})
	}
}

func TestValidateEgressPolicyRules(t *testing.T) {
	root := field.NewPath("egress_policy")
	rules := root.Child("rules")
	rule := rules.Index(0)
	httpRule := rule.Child("http")
	pattern := httpRule.Child("hostnames").Index(0)
	ports := httpRule.Child("ports")
	staticHeader := httpRule.Child("effects", "replace_headers").Index(0)
	httpsHeader := rule.Child("https", "effects", "replace_headers").Index(0)
	const badPattern = `must be a DNS hostname, optionally with a complete leftmost-label wildcard, or "*"`
	validReq := func() *ateapi.CreateActorEgressPolicyRequest {
		return &ateapi.CreateActorEgressPolicyRequest{
			Actor:        &ateapi.ObjectRef{Atespace: testAtespace, Name: "actor"},
			EgressPolicy: validEgressPolicy(),
		}
	}
	withoutEffects := func(p *ateapi.EgressPolicy) { p.Rules[0].Http.Effects = nil }
	trivialHTTPRule := func(hostname string) *ateapi.EgressRule {
		return &ateapi.EgressRule{Http: &ateapi.HttpRule{Hostnames: []string{hostname}}}
	}
	httpsRule := func(ports *ateapi.Ports, patterns ...string) *ateapi.EgressRule {
		return &ateapi.EgressRule{Https: &ateapi.HttpsRule{Hostnames: patterns, Ports: ports}}
	}
	passthroughRule := func(ports *ateapi.Ports, patterns ...string) *ateapi.EgressRule {
		return &ateapi.EgressRule{TlsPassthrough: &ateapi.TlsPassthroughRule{Hostnames: patterns, Ports: ports}}
	}
	tcpRule := func(ports *ateapi.Ports, names ...string) *ateapi.EgressRule {
		return &ateapi.EgressRule{Tcp: &ateapi.TcpRule{Hostnames: names, Ports: ports}}
	}
	portNumbers := func(numbers ...int32) *ateapi.Ports { return &ateapi.Ports{Numbers: numbers} }
	allPorts := func() *ateapi.Ports { return &ateapi.Ports{All: &ateapi.AllPorts{}} }
	// tokenExchangeRule is an https rule for api.example.com that replaces h.
	tokenExchangeRule := func(h *ateapi.CredentialHeader) *ateapi.EgressRule {
		return &ateapi.EgressRule{Https: &ateapi.HttpsRule{
			Hostnames: []string{"api.example.com"},
			Effects:   &ateapi.HttpRuleEffects{ReplaceHeaders: []*ateapi.CredentialHeader{h}},
		}}
	}

	tests := []struct {
		name   string
		mutate func(*ateapi.EgressPolicy)
		want   field.ErrorList
	}{{
		name: "valid",
	}, {
		name: "no rules",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules = nil
		},
	}, {
		name: "many rules",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules = nil
			for i := range 256 {
				p.Rules = append(p.Rules, trivialHTTPRule(fmt.Sprintf("api%d.example.com", i)))
			}
		},
	}, {
		name: "too many rules",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules = nil
			for i := range 257 {
				p.Rules = append(p.Rules, trivialHTTPRule(fmt.Sprintf("api%d.example.com", i)))
			}
		},
		want: field.ErrorList{
			field.TooMany(rules, 257, 256).WithOrigin("maxItems"),
		},
	}, {
		name: "nil rule",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0] = nil
		},
		want: field.ErrorList{
			field.Required(rule, ""),
		},
	}, {
		name: "no protocol",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0] = &ateapi.EgressRule{}
		},
		want: field.ErrorList{
			field.Invalid(rule, nil, "one of").WithOrigin("union"),
		},
	}, {
		name: "two protocols",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0].Https = &ateapi.HttpsRule{Hostnames: []string{"api.example.com"}}
		},
		want: field.ErrorList{
			field.Invalid(rule, nil, "one of").WithOrigin("union"),
		},
	}, {
		name: "https rule",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0] = httpsRule(portNumbers(443, 8443), "api.example.com", "*.example.org")
		},
	}, {
		name: "tls passthrough rule",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0] = passthroughRule(portNumbers(443), "api.example.com", "*")
		},
	}, {
		name: "tls passthrough rule without ports",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0] = passthroughRule(nil, "api.example.com")
		},
		want: field.ErrorList{
			field.Required(rule.Child("tls_passthrough", "ports"), ""),
		},
	}, {
		name: "tcp rule",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0] = tcpRule(portNumbers(22, 5432), "github.com", "db.example.com")
		},
	}, {
		name: "tcp rule on every port",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0] = tcpRule(allPorts(), "db.example.com")
		},
	}, {
		name: "tcp rule without ports",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0] = tcpRule(nil, "db.example.com")
		},
		want: field.ErrorList{
			field.Required(rule.Child("tcp", "ports"), ""),
		},
	}, {
		name: "tcp rule without names",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0] = tcpRule(portNumbers(22))
		},
		want: field.ErrorList{
			field.Required(rule.Child("tcp", "hostnames"), ""),
		},
	}, {
		name: "tcp rule with an empty name",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0] = tcpRule(portNumbers(22), "")
		},
		want: field.ErrorList{
			field.Required(rule.Child("tcp", "hostnames").Index(0), ""),
		},
	}, {
		name: "tcp rule with a repeated name",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0] = tcpRule(portNumbers(22), "github.com", "github.com")
		},
		want: field.ErrorList{
			field.Duplicate(rule.Child("tcp", "hostnames").Index(1), "github.com"),
		},
	}, {
		name: "tcp rule with wildcards",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0] = tcpRule(portNumbers(5432), "db.example.com", "*.example.com", "*")
		},
		want: field.ErrorList{
			field.Invalid(rule.Child("tcp", "hostnames").Index(1), "*.example.com", ""),
			field.Invalid(rule.Child("tcp", "hostnames").Index(2), "*", ""),
		},
	}, {
		name: "tcp rule with invalid names",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0] = tcpRule(portNumbers(22), "10.0.0.1", "ssh://github.com", "GitHub.com", "github.com.")
		},
		want: field.ErrorList{
			field.Invalid(rule.Child("tcp", "hostnames").Index(0), "10.0.0.1", ""),
			field.Invalid(rule.Child("tcp", "hostnames").Index(1), "ssh://github.com", ""),
			field.Invalid(rule.Child("tcp", "hostnames").Index(2), "GitHub.com", ""),
			field.Invalid(rule.Child("tcp", "hostnames").Index(3), "github.com.", ""),
		},
	}, {
		name: "tcp and https rules tie on a name and port",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules = append(p.Rules, httpsRule(nil, "api.example.com"), tcpRule(portNumbers(443), "api.example.com"))
		},
		want: field.ErrorList{
			field.Invalid(rules.Index(2).Child("tcp", "hostnames").Index(0), "api.example.com", ""),
		},
	}, {
		name: "tcp and tls passthrough rules tie on every port",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules = append(p.Rules, passthroughRule(allPorts(), "db.example.com"), tcpRule(allPorts(), "db.example.com"))
		},
		want: field.ErrorList{
			field.Invalid(rules.Index(2).Child("tcp", "hostnames").Index(0), "db.example.com", ""),
		},
	}, {
		name: "two tcp rules tie on a name and port",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules = append(p.Rules, tcpRule(portNumbers(22), "github.com"), tcpRule(portNumbers(22, 2222), "github.com"))
		},
		want: field.ErrorList{
			field.Invalid(rules.Index(2).Child("tcp", "hostnames").Index(0), "github.com", ""),
		},
	}, {
		name: "tcp and https rules on one name, different ports",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules = append(p.Rules, httpsRule(nil, "github.com"), tcpRule(portNumbers(22), "github.com"))
		},
	}, {
		name: "tcp on every port and https on 443 for one name",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules = append(p.Rules, httpsRule(nil, "db.example.com"), tcpRule(allPorts(), "db.example.com"))
		},
	}, {
		name: "tcp on a name a wildcard https rule covers",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules = append(p.Rules, httpsRule(nil, "*.example.com"), tcpRule(portNumbers(443), "db.example.com"))
		},
	}, {
		name: "empty pattern list",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0].Http.Hostnames = nil
			withoutEffects(p)
		},
		want: field.ErrorList{
			field.Required(httpRule.Child("hostnames"), ""),
		},
	}, {
		name: "long pattern list",
		mutate: func(p *ateapi.EgressPolicy) {
			var pats []string
			for i := range 256 {
				pats = append(pats, fmt.Sprintf("api%d.example.com", i))
			}
			p.Rules[0].Http.Hostnames = pats
			withoutEffects(p)
		},
	}, {
		name: "too-long pattern list",
		mutate: func(p *ateapi.EgressPolicy) {
			var pats []string
			for i := range 257 {
				pats = append(pats, fmt.Sprintf("api%d.example.com", i))
			}
			p.Rules[0].Http.Hostnames = pats
			withoutEffects(p)
		},
		want: field.ErrorList{
			field.TooMany(httpRule.Child("hostnames"), 257, 256).WithOrigin("maxItems"),
		},
	}, {
		name: "missing pattern",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0].Http.Hostnames[0] = ""
			withoutEffects(p)
		},
		want: field.ErrorList{
			field.Required(pattern, ""),
		},
	}, {
		name: "duplicate pattern",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0].Http.Hostnames = append(p.Rules[0].Http.Hostnames, "api.example.com")
		},
		want: field.ErrorList{
			field.Duplicate(httpRule.Child("hostnames").Index(1), "api.example.com"),
		},
	}, {
		name: "invalid pattern",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0].Http.Hostnames[0] = "https://example.com"
		},
		want: field.ErrorList{
			field.Invalid(pattern, "https://example.com", badPattern),
		},
	}, {
		name: "uppercase pattern",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0].Http.Hostnames[0] = "API.EXAMPLE.COM"
		},
		want: field.ErrorList{
			field.Invalid(pattern, "API.EXAMPLE.COM", badPattern),
		},
	}, {
		name: "pattern with trailing dot",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0].Http.Hostnames[0] = "api.example.com."
		},
		want: field.ErrorList{
			field.Invalid(pattern, "api.example.com.", badPattern),
		},
	}, {
		name: "IP literal pattern",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0].Http.Hostnames[0] = "192.0.2.1"
		},
		want: field.ErrorList{
			field.Invalid(pattern, "192.0.2.1", badPattern),
		},
	}, {
		name: "pattern with port",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0].Http.Hostnames[0] = "example.com:443"
		},
		want: field.ErrorList{
			field.Invalid(pattern, "example.com:443", badPattern),
		},
	}, {
		name: "wildcard without effects",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0].Http.Hostnames[0] = "*.example.com"
			withoutEffects(p)
		},
	}, {
		name: "wildcard with effects",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0].Http.Hostnames[0] = "*.example.com"
		},
	}, {
		name: "star pattern",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0].Http.Hostnames[0] = "*"
		},
	}, {
		name: "invalid wildcard",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0].Http.Hostnames[0] = "api.*.example.com"
		},
		want: field.ErrorList{
			field.Invalid(pattern, "api.*.example.com", badPattern),
		},
	}, {
		name: "invalid sni pattern",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0] = passthroughRule(portNumbers(443), "*example.com")
		},
		want: field.ErrorList{
			field.Invalid(rule.Child("tls_passthrough", "hostnames").Index(0), "*example.com", badPattern),
		},
	}, {
		name: "ports",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0].Http.Ports = portNumbers(80, 8080)
		},
	}, {
		name: "any port",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0].Http.Ports = allPorts()
		},
	}, {
		name: "all and numbers together",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0].Http.Ports = &ateapi.Ports{All: &ateapi.AllPorts{}, Numbers: []int32{80}}
		},
		want: field.ErrorList{
			field.Invalid(ports, nil, "one of").WithOrigin("union"),
		},
	}, {
		name: "empty ports",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0].Http.Ports = &ateapi.Ports{}
		},
		want: field.ErrorList{
			field.Invalid(ports, nil, "one of").WithOrigin("union"),
		},
	}, {
		name: "empty numbers",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0].Http.Ports = &ateapi.Ports{Numbers: []int32{}}
		},
		want: field.ErrorList{
			field.Invalid(ports, nil, "one of").WithOrigin("union"),
		},
	}, {
		name: "port zero",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0].Http.Ports = portNumbers(0)
		},
		want: field.ErrorList{
			field.Invalid(ports.Child("numbers").Index(0), int32(0), "").WithOrigin("minimum"),
		},
	}, {
		name: "port out of range",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0].Http.Ports = portNumbers(65536)
		},
		want: field.ErrorList{
			field.Invalid(ports.Child("numbers").Index(0), int32(65536), "").WithOrigin("maximum"),
		},
	}, {
		name: "duplicate port",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0].Http.Ports = portNumbers(80, 80)
		},
		want: field.ErrorList{
			field.Duplicate(ports.Child("numbers").Index(1), int32(80)),
		},
	}, {
		name: "too many ports",
		mutate: func(p *ateapi.EgressPolicy) {
			var many []int32
			for i := range 17 {
				many = append(many, int32(8000+i))
			}
			p.Rules[0].Http.Ports = portNumbers(many...)
		},
		want: field.ErrorList{
			field.TooMany(ports.Child("numbers"), 17, 16).WithOrigin("maxItems"),
		},
	}, {
		name: "negative https port",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0] = httpsRule(portNumbers(-1), "api.example.com")
		},
		want: field.ErrorList{
			field.Invalid(rule.Child("https", "ports", "numbers").Index(0), int32(-1), "").WithOrigin("minimum"),
		},
	}, {
		name: "tls passthrough with empty ports",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0] = passthroughRule(&ateapi.Ports{}, "*")
		},
		want: field.ErrorList{
			field.Invalid(rule.Child("tls_passthrough", "ports"), nil, "one of").WithOrigin("union"),
		},
	}, {
		name: "same pattern on different ports",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules = append(p.Rules, &ateapi.EgressRule{Http: &ateapi.HttpRule{Hostnames: []string{"api.example.com"}, Ports: portNumbers(8080)}})
		},
	}, {
		name: "same pattern on the default port ties",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules = append(p.Rules, trivialHTTPRule("api.example.com"))
		},
		want: field.ErrorList{
			field.Invalid(rules.Index(1).Child("http", "hostnames").Index(0), "api.example.com", `ties with egress_policy.rules[0].http.hostnames[0] on port 80`),
		},
	}, {
		name: "http and https on their default ports do not tie",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules = append(p.Rules, httpsRule(nil, "api.example.com"))
		},
	}, {
		name: "http and https on any port tie",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0].Http.Ports = allPorts()
			p.Rules = append(p.Rules, httpsRule(allPorts(), "api.example.com"))
		},
		want: field.ErrorList{
			field.Invalid(rules.Index(1).Child("https", "hostnames").Index(0), "api.example.com", `ties with egress_policy.rules[0].http.hostnames[0] on every port`),
		},
	}, {
		name: "http and tls passthrough on every port tie",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules = []*ateapi.EgressRule{
				{Http: &ateapi.HttpRule{Hostnames: []string{"*"}, Ports: allPorts()}},
				passthroughRule(allPorts(), "*"),
			}
		},
		want: field.ErrorList{
			field.Invalid(rules.Index(1).Child("tls_passthrough", "hostnames").Index(0), "*", `ties with egress_policy.rules[0].http.hostnames[0] on every port`),
		},
	}, {
		name: "http on its default port and tls passthrough on every port",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules = []*ateapi.EgressRule{trivialHTTPRule("*"), passthroughRule(allPorts(), "*")}
		},
	}, {
		name: "https and tls passthrough on the same port tie",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules = append(p.Rules, httpsRule(nil, "*.example.com"), passthroughRule(portNumbers(443), "*.example.com"))
		},
		want: field.ErrorList{
			field.Invalid(rules.Index(2).Child("tls_passthrough", "hostnames").Index(0), "*.example.com", `ties with egress_policy.rules[1].https.hostnames[0] on port 443`),
		},
	}, {
		name: "missing static header",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0].Http.Effects.ReplaceHeaders[0].Header = ""
		},
		want: field.ErrorList{
			field.Required(staticHeader.Child("header"), ""),
		},
	}, {
		name: "invalid static header",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0].Http.Effects.ReplaceHeaders[0].Header = "bad header"
		},
		want: field.ErrorList{
			field.Invalid(staticHeader.Child("header"), "bad header", "must be an HTTP header name").WithOrigin("format=ate-http-header-name"),
		},
	}, {
		name: "duplicate header",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0].Http.Effects.ReplaceHeaders = append(
				p.Rules[0].Http.Effects.ReplaceHeaders,
				&ateapi.CredentialHeader{Header: "authorization", CredentialUri: "ate-secret://example.com/provider/secret"},
			)
		},
		want: field.ErrorList{
			field.Duplicate(httpRule.Child("effects", "replace_headers").Index(1).Child("header"), "authorization"),
		},
	}, {
		name: "same header in later rule",
		mutate: func(p *ateapi.EgressPolicy) {
			later := proto.Clone(p.Rules[0]).(*ateapi.EgressRule)
			later.Http.Hostnames = []string{"other.example.com"}
			p.Rules = append(p.Rules, later)
		},
	}, {
		name: "many headers",
		mutate: func(p *ateapi.EgressPolicy) {
			var injections []*ateapi.CredentialHeader
			for i := range 16 {
				injections = append(injections, &ateapi.CredentialHeader{
					Header:        fmt.Sprintf("X-Header-%d", i),
					CredentialUri: "ate-secret://example.com/provider/secret",
				})
			}
			p.Rules[0].Http.Effects.ReplaceHeaders = injections
		},
	}, {
		name: "too many headers",
		mutate: func(p *ateapi.EgressPolicy) {
			var injections []*ateapi.CredentialHeader
			for i := range 17 {
				injections = append(injections, &ateapi.CredentialHeader{
					Header:        fmt.Sprintf("X-Header-%d", i),
					CredentialUri: "ate-secret://example.com/provider/secret",
				})
			}
			p.Rules[0].Http.Effects.ReplaceHeaders = injections
		},
		want: field.ErrorList{
			field.TooMany(httpRule.Child("effects", "replace_headers"), 17, 16).WithOrigin("maxItems"),
		},
	}, {
		name: "invalid prefix",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0].Http.Effects.ReplaceHeaders[0].Prefix = "Bearer\r"
		},
		want: field.ErrorList{
			field.Invalid(staticHeader.Child("prefix"), "Bearer\r", "must be a valid HTTP field value").WithOrigin("format=ate-http-header-value"),
		},
	}, {
		name: "no credential source",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0].Http.Effects.ReplaceHeaders[0].CredentialUri = ""
		},
		want: field.ErrorList{
			field.Invalid(staticHeader, nil, "one of").WithOrigin("union"),
		},
	}, {
		name: "invalid credential URI",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0].Http.Effects.ReplaceHeaders[0].CredentialUri = "https://example.com/secret"
		},
		want: field.ErrorList{
			field.Invalid(staticHeader.Child("credential_uri"), "https://example.com/secret", "must be ate-secret://<provider-class>/<provider-name>/<provider-specific-tail>"),
		},
	}, {
		name: "credential URI with an uppercase scheme",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0].Http.Effects.ReplaceHeaders[0].CredentialUri = "ATE-SECRET://kubernetes.io/provider/ns/name"
		},
		want: field.ErrorList{
			field.Invalid(staticHeader.Child("credential_uri"), nil, ""),
		},
	}, {
		name: "credential URI too long",
		mutate: func(p *ateapi.EgressPolicy) {
			const prefix = "ate-secret://kubernetes.io/provider/"
			p.Rules[0].Http.Effects.ReplaceHeaders[0].CredentialUri = prefix + strings.Repeat("x", 1025-len(prefix))
		},
		want: field.ErrorList{
			field.TooLong(staticHeader.Child("credential_uri"), nil, 1024).WithOrigin("maxLength"),
		},
	}, {
		name: "actor JWT on an http rule",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0].Http.Effects.ReplaceHeaders[0] = actorJWTHeader("https://api.example.com")
		},
	}, {
		name: "actor JWT on an https rule",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0] = &ateapi.EgressRule{Https: &ateapi.HttpsRule{
				Hostnames: []string{"api.example.com"},
				Effects:   &ateapi.HttpRuleEffects{ReplaceHeaders: []*ateapi.CredentialHeader{actorJWTHeader("https://api.example.com")}},
			}}
		},
	}, {
		name: "actor JWT next to a credential URI",
		mutate: func(p *ateapi.EgressPolicy) {
			jwt := actorJWTHeader("https://api.example.com")
			jwt.Header = "X-Actor-Token"
			p.Rules[0].Http.Effects.ReplaceHeaders = append(p.Rules[0].Http.Effects.ReplaceHeaders, jwt)
		},
	}, {
		name: "credential URI and actor JWT in one header",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0].Http.Effects.ReplaceHeaders[0].ActorJwt = &ateapi.ActorJwtSource{Audiences: []string{"https://api.example.com"}, ExpirationSeconds: 900}
		},
		want: field.ErrorList{
			field.Invalid(staticHeader, nil, "one of").WithOrigin("union"),
		},
	}, {
		name: "actor JWT without audiences",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0].Http.Effects.ReplaceHeaders[0] = actorJWTHeader()
		},
		want: field.ErrorList{
			field.Required(staticHeader.Child("actor_jwt", "audiences"), ""),
		},
	}, {
		name: "actor JWT with an empty audience",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0].Http.Effects.ReplaceHeaders[0] = actorJWTHeader("")
		},
		want: field.ErrorList{
			field.TooShort(staticHeader.Child("actor_jwt", "audiences").Index(0), "", 1).WithOrigin("minLength"),
		},
	}, {
		name: "actor JWT with a long audience",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0].Http.Effects.ReplaceHeaders[0] = actorJWTHeader(strings.Repeat("a", 513))
		},
		want: field.ErrorList{
			field.TooLong(staticHeader.Child("actor_jwt", "audiences").Index(0), "", 512).WithOrigin("maxLength"),
		},
	}, {
		name: "actor JWT with a repeated audience",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0].Http.Effects.ReplaceHeaders[0] = actorJWTHeader("a", "a")
		},
		want: field.ErrorList{
			field.Duplicate(staticHeader.Child("actor_jwt", "audiences").Index(1), "a"),
		},
	}, {
		name: "actor JWT with too many audiences",
		mutate: func(p *ateapi.EgressPolicy) {
			var audiences []string
			for i := range 17 {
				audiences = append(audiences, fmt.Sprintf("aud-%d", i))
			}
			p.Rules[0].Http.Effects.ReplaceHeaders[0] = actorJWTHeader(audiences...)
		},
		want: field.ErrorList{
			field.TooMany(staticHeader.Child("actor_jwt", "audiences"), 17, 16).WithOrigin("maxItems"),
		},
	}, {
		name: "actor JWT without a lifetime",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0].Http.Effects.ReplaceHeaders[0] = actorJWTHeader("a")
			p.Rules[0].Http.Effects.ReplaceHeaders[0].ActorJwt.ExpirationSeconds = 0
		},
		want: field.ErrorList{
			field.Required(staticHeader.Child("actor_jwt", "expiration_seconds"), ""),
		},
	}, {
		name: "actor JWT lifetime at its bounds",
		mutate: func(p *ateapi.EgressPolicy) {
			short, long := actorJWTHeader("a"), actorJWTHeader("a")
			short.ActorJwt.ExpirationSeconds = 300
			long.Header, long.ActorJwt.ExpirationSeconds = "X-Actor-Token", 3600
			p.Rules[0].Http.Effects.ReplaceHeaders = []*ateapi.CredentialHeader{short, long}
		},
	}, {
		name: "actor JWT lifetime too short",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0].Http.Effects.ReplaceHeaders[0] = actorJWTHeader("a")
			p.Rules[0].Http.Effects.ReplaceHeaders[0].ActorJwt.ExpirationSeconds = 299
		},
		want: field.ErrorList{
			field.Invalid(staticHeader.Child("actor_jwt", "expiration_seconds"), 299, "").WithOrigin("minimum"),
		},
	}, {
		name: "actor JWT lifetime too long",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0].Http.Effects.ReplaceHeaders[0] = actorJWTHeader("a")
			p.Rules[0].Http.Effects.ReplaceHeaders[0].ActorJwt.ExpirationSeconds = 3601
		},
		want: field.ErrorList{
			field.Invalid(staticHeader.Child("actor_jwt", "expiration_seconds"), 3601, "").WithOrigin("maximum"),
		},
	}, {
		name: "token exchange in an http rule without an https rule for the token URL",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0].Http.Effects.ReplaceHeaders[0] = tokenExchangeHeader("https://sts.example.com/token")
		},
	}, {
		name: "token exchange in an https rule without a separate rule for the token URL",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0] = tokenExchangeRule(tokenExchangeHeader("https://sts.example.com/token", "read", "https://www.googleapis.com/auth/cloud-platform"))
		},
	}, {
		name: "token exchange with an explicit port and uppercase trailing-dot host",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0] = tokenExchangeRule(tokenExchangeHeader("https://STS.Example.com.:8443/token"))
		},
	}, {
		name: "token exchange with an empty query",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0] = tokenExchangeRule(tokenExchangeHeader("https://sts.example.com/token?"))
		},
		want: field.ErrorList{
			field.Invalid(httpsHeader.Child("token_exchange", "token_url"), nil, ""),
		},
	}, {
		name: "token exchange over http",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0] = tokenExchangeRule(tokenExchangeHeader("http://sts.example.com/token"))
		},
		want: field.ErrorList{
			field.Invalid(httpsHeader.Child("token_exchange", "token_url"), nil, ""),
		},
	}, {
		name: "token exchange with a long token URL",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0] = tokenExchangeRule(tokenExchangeHeader("https://sts.example.com/" + strings.Repeat("a", 2025)))
		},
		want: field.ErrorList{
			field.TooLong(httpsHeader.Child("token_exchange", "token_url"), "", 2048).WithOrigin("maxLength"),
		},
	}, {
		name: "token exchange without a token URL",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0] = tokenExchangeRule(tokenExchangeHeader(""))
		},
		want: field.ErrorList{
			field.Required(httpsHeader.Child("token_exchange", "token_url"), ""),
		},
	}, {
		name: "token exchange with all optional fields and repeated additional parameter keys",
		mutate: func(p *ateapi.EgressPolicy) {
			h := tokenExchangeHeader("https://sts.example.com/token", "read")
			h.TokenExchange.Resources = []string{"https://api.example.com/v1", "urn:example:service"}
			h.TokenExchange.Audiences = []string{"https://api.example.com", "https://other.example.com"}
			h.TokenExchange.RequestedTokenType = "urn:ietf:params:oauth:token-type:access_token"
			h.TokenExchange.AdditionalParameters = []*ateapi.FormEntry{
				{Key: "identity_provider_id", Value: "idp-1"},
				{Key: "tag", Value: "a"},
				{Key: "tag", Value: "b"},
			}
			p.Rules[0] = tokenExchangeRule(h)
			p.Rules = append(p.Rules, httpsRule(nil, "sts.example.com"))
		},
	}, {
		name: "token exchange without subject_actor_jwt",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0] = tokenExchangeRule(tokenExchangeHeader("https://sts.example.com/token"))
			p.Rules[0].Https.Effects.ReplaceHeaders[0].TokenExchange.SubjectActorJwt = nil
			p.Rules = append(p.Rules, httpsRule(nil, "sts.example.com"))
		},
		want: field.ErrorList{
			field.Required(httpsHeader.Child("token_exchange", "subject_actor_jwt"), ""),
		},
	}, {
		name: "token exchange with an invalid subject_actor_jwt",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0] = tokenExchangeRule(tokenExchangeHeader("https://sts.example.com/token"))
			p.Rules[0].Https.Effects.ReplaceHeaders[0].TokenExchange.SubjectActorJwt.ExpirationSeconds = 60
			p.Rules = append(p.Rules, httpsRule(nil, "sts.example.com"))
		},
		want: field.ErrorList{
			field.Invalid(httpsHeader.Child("token_exchange", "subject_actor_jwt", "expiration_seconds"), 60, "").WithOrigin("minimum"),
		},
	}, {
		name: "token exchange with a non-absolute resource URI",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0] = tokenExchangeRule(tokenExchangeHeader("https://sts.example.com/token"))
			p.Rules[0].Https.Effects.ReplaceHeaders[0].TokenExchange.Resources = []string{"/relative/path"}
			p.Rules = append(p.Rules, httpsRule(nil, "sts.example.com"))
		},
		want: field.ErrorList{
			field.Invalid(httpsHeader.Child("token_exchange", "resources").Index(0), nil, ""),
		},
	}, {
		name: "token exchange with a resource URI fragment",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0] = tokenExchangeRule(tokenExchangeHeader("https://sts.example.com/token"))
			p.Rules[0].Https.Effects.ReplaceHeaders[0].TokenExchange.Resources = []string{"https://api.example.com/v1#frag"}
			p.Rules = append(p.Rules, httpsRule(nil, "sts.example.com"))
		},
		want: field.ErrorList{
			field.Invalid(httpsHeader.Child("token_exchange", "resources").Index(0), nil, ""),
		},
	}, {
		name: "token exchange with a duplicate resource",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0] = tokenExchangeRule(tokenExchangeHeader("https://sts.example.com/token"))
			p.Rules[0].Https.Effects.ReplaceHeaders[0].TokenExchange.Resources = []string{"https://api.example.com", "https://api.example.com"}
			p.Rules = append(p.Rules, httpsRule(nil, "sts.example.com"))
		},
		want: field.ErrorList{
			field.Duplicate(httpsHeader.Child("token_exchange", "resources").Index(1), "https://api.example.com"),
		},
	}, {
		name: "token exchange with a long audience",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0] = tokenExchangeRule(tokenExchangeHeader("https://sts.example.com/token"))
			p.Rules[0].Https.Effects.ReplaceHeaders[0].TokenExchange.Audiences = []string{strings.Repeat("a", 513)}
			p.Rules = append(p.Rules, httpsRule(nil, "sts.example.com"))
		},
		want: field.ErrorList{
			field.TooLong(httpsHeader.Child("token_exchange", "audiences").Index(0), "", 512).WithOrigin("maxLength"),
		},
	}, {
		name: "token exchange with a duplicate audience",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0] = tokenExchangeRule(tokenExchangeHeader("https://sts.example.com/token"))
			p.Rules[0].Https.Effects.ReplaceHeaders[0].TokenExchange.Audiences = []string{"aud", "aud"}
			p.Rules = append(p.Rules, httpsRule(nil, "sts.example.com"))
		},
		want: field.ErrorList{
			field.Duplicate(httpsHeader.Child("token_exchange", "audiences").Index(1), "aud"),
		},
	}, {
		name: "token exchange with a long requested_token_type",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0] = tokenExchangeRule(tokenExchangeHeader("https://sts.example.com/token"))
			p.Rules[0].Https.Effects.ReplaceHeaders[0].TokenExchange.RequestedTokenType = strings.Repeat("a", 513)
			p.Rules = append(p.Rules, httpsRule(nil, "sts.example.com"))
		},
		want: field.ErrorList{
			field.TooLong(httpsHeader.Child("token_exchange", "requested_token_type"), "", 512).WithOrigin("maxLength"),
		},
	}, {
		name: "token exchange with a reserved additional parameter",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0] = tokenExchangeRule(tokenExchangeHeader("https://sts.example.com/token"))
			p.Rules[0].Https.Effects.ReplaceHeaders[0].TokenExchange.AdditionalParameters = []*ateapi.FormEntry{
				{Key: "subject_token", Value: "forged"},
			}
			p.Rules = append(p.Rules, httpsRule(nil, "sts.example.com"))
		},
		want: field.ErrorList{
			field.Invalid(httpsHeader.Child("token_exchange", "additional_parameters").Index(0).Child("key"), nil, ""),
		},
	}, {
		name: "token exchange with an empty additional parameter value",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0] = tokenExchangeRule(tokenExchangeHeader("https://sts.example.com/token"))
			p.Rules[0].Https.Effects.ReplaceHeaders[0].TokenExchange.AdditionalParameters = []*ateapi.FormEntry{
				{Key: "options", Value: ""},
			}
			p.Rules = append(p.Rules, httpsRule(nil, "sts.example.com"))
		},
		want: field.ErrorList{
			field.Required(httpsHeader.Child("token_exchange", "additional_parameters").Index(0).Child("value"), ""),
		},
	}, {
		name: "token exchange with too many additional parameters",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0] = tokenExchangeRule(tokenExchangeHeader("https://sts.example.com/token"))
			var params []*ateapi.FormEntry
			for i := range 17 {
				params = append(params, &ateapi.FormEntry{Key: fmt.Sprintf("k%d", i), Value: "v"})
			}
			p.Rules[0].Https.Effects.ReplaceHeaders[0].TokenExchange.AdditionalParameters = params
			p.Rules = append(p.Rules, httpsRule(nil, "sts.example.com"))
		},
		want: field.ErrorList{
			field.TooMany(httpsHeader.Child("token_exchange", "additional_parameters"), 17, 16).WithOrigin("maxItems"),
		},
	}, {
		name: "token exchange with a scope containing a space",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0] = tokenExchangeRule(tokenExchangeHeader("https://sts.example.com/token", "read write"))
			p.Rules = append(p.Rules, httpsRule(nil, "sts.example.com"))
		},
		want: field.ErrorList{
			field.Invalid(httpsHeader.Child("token_exchange", "scopes").Index(0), nil, ""),
		},
	}, {
		name: "token exchange with an empty scope",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0] = tokenExchangeRule(tokenExchangeHeader("https://sts.example.com/token", ""))
			p.Rules = append(p.Rules, httpsRule(nil, "sts.example.com"))
		},
		want: field.ErrorList{
			field.TooShort(httpsHeader.Child("token_exchange", "scopes").Index(0), "", 1).WithOrigin("minLength"),
		},
	}, {
		name: "token exchange with a long scope",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0] = tokenExchangeRule(tokenExchangeHeader("https://sts.example.com/token", strings.Repeat("a", 257)))
			p.Rules = append(p.Rules, httpsRule(nil, "sts.example.com"))
		},
		want: field.ErrorList{
			field.TooLong(httpsHeader.Child("token_exchange", "scopes").Index(0), "", 256).WithOrigin("maxLength"),
		},
	}, {
		name: "token exchange with too many scopes",
		mutate: func(p *ateapi.EgressPolicy) {
			var scopes []string
			for i := range 17 {
				scopes = append(scopes, fmt.Sprintf("scope-%d", i))
			}
			p.Rules[0] = tokenExchangeRule(tokenExchangeHeader("https://sts.example.com/token", scopes...))
			p.Rules = append(p.Rules, httpsRule(nil, "sts.example.com"))
		},
		want: field.ErrorList{
			field.TooMany(httpsHeader.Child("token_exchange", "scopes"), 17, 16).WithOrigin("maxItems"),
		},
	}, {
		name: "token exchange with a repeated scope",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0] = tokenExchangeRule(tokenExchangeHeader("https://sts.example.com/token", "read", "read"))
			p.Rules = append(p.Rules, httpsRule(nil, "sts.example.com"))
		},
		want: field.ErrorList{
			field.Duplicate(httpsHeader.Child("token_exchange", "scopes").Index(1), "read"),
		},
	}, {
		name: "more than 16 token exchanges across rules",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules = nil
			for i := range 17 {
				p.Rules = append(p.Rules, &ateapi.EgressRule{Https: &ateapi.HttpsRule{
					Hostnames: []string{fmt.Sprintf("api-%d.example.com", i)},
					Effects:   &ateapi.HttpRuleEffects{ReplaceHeaders: []*ateapi.CredentialHeader{tokenExchangeHeader("https://sts.example.com/token")}},
				}})
			}
		},
	}, {
		name: "credential URI and token exchange in one header",
		mutate: func(p *ateapi.EgressPolicy) {
			h := tokenExchangeHeader("https://sts.example.com/token")
			h.CredentialUri = "ate-secret://kubernetes.io/provider/ns/name"
			p.Rules[0] = tokenExchangeRule(h)
			p.Rules = append(p.Rules, httpsRule(nil, "sts.example.com"))
		},
		want: field.ErrorList{
			field.Invalid(httpsHeader, nil, "one of").WithOrigin("union"),
		},
	}, {
		name: "empty effects",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0].Http.Effects = &ateapi.HttpRuleEffects{}
		},
		want: field.ErrorList{
			field.Required(httpRule.Child("effects"), "at least one effect must be specified"),
		},
	}, {
		name: "effects on an https rule",
		mutate: func(p *ateapi.EgressPolicy) {
			p.Rules[0] = &ateapi.EgressRule{Https: &ateapi.HttpsRule{Hostnames: []string{"api.example.com"}, Effects: &ateapi.HttpRuleEffects{}}}
		},
		want: field.ErrorList{
			field.Required(rule.Child("https", "effects"), "at least one effect must be specified"),
		},
	}}
	gates := preview.NewForTest(t, string(preview.GateDNSCorrelationInWorker))
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := validReq()
			if tc.mutate != nil {
				tc.mutate(req.EgressPolicy)
			}
			defaults.Apply(req.EgressPolicy)
			assertValidateErr(t, ValidateCreateActorEgressPolicyRequest(context.Background(), gates, req), tc.want)
		})
	}
}

func TestTcpRulePreviewGate(t *testing.T) {
	gate := string(preview.GateDNSCorrelationInWorker)
	tcp := field.NewPath("egress_policy", "rules").Index(1).Child("tcp")
	withTCP := func() *ateapi.EgressPolicy {
		p := validEgressPolicy()
		p.Rules = append(p.Rules, &ateapi.EgressRule{Tcp: &ateapi.TcpRule{
			Hostnames: []string{"github.com"},
			Ports:     &ateapi.Ports{Numbers: []int32{22}},
		}})
		return p
	}
	create := func(ctx context.Context, gates *preview.Gates) field.ErrorList {
		req := &ateapi.CreateActorEgressPolicyRequest{
			Actor:        &ateapi.ObjectRef{Atespace: testAtespace, Name: "actor"},
			EgressPolicy: withTCP(),
		}
		return ValidateCreateActorEgressPolicyRequest(ctx, gates, req)
	}

	t.Run("create", func(t *testing.T) {
		assertValidate(t, func(gates *preview.Gates) field.ErrorList {
			return create(context.Background(), gates)
		}, field.ErrorList{field.Forbidden(tcp, "")}, map[string]field.ErrorList{gate: nil, "ALL": nil})
	})
	t.Run("create, opted out", func(t *testing.T) {
		ctx := preview.ContextWithOptOut(context.Background())
		assertValidateErr(t, create(ctx, previewForTest(t, gate)), field.ErrorList{field.Forbidden(tcp, "")})
	})
	t.Run("update keeps an unchanged policy with the gate off", func(t *testing.T) {
		errs := ValidateEgressPolicyUpdate(context.Background(), previewForTest(t, ""), field.NewPath("egress_policy"), withTCP(), withTCP())
		assertValidateErr(t, errs, nil)
	})
	t.Run("update adds a tcp rule with the gate off", func(t *testing.T) {
		errs := ValidateEgressPolicyUpdate(context.Background(), previewForTest(t, ""), field.NewPath("egress_policy"), withTCP(), validEgressPolicy())
		assertValidateErr(t, errs, field.ErrorList{field.Forbidden(tcp, "")})
	})
	t.Run("golden egress policy", func(t *testing.T) {
		req := &ateapi.CreateActorTemplateRequest{ActorTemplate: validActorTemplate(func(tmpl *ateapi.ActorTemplate) {
			tmpl.GoldenEgressPolicy = &ateapi.EgressPolicyTemplate{Rules: withTCP().Rules}
		})}
		golden := field.NewPath("actor_template", "golden_egress_policy", "rules").Index(1).Child("tcp")
		assertValidate(t, func(gates *preview.Gates) field.ErrorList {
			return ValidateCreateActorTemplateRequest(context.Background(), gates, req)
		}, field.ErrorList{field.Forbidden(field.NewPath("actor_template", "golden_egress_policy"), "")}, map[string]field.ErrorList{
			"GoldenEgressPolicy":         {field.Forbidden(golden, "")},
			"GoldenEgressPolicy," + gate: nil,
		})
	})
}

func TestCredentialURIValidation(t *testing.T) {
	for _, uri := range []string{
		"ate-secret://kubernetes.io/provider/ns/name",
		"ate-secret://vault.example/provider/secret",
	} {
		if !validCredentialURI(uri) {
			t.Errorf("validCredentialURI(%q) = false", uri)
		}
	}
	for _, uri := range []string{
		"https://kubernetes.io/provider/ns/name",
		"ATE-SECRET://kubernetes.io/provider/secret",
		"Ate-Secret://kubernetes.io/provider/secret",
		"ate-secret://kubernetes.io/provider",
		"ate-secret://kubernetes.io//provider/secret",
		"ate-secret://kubernetes.io/provider/secret/",
		"ate-secret://kubernetes.io:443/provider/secret",
		"ate-secret://kubernetes.io/provider/sec%2Fret", // percent-encoded separator
		"ate-secret://kubernetes.io/provider/sec%2Dret", // percent-encoding of any kind
		"ate-secret://kubernetes.io/provider/secret?",   // empty query
		"ate-secret://kubernetes.io/provider/secret#",   // empty fragment
		"ate-secret://kubernetes.io/provider/../secret", // dot segments
		"ate-secret://kubernetes.io/./provider/secret",
		"ate-secret://kubernetes.io/provider/..",
	} {
		if validCredentialURI(uri) {
			t.Errorf("validCredentialURI(%q) = true", uri)
		}
	}
}
func TestScopeTokenValidation(t *testing.T) {
	for _, scope := range []string{"read", "https://www.googleapis.com/auth/cloud-platform", "!#[]~"} {
		if !validScopeToken(scope) {
			t.Errorf("validScopeToken(%q) = false", scope)
		}
	}
	for _, scope := range []string{"a b", `a"b`, `a\b`, "a\tb", "a\x7fb", "é"} {
		if validScopeToken(scope) {
			t.Errorf("validScopeToken(%q) = true", scope)
		}
	}
}

func TestResourceURIValidation(t *testing.T) {
	for _, uri := range []string{
		"https://api.example.com",
		"https://api.example.com/v1?x=1",
		"urn:example:service",
	} {
		if !validResourceURI(uri) {
			t.Errorf("validResourceURI(%q) = false", uri)
		}
	}
	for _, uri := range []string{
		"",
		"/relative/path",
		"api.example.com",
		"https:",
		"https://api.example.com/v1#frag",
		"https://api.example.com/v1#",
		"https://api.example.com/a b",
	} {
		if validResourceURI(uri) {
			t.Errorf("validResourceURI(%q) = true", uri)
		}
	}
}
