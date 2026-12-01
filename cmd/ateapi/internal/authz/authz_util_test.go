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

package authz

import (
	"context"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	"go.ate.dev/substrate/internal/installdefaults"
)

func testSystemPrincipals() SystemPrincipals {
	return SystemPrincipals{
		ControllerSPIFFEID:       installdefaults.ControllerSPIFFEID(installdefaults.SystemNamespace),
		EgressGatewaySPIFFEIDs:   []string{installdefaults.EgressSPIFFEID(installdefaults.SystemNamespace)},
		IngressRouterSPIFFEIDs:   []string{installdefaults.RouterSPIFFEID(installdefaults.SystemNamespace)},
		AteletSPIFFEID:           installdefaults.AteletSPIFFEID(installdefaults.SystemNamespace),
		APIServerSidecarSPIFFEID: installdefaults.APIServerSPIFFEID(installdefaults.SystemNamespace),
	}
}

func TestFormatMember(t *testing.T) {
	tests := []struct {
		name    string
		member  string
		want    string
		wantErr bool
	}{
		{name: "plain", member: "user:alice@example.com", want: "user:alice@example.com"},
		{name: "encodes reserved characters", member: "user:a:b#c d*%", want: "user:a%3Ab%23c%20d%2A%25"},
		{name: "missing prefix", member: "alice", wantErr: true},
		{name: "empty id", member: "user:", wantErr: true},
		{name: "whitespace id", member: "user:   ", wantErr: true},
		{name: "wildcard", member: "user:*", wantErr: true},
		{name: "tab", member: "user:alice\tbob", wantErr: true},
		{name: "newline", member: "user:alice\nbob", wantErr: true},
		{name: "NUL", member: "user:alice\x00", wantErr: true},
		{name: "DEL", member: "user:alice\x7f", wantErr: true},
		{name: "C1 control", member: "user:alice\u0085", wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := FormatMember(tc.member)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("FormatMember(%q) = %q, want error", tc.member, got)
				}
				return
			}
			if err != nil {
				t.Fatalf("FormatMember(%q) failed: %v", tc.member, err)
			}
			if got != tc.want {
				t.Errorf("FormatMember(%q) = %q, want %q", tc.member, got, tc.want)
			}
		})
	}
}

func TestFormatAtespaceMember(t *testing.T) {
	maxLabel := strings.Repeat("a", 63)
	tests := []struct {
		name    string
		member  string
		want    string
		wantErr bool
	}{
		{name: "plain", member: "atespace:space-1", want: "atespace:space-1"},
		{name: "single character", member: "atespace:a", want: "atespace:a"},
		{name: "max DNS-1123 label length", member: "atespace:" + maxLabel, want: "atespace:" + maxLabel},
		{name: "missing prefix", member: "space-1", wantErr: true},
		{name: "user prefix rejected", member: "user:alice@example.com", wantErr: true},
		{name: "empty name", member: "atespace:", wantErr: true},
		{name: "whitespace name", member: "atespace:   ", wantErr: true},
		{name: "wildcard", member: "atespace:*", wantErr: true},
		{name: "userset relation rejected", member: "atespace:space-1#editor", wantErr: true},
		{name: "uppercase rejected", member: "atespace:Space-1", wantErr: true},
		{name: "slash rejected", member: "atespace:a/b", wantErr: true},
		{name: "colon rejected", member: "atespace:a:b", wantErr: true},
		{name: "percent rejected", member: "atespace:a%20b", wantErr: true},
		{name: "leading hyphen rejected", member: "atespace:-bad", wantErr: true},
		{name: "trailing hyphen rejected", member: "atespace:bad-", wantErr: true},
		{name: "too long rejected", member: "atespace:" + maxLabel + "a", wantErr: true},
		{name: "newline rejected", member: "atespace:a\nb", wantErr: true},
		{name: "NUL rejected", member: "atespace:a\x00b", wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := FormatAtespaceMember(tc.member)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("FormatAtespaceMember(%q) = %q, want error", tc.member, got)
				}
				return
			}
			if err != nil {
				t.Fatalf("FormatAtespaceMember(%q) failed: %v", tc.member, err)
			}
			if got != tc.want {
				t.Errorf("FormatAtespaceMember(%q) = %q, want %q", tc.member, got, tc.want)
			}
		})
	}
}

func TestParseBootstrapOwners(t *testing.T) {
	got, err := parseBootstrapOwners([]string{"alice@example.com", " user:bob ", "alice@example.com", "a:b"})
	if err != nil {
		t.Fatalf("parseBootstrapOwners failed: %v", err)
	}
	want := map[string]struct{}{
		"user:alice@example.com": {},
		"user:bob":               {},
		"user:a%3Ab":             {},
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("parseBootstrapOwners (-want +got):\n%s", diff)
	}

	for _, bad := range []string{"", "  ", "user:", "*", "user:*", "alice\tbob"} {
		if _, err := parseBootstrapOwners([]string{bad}); err == nil {
			t.Errorf("parseBootstrapOwners(%q) succeeded, want error", bad)
		}
	}
}

func TestParseSystemPrincipals(t *testing.T) {
	const router = "spiffe://cluster.local/ns/ate-system/sa/atenet-router"
	for _, tc := range []struct {
		name           string
		egressGateways []string
		ingressRouters []string
		want           map[string][]string
	}{
		{
			name:           "several gateway IDs",
			egressGateways: []string{router, "spiffe://cluster.local/ns/plugins/sa/token-exchange"},
			ingressRouters: []string{router, "spiffe://cluster.local/ns/gateways/sa/ingress"},
			want: map[string][]string{
				"user:spiffe%3A//cluster.local/ns/ate-system/sa/ate-controller": {RoleController},
				"user:spiffe%3A//cluster.local/ns/ate-system/sa/atenet-router":  {RoleIngressRouter, RoleEgressGateway},
				"user:spiffe%3A//cluster.local/ns/gateways/sa/ingress":          {RoleIngressRouter},
				"user:spiffe%3A//cluster.local/ns/plugins/sa/token-exchange":    {RoleEgressGateway},
				"user:spiffe%3A//cluster.local/ns/ate-system/sa/atelet":         {RoleAtelet},
				"user:spiffe%3A//cluster.local/ns/ate-system/sa/ate-api-server": {RoleAPIServerSidecar},
			},
		},
		{
			name: "no gateway IDs",
			want: map[string][]string{
				"user:spiffe%3A//cluster.local/ns/ate-system/sa/ate-controller": {RoleController},
				"user:spiffe%3A//cluster.local/ns/ate-system/sa/atelet":         {RoleAtelet},
				"user:spiffe%3A//cluster.local/ns/ate-system/sa/ate-api-server": {RoleAPIServerSidecar},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parseSystemPrincipals(SystemPrincipals{
				ControllerSPIFFEID:       "spiffe://cluster.local/ns/ate-system/sa/ate-controller",
				EgressGatewaySPIFFEIDs:   tc.egressGateways,
				IngressRouterSPIFFEIDs:   tc.ingressRouters,
				AteletSPIFFEID:           "spiffe://cluster.local/ns/ate-system/sa/atelet",
				APIServerSidecarSPIFFEID: "spiffe://cluster.local/ns/ate-system/sa/ate-api-server",
			})
			if err != nil {
				t.Fatalf("parseSystemPrincipals failed: %v", err)
			}
			if diff := cmp.Diff(tc.want, got); diff != "" {
				t.Errorf("parseSystemPrincipals (-want +got):\n%s", diff)
			}
		})
	}
}

func TestNewRejectsInvalidSystemPrincipals(t *testing.T) {
	defaults := testSystemPrincipals()
	for _, tc := range []struct {
		name    string
		mutate  func(*SystemPrincipals)
		wantErr string
	}{
		{"empty controller SPIFFE ID", func(p *SystemPrincipals) { p.ControllerSPIFFEID = "" }, "invalid controller SPIFFE ID"},
		{"empty egress gateway SPIFFE ID in list", func(p *SystemPrincipals) {
			p.EgressGatewaySPIFFEIDs = []string{defaults.EgressGatewaySPIFFEIDs[0], ""}
		}, "invalid egress_gateway SPIFFE ID"},
		{"empty ingress router SPIFFE ID", func(p *SystemPrincipals) { p.IngressRouterSPIFFEIDs = []string{""} }, "invalid ingress_router SPIFFE ID"},
		{"empty atelet SPIFFE ID", func(p *SystemPrincipals) { p.AteletSPIFFEID = "" }, "invalid atelet SPIFFE ID"},
		{"empty api server sidecar SPIFFE ID", func(p *SystemPrincipals) { p.APIServerSidecarSPIFFEID = "" }, "invalid api_server_sidecar SPIFFE ID"},
		{"bare ServiceAccount name", func(p *SystemPrincipals) { p.ControllerSPIFFEID = "ate-controller" }, "invalid controller SPIFFE ID"},
		{"non-spiffe URI", func(p *SystemPrincipals) {
			p.EgressGatewaySPIFFEIDs = []string{"https://cluster.local/ns/ate-system/sa/atenet-egress"}
		}, "invalid egress_gateway SPIFFE ID"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := defaults
			tc.mutate(&p)
			// Principals are validated before the store is touched, so no
			// database is needed.
			if _, _, err := New(context.Background(), nil, nil, nil, p); err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("New(%+v) error = %v, want substring %q", p, err, tc.wantErr)
			}
		})
	}
}
