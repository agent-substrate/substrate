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
	"slices"
	"testing"

	"go.ate.dev/substrate/api/ateapi/v1"
)

const (
	apiPrefix        = "/api"
	apiSubtreePrefix = "/api/"
	apiV4Prefix      = "/api/v4"
)

func TestValidatePathPrefixFormat(t *testing.T) {
	for _, prefix := range []string{"/", apiPrefix, apiSubtreePrefix, "/api/v4/projects", "/~user/repo.git"} {
		if err := ValidatePathPrefixFormat(prefix); err != nil {
			t.Errorf("ValidatePathPrefixFormat(%q) = %v, want nil", prefix, err)
		}
	}
	for _, prefix := range []string{
		"", "api/", "*", "//", "/api//v4", "/api/./v4", "/api/../v4", "/..", "/.", "/api/..;/v4",
		`/api\v4`, "/api%2fv4", "/api%2Fv4", "/%2e%2e/", "/api%5cv4", "/api?x=1", "/api#x",
		"/api v4", "/api/\x00", "/café", "/a;b/c", "/%41pi",
	} {
		if err := ValidatePathPrefixFormat(prefix); err == nil {
			t.Errorf("ValidatePathPrefixFormat(%q) = nil, want an error", prefix)
		}
	}
}

func TestMatchesPathPrefix(t *testing.T) {
	for _, tc := range []struct {
		prefix, path string
		want         bool
	}{
		{apiPrefix, apiPrefix, true},
		{apiPrefix, apiV4Prefix, true},
		{apiPrefix, "/apis", false},
		{apiSubtreePrefix, apiV4Prefix, true},
		{apiSubtreePrefix, apiSubtreePrefix, true},
		{apiSubtreePrefix, apiPrefix, false},
		{"/", "/anything", true},
		{apiV4Prefix, apiPrefix, false},
	} {
		if got := matchesPathPrefix(tc.prefix, tc.path); got != tc.want {
			t.Errorf("matchesPathPrefix(%q, %q) = %v, want %v", tc.prefix, tc.path, got, tc.want)
		}
	}
}

func replacementsForPrefix(prefix string, headers ...*ateapi.CredentialHeader) *ateapi.HttpPathHeaderReplacements {
	return &ateapi.HttpPathHeaderReplacements{PathPrefix: prefix, ReplaceHeaders: headers}
}

func checkHeaderReplacementsForRequest(t *testing.T, effects *ateapi.HttpRuleEffects, target string, want ...*ateapi.CredentialHeader) {
	t.Helper()
	got := HeaderReplacementsForRequest(effects, target)
	if !slices.Equal(got, want) {
		t.Errorf("HeaderReplacementsForRequest(%q) = %v, want %v", target, got, want)
	}
}

// For each header name, the longest matching path prefix applies, and
// replace_headers applies where none matches.
func TestHeaderReplacementsForRequest(t *testing.T) {
	basic := &ateapi.CredentialHeader{Header: "Authorization", Prefix: "Basic ", CredentialUri: "ate-secret://p/basic"}
	bearer := &ateapi.CredentialHeader{Header: "authorization", Prefix: "Bearer ", CredentialUri: "ate-secret://p/bearer"}
	v4 := &ateapi.CredentialHeader{Header: "AUTHORIZATION", Prefix: "Token ", CredentialUri: "ate-secret://p/v4"}
	apiKey := &ateapi.CredentialHeader{Header: "X-Api-Key", CredentialUri: "ate-secret://p/key"}
	effects := &ateapi.HttpRuleEffects{
		ReplaceHeaders:         []*ateapi.CredentialHeader{basic},
		PathHeaderReplacements: []*ateapi.HttpPathHeaderReplacements{replacementsForPrefix(apiV4Prefix, v4), replacementsForPrefix(apiSubtreePrefix, bearer, apiKey)},
	}

	for _, tc := range []struct {
		target string
		want   []*ateapi.CredentialHeader
	}{
		{"/repo.git/info/refs?service=git-upload-pack", []*ateapi.CredentialHeader{basic}},
		{"/api/users", []*ateapi.CredentialHeader{bearer, apiKey}},
		{"/api/v4/projects?per_page=1", []*ateapi.CredentialHeader{v4, apiKey}},
		{apiV4Prefix, []*ateapi.CredentialHeader{v4, apiKey}},
		{"/api/v40", []*ateapi.CredentialHeader{bearer, apiKey}},
		{apiPrefix, []*ateapi.CredentialHeader{basic}},
		{"/api/?/v4", []*ateapi.CredentialHeader{bearer, apiKey}},
		{"/api/files/report%25complete", []*ateapi.CredentialHeader{basic}},
		// Paths an origin could resolve elsewhere get only replace_headers.
		{"/api/../admin", []*ateapi.CredentialHeader{basic}},
		{"/api/v4/..;/x", []*ateapi.CredentialHeader{basic}},
		{"/api//v4", []*ateapi.CredentialHeader{basic}},
		{"/api/%2e%2e/admin", []*ateapi.CredentialHeader{basic}},
		{`/api\v4`, []*ateapi.CredentialHeader{basic}},
		{"https://git.example.com/api/v4", []*ateapi.CredentialHeader{basic}},
		{"", []*ateapi.CredentialHeader{basic}},
	} {
		checkHeaderReplacementsForRequest(t, effects, tc.target, tc.want...)
	}

	checkHeaderReplacementsForRequest(t, nil, apiSubtreePrefix)

	// A prefix ateapi refuses matches nothing.
	for _, prefix := range []string{"", "api/", "/api/../"} {
		invalid := &ateapi.HttpRuleEffects{PathHeaderReplacements: []*ateapi.HttpPathHeaderReplacements{replacementsForPrefix(prefix, bearer)}}
		checkHeaderReplacementsForRequest(t, invalid, "/api/users")
	}
}

// A reader that ignores path_header_replacements sees only replace_headers. A header
// that only path_header_replacements replaces then keeps the Actor's placeholder.
func TestHeaderReplacementsForRequestOnlyPathHeaderReplacements(t *testing.T) {
	codex := &ateapi.CredentialHeader{Header: "authorization", Prefix: "Bearer ", CredentialUri: "ate-secret://p/codex"}
	effects := &ateapi.HttpRuleEffects{PathHeaderReplacements: []*ateapi.HttpPathHeaderReplacements{replacementsForPrefix("/backend-api/codex/", codex)}}

	checkHeaderReplacementsForRequest(t, effects, "/backend-api/codex/responses", codex)
	checkHeaderReplacementsForRequest(t, effects, "/backend-api/accounts")
	checkHeaderReplacementsForRequest(t, &ateapi.HttpRuleEffects{ReplaceHeaders: effects.GetReplaceHeaders()}, "/backend-api/codex/responses")
}

// GitLab project and file names can contain percent-encoded slashes.
func TestHeaderReplacementsForRequestEncodedSlash(t *testing.T) {
	api := &ateapi.CredentialHeader{Header: "authorization", Prefix: "Bearer ", CredentialUri: "ate-secret://p/gitlab-api"}
	effects := &ateapi.HttpRuleEffects{PathHeaderReplacements: []*ateapi.HttpPathHeaderReplacements{replacementsForPrefix("/api/v4/", api)}}

	for _, target := range []string{
		"/api/v4/projects/workspaces%2Fworkspace-proof",
		"/api/v4/projects/workspaces%2fworkspace-proof/merge_requests",
		"/api/v4/projects/group%2Fsub%2Fproject/repository/files/docs%2FREADME.md/raw",
		"/api/v4/projects/group%2Fproject/repository/branches/feature%2Fx",
	} {
		checkHeaderReplacementsForRequest(t, effects, target, api)
	}
	// An encoded slash never moves a path under a prefix it is not under as
	// written.
	for _, target := range []string{"/api%2Fv4/projects", "/api/v4%2Fprojects", "/api%2fv4/user"} {
		checkHeaderReplacementsForRequest(t, effects, target)
	}
}

// Ambiguous paths receive only rule-wide replacements.
func TestHeaderReplacementsForRequestEscapes(t *testing.T) {
	codex := &ateapi.CredentialHeader{Header: "authorization", Prefix: "Bearer ", CredentialUri: "ate-secret://p/codex"}
	host := &ateapi.CredentialHeader{Header: "authorization", Prefix: "Basic ", CredentialUri: "ate-secret://p/host"}
	scoped := &ateapi.HttpRuleEffects{PathHeaderReplacements: []*ateapi.HttpPathHeaderReplacements{replacementsForPrefix("/backend-api/codex/", codex)}}
	withHost := &ateapi.HttpRuleEffects{ReplaceHeaders: []*ateapi.CredentialHeader{host}, PathHeaderReplacements: scoped.GetPathHeaderReplacements()}

	checkHeaderReplacementsForRequest(t, withHost, "/backend-api/codex/responses?stream=1", codex)

	for _, target := range []string{
		"/backend-api/codex/../../other",
		"/backend-api/codex/..",
		"/backend-api/codex/./../other",
		"/backend-api/codex/%2e%2e/%2e%2e/other",
		"/backend-api/codex/%2E%2E/%2E%2E/other",
		"/backend-api/codex/%2e%2E/other",
		"/backend-api/codex/.%2e/other",
		"/backend-api/codex/%2e./other",
		"/backend-api/codex/..%2fother",
		"/backend-api/codex/..%2Fother",
		"/backend-api/codex/%2fother",
		"/backend-api/codex%2f..%2f..%2fother",
		"/backend-api/codex//../../other",
		"/backend-api/codex//other",
		"/backend-api/codex/..;/..;/other",
		"/backend-api/codex/..;x=1/other",
		"/backend-api/codex/a%2f..%2f..%2fother",
		"/backend-api/codex/a%2F.%2Fother",
		"/backend-api/codex/a%2F%2Fother",
		"/backend-api/codex/a%2F..;x=1%2Fother",
		`/backend-api/codex/..\..\other`,
		"/backend-api/codex/..%5c..%5cother",
		"/backend-api/codex/..%5C..%5Cother",
		"/backend-api/codex/../../other?q=/backend-api/codex/",
	} {
		checkHeaderReplacementsForRequest(t, scoped, target)
		checkHeaderReplacementsForRequest(t, withHost, target, host)
	}
}
