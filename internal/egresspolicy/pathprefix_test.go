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
	"testing"

	"go.ate.dev/substrate/api/ateapi/v1"
)

func TestValidatePathPrefix(t *testing.T) {
	for _, prefix := range []string{"/", "/api", "/api/", "/api/v4/projects", "/a;b/c", "/%41pi", "/~user/repo.git"} {
		if err := ValidatePathPrefix(prefix); err != nil {
			t.Errorf("ValidatePathPrefix(%q) = %v, want nil", prefix, err)
		}
	}
	for _, prefix := range []string{
		"", "api/", "*", "//", "/api//v4", "/api/./v4", "/api/../v4", "/..", "/.", "/api/..;/v4",
		`/api\v4`, "/api%2fv4", "/api%2Fv4", "/%2e%2e/", "/api%5cv4", "/api?x=1", "/api#x",
		"/api v4", "/api/\x00", "/café",
	} {
		if err := ValidatePathPrefix(prefix); err == nil {
			t.Errorf("ValidatePathPrefix(%q) = nil, want an error", prefix)
		}
	}
}

func TestPathPrefixMatches(t *testing.T) {
	for _, tc := range []struct {
		prefix, path string
		want         bool
	}{
		{"/api", "/api", true},
		{"/api", "/api/v4", true},
		{"/api", "/apis", false},
		{"/api/", "/api/v4", true},
		{"/api/", "/api/", true},
		{"/api/", "/api", false},
		{"/", "/anything", true},
		{"/api/v4", "/api", false},
	} {
		if got := PathPrefixMatches(tc.prefix, tc.path); got != tc.want {
			t.Errorf("PathPrefixMatches(%q, %q) = %v, want %v", tc.prefix, tc.path, got, tc.want)
		}
	}
}

func scopedTo(prefix string, headers ...*ateapi.CredentialHeader) *ateapi.HttpPathEffects {
	return &ateapi.HttpPathEffects{PathPrefix: prefix, ReplaceHeaders: headers}
}

func checkReplaceHeadersFor(t *testing.T, effects *ateapi.HttpRuleEffects, target string, want ...*ateapi.CredentialHeader) {
	t.Helper()
	got := ReplaceHeadersFor(effects, target)
	if len(got) != len(want) {
		t.Errorf("ReplaceHeadersFor(%q) = %v, want %v", target, got, want)
		return
	}
	for i := range got {
		if got[i] != want[i] {
			t.Errorf("ReplaceHeadersFor(%q)[%d] = %v, want %v", target, i, got[i], want[i])
		}
	}
}

// For each header name, the longest matching path prefix applies, and
// replace_headers applies where none matches.
func TestReplaceHeadersFor(t *testing.T) {
	basic := &ateapi.CredentialHeader{Header: "Authorization", Prefix: "Basic ", CredentialUri: "ate-secret://p/basic"}
	bearer := &ateapi.CredentialHeader{Header: "authorization", Prefix: "Bearer ", CredentialUri: "ate-secret://p/bearer"}
	v4 := &ateapi.CredentialHeader{Header: "AUTHORIZATION", Prefix: "Token ", CredentialUri: "ate-secret://p/v4"}
	apiKey := &ateapi.CredentialHeader{Header: "X-Api-Key", CredentialUri: "ate-secret://p/key"}
	effects := &ateapi.HttpRuleEffects{
		ReplaceHeaders: []*ateapi.CredentialHeader{basic},
		PathEffects:    []*ateapi.HttpPathEffects{scopedTo("/api/v4", v4), scopedTo("/api/", bearer, apiKey)},
	}

	for _, tc := range []struct {
		target string
		want   []*ateapi.CredentialHeader
	}{
		{"/repo.git/info/refs?service=git-upload-pack", []*ateapi.CredentialHeader{basic}},
		{"/api/users", []*ateapi.CredentialHeader{bearer, apiKey}},
		{"/api/v4/projects?per_page=1", []*ateapi.CredentialHeader{v4, apiKey}},
		{"/api/v4", []*ateapi.CredentialHeader{v4, apiKey}},
		{"/api/v40", []*ateapi.CredentialHeader{bearer, apiKey}},
		{"/api", []*ateapi.CredentialHeader{basic}},
		{"/api/?/v4", []*ateapi.CredentialHeader{bearer, apiKey}},
		// Paths an origin could resolve elsewhere get only replace_headers.
		{"/api/../admin", []*ateapi.CredentialHeader{basic}},
		{"/api/v4/..;/x", []*ateapi.CredentialHeader{basic}},
		{"/api//v4", []*ateapi.CredentialHeader{basic}},
		{"/api/%2e%2e/admin", []*ateapi.CredentialHeader{basic}},
		{`/api\v4`, []*ateapi.CredentialHeader{basic}},
		{"https://git.example.com/api/v4", []*ateapi.CredentialHeader{basic}},
		{"", []*ateapi.CredentialHeader{basic}},
	} {
		checkReplaceHeadersFor(t, effects, tc.target, tc.want...)
	}

	checkReplaceHeadersFor(t, nil, "/api/")

	// A prefix ateapi refuses matches nothing.
	for _, prefix := range []string{"", "api/", "/api/../"} {
		invalid := &ateapi.HttpRuleEffects{PathEffects: []*ateapi.HttpPathEffects{scopedTo(prefix, bearer)}}
		checkReplaceHeadersFor(t, invalid, "/api/users")
	}
}

// A reader that ignores path_effects sees only replace_headers. A header
// that only path_effects replaces then keeps the Actor's placeholder.
func TestReplaceHeadersForOnlyPathEffects(t *testing.T) {
	codex := &ateapi.CredentialHeader{Header: "authorization", Prefix: "Bearer ", CredentialUri: "ate-secret://p/codex"}
	effects := &ateapi.HttpRuleEffects{PathEffects: []*ateapi.HttpPathEffects{scopedTo("/backend-api/codex/", codex)}}

	checkReplaceHeadersFor(t, effects, "/backend-api/codex/responses", codex)
	checkReplaceHeadersFor(t, effects, "/backend-api/accounts")
	checkReplaceHeadersFor(t, &ateapi.HttpRuleEffects{ReplaceHeaders: effects.GetReplaceHeaders()}, "/backend-api/codex/responses")
}

// A percent-encoded slash is canonical when reading it as a separator yields
// no dot or empty segment, so GitLab's encoded project, file and branch paths
// get the credential scoped above them.
func TestReplaceHeadersForEncodedSlash(t *testing.T) {
	api := &ateapi.CredentialHeader{Header: "authorization", Prefix: "Bearer ", CredentialUri: "ate-secret://p/gitlab-api"}
	effects := &ateapi.HttpRuleEffects{PathEffects: []*ateapi.HttpPathEffects{scopedTo("/api/v4/", api)}}

	for _, target := range []string{
		"/api/v4/projects/workspaces%2Fworkspace-proof",
		"/api/v4/projects/workspaces%2fworkspace-proof/merge_requests",
		"/api/v4/projects/group%2Fsub%2Fproject/repository/files/docs%2FREADME.md/raw",
		"/api/v4/projects/group%2Fproject/repository/branches/feature%252Fx",
	} {
		checkReplaceHeadersFor(t, effects, target, api)
	}
	// An encoded slash never moves a path under a prefix it is not under as
	// written.
	for _, target := range []string{"/api%2Fv4/projects", "/api/v4%2Fprojects", "/api%2fv4/user"} {
		checkReplaceHeadersFor(t, effects, target)
	}
}

// Every form an origin could resolve outside a prefix it starts with matches
// no prefix: dot segments, percent-encoded dots and backslashes in either
// case, empty segments (a percent-encoded slash read as a separator too),
// path parameters and backslashes.
func TestReplaceHeadersForEscapes(t *testing.T) {
	codex := &ateapi.CredentialHeader{Header: "authorization", Prefix: "Bearer ", CredentialUri: "ate-secret://p/codex"}
	host := &ateapi.CredentialHeader{Header: "authorization", Prefix: "Basic ", CredentialUri: "ate-secret://p/host"}
	scoped := &ateapi.HttpRuleEffects{PathEffects: []*ateapi.HttpPathEffects{scopedTo("/backend-api/codex/", codex)}}
	withHost := &ateapi.HttpRuleEffects{ReplaceHeaders: []*ateapi.CredentialHeader{host}, PathEffects: scoped.GetPathEffects()}

	checkReplaceHeadersFor(t, withHost, "/backend-api/codex/responses?stream=1", codex)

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
		checkReplaceHeadersFor(t, scoped, target)
		checkReplaceHeadersFor(t, withHost, target, host)
	}
}
