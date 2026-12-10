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
	"errors"
	"strings"

	"go.ate.dev/substrate/api/ateapi/v1"
)

// Path prefixes and request paths are compared as written, byte for byte, so
// both must be in a form an origin that decodes the path once cannot read
// differently: a path with a dot segment, two slashes in a row, a backslash,
// or a percent-encoded '.' or '\' could resolve outside a prefix it starts
// with (RFC 3986 section 5.2.4). A
// percent-encoded '/' names one segment to most origins (GitLab's
// "projects/<group>%2F<project>") and a separator to some, so a path carrying
// one is canonical only if it has no dot or empty segment read either way.
// Admission refuses such a prefix, and a prefix with a percent-encoded '/' at
// all. Such a request path matches no prefix.

// ValidatePathPrefix reports why prefix cannot scope HttpPathEffects, or nil
// when it can.
func ValidatePathPrefix(prefix string) error {
	if !strings.HasPrefix(prefix, "/") {
		return errors.New(`must start with "/"`)
	}
	if !isCanonicalPath(prefix) || strings.Contains(strings.ToLower(prefix), "%2f") {
		return errors.New(`must be printable ASCII without a query, a fragment, a dot segment, two slashes in a row, a backslash, or a percent-encoded ".", "/" or "\"`)
	}
	return nil
}

// PathPrefixMatches reports whether path lies under prefix: path equals
// prefix, or continues it at a segment boundary. "/api" matches "/api" and
// "/api/v4" but not "/apis"; "/api/" matches "/api/v4" but not "/api".
func PathPrefixMatches(prefix, path string) bool {
	if !strings.HasPrefix(path, prefix) {
		return false
	}
	return len(path) == len(prefix) || strings.HasSuffix(prefix, "/") || path[len(prefix)] == '/'
}

// ReplaceHeadersFor returns the CredentialHeaders that effects apply to a
// request with the request target target (its :path), at most one per header
// name, in the order the names first appear in effects. For each name, the
// entry of the path_effects with the longest path_prefix that matches applies,
// the replace_headers entry otherwise. The query is not part of the path, and
// a target that is not a canonical absolute path matches no prefix. A prefix
// that fails ValidatePathPrefix matches nothing, so a stored entry ateapi
// would refuse can only narrow what is injected.
func ReplaceHeadersFor(effects *ateapi.HttpRuleEffects, target string) []*ateapi.CredentialHeader {
	type choice struct {
		header    *ateapi.CredentialHeader
		prefixLen int
	}
	var order []string
	chosen := map[string]choice{}
	pick := func(header *ateapi.CredentialHeader, prefixLen int) {
		name := strings.ToLower(header.GetHeader())
		prev, seen := chosen[name]
		if !seen {
			order = append(order, name)
		}
		if !seen || prefixLen > prev.prefixLen {
			chosen[name] = choice{header, prefixLen}
		}
	}

	for _, header := range effects.GetReplaceHeaders() {
		pick(header, 0)
	}
	if path, canonical := requestPath(target); canonical {
		for _, scoped := range effects.GetPathEffects() {
			prefix := scoped.GetPathPrefix()
			if ValidatePathPrefix(prefix) != nil || !PathPrefixMatches(prefix, path) {
				continue
			}
			for _, header := range scoped.GetReplaceHeaders() {
				pick(header, len(prefix))
			}
		}
	}

	out := make([]*ateapi.CredentialHeader, 0, len(order))
	for _, name := range order {
		out = append(out, chosen[name].header)
	}
	return out
}

// requestPath returns the path of target without its query, and whether it
// is a canonical absolute path.
func requestPath(target string) (string, bool) {
	path, _, _ := strings.Cut(target, "?")
	return path, strings.HasPrefix(path, "/") && isCanonicalPath(path)
}

// isCanonicalPath reports whether an absolute path reads the same to every
// origin that decodes it once, as described at the top of this file.
func isCanonicalPath(path string) bool {
	for _, c := range []byte(path) {
		if c <= ' ' || c >= 0x7f || c == '\\' || c == '?' || c == '#' {
			return false
		}
	}
	lower := strings.ToLower(path[1:])
	for _, encoded := range []string{"%2e", "%5c"} {
		if strings.Contains(lower, encoded) {
			return false
		}
	}
	// Read with "%2F" as a separator, a path has every empty and dot segment
	// it has as written, and those an origin decoding "%2F" sees.
	segments := strings.Split(strings.ReplaceAll(lower, "%2f", "/"), "/")
	for i, segment := range segments {
		if segment == "" && i != len(segments)-1 {
			return false
		}
		// A ";" starts path parameters, which some origins strip before
		// resolving dot segments.
		name, _, _ := strings.Cut(segment, ";")
		if name == "." || name == ".." {
			return false
		}
	}
	return true
}
