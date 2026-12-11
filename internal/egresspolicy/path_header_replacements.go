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
	"net/url"
	"strings"

	"go.ate.dev/substrate/api/ateapi/v1"
)

const literalPathCharacters = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-._~/"

// ValidatePathPrefixFormat validates a literal HTTP request-path prefix.
func ValidatePathPrefixFormat(prefix string) error {
	if !strings.HasPrefix(prefix, "/") {
		return errors.New("must start with \"/\"")
	}
	if strings.ContainsFunc(prefix, func(character rune) bool {
		return !strings.ContainsRune(literalPathCharacters, character)
	}) || hasDotOrEmptySegment(prefix) {
		return errors.New("must contain only slashes and URI unreserved characters, without dot or empty segments")
	}
	return nil
}

func matchesPathPrefix(prefix, path string) bool {
	return strings.HasPrefix(path, prefix) &&
		(len(path) == len(prefix) || strings.HasSuffix(prefix, "/") || path[len(prefix)] == '/')
}

// HeaderReplacementsForRequest selects a replacement per header name by the
// longest matching path prefix. The rule-wide replacement is the fallback.
func HeaderReplacementsForRequest(effects *ateapi.HttpRuleEffects, requestTarget string) []*ateapi.CredentialHeader {
	defaultReplacements := effects.GetReplaceHeaders()
	pathReplacements := effects.GetPathHeaderReplacements()
	if len(pathReplacements) == 0 {
		return defaultReplacements
	}
	path, _, _ := strings.Cut(requestTarget, "?")
	if !isMatchableRequestPath(path) {
		return defaultReplacements
	}

	type selection struct {
		index, prefixLength int
	}
	selected := make(map[string]selection, len(defaultReplacements))
	headers := make([]*ateapi.CredentialHeader, 0, len(defaultReplacements))
	for _, header := range defaultReplacements {
		selected[strings.ToLower(header.GetHeader())] = selection{index: len(headers)}
		headers = append(headers, header)
	}
	for _, replacement := range pathReplacements {
		prefix := replacement.GetPathPrefix()
		if len(prefix) > 1024 || ValidatePathPrefixFormat(prefix) != nil || !matchesPathPrefix(prefix, path) {
			continue
		}
		for _, header := range replacement.GetReplaceHeaders() {
			name := strings.ToLower(header.GetHeader())
			previous, found := selected[name]
			switch {
			case !found:
				selected[name] = selection{index: len(headers), prefixLength: len(prefix)}
				headers = append(headers, header)
			case len(prefix) > previous.prefixLength:
				selected[name] = selection{index: previous.index, prefixLength: len(prefix)}
				headers[previous.index] = header
			}
		}
	}
	return headers
}

func isMatchableRequestPath(path string) bool {
	const requestPathCharacters = literalPathCharacters + "!$&'()*+,=:@%"
	if !strings.HasPrefix(path, "/") || hasDotOrEmptySegment(path) || strings.ContainsFunc(path, func(character rune) bool {
		return !strings.ContainsRune(requestPathCharacters, character)
	}) {
		return false
	}
	if !strings.ContainsRune(path, '%') {
		return true
	}
	if strings.Contains(strings.ToLower(path), "%2e") {
		return false
	}

	// Origins can treat an escaped slash as part of a name or as a
	// separator. Both readings must pass segment validation.
	decodedPath, err := url.PathUnescape(path)
	return err == nil && !hasDotOrEmptySegment(decodedPath) && !strings.ContainsFunc(decodedPath, func(character rune) bool {
		return character <= ' ' || character >= 0x7f || strings.ContainsRune("\\;?#%", character)
	})
}

func hasDotOrEmptySegment(path string) bool {
	for segment := range strings.SplitSeq(path, "/") {
		if segment == "." || segment == ".." {
			return true
		}
	}
	return strings.Contains(path, "//")
}
