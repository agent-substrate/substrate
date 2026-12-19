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

// Package policy holds authorization role names and member formatting helpers
// shared by API validation and the authorization engine without pulling in
// database or OpenFGA storage dependencies.
package policy

import (
	"fmt"
	"strings"
	"unicode"
)

const (
	RoleOwner  = "owner"
	RoleEditor = "editor"
	RoleViewer = "viewer"

	RoleController       = "controller"
	RoleEgressGateway    = "egress_gateway"
	RoleIngressRouter    = "ingress_router"
	RoleAPIServerSidecar = "api_server_sidecar"
)

var tupleReplacer = strings.NewReplacer(
	"%", "%25",
	":", "%3A",
	"#", "%23",
	" ", "%20",
	"*", "%2A",
)

// FormatUser formats a principal ID as a valid authorization tuple user string.
// Special tuple delimiters (':', '#', whitespace, and wildcard '*') plus '%'
// are percent-encoded to prevent collisions and wildcard injection while
// preserving '/', '@', '.', '-', and '_'.
func FormatUser(id string) string {
	return "user:" + tupleReplacer.Replace(id)
}

// FormatMember validates a policy member string (such as "user:alice@example.com")
// and returns its percent-encoded user string. Control characters are rejected.
func FormatMember(member string) (string, error) {
	id, ok := strings.CutPrefix(member, "user:")
	if !ok || strings.TrimSpace(id) == "" {
		return "", fmt.Errorf("member %q must have non-empty \"user:<id>\" format", member)
	}
	if id == "*" {
		return "", fmt.Errorf("wildcard member %q is not allowed", member)
	}
	if strings.ContainsFunc(id, unicode.IsControl) {
		return "", fmt.Errorf("member %q must not contain control characters", member)
	}
	return FormatUser(id), nil
}
