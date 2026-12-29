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

// ResourceOf returns the OpenFGA object ID of the resource the request
// targets, such as "actor:team-a/runner" or "atespace:team-a", for the
// resource field of the audit log. It reads the same permission registry the
// interceptor enforces against, so the two cannot drift, and it never calls
// OpenFGA: it only extracts the object identifiers from the request.
//
// It returns "" when the method has no rule (including streaming RPCs, which
// the registry does not cover), the request names no resource, or the request
// fails extraction. A request that fails extraction is rejected by the
// interceptor before it is handled, and there is no single resource to name.
func ResourceOf(fullMethod string, req any) string {
	rule, registered := defaultRPCPermissions[fullMethod]
	if !registered || rule.extract == nil {
		return ""
	}
	checks, err := rule.extract(req)
	if err != nil || len(checks) == 0 {
		return ""
	}
	return checks[0].object
}
