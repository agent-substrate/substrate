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

package tokenexchange

import "net/http"

// The methods we need from testing.TB, so we do not have to import testing
// into non-test code.
type testingTB interface {
	Helper()
	Fatalf(format string, args ...any)
}

// NewForTest returns a Client that uses transport instead of the default
// filtered transport, while still refusing redirects.
func NewForTest(tb testingTB, transport http.RoundTripper) *Client {
	tb.Helper()
	if transport == nil {
		tb.Fatalf("tokenexchange.NewForTest requires a non-nil transport")
	}
	return &Client{httpClient: &http.Client{
		Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}}
}
