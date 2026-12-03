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

import (
	"context"
	"crypto/tls"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	subjectToken = "subject.jwt.token"
	audience     = "//iam.googleapis.com/projects/123/locations/global/workloadIdentityPools/ate/providers/actors"
)

// newTestServer starts a TLS server running handler at /token and returns it
// with a Client that trusts its certificate.
func newTestServer(t *testing.T, handler http.HandlerFunc) (*httptest.Server, *Client) {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("/token", handler)
	srv := httptest.NewTLSServer(mux)
	t.Cleanup(srv.Close)
	c, err := newClient(writeCAFile(t, srv), nil)
	if err != nil {
		t.Fatalf("newClient: %v", err)
	}
	return srv, c
}

func writeCAFile(t *testing.T, srv *httptest.Server) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "ca.crt")
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})
	if err := os.WriteFile(path, certPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func respond(status int, body string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		fmt.Fprint(w, body)
	}
}

func testRequest(tokenURL string) Request {
	return Request{
		TokenURL:           tokenURL,
		SubjectToken:       subjectToken,
		Audiences:          []string{audience},
		RequestedTokenType: tokenTypeAccessToken,
	}
}

func TestExchangeSendsTokenExchangeForm(t *testing.T) {
	for _, tt := range []struct {
		name string
		req  Request
		want url.Values
	}{{
		name: "all RFC 8693 fields and repeated additional parameters",
		req: Request{
			SubjectToken:       subjectToken,
			Resources:          []string{"https://api.example.com/v1", "urn:example:service"},
			Audiences:          []string{audience, "https://other.example.com"},
			Scopes:             []string{"https://www.googleapis.com/auth/cloud-platform", "read"},
			RequestedTokenType: tokenTypeAccessToken,
			AdditionalParameters: []FormEntry{
				{Key: "identity_provider_id", Value: "idp-1"},
				{Key: "tag", Value: "a"},
				{Key: "tag", Value: "b"},
			},
		},
		want: url.Values{
			"grant_type":           {"urn:ietf:params:oauth:grant-type:token-exchange"},
			"subject_token":        {subjectToken},
			"subject_token_type":   {"urn:ietf:params:oauth:token-type:jwt"},
			"resource":             {"https://api.example.com/v1", "urn:example:service"},
			"audience":             {audience, "https://other.example.com"},
			"scope":                {"https://www.googleapis.com/auth/cloud-platform read"},
			"requested_token_type": {"urn:ietf:params:oauth:token-type:access_token"},
			"identity_provider_id": {"idp-1"},
			"tag":                  {"a", "b"},
		},
	}, {
		name: "optional fields omitted when empty",
		req:  Request{SubjectToken: subjectToken},
		want: url.Values{
			"grant_type":         {"urn:ietf:params:oauth:grant-type:token-exchange"},
			"subject_token":      {subjectToken},
			"subject_token_type": {"urn:ietf:params:oauth:token-type:jwt"},
		},
	}} {
		t.Run(tt.name, func(t *testing.T) {
			var got url.Values
			srv, c := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost {
					t.Errorf("method = %s, want POST", r.Method)
				}
				if ct := r.Header.Get("Content-Type"); ct != "application/x-www-form-urlencoded" {
					t.Errorf("Content-Type = %q, want application/x-www-form-urlencoded", ct)
				}
				if err := r.ParseForm(); err != nil {
					t.Errorf("ParseForm: %v", err)
				}
				got = r.PostForm
				respond(http.StatusOK, `{"access_token":"at","issued_token_type":"urn:ietf:params:oauth:token-type:access_token","token_type":"Bearer","expires_in":600}`)(w, r)
			})
			req := tt.req
			req.TokenURL = srv.URL + "/token"
			if _, err := c.Exchange(t.Context(), req); err != nil {
				t.Fatalf("Exchange: %v", err)
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("form (-want +got):\n%s", diff)
			}
		})
	}
}

func TestExchangeRejectsReservedAdditionalParameter(t *testing.T) {
	for _, key := range []string{
		"", "grant_type", "subject_token", "subject_token_type",
		"actor_token", "actor_token_type", "resource",
		"audience", "scope", "requested_token_type",
		"client_secret", "client_assertion", "client_assertion_type",
		"Client_Secret", "CLIENT_ASSERTION", "Subject_Token", " grant_type ",
	} {
		t.Run(fmt.Sprintf("%q", key), func(t *testing.T) {
			var requests atomic.Int32
			srv, c := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
				respond(http.StatusOK, `{"access_token":"at"}`)(w, r)
			})
			req := testRequest(srv.URL + "/token")
			req.AdditionalParameters = []FormEntry{{Key: key, Value: "forged"}}
			_, err := c.Exchange(t.Context(), req)
			if got := status.Code(err); got != codes.FailedPrecondition {
				t.Errorf("Exchange error = %v (code %v), want code %v", err, got, codes.FailedPrecondition)
			}
			if n := requests.Load(); n != 0 {
				t.Errorf("the server got %d requests, want 0", n)
			}
		})
	}
}

func TestExchangeRejectsInvalidRequestInputs(t *testing.T) {
	c, err := New("")
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	for _, tt := range []struct {
		name string
		req  Request
	}{
		{"empty subject token", Request{TokenURL: "https://sts.example.com/token"}},
		{"empty host", testRequest("https:///token")},
		{"userinfo", testRequest("https://user:pass@sts.example.com/token")},
		{"query", testRequest("https://sts.example.com/token?a=1")},
		{"empty query", testRequest("https://sts.example.com/token?")},
		{"fragment", testRequest("https://sts.example.com/token#frag")},
		{"empty fragment", testRequest("https://sts.example.com/token#")},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, err := c.Exchange(t.Context(), tt.req)
			if got := status.Code(err); got != codes.FailedPrecondition {
				t.Errorf("Exchange error = %v (code %v), want FailedPrecondition", err, got)
			}
		})
	}
}

func TestExchangeReturnsToken(t *testing.T) {
	for _, tt := range []struct {
		name               string
		requestedTokenType string // tokenTypeAccessToken unless set; "-" means empty
		body               string
		wantToken          string // fake.access.token unless set
		wantExpiresIn      time.Duration
	}{{
		name:          "with expires_in",
		body:          `{"access_token":"fake.access.token","issued_token_type":"urn:ietf:params:oauth:token-type:access_token","token_type":"Bearer","expires_in":600}`,
		wantExpiresIn: 600 * time.Second,
	}, {
		name: "without expires_in or issued_token_type",
		body: `{"access_token":"fake.access.token","token_type":"Bearer"}`,
	}, {
		name:          "with an expires_in too large for a Duration",
		body:          `{"access_token":"fake.access.token","expires_in":9223372036854775807}`,
		wantExpiresIn: maxExpiresIn * time.Second,
	}, {
		name:      "with a space in access_token",
		body:      `{"access_token":"fake access token"}`,
		wantToken: "fake access token",
	}, {
		name: "with token_type in another case",
		body: `{"access_token":"fake.access.token","token_type":"bearer"}`,
	}, {
		name:      "at maxAccessTokenBytes boundary",
		body:      `{"access_token":"` + strings.Repeat("a", maxAccessTokenBytes) + `"}`,
		wantToken: strings.Repeat("a", maxAccessTokenBytes),
	}, {
		name:               "non-access requested_token_type with token_type N_A",
		requestedTokenType: "urn:ietf:params:oauth:token-type:id-jag",
		body:               `{"access_token":"fake.access.token","issued_token_type":"urn:ietf:params:oauth:token-type:id-jag","token_type":"N_A"}`,
	}, {
		name:               "omitted requested_token_type accepts non-access issued_token_type with N_A",
		requestedTokenType: "-",
		body:               `{"access_token":"fake.access.token","issued_token_type":"urn:ietf:params:oauth:token-type:jwt","token_type":"N_A"}`,
	}} {
		t.Run(tt.name, func(t *testing.T) {
			srv, c := newTestServer(t, respond(http.StatusOK, tt.body))
			req := testRequest(srv.URL + "/token")
			if tt.requestedTokenType == "-" {
				req.RequestedTokenType = ""
			} else if tt.requestedTokenType != "" {
				req.RequestedTokenType = tt.requestedTokenType
			}
			before := time.Now()
			tok, err := c.Exchange(t.Context(), req)
			after := time.Now()
			if err != nil {
				t.Fatalf("Exchange: %v", err)
			}
			want := tt.wantToken
			if want == "" {
				want = "fake.access.token"
			}
			if tok.AccessToken != want {
				t.Errorf("AccessToken = %q, want %q", tok.AccessToken, want)
			}
			if tt.wantExpiresIn == 0 {
				if !tok.ExpiresAt.IsZero() {
					t.Errorf("ExpiresAt = %v, want zero", tok.ExpiresAt)
				}
				return
			}
			if tok.ExpiresAt.Before(before.Add(tt.wantExpiresIn)) || tok.ExpiresAt.After(after.Add(tt.wantExpiresIn)) {
				t.Errorf("ExpiresAt = %v, want %v after the exchange", tok.ExpiresAt, tt.wantExpiresIn)
			}
		})
	}
}

func TestExchangeErrors(t *testing.T) {
	oauthError := func(code string) string {
		return fmt.Sprintf(`{"error":%q,"error_description":"details"}`, code)
	}
	for _, tt := range []struct {
		name     string
		status   int
		body     string
		wantCode codes.Code
	}{
		{"invalid_grant", http.StatusBadRequest, oauthError("invalid_grant"), codes.PermissionDenied},
		{"invalid_target", http.StatusBadRequest, oauthError("invalid_target"), codes.PermissionDenied},
		{"unauthorized_client", http.StatusUnauthorized, oauthError("unauthorized_client"), codes.PermissionDenied},
		{"invalid_scope", http.StatusBadRequest, oauthError("invalid_scope"), codes.PermissionDenied},
		{"403 access_denied", http.StatusForbidden, oauthError("access_denied"), codes.PermissionDenied},
		{"403 without an error code", http.StatusForbidden, "forbidden", codes.PermissionDenied},
		{"access_denied, an authorization endpoint code", http.StatusBadRequest, oauthError("access_denied"), codes.FailedPrecondition},
		{"invalid_request", http.StatusBadRequest, oauthError("invalid_request"), codes.FailedPrecondition},
		{"invalid_client", http.StatusUnauthorized, oauthError("invalid_client"), codes.FailedPrecondition},
		{"unsupported_grant_type", http.StatusBadRequest, oauthError("unsupported_grant_type"), codes.FailedPrecondition},
		{"400 without an error code", http.StatusBadRequest, "bad request", codes.FailedPrecondition},
		{"404", http.StatusNotFound, "not found", codes.FailedPrecondition},
		{"429", http.StatusTooManyRequests, "slow down", codes.Unavailable},
		{"500", http.StatusInternalServerError, "", codes.Unavailable},
		{"503", http.StatusServiceUnavailable, oauthError("temporarily_unavailable"), codes.Unavailable},
		{"200 with a body that is not JSON", http.StatusOK, "<html>", codes.Unavailable},
		{"200 without access_token", http.StatusOK, `{"token_type":"Bearer","expires_in":600}`, codes.Unavailable},
		{"200 with another issued_token_type", http.StatusOK, `{"access_token":"at","issued_token_type":"urn:ietf:params:oauth:token-type:jwt"}`, codes.Unavailable},
		{"200 with a control character in access_token", http.StatusOK, `{"access_token":"at\r\nX-Injected: 1"}`, codes.Unavailable},
		{"200 with leading space in access_token", http.StatusOK, `{"access_token":" at"}`, codes.Unavailable},
		{"200 with trailing space in access_token", http.StatusOK, `{"access_token":"at "}`, codes.Unavailable},
		{"200 with all spaces in access_token", http.StatusOK, `{"access_token":"   "}`, codes.Unavailable},
		{"200 with oversized access_token", http.StatusOK, `{"access_token":"` + strings.Repeat("a", maxAccessTokenBytes+1) + `"}`, codes.Unavailable},
		{"200 with non-ASCII in access_token", http.StatusOK, `{"access_token":"atÿ"}`, codes.Unavailable},
		{"200 with DEL in access_token", http.StatusOK, `{"access_token":"at\u007f"}`, codes.Unavailable},
		{"200 with token_type DPoP", http.StatusOK, `{"access_token":"at","token_type":"DPoP"}`, codes.Unavailable},
		{"200 with token_type N_A", http.StatusOK, `{"access_token":"at","token_type":"N_A"}`, codes.Unavailable},
		{"200 with a zero expires_in", http.StatusOK, `{"access_token":"at","expires_in":0}`, codes.Unavailable},
		{"200 with a negative expires_in", http.StatusOK, `{"access_token":"at","expires_in":-5}`, codes.Unavailable},
		{"200 over 1 MiB", http.StatusOK, `{"access_token":"at"}` + strings.Repeat(" ", maxResponseBytes), codes.Unavailable},
	} {
		t.Run(tt.name, func(t *testing.T) {
			srv, c := newTestServer(t, respond(tt.status, tt.body))
			_, err := c.Exchange(t.Context(), testRequest(srv.URL+"/token"))
			if got := status.Code(err); got != tt.wantCode {
				t.Fatalf("Exchange error = %v (code %v), want code %v", err, got, tt.wantCode)
			}
			if strings.Contains(err.Error(), subjectToken) {
				t.Errorf("error %q contains the subject token", err)
			}
		})
	}
}

func TestExchangeDoesNotFollowRedirects(t *testing.T) {
	var followed atomic.Bool
	srv, c := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Has("redirected") {
			followed.Store(true)
			respond(http.StatusOK, `{"access_token":"at"}`)(w, r)
			return
		}
		http.Redirect(w, r, "/token?redirected", http.StatusTemporaryRedirect)
	})
	_, err := c.Exchange(t.Context(), testRequest(srv.URL+"/token"))
	if got := status.Code(err); got != codes.FailedPrecondition {
		t.Errorf("Exchange error = %v (code %v), want code %v", err, got, codes.FailedPrecondition)
	}
	if followed.Load() {
		t.Error("the client followed the redirect")
	}
}

func TestExchangeRejectsPlainHTTP(t *testing.T) {
	var requests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		respond(http.StatusOK, `{"access_token":"at"}`)(w, r)
	}))
	t.Cleanup(srv.Close)
	c, err := New("")
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	_, err = c.Exchange(t.Context(), testRequest(srv.URL+"/token"))
	if got := status.Code(err); got != codes.FailedPrecondition {
		t.Errorf("Exchange error = %v (code %v), want code %v", err, got, codes.FailedPrecondition)
	}
	if n := requests.Load(); n != 0 {
		t.Errorf("the server got %d requests, want 0", n)
	}
}

func TestExchangeReportsUnparsedErrorBody(t *testing.T) {
	long := strings.Repeat("b", maxDetailBytes+50)
	for _, tt := range []struct {
		name   string
		status int
		body   string
		want   string // the error's suffix after "token endpoint returned <status>"
	}{
		{"403 plain text", http.StatusForbidden, "blocked by policy", `: body "blocked by policy"`},
		{"403 with an error object", http.StatusForbidden, `{"error":{"code":403}}`, `: body "{\"error\":{\"code\":403}}"`},
		{"500 plain text", http.StatusInternalServerError, "upstream down", `: body "upstream down"`},
		{"long body is clipped", http.StatusBadGateway, long, fmt.Sprintf(": body %q", long[:maxDetailBytes])},
		{"empty body", http.StatusForbidden, "", ""},
		{"201 body is suppressed to avoid leaking issued tokens", http.StatusCreated, `{"access_token":"live-bearer-secret"}`, ""},
		{"400 JSON carrying access_token suppresses raw body", http.StatusBadRequest, `{"access_token":"live-bearer-secret"}`, ""},
		{"echoed subject token is scrubbed from plain body", http.StatusBadRequest, "bad token " + subjectToken, `: body "bad token [REDACTED]"`},
		{"echoed subject token is scrubbed from error_description", http.StatusBadRequest, `{"error":"invalid_grant","error_description":"rejected ` + subjectToken + `"}`, `: error "invalid_grant", error_description "rejected [REDACTED]"`},
		{"OAuth error", http.StatusForbidden, `{"error":"access_denied"}`, `: error "access_denied", error_description ""`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			srv, c := newTestServer(t, respond(tt.status, tt.body))
			_, err := c.Exchange(t.Context(), testRequest(srv.URL+"/token"))
			want := fmt.Sprintf("token endpoint returned %d%s", tt.status, tt.want)
			if got := status.Convert(err).Message(); got != want {
				t.Errorf("Exchange error message = %q, want %q", got, want)
			}
		})
	}
}

func TestExchangeClipsErrorDescription(t *testing.T) {
	description := strings.Repeat("d", maxDetailBytes+50)
	srv, c := newTestServer(t, respond(http.StatusBadRequest, fmt.Sprintf(`{"error":"invalid_request","error_description":%q}`, description)))
	_, err := c.Exchange(t.Context(), testRequest(srv.URL+"/token"))
	if err == nil {
		t.Fatal("Exchange succeeded, want an error")
	}
	if !strings.Contains(err.Error(), `"`+description[:maxDetailBytes]+`"`) {
		t.Errorf("error %q does not carry the description clipped to %d bytes", err, maxDetailBytes)
	}
}

func TestExchangeClipsParseError(t *testing.T) {
	srv, c := newTestServer(t, respond(http.StatusOK, `{"access_token":"at","expires_in":`+strings.Repeat("9", 4096)+`}`))
	_, err := c.Exchange(t.Context(), testRequest(srv.URL+"/token"))
	if status.Code(err) != codes.Unavailable || len(err.Error()) > 2*maxDetailBytes {
		t.Errorf("Exchange error = %.300s... (%d bytes), want code Unavailable within %d bytes", err, len(err.Error()), 2*maxDetailBytes)
	}
}

func TestExchangeTruncatedResponse(t *testing.T) {
	srv, c := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", "100")
		w.WriteHeader(http.StatusOK)
		fmt.Fprint(w, `{"access_token"`)
	})
	_, err := c.Exchange(t.Context(), testRequest(srv.URL+"/token"))
	if got := status.Code(err); got != codes.Unavailable {
		t.Errorf("Exchange error = %v (code %v), want code %v", err, got, codes.Unavailable)
	}
}

func TestExchangeHonorsContextDeadline(t *testing.T) {
	srv, c := newTestServer(t, respond(http.StatusOK, `{"access_token":"at"}`))
	ctx, cancel := context.WithDeadline(t.Context(), time.Now())
	defer cancel()
	_, err := c.Exchange(ctx, testRequest(srv.URL+"/token"))
	if got := status.Code(err); got != codes.DeadlineExceeded {
		t.Errorf("Exchange error = %v (code %v), want code %v", err, got, codes.DeadlineExceeded)
	}
}

func TestExchangeCanceledContext(t *testing.T) {
	srv, c := newTestServer(t, respond(http.StatusOK, `{"access_token":"at"}`))
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := c.Exchange(ctx, testRequest(srv.URL+"/token"))
	if got := status.Code(err); got != codes.Canceled {
		t.Errorf("Exchange error = %v (code %v), want code %v", err, got, codes.Canceled)
	}
}

// roundTripFunc is an http.RoundTripper.
type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// ctxBody is a response body whose Read calls onRead, then waits for ctx to end
// and fails with its error.
type ctxBody struct {
	ctx    context.Context
	onRead func()
}

func (b ctxBody) Read([]byte) (int, error) {
	b.onRead()
	<-b.ctx.Done()
	return 0, b.ctx.Err()
}

func (ctxBody) Close() error { return nil }

func TestExchangeContextEndsDuringBodyRead(t *testing.T) {
	for _, tt := range []struct {
		name string
		// cancelOnRead cancels the context from the body read. Otherwise the
		// read waits out the context's deadline on synctest's fake clock.
		cancelOnRead bool
		wantCode     codes.Code
	}{
		{"deadline", false, codes.DeadlineExceeded},
		{"cancel", true, codes.Canceled},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
				defer cancel()
				var read bool
				c := &Client{httpClient: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
					return &http.Response{
						StatusCode: http.StatusOK,
						Body: ctxBody{ctx: r.Context(), onRead: func() {
							read = true
							if tt.cancelOnRead {
								cancel()
							}
						}},
						Request: r,
					}, nil
				})}}
				_, err := c.Exchange(ctx, testRequest("https://sts.example/token"))
				if got := status.Code(err); got != tt.wantCode {
					t.Errorf("Exchange error = %v (code %v), want code %v", err, got, tt.wantCode)
				}
				if !read {
					t.Error("Exchange did not read the response body")
				}
			})
		})
	}
}

func TestExchangeUnreachableEndpoint(t *testing.T) {
	srv, c := newTestServer(t, respond(http.StatusOK, `{"access_token":"at"}`))
	srv.Close()
	_, err := c.Exchange(t.Context(), testRequest(srv.URL+"/token"))
	if got := status.Code(err); got != codes.Unavailable {
		t.Errorf("Exchange error = %v (code %v), want code %v", err, got, codes.Unavailable)
	}
}

func TestNewTrustsCAFile(t *testing.T) {
	srv, trusting := newTestServer(t, respond(http.StatusOK, `{"access_token":"at"}`))
	if _, err := trusting.Exchange(t.Context(), testRequest(srv.URL+"/token")); err != nil {
		t.Errorf("Exchange with the server's CA: %v", err)
	}

	systemOnly, err := newClient("", nil)
	if err != nil {
		t.Fatalf("newClient: %v", err)
	}
	_, err = systemOnly.Exchange(t.Context(), testRequest(srv.URL+"/token"))
	if got := status.Code(err); got != codes.Unavailable {
		t.Errorf("Exchange without the server's CA: error = %v (code %v), want code %v", err, got, codes.Unavailable)
	}
}

func TestNewBlocksLoopbackAndMetadataAddresses(t *testing.T) {
	var requests atomic.Int32
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		respond(http.StatusOK, `{"access_token":"at"}`)(w, r)
	}))
	t.Cleanup(srv.Close)

	c, err := New(writeCAFile(t, srv))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	_, err = c.Exchange(t.Context(), testRequest(srv.URL+"/token"))
	if got := status.Code(err); got != codes.Unavailable {
		t.Errorf("Exchange to loopback = %v (code %v), want code %v", err, got, codes.Unavailable)
	}
	if n := requests.Load(); n != 0 {
		t.Errorf("loopback server got %d requests, want 0", n)
	}

	for _, tc := range []struct {
		addr    string
		blocked bool
	}{
		{"0.0.0.1:443", true},
		{"127.0.0.1:443", true},
		{"169.254.169.254:443", true},
		{"[::]:443", true},
		{"[::1]:443", true},
		{"[fe80::1]:443", true},
		{"[::ffff:127.0.0.1]:443", true},
		{"[::ffff:169.254.169.254]:443", true},
		{"[fd20:ce::254]:443", true},
		{"[fd00:ec2::254]:443", true},
		{"[fd00:ec2::23]:443", true},
		{"224.0.0.1:443", true},
		{"[ff02::1]:443", true},
		{"[fe80::1%eth0]:443", true},
		{"[::1%lo]:443", true},
		{"[fd00:ec2::254%eth0]:443", true},
		{"[64:ff9b::169.254.169.254]:443", true},
		{"[64:ff9b::127.0.0.1]:443", true},
		{"[64:ff9b:1::127.0.0.1]:443", true},
		{"255.255.255.255:443", true},
		{"240.0.0.1:443", true},
		{"100.100.100.200:443", true},
		{"192.0.0.192:443", true},
		{"[::127.0.0.1]:443", true},
		{"not-an-addr", true},
		{"93.184.216.34:443", false},
		{"[2606:2800:220:1:248:1893:25c8:1946]:443", false},
	} {
		err := dialControl("tcp", tc.addr, nil)
		if (err != nil) != tc.blocked {
			t.Errorf("dialControl(%q) = %v, want blocked=%v", tc.addr, err, tc.blocked)
		}
	}
}

func TestNewRejectsUnusableCAFile(t *testing.T) {
	srv := httptest.NewTLSServer(http.NotFoundHandler())
	t.Cleanup(srv.Close)
	validPEM := string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}))
	badCert := "-----BEGIN CERTIFICATE-----\nbm90IGEgY2VydA==\n-----END CERTIFICATE-----\n"
	privKey := "-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n"

	write := func(name, content string) string {
		path := filepath.Join(t.TempDir(), name)
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	// Multi-cert PEM bundle is accepted.
	if _, err := New(write("multi.pem", validPEM+"\n"+validPEM)); err != nil {
		t.Errorf("New(multi-cert) = %v, want nil", err)
	}
	for name, path := range map[string]string{
		"missing file":         filepath.Join(t.TempDir(), "missing.pem"),
		"empty file":           write("zero.pem", ""),
		"file without a cert":  write("empty.pem", "not a certificate\n"),
		"whitespace only":      write("blank.pem", "   \n"),
		"valid plus bad cert":  write("bad-second.pem", validPEM+badCert),
		"valid plus key":       write("with-key.pem", validPEM+privKey),
		"valid plus garbage":   write("trailing.pem", validPEM+"garbage\n"),
		"leading garbage":      write("leading.pem", "garbage\n"+validPEM),
		"interleaved garbage":  write("interleaved.pem", validPEM+"garbage\n"+validPEM),
		"corrupt first header": write("corrupt-first.pem", "----BEGIN CERTIFICATE-----\nAAAA\n"+validPEM),
		"PEM headers in cert":  write("headers.pem", strings.Replace(validPEM, "-----BEGIN CERTIFICATE-----\n", "-----BEGIN CERTIFICATE-----\nProc-Type: 4,ENCRYPTED\n\n", 1)),
		"oversized CA file":    write("huge.pem", strings.Repeat("a", maxCAFileBytes+1)),
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := New(path); err == nil {
				t.Errorf("New(%q) succeeded, want an error", path)
			}
		})
	}
}

func TestNewTransportHardeningSettings(t *testing.T) {
	t.Setenv("HTTPS_PROXY", "http://127.0.0.1:1")
	c, err := New("")
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	tr, ok := c.httpClient.Transport.(*http.Transport)
	if !ok {
		t.Fatalf("Transport type = %T, want *http.Transport", c.httpClient.Transport)
	}
	if tr.Proxy != nil {
		t.Error("Transport.Proxy is non-nil; expected proxy env vars to be ignored")
	}
	if tr.MaxConnsPerHost != maxConnsPerHost {
		t.Errorf("MaxConnsPerHost = %d, want %d", tr.MaxConnsPerHost, maxConnsPerHost)
	}
	if tr.ResponseHeaderTimeout != responseHeaderTimeout {
		t.Errorf("ResponseHeaderTimeout = %v, want %v", tr.ResponseHeaderTimeout, responseHeaderTimeout)
	}
	if tr.TLSClientConfig == nil || tr.TLSClientConfig.MinVersion != tls.VersionTLS12 {
		t.Errorf("TLSClientConfig.MinVersion = %v, want TLS 1.2", tr.TLSClientConfig)
	}
}

func TestExchangeRejectsUnsupportedTokenTypeForNonAccessToken(t *testing.T) {
	srv, c := newTestServer(t, respond(http.StatusOK, `{"access_token":"at","issued_token_type":"urn:ietf:params:oauth:token-type:jwt","token_type":"DPoP"}`))
	req := testRequest(srv.URL + "/token")
	req.RequestedTokenType = "urn:ietf:params:oauth:token-type:jwt"
	if _, err := c.Exchange(t.Context(), req); status.Code(err) != codes.Unavailable {
		t.Errorf("Exchange error = %v, want Unavailable", err)
	}
}

func TestExchangeClipsAndScrubsTransportError(t *testing.T) {
	longErr := errors.New(subjectToken + " " + strings.Repeat("x", maxDetailBytes+100))
	c := NewForTest(t, roundTripFunc(func(*http.Request) (*http.Response, error) {
		return nil, longErr
	}))
	_, err := c.Exchange(t.Context(), testRequest("https://sts.example/token"))
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("Exchange error = %v, want Unavailable", err)
	}
	if strings.Contains(err.Error(), subjectToken) {
		t.Errorf("transport error %q leaked subjectToken", err)
	}
	if len(err.Error()) > 2*maxDetailBytes {
		t.Errorf("transport error length = %d, want <= %d", len(err.Error()), 2*maxDetailBytes)
	}
}

func TestExchangeResponseHeaderTimeoutWhileCallerLiveIsUnavailable(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := NewForTest(t, roundTripFunc(func(*http.Request) (*http.Response, error) {
			return nil, context.DeadlineExceeded
		}))
		_, err := c.Exchange(t.Context(), testRequest("https://sts.example/token"))
		if status.Code(err) != codes.Unavailable {
			t.Errorf("Exchange error = %v (code %v), want Unavailable when caller ctx is still live", err, status.Code(err))
		}
	})
}
