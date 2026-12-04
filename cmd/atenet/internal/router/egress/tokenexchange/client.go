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

// Package tokenexchange exchanges actor JWTs for access tokens at OAuth 2.0
// token exchange endpoints (RFC 8693).
package tokenexchange

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"strings"
	"syscall"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	grantTypeTokenExchange = "urn:ietf:params:oauth:grant-type:token-exchange"
	tokenTypeJWT           = "urn:ietf:params:oauth:token-type:jwt"
	tokenTypeAccessToken   = "urn:ietf:params:oauth:token-type:access_token"
	tokenTypeBearer        = "Bearer"
	tokenTypeNA            = "N_A"

	maxResponseBytes = 1 << 20
	maxCAFileBytes   = 1 << 20
	// maxAccessTokenBytes bounds the issued token so an oversized token cannot
	// bloat caches or exceed HTTP header limits.
	maxAccessTokenBytes = 16 * 1024
	// maxDetailBytes bounds the endpoint-supplied error fields an error carries.
	maxDetailBytes = 200
	// maxExpiresIn bounds expires_in so its conversion to a Duration can't
	// overflow.
	maxExpiresIn = 365 * 24 * 60 * 60
)

// reservedParams are the RFC 8693 section 2.1 form parameters managed by
// structured fields on Request.
var reservedParams = map[string]bool{
	"grant_type":           true,
	"subject_token":        true,
	"subject_token_type":   true,
	"actor_token":          true,
	"actor_token_type":     true,
	"resource":             true,
	"audience":             true,
	"scope":                true,
	"requested_token_type": true,
}

// deniedErrors are the OAuth error codes that mean the endpoint refused this
// actor's exchange: invalid_target from RFC 8693 section 2.2.2, the rest from
// RFC 6749 section 5.2.
var deniedErrors = map[string]bool{
	"invalid_grant":       true,
	"invalid_target":      true,
	"unauthorized_client": true,
	"invalid_scope":       true,
}

// blockedPrefixes covers the ranges in manifests/ate-install/atenet-egress.yaml's
// resolved_address_filter that netip.Addr's loopback, link-local, and unspecified
// methods do not already match.
var blockedPrefixes = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),
	netip.MustParsePrefix("fd20:ce::254/128"),  // GCE IPv6 metadata
	netip.MustParsePrefix("fd00:ec2::254/128"), // AWS IPv6 metadata
	netip.MustParsePrefix("fd00:ec2::23/128"),  // EKS Pod Identity
}

// FormEntry is a single key-value entry in the exchange form body.
type FormEntry struct {
	Key   string
	Value string
}

// Request holds the parameters of one RFC 8693 token exchange.
type Request struct {
	TokenURL             string
	SubjectToken         string
	Resources            []string
	Audiences            []string
	Scopes               []string
	RequestedTokenType   string
	AdditionalParameters []FormEntry
}

// Token is a token issued by a token endpoint.
type Token struct {
	AccessToken string
	// ExpiresAt is zero when the endpoint did not return expires_in.
	ExpiresAt time.Time
}

// Client sends token exchange requests.
type Client struct {
	httpClient *http.Client
}

// New returns a Client that trusts the system roots plus the PEM certificates
// in caFile, when set, which must hold at least one. The client ignores proxy
// environment variables, does not follow redirects, and refuses connections to
// loopback, unspecified, link-local, and cloud metadata addresses.
func New(caFile string) (*Client, error) {
	return newClient(caFile, dialControl)
}

func newClient(caFile string, control func(string, string, syscall.RawConn) error) (*Client, error) {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	dialer := &net.Dialer{
		Timeout:   30 * time.Second,
		KeepAlive: 30 * time.Second,
		Control:   control,
	}
	transport.DialContext = dialer.DialContext
	if caFile != "" {
		certs, err := readCAFile(caFile)
		if err != nil {
			return nil, fmt.Errorf("reading token exchange CA file: %w", err)
		}
		roots, err := x509.SystemCertPool()
		if err != nil {
			return nil, fmt.Errorf("loading system roots: %w", err)
		}
		if !roots.AppendCertsFromPEM(certs) {
			return nil, fmt.Errorf("token exchange CA file %q contains no certificates", caFile)
		}
		transport.TLSClientConfig = &tls.Config{RootCAs: roots}
	}
	return &Client{httpClient: &http.Client{
		Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}}, nil
}

func readCAFile(path string) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, maxCAFileBytes+1))
	if err != nil {
		return nil, err
	}
	if len(data) > maxCAFileBytes {
		return nil, fmt.Errorf("exceeds %d bytes", maxCAFileBytes)
	}
	return data, nil
}

func dialControl(_ string, address string, _ syscall.RawConn) error {
	ap, err := netip.ParseAddrPort(address)
	if err != nil {
		return fmt.Errorf("parsing resolved address %q: %w", address, err)
	}
	if ap.Addr().Zone() != "" {
		return fmt.Errorf("token endpoint resolved to zoned address %s", ap.Addr())
	}
	addr := ap.Addr().Unmap()
	if addr.IsLoopback() || addr.IsLinkLocalUnicast() || addr.IsUnspecified() {
		return fmt.Errorf("token endpoint resolved to blocked address %s", addr)
	}
	for _, p := range blockedPrefixes {
		if p.Contains(addr) {
			return fmt.Errorf("token endpoint resolved to blocked address %s", addr)
		}
	}
	return nil
}

// Exchange trades r.SubjectToken, a JWT, for a token at r.TokenURL within ctx.
// Empty optional fields (Resources, Audiences, Scopes, RequestedTokenType,
// AdditionalParameters) are omitted from the form post. Errors carry a gRPC
// code: PermissionDenied for a 403 or an OAuth denial, FailedPrecondition for
// a non-https TokenURL, a reserved AdditionalParameters key, an oversized
// access_token, or any other non-200 status below 429, DeadlineExceeded or
// Canceled when ctx ends before the response is read, and Unavailable for 429,
// 5xx, a failed connection, or an unusable 200 response.
func (c *Client) Exchange(ctx context.Context, r Request) (Token, error) {
	form := url.Values{
		"grant_type":         {grantTypeTokenExchange},
		"subject_token":      {r.SubjectToken},
		"subject_token_type": {tokenTypeJWT},
	}
	for _, res := range r.Resources {
		form.Add("resource", res)
	}
	for _, aud := range r.Audiences {
		form.Add("audience", aud)
	}
	if len(r.Scopes) > 0 {
		form.Set("scope", strings.Join(r.Scopes, " "))
	}
	if r.RequestedTokenType != "" {
		form.Set("requested_token_type", r.RequestedTokenType)
	}
	for _, p := range r.AdditionalParameters {
		if reservedParams[p.Key] {
			return Token{}, status.Errorf(codes.FailedPrecondition, "additional parameter %q is a reserved RFC 8693 parameter", p.Key)
		}
		form.Add(p.Key, p.Value)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, r.TokenURL, strings.NewReader(form.Encode()))
	if err != nil {
		return Token{}, status.Errorf(codes.FailedPrecondition, "building token exchange request: %v", err)
	}
	// The form carries the subject token, which must not travel in cleartext
	// (RFC 6749 section 3.2, RFC 8693 section 2.1).
	if req.URL.Scheme != "https" {
		return Token{}, status.Errorf(codes.FailedPrecondition, "token URL scheme is %q, want https", req.URL.Scheme)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	sentAt := time.Now()
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return Token{}, transportError(ctx, "token exchange request", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return Token{}, transportError(ctx, "reading token exchange response", err)
	}
	if len(body) > maxResponseBytes {
		return Token{}, status.Errorf(codes.Unavailable, "token exchange response exceeds %d bytes", maxResponseBytes)
	}

	if resp.StatusCode == http.StatusOK {
		return parseToken(body, r.RequestedTokenType, sentAt)
	}
	var oauthErr oauthError
	// A body that is not an OAuth error response leaves both fields empty.
	_ = json.Unmarshal(body, &oauthErr)
	code := codes.FailedPrecondition
	switch {
	case resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500:
		code = codes.Unavailable
	case resp.StatusCode == http.StatusForbidden:
		// Some endpoints deny an exchange with 403 rather than a 400
		// invalid_grant.
		code = codes.PermissionDenied
	case (resp.StatusCode == http.StatusBadRequest || resp.StatusCode == http.StatusUnauthorized) && deniedErrors[oauthErr.Error]:
		code = codes.PermissionDenied
	}
	return Token{}, status.Errorf(code, "token endpoint returned %d%s", resp.StatusCode, oauthErr.detail(r.SubjectToken))
}

// transportError maps an error from sending the request or reading the
// response. When ctx has ended, that is the cause, reported as
// DeadlineExceeded or Canceled; anything else, including a transport timeout
// while ctx is live, is Unavailable.
func transportError(ctx context.Context, what string, err error) error {
	code := codes.Unavailable
	if ctx.Err() != nil {
		code = status.FromContextError(ctx.Err()).Code()
	}
	return status.Errorf(code, "%s: %v", what, err)
}

// parseToken reads a successful token exchange response, anchoring ExpiresAt to
// sentAt so request latency and backend processing time are not added to expires_in.
func parseToken(body []byte, requestedTokenType string, sentAt time.Time) (Token, error) {
	var r struct {
		AccessToken     string `json:"access_token"`
		IssuedTokenType string `json:"issued_token_type"`
		TokenType       string `json:"token_type"`
		ExpiresIn       *int64 `json:"expires_in"`
	}
	if err := json.Unmarshal(body, &r); err != nil {
		return Token{}, status.Errorf(codes.Unavailable, "parsing token exchange response: %q", clip(err.Error()))
	}
	if requestedTokenType != "" && r.IssuedTokenType != "" && r.IssuedTokenType != requestedTokenType {
		return Token{}, status.Errorf(codes.Unavailable, "token endpoint issued token type %q, want %q", clip(r.IssuedTokenType), requestedTokenType)
	}
	// When token_type is present (case-insensitive per RFC 6749 section 7.1),
	// require Bearer for access tokens, or Bearer/N_A for other token types;
	// omitted token_type is tolerated for non-strict endpoints.
	expectBearer := requestedTokenType == tokenTypeAccessToken ||
		(requestedTokenType == "" && (r.IssuedTokenType == "" || r.IssuedTokenType == tokenTypeAccessToken))
	if r.TokenType != "" {
		if expectBearer && !strings.EqualFold(r.TokenType, tokenTypeBearer) {
			return Token{}, status.Errorf(codes.Unavailable, "token endpoint issued token_type %q, want %q", clip(r.TokenType), tokenTypeBearer)
		}
		if !expectBearer && !strings.EqualFold(r.TokenType, tokenTypeBearer) && !strings.EqualFold(r.TokenType, tokenTypeNA) {
			return Token{}, status.Errorf(codes.Unavailable, "token endpoint issued unsupported token_type %q", clip(r.TokenType))
		}
	}
	if !isAccessToken(r.AccessToken) {
		return Token{}, status.Error(codes.Unavailable, "token endpoint returned an empty access_token or one with characters outside VSCHAR")
	}
	if len(r.AccessToken) > maxAccessTokenBytes {
		return Token{}, status.Errorf(codes.FailedPrecondition, "token endpoint returned access_token exceeding %d bytes", maxAccessTokenBytes)
	}
	tok := Token{AccessToken: r.AccessToken}
	if r.ExpiresIn != nil {
		if *r.ExpiresIn <= 0 {
			return Token{}, status.Errorf(codes.Unavailable, "token endpoint returned expires_in %d", *r.ExpiresIn)
		}
		tok.ExpiresAt = sentAt.Add(time.Duration(min(*r.ExpiresIn, maxExpiresIn)) * time.Second)
	}
	return tok, nil
}

// isAccessToken reports whether s is 1*VSCHAR, the access-token syntax of
// RFC 6749 Appendix A.12: printable ASCII, space included.
func isAccessToken(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < ' ' || s[i] > '~' {
			return false
		}
	}
	return s != ""
}

// oauthError is an OAuth 2.0 error response (RFC 6749 section 5.2).
type oauthError struct {
	Error       string `json:"error"`
	Description string `json:"error_description"`
}

// detail formats e for an error message, scrubbed, clipped, and quoted, or ""
// when the response did not carry an OAuth error code.
func (e oauthError) detail(subjectToken string) string {
	if e.Error == "" {
		return ""
	}
	return fmt.Sprintf(": error %q, error_description %q",
		clip(scrubSubjectToken(e.Error, subjectToken)),
		clip(scrubSubjectToken(e.Description, subjectToken)))
}

func scrubSubjectToken(s, subjectToken string) string {
	if subjectToken == "" {
		return s
	}
	return strings.ReplaceAll(s, subjectToken, "[REDACTED]")
}

// clip caps s at maxDetailBytes for %q-formatted error messages.
func clip(s string) string {
	if len(s) <= maxDetailBytes {
		return s
	}
	return s[:maxDetailBytes]
}
