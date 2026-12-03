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
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"strconv"
	"strings"
	"syscall"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.ate.dev/substrate/internal/egresspolicy"
)

const (
	grantTypeTokenExchange = "urn:ietf:params:oauth:grant-type:token-exchange"
	tokenTypeJWT           = "urn:ietf:params:oauth:token-type:jwt"
	tokenTypeAccessToken   = "urn:ietf:params:oauth:token-type:access_token"
	tokenTypeBearer        = "Bearer"
	tokenTypeNA            = "N_A"

	maxResponseBytes = 1 << 20
	maxCAFileBytes   = 1 << 20
	// Kept below Envoy's default 60 KiB max_request_headers_kb so a token
	// endpoint cannot return oversized headers or inflate the broker cache.
	maxAccessTokenBytes = 16 << 10
	// maxDetailBytes bounds the endpoint-supplied error fields an error carries.
	maxDetailBytes = 200
	// maxExpiresIn bounds expires_in so its conversion to a Duration can't
	// overflow.
	maxExpiresIn = 365 * 24 * 60 * 60

	maxConnsPerHost       = 32
	responseHeaderTimeout = 5 * time.Second
)

// blockedPrefixes covers special-purpose, loopback, link-local, NAT64,
// broadcast/Class E, and cloud metadata ranges that dialControl refuses.
// Keep in sync with resolved_address_filter in manifests/ate-install/atenet-egress.yaml.
var blockedPrefixes = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),
	netip.MustParsePrefix("127.0.0.0/8"),
	netip.MustParsePrefix("169.254.0.0/16"),
	netip.MustParsePrefix("100.100.100.200/32"), // Alibaba Cloud metadata
	netip.MustParsePrefix("192.0.0.192/32"),     // Oracle Cloud legacy metadata
	netip.MustParsePrefix("240.0.0.0/4"),        // Reserved + 255.255.255.255/32 broadcast
	netip.MustParsePrefix("::/96"),              // Unspecified, loopback, and deprecated IPv4-compatible IPv6
	netip.MustParsePrefix("64:ff9b::/96"),       // NAT64 well-known (RFC 6052)
	netip.MustParsePrefix("64:ff9b:1::/48"),     // NAT64 local-use (RFC 8215)
	netip.MustParsePrefix("fe80::/10"),
	netip.MustParsePrefix("fd20:ce::254/128"),
	netip.MustParsePrefix("fd00:ec2::254/128"),
	netip.MustParsePrefix("fd00:ec2::23/128"),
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
// in caFile, when set, which must hold only valid CERTIFICATE blocks. The
// client ignores proxy environment variables, does not follow redirects, and
// refuses connections to loopback, unspecified, link-local, multicast, NAT64,
// broadcast, zoned IPv6, and cloud metadata addresses.
func New(caFile string) (*Client, error) {
	return newClient(caFile, dialControl)
}

// NewForTest returns a Client that uses transport instead of the default
// filtered transport, while still refusing redirects. It accepts testing.TB
// structurally so production binaries do not link the testing package.
func NewForTest(tb interface {
	Helper()
	Fatalf(string, ...any)
}, transport http.RoundTripper) *Client {
	if tb == nil {
		panic("tokenexchange.NewForTest requires a non-nil testing.TB")
	}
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

func newClient(caFile string, control func(string, string, syscall.RawConn) error) (*Client, error) {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	transport.MaxConnsPerHost = maxConnsPerHost
	transport.ResponseHeaderTimeout = responseHeaderTimeout
	dialer := &net.Dialer{
		Timeout:   30 * time.Second,
		KeepAlive: 30 * time.Second,
		Control:   control,
	}
	transport.DialContext = dialer.DialContext
	tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12}
	if caFile != "" {
		certs, err := readCAFile(caFile)
		if err != nil {
			return nil, fmt.Errorf("reading token exchange CA file: %w", err)
		}
		roots, err := x509.SystemCertPool()
		if err != nil {
			return nil, fmt.Errorf("loading system roots: %w", err)
		}
		if err := appendCertsFromPEM(roots, certs); err != nil {
			return nil, fmt.Errorf("token exchange CA file %q: %w", caFile, err)
		}
		tlsCfg.RootCAs = roots
	}
	transport.TLSClientConfig = tlsCfg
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
	addr := ap.Addr().Unmap().WithZone("")
	if addr.IsLoopback() || addr.IsLinkLocalUnicast() || addr.IsLinkLocalMulticast() || addr.IsMulticast() || addr.IsUnspecified() {
		return fmt.Errorf("token endpoint resolved to blocked address %s", addr)
	}
	for _, p := range blockedPrefixes {
		if p.Contains(addr) {
			return fmt.Errorf("token endpoint resolved to blocked address %s", addr)
		}
	}
	return nil
}

func appendCertsFromPEM(roots *x509.CertPool, raw []byte) error {
	count := 0
	rest := raw
	for {
		rest = bytes.TrimSpace(rest)
		if len(rest) == 0 {
			break
		}
		// pem.Decode skips arbitrary leading text before the next BEGIN line.
		if !bytes.HasPrefix(rest, []byte("-----BEGIN ")) {
			return fmt.Errorf("contains non-PEM data")
		}
		var block *pem.Block
		block, rest = pem.Decode(rest)
		if block == nil {
			return fmt.Errorf("contains non-PEM data")
		}
		if block.Type != "CERTIFICATE" {
			return fmt.Errorf("contains unexpected PEM block type %q (want CERTIFICATE)", block.Type)
		}
		if len(block.Headers) != 0 {
			return fmt.Errorf("certificate #%d contains unexpected PEM headers", count+1)
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return fmt.Errorf("parsing certificate #%d: %w", count+1, err)
		}
		roots.AddCert(cert)
		count++
	}
	if count == 0 {
		return fmt.Errorf("contains no certificates")
	}
	return nil
}

// Exchange trades r.SubjectToken, a JWT, for a token at r.TokenURL within ctx.
// Empty optional fields (Resources, Audiences, Scopes, RequestedTokenType,
// AdditionalParameters) are omitted from the form post. Errors carry a gRPC
// code: PermissionDenied for a 403 or an OAuth denial, FailedPrecondition for
// a non-https TokenURL, a reserved AdditionalParameters key, or any other
// non-200 status below 429, DeadlineExceeded or Canceled when ctx ends before
// the response is read, and Unavailable for 429, 5xx, a failed connection, or
// an unusable 200 response.
func (c *Client) Exchange(ctx context.Context, r Request) (Token, error) {
	if r.SubjectToken == "" {
		return Token{}, status.Error(codes.FailedPrecondition, "subject_token must not be empty")
	}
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
		if p.Key == "" {
			return Token{}, status.Error(codes.FailedPrecondition, "additional parameter key must not be empty")
		}
		if egresspolicy.IsReservedTokenExchangeParam(p.Key) {
			return Token{}, status.Errorf(codes.FailedPrecondition, "additional parameter %q is a reserved RFC 8693 or client-authentication parameter", p.Key)
		}
		form.Add(p.Key, p.Value)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, r.TokenURL, strings.NewReader(form.Encode()))
	if err != nil {
		return Token{}, status.Errorf(codes.FailedPrecondition, "building token exchange request: %s", quoteClip(err.Error()))
	}
	// The form carries the subject token, which must not travel in cleartext
	// (RFC 6749 section 3.2, RFC 8693 section 2.1).
	if req.URL.Scheme != "https" {
		return Token{}, status.Errorf(codes.FailedPrecondition, "token URL scheme is %q, want https", req.URL.Scheme)
	}
	if req.URL.Host == "" || req.URL.User != nil || req.URL.RawQuery != "" || req.URL.ForceQuery || strings.ContainsRune(r.TokenURL, '#') {
		return Token{}, status.Error(codes.FailedPrecondition, "token URL must have a host and no userinfo, query, or fragment")
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return Token{}, transportError(ctx, "token exchange request", r.SubjectToken, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return Token{}, transportError(ctx, "reading token exchange response", r.SubjectToken, err)
	}
	if len(body) > maxResponseBytes {
		return Token{}, status.Errorf(codes.Unavailable, "token exchange response exceeds %d bytes", maxResponseBytes)
	}

	if resp.StatusCode == http.StatusOK {
		return parseToken(body, r.RequestedTokenType)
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
	detail := oauthErr.detail(r.SubjectToken)
	if detail == "" && len(body) > 0 && resp.StatusCode >= http.StatusBadRequest && !bytes.Contains(body, []byte("access_token")) {
		// The body is not an OAuth error response, for example a proxy's
		// plain-text page, so report the scrubbed body itself.
		detail = fmt.Sprintf(": body %s", quoteClip(scrubSubjectToken(string(body), r.SubjectToken)))
	}
	return Token{}, status.Errorf(code, "token endpoint returned %d%s", resp.StatusCode, detail)
}

// transportError maps an error from sending the request or reading the
// response. When ctx has ended, that is the cause, reported as
// DeadlineExceeded or Canceled; anything else, including a transport timeout
// while ctx is live, is Unavailable.
func transportError(ctx context.Context, what, subjectToken string, err error) error {
	code := codes.Unavailable
	if ctx.Err() != nil {
		code = status.FromContextError(ctx.Err()).Code()
	}
	return status.Errorf(code, "%s: %s", what, quoteClip(scrubSubjectToken(err.Error(), subjectToken)))
}

// parseToken reads a successful token exchange response.
func parseToken(body []byte, requestedTokenType string) (Token, error) {
	var r struct {
		AccessToken     string `json:"access_token"`
		IssuedTokenType string `json:"issued_token_type"`
		TokenType       string `json:"token_type"`
		ExpiresIn       *int64 `json:"expires_in"`
	}
	if err := json.Unmarshal(body, &r); err != nil {
		return Token{}, status.Errorf(codes.Unavailable, "parsing token exchange response: %s", quoteClip(err.Error()))
	}
	if requestedTokenType != "" && r.IssuedTokenType != "" && r.IssuedTokenType != requestedTokenType {
		return Token{}, status.Errorf(codes.Unavailable, "token endpoint issued token type %s, want %q", quoteClip(r.IssuedTokenType), requestedTokenType)
	}
	// When token_type is present (case-insensitive per RFC 6749 section 7.1),
	// require Bearer for access tokens, or Bearer/N_A for other token types;
	// omitted token_type is tolerated for non-strict endpoints.
	expectBearer := requestedTokenType == tokenTypeAccessToken ||
		(requestedTokenType == "" && (r.IssuedTokenType == "" || r.IssuedTokenType == tokenTypeAccessToken))
	if r.TokenType != "" {
		if expectBearer && !strings.EqualFold(r.TokenType, tokenTypeBearer) {
			return Token{}, status.Errorf(codes.Unavailable, "token endpoint issued token_type %s, want %q", quoteClip(r.TokenType), tokenTypeBearer)
		}
		if !expectBearer && !strings.EqualFold(r.TokenType, tokenTypeBearer) && !strings.EqualFold(r.TokenType, tokenTypeNA) {
			return Token{}, status.Errorf(codes.Unavailable, "token endpoint issued unsupported token_type %s", quoteClip(r.TokenType))
		}
	}
	if !isAccessToken(r.AccessToken) {
		return Token{}, status.Error(codes.Unavailable, "token endpoint returned an empty access_token, one with leading or trailing spaces, or characters outside VSCHAR")
	}
	if len(r.AccessToken) > maxAccessTokenBytes {
		return Token{}, status.Errorf(codes.Unavailable, "token endpoint returned access_token exceeding %d bytes", maxAccessTokenBytes)
	}
	tok := Token{AccessToken: r.AccessToken}
	if r.ExpiresIn != nil {
		if *r.ExpiresIn <= 0 {
			return Token{}, status.Errorf(codes.Unavailable, "token endpoint returned expires_in %d", *r.ExpiresIn)
		}
		tok.ExpiresAt = time.Now().Add(time.Duration(min(*r.ExpiresIn, maxExpiresIn)) * time.Second)
	}
	return tok, nil
}

// isAccessToken reports whether s is 1*VSCHAR (RFC 6749 Appendix A.12) without
// leading or trailing spaces, which HTTP/2 forbids in header values (RFC 9113
// section 8.2.1).
func isAccessToken(s string) bool {
	if s == "" || s[0] == ' ' || s[len(s)-1] == ' ' {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < ' ' || s[i] > '~' {
			return false
		}
	}
	return true
}

// oauthError is an OAuth 2.0 error response (RFC 6749 section 5.2).
type oauthError struct {
	Error       string `json:"error"`
	Description string `json:"error_description"`
}

// detail formats e for an error message, scrubbed, clipped, and quoted, or ""
// when the response carried neither field.
func (e oauthError) detail(subjectToken string) string {
	if e.Error == "" && e.Description == "" {
		return ""
	}
	return fmt.Sprintf(": error %s, error_description %s",
		quoteClip(scrubSubjectToken(e.Error, subjectToken)),
		quoteClip(scrubSubjectToken(e.Description, subjectToken)))
}

func scrubSubjectToken(s, subjectToken string) string {
	if subjectToken == "" {
		return s
	}
	return strings.ReplaceAll(s, subjectToken, "[REDACTED]")
}

// quoteClip caps s at maxDetailBytes and quotes it so error messages remain
// bounded valid UTF-8.
func quoteClip(s string) string {
	if len(s) > maxDetailBytes {
		s = s[:maxDetailBytes]
	}
	return strconv.Quote(s)
}
