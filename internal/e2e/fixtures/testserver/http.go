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

package main

import (
	"crypto/sha256"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/spf13/cobra"

	"go.ate.dev/substrate/internal/actoridjwt"
)

// echoedHeaders is the /echoheaders response body.
type echoedHeaders struct {
	// Headers holds the request headers the origin received, keyed by
	// canonical name, with repeated values joined by ",".
	Headers map[string]string `json:"headers"`
}

// dialResult is the /dial response body.
type dialResult struct {
	Address string `json:"address"`
	// OK reports whether the TCP connection was established.
	OK    bool   `json:"ok"`
	Error string `json:"error,omitempty"`
}

// clientCertificate is the /clientcert response body.
type clientCertificate struct {
	// URIs are the URI SANs of the leaf the client presented, if it presented
	// one.
	URIs []string `json:"uris"`
	// SHA256 is the unpadded base64url SHA-256 of the leaf's DER, the form a
	// JWT's cnf.x5t#S256 claim takes.
	SHA256 string `json:"sha256,omitempty"`
	// Authorization is the request's Authorization header.
	Authorization string `json:"authorization,omitempty"`
}

// httpNextProtos makes the http origin prefer HTTP/1.1 over TLS.
var httpNextProtos = []string{"http/1.1"}

// defaultDialTimeout is the /dial timeout when the request sets none.
const defaultDialTimeout = 3 * time.Second

// newHTTPHandler is the HTTP/1.1 origin an Actor's egress lands on. It exists so
// a test can assert the destination port is recovered from SO_ORIGINAL_DST
// rather than defaulted from the URL scheme: the actor fetches its /healthz on a
// non-standard port, and the gateway's access log is expected to carry that
// port. The optional body makes the same fixture useful for assertions about a
// response inside the egress tunnel. /echoheaders and every path under it
// return the request headers as they arrived, which is how a suite sees what
// the gateway put on the wire.
// /clientcert reports the client certificate the request's TLS connection
// presented, with --request-client-cert.
// The /fetch handler for e2e tests that need test requests with bodies.
// /dial reports whether this pod can open a TCP connection to an address; see
// dial. POST /token is a fake RFC 8693 token endpoint; see exchangeToken.
func newHTTPHandler(body string) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		if body != "" {
			_, _ = io.WriteString(w, body)
		}
	})
	echoHeaders := func(w http.ResponseWriter, r *http.Request) {
		echoed := echoedHeaders{Headers: make(map[string]string, len(r.Header))}
		for name, values := range r.Header {
			echoed.Headers[name] = strings.Join(values, ",")
		}
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(echoed); err != nil {
			log.Printf("testserver http: encoding /echoheaders response: %v", err)
		}
	}
	mux.HandleFunc("/echoheaders", echoHeaders)
	mux.HandleFunc("/echoheaders/", echoHeaders)
	mux.HandleFunc("POST /fetch", func(w http.ResponseWriter, r *http.Request) {
		log.Printf("testserver http: received POST /fetch")
		if _, err := io.Copy(io.Discard, r.Body); err != nil {
			http.Error(w, fmt.Sprintf("reading request body: %v", err), http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("/dial", dial)
	mux.HandleFunc("/clientcert", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(clientCertificateOf(r)); err != nil {
			log.Printf("testserver http: encoding /clientcert response: %v", err)
		}
	})
	var tokenSeq atomic.Int64
	mux.HandleFunc("POST /token", func(w http.ResponseWriter, r *http.Request) {
		exchangeToken(w, r, &tokenSeq)
	})
	mux.HandleFunc("POST /token/invalid-grant", func(w http.ResponseWriter, _ *http.Request) {
		oauthError(w, "invalid_grant", "actor denied")
	})
	mux.HandleFunc("POST /token/invalid-request", func(w http.ResponseWriter, _ *http.Request) {
		oauthError(w, "invalid_request", "bad exchange")
	})
	mux.HandleFunc("POST /token/unavailable", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		if err := json.NewEncoder(w).Encode(map[string]string{"error": "temporarily_unavailable", "error_description": "sts overloaded"}); err != nil {
			log.Printf("testserver http: encoding /token/unavailable response: %v", err)
		}
	})
	return mux
}

func clientCertificateOf(r *http.Request) clientCertificate {
	cert := clientCertificate{URIs: []string{}, Authorization: r.Header.Get("Authorization")}
	if r.TLS == nil || len(r.TLS.PeerCertificates) == 0 {
		return cert
	}
	leaf := r.TLS.PeerCertificates[0]
	for _, uri := range leaf.URIs {
		cert.URIs = append(cert.URIs, uri.String())
	}
	sum := sha256.Sum256(leaf.Raw)
	cert.SHA256 = base64.RawURLEncoding.EncodeToString(sum[:])
	return cert
}

// The RFC 8693 values exchangeToken accepts.
const (
	grantTypeTokenExchange = "urn:ietf:params:oauth:grant-type:token-exchange"
	tokenTypeJWT           = "urn:ietf:params:oauth:token-type:jwt"
	tokenTypeAccessToken   = "urn:ietf:params:oauth:token-type:access_token"
)

// exchangeToken answers an RFC 8693 token exchange with an access token
// encoding the subject JWT's aud, the form audience, the JWT sub, TTL, UID
// (when present), the scope, optional RFC 8693 parameters, and a monotonic
// sequence number so suites can verify both request fields and cache reuse. It
// does not verify the JWT's signature.
func exchangeToken(w http.ResponseWriter, r *http.Request, seq *atomic.Int64) {
	if err := r.ParseForm(); err != nil {
		oauthError(w, "invalid_request", err.Error())
		return
	}
	form := r.PostForm
	if form.Get("grant_type") != grantTypeTokenExchange || form.Get("subject_token_type") != tokenTypeJWT {
		oauthError(w, "invalid_request", "want an RFC 8693 exchange of a JWT")
		return
	}
	reqType := form.Get("requested_token_type")
	if reqType != "" && reqType != tokenTypeAccessToken {
		oauthError(w, "invalid_request", fmt.Sprintf("unsupported requested_token_type %q", reqType))
		return
	}
	var claims struct {
		Sub   string                          `json:"sub"`
		Aud   []string                        `json:"aud"`
		Exp   int64                           `json:"exp"`
		Iat   int64                           `json:"iat"`
		Actor *actoridjwt.WireSubstrateClaims `json:"actor.ate.dev"`
	}
	parts := strings.Split(form.Get("subject_token"), ".")
	if len(parts) != 3 || parts[0] == "" || parts[2] == "" {
		oauthError(w, "invalid_grant", "subject_token is not a JWT")
		return
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err == nil {
		err = json.Unmarshal(payload, &claims)
	}
	if err != nil {
		oauthError(w, "invalid_grant", fmt.Sprintf("decoding the subject_token payload: %v", err))
		return
	}
	if claims.Sub == "" {
		oauthError(w, "invalid_grant", "subject_token has no sub")
		return
	}
	if len(claims.Aud) == 0 || claims.Aud[0] == "" {
		oauthError(w, "invalid_grant", "subject_token has no aud")
		return
	}
	if claims.Exp <= time.Now().Unix() || claims.Exp <= claims.Iat {
		oauthError(w, "invalid_grant", "subject_token has invalid exp/iat")
		return
	}
	tokParts := []string{
		"exchanged",
		strings.Join(claims.Aud, ","),
		strings.Join(form["audience"], ","),
		claims.Sub,
		fmt.Sprintf("ttl=%d", claims.Exp-claims.Iat),
		form.Get("scope"),
	}
	if claims.Actor != nil && claims.Actor.ActorUID != "" {
		tokParts = append(tokParts, "uid="+claims.Actor.ActorUID)
	}
	if res := form["resource"]; len(res) > 0 {
		tokParts = append(tokParts, strings.Join(res, ","))
	}
	if reqType != "" {
		tokParts = append(tokParts, reqType)
	}
	if tenant := form.Get("tenant"); tenant != "" {
		tokParts = append(tokParts, tenant)
	}
	tokParts = append(tokParts, fmt.Sprintf("seq=%d", seq.Add(1)))
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(map[string]any{
		"access_token":      strings.Join(tokParts, "."),
		"issued_token_type": tokenTypeAccessToken,
		"token_type":        "Bearer",
		"expires_in":        600,
	}); err != nil {
		log.Printf("testserver http: encoding /token response: %v", err)
	}
}

// oauthError writes an RFC 6749 section 5.2 error response.
func oauthError(w http.ResponseWriter, code, description string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusBadRequest)
	if err := json.NewEncoder(w).Encode(map[string]string{"error": code, "error_description": description}); err != nil {
		log.Printf("testserver http: encoding /token error: %v", err)
	}
}

// acceptingConnect answers every CONNECT with 200, as a forward proxy does
// when it opens the tunnel, and hands anything else to next. Nothing is
// relayed: the server stands in for a proxy only so that a client whose
// CONNECT is refused can tell the refusal did not come from here. A ServeMux
// alone would answer a CONNECT 404, which is harder to tell from one.
func acceptingConnect(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodConnect {
			next.ServeHTTP(w, r)
			return
		}
		// A 2xx to a CONNECT has no body; say so, or the server frames one.
		w.Header().Set("Content-Length", "0")
		w.WriteHeader(http.StatusOK)
	})
}

// dial opens a TCP connection to ?address=<host:port> within ?timeout=
// (default 3s) and closes it again. A suite uses it to check what this pod
// can reach, such as whether a NetworkPolicy lets the pod's traffic through.
// A malformed request gets a 400 rather than ok=false, so a mistake in the
// caller is not mistaken for an unreachable address.
func dial(w http.ResponseWriter, r *http.Request) {
	address := r.URL.Query().Get("address")
	if _, port, err := net.SplitHostPort(address); err != nil || port == "" {
		http.Error(w, fmt.Sprintf("address parameter %q is not <host>:<port>", address), http.StatusBadRequest)
		return
	}
	timeout := defaultDialTimeout
	if raw := r.URL.Query().Get("timeout"); raw != "" {
		parsed, err := time.ParseDuration(raw)
		if err != nil || parsed <= 0 {
			http.Error(w, fmt.Sprintf("timeout parameter %q is not a positive duration", raw), http.StatusBadRequest)
			return
		}
		timeout = parsed
	}

	result := dialResult{Address: address}
	dialer := net.Dialer{Timeout: timeout}
	if conn, err := dialer.DialContext(r.Context(), "tcp", address); err != nil {
		result.Error = err.Error()
	} else {
		result.OK = true
		_ = conn.Close()
	}
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(result); err != nil {
		log.Printf("testserver http: encoding /dial response: %v", err)
	}
}

func newHTTPCmd() *cobra.Command {
	var (
		listenAddress     string
		certFile          string
		keyFile           string
		body              string
		acceptConnect     bool
		requestClientCert bool
	)
	cmd := &cobra.Command{
		Use:   "http",
		Short: "Serve an HTTP/1.1 origin answering /healthz, /echoheaders, POST /fetch, POST /token, /dial and /clientcert, and with --accept-connect any CONNECT.",
		Args:  cobra.NoArgs,
		RunE: func(_ *cobra.Command, _ []string) error {
			handler := newHTTPHandler(body)
			if acceptConnect {
				handler = acceptingConnect(handler)
			}
			server := &http.Server{
				Addr:              listenAddress,
				Handler:           handler,
				ReadHeaderTimeout: 10 * time.Second,
				WriteTimeout:      2 * time.Minute,
			}
			if requestClientCert {
				if certFile == "" {
					return fmt.Errorf("--request-client-cert requires --tls-cert and --tls-key")
				}
				server.TLSConfig = &tls.Config{ClientAuth: tls.RequestClientCert}
			}
			log.Printf("testserver http: listening on %s", listenAddress)
			return serveHTTP(server, certFile, keyFile, httpNextProtos)
		},
	}
	cmd.Flags().StringVar(&listenAddress, "listen", ":8080", "Address the origin serves cleartext HTTP on.")
	cmd.Flags().StringVar(&certFile, "tls-cert", "", "PEM certificate file; with --tls-key, also serves HTTPS on :8443.")
	cmd.Flags().StringVar(&keyFile, "tls-key", "", "PEM private key file; with --tls-cert, also serves HTTPS on :8443.")
	cmd.Flags().StringVar(&body, "body", "", "Response body for /healthz.")
	cmd.Flags().BoolVar(&requestClientCert, "request-client-cert", false, "Ask HTTPS clients for a certificate, without verifying it, for /clientcert to report.")
	cmd.Flags().BoolVar(&acceptConnect, "accept-connect", false, "Answer CONNECT requests 200, as a forward proxy would, without relaying anything.")
	return cmd
}
