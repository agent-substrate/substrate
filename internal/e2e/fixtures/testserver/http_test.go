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
	"bufio"
	"bytes"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"go.ate.dev/substrate/internal/actoridjwt"
)

func TestHTTPHandlerDefaultsToEmptyHealthz(t *testing.T) {
	server := startOriginServer(t, newHTTPHandler(""), "", "")

	client := &http.Client{Timeout: 2 * time.Second}
	response, err := client.Get(server.httpURL + "/healthz")
	if err != nil {
		t.Fatalf("GET /healthz: %v", err)
	}
	defer response.Body.Close()

	if response.StatusCode != http.StatusOK {
		t.Fatalf("GET /healthz status = %d, want %d", response.StatusCode, http.StatusOK)
	}
	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("reading /healthz: %v", err)
	}
	if len(body) != 0 {
		t.Errorf("GET /healthz body = %q, want empty", body)
	}
}

func TestHTTPHandlerEchoesRequestHeaders(t *testing.T) {
	server := startOriginServer(t, newHTTPHandler(""), "", "")

	// Long enough to catch a truncated value, the size of a JWT.
	token := strings.Repeat("eyJhbGciOiJFUzI1NiJ9.", 64)
	for _, path := range []string{"/echoheaders", "/echoheaders/scoped/x"} {
		t.Run(path, func(t *testing.T) {
			request, err := http.NewRequest(http.MethodGet, server.httpURL+path, nil)
			if err != nil {
				t.Fatalf("building request: %v", err)
			}
			// Sent lowercase on the wire; the origin reports it canonicalized.
			request.Header["authorization"] = []string{"Bearer placeholder"}
			request.Header.Set("X-Actor-Token", token)
			request.Header.Add("X-Repeated", "one")
			request.Header.Add("X-Repeated", "two")

			client := &http.Client{Timeout: 2 * time.Second}
			response, err := client.Do(request)
			if err != nil {
				t.Fatalf("GET %s: %v", path, err)
			}
			defer response.Body.Close()

			if response.StatusCode != http.StatusOK {
				t.Fatalf("GET %s status = %d, want %d", path, response.StatusCode, http.StatusOK)
			}
			if got := response.Header.Get("Content-Type"); got != "application/json" {
				t.Errorf("GET %s Content-Type = %q, want application/json", path, got)
			}
			var echoed echoedHeaders
			if err := json.NewDecoder(response.Body).Decode(&echoed); err != nil {
				t.Fatalf("decoding %s: %v", path, err)
			}
			for name, want := range map[string]string{
				"Authorization": "Bearer placeholder",
				"X-Actor-Token": token,
				"X-Repeated":    "one,two",
			} {
				if got := echoed.Headers[name]; got != want {
					t.Errorf("echoed %s = %q, want %q", name, got, want)
				}
			}
			if got, ok := echoed.Headers["X-Absent"]; ok {
				t.Errorf("echoed X-Absent = %q for a header the request did not carry, want it missing", got)
			}
		})
	}
}

func TestHTTPSTestResponseUsesHTTP11AndVerifiedIdentity(t *testing.T) {
	cert := writeOriginCertificate(t)
	server := startOriginServer(t, newHTTPHandler("fixture response"), cert.certFile, cert.keyFile)

	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(cert.caPEM) {
		t.Fatal("adding fixture CA to trust pool")
	}
	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	protocols.SetHTTP2(true)
	client := &http.Client{
		Timeout: 2 * time.Second,
		Transport: &http.Transport{
			Protocols: protocols,
			TLSClientConfig: &tls.Config{
				RootCAs:    roots,
				ServerName: "127.0.0.1",
			},
		},
	}
	response, err := client.Get(server.httpsURL + "/healthz")
	if err != nil {
		t.Fatalf("GET /healthz over verified TLS: %v", err)
	}
	defer response.Body.Close()

	if response.Proto != "HTTP/1.1" {
		t.Errorf("HTTPS response protocol with HTTP/2 offered = %q, want HTTP/1.1", response.Proto)
	}
	if response.StatusCode != http.StatusOK {
		t.Errorf("HTTPS response status = %d, want %d", response.StatusCode, http.StatusOK)
	}
	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("reading HTTPS response: %v", err)
	}
	if string(body) != "fixture response" {
		t.Errorf("HTTPS response body = %q, want %q", body, "fixture response")
	}
}

type logWatcher struct {
	target string
	once   sync.Once
	seen   chan struct{}

	mu  sync.Mutex
	buf bytes.Buffer
}

func newLogWatcher(target string) *logWatcher {
	return &logWatcher{target: target, seen: make(chan struct{})}
}

func (w *logWatcher) Write(p []byte) (int, error) {
	w.mu.Lock()
	n, err := w.buf.Write(p)
	matched := strings.Contains(w.buf.String(), w.target)
	w.mu.Unlock()
	if matched {
		w.once.Do(func() { close(w.seen) })
	}
	return n, err
}

func (w *logWatcher) String() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.String()
}

func TestHTTPHandlerFetch(t *testing.T) {
	server := startOriginServer(t, newHTTPHandler(""), "", "")
	client := &http.Client{Timeout: 2 * time.Second}

	t.Run("logs receipt before body EOF and waits for full POST body before responding 200", func(t *testing.T) {
		logs := newLogWatcher("testserver http: received POST /fetch")
		prevOut := log.Writer()
		log.SetOutput(logs)
		t.Cleanup(func() { log.SetOutput(prevOut) })

		pr, pw := io.Pipe()
		defer pw.Close()
		req, err := http.NewRequest(http.MethodPost, server.httpURL+"/fetch", pr)
		if err != nil {
			t.Fatal(err)
		}

		type result struct {
			resp *http.Response
			err  error
		}
		done := make(chan result, 1)
		go func() {
			resp, err := client.Do(req)
			done <- result{resp: resp, err: err}
		}()

		if _, err := pw.Write([]byte("part1")); err != nil {
			t.Fatal(err)
		}

		select {
		case <-logs.seen:
		case <-time.After(time.Second):
			t.Fatalf("POST /fetch did not log receipt before body EOF; logs: %q", logs.String())
		}

		select {
		case res := <-done:
			t.Fatalf("POST /fetch responded before body EOF: resp=%v, err=%v", res.resp, res.err)
		case <-time.After(50 * time.Millisecond):
		}

		if _, err := pw.Write([]byte("part2")); err != nil {
			t.Fatal(err)
		}
		if err := pw.Close(); err != nil {
			t.Fatal(err)
		}

		res := <-done
		if res.err != nil {
			t.Fatalf("POST /fetch: %v", res.err)
		}
		defer res.resp.Body.Close()
		if res.resp.StatusCode != http.StatusOK {
			t.Errorf("POST /fetch status = %d, want %d", res.resp.StatusCode, http.StatusOK)
		}
	})

	t.Run("rejects GET with 405", func(t *testing.T) {
		resp, err := client.Get(server.httpURL + "/fetch")
		if err != nil {
			t.Fatalf("GET /fetch: %v", err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusMethodNotAllowed {
			t.Errorf("GET /fetch status = %d, want %d", resp.StatusCode, http.StatusMethodNotAllowed)
		}
	})
}

func TestHTTPHandlerExchangesTokens(t *testing.T) {
	client := &http.Client{Timeout: 2 * time.Second}
	now := time.Now().Unix()
	jwtWith := func(claims map[string]any) string {
		payload, err := json.Marshal(claims)
		if err != nil {
			t.Fatal(err)
		}
		return "e30." + base64.RawURLEncoding.EncodeToString(payload) + ".sig"
	}
	jwt := func(sub string, aud ...string) string {
		return jwtWith(map[string]any{
			"sub": sub,
			"aud": aud,
			"iat": now,
			"exp": now + 600,
			"actor.ate.dev": actoridjwt.WireSubstrateClaims{
				ActorUID: "uid-1",
			},
		})
	}
	for _, tt := range []struct {
		name       string
		path       string
		mutate     func(url.Values)
		wantStatus int
		wantBody   string
	}{
		{"issues a token naming JWT claims, exchange fields, and sequence", "/token", nil, http.StatusOK, `"access_token":"exchanged.sts.example.api.example.actor/ns/a.ttl=600.read.uid=uid-1.` + tokenTypeAccessToken + `.seq=1"`},
		{"echoes resource and tenant when present", "/token", func(v url.Values) { v.Set("resource", "https://api.example/v1"); v.Set("tenant", "t1") }, http.StatusOK, `"access_token":"exchanged.sts.example.api.example.actor/ns/a.ttl=600.read.uid=uid-1.https://api.example/v1.` + tokenTypeAccessToken + `.t1.seq=1"`},
		{"accepts omitted requested_token_type", "/token", func(v url.Values) { v.Del("requested_token_type") }, http.StatusOK, `"access_token":"exchanged.sts.example.api.example.actor/ns/a.ttl=600.read.uid=uid-1.seq=1"`},
		{"rejects a JWT with no aud", "/token", func(v url.Values) { v.Set("subject_token", jwt("actor/ns/a")) }, http.StatusBadRequest, `"error":"invalid_grant"`},
		{"rejects a JWT with no sub", "/token", func(v url.Values) { v.Set("subject_token", jwt("", "sts.example")) }, http.StatusBadRequest, `"error":"invalid_grant"`},
		{"rejects an expired JWT", "/token", func(v url.Values) {
			v.Set("subject_token", jwtWith(map[string]any{"sub": "actor/ns/a", "aud": []string{"sts.example"}, "iat": now - 600, "exp": now - 1}))
		}, http.StatusBadRequest, `"error":"invalid_grant"`},
		{"rejects a JWT with empty header or signature", "/token", func(v url.Values) { v.Set("subject_token", ".e30.") }, http.StatusBadRequest, `"error":"invalid_grant"`},
		{"rejects another subject token type", "/token", func(v url.Values) { v.Set("subject_token_type", "urn:ietf:params:oauth:token-type:id_token") }, http.StatusBadRequest, `"error":"invalid_request"`},
		{"rejects another requested token type", "/token", func(v url.Values) { v.Set("requested_token_type", tokenTypeJWT) }, http.StatusBadRequest, `"error":"invalid_request"`},
		{"rejects a subject_token that is not a JWT", "/token", func(v url.Values) { v.Set("subject_token", "opaque") }, http.StatusBadRequest, `"error":"invalid_grant"`},
		{"rejects another grant type", "/token", func(v url.Values) { v.Set("grant_type", "client_credentials") }, http.StatusBadRequest, `"error":"invalid_request"`},
		{"invalid-grant error route", "/token/invalid-grant", nil, http.StatusBadRequest, `"error":"invalid_grant"`},
		{"invalid-request error route", "/token/invalid-request", nil, http.StatusBadRequest, `"error":"invalid_request"`},
		{"unavailable error route", "/token/unavailable", nil, http.StatusServiceUnavailable, `"error":"temporarily_unavailable"`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			server := startOriginServer(t, newHTTPHandler(""), "", "")
			form := url.Values{
				"grant_type":           {grantTypeTokenExchange},
				"subject_token":        {jwt("actor/ns/a", "sts.example")},
				"subject_token_type":   {tokenTypeJWT},
				"requested_token_type": {tokenTypeAccessToken},
				"audience":             {"api.example"},
				"scope":                {"read"},
			}
			if tt.mutate != nil {
				tt.mutate(form)
			}
			resp, err := client.PostForm(server.httpURL+tt.path, form)
			if err != nil {
				t.Fatalf("POST %s: %v", tt.path, err)
			}
			defer resp.Body.Close()
			body, err := io.ReadAll(resp.Body)
			if err != nil {
				t.Fatal(err)
			}
			if resp.StatusCode != tt.wantStatus || !strings.Contains(string(body), tt.wantBody) {
				t.Errorf("POST %s = %d %s, want %d with %s", tt.path, resp.StatusCode, body, tt.wantStatus, tt.wantBody)
			}
		})
	}
}

func TestHTTPServesCleartextBesideTLS(t *testing.T) {
	cert := writeOriginCertificate(t)
	server := startOriginServer(t, newHTTPHandler("both schemes"), cert.certFile, cert.keyFile)

	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(cert.caPEM) {
		t.Fatal("adding fixture CA to trust pool")
	}
	client := &http.Client{
		Timeout:   2 * time.Second,
		Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, ServerName: "127.0.0.1"}},
	}
	for _, url := range []string{server.httpURL + "/healthz", server.httpsURL + "/healthz"} {
		response, err := client.Get(url)
		if err != nil {
			t.Fatalf("GET %s: %v", url, err)
		}
		body, err := io.ReadAll(response.Body)
		response.Body.Close()
		if err != nil {
			t.Fatalf("reading %s: %v", url, err)
		}
		if response.StatusCode != http.StatusOK || string(body) != "both schemes" {
			t.Errorf("GET %s = %d %q, want 200 %q", url, response.StatusCode, body, "both schemes")
		}
	}
}

func TestHTTPWithoutCertificateServesOnlyCleartext(t *testing.T) {
	server := startOriginServer(t, newHTTPHandler(""), "", "")
	if server.httpsURL != "" {
		t.Errorf("origin without a certificate serves HTTPS at %s, want cleartext only", server.httpsURL)
	}
}

// getDial calls the origin's /dial with query and returns the status and, for a
// 200, the decoded result.
func getDial(t *testing.T, originURL, query string) (int, dialResult) {
	t.Helper()
	// Its own transport with keep-alives off, so each call opens one connection
	// and closes it after the response.
	client := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{DisableKeepAlives: true}}
	response, err := client.Get(originURL + "/dial?" + query)
	if err != nil {
		t.Fatalf("GET /dial?%s: %v", query, err)
	}
	defer response.Body.Close()
	var result dialResult
	if response.StatusCode == http.StatusOK {
		if err := json.NewDecoder(response.Body).Decode(&result); err != nil {
			t.Fatalf("decoding /dial?%s: %v", query, err)
		}
	}
	return response.StatusCode, result
}

func TestHTTPDialReachesListener(t *testing.T) {
	server := startOriginServer(t, newHTTPHandler(""), "", "")
	target := listenLoopback(t)
	t.Cleanup(func() { target.Close() })

	address := target.Addr().String()
	status, result := getDial(t, server.httpURL, "address="+url.QueryEscape(address))
	if status != http.StatusOK {
		t.Fatalf("GET /dial status = %d, want %d", status, http.StatusOK)
	}
	if !result.OK || result.Error != "" {
		t.Errorf("dial %s = ok %t, error %q; want ok with no error", address, result.OK, result.Error)
	}
	if result.Address != address {
		t.Errorf("dial result address = %q, want %q", result.Address, address)
	}
}

func TestHTTPDialReportsUnreachableAddress(t *testing.T) {
	server := startOriginServer(t, newHTTPHandler(""), "", "")
	// A port that was just listening and is now closed refuses the connection.
	closed := listenLoopback(t)
	address := closed.Addr().String()
	closed.Close()

	status, result := getDial(t, server.httpURL, "address="+url.QueryEscape(address)+"&timeout=1s")
	if status != http.StatusOK {
		t.Fatalf("GET /dial status = %d, want %d: an unreachable address is a result, not a request error", status, http.StatusOK)
	}
	if result.OK || result.Error == "" {
		t.Errorf("dial %s = ok %t, error %q; want not ok with the reason", address, result.OK, result.Error)
	}
}

func TestHTTPDialRejectsMalformedRequest(t *testing.T) {
	server := startOriginServer(t, newHTTPHandler(""), "", "")
	for name, query := range map[string]string{
		"missing address":  "",
		"address w/o port": "address=127.0.0.1",
		"empty port":       "address=127.0.0.1:",
		"bad timeout":      "address=127.0.0.1:80&timeout=soon",
		"zero timeout":     "address=127.0.0.1:80&timeout=0s",
	} {
		t.Run(name, func(t *testing.T) {
			if status, _ := getDial(t, server.httpURL, query); status != http.StatusBadRequest {
				t.Errorf("GET /dial?%s status = %d, want %d", query, status, http.StatusBadRequest)
			}
		})
	}
}

// sendConnect opens a connection to originURL's host, sends it a CONNECT for
// target, and returns the status it answered with.
func sendConnect(t *testing.T, originURL, target string) int {
	t.Helper()
	parsed, err := url.Parse(originURL)
	if err != nil {
		t.Fatalf("parsing %s: %v", originURL, err)
	}
	conn, err := net.DialTimeout("tcp", parsed.Host, 2*time.Second)
	if err != nil {
		t.Fatalf("dialing %s: %v", parsed.Host, err)
	}
	defer conn.Close()
	if err := conn.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatalf("setting deadline: %v", err)
	}
	if _, err := fmt.Fprintf(conn, "CONNECT %s HTTP/1.1\r\nHost: %s\r\n\r\n", target, target); err != nil {
		t.Fatalf("sending CONNECT %s: %v", target, err)
	}
	response, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: http.MethodConnect})
	if err != nil {
		t.Fatalf("reading the answer to CONNECT %s: %v", target, err)
	}
	defer response.Body.Close()
	return response.StatusCode
}

func TestHTTPAcceptConnectAnswersCONNECT(t *testing.T) {
	server := startOriginServer(t, acceptingConnect(newHTTPHandler("")), "", "")
	if status := sendConnect(t, server.httpURL, "example.com:443"); status != http.StatusOK {
		t.Errorf("CONNECT status = %d, want %d", status, http.StatusOK)
	}
	// Anything else is still the origin.
	client := &http.Client{Timeout: 2 * time.Second}
	response, err := client.Get(server.httpURL + "/healthz")
	if err != nil {
		t.Fatalf("GET /healthz: %v", err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Errorf("GET /healthz status = %d, want %d", response.StatusCode, http.StatusOK)
	}
}

func TestHTTPRefusesCONNECTByDefault(t *testing.T) {
	server := startOriginServer(t, newHTTPHandler(""), "", "")
	if status := sendConnect(t, server.httpURL, "example.com:443"); status/100 == 2 {
		t.Errorf("CONNECT status = %d, want the origin not to open a tunnel", status)
	}
}

func TestHTTPHandlerReportsClientCertificate(t *testing.T) {
	spiffe, _ := url.Parse("spiffe://substrate-actor.local/actor/default/a")
	leaf := &x509.Certificate{Raw: []byte("leaf-der"), URIs: []*url.URL{spiffe}}
	sum := sha256.Sum256(leaf.Raw)
	tests := []struct {
		name string
		tls  *tls.ConnectionState
		want clientCertificate
	}{
		{name: "cleartext", want: clientCertificate{URIs: []string{}, Authorization: "Bearer x"}},
		{name: "no certificate", tls: &tls.ConnectionState{}, want: clientCertificate{URIs: []string{}, Authorization: "Bearer x"}},
		{
			name: "certificate",
			tls:  &tls.ConnectionState{PeerCertificates: []*x509.Certificate{leaf}},
			want: clientCertificate{URIs: []string{spiffe.String()}, SHA256: base64.RawURLEncoding.EncodeToString(sum[:]), Authorization: "Bearer x"},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/clientcert", nil)
			req.Header.Set("Authorization", "Bearer x")
			req.TLS = tc.tls
			rec := httptest.NewRecorder()
			newHTTPHandler("").ServeHTTP(rec, req)
			var got clientCertificate
			if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
				t.Fatalf("decoding /clientcert: %v (body %q)", err, rec.Body)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("/clientcert = %+v, want %+v", got, tc.want)
			}
		})
	}
}
