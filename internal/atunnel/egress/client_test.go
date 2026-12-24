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

package egress

import (
	"bufio"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

func TestClientDialContext(t *testing.T) {
	for _, destination := range []string{"192.0.2.10:443", "db.example.com:5432"} {
		t.Run(destination, func(t *testing.T) {
			testClientDialContext(t, destination)
		})
	}
}

func testClientDialContext(t *testing.T, destination string) {
	ca := newTestCA(t)
	request := make(chan *http.Request, 1)
	gatewayAddress := serveTestConnectGateway(t, ca, func(conn net.Conn, req *http.Request) {
		request <- req
		if _, err := io.WriteString(conn, "HTTP/1.1 200 Connection Established\r\n\r\nhello"); err != nil {
			t.Errorf("writing CONNECT response: %v", err)
			return
		}
		payload := make([]byte, len("ping"))
		if _, err := io.ReadFull(conn, payload); err != nil {
			t.Errorf("reading tunneled payload: %v", err)
			return
		}
		if string(payload) != "ping" {
			t.Errorf("tunneled payload = %q, want ping", payload)
		}
	})
	client := newTestClient(t, ca, withDialer(dialFixedAddress(gatewayAddress)))

	conn, err := client.DialContext(context.Background(), destination)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	gotRequest := receiveWithin(t, request, "CONNECT request")
	if gotRequest.Method != http.MethodConnect {
		t.Errorf("method = %q, want CONNECT", gotRequest.Method)
	}
	if gotRequest.Host != destination {
		t.Errorf("authority = %q, want %s", gotRequest.Host, destination)
	}
	if gotRequest.RequestURI != destination {
		t.Errorf("request target = %q, want %s", gotRequest.RequestURI, destination)
	}
	for name := range gotRequest.Header {
		if strings.HasPrefix(strings.ToLower(name), "x-ate-") {
			t.Errorf("legacy actor-reference header %q was sent", name)
		}
	}
	if got := gotRequest.Header.Get("Authorization"); got != "" {
		t.Errorf("Authorization = %q, want empty", got)
	}

	buffered := make([]byte, len("hello"))
	if _, err := io.ReadFull(conn, buffered); err != nil {
		t.Fatal(err)
	}
	if string(buffered) != "hello" {
		t.Errorf("buffered payload = %q, want hello", buffered)
	}
	if _, err := io.WriteString(conn, "ping"); err != nil {
		t.Fatal(err)
	}
}

func TestClientDialContextHTTP2(t *testing.T) {
	ca := newTestCA(t)
	request := make(chan *http.Request, 1)
	gatewayAddress, _ := serveTestH2ConnectGateway(t, ca, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		request <- r
		flusher, ok := w.(http.Flusher)
		if !ok {
			t.Error("ResponseWriter does not implement http.Flusher")
			return
		}
		w.WriteHeader(http.StatusOK)
		if _, err := io.WriteString(w, "hello"); err != nil {
			t.Errorf("writing initial stream payload: %v", err)
			return
		}
		flusher.Flush()

		got, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("reading client stream: %v", err)
			return
		}
		if string(got) != "ping" {
			t.Errorf("client stream payload = %q, want ping", got)
			return
		}
		if _, err := io.WriteString(w, "pong"); err != nil {
			t.Errorf("writing reply stream payload: %v", err)
			return
		}
		flusher.Flush()
	}))
	client := newTestClient(t, ca, withDialer(dialFixedAddress(gatewayAddress)))

	dialCtx, cancelDial := context.WithCancel(context.Background())
	conn, err := client.DialContext(dialCtx, "192.0.2.10:443")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	// Canceling the dial context after DialContext returns must not tear down
	// the established tunnel stream.
	cancelDial()

	gotRequest := receiveWithin(t, request, "HTTP/2 CONNECT request")
	if gotRequest.ProtoMajor != 2 {
		t.Errorf("proto = %s, want HTTP/2", gotRequest.Proto)
	}
	if gotRequest.Method != http.MethodConnect {
		t.Errorf("method = %q, want CONNECT", gotRequest.Method)
	}
	if gotRequest.Host != "192.0.2.10:443" {
		t.Errorf("authority = %q, want 192.0.2.10:443", gotRequest.Host)
	}
	for name := range gotRequest.Header {
		if strings.HasPrefix(strings.ToLower(name), "x-ate-") {
			t.Errorf("legacy actor-reference header %q was sent", name)
		}
	}
	if got := gotRequest.Header.Get("Authorization"); got != "" {
		t.Errorf("Authorization = %q, want empty", got)
	}

	hello := make([]byte, len("hello"))
	if _, err := io.ReadFull(conn, hello); err != nil {
		t.Fatal(err)
	}
	if string(hello) != "hello" {
		t.Errorf("initial payload = %q, want hello", hello)
	}

	if _, err := io.WriteString(conn, "ping"); err != nil {
		t.Fatal(err)
	}
	cw, ok := conn.(interface{ CloseWrite() error })
	if !ok {
		t.Fatal("conn does not implement CloseWrite")
	}
	if err := cw.CloseWrite(); err != nil {
		t.Fatalf("CloseWrite: %v", err)
	}

	reply, err := io.ReadAll(conn)
	if err != nil {
		t.Fatal(err)
	}
	if string(reply) != "pong" {
		t.Errorf("reply payload = %q, want pong", reply)
	}
}

func TestClientDialContextHTTP2MultiplexesStreams(t *testing.T) {
	ca := newTestCA(t)
	destinations := []string{"192.0.2.10:443", "192.0.2.11:443", "api.example.com:443", "db.example.com:5432"}
	streamCount := int32(len(destinations))
	allOpen := make(chan struct{})
	var opened atomic.Int32

	gatewayAddress, _ := serveTestH2ConnectGateway(t, ca, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		flusher, ok := w.(http.Flusher)
		if !ok {
			t.Error("ResponseWriter does not implement http.Flusher")
			return
		}
		w.WriteHeader(http.StatusOK)
		flusher.Flush()

		if opened.Add(1) == streamCount {
			close(allOpen)
		}
		<-allOpen

		data, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("reading stream for %s: %v", r.Host, err)
			return
		}
		_, _ = fmt.Fprintf(w, "%s:%s", r.Host, data)
		flusher.Flush()
	}))

	var tcpDials atomic.Int32
	client := newTestClient(t, ca, withDialer(func(ctx context.Context, network, _ string) (net.Conn, error) {
		tcpDials.Add(1)
		return (&net.Dialer{}).DialContext(ctx, network, gatewayAddress)
	}))

	var wg sync.WaitGroup
	for i, dest := range destinations {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			conn, err := client.DialContext(context.Background(), dest)
			if err != nil {
				t.Errorf("DialContext(%s): %v", dest, err)
				return
			}
			defer conn.Close()

			msg := fmt.Sprintf("msg-%d", idx)
			if _, err := io.WriteString(conn, msg); err != nil {
				t.Errorf("Write(%s): %v", dest, err)
				return
			}
			if cw, ok := conn.(interface{ CloseWrite() error }); ok {
				if err := cw.CloseWrite(); err != nil {
					t.Errorf("CloseWrite(%s): %v", dest, err)
					return
				}
			}
			got, err := io.ReadAll(conn)
			if err != nil {
				t.Errorf("ReadAll(%s): %v", dest, err)
				return
			}
			want := fmt.Sprintf("%s:%s", dest, msg)
			if string(got) != want {
				t.Errorf("stream %d got %q, want %q", idx, got, want)
			}
		}(i)
	}
	wg.Wait()

	if got := tcpDials.Load(); got != 1 {
		t.Errorf("tcpDials = %d, want 1 shared HTTP/2 connection", got)
	}
}

func TestClientDialContextHTTP2ReconnectsAfterConnectionClose(t *testing.T) {
	ca := newTestCA(t)
	gatewayAddress, closeActiveConns := serveTestH2ConnectGateway(t, ca, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		_, _ = io.Copy(w, r.Body)
	}))

	var tcpDials atomic.Int32
	client := newTestClient(t, ca, withDialer(func(ctx context.Context, network, _ string) (net.Conn, error) {
		tcpDials.Add(1)
		return (&net.Dialer{}).DialContext(ctx, network, gatewayAddress)
	}))

	conn1, err := client.DialContext(context.Background(), "192.0.2.10:443")
	if err != nil {
		t.Fatal(err)
	}
	_ = conn1.Close()

	closeActiveConns()

	conn2, err := client.DialContext(context.Background(), "192.0.2.10:443")
	if err != nil {
		t.Fatalf("second DialContext after gateway connection closed: %v", err)
	}
	defer conn2.Close()

	if _, err := io.WriteString(conn2, "after-reconnect"); err != nil {
		t.Fatal(err)
	}
	if cw, ok := conn2.(interface{ CloseWrite() error }); ok {
		_ = cw.CloseWrite()
	}
	got, err := io.ReadAll(conn2)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "after-reconnect" {
		t.Errorf("got %q, want after-reconnect", got)
	}
	if dials := tcpDials.Load(); dials != 2 {
		t.Errorf("tcpDials = %d, want 2", dials)
	}
}

func TestClientDialContextHTTP2RetiresConnectionAfterRenewal(t *testing.T) {
	ca := newTestCA(t)
	serials := make(chan string, 4)
	gatewayAddress, _ := serveTestH2ConnectGateway(t, ca, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		serials <- r.TLS.PeerCertificates[0].SerialNumber.String()
		w.WriteHeader(http.StatusOK)
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		_, _ = io.Copy(w, r.Body)
	}))

	issue := func() *tls.Certificate {
		cert := ca.issue(t,
			"spiffe://substrate-actor.local/worker-for-actor/team/actor",
			[]x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		)
		return &cert
	}
	var current atomic.Pointer[tls.Certificate]
	current.Store(issue())
	trustPath := filepath.Join(t.TempDir(), "trust.pem")
	if err := os.WriteFile(trustPath, ca.certPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	firstConnClosed := make(chan struct{})
	var tcpDials atomic.Int32
	client, err := NewClient(ClientConfig{
		GatewayAddress:       "127.0.0.1:1",
		ServerName:           "egress.test",
		GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return current.Load(), nil },
		TrustBundlePath:      trustPath,
	}, withDialer(func(ctx context.Context, network, _ string) (net.Conn, error) {
		c, err := (&net.Dialer{}).DialContext(ctx, network, gatewayAddress)
		if err != nil {
			return nil, err
		}
		if tcpDials.Add(1) == 1 {
			return &closeNotifyingConn{Conn: c, closed: firstConnClosed}, nil
		}
		return c, nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })

	before, err := client.DialContext(context.Background(), "192.0.2.10:443")
	if err != nil {
		t.Fatal(err)
	}
	defer before.Close()
	first := receiveWithin(t, serials, "CONNECT before the renewal")

	current.Store(issue())

	after, err := client.DialContext(context.Background(), "192.0.2.11:443")
	if err != nil {
		t.Fatal(err)
	}
	defer after.Close()
	if second := receiveWithin(t, serials, "CONNECT after the renewal"); second == first {
		t.Errorf("CONNECT after the renewal presented certificate %s, want the renewed one", second)
	}
	if dials := tcpDials.Load(); dials != 2 {
		t.Errorf("tcpDials = %d, want 2", dials)
	}
	select {
	case <-firstConnClosed:
		t.Fatal("first connection closed while its stream was still open")
	default:
	}

	if _, err := io.WriteString(before, "still-open"); err != nil {
		t.Fatal(err)
	}
	if cw, ok := before.(interface{ CloseWrite() error }); ok {
		_ = cw.CloseWrite()
	}
	got, err := io.ReadAll(before)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "still-open" {
		t.Errorf("stream opened before the renewal got %q, want still-open", got)
	}
	_ = before.Close()

	receiveWithin(t, firstConnClosed, "retired connection to close after its last stream finished")
}

func TestClientDialContextHTTP2Deadlines(t *testing.T) {
	ca := newTestCA(t)
	releaseServerSend := make(chan struct{})
	gatewayAddress, _ := serveTestH2ConnectGateway(t, ca, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		<-releaseServerSend
		_, _ = io.WriteString(w, "delayed")
	}))
	client := newTestClient(t, ca, withDialer(dialFixedAddress(gatewayAddress)))

	conn, err := client.DialContext(context.Background(), "192.0.2.10:443")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	if err := conn.SetReadDeadline(time.Now().Add(20 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, len("delayed"))
	if _, err := conn.Read(buf); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("Read error = %v, want os.ErrDeadlineExceeded", err)
	}

	if err := conn.SetReadDeadline(time.Time{}); err != nil {
		t.Fatal(err)
	}
	close(releaseServerSend)

	if _, err := io.ReadFull(conn, buf); err != nil {
		t.Fatalf("ReadFull after clearing deadline: %v", err)
	}
	if string(buf) != "delayed" {
		t.Errorf("got %q, want delayed", buf)
	}
}

func TestClientDialContextRejected(t *testing.T) {
	t.Run("HTTP/1.1", func(t *testing.T) {
		ca := newTestCA(t)
		gatewayAddress := serveTestConnectGateway(t, ca, func(conn net.Conn, _ *http.Request) {
			body := "denied by policy"
			_, _ = fmt.Fprintf(conn, "HTTP/1.1 403 Forbidden\r\nContent-Length: %d\r\n\r\n%s", len(body), body)
		})
		client := newTestClient(t, ca, withDialer(dialFixedAddress(gatewayAddress)))

		_, err := client.DialContext(context.Background(), "192.0.2.10:443")
		if err == nil || !strings.Contains(err.Error(), "denied by policy") {
			t.Fatalf("DialContext error = %v, want policy rejection", err)
		}
	})

	t.Run("HTTP/2", func(t *testing.T) {
		ca := newTestCA(t)
		gatewayAddress, _ := serveTestH2ConnectGateway(t, ca, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Host == "192.0.2.10:443" {
				http.Error(w, "denied by policy", http.StatusForbidden)
				return
			}
			w.WriteHeader(http.StatusOK)
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
		}))
		var tcpDials atomic.Int32
		client := newTestClient(t, ca, withDialer(func(ctx context.Context, network, _ string) (net.Conn, error) {
			tcpDials.Add(1)
			return (&net.Dialer{}).DialContext(ctx, network, gatewayAddress)
		}))

		_, err := client.DialContext(context.Background(), "192.0.2.10:443")
		var rejected *ConnectRejectedError
		if !errors.As(err, &rejected) {
			t.Fatalf("DialContext error = %v, want *ConnectRejectedError", err)
		}
		if rejected.StatusCode != http.StatusForbidden || rejected.message != "denied by policy" {
			t.Errorf("ConnectRejectedError = %+v, want 403 denied by policy", rejected)
		}

		// A rejected stream must not poison the shared HTTP/2 connection.
		conn, err := client.DialContext(context.Background(), "192.0.2.11:443")
		if err != nil {
			t.Fatalf("subsequent DialContext: %v", err)
		}
		_ = conn.Close()
		if got := tcpDials.Load(); got != 1 {
			t.Errorf("tcpDials = %d, want 1", got)
		}
	})
}

// TestClientDialContextGatewayRefusesClientCertificate pins the classification
// of a front-door refusal to ErrGatewayHandshake under both TLS versions and
// ALPN negotiations.
//
// Under 1.2 the server rejects the certificate mid-handshake and
// HandshakeContext returns the error. Under 1.3 the client's handshake has
// already returned nil by the time the server looks at the certificate, so the
// refusal lands on the CONNECT exchange instead -- and 1.3 is what a real
// gateway negotiates. A caller asking "did the door turn me away?" has to get
// the same answer either way, or it is really asking which version was
// negotiated.
func TestClientDialContextGatewayRefusesClientCertificate(t *testing.T) {
	for _, tt := range []struct {
		name          string
		maxTLSVersion uint16
		nextProtos    []string
	}{
		{name: "TLS 1.3 HTTP/1.1 refuses after the client handshake completes", maxTLSVersion: tls.VersionTLS13},
		{name: "TLS 1.2 HTTP/1.1 refuses during the handshake", maxTLSVersion: tls.VersionTLS12},
		{name: "TLS 1.3 HTTP/2 refuses after the client handshake completes", maxTLSVersion: tls.VersionTLS13, nextProtos: []string{"h2"}},
		{name: "TLS 1.2 HTTP/2 refuses during the handshake", maxTLSVersion: tls.VersionTLS12, nextProtos: []string{"h2"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ca := newTestCA(t)
			// The gateway trusts a different CA than the one that issued the
			// client's certificate, which is the shape of an actor presenting a
			// podidentity credential to a door that only accepts actor identity.
			gatewayAddress := serveTestRefusingGateway(t, ca, newTestCA(t), tt.maxTLSVersion, tt.nextProtos)
			client := newTestClient(t, ca, withDialer(dialFixedAddress(gatewayAddress)))

			_, err := client.DialContext(context.Background(), "192.0.2.10:443")
			if err == nil {
				t.Fatal("DialContext succeeded against a gateway that refuses the client certificate")
			}
			if !errors.Is(err, ErrGatewayHandshake) {
				t.Errorf("DialContext error = %v, want it to wrap ErrGatewayHandshake", err)
			}
			var rejected *ConnectRejectedError
			if errors.As(err, &rejected) {
				// A refusal at the door is not a CONNECT the gateway answered:
				// conflating them would let an authorization denial read as an
				// authentication failure.
				t.Errorf("DialContext error = %v, want no ConnectRejectedError", err)
			}
		})
	}
}

// TestClientDialContextGatewayHangsUpBeforeResponding covers the same window
// without an alert in it: the gateway closes the connection after the handshake
// and says nothing. There is still nobody but the front door on the other end,
// since no CONNECT response means no upstream was ever dialed.
func TestClientDialContextGatewayHangsUpBeforeResponding(t *testing.T) {
	t.Run("HTTP/1.1", func(t *testing.T) {
		ca := newTestCA(t)
		gatewayAddress := serveTestConnectGateway(t, ca, func(conn net.Conn, _ *http.Request) {
			_ = conn.Close()
		})
		client := newTestClient(t, ca, withDialer(dialFixedAddress(gatewayAddress)))

		_, err := client.DialContext(context.Background(), "192.0.2.10:443")
		if err == nil {
			t.Fatal("DialContext succeeded against a gateway that hung up")
		}
		if !errors.Is(err, ErrGatewayHandshake) {
			t.Errorf("DialContext error = %v, want it to wrap ErrGatewayHandshake", err)
		}
	})

	t.Run("HTTP/2", func(t *testing.T) {
		ca := newTestCA(t)
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = listener.Close() })

		clientCAs := x509.NewCertPool()
		clientCAs.AppendCertsFromPEM(ca.certPEM)
		tlsConfig := &tls.Config{
			MinVersion:   tls.VersionTLS12,
			Certificates: []tls.Certificate{issueDNSCertificate(t, ca, "egress.test")},
			ClientAuth:   tls.RequireAndVerifyClientCert,
			ClientCAs:    clientCAs,
			NextProtos:   []string{"h2"},
		}
		go func() {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			defer conn.Close()
			tlsConn := tls.Server(conn, tlsConfig)
			_ = tlsConn.Handshake()
			_ = tlsConn.Close()
		}()

		client := newTestClient(t, ca, withDialer(dialFixedAddress(listener.Addr().String())))
		_, err = client.DialContext(context.Background(), "192.0.2.10:443")
		if err == nil {
			t.Fatal("DialContext succeeded against an HTTP/2 gateway that hung up")
		}
		if !errors.Is(err, ErrGatewayHandshake) {
			t.Errorf("DialContext error = %v, want it to wrap ErrGatewayHandshake", err)
		}
	})
}

// TestConnectExchangeError is the other half of gatewayHungUp: a failure on
// this side of the connection must not be reported as the door refusing, or
// "the gateway rejected my certificate" stops meaning anything. The cases are
// exercised directly because the ones worth pinning -- a deadline, a response
// the gateway did send but malformed -- are awkward to provoke through a real
// listener and trivial to state as errors.
func TestConnectExchangeError(t *testing.T) {
	for _, tt := range []struct {
		name          string
		err           error
		wantFrontDoor bool
	}{
		{
			name:          "peer TLS alert",
			err:           &net.OpError{Op: "remote error", Err: errors.New("tls: unknown certificate authority")},
			wantFrontDoor: true,
		},
		{
			name:          "peer closed without alerting",
			err:           io.EOF,
			wantFrontDoor: true,
		},
		{
			name:          "peer reset mid-response",
			err:           io.ErrUnexpectedEOF,
			wantFrontDoor: true,
		},
		{
			name:          "peer reset while the CONNECT was going out",
			err:           &net.OpError{Op: "write", Err: syscall.EPIPE},
			wantFrontDoor: true,
		},
		{
			name: "our own deadline expired",
			err:  os.ErrDeadlineExceeded,
		},
		{
			name: "the gateway answered, but not with HTTP",
			err:  errors.New("malformed HTTP response \"garbage\""),
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			err := connectExchangeError("reading CONNECT response", tt.err)
			if got := errors.Is(err, ErrGatewayHandshake); got != tt.wantFrontDoor {
				t.Errorf("errors.Is(%v, ErrGatewayHandshake) = %t, want %t", err, got, tt.wantFrontDoor)
			}
			if !errors.Is(err, tt.err) {
				t.Errorf("%v no longer unwraps to the underlying %v", err, tt.err)
			}
		})
	}
}

func TestClientDialContextValidatesInput(t *testing.T) {
	ca := newTestCA(t)
	client := newTestClient(t, ca)
	tests := []struct {
		name        string
		destination string
	}{
		{
			name:        "destination has no port",
			destination: "192.0.2.10",
		},
		{
			name:        "destination has no host",
			destination: ":443",
		},
		{
			name:        "port is out of range",
			destination: "example.com:70000",
		},
		{
			name:        "hostname with a space",
			destination: "exa mple.com:443",
		},
		{
			name:        "hostname with a line break",
			destination: "example.com\r\nHost: other.example:443",
		},
		{
			name:        "hostname in upper case",
			destination: "Example.com:443",
		},
		{
			name:        "hostname with a trailing dot",
			destination: "example.com.:443",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := client.DialContext(context.Background(), tt.destination); err == nil {
				t.Fatal("DialContext unexpectedly succeeded")
			}
		})
	}
}

func TestClientClose(t *testing.T) {
	ca := newTestCA(t)
	gatewayAddr, _ := serveTestH2ConnectGateway(t, ca, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		_, _ = io.Copy(io.Discard, r.Body)
	}))

	connClosed := make(chan struct{})
	client := newTestClient(t, ca, withDialer(func(ctx context.Context, network, _ string) (net.Conn, error) {
		c, err := (&net.Dialer{}).DialContext(ctx, network, gatewayAddr)
		if err != nil {
			return nil, err
		}
		return &closeNotifyingConn{Conn: c, closed: connClosed}, nil
	}))

	stream, err := client.DialContext(context.Background(), "192.0.2.10:443")
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.Close(); err != nil {
		t.Fatal(err)
	}

	if err := client.Close(); err != nil {
		t.Fatalf("Close() = %v", err)
	}
	receiveWithin(t, connClosed, "idle HTTP/2 connection closed on Client.Close")

	if _, err := client.DialContext(context.Background(), "192.0.2.10:443"); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("DialContext after Close = %v, want net.ErrClosed", err)
	}
}

// dialFixedAddress ignores the requested address and connects to address, so
// tests can point a client at a listener on an ephemeral port.
func dialFixedAddress(address string) dialFunc {
	return func(ctx context.Context, network, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, network, address)
	}
}

func newTestClient(t *testing.T, ca *testCA, opts ...clientOption) *Client {
	t.Helper()
	dir := t.TempDir()
	trustPath := filepath.Join(dir, "trust.pem")
	certificate := ca.issue(t,
		"spiffe://substrate-actor.local/worker-for-actor/team/actor",
		[]x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	)
	if err := os.WriteFile(trustPath, ca.certPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	client, err := NewClient(ClientConfig{
		GatewayAddress:       "127.0.0.1:1",
		ServerName:           "egress.test",
		GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return &certificate, nil },
		TrustBundlePath:      trustPath,
	}, opts...)
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func serveTestConnectGateway(t *testing.T, ca *testCA, handle func(net.Conn, *http.Request)) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	serverCert := issueDNSCertificate(t, ca, "egress.test")
	clientCAs := x509.NewCertPool()
	clientCAs.AppendCertsFromPEM(ca.certPEM)
	tlsListener := tls.NewListener(listener, &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{serverCert},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    clientCAs,
	})
	t.Cleanup(func() { _ = tlsListener.Close() })

	go func() {
		conn, err := tlsListener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
			t.Errorf("setting gateway connection deadline: %v", err)
			return
		}
		req, err := http.ReadRequest(bufio.NewReader(conn))
		if err != nil {
			t.Errorf("reading CONNECT request: %v", err)
			return
		}
		handle(conn, req)
	}()
	return listener.Addr().String()
}

func serveTestH2ConnectGateway(t *testing.T, ca *testCA, handler http.Handler) (string, func()) {
	t.Helper()
	rawListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	var connsMu sync.Mutex
	var activeConns []net.Conn
	trackingListener := &connTrackingListener{
		Listener: rawListener,
		onAccept: func(c net.Conn) {
			connsMu.Lock()
			activeConns = append(activeConns, c)
			connsMu.Unlock()
		},
	}

	serverCert := issueDNSCertificate(t, ca, "egress.test")
	clientCAs := x509.NewCertPool()
	clientCAs.AppendCertsFromPEM(ca.certPEM)

	var protocols http.Protocols
	protocols.SetHTTP2(true)
	server := &http.Server{
		Handler:   handler,
		Protocols: &protocols,
		TLSConfig: &tls.Config{
			MinVersion:   tls.VersionTLS12,
			Certificates: []tls.Certificate{serverCert},
			ClientAuth:   tls.RequireAndVerifyClientCert,
			ClientCAs:    clientCAs,
			NextProtos:   []string{"h2"},
		},
	}
	tlsListener := tls.NewListener(trackingListener, server.TLSConfig)
	t.Cleanup(func() { _ = server.Close() })

	go func() {
		_ = server.Serve(tlsListener)
	}()

	closeActive := func() {
		connsMu.Lock()
		conns := activeConns
		activeConns = nil
		connsMu.Unlock()
		for _, c := range conns {
			_ = c.Close()
		}
	}
	return rawListener.Addr().String(), closeActive
}

type connTrackingListener struct {
	net.Listener
	onAccept func(net.Conn)
}

func (l *connTrackingListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err == nil && l.onAccept != nil {
		l.onAccept(conn)
	}
	return conn, err
}

// serveTestRefusingGateway serves a front door that presents a certificate from
// serverCA and requires a client certificate from clientCA, so a client holding
// one from anywhere else is turned away. maxVersion caps the negotiated TLS
// version, which is what decides whether the refusal reaches the client during
// its handshake or after it.
//
// It handshakes and closes rather than reading a request: a refused client
// never gets to send one, and any error here is the refusal working.
func serveTestRefusingGateway(t *testing.T, serverCA, clientCA *testCA, maxVersion uint16, nextProtos []string) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })

	clientCAs := x509.NewCertPool()
	clientCAs.AppendCertsFromPEM(clientCA.certPEM)
	config := &tls.Config{
		MinVersion:   tls.VersionTLS12,
		MaxVersion:   maxVersion,
		Certificates: []tls.Certificate{issueDNSCertificate(t, serverCA, "egress.test")},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    clientCAs,
		NextProtos:   nextProtos,
	}

	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		tlsConn := tls.Server(conn, config)
		_ = tlsConn.Handshake()
		_ = tlsConn.Close()
	}()
	return listener.Addr().String()
}

func issueDNSCertificate(t *testing.T, ca *testCA, dnsName string) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	template := &x509.Certificate{
		SerialNumber: big.NewInt(now.UnixNano()),
		NotBefore:    now.Add(-time.Minute),
		NotAfter:     now.Add(time.Hour),
		DNSNames:     []string{dnsName},
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := tls.X509KeyPair(
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}),
	)
	if err != nil {
		t.Fatal(err)
	}
	return cert
}

// serveTestH2EchoGateway serves an HTTP/2 CONNECT gateway that echoes each
// stream back until the client ends it.
func serveTestH2EchoGateway(t *testing.T, ca *testCA) string {
	t.Helper()
	address, _ := serveTestH2ConnectGateway(t, ca, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		rc := http.NewResponseController(w)
		_ = rc.Flush()
		buf := make([]byte, 8<<10)
		for {
			n, err := r.Body.Read(buf)
			if n > 0 {
				if _, werr := w.Write(buf[:n]); werr != nil {
					return
				}
				_ = rc.Flush()
			}
			if err != nil {
				return
			}
		}
	}))
	return address
}

func TestCopyBothWaysHTTP2Stream(t *testing.T) {
	ca := newTestCA(t)
	client := newTestClient(t, ca, withDialer(dialFixedAddress(serveTestH2EchoGateway(t, ca))))
	upstream, err := client.DialContext(context.Background(), "192.0.2.10:443")
	if err != nil {
		t.Fatal(err)
	}
	defer upstream.Close()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	app, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer app.Close()
	downstream, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer downstream.Close()

	copied := make(chan struct{})
	go func() {
		copyBothWays(downstream, upstream)
		close(copied)
	}()

	// Mix write sizes around streamCopy's buffer sizes, then end the stream.
	var sent []byte
	for i, size := range []int{1, streamCopySmallBufSize, streamCopySmallBufSize + 1, streamCopyBufSize, 3 << 20} {
		chunk := make([]byte, size)
		for j := range chunk {
			chunk[j] = byte(i + j)
		}
		sent = append(sent, chunk...)
	}
	writeErr := make(chan error, 1)
	go func() {
		_, err := app.Write(sent)
		if err == nil {
			err = app.(*net.TCPConn).CloseWrite()
		}
		writeErr <- err
	}()

	got, err := io.ReadAll(app)
	if err != nil {
		t.Fatalf("reading echo: %v", err)
	}
	if err := receiveWithin(t, writeErr, "write to finish"); err != nil {
		t.Fatalf("writing: %v", err)
	}
	if len(got) != len(sent) || string(got) != string(sent) {
		t.Fatalf("echo returned %d bytes, want the %d sent", len(got), len(sent))
	}
	receiveWithin(t, copied, "copyBothWays to return")
}

func TestH2StreamConnWriteToStopsOnClose(t *testing.T) {
	ca := newTestCA(t)
	client := newTestClient(t, ca, withDialer(dialFixedAddress(serveTestH2EchoGateway(t, ca))))
	conn, err := client.DialContext(context.Background(), "192.0.2.10:443")
	if err != nil {
		t.Fatal(err)
	}
	stream := conn.(*h2StreamConn)

	done := make(chan error, 1)
	go func() {
		_, err := stream.writeTo(io.Discard)
		done <- err
	}()
	time.Sleep(20 * time.Millisecond)
	_ = conn.Close()
	if err := receiveWithin(t, done, "writeTo to return"); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("writeTo after Close = %v, want net.ErrClosed", err)
	}
}

func TestH2StreamConnWriteToHonorsReadDeadline(t *testing.T) {
	ca := newTestCA(t)
	releaseServerSend := make(chan struct{})
	gatewayAddress, _ := serveTestH2ConnectGateway(t, ca, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_ = http.NewResponseController(w).Flush()
		<-releaseServerSend
		_, _ = io.WriteString(w, "delayed")
	}))
	client := newTestClient(t, ca, withDialer(dialFixedAddress(gatewayAddress)))
	conn, err := client.DialContext(context.Background(), "192.0.2.10:443")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	stream := conn.(*h2StreamConn)

	if err := conn.SetReadDeadline(time.Now().Add(20 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	if _, err := stream.writeTo(io.Discard); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("writeTo error = %v, want os.ErrDeadlineExceeded", err)
	}

	// The timed-out read is still in flight, so writeTo must collect its
	// result instead of reading the body itself.
	if err := conn.SetReadDeadline(time.Time{}); err != nil {
		t.Fatal(err)
	}
	close(releaseServerSend)
	var got strings.Builder
	if _, err := stream.writeTo(&got); err != nil {
		t.Fatalf("writeTo after clearing deadline: %v", err)
	}
	if got.String() != "delayed" {
		t.Errorf("got %q, want delayed", got.String())
	}
}

// TestClientReloadsTrustBundleAfterRotation covers #4207: an activation that
// outlives a servicedns CA rotation must verify the gateway with the current
// bundle. The client starts pointed at the wrong CA, so the first handshake
// fails; rewriting the bundle and dialling again must succeed without
// re-creating the Client.
func TestClientReloadsTrustBundleAfterRotation(t *testing.T) {
	gatewayCA := newTestCA(t)
	staleCA := newTestCA(t)
	gatewayAddress, _ := serveTestH2ConnectGateway(t, gatewayCA, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		_, _ = io.Copy(w, r.Body)
	}))

	dir := t.TempDir()
	trustPath := filepath.Join(dir, "trust.pem")
	if err := os.WriteFile(trustPath, staleCA.certPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	certificate := gatewayCA.issue(t,
		"spiffe://substrate-actor.local/worker-for-actor/team/actor",
		[]x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	)
	client, err := NewClient(ClientConfig{
		GatewayAddress:       "127.0.0.1:1",
		ServerName:           "egress.test",
		GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return &certificate, nil },
		TrustBundlePath:      trustPath,
	}, withDialer(dialFixedAddress(gatewayAddress)))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()

	if _, err := client.DialContext(context.Background(), "192.0.2.10:443"); err == nil {
		t.Fatal("first DialContext succeeded with a bundle that does not contain the gateway CA")
	}

	if err := os.WriteFile(trustPath, gatewayCA.certPEM, 0o600); err != nil {
		t.Fatal(err)
	}

	conn, err := client.DialContext(context.Background(), "192.0.2.10:443")
	if err != nil {
		t.Fatalf("DialContext after rotating the trust bundle: %v", err)
	}
	defer func() { _ = conn.Close() }()
	if _, err := io.WriteString(conn, "after-rotation"); err != nil {
		t.Fatal(err)
	}
	if cw, ok := conn.(interface{ CloseWrite() error }); ok {
		_ = cw.CloseWrite()
	}
	got, err := io.ReadAll(conn)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "after-rotation" {
		t.Errorf("echoed %q, want after-rotation", got)
	}
}

// TestClientKeepsLastGoodTrustBundleOnPartialWrite pins the other half of
// #4207: a bundle caught mid-rotation (truncated, empty, or unreadable) must
// not take egress down. The last known-good pool keeps verifying.
func TestClientKeepsLastGoodTrustBundleOnPartialWrite(t *testing.T) {
	ca := newTestCA(t)
	gatewayAddress, closeActiveConns := serveTestH2ConnectGateway(t, ca, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		_, _ = io.Copy(w, r.Body)
	}))

	dir := t.TempDir()
	trustPath := filepath.Join(dir, "trust.pem")
	if err := os.WriteFile(trustPath, ca.certPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	certificate := ca.issue(t,
		"spiffe://substrate-actor.local/worker-for-actor/team/actor",
		[]x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	)
	client, err := NewClient(ClientConfig{
		GatewayAddress:       "127.0.0.1:1",
		ServerName:           "egress.test",
		GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return &certificate, nil },
		TrustBundlePath:      trustPath,
	}, withDialer(dialFixedAddress(gatewayAddress)))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()

	first, err := client.DialContext(context.Background(), "192.0.2.10:443")
	if err != nil {
		t.Fatalf("initial DialContext: %v", err)
	}
	_ = first.Close()

	// A rotation that leaves the file empty must not invalidate the pool.
	if err := os.WriteFile(trustPath, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	closeActiveConns()

	second, err := client.DialContext(context.Background(), "192.0.2.10:443")
	if err != nil {
		t.Fatalf("DialContext with an empty bundle after a good read: %v", err)
	}
	_ = second.Close()
}
