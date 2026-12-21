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
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.ate.dev/substrate/internal/atunnel/dns/protocol"
)

// testDNSQuery stands for a DNS message. The client carries it opaquely.
var testDNSQuery = []byte{0, 0, 1, 0, 0, 1, 0, 0, 0, 0, 0, 0, 3, 'w', 'w', 'w', 0xfb, 0xff, 0, 0, 1, 0, 1}

// dohGateway answers DoH requests with answer and records what it was sent.
type dohGateway struct {
	mu       sync.Mutex
	requests []*http.Request
	answer   func(w http.ResponseWriter, r *http.Request)
}

func (g *dohGateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	g.mu.Lock()
	g.requests = append(g.requests, r)
	g.mu.Unlock()
	g.answer(w, r)
}

func (g *dohGateway) seen() []*http.Request {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]*http.Request(nil), g.requests...)
}

func dnsMessage(body []byte) func(http.ResponseWriter, *http.Request) {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/dns-message")
		_, _ = w.Write(body)
	}
}

func TestClientExchangeDNS(t *testing.T) {
	ca := newTestCA(t)
	want := []byte("the gateway's DNS answer")
	gateway := &dohGateway{answer: dnsMessage(want)}
	address, _ := serveTestH2ConnectGateway(t, ca, gateway)
	client := newTestClient(t, ca, withDialer(dialFixedAddress(address)))
	defer client.Close()

	got, err := client.ExchangeDNS(context.Background(), testDNSQuery)
	if err != nil {
		t.Fatalf("ExchangeDNS() error = %v", err)
	}
	if !bytes.Equal(got.Message, want) {
		t.Errorf("ExchangeDNS() = %q, want %q", got.Message, want)
	}
	if got.Correlate {
		t.Error("ExchangeDNS() Correlate = true for an answer without the header")
	}

	requests := gateway.seen()
	if len(requests) != 1 {
		t.Fatalf("gateway saw %d requests, want 1", len(requests))
	}
	r := requests[0]
	if r.Method != http.MethodGet || r.URL.Path != "/dns-query" {
		t.Errorf("request = %s %s, want GET /dns-query", r.Method, r.URL.Path)
	}
	if r.ProtoMajor != 2 {
		t.Errorf("request protocol = %s, want HTTP/2", r.Proto)
	}
	if got := r.Header.Get("Accept"); got != "application/dns-message" {
		t.Errorf("Accept = %q, want application/dns-message", got)
	}
	if r.ContentLength != 0 {
		t.Errorf("request has a body of %d bytes, want none", r.ContentLength)
	}
	// RFC 8484 section 4.1: base64url without padding. The query has bytes
	// that the standard alphabet would encode as '+' and '/'.
	param := r.URL.Query().Get("dns")
	if strings.ContainsAny(param, "+/=") {
		t.Errorf("dns parameter %q is not unpadded base64url", param)
	}
	decoded, err := base64.RawURLEncoding.DecodeString(param)
	if err != nil || !bytes.Equal(decoded, testDNSQuery) {
		t.Errorf("dns parameter decodes to %x (err %v), want %x", decoded, err, testDNSQuery)
	}
	// The actor is identified by the certificate, and by nothing else.
	if len(r.TLS.PeerCertificates) == 0 || len(r.TLS.PeerCertificates[0].URIs) != 1 {
		t.Fatalf("request carries no actor certificate")
	}
	if got := r.TLS.PeerCertificates[0].URIs[0].String(); got != "spiffe://substrate-actor.local/worker-for-actor/team/actor" {
		t.Errorf("client certificate identity = %q", got)
	}
}

func TestClientExchangeDNSReportsTheCorrelateHeader(t *testing.T) {
	ca := newTestCA(t)
	gateway := &dohGateway{answer: func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(protocol.DoHCorrelateHeader, "true")
		dnsMessage([]byte("answer"))(w, r)
	}}
	address, _ := serveTestH2ConnectGateway(t, ca, gateway)
	client := newTestClient(t, ca, withDialer(dialFixedAddress(address)))
	defer client.Close()

	got, err := client.ExchangeDNS(context.Background(), testDNSQuery)
	if err != nil || !got.Correlate {
		t.Fatalf("ExchangeDNS() Correlate = %v, %v; want true", got.Correlate, err)
	}
}

// Anything but a 200 with a DNS message is an error, which the relay turns
// into SERVFAIL. The gateway's status is not interpreted further.
func TestClientExchangeDNSRejectsOtherResponses(t *testing.T) {
	ca := newTestCA(t)
	for _, tc := range []struct {
		name    string
		answer  func(http.ResponseWriter, *http.Request)
		wantErr string
	}{
		{
			name:    "forbidden",
			answer:  func(w http.ResponseWriter, _ *http.Request) { http.Error(w, "egress denied", http.StatusForbidden) },
			wantErr: "403 Forbidden: egress denied",
		},
		{
			name: "bad request",
			answer: func(w http.ResponseWriter, _ *http.Request) {
				http.Error(w, "invalid DNS query", http.StatusBadRequest)
			},
			wantErr: "400 Bad Request",
		},
		{
			name:    "unavailable",
			answer:  func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusServiceUnavailable) },
			wantErr: "503 Service Unavailable",
		},
		{
			name: "no content is not an answer",
			answer: func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/dns-message")
				w.WriteHeader(http.StatusNoContent)
			},
			wantErr: "204 No Content",
		},
		{
			name: "wrong content type",
			answer: func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "text/plain")
				_, _ = w.Write([]byte("not DNS"))
			},
			wantErr: `content type "text/plain"`,
		},
		{
			name: "no content type",
			answer: func(w http.ResponseWriter, _ *http.Request) {
				w.Header()["Content-Type"] = nil
				_, _ = w.Write([]byte{0})
			},
			wantErr: "content type",
		},
		{
			name:    "larger than a DNS message",
			answer:  dnsMessage(make([]byte, 65536)),
			wantErr: "larger than 65535 bytes",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			address, _ := serveTestH2ConnectGateway(t, ca, &dohGateway{answer: tc.answer})
			client := newTestClient(t, ca, withDialer(dialFixedAddress(address)))
			defer client.Close()

			answer, err := client.ExchangeDNS(context.Background(), testDNSQuery)
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("ExchangeDNS() = %x, %v; want an error containing %q", answer.Message, err, tc.wantErr)
			}
		})
	}
}

func TestClientExchangeDNSAcceptsTheLargestMessage(t *testing.T) {
	ca := newTestCA(t)
	address, _ := serveTestH2ConnectGateway(t, ca, &dohGateway{answer: dnsMessage(make([]byte, 65535))})
	client := newTestClient(t, ca, withDialer(dialFixedAddress(address)))
	defer client.Close()

	answer, err := client.ExchangeDNS(context.Background(), testDNSQuery)
	if err != nil || len(answer.Message) != 65535 {
		t.Fatalf("ExchangeDNS() = %d bytes, %v; want 65535 bytes", len(answer.Message), err)
	}
}

// The contract gives the PEP 5 seconds; the relay enforces it through ctx.
func TestClientExchangeDNSHonorsContext(t *testing.T) {
	ca := newTestCA(t)
	release := make(chan struct{})
	defer close(release)
	address, _ := serveTestH2ConnectGateway(t, ca, &dohGateway{answer: func(http.ResponseWriter, *http.Request) { <-release }})
	client := newTestClient(t, ca, withDialer(dialFixedAddress(address)))
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err := client.ExchangeDNS(ctx, testDNSQuery)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("ExchangeDNS() error = %v, want context.DeadlineExceeded", err)
	}
}

// DNS shares the actor's pooled connection, with its CONNECT tunnels and
// with other queries, and a connection the gateway closed is replaced.
func TestClientExchangeDNSSharesAndReplacesTheConnection(t *testing.T) {
	ca := newTestCA(t)
	var connections atomic.Int32
	gateway := &dohGateway{answer: func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodConnect {
			w.WriteHeader(http.StatusOK)
			w.(http.Flusher).Flush()
			_, _ = io.Copy(io.Discard, r.Body)
			return
		}
		dnsMessage([]byte("answer"))(w, r)
	}}
	address, closeConnections := serveTestH2ConnectGateway(t, ca, gateway)
	client := newTestClient(t, ca, withDialer(func(ctx context.Context, network, _ string) (net.Conn, error) {
		connections.Add(1)
		return (&net.Dialer{}).DialContext(ctx, network, address)
	}))
	defer client.Close()

	tunnel, err := client.DialContext(context.Background(), "192.0.2.1:443")
	if err != nil {
		t.Fatalf("DialContext() error = %v", err)
	}
	defer tunnel.Close()

	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			if _, err := client.ExchangeDNS(context.Background(), testDNSQuery); err != nil {
				t.Errorf("ExchangeDNS() error = %v", err)
			}
		})
	}
	wg.Wait()
	if got := connections.Load(); got != 1 {
		t.Errorf("the tunnel and 8 DNS queries used %d connections, want 1", got)
	}

	// The gateway closes idle connections after 30 s. The next query must
	// not fail because of it.
	closeConnections()
	_ = tunnel.Close()
	for attempt := 0; ; attempt++ {
		_, err := client.ExchangeDNS(context.Background(), testDNSQuery)
		if err == nil {
			break
		}
		// The first query after the close can still be the one that finds
		// out. One after that has a new connection.
		if attempt >= 1 {
			t.Fatalf("ExchangeDNS() after the gateway closed the connection: %v", err)
		}
	}
	if got := connections.Load(); got != 2 {
		t.Errorf("connections after the gateway closed one = %d, want 2", got)
	}
}

func TestClientExchangeDNSHTTP1(t *testing.T) {
	ca := newTestCA(t)
	want := []byte("answer over HTTP/1.1")
	address := serveTestConnectGateway(t, ca, func(conn net.Conn, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/dns-query" || r.URL.Query().Get("dns") == "" {
			t.Errorf("request = %s %s, want a DoH GET", r.Method, r.URL)
		}
		if r.Header.Get("Accept") != "application/dns-message" {
			t.Errorf("Accept = %q", r.Header.Get("Accept"))
		}
		resp := &http.Response{
			StatusCode:    http.StatusOK,
			ProtoMajor:    1,
			ProtoMinor:    1,
			Header:        http.Header{"Content-Type": {"application/dns-message"}},
			Body:          io.NopCloser(bytes.NewReader(want)),
			ContentLength: int64(len(want)),
		}
		if err := resp.Write(conn); err != nil {
			t.Errorf("writing response: %v", err)
		}
	})
	client := newTestClient(t, ca, withDialer(dialFixedAddress(address)))
	defer client.Close()

	got, err := client.ExchangeDNS(context.Background(), testDNSQuery)
	if err != nil || !bytes.Equal(got.Message, want) {
		t.Fatalf("ExchangeDNS() = %q, %v; want %q", got.Message, err, want)
	}
}

// dnsDialer is a tunnelDialer that also answers DNS.
type dnsDialer struct {
	tunnelDialerFunc
	exchange func(context.Context, []byte) ([]byte, error)
}

func (d dnsDialer) ExchangeDNS(ctx context.Context, query []byte) (protocol.DoHAnswer, error) {
	msg, err := d.exchange(ctx, query)
	return protocol.DoHAnswer{Message: msg}, err
}

func TestProxyExchangeDNS(t *testing.T) {
	proxy, err := New(func(net.Conn) (string, error) { return "", nil })
	if err != nil {
		t.Fatal(err)
	}
	certificates := fakeActorCertificateSource{expiresAt: time.Now().Add(time.Hour)}

	// Before activation, and for an actor with no gateway, there is nothing
	// to send the query on.
	if _, err := proxy.ExchangeDNS(context.Background(), "actor", testDNSQuery); !errors.Is(err, ErrEgressNotActive) {
		t.Fatalf("ExchangeDNS() before activation: error = %v, want ErrEgressNotActive", err)
	}

	dialer := dnsDialer{exchange: func(_ context.Context, query []byte) ([]byte, error) {
		return append([]byte("answer to "), query...), nil
	}}
	if err := proxy.Activate("actor", dialer, certificates, time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	got, err := proxy.ExchangeDNS(context.Background(), "actor", []byte("q"))
	if err != nil || string(got.Message) != "answer to q" {
		t.Fatalf("ExchangeDNS() = %q, %v", got.Message, err)
	}
	// Another actor's activation carries nothing for this one.
	if _, err := proxy.ExchangeDNS(context.Background(), "other", testDNSQuery); !errors.Is(err, ErrEgressNotActive) {
		t.Fatalf("ExchangeDNS() for another actor: error = %v, want ErrEgressNotActive", err)
	}

	if err := proxy.Deactivate(context.Background(), "actor"); err != nil {
		t.Fatal(err)
	}
	if _, err := proxy.ExchangeDNS(context.Background(), "actor", testDNSQuery); !errors.Is(err, ErrEgressNotActive) {
		t.Fatalf("ExchangeDNS() after deactivation: error = %v, want ErrEgressNotActive", err)
	}
}

func TestProxyExchangeDNSNeedsAValidCertificateAndADNSCapableDialer(t *testing.T) {
	proxy, err := New(func(net.Conn) (string, error) { return "", nil })
	if err != nil {
		t.Fatal(err)
	}
	// A renewal that keeps failing leaves the certificate to expire.
	certificates := fakeActorCertificateSource{err: errors.New("renewal refused")}
	expiring := dnsDialer{exchange: func(context.Context, []byte) ([]byte, error) { return []byte("answer"), nil }}
	if err := proxy.Activate("expiring", expiring, certificates, time.Now().Add(30*time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	time.Sleep(60 * time.Millisecond)
	if _, err := proxy.ExchangeDNS(context.Background(), "expiring", testDNSQuery); !errors.Is(err, ErrEgressNotActive) {
		t.Errorf("ExchangeDNS() with an expired certificate: error = %v, want ErrEgressNotActive", err)
	}

	plain := tunnelDialerFunc(func(context.Context, string) (net.Conn, error) { return nil, errors.New("unused") })
	if err := proxy.Activate("plain", plain, fakeActorCertificateSource{expiresAt: time.Now().Add(time.Hour)}, time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	if _, err := proxy.ExchangeDNS(context.Background(), "plain", testDNSQuery); !errors.Is(err, ErrEgressNotActive) {
		t.Errorf("ExchangeDNS() through a dialer without DNS: error = %v, want ErrEgressNotActive", err)
	}
	_ = proxy.Deactivate(context.Background(), "expiring")
	_ = proxy.Deactivate(context.Background(), "plain")
}

// Deactivating the actor ends its queries in flight, and waits for them.
func TestProxyExchangeDNSStopsOnDeactivate(t *testing.T) {
	proxy, err := New(func(net.Conn) (string, error) { return "", nil })
	if err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{})
	dialer := dnsDialer{exchange: func(ctx context.Context, _ []byte) ([]byte, error) {
		close(started)
		<-ctx.Done()
		return nil, ctx.Err()
	}}
	if err := proxy.Activate("actor", dialer, fakeActorCertificateSource{expiresAt: time.Now().Add(time.Hour)}, time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}

	result := make(chan error, 1)
	go func() {
		_, err := proxy.ExchangeDNS(context.Background(), "actor", testDNSQuery)
		result <- err
	}()
	receiveWithin(t, started, "the DNS exchange to start")
	if err := proxy.Deactivate(context.Background(), "actor"); err != nil {
		t.Fatalf("Deactivate() error = %v", err)
	}
	if err := receiveWithin(t, result, "the DNS exchange to stop"); !errors.Is(err, context.Canceled) {
		t.Errorf("ExchangeDNS() error = %v, want context.Canceled", err)
	}
}
