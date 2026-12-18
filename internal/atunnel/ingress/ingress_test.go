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

package ingress

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"io"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"go.ate.dev/substrate/internal/resources"

	"go.ate.dev/substrate/internal/atenet"
)

func TestActivationDialerClosesLateConnection(t *testing.T) {
	client, peer := net.Pipe()
	defer peer.Close()
	defer client.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	dial := activationDialer(ctx, func(context.Context, string, string) (net.Conn, error) {
		cancel()
		return client, nil
	})
	conn, err := dial(context.Background(), "tcp", "actor:80")
	if conn != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("late dial returned %v, %v", conn, err)
	}
	_ = peer.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := peer.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Fatalf("late connection was not closed: %v", err)
	}
}

func TestDeactivateIsolatesLateDials(t *testing.T) {
	firstActor := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "actor-1")
	}))
	defer firstActor.Close()
	secondActor := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "actor-2")
	}))
	defer secondActor.Close()
	upstream, _ := url.Parse("http://127.0.0.1:80")
	server := newTestServer(t, upstream)
	firstReady := make(chan struct{})
	secondReady := make(chan struct{})
	releaseFirst := make(chan struct{})
	releaseSecond := make(chan struct{})
	var calls atomic.Int32
	dial := func(ctx context.Context, network, address string) (net.Conn, error) {
		if calls.Add(1) == 1 {
			conn, err := net.Dial("tcp", firstActor.Listener.Addr().String())
			close(firstReady)
			<-releaseFirst
			return conn, err
		}
		close(secondReady)
		<-releaseSecond
		return (&net.Dialer{}).DialContext(ctx, "tcp", secondActor.Listener.Addr().String())
	}
	if err := server.Activate("team-a", "actor-1", "uid-actor-1", dial); err != nil {
		t.Fatal(err)
	}
	firstActivation := server.active[resources.ActorRef{Atespace: "team-a", Name: "actor-1"}]
	request := func(actorName string, done chan string) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		req := httptest.NewRequest(http.MethodGet, "http://worker/", nil).WithContext(ctx)
		req.Header.Set(atenet.TargetActorHeader, "team-a/"+actorName)
		recorder := httptest.NewRecorder()
		server.ServeHTTP(recorder, req)
		done <- recorder.Body.String()
	}
	firstDone := make(chan string, 1)
	go request("actor-1", firstDone)
	receiveWithin(t, firstReady, "first dial")
	if err := server.Deactivate(context.Background(), "team-a", "actor-1", "uid-actor-1"); err != nil {
		t.Fatal(err)
	}
	receiveWithin(t, firstDone, "first request cancellation")
	if err := server.Activate("team-a", "actor-2", "uid-actor-2", dial); err != nil {
		t.Fatal(err)
	}
	if firstActivation.proxy.Transport == server.active[resources.ActorRef{Atespace: "team-a", Name: "actor-2"}].proxy.Transport {
		t.Error("activations share a transport")
	}
	secondDone := make(chan string, 1)
	go request("actor-2", secondDone)
	receiveWithin(t, secondReady, "second dial")
	close(releaseFirst)
	close(releaseSecond)
	if body := receiveWithin(t, secondDone, "second response"); body != "actor-2" {
		t.Errorf("second actor received %q", body)
	}
	if err := server.Deactivate(context.Background(), "team-a", "actor-2", "uid-actor-2"); err != nil {
		t.Fatal(err)
	}
}

func TestRelayWithHalfClose(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()

	accepted := make(chan net.Conn, 1)
	go func() {
		conn, err := listener.Accept()
		if err == nil {
			accepted <- conn
		}
	}()
	actor, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer actor.Close()
	upstream := receiveWithin(t, accepted, "accepted connection")
	defer upstream.Close()

	downstreamReader, downstreamInput := io.Pipe()
	defer downstreamReader.Close()
	var downstreamOutput bytes.Buffer
	done := make(chan struct{})
	go func() {
		relayWithHalfClose(context.Background(), slog.New(slog.DiscardHandler), upstream, downstreamReader, &downstreamOutput, downstreamReader, func() {})
		close(done)
	}()

	if _, err := io.WriteString(downstreamInput, "request"); err != nil {
		t.Fatal(err)
	}
	if err := downstreamInput.Close(); err != nil {
		t.Fatal(err)
	}
	if err := actor.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	request, err := io.ReadAll(actor)
	if err != nil {
		t.Fatal(err)
	}
	if got := string(request); got != "request" {
		t.Fatalf("actor received %q, want request", got)
	}

	if _, err := io.WriteString(actor, "response"); err != nil {
		t.Fatal(err)
	}
	if err := actor.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("relay did not finish after the actor response ended")
	}
	if got := downstreamOutput.String(); got != "response" {
		t.Errorf("downstream received %q, want response", got)
	}
}

// A router reuses idle tunnels, so an actor closing its connection must end
// the tunnel, or the router's next request hangs until its timeout.
func TestRelayIngressClosesDownstreamWhenActorCloses(t *testing.T) {
	upstream, actor := net.Pipe()
	defer upstream.Close()
	downstreamReader, downstreamInput := io.Pipe()
	defer downstreamInput.Close()
	var downstreamOutput bytes.Buffer
	var logs syncBuffer
	log := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	done := make(chan struct{})
	go func() {
		relayWithHalfClose(context.Background(), log, upstream, downstreamReader, &downstreamOutput, downstreamReader, func() {})
		close(done)
	}()

	if _, err := io.WriteString(actor, "response"); err != nil {
		t.Fatal(err)
	}
	if err := actor.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("relay kept the tunnel open after the actor closed its connection")
	}
	if got := downstreamOutput.String(); got != "response" {
		t.Errorf("downstream received %q, want response", got)
	}
	if _, err := io.WriteString(downstreamInput, "next request"); err == nil {
		t.Fatal("downstream remained open after the actor closed its connection")
	}
	if want := `msg="atunnel CONNECT actor stopped sending" bytes=8 err=<nil>`; !strings.Contains(logs.String(), want) {
		t.Errorf("relay logs = %q, want a line containing %q", logs.String(), want)
	}
}

func TestRelayIngressCancellationClosesBothSides(t *testing.T) {
	upstream, actor := net.Pipe()
	defer actor.Close()
	downstreamReader, downstreamInput := io.Pipe()
	defer downstreamInput.Close()
	ctx, cancel := context.WithCancelCause(context.Background())
	var logs syncBuffer
	log := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	done := make(chan struct{})
	go func() {
		relayWithHalfClose(ctx, log, upstream, downstreamReader, io.Discard, downstreamReader, func() {})
		close(done)
	}()

	cancel(errActorDeactivated)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("relay did not return after cancellation")
	}
	// Deadline only guards against hanging; it fails once the relay closed the pipe.
	_ = actor.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := actor.Read(make([]byte, 1)); err == nil {
		t.Fatal("actor connection remained open after relay cancellation")
	}
	if _, err := io.WriteString(downstreamInput, "request"); err == nil {
		t.Fatal("downstream remained open after relay cancellation")
	}
	if want := `msg="atunnel CONNECT canceled" cause="ingress: actor deactivated"`; !strings.Contains(logs.String(), want) {
		t.Errorf("relay logs = %q, want a line containing %q", logs.String(), want)
	}
}

// The relay must not return while its actor-to-router copy is inside a Write:
// an HTTP/2 ResponseWriter panics when used after its handler returned. On
// cancel the relay aborts the downstream, which is what makes such a Write
// return, and waits for the copy.
func TestRelayIngressCancellationWaitsForActorCopy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		upstream, actor := net.Pipe()
		defer actor.Close()
		downstreamReader, downstreamInput := io.Pipe()
		defer downstreamInput.Close()
		writer := &blockingWriter{entered: make(chan struct{}), release: make(chan struct{}), aborted: make(chan struct{})}
		// A copy left inside Write would deadlock the bubble on a failure.
		defer writer.unblock()
		ctx, cancel := context.WithCancelCause(context.Background())
		done := make(chan struct{})
		go func() {
			relayWithHalfClose(ctx, slog.New(slog.DiscardHandler), upstream, downstreamReader, writer, downstreamReader, writer.abort)
			close(done)
		}()

		go func() { _, _ = actor.Write([]byte("x")) }()
		<-writer.entered
		cancel(errActorDeactivated)
		synctest.Wait()
		select {
		case <-writer.aborted:
		default:
			t.Fatal("relay did not abort the downstream")
		}
		select {
		case <-done:
			t.Fatal("relay returned while the actor copy was inside Write")
		default:
		}
		writer.unblock()
		<-done
	})
}

// blockingWriter stays inside Write until released, like an HTTP/2 write on
// an exhausted flow-control window.
type blockingWriter struct {
	entered, release, aborted chan struct{}
	enterOnce, releaseOnce    sync.Once
}

func (w *blockingWriter) Write(p []byte) (int, error) {
	w.enterOnce.Do(func() { close(w.entered) })
	<-w.release
	return len(p), nil
}

func (w *blockingWriter) abort() { close(w.aborted) }

func (w *blockingWriter) unblock() { w.releaseOnce.Do(func() { close(w.release) }) }

// syncBuffer collects logs from the relay's goroutines.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestServeHTTP(t *testing.T) {
	var upstreamHosts []string
	upstreamURL, err := url.Parse("http://actor.internal:80")
	if err != nil {
		t.Fatal(err)
	}

	s := newTestServer(t, upstreamURL)
	actorTransport := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		upstreamHosts = append(upstreamHosts, r.Host)
		return &http.Response{
			StatusCode: http.StatusNoContent,
			Header:     make(http.Header),
			Body:       http.NoBody,
		}, nil
	})
	if err := s.Activate("team-a", "actor-1", "uid-actor-1", testDial); err != nil {
		t.Fatal(err)
	}
	setActorTransport(t, s, "team-a", "actor-1", actorTransport)

	tests := []struct {
		name       string
		host       string
		actorName  string
		atespace   string
		mixedCase  bool
		wantStatus int
	}{
		{name: "active actor", host: "client.example", actorName: "actor-1", atespace: "team-a", wantStatus: http.StatusNoContent},
		{name: "mixed-case routing header", actorName: "actor-1", atespace: "team-a", mixedCase: true, wantStatus: http.StatusNoContent},
		{name: "host does not identify actor", host: "actor-2.team-b.example", actorName: "actor-1", atespace: "team-a", wantStatus: http.StatusNoContent},
		{name: "empty host", actorName: "actor-1", atespace: "team-a", wantStatus: http.StatusNoContent},
		{name: "wrong actor", actorName: "actor-2", atespace: "team-a", wantStatus: http.StatusMisdirectedRequest},
		{name: "wrong atespace", actorName: "actor-1", atespace: "team-b", wantStatus: http.StatusMisdirectedRequest},
		{name: "missing actor name", atespace: "team-a", wantStatus: http.StatusMisdirectedRequest},
		{name: "missing atespace", actorName: "actor-1", wantStatus: http.StatusMisdirectedRequest},
		{name: "invalid actor name", actorName: "INVALID", atespace: "team-a", wantStatus: http.StatusMisdirectedRequest},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "https://worker/hello", nil)
			req.Host = tt.host
			if tt.mixedCase {
				req.Header.Set("ate-target-actor", tt.atespace+"/"+tt.actorName)
			} else {
				req.Header.Set(atenet.TargetActorHeader, tt.atespace+"/"+tt.actorName)
			}
			rec := httptest.NewRecorder()
			s.ServeHTTP(rec, req)
			if rec.Code != tt.wantStatus {
				t.Fatalf("status = %d, want %d", rec.Code, tt.wantStatus)
			}
			if tt.wantStatus == http.StatusMisdirectedRequest && rec.Header().Get(StaleAssignmentHeader) != "true" {
				t.Errorf("missing %s response header", StaleAssignmentHeader)
			}
		})
	}

	wantHosts := []string{"client.example", "", "actor-2.team-b.example", ""}
	if len(upstreamHosts) != len(wantHosts) {
		t.Fatalf("upstream requests = %d, want %d", len(upstreamHosts), len(wantHosts))
	}
	for i, want := range wantHosts {
		if got := upstreamHosts[i]; got != want {
			t.Errorf("upstream Host = %q, want %q", got, want)
		}
	}
}

func TestServerRejectsDuplicateOrCommaTargetActorHeaders(t *testing.T) {
	upstreamURL, err := url.Parse("http://actor.internal:80")
	if err != nil {
		t.Fatal(err)
	}

	s := newTestServer(t, upstreamURL)
	var upstreamCalled bool
	actorTransport := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		upstreamCalled = true
		return &http.Response{
			StatusCode: http.StatusNoContent,
			Header:     make(http.Header),
			Body:       http.NoBody,
		}, nil
	})
	if err := s.Activate("team-a", "actor-1", "uid-actor-1", testDial); err != nil {
		t.Fatal(err)
	}
	setActorTransport(t, s, "team-a", "actor-1", actorTransport)

	tests := []struct {
		name    string
		host    string
		headers []string
	}{
		{
			name:    "duplicate different actors",
			host:    "actor-1.team-a.actors.resources.substrate.ate.dev",
			headers: []string{"team-a/actor-1", "secret/x"},
		},
		{
			name:    "duplicate identical actors",
			host:    "actor-1.team-a.actors.resources.substrate.ate.dev",
			headers: []string{"team-a/actor-1", "team-a/actor-1"},
		},
		{
			name:    "comma-joined actors",
			host:    "actor-1.team-a.actors.resources.substrate.ate.dev",
			headers: []string{"team-a/actor-1,secret/x"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			upstreamCalled = false
			req := httptest.NewRequest(http.MethodGet, "https://worker/hello", nil)
			req.Host = tt.host
			for _, h := range tt.headers {
				req.Header.Add(atenet.TargetActorHeader, h)
			}
			rec := httptest.NewRecorder()
			s.ServeHTTP(rec, req)

			if rec.Code != http.StatusMisdirectedRequest {
				t.Fatalf("status = %d, want %d", rec.Code, http.StatusMisdirectedRequest)
			}
			if rec.Header().Get(StaleAssignmentHeader) != "true" {
				t.Errorf("missing %s response header", StaleAssignmentHeader)
			}
			if upstreamCalled {
				t.Errorf("upstream was dialed, expected request to be rejected")
			}
		})
	}
}

func TestServeHTTPStripsStaleAssignmentHeaderFromActor(t *testing.T) {
	upstreamURL, err := url.Parse("http://actor.internal:80")
	if err != nil {
		t.Fatal(err)
	}

	s := newTestServer(t, upstreamURL)
	actorTransport := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		h := make(http.Header)
		h.Set(StaleAssignmentHeader, "true")
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     h,
			Body:       http.NoBody,
		}, nil
	})
	if err := s.Activate("team-a", "actor-1", "uid-actor-1", testDial); err != nil {
		t.Fatal(err)
	}
	setActorTransport(t, s, "team-a", "actor-1", actorTransport)

	req := httptest.NewRequest(http.MethodGet, "https://worker/hello", nil)
	req.Header.Set(atenet.TargetActorHeader, "team-a/actor-1")
	rec := httptest.NewRecorder()
	s.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusOK)
	}
	if got := rec.Header().Get(StaleAssignmentHeader); got != "" {
		t.Errorf("expected %s to be stripped from actor response, got %q", StaleAssignmentHeader, got)
	}
}

func TestServeHTTPHonorsTargetPortHeader(t *testing.T) {
	upstreamURL, err := url.Parse("http://actor.internal:80")
	if err != nil {
		t.Fatal(err)
	}

	s := newTestServer(t, upstreamURL)
	var gotURLHost, gotHost http.Header
	actorTransport := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		gotURLHost = http.Header{"Host": []string{r.URL.Host}}
		gotHost = r.Header.Clone()
		gotHost.Set("Host", r.Host)
		return &http.Response{
			StatusCode: http.StatusNoContent,
			Header:     make(http.Header),
			Body:       http.NoBody,
		}, nil
	})
	if err := s.Activate("team-a", "actor-1", "uid-actor-1", testDial); err != nil {
		t.Fatal(err)
	}
	setActorTransport(t, s, "team-a", "actor-1", actorTransport)

	tests := []struct {
		name           string
		targetPort     string
		wantDialedHost string
	}{
		{"arbitrary port overrides upstream's", "9090", "actor.internal:9090"},
		{"absent falls back to upstream's own port", "", "actor.internal:80"},
		{"invalid falls back to upstream's own port", "not-a-port", "actor.internal:80"},
		{"out of range falls back to upstream's own port", "70000", "actor.internal:80"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "https://worker/hello", nil)
			req.Host = "client.example"
			req.Header.Set(atenet.TargetActorHeader, "team-a/actor-1")
			if tt.targetPort != "" {
				req.Header.Set(TargetPortHeader, tt.targetPort)
			}
			rec := httptest.NewRecorder()
			s.ServeHTTP(rec, req)
			if rec.Code != http.StatusNoContent {
				t.Fatalf("status = %d, want %d", rec.Code, http.StatusNoContent)
			}
			if gotURLHost.Get("Host") != tt.wantDialedHost {
				t.Errorf("dialed host = %q, want %q", gotURLHost.Get("Host"), tt.wantDialedHost)
			}
			if gotHost.Get("Host") != "client.example" {
				t.Errorf("Host header changed to %q", gotHost.Get("Host"))
			}
			for _, header := range []string{TargetPortHeader, atenet.TargetActorHeader} {
				if got := gotHost.Get(header); got != "" {
					t.Errorf("%s leaked to the actor upstream: %q", header, got)
				}
			}
		})
	}
}

func TestServeConnectHTTPValidatesMethodAndAuthority(t *testing.T) {
	upstreamURL, err := url.Parse("http://actor.internal:80")
	if err != nil {
		t.Fatal(err)
	}
	s := newTestServer(t, upstreamURL)
	if err := s.Activate("team-a", "actor-1", "uid-actor-1", testDial); err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name   string
		method string
		host   string
		want   int
	}{
		{name: "rejects non CONNECT", method: http.MethodGet, host: "actor-1.team-a.actors.resources.substrate.ate.dev:9090", want: http.StatusMethodNotAllowed},
		{name: "requires authority port", method: http.MethodConnect, host: "actor-1.team-a.actors.resources.substrate.ate.dev", want: http.StatusBadRequest},
		{name: "rejects invalid authority port", method: http.MethodConnect, host: "actor-1.team-a.actors.resources.substrate.ate.dev:70000", want: http.StatusBadRequest},
		{name: "rejects inactive actor", method: http.MethodConnect, host: "actor-2.team-a.actors.resources.substrate.ate.dev:9090", want: http.StatusMisdirectedRequest},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(tt.method, "https://worker/", nil)
			req.Host = tt.host
			req.Header.Set(atenet.TargetActorHeader, "team-a/actor-1")
			if tt.name == "rejects inactive actor" {
				req.Header.Set(atenet.TargetActorHeader, "team-a/actor-2")
			}
			rec := httptest.NewRecorder()
			s.serveConnectHTTP(rec, req)
			if rec.Code != tt.want {
				t.Fatalf("status = %d, want %d", rec.Code, tt.want)
			}
		})
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

type idleClosingRoundTripper struct {
	closed bool
}

func (t *idleClosingRoundTripper) RoundTrip(*http.Request) (*http.Response, error) {
	return &http.Response{
		StatusCode: http.StatusNoContent,
		Header:     make(http.Header),
		Body:       http.NoBody,
	}, nil
}

func (t *idleClosingRoundTripper) CloseIdleConnections() {
	t.closed = true
}

func TestDeactivateClosesIdleUpstreamConnections(t *testing.T) {
	upstream, err := url.Parse("http://actor.internal:80")
	if err != nil {
		t.Fatal(err)
	}
	s := newTestServer(t, upstream)
	transport := &idleClosingRoundTripper{}
	if err := s.Activate("team-a", "actor-1", "uid-actor-1", testDial); err != nil {
		t.Fatal(err)
	}
	setActorTransport(t, s, "team-a", "actor-1", transport)

	req := httptest.NewRequest(http.MethodGet, "https://worker/", nil)
	req.Host = "actor-1.team-a.actors.resources.substrate.ate.dev"
	req.Header.Set(atenet.TargetActorHeader, "team-a/actor-1")
	rec := httptest.NewRecorder()
	s.ServeHTTP(rec, req)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusNoContent)
	}
	if err := s.Deactivate(context.Background(), "team-a", "actor-1", "uid-actor-1"); err != nil {
		t.Fatal(err)
	}
	if !transport.closed {
		t.Fatal("Deactivate did not close idle upstream connections")
	}
}

func TestInactive(t *testing.T) {
	upstream, err := url.Parse("http://127.0.0.1:1")
	if err != nil {
		t.Fatal(err)
	}
	s := newTestServer(t, upstream)
	req := httptest.NewRequest(http.MethodGet, "https://worker/", nil)
	req.Host = "actor-1.team-a.actors.resources.substrate.ate.dev"
	req.Header.Set(atenet.TargetActorHeader, "team-a/actor-1")

	for _, phase := range []string{"before activation", "after deactivation"} {
		t.Run(phase, func(t *testing.T) {
			rec := httptest.NewRecorder()
			s.ServeHTTP(rec, req)
			if rec.Code != http.StatusMisdirectedRequest {
				t.Fatalf("status = %d, want %d", rec.Code, http.StatusMisdirectedRequest)
			}
		})
		if phase == "before activation" {
			if err := s.Activate("team-a", "actor-1", "uid-actor-1", testDial); err != nil {
				t.Fatal(err)
			}
			if err := s.Deactivate(context.Background(), "team-a", "actor-1", "uid-actor-1"); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func TestMutualTLSClientAuthentication(t *testing.T) {
	dir := t.TempDir()
	ca := newTestCA(t)
	serverCert := ca.issue(t, "", []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth})
	bundlePath := filepath.Join(dir, "server.pem")
	trustPath := filepath.Join(dir, "trust.pem")
	writeCredentialBundle(t, bundlePath, serverCert)
	if err := os.WriteFile(trustPath, ca.certPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	upstream, err := url.Parse("http://actor.internal:80")
	if err != nil {
		t.Fatal(err)
	}
	s, err := NewServer(Config{
		CredentialBundlePath: bundlePath,
		TrustBundlePath:      trustPath,
		AllowedClientIDs:     []string{"spiffe://cluster.local/ns/ate-system/sa/atenet-router"},
		Upstream:             upstream,
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := s.tlsConfig.NextProtos; len(got) != 0 {
		t.Fatalf("ordinary ingress ALPN protocols = %v, want none", got)
	}

	untrustedCA := newTestCA(t)
	const otherID = "spiffe://cluster.local/ns/other/sa/router"
	router := []string{"spiffe://cluster.local/ns/ate-system/sa/atenet-router"}
	both := []string{router[0], otherID}
	tests := []struct {
		name    string
		ids     []string
		cert    tls.Certificate
		newErr  bool // NewServer returns an error.
		wantErr bool
	}{
		{
			name:   "empty listed ID",
			ids:    []string{router[0], ""},
			newErr: true,
		},
		{
			name: "allowed client",
			ids:  router,
			cert: ca.issue(t, "spiffe://cluster.local/ns/ate-system/sa/atenet-router", []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}),
		},
		{
			name:    "wrong client ID",
			ids:     router,
			cert:    ca.issue(t, "spiffe://cluster.local/ns/ate-system/sa/not-the-gateway", []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}),
			wantErr: true,
		},
		{
			name:    "untrusted client",
			ids:     router,
			cert:    untrustedCA.issue(t, "spiffe://cluster.local/ns/ate-system/sa/atenet-router", []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}),
			wantErr: true,
		},
		{
			name: "second listed client",
			ids:  both,
			cert: ca.issue(t, otherID, []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}),
		},
		{
			name:    "listed ID from an untrusted CA",
			ids:     both,
			cert:    untrustedCA.issue(t, otherID, []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}),
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s, err := NewServer(Config{
				CredentialBundlePath: bundlePath,
				TrustBundlePath:      trustPath,
				AllowedClientIDs:     tt.ids,
				Upstream:             upstream,
			})
			if tt.newErr {
				if err == nil {
					t.Fatal("NewServer() error = nil, want an error")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			serverErr, clientErr := tlsHandshake(s.tlsConfig, &tls.Config{
				MinVersion:         tls.VersionTLS12,
				InsecureSkipVerify: true, // Test only the server's client authentication here.
				Certificates:       []tls.Certificate{tt.cert},
			})
			gotErr := serverErr != nil || clientErr != nil
			if gotErr != tt.wantErr {
				t.Fatalf("server error = %v, client error = %v, want error %v", serverErr, clientErr, tt.wantErr)
			}
		})
	}
}

// TestServeNegotiatesH2 checks that the ingress server negotiates h2 with a
// client that offers it, and HTTP/1.1 with one that does not. The router's
// HTTP/2 pool depends on the h2 side, which holds because the server offers
// both protocols in NextProtos — this pins that.
func TestServeNegotiatesH2(t *testing.T) {
	dir := t.TempDir()
	ca := newTestCA(t)
	serverCert := ca.issue(t, "", []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth})
	bundlePath := filepath.Join(dir, "server.pem")
	trustPath := filepath.Join(dir, "trust.pem")
	writeCredentialBundle(t, bundlePath, serverCert)
	if err := os.WriteFile(trustPath, ca.certPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	clientCert := ca.issue(t, "spiffe://cluster.local/ns/ate-system/sa/atenet-router", []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth})

	// The actor: an h2c-capable backend, so gRPC-shaped requests can arrive
	// as HTTP/2 while everything else must still be downgraded to HTTP/1.1.
	backendAddr, protoSeen := mirrorBackend(t, true, true)
	upstream, err := url.Parse("http://" + backendAddr)
	if err != nil {
		t.Fatal(err)
	}

	s, err := NewServer(Config{
		CredentialBundlePath: bundlePath,
		TrustBundlePath:      trustPath,
		AllowedClientIDs:     []string{"spiffe://cluster.local/ns/ate-system/sa/atenet-router"},
		Upstream:             upstream,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Activate("team-a", "actor-1", "uid-actor-1", testDial); err != nil {
		t.Fatal(err)
	}

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	served := make(chan error, 1)
	go func() { served <- s.Serve(t.Context(), lis) }()
	t.Cleanup(func() {
		select {
		case err := <-served:
			if err != nil {
				t.Errorf("Serve: %v", err)
			}
		case <-time.After(time.Second):
			t.Error("Serve did not stop after cancellation")
		}
	})

	client := func(h2 bool) *http.Client {
		transport := &http.Transport{
			TLSClientConfig: &tls.Config{
				MinVersion:         tls.VersionTLS12,
				InsecureSkipVerify: true, // The handshake checks live in TestMutualTLSClientAuthentication.
				Certificates:       []tls.Certificate{clientCert},
			},
			// With h2, the transport offers "h2" via ALPN like Envoy's
			// HTTP/2 pool; without it, only http/1.1 is offered, like the
			// HTTP/1.1 pool.
			ForceAttemptHTTP2: h2,
		}
		t.Cleanup(transport.CloseIdleConnections)
		return &http.Client{Transport: transport, Timeout: 10 * time.Second}
	}
	request := func(t *testing.T, c *http.Client, method, contentType string) *http.Response {
		t.Helper()
		req, err := http.NewRequest(method, "https://"+lis.Addr().String()+"/", http.NoBody)
		if err != nil {
			t.Fatal(err)
		}
		req.Host = "team-a-agent.example.com" // Use a custom Host header to prove that we no longer rely on Host to route to the actor
		req.Header.Set(atenet.TargetActorHeader, "team-a/actor-1")
		if contentType != "" {
			req.Header.Set("Content-Type", contentType)
		}
		res, err := c.Do(req)
		if err != nil {
			t.Fatalf("%s request: %v", method, err)
		}
		res.Body.Close()
		return res
	}

	h2Client := client(true)
	res := request(t, h2Client, http.MethodPost, "application/grpc")
	if res.Proto != "HTTP/2.0" {
		t.Fatalf("h2-only client negotiated %s, want HTTP/2.0 — Envoy's mirrored HTTP/2 pool cannot connect", res.Proto)
	}
	if got := receiveWithin(t, protoSeen, "gRPC backend protocol"); got != "HTTP/2.0" {
		t.Errorf("gRPC-shaped request reached the actor as %s, want HTTP/2.0", got)
	}
	// A non-gRPC request on the same negotiated h2 connection is downgraded
	// before the actor.
	request(t, h2Client, http.MethodGet, "")
	if got := receiveWithin(t, protoSeen, "plain HTTP/2 backend protocol"); got != "HTTP/1.1" {
		t.Errorf("plain GET over h2 reached the actor as %s, want HTTP/1.1", got)
	}

	// Envoy's HTTP/1.1 pool offers only http/1.1; it must not be dragged onto h2.
	h1Client := client(false)
	res = request(t, h1Client, http.MethodGet, "")
	if res.Proto != "HTTP/1.1" {
		t.Errorf("http/1.1-only client negotiated %s, want HTTP/1.1", res.Proto)
	}
	if got := receiveWithin(t, protoSeen, "HTTP/1.1 backend protocol"); got != "HTTP/1.1" {
		t.Errorf("HTTP/1.1 request reached the actor as %s, want HTTP/1.1", got)
	}
}

func TestDeactivateCancelsInflightRequest(t *testing.T) {
	upstream, err := url.Parse("http://actor.internal:80")
	if err != nil {
		t.Fatal(err)
	}
	s := newTestServer(t, upstream)
	if err := s.Activate("team-a", "actor-1", "uid-actor-1", testDial); err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{})
	causes := make(chan error, 1)
	setActorTransport(t, s, "team-a", "actor-1", roundTripFunc(func(r *http.Request) (*http.Response, error) {
		close(started)
		<-r.Context().Done()
		causes <- context.Cause(r.Context())
		return nil, r.Context().Err()
	}))

	done := make(chan struct{})
	go func() {
		defer close(done)
		req := httptest.NewRequest(http.MethodGet, "https://worker/", nil)
		req.Host = "actor-1.team-a.actors.resources.substrate.ate.dev"
		req.Header.Set(atenet.TargetActorHeader, "team-a/actor-1")
		s.ServeHTTP(httptest.NewRecorder(), req)
	}()
	receiveWithin(t, started, "in-flight request")
	if err := s.Deactivate(context.Background(), "team-a", "actor-1", "uid-actor-1"); err != nil {
		t.Fatal(err)
	}
	receiveWithin(t, done, "canceled in-flight request")
	if cause := receiveWithin(t, causes, "cancel cause"); !errors.Is(cause, errActorDeactivated) {
		t.Errorf("in-flight request canceled with %v, want %v", cause, errActorDeactivated)
	}
}

// testDial is the dialer a test actor is reached through; the sandbox it would
// name in production does not exist here.
var testDial = (&net.Dialer{}).DialContext

// setActorTransport swaps one activation's round tripper. Each actor has its
// own proxy, so there is no server-wide transport to replace.
func setActorTransport(t *testing.T, s *Server, atespace, name string, rt http.RoundTripper) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	active, ok := s.active[resources.ActorRef{Atespace: atespace, Name: name}]
	if !ok {
		t.Fatalf("actor %s/%s is not active", atespace, name)
	}
	active.proxy.Transport = rt
}

func newTestServer(t *testing.T, upstream *url.URL) *Server {
	t.Helper()
	dir := t.TempDir()
	bundle, trust := makeCertFiles(t, dir)
	s, err := NewServer(Config{
		CredentialBundlePath: bundle,
		TrustBundlePath:      trust,
		AllowedClientIDs:     []string{"spiffe://cluster.local/ns/ate-system/sa/atenet-router"},
		Upstream:             upstream,
	})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func makeCertFiles(t *testing.T, dir string) (bundlePath, trustPath string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test"},
		NotBefore:             now.Add(-time.Minute),
		NotAfter:              now.Add(time.Hour),
		IsCA:                  true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
	bundlePath = filepath.Join(dir, "bundle.pem")
	trustPath = filepath.Join(dir, "trust.pem")
	if err := os.WriteFile(bundlePath, append(certPEM, keyPEM...), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(trustPath, certPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	return bundlePath, trustPath
}

type testCA struct {
	cert    *x509.Certificate
	key     *ecdsa.PrivateKey
	certPEM []byte
}

func newTestCA(t *testing.T) *testCA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(now.UnixNano()),
		Subject:               pkix.Name{CommonName: "test CA"},
		NotBefore:             now.Add(-time.Minute),
		NotAfter:              now.Add(time.Hour),
		IsCA:                  true,
		KeyUsage:              x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return &testCA{
		cert:    cert,
		key:     key,
		certPEM: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
	}
}

func (ca *testCA) issue(t *testing.T, spiffeID string, usages []x509.ExtKeyUsage) tls.Certificate {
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
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  usages,
	}
	if spiffeID != "" {
		uri, err := url.Parse(spiffeID)
		if err != nil {
			t.Fatal(err)
		}
		template.URIs = []*url.URL{uri}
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
		append(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), ca.certPEM...),
		pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}),
	)
	if err != nil {
		t.Fatal(err)
	}
	return cert
}

func writeCredentialBundle(t *testing.T, path string, cert tls.Certificate) {
	t.Helper()
	key, ok := cert.PrivateKey.(*ecdsa.PrivateKey)
	if !ok {
		t.Fatalf("private key has type %T", cert.PrivateKey)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	var bundle []byte
	for _, der := range cert.Certificate {
		bundle = append(bundle, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})...)
	}
	bundle = append(bundle, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})...)
	if err := os.WriteFile(path, bundle, 0o600); err != nil {
		t.Fatal(err)
	}
}

// TestMutualTLSClientAuthenticationReloadsTrustBundle verifies that a client
// certificate chaining to a CA added to the trust bundle after the server
// started is accepted on the next handshake, without a restart.
func TestMutualTLSClientAuthenticationReloadsTrustBundle(t *testing.T) {
	dir := t.TempDir()
	ca := newTestCA(t)
	serverCert := ca.issue(t, "", []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth})
	bundlePath := filepath.Join(dir, "server.pem")
	trustPath := filepath.Join(dir, "trust.pem")
	writeCredentialBundle(t, bundlePath, serverCert)
	if err := os.WriteFile(trustPath, ca.certPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	upstream, err := url.Parse("http://actor.internal:80")
	if err != nil {
		t.Fatal(err)
	}
	s, err := NewServer(Config{
		CredentialBundlePath: bundlePath,
		TrustBundlePath:      trustPath,
		AllowedClientIDs:     []string{"spiffe://cluster.local/ns/ate-system/sa/atenet-router"},
		Upstream:             upstream,
	})
	if err != nil {
		t.Fatal(err)
	}

	rotatedCA := newTestCA(t)
	rotatedClientCert := rotatedCA.issue(t, "spiffe://cluster.local/ns/ate-system/sa/atenet-router", []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth})

	clientConfig := &tls.Config{
		MinVersion:         tls.VersionTLS12,
		InsecureSkipVerify: true, // Test only the server's client authentication here.
		Certificates:       []tls.Certificate{rotatedClientCert},
	}
	if serverErr, clientErr := tlsHandshake(s.tlsConfig, clientConfig); serverErr == nil && clientErr == nil {
		t.Fatalf("handshake with a not-yet-trusted CA succeeded, want it rejected before the rotation")
	}

	if err := os.WriteFile(trustPath, append(ca.certPEM, rotatedCA.certPEM...), 0o600); err != nil {
		t.Fatal(err)
	}

	if serverErr, clientErr := tlsHandshake(s.tlsConfig, clientConfig); serverErr != nil || clientErr != nil {
		t.Fatalf("server error = %v, client error = %v, want the rotated CA accepted", serverErr, clientErr)
	}
}

// TestServerDoesNotResumeSessions checks that a client with a session cache
// still gets a full handshake, and so the current leaf, on every connection.
func TestServerDoesNotResumeSessions(t *testing.T) {
	dir := t.TempDir()
	ca := newTestCA(t)
	bundlePath := filepath.Join(dir, "server.pem")
	trustPath := filepath.Join(dir, "trust.pem")
	writeCredentialBundle(t, bundlePath, ca.issue(t, "", []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}))
	if err := os.WriteFile(trustPath, ca.certPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	upstream, err := url.Parse("http://actor.internal:80")
	if err != nil {
		t.Fatal(err)
	}
	const clientID = "spiffe://cluster.local/ns/ate-system/sa/atenet-router"
	s, err := NewServer(Config{
		CredentialBundlePath: bundlePath,
		TrustBundlePath:      trustPath,
		AllowedClientIDs:     []string{clientID},
		Upstream:             upstream,
	})
	if err != nil {
		t.Fatal(err)
	}

	// TLS 1.2 delivers the ticket inside the handshake, so the client has it
	// cached by the time Handshake returns.
	clientConfig := &tls.Config{
		MinVersion:         tls.VersionTLS12,
		MaxVersion:         tls.VersionTLS12,
		ServerName:         "worker.test",
		InsecureSkipVerify: true, // Test only resumption here.
		Certificates:       []tls.Certificate{ca.issue(t, clientID, []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth})},
		ClientSessionCache: tls.NewLRUClientSessionCache(1),
	}
	for i := range 2 {
		serverConn, clientConn := net.Pipe()
		deadline := time.Now().Add(5 * time.Second)
		_ = serverConn.SetDeadline(deadline)
		_ = clientConn.SetDeadline(deadline)
		done := make(chan error, 1)
		go func() {
			err := tls.Server(serverConn, s.tlsConfig).Handshake()
			_ = serverConn.Close()
			done <- err
		}()
		clientTLS := tls.Client(clientConn, clientConfig)
		clientErr := clientTLS.Handshake()
		_ = clientConn.Close()
		if serverErr := <-done; serverErr != nil || clientErr != nil {
			t.Fatalf("handshake %d: server error = %v, client error = %v", i, serverErr, clientErr)
		}
		if clientTLS.ConnectionState().DidResume {
			t.Fatalf("handshake %d resumed a session, want a full handshake", i)
		}
	}
}

func tlsHandshake(serverConfig, clientConfig *tls.Config) (serverErr, clientErr error) {
	serverConn, clientConn := net.Pipe()
	deadline := time.Now().Add(5 * time.Second)
	_ = serverConn.SetDeadline(deadline)
	_ = clientConn.SetDeadline(deadline)
	serverTLS := tls.Server(serverConn, serverConfig)
	clientTLS := tls.Client(clientConn, clientConfig)
	done := make(chan error, 1)
	go func() {
		err := serverTLS.Handshake()
		_ = serverConn.Close()
		done <- err
	}()
	clientErr = clientTLS.Handshake()
	_ = clientConn.Close()
	serverErr = <-done
	return serverErr, clientErr
}

func TestIsGRPC(t *testing.T) {
	for _, tt := range []struct {
		name        string
		protoMajor  int
		method      string
		contentType string
		want        bool
	}{
		{name: "grpc", protoMajor: 2, method: http.MethodPost, contentType: "application/grpc", want: true},
		{name: "grpc+proto", protoMajor: 2, method: http.MethodPost, contentType: "application/grpc+proto", want: true},
		{name: "grpc with params", protoMajor: 2, method: http.MethodPost, contentType: "application/grpc;charset=utf-8", want: true},
		{name: "uppercase content type", protoMajor: 2, method: http.MethodPost, contentType: "Application/GRPC", want: true},
		{name: "uppercase with subtype", protoMajor: 2, method: http.MethodPost, contentType: "APPLICATION/GRPC+PROTO", want: true},
		{name: "grpc-web is not grpc", protoMajor: 2, method: http.MethodPost, contentType: "application/grpc-web+proto", want: false},
		{name: "grpc content type over http/1.1", protoMajor: 1, method: http.MethodPost, contentType: "application/grpc", want: false},
		{name: "non-POST", protoMajor: 2, method: http.MethodGet, contentType: "application/grpc", want: false},
		{name: "plain h2 json", protoMajor: 2, method: http.MethodPost, contentType: "application/json", want: false},
		{name: "no content type", protoMajor: 2, method: http.MethodPost, contentType: "", want: false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			req, err := http.NewRequest(tt.method, "http://actor/", nil)
			if err != nil {
				t.Fatal(err)
			}
			req.ProtoMajor = tt.protoMajor
			if tt.contentType != "" {
				req.Header.Set("Content-Type", tt.contentType)
			}
			if got := isGRPC(req); got != tt.want {
				t.Errorf("isGRPC() = %v, want %v", got, tt.want)
			}
		})
	}
}

// mirrorBackend starts a backend speaking the given protocols and returns its
// address plus a channel yielding the protocol each request arrived with.
func mirrorBackend(t *testing.T, h1, h2c bool) (addr string, protoSeen chan string) {
	t.Helper()
	protoSeen = make(chan string, 1)
	protocols := new(http.Protocols)
	protocols.SetHTTP1(h1)
	protocols.SetUnencryptedHTTP2(h2c)
	backend := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			protoSeen <- r.Proto
		}),
		Protocols: protocols,
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go backend.Serve(lis)
	t.Cleanup(func() { backend.Close() })
	return lis.Addr().String(), protoSeen
}

// TestProtocolMirrorTransport verifies the upstream leg's protocol choice:
// only gRPC (HTTP/2 + POST + application/grpc*) goes out as cleartext
// prior-knowledge HTTP/2, preserving the trailers and streaming it needs;
// everything else — including non-gRPC requests that arrived over HTTP/2 —
// is sent as HTTP/1.1, so an HTTP/1.1-only actor keeps working no matter
// what protocol the client spoke at the edge.
func TestProtocolMirrorTransport(t *testing.T) {
	for _, tt := range []struct {
		name        string
		backendH1   bool
		backendH2C  bool
		protoMajor  int
		method      string
		contentType string
		want        string
		wantErr     bool
	}{
		// HTTP/1.1-only backend: the common actor. Every non-gRPC shape must
		// reach it as HTTP/1.1, whatever the client negotiated with the edge.
		{name: "h1 GET to h1-only actor", backendH1: true, protoMajor: 1, method: http.MethodGet, want: "HTTP/1.1"},
		{name: "h2 GET downgraded for h1-only actor", backendH1: true, protoMajor: 2, method: http.MethodGet, want: "HTTP/1.1"},
		{name: "h2 POST json downgraded for h1-only actor", backendH1: true, protoMajor: 2, method: http.MethodPost, contentType: "application/json", want: "HTTP/1.1"},
		{name: "grpc-web stays h1 for h1-only actor", backendH1: true, protoMajor: 2, method: http.MethodPost, contentType: "application/grpc-web+proto", want: "HTTP/1.1"},
		// gRPC to an actor that can't speak h2c must fail loudly (the proxy
		// surfaces it as 502) rather than silently fall back to HTTP/1.1,
		// which would strip the trailers gRPC needs.
		{name: "grpc to h1-only actor fails", backendH1: true, protoMajor: 2, method: http.MethodPost, contentType: "application/grpc", wantErr: true},
		// gRPC actor (h2c-capable): gRPC stays HTTP/2 end to end.
		{name: "grpc to grpc actor", backendH1: true, backendH2C: true, protoMajor: 2, method: http.MethodPost, contentType: "application/grpc", want: "HTTP/2.0"},
		{name: "grpc+proto to grpc actor", backendH1: true, backendH2C: true, protoMajor: 2, method: http.MethodPost, contentType: "application/grpc+proto", want: "HTTP/2.0"},
		// Mixed traffic to the same h2c-capable actor still downgrades
		// non-gRPC, mirroring what a browser or curl sends.
		{name: "h2 GET downgraded even for h2c-capable actor", backendH1: true, backendH2C: true, protoMajor: 2, method: http.MethodGet, want: "HTTP/1.1"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			addr, protoSeen := mirrorBackend(t, tt.backendH1, tt.backendH2C)
			transport := newProtocolMirrorTransport(nil)
			req, err := http.NewRequest(tt.method, "http://"+addr+"/", http.NoBody)
			if err != nil {
				t.Fatal(err)
			}
			req.ProtoMajor = tt.protoMajor
			if tt.contentType != "" {
				req.Header.Set("Content-Type", tt.contentType)
			}
			res, err := transport.RoundTrip(req)
			if tt.wantErr {
				if err == nil {
					res.Body.Close()
					t.Fatal("RoundTrip succeeded, want an error (no silent HTTP/1.1 fallback for gRPC)")
				}
				return
			}
			if err != nil {
				t.Fatalf("RoundTrip: %v", err)
			}
			res.Body.Close()
			if got := receiveWithin(t, protoSeen, "backend protocol"); got != tt.want {
				t.Errorf("upstream saw %s, want %s", got, tt.want)
			}
		})
	}
}

func receiveWithin[T any](t *testing.T, channel <-chan T, description string) T {
	t.Helper()
	select {
	case value := <-channel:
		return value
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", description)
		var zero T
		return zero
	}
}

// CONNECT must use the configured dialer independently of the proxy transport.
func TestServeConnectHTTPDialsTheSandbox(t *testing.T) {
	actor, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer actor.Close()
	go func() {
		conn, err := actor.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		_, _ = io.WriteString(conn, "hello from the sandbox")
	}()

	upstreamURL, err := url.Parse("http://actor.internal:80")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	bundle, trust := makeCertFiles(t, dir)
	var dialed string
	s, err := NewServer(Config{
		CredentialBundlePath: bundle,
		TrustBundlePath:      trust,
		AllowedClientIDs:     []string{"spiffe://cluster.local/ns/ate-system/sa/atenet-router"},
		Upstream:             upstreamURL,
	})
	if err != nil {
		t.Fatal(err)
	}
	dial := func(ctx context.Context, network, address string) (net.Conn, error) {
		dialed = address
		return (&net.Dialer{}).DialContext(ctx, network, actor.Addr().String())
	}
	if err := s.Activate("team-a", "actor-1", "uid-actor-1", dial); err != nil {
		t.Fatal(err)
	}

	// HTTP/2 CONNECT supports a recorder without socket hijacking.
	req := httptest.NewRequest(http.MethodConnect, "https://worker/", http.NoBody)
	req.ProtoMajor, req.ProtoMinor, req.Proto = 2, 0, "HTTP/2.0"
	req.Host = "actor-1.team-a.actors.resources.substrate.ate.dev:9090"
	req.Header.Set(atenet.TargetActorHeader, "team-a/actor-1")
	rec := httptest.NewRecorder()
	s.serveConnectHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d: the tunnel never reached the sandbox", rec.Code, http.StatusOK)
	}
	if got, want := rec.Body.String(), "hello from the sandbox"; got != want {
		t.Errorf("tunnel carried %q, want %q", got, want)
	}
	if want := "actor.internal:9090"; dialed != want {
		t.Errorf("dialed %q through the sandbox dialer, want %q", dialed, want)
	}
}

// A router that stops reading leaves the actor-to-router copy blocked on the
// HTTP/2 flow-control window. Deactivate must still return: the relay resets
// the stream and waits for the copy instead of leaving it to write into a
// finished handler.
func TestServeH2ConnectDeactivateResetsStalledTunnel(t *testing.T) {
	upstreamURL, err := url.Parse("http://actor.internal:80")
	if err != nil {
		t.Fatal(err)
	}
	s := newTestServer(t, upstreamURL)
	upstream, actor := net.Pipe()
	defer actor.Close()
	dial := func(context.Context, string, string) (net.Conn, error) { return upstream, nil }
	if err := s.Activate("team-a", "actor-1", "uid-actor-1", dial); err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewUnstartedServer(http.HandlerFunc(s.serveConnectHTTP))
	srv.EnableHTTP2 = true
	srv.StartTLS()
	defer srv.Close()
	// The router's stream window is set here, so the test knows when the
	// actor has used it up.
	const window = 64 << 10
	srv.Client().Transport.(*http.Transport).HTTP2 = &http.HTTP2Config{MaxReceiveBufferPerStream: window}

	routerInput, routerOutput := io.Pipe()
	defer routerOutput.Close()
	req, err := http.NewRequest(http.MethodConnect, srv.URL, routerInput)
	if err != nil {
		t.Fatal(err)
	}
	req.Host = "actor-1.team-a.actors.resources.substrate.ate.dev:9090"
	req.Header.Set(atenet.TargetActorHeader, "team-a/actor-1")
	res, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.Proto != "HTTP/2.0" || res.StatusCode != http.StatusOK {
		t.Fatalf("tunnel opened as %s %d, want HTTP/2.0 200", res.Proto, res.StatusCode)
	}

	// The router reads nothing. The actor fills the stream window, and the
	// copy of one more byte cannot finish.
	if _, err := actor.Write(make([]byte, window)); err != nil {
		t.Fatal(err)
	}
	if _, err := actor.Write([]byte("x")); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := s.Deactivate(ctx, "team-a", "actor-1", "uid-actor-1"); err != nil {
		t.Fatalf("Deactivate with a stalled router: %v", err)
	}
	if _, err := io.Copy(io.Discard, res.Body); err == nil {
		t.Error("the stalled tunnel ended cleanly, want a stream reset")
	}
}

// A stream the router reset is closed already, so the relay resets only a
// stream that is still open. The clock in the bubble does not move, so a
// deadline counts only if it is in the past when the relay sets it.
func TestServeH2ConnectResetsOnlyOpenStreams(t *testing.T) {
	for _, tc := range []struct {
		name        string
		routerReset bool
		wantResets  int
	}{
		{name: "actor deactivated", wantResets: 1},
		{name: "router reset the stream", routerReset: true, wantResets: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				upstream, actor := net.Pipe()
				defer actor.Close()
				streamCtx, resetStream := context.WithCancel(context.Background())
				defer resetStream()
				if tc.routerReset {
					resetStream()
				}
				relayCtx, cancel := context.WithCancel(streamCtx)
				cancel()
				r, err := http.NewRequestWithContext(streamCtx, http.MethodConnect, "https://actor:9090", http.NoBody)
				if err != nil {
					t.Fatal(err)
				}
				w := &deadlineRecorder{ResponseRecorder: httptest.NewRecorder()}
				new(Server).serveH2Connect(w, r, upstream, relayCtx, slog.New(slog.DiscardHandler))
				if w.resets != tc.wantResets {
					t.Errorf("stream resets = %d, want %d", w.resets, tc.wantResets)
				}
			})
		})
	}
}

// deadlineRecorder counts write deadlines that are already past, which is how
// the relay resets an HTTP/2 stream.
type deadlineRecorder struct {
	*httptest.ResponseRecorder
	resets int
}

func (w *deadlineRecorder) SetWriteDeadline(deadline time.Time) error {
	if deadline.Before(time.Now()) {
		w.resets++
	}
	return nil
}

// A router that stops reading the connection leaves a frame write blocked,
// and the stream reset queues behind it. The server's write timeout closes
// the connection, so the relay's copy ends and Deactivate returns.
func TestServeConnectDeactivateClosesStalledConnection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const routerID = "spiffe://cluster.local/ns/ate-system/sa/atenet-router"
		dir := t.TempDir()
		ca := newTestCA(t)
		bundlePath := filepath.Join(dir, "server.pem")
		trustPath := filepath.Join(dir, "trust.pem")
		writeCredentialBundle(t, bundlePath, ca.issue(t, "", []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}))
		if err := os.WriteFile(trustPath, ca.certPEM, 0o600); err != nil {
			t.Fatal(err)
		}
		upstreamURL, err := url.Parse("http://actor.internal:80")
		if err != nil {
			t.Fatal(err)
		}
		s, err := NewServer(Config{
			CredentialBundlePath: bundlePath,
			TrustBundlePath:      trustPath,
			AllowedClientIDs:     []string{routerID},
			Upstream:             upstreamURL,
		})
		if err != nil {
			t.Fatal(err)
		}
		upstream, actor := net.Pipe()
		defer actor.Close()
		dial := func(context.Context, string, string) (net.Conn, error) { return upstream, nil }
		if err := s.Activate("team-a", "actor-1", "uid-actor-1", dial); err != nil {
			t.Fatal(err)
		}

		// One in-memory connection. A write on it blocks until the other end
		// reads, so a router that stops reading stalls the worker at once.
		routerEnd, workerEnd := net.Pipe()
		router := &stallableConn{Conn: routerEnd, stalled: make(chan struct{}), closed: make(chan struct{})}
		defer router.Close()
		lis := &pipeListener{conn: make(chan net.Conn, 1), closed: make(chan struct{})}
		lis.conn <- workerEnd
		serveCtx, stopServing := context.WithCancel(context.Background())
		served := make(chan error, 1)
		go func() { served <- s.ServeConnect(serveCtx, lis) }()
		defer func() {
			stopServing()
			if err := <-served; err != nil {
				t.Errorf("ServeConnect: %v", err)
			}
		}()

		transport := &http.Transport{
			DialContext: func(context.Context, string, string) (net.Conn, error) { return router, nil },
			TLSClientConfig: &tls.Config{
				MinVersion:         tls.VersionTLS12,
				InsecureSkipVerify: true, // The handshake checks live in TestMutualTLSClientAuthentication.
				Certificates:       []tls.Certificate{ca.issue(t, routerID, []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth})},
			},
			ForceAttemptHTTP2: true,
		}
		routerInput, routerOutput := io.Pipe()
		defer routerOutput.Close()
		req, err := http.NewRequest(http.MethodConnect, "https://worker.internal", routerInput)
		if err != nil {
			t.Fatal(err)
		}
		req.Host = "actor-1.team-a.actors.resources.substrate.ate.dev:9090"
		req.Header.Set(atenet.TargetActorHeader, "team-a/actor-1")
		res, err := transport.RoundTrip(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		if res.Proto != "HTTP/2.0" || res.StatusCode != http.StatusOK {
			t.Fatalf("tunnel opened as %s %d, want HTTP/2.0 200", res.Proto, res.StatusCode)
		}

		close(router.stalled)
		go func() {
			chunk := make([]byte, 64<<10)
			for {
				if _, err := actor.Write(chunk); err != nil {
					return
				}
			}
		}()
		synctest.Wait()

		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if err := s.Deactivate(ctx, "team-a", "actor-1", "uid-actor-1"); err != nil {
			t.Fatalf("Deactivate with a stalled connection: %v", err)
		}
	})
}

// stallableConn is a connection that can stop reading, like a router that no
// longer takes bytes from the worker.
type stallableConn struct {
	net.Conn
	stalled, closed chan struct{}
	closeOnce       sync.Once
}

func (c *stallableConn) Read(p []byte) (int, error) {
	select {
	case <-c.stalled:
		<-c.closed
		return 0, net.ErrClosed
	default:
		return c.Conn.Read(p)
	}
}

func (c *stallableConn) Close() error {
	c.closeOnce.Do(func() { close(c.closed) })
	return c.Conn.Close()
}

// pipeListener serves the in-memory connections put on conn.
type pipeListener struct {
	conn      chan net.Conn
	closed    chan struct{}
	closeOnce sync.Once
}

func (l *pipeListener) Accept() (net.Conn, error) {
	select {
	case conn := <-l.conn:
		return conn, nil
	case <-l.closed:
		return nil, net.ErrClosed
	}
}

func (l *pipeListener) Close() error {
	l.closeOnce.Do(func() { close(l.closed) })
	return nil
}

func (l *pipeListener) Addr() net.Addr { return &net.TCPAddr{} }

// A worker hosts several actors at once. They share one listener and one
// address, so the request's actor header picks between them and each is reached
// through its own dialer.
func TestIngressRoutesEachActorToItsOwnSandbox(t *testing.T) {
	upstream, err := url.Parse("http://actor.internal:80")
	if err != nil {
		t.Fatal(err)
	}
	s := newTestServer(t, upstream)

	served := make(chan string, 2)
	for _, name := range []string{"actor-1", "actor-2"} {
		if err := s.Activate("team-a", name, "uid-"+name, testDial); err != nil {
			t.Fatal(err)
		}
		setActorTransport(t, s, "team-a", name, roundTripFunc(func(*http.Request) (*http.Response, error) {
			served <- name
			return &http.Response{StatusCode: http.StatusNoContent, Header: make(http.Header), Body: http.NoBody}, nil
		}))
	}

	for _, name := range []string{"actor-2", "actor-1"} {
		req := httptest.NewRequest(http.MethodGet, "https://worker/", nil)
		req.Host = name + ".team-a.actors.resources.substrate.ate.dev"
		req.Header.Set(atenet.TargetActorHeader, "team-a/"+name)
		rec := httptest.NewRecorder()
		s.ServeHTTP(rec, req)
		if rec.Code != http.StatusNoContent {
			t.Fatalf("%s: status = %d, want %d", name, rec.Code, http.StatusNoContent)
		}
		if got := <-served; got != name {
			t.Errorf("request for %s reached %s", name, got)
		}
	}
}

// Deactivating one actor must not disturb another the worker still hosts.
func TestDeactivateLeavesOtherActorsServing(t *testing.T) {
	upstream, err := url.Parse("http://actor.internal:80")
	if err != nil {
		t.Fatal(err)
	}
	s := newTestServer(t, upstream)
	for _, name := range []string{"actor-1", "actor-2"} {
		if err := s.Activate("team-a", name, "uid-"+name, testDial); err != nil {
			t.Fatal(err)
		}
		setActorTransport(t, s, "team-a", name, roundTripFunc(func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusNoContent, Header: make(http.Header), Body: http.NoBody}, nil
		}))
	}

	if err := s.Deactivate(context.Background(), "team-a", "actor-1", "uid-actor-1"); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name string
		want int
	}{
		{name: "actor-1", want: http.StatusMisdirectedRequest},
		{name: "actor-2", want: http.StatusNoContent},
	} {
		req := httptest.NewRequest(http.MethodGet, "https://worker/", nil)
		req.Host = tc.name + ".team-a.actors.resources.substrate.ate.dev"
		req.Header.Set(atenet.TargetActorHeader, "team-a/"+tc.name)
		rec := httptest.NewRecorder()
		s.ServeHTTP(rec, req)
		if rec.Code != tc.want {
			t.Errorf("%s: status = %d, want %d", tc.name, rec.Code, tc.want)
		}
	}
}

// A deleted and recreated actor reuses its name. The new incarnation replaces
// the old one, and the old one's late teardown must not remove it.
func TestIngressReincarnationSurvivesStaleDeactivate(t *testing.T) {
	upstream, err := url.Parse("http://actor.internal:80")
	if err != nil {
		t.Fatal(err)
	}
	s := newTestServer(t, upstream)
	ref := resources.ActorRef{Atespace: "team-a", Name: "actor-1"}

	if err := s.Activate("team-a", "actor-1", "uid-old", testDial); err != nil {
		t.Fatal(err)
	}
	old := s.active[ref]
	if err := s.Activate("team-a", "actor-1", "uid-new", testDial); err != nil {
		t.Fatalf("Activate for a new incarnation: %v", err)
	}
	if old.ctx.Err() == nil {
		t.Error("the replaced incarnation was not canceled")
	}
	if err := s.Deactivate(context.Background(), "team-a", "actor-1", "uid-old"); err != nil {
		t.Fatal(err)
	}
	if got := s.active[ref]; got == nil || got.uid != "uid-new" {
		t.Fatalf("after the old incarnation's Deactivate, active = %v, want uid-new", got)
	}
	if err := s.Activate("team-a", "actor-1", "uid-new", testDial); err == nil {
		t.Error("activating the same incarnation twice succeeded")
	}
	if err := s.Deactivate(context.Background(), "team-a", "actor-1", "uid-new"); err != nil {
		t.Fatal(err)
	}
	if s.active[ref] != nil {
		t.Error("Deactivate left the actor active")
	}
}
