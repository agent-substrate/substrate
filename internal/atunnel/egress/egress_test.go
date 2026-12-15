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
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const testActorUID = "actor-uid-1"

type delayedEgressListener struct {
	net.Listener
	accepted chan struct{}
	release  chan struct{}
}

func (listener *delayedEgressListener) Accept() (net.Conn, error) {
	conn, err := listener.Listener.Accept()
	if err == nil {
		close(listener.accepted)
		<-listener.release
	}
	return conn, err
}

// A listener bound to an earlier activation never dials with a later one's
// credentials, whether it was serving at reactivation or starts after it.
func TestEgressBindingDoesNotOutliveItsActivation(t *testing.T) {
	for _, lateServe := range []bool{false, true} {
		t.Run(fmt.Sprintf("lateServe=%t", lateServe), func(t *testing.T) {
			egress, err := New(func(net.Conn) (string, error) { return "192.0.2.10:443", nil })
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = egress.Deactivate(context.Background(), testActorUID) })
			dialed := make(chan string, 2)
			activate := func(generation string) {
				t.Helper()
				if err := egress.Activate(testActorUID, tunnelDialerFunc(func(context.Context, string) (net.Conn, error) {
					dialed <- generation
					return nil, errors.New("test dial")
				}), fakeActorCertificateSource{}, time.Now().Add(time.Hour)); err != nil {
					t.Fatal(err)
				}
			}
			bind := func() func(context.Context, net.Listener) error {
				t.Helper()
				serve, err := egress.Bind(testActorUID)
				if err != nil {
					t.Fatal(err)
				}
				return serve
			}
			listen := func() net.Listener {
				t.Helper()
				listener, err := net.Listen("tcp", "127.0.0.1:0")
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = listener.Close() })
				return listener
			}
			connect := func(listener net.Listener) net.Conn {
				t.Helper()
				conn, err := net.Dial("tcp", listener.Addr().String())
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = conn.Close() })
				return conn
			}
			oldServe := bind()
			activate("old")
			oldListener := &delayedEgressListener{Listener: listen(), accepted: make(chan struct{}), release: make(chan struct{})}
			oldDone := make(chan error, 1)
			var oldConn net.Conn
			if !lateServe {
				go func() { oldDone <- oldServe(context.Background(), oldListener) }()
				oldConn = connect(oldListener)
				receiveWithin(t, oldListener.accepted, "old socket accepted")
			}
			if err := egress.Deactivate(context.Background(), testActorUID); err != nil {
				t.Fatal(err)
			}
			newServe := bind()
			activate("new")
			close(oldListener.release)
			if lateServe {
				// The listener is still open with a connection waiting, so the
				// stale binding does get the chance to serve it.
				oldConn = connect(oldListener)
				go func() { oldDone <- oldServe(context.Background(), oldListener) }()
			}
			_ = oldConn.SetReadDeadline(time.Now().Add(time.Second))
			if _, err := oldConn.Read(make([]byte, 1)); !errors.Is(err, io.EOF) && !errors.Is(err, syscall.ECONNRESET) {
				t.Fatalf("old connection was not closed: %v", err)
			}
			if err := receiveWithin(t, oldDone, "old listener exit"); err != nil {
				t.Fatal(err)
			}
			select {
			case generation := <-dialed:
				t.Fatalf("old listener used %s credentials", generation)
			default:
			}
			newListener := listen()
			newDone := make(chan error, 1)
			go func() { newDone <- newServe(context.Background(), newListener) }()
			_ = connect(newListener)
			if generation := receiveWithin(t, dialed, "new activation dial"); generation != "new" {
				t.Fatalf("new listener used %s credentials", generation)
			}
			if err := egress.Deactivate(context.Background(), testActorUID); err != nil {
				t.Fatal(err)
			}
			if err := receiveWithin(t, newDone, "new listener exit"); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestEgressUnactivatedBindingCloses(t *testing.T) {
	egress, err := New(func(net.Conn) (string, error) { return "", nil })
	if err != nil {
		t.Fatal(err)
	}
	if _, err := egress.Bind(""); err == nil {
		t.Fatal("bound an empty actor UID")
	}
	serve, err := egress.Bind(testActorUID)
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	_ = listener.Close()
	if err := serve(context.Background(), listener); err != nil {
		t.Fatal(err)
	}
	if len(egress.active) != 0 {
		t.Fatal("closed listener retained an unactivated binding")
	}
}

func TestEgressActivationFailsClosed(t *testing.T) {
	egress, err := New(func(net.Conn) (string, error) { return "", nil })
	if err != nil {
		t.Fatal(err)
	}
	dialer := tunnelDialerFunc(func(context.Context, string) (net.Conn, error) {
		t.Fatal("dialed after failed activation")
		return nil, nil
	})
	if err := egress.Activate(testActorUID, dialer, fakeActorCertificateSource{err: errors.New("renewal failed")}, time.Time{}); err == nil {
		t.Fatal("Activate() succeeded")
	}
	actor, proxy := net.Pipe()
	defer actor.Close()
	if err := actor.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	egress.handle(proxy, egress.active[testActorUID])
	if _, err := actor.Read(make([]byte, 1)); err == nil {
		t.Fatal("failed activation admitted egress")
	}
}

func TestEgressExpiryRejectsNewButPreservesEstablished(t *testing.T) {
	upstreamProxy, upstreamGateway := net.Pipe()
	defer upstreamGateway.Close()
	var dials atomic.Int32
	var mints atomic.Int32
	dialer := tunnelDialerFunc(func(context.Context, string) (net.Conn, error) {
		dials.Add(1)
		return upstreamProxy, nil
	})
	egress, err := New(func(net.Conn) (string, error) { return "192.0.2.10:443", nil })
	if err != nil {
		t.Fatal(err)
	}
	if err := egress.Activate(testActorUID, dialer, fakeActorCertificateSource{err: errors.New("renewal failed"), calls: &mints}, time.Now().Add(50*time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	actor, proxy := net.Pipe()
	defer actor.Close()
	egress.handle(proxy, egress.active[testActorUID])
	deadline := time.Now().Add(time.Second)
	for dials.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if dials.Load() != 1 {
		t.Fatalf("dials = %d, want 1", dials.Load())
	}
	time.Sleep(100 * time.Millisecond)
	go func() { _, _ = actor.Write([]byte("still-open")) }()
	buf := make([]byte, len("still-open"))
	if _, err := io.ReadFull(upstreamGateway, buf); err != nil {
		t.Fatalf("established tunnel closed after certificate expiry: %v", err)
	}

	newActor, newProxy := net.Pipe()
	defer newActor.Close()
	if err := newActor.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	egress.handle(newProxy, egress.active[testActorUID])
	if _, err := newActor.Read(make([]byte, 1)); err == nil {
		t.Fatal("new tunnel admitted after certificate expiry")
	}
	if dials.Load() != 1 {
		t.Fatalf("dials = %d after expiry, want 1", dials.Load())
	}
	if got := mints.Load(); got > 3 {
		t.Fatalf("mint attempts = %d, retry loop spun near expiry", got)
	}
	_ = egress.Deactivate(context.Background(), testActorUID)
}

func TestEgressRenewsBeforeExpiry(t *testing.T) {
	var mints atomic.Int32
	renewed := make(chan struct{}, 1)
	renewedExpiry := time.Now().Add(time.Hour)
	source := fakeActorCertificateSource{
		expiresAt: renewedExpiry,
		calls:     &mints,
		called:    renewed,
	}
	upstream, gateway := net.Pipe()
	defer gateway.Close()
	dialer := tunnelDialerFunc(func(context.Context, string) (net.Conn, error) {
		return upstream, nil
	})
	egress, err := New(func(net.Conn) (string, error) { return "192.0.2.10:443", nil })
	if err != nil {
		t.Fatal(err)
	}
	if err := egress.Activate(testActorUID, dialer, source, time.Now().Add(80*time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	select {
	case <-renewed:
	case <-time.After(time.Second):
		t.Fatal("certificate was not renewed")
	}
	deadline := time.Now().Add(time.Second)
	for {
		egress.mu.Lock()
		expiresAt := egress.active[testActorUID].expiresAt
		egress.mu.Unlock()
		if expiresAt.Equal(renewedExpiry) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("renewed certificate expiry was not installed")
		}
		time.Sleep(time.Millisecond)
	}
	actor, proxy := net.Pipe()
	defer actor.Close()
	egress.handle(proxy, egress.active[testActorUID])
	_ = egress.Deactivate(context.Background(), testActorUID)
}

func TestEgressRetriesRenewalAfterExpiry(t *testing.T) {
	for range 100 {
		if got := retryAfter(time.Now().Add(-time.Second)); got < 25*time.Second || got >= 35*time.Second {
			t.Fatalf("retryAfter(expired) = %v, want [25s, 35s)", got)
		}
	}
}

func TestEgressStopsAfterTerminalRenewalFailure(t *testing.T) {
	for _, code := range []codes.Code{codes.Aborted, codes.FailedPrecondition, codes.PermissionDenied} {
		t.Run(code.String(), func(t *testing.T) {
			called := make(chan struct{}, 1)
			egress, err := New(func(net.Conn) (string, error) { return "", nil })
			if err != nil {
				t.Fatal(err)
			}
			if err := egress.Activate(testActorUID, tunnelDialerFunc(func(context.Context, string) (net.Conn, error) {
				t.Fatal("dialed after renewal was denied")
				return nil, nil
			}), fakeActorCertificateSource{
				err:    fmt.Errorf("mint: %w", status.Error(code, "stale activation")),
				called: called,
			}, time.Now().Add(50*time.Millisecond)); err != nil {
				t.Fatal(err)
			}
			select {
			case <-called:
			case <-time.After(time.Second):
				t.Fatal("certificate renewal did not start")
			}

			deadline := time.Now().Add(time.Second)
			for {
				egress.mu.Lock()
				expiresAt := egress.active[testActorUID].expiresAt
				egress.mu.Unlock()
				if expiresAt.IsZero() {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("terminal renewal failure did not block new egress")
				}
				time.Sleep(time.Millisecond)
			}
			_ = egress.Deactivate(context.Background(), testActorUID)
		})
	}
}

func TestEgressDeactivationDropsConcurrentRenewal(t *testing.T) {
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	egress, err := New(func(net.Conn) (string, error) { return "", nil })
	if err != nil {
		t.Fatal(err)
	}
	dialer := tunnelDialerFunc(func(context.Context, string) (net.Conn, error) { return nil, nil })
	if err := egress.Activate(testActorUID, dialer, fakeActorCertificateSource{
		expiresAt: time.Now().Add(time.Hour),
		called:    started,
		release:   release,
	}, time.Now().Add(50*time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	egress.mu.Lock()
	active := egress.active[testActorUID]
	egress.mu.Unlock()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("certificate renewal did not start")
	}
	done := make(chan error, 1)
	go func() { done <- egress.Deactivate(context.Background(), testActorUID) }()
	receiveWithin(t, active.ctx.Done(), "egress cancellation")
	close(release)
	if err := receiveWithin(t, done, "egress deactivation"); err != nil {
		t.Fatal(err)
	}
	if !active.expiresAt.IsZero() {
		t.Fatalf("deactivated certificate expiry = %v, want zero", active.expiresAt)
	}
}

func TestEgressEndToEnd(t *testing.T) {
	ca := newTestCA(t)
	requests := make(chan *http.Request, 1)
	gatewayDone := make(chan struct{})
	gatewayAddress := serveTestConnectGateway(t, ca, func(conn net.Conn, req *http.Request) {
		defer close(gatewayDone)
		requests <- req

		tlsConn, ok := conn.(*tls.Conn)
		if !ok {
			t.Errorf("gateway connection has type %T, want *tls.Conn", conn)
		} else {
			peer := tlsConn.ConnectionState().PeerCertificates[0]
			if len(peer.URIs) != 1 || peer.URIs[0].String() != "spiffe://substrate-actor.local/worker-for-actor/team/actor" {
				t.Errorf("client identity = %v, want actor SPIFFE ID", peer.URIs)
			}
		}

		if _, err := io.WriteString(conn, "HTTP/1.1 200 Connection Established\r\n\r\n"); err != nil {
			t.Errorf("writing CONNECT response: %v", err)
			return
		}
		payload := make([]byte, len("from actor"))
		if _, err := io.ReadFull(conn, payload); err != nil {
			t.Errorf("reading actor payload: %v", err)
			return
		}
		if string(payload) != "from actor" {
			t.Errorf("gateway payload = %q, want %q", payload, "from actor")
		}
		if _, err := io.WriteString(conn, "from gateway"); err != nil {
			t.Errorf("writing gateway payload: %v", err)
		}
	})
	client := newTestClient(t, ca, withDialer(dialFixedAddress(gatewayAddress)))

	egress, err := New(func(net.Conn) (string, error) {
		return "192.0.2.10:443", nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := egress.Activate(testActorUID, client, fakeActorCertificateSource{expiresAt: time.Now().Add(time.Hour)}, time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}

	downstreamActor, downstreamProxy := net.Pipe()
	t.Cleanup(func() {
		_ = downstreamActor.Close()
		_ = downstreamProxy.Close()
	})
	egress.handle(downstreamProxy, egress.active[testActorUID])

	req := receiveWithin(t, requests, "gateway CONNECT request")
	if req.Method != http.MethodConnect || req.Host != "192.0.2.10:443" {
		t.Errorf("request = %s %s, want CONNECT 192.0.2.10:443", req.Method, req.Host)
	}
	if got := req.Header.Get("Authorization"); got != "" {
		t.Errorf("Authorization = %q, want empty", got)
	}
	for name := range req.Header {
		if strings.HasPrefix(strings.ToLower(name), "x-ate-") {
			t.Errorf("legacy actor-reference header %q was sent", name)
		}
	}

	if err := downstreamActor.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(downstreamActor, "from actor"); err != nil {
		t.Fatal(err)
	}
	gotAtActor := make([]byte, len("from gateway"))
	if _, err := io.ReadFull(downstreamActor, gotAtActor); err != nil {
		t.Fatal(err)
	}
	if string(gotAtActor) != "from gateway" {
		t.Errorf("actor payload = %q, want %q", gotAtActor, "from gateway")
	}
	receiveWithin(t, gatewayDone, "gateway completion")

	if err := egress.Deactivate(context.Background(), testActorUID); err != nil {
		t.Fatal(err)
	}
}

func TestEgressSetsUpAcceptedConnectionsFirst(t *testing.T) {
	var setUp atomic.Bool
	resolved := make(chan bool, 1)
	egress, err := New(func(net.Conn) (string, error) {
		resolved <- setUp.Load()
		return "", errors.New("stop here")
	}, WithConfigureAcceptedSock(func(net.Conn) error {
		setUp.Store(true)
		return nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	if err := egress.Activate(testActorUID, tunnelDialerFunc(func(context.Context, string) (net.Conn, error) {
		return nil, errors.New("not dialed")
	}), fakeActorCertificateSource{expiresAt: time.Now().Add(time.Hour)}, time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = egress.Deactivate(context.Background(), testActorUID) })
	actor, proxy := net.Pipe()
	defer actor.Close()
	egress.handle(proxy, egress.active[testActorUID])
	if !receiveWithin(t, resolved, "destination lookup") {
		t.Error("destination was resolved before the connection was set up")
	}
}

func TestEgressClosesConnectionsThatFailSetup(t *testing.T) {
	egress, err := New(func(net.Conn) (string, error) {
		t.Error("resolved the destination of a connection that failed setup")
		return "", nil
	}, WithConfigureAcceptedSock(func(net.Conn) error { return errors.New("setsockopt failed") }))
	if err != nil {
		t.Fatal(err)
	}
	if err := egress.Activate(testActorUID, tunnelDialerFunc(func(context.Context, string) (net.Conn, error) {
		return nil, errors.New("not dialed")
	}), fakeActorCertificateSource{expiresAt: time.Now().Add(time.Hour)}, time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = egress.Deactivate(context.Background(), testActorUID) })
	actor, proxy := net.Pipe()
	defer actor.Close()
	if err := actor.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	egress.handle(proxy, egress.active[testActorUID])
	if _, err := actor.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Fatalf("read after failed setup = %v, want EOF", err)
	}
}

func TestEgressRejectsInactiveConnection(t *testing.T) {
	egress, err := New(func(net.Conn) (string, error) {
		t.Fatal("inactive egress resolved destination")
		return "", nil
	})
	if err != nil {
		t.Fatal(err)
	}
	actor, proxy := net.Pipe()
	defer actor.Close()
	if err := actor.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	egress.handle(proxy, egress.active[testActorUID])
	if _, err := actor.Read(make([]byte, 1)); err == nil {
		t.Fatal("inactive connection remained open")
	}
}

// A gateway at its connection cap takes the CONNECT and queues it without
// answering. The open fails at the deadline instead of waiting for as long as
// the actor is active, the actor's connection closes, and the gateway sees the
// stream reset, which is what takes the CONNECT out of its queue.
func TestEgressBoundsHowLongATunnelWaitsToOpen(t *testing.T) {
	ca := newTestCA(t)
	// The handler's context ends when the client resets the stream.
	withdrawn := make(chan struct{}, 1)
	gatewayAddress, _ := serveTestH2ConnectGateway(t, ca, http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
		withdrawn <- struct{}{}
	}))
	client := newTestClient(t, ca, withDialer(dialFixedAddress(gatewayAddress)))

	egress, err := New(func(net.Conn) (string, error) { return "192.0.2.10:443", nil })
	if err != nil {
		t.Fatal(err)
	}
	egress.tunnelOpenTimeout = 100 * time.Millisecond
	source := fakeActorCertificateSource{expiresAt: time.Now().Add(time.Hour)}
	if err := egress.Activate(testActorUID, client, source, time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = egress.Deactivate(context.Background(), testActorUID) })

	actor, proxy := net.Pipe()
	defer actor.Close()
	// Set before handle runs: once the proxy side closes, the pipe refuses
	// new deadlines.
	if err := actor.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	egress.mu.Lock()
	active := egress.active[testActorUID]
	egress.mu.Unlock()
	egress.handle(proxy, active)

	receiveWithin(t, withdrawn, "the gateway to see the CONNECT withdrawn")
	if _, err := actor.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Errorf("reading the actor's connection = %v, want it closed (EOF) once the tunnel failed to open", err)
	}
}

type tunnelDialerFunc func(context.Context, string) (net.Conn, error)

func (f tunnelDialerFunc) DialContext(ctx context.Context, destination string) (net.Conn, error) {
	return f(ctx, destination)
}

func (f tunnelDialerFunc) Close() error {
	return nil
}

type fakeActorCertificateSource struct {
	expiresAt time.Time
	err       error
	calls     *atomic.Int32
	called    chan<- struct{}
	release   <-chan struct{}
}

func (s fakeActorCertificateSource) MintWorkerCertificate(context.Context) (time.Time, error) {
	if s.calls != nil {
		s.calls.Add(1)
	}
	if s.called != nil {
		select {
		case s.called <- struct{}{}:
		default:
		}
	}
	if s.release != nil {
		<-s.release
	}
	return s.expiresAt, s.err
}

// Each actor's egress is armed and disarmed on its own: one actor's teardown
// must not cut off another's tunnels.
func TestEgressIsArmedPerActor(t *testing.T) {
	egress, err := New(func(net.Conn) (string, error) { return "example.com:443", nil })
	if err != nil {
		t.Fatal(err)
	}
	source := fakeActorCertificateSource{expiresAt: time.Now().Add(time.Hour)}
	dialer := tunnelDialerFunc(func(context.Context, string) (net.Conn, error) {
		return nil, errors.New("not dialed in this test")
	})
	for _, uid := range []string{"actor-uid-1", "actor-uid-2"} {
		if err := egress.Activate(uid, dialer, source, time.Now().Add(time.Hour)); err != nil {
			t.Fatalf("activating %s: %v", uid, err)
		}
	}
	if err := egress.Activate("actor-uid-1", dialer, source, time.Now().Add(time.Hour)); err == nil {
		t.Error("activating the same actor twice was allowed")
	}

	if err := egress.Deactivate(context.Background(), "actor-uid-1"); err != nil {
		t.Fatal(err)
	}
	egress.mu.Lock()
	defer egress.mu.Unlock()
	if _, ok := egress.active["actor-uid-1"]; ok {
		t.Error("actor-uid-1 is still armed after deactivation")
	}
	if _, ok := egress.active["actor-uid-2"]; !ok {
		t.Error("actor-uid-2 lost its egress when another actor was torn down")
	}
}

func TestEgressDeactivateClosesIdleH2Connection(t *testing.T) {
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

	egress, err := New(func(net.Conn) (string, error) { return "192.0.2.10:443", nil })
	if err != nil {
		t.Fatal(err)
	}
	if err := egress.Activate(testActorUID, client, fakeActorCertificateSource{expiresAt: time.Now().Add(time.Hour)}, time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}

	// Open and close a stream so the Client retains an idle HTTP/2 connection.
	stream, err := client.DialContext(context.Background(), "192.0.2.10:443")
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.Close(); err != nil {
		t.Fatal(err)
	}

	select {
	case <-connClosed:
		t.Fatal("HTTP/2 connection closed while actor was still active")
	default:
	}

	if err := egress.Deactivate(context.Background(), testActorUID); err != nil {
		t.Fatal(err)
	}
	receiveWithin(t, connClosed, "idle HTTP/2 connection closed on Deactivate")
}

type closeNotifyingConn struct {
	net.Conn
	once   sync.Once
	closed chan struct{}
}

func (c *closeNotifyingConn) Close() error {
	err := c.Conn.Close()
	c.once.Do(func() { close(c.closed) })
	return err
}

type recordedLog struct {
	level   slog.Level
	message string
	attrs   string
}

type recordingLogHandler struct {
	mu      sync.Mutex
	records []recordedLog
	notify  chan struct{}
}

func (h *recordingLogHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *recordingLogHandler) Handle(_ context.Context, r slog.Record) error {
	var b strings.Builder
	r.Attrs(func(a slog.Attr) bool {
		fmt.Fprintf(&b, " %s=%v", a.Key, a.Value.Any())
		return true
	})
	h.mu.Lock()
	h.records = append(h.records, recordedLog{level: r.Level, message: r.Message, attrs: b.String()})
	h.mu.Unlock()
	select {
	case h.notify <- struct{}{}:
	default:
	}
	return nil
}

func (h *recordingLogHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *recordingLogHandler) WithGroup(string) slog.Handler      { return h }

func (h *recordingLogHandler) warns() []recordedLog {
	h.mu.Lock()
	defer h.mu.Unlock()
	var out []recordedLog
	for _, rec := range h.records {
		if rec.level >= slog.LevelWarn {
			out = append(out, rec)
		}
	}
	return out
}

func (h *recordingLogHandler) waitForLog(t *testing.T, match func(recordedLog) bool) recordedLog {
	t.Helper()
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	for {
		h.mu.Lock()
		for _, rec := range h.records {
			if match(rec) {
				h.mu.Unlock()
				return rec
			}
		}
		h.mu.Unlock()
		select {
		case <-h.notify:
		case <-timer.C:
			t.Fatal("timed out waiting for matching log record")
		}
	}
}

// useTestLogger replaces the global slog default, so callers must not run in parallel.
func useTestLogger(t *testing.T) *recordingLogHandler {
	t.Helper()
	h := &recordingLogHandler{notify: make(chan struct{}, 1)}
	prev := slog.Default()
	slog.SetDefault(slog.New(h))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return h
}

func startBoundEgressTCP(t *testing.T, dialer tunnelDialer) (*Proxy, *net.TCPConn) {
	t.Helper()
	egress, err := New(func(net.Conn) (string, error) { return "192.0.2.10:443", nil })
	if err != nil {
		t.Fatal(err)
	}
	serve, err := egress.Bind(testActorUID)
	if err != nil {
		t.Fatal(err)
	}
	if err := egress.Activate(testActorUID, dialer, fakeActorCertificateSource{expiresAt: time.Now().Add(time.Hour)}, time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = egress.Deactivate(context.Background(), testActorUID) })

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	go func() { _ = serve(context.Background(), listener) }()

	raw, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = raw.Close() })
	return egress, raw.(*net.TCPConn)
}

func TestEgressUpstreamResetAbortsDownstreamWithRST(t *testing.T) {
	for _, proto := range []string{"HTTP/2", "HTTP/1.1"} {
		t.Run(proto, func(t *testing.T) {
			logs := useTestLogger(t)
			ca := newTestCA(t)
			prefixRead := make(chan struct{})
			testDone := make(chan struct{})
			t.Cleanup(func() { close(testDone) })

			var gatewayAddr string
			if proto == "HTTP/2" {
				gatewayAddr, _ = serveTestH2ConnectGateway(t, ca, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					w.WriteHeader(http.StatusOK)
					_, _ = io.WriteString(w, "partial")
					_ = http.NewResponseController(w).Flush()
					select {
					case <-prefixRead:
					case <-r.Context().Done():
						return
					case <-testDone:
						return
					}
					panic(http.ErrAbortHandler)
				}))
			} else {
				gatewayAddr = serveTestConnectGateway(t, ca, func(conn net.Conn, _ *http.Request) {
					_, _ = io.WriteString(conn, "HTTP/1.1 200 Connection Established\r\n\r\npartial")
					select {
					case <-prefixRead:
					case <-testDone:
						return
					}
					tcpConn := conn.(*tls.Conn).NetConn().(*net.TCPConn)
					_ = tcpConn.SetLinger(0)
					_ = tcpConn.Close()
				})
			}

			client := newTestClient(t, ca, withDialer(dialFixedAddress(gatewayAddr)))
			egress, actor := startBoundEgressTCP(t, client)
			if err := actor.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
				t.Fatal(err)
			}

			prefix := make([]byte, len("partial"))
			if _, err := io.ReadFull(actor, prefix); err != nil {
				t.Fatalf("reading prefix: %v", err)
			}
			if string(prefix) != "partial" {
				t.Fatalf("prefix = %q, want partial", prefix)
			}
			close(prefixRead)

			// Leave actor's write side open to confirm upstream failure aborts
			// downstream without waiting for the actor to close.
			_, err := actor.Read(make([]byte, 64))
			if !errors.Is(err, syscall.ECONNRESET) {
				t.Fatalf("read after upstream reset = %v, want syscall.ECONNRESET (not EOF)", err)
			}

			if err := egress.Deactivate(context.Background(), testActorUID); err != nil {
				t.Fatalf("Deactivate: %v", err)
			}
			warns := logs.warns()
			if len(warns) != 1 || !strings.Contains(warns[0].attrs, "192.0.2.10:443") || !strings.Contains(warns[0].attrs, "reading stream") {
				t.Fatalf("warn logs = %+v, want 1 warn log naming destination and reading stream error", warns)
			}
		})
	}
}

func TestEgressServerClosesFirstDeliversFullPayload(t *testing.T) {
	const payloadSize = 4 << 20
	want := bytes.Repeat([]byte("a"), payloadSize)

	for _, proto := range []string{"HTTP/2", "HTTP/1.1"} {
		t.Run(proto, func(t *testing.T) {
			logs := useTestLogger(t)
			ca := newTestCA(t)
			serverReturned := make(chan struct{})

			var gatewayAddr string
			if proto == "HTTP/2" {
				// Server writes full payload and returns without draining r.Body,
				// so Go's HTTP/2 server emits DATA(END_STREAM) followed by RST_STREAM(NO_ERROR).
				gatewayAddr, _ = serveTestH2ConnectGateway(t, ca, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					defer close(serverReturned)
					w.WriteHeader(http.StatusOK)
					_ = http.NewResponseController(w).Flush()
					buf := make([]byte, len("req"))
					if _, err := io.ReadFull(r.Body, buf); err != nil {
						t.Errorf("reading request: %v", err)
						return
					}
					if _, err := w.Write(want); err != nil {
						t.Errorf("writing payload: %v", err)
					}
				}))
			} else {
				gatewayAddr = serveTestConnectGateway(t, ca, func(conn net.Conn, _ *http.Request) {
					defer close(serverReturned)
					if _, err := io.WriteString(conn, "HTTP/1.1 200 Connection Established\r\n\r\n"); err != nil {
						return
					}
					buf := make([]byte, len("req"))
					if _, err := io.ReadFull(conn, buf); err != nil {
						t.Errorf("reading H/1 request: %v", err)
						return
					}
					if _, err := conn.Write(want); err != nil {
						t.Errorf("writing H/1 payload: %v", err)
					}
				})
			}

			client := newTestClient(t, ca, withDialer(dialFixedAddress(gatewayAddr)))
			egress, actor := startBoundEgressTCP(t, client)
			if err := actor.SetDeadline(time.Now().Add(15 * time.Second)); err != nil {
				t.Fatal(err)
			}

			// Read concurrently so w.Write(want) cannot stall on small socket buffers.
			type readResult struct {
				data []byte
				err  error
			}
			readDone := make(chan readResult, 1)
			go func() {
				got, err := io.ReadAll(actor)
				readDone <- readResult{data: got, err: err}
			}()

			if _, err := io.WriteString(actor, "req"); err != nil {
				t.Fatal(err)
			}
			receiveWithin(t, serverReturned, "gateway handler to return")
			if proto == "HTTP/2" {
				// Write after the server returns so a trailing write (such as TLS
				// close_notify) can overlap with RST_STREAM(NO_ERROR).
				_, _ = io.WriteString(actor, "trailing-after-end")
			}

			res := receiveWithin(t, readDone, "actor to read full payload")
			if res.err != nil {
				t.Fatalf("ReadAll: %v (got %d of %d bytes)", res.err, len(res.data), payloadSize)
			}
			if !bytes.Equal(res.data, want) {
				t.Fatalf("got %d bytes, want %d", len(res.data), payloadSize)
			}
			_ = actor.CloseWrite()
			if err := egress.Deactivate(context.Background(), testActorUID); err != nil {
				t.Fatal(err)
			}
			if warns := logs.warns(); len(warns) != 0 {
				t.Fatalf("unexpected warn logs: %+v", warns)
			}
		})
	}
}

func newLoopbackTCPPair(t *testing.T) (*net.TCPConn, *net.TCPConn) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()

	type acceptRes struct {
		conn net.Conn
		err  error
	}
	accepted := make(chan acceptRes, 1)
	go func() {
		conn, err := listener.Accept()
		accepted <- acceptRes{conn: conn, err: err}
	}()

	clientConn, err := net.DialTimeout("tcp", listener.Addr().String(), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	res := <-accepted
	if res.err != nil {
		_ = clientConn.Close()
		t.Fatal(res.err)
	}
	t.Cleanup(func() {
		_ = clientConn.Close()
		_ = res.conn.Close()
	})
	return clientConn.(*net.TCPConn), res.conn.(*net.TCPConn)
}

func TestCopyBothWaysUpstreamWriteErrorDoesNotAbortResponse(t *testing.T) {
	downstreamActor, downstreamProxy := newLoopbackTCPPair(t)
	if err := downstreamActor.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := downstreamProxy.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	writeErr := errors.New("stream closed with NO_ERROR")
	writeFailed := make(chan struct{})
	var writeOnce sync.Once
	respSrc := strings.NewReader("complete-response")
	upstream := &splitErrConn{
		closeCh: make(chan struct{}),
		readFn: func(closeCh <-chan struct{}, p []byte) (int, error) {
			select {
			case <-writeFailed:
			case <-closeCh:
				return 0, net.ErrClosed
			}
			return respSrc.Read(p)
		},
		writeFn: func([]byte) (int, error) {
			writeOnce.Do(func() { close(writeFailed) })
			return 0, writeErr
		},
	}

	var res relayResult
	done := make(chan struct{})
	go func() {
		res = copyBothWays(context.Background(), downstreamProxy, upstream)
		close(done)
	}()

	if _, err := io.WriteString(downstreamActor, "trailing"); err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(downstreamActor)
	if err != nil {
		t.Fatalf("ReadAll after upstream write failure: %v", err)
	}
	if string(got) != "complete-response" {
		t.Fatalf("got %q, want complete-response", got)
	}
	receiveWithin(t, done, "copyBothWays to return")

	if !errors.Is(res.upstreamWriteErr, writeErr) {
		t.Fatalf("upstreamWriteErr = %v, want %v", res.upstreamWriteErr, writeErr)
	}
	if res.upstreamReadErr != nil {
		t.Fatalf("upstreamReadErr = %v, want nil", res.upstreamReadErr)
	}
	if upstream.closed.Load() {
		t.Fatal("upstreamWriteErr unexpectedly closed upstream")
	}
}

func TestEgressDownstreamRSTAbortsUpstreamWithoutWarn(t *testing.T) {
	for _, proto := range []string{"HTTP/2", "HTTP/1.1"} {
		t.Run(proto, func(t *testing.T) {
			logs := useTestLogger(t)
			ca := newTestCA(t)
			gotReq := make(chan struct{})
			bodyReadErr := make(chan error, 1)
			streamCanceled := make(chan struct{})

			var gatewayAddr string
			if proto == "HTTP/2" {
				gatewayAddr, _ = serveTestH2ConnectGateway(t, ca, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					w.WriteHeader(http.StatusOK)
					_ = http.NewResponseController(w).Flush()
					if _, err := io.ReadFull(r.Body, make([]byte, len("hello"))); err != nil {
						bodyReadErr <- err
						return
					}
					close(gotReq)
					go func() {
						<-r.Context().Done()
						close(streamCanceled)
					}()
					_, err := io.ReadAll(r.Body)
					bodyReadErr <- err
				}))
			} else {
				gatewayAddr = serveTestConnectGateway(t, ca, func(conn net.Conn, _ *http.Request) {
					_, _ = io.WriteString(conn, "HTTP/1.1 200 Connection Established\r\n\r\n")
					if _, err := io.ReadFull(conn, make([]byte, len("hello"))); err != nil {
						bodyReadErr <- err
						return
					}
					close(gotReq)
					_, err := io.ReadAll(conn)
					bodyReadErr <- err
				})
			}

			client := newTestClient(t, ca, withDialer(dialFixedAddress(gatewayAddr)))
			egress, actor := startBoundEgressTCP(t, client)
			if err := actor.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
				t.Fatal(err)
			}
			if _, err := io.WriteString(actor, "hello"); err != nil {
				t.Fatal(err)
			}
			receiveWithin(t, gotReq, "gateway to read initial bytes")

			if err := actor.SetLinger(0); err != nil {
				t.Fatal(err)
			}
			if err := actor.Close(); err != nil {
				t.Fatal(err)
			}

			if proto == "HTTP/2" {
				receiveWithin(t, streamCanceled, "upstream H/2 stream to be canceled")
			}
			if err := receiveWithin(t, bodyReadErr, "gateway body read to fail"); err == nil {
				t.Fatal("gateway saw clean EOF after actor RST, want error")
			}
			// Wait for copyBothWays to log completion before Deactivate cancels active.ctx,
			// so the test exercises downstream-reset suppression rather than Deactivate shutdown.
			rec := logs.waitForLog(t, func(r recordedLog) bool {
				return strings.Contains(r.message, "atunnel egress tunnel")
			})
			if rec.level != slog.LevelDebug {
				t.Fatalf("tunnel completion log = %+v, want Debug level", rec)
			}
			if err := egress.Deactivate(context.Background(), testActorUID); err != nil {
				t.Fatal(err)
			}
			if warns := logs.warns(); len(warns) != 0 {
				t.Fatalf("unexpected warn logs on downstream RST: %+v", warns)
			}
		})
	}
}

func TestCopyBothWaysDownstreamReadErrorSuppressesUpstreamError(t *testing.T) {
	downstream := &splitErrConn{
		closeCh: make(chan struct{}),
		readFn: func(<-chan struct{}, []byte) (int, error) {
			return 0, syscall.ECONNRESET
		},
		writeFn: func(p []byte) (int, error) { return len(p), nil },
	}
	upstream := &splitErrConn{
		closeCh: make(chan struct{}),
		readFn: func(closeCh <-chan struct{}, _ []byte) (int, error) {
			<-closeCh
			// Return a reset error rather than net.ErrClosed, matching a gateway
			// resetting the stream after h2StreamConn.Close or tls.Conn.Close.
			return 0, errors.New("stream reset")
		},
		writeFn: func(p []byte) (int, error) { return len(p), nil },
	}

	res := copyBothWays(context.Background(), downstream, upstream)
	if !errors.Is(res.downstreamReadErr, syscall.ECONNRESET) {
		t.Fatalf("downstreamReadErr = %v, want ECONNRESET", res.downstreamReadErr)
	}
	if res.upstreamReadErr != nil {
		t.Fatalf("upstreamReadErr = %v, want nil", res.upstreamReadErr)
	}
}

func TestCopyBothWaysDownstreamWriteErrorAbortsUpstream(t *testing.T) {
	var sendOnce sync.Once
	downstream := &tcpAbortConn{
		closeCh: make(chan struct{}),
		writeFn: func([]byte) (int, error) {
			return 0, syscall.EPIPE
		},
	}
	upstream := &splitErrConn{
		closeCh: make(chan struct{}),
		readFn: func(closeCh <-chan struct{}, p []byte) (int, error) {
			sent := false
			sendOnce.Do(func() { sent = true })
			if sent {
				return copy(p, "chunk"), nil
			}
			<-closeCh
			return 0, net.ErrClosed
		},
	}

	var res relayResult
	done := make(chan struct{})
	go func() {
		res = copyBothWays(context.Background(), downstream, upstream)
		close(done)
	}()

	receiveWithin(t, done, "copyBothWays to abort both sides on downstream write error")
	if !errors.Is(res.downstreamWriteErr, syscall.EPIPE) {
		t.Fatalf("downstreamWriteErr = %v, want EPIPE", res.downstreamWriteErr)
	}
	if res.upstreamReadErr != nil {
		t.Fatalf("upstreamReadErr = %v, want nil", res.upstreamReadErr)
	}
	if res.downstreamReadErr != nil {
		t.Fatalf("downstreamReadErr = %v, want nil", res.downstreamReadErr)
	}
	if !upstream.aborted.Load() {
		t.Fatal("downstream write error did not abort upstream")
	}
	if !downstream.lingered.Load() || !downstream.closed.Load() {
		t.Fatalf("downstream linger/close = (%v, %v), want (true, true)", downstream.lingered.Load(), downstream.closed.Load())
	}
}

func TestEgressDeactivateMidTransferDoesNotLogWarn(t *testing.T) {
	logs := useTestLogger(t)
	ca := newTestCA(t)
	gatewayAddr, _ := serveTestH2ConnectGateway(t, ca, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "hello")
		_ = http.NewResponseController(w).Flush()
		<-r.Context().Done()
	}))

	client := newTestClient(t, ca, withDialer(dialFixedAddress(gatewayAddr)))
	egress, actor := startBoundEgressTCP(t, client)
	if err := actor.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(actor, make([]byte, len("hello"))); err != nil {
		t.Fatal(err)
	}

	if err := egress.Deactivate(context.Background(), testActorUID); err != nil {
		t.Fatal(err)
	}
	if warns := logs.warns(); len(warns) != 0 {
		t.Fatalf("unexpected warn logs on Deactivate: %+v", warns)
	}
}

type splitErrConn struct {
	closeOnce sync.Once
	closeCh   chan struct{}
	closed    atomic.Bool
	aborted   atomic.Bool
	readFn    func(closeCh <-chan struct{}, p []byte) (int, error)
	writeFn   func([]byte) (int, error)
}

func (c *splitErrConn) Read(p []byte) (int, error)  { return c.readFn(c.closeCh, p) }
func (c *splitErrConn) Write(p []byte) (int, error) { return c.writeFn(p) }
func (c *splitErrConn) Close() error {
	c.closed.Store(true)
	c.closeOnce.Do(func() { close(c.closeCh) })
	return nil
}
func (c *splitErrConn) abort() error {
	c.aborted.Store(true)
	return c.Close()
}
func (c *splitErrConn) LocalAddr() net.Addr         { return &net.TCPAddr{} }
func (c *splitErrConn) RemoteAddr() net.Addr        { return &net.TCPAddr{} }
func (c *splitErrConn) SetDeadline(time.Time) error { return nil }
func (c *splitErrConn) SetReadDeadline(time.Time) error {
	return nil
}
func (c *splitErrConn) SetWriteDeadline(time.Time) error {
	return nil
}

type tcpAbortConn struct {
	closeOnce sync.Once
	closeCh   chan struct{}
	lingered  atomic.Bool
	closed    atomic.Bool
	writeFn   func([]byte) (int, error)
}

func (c *tcpAbortConn) Read([]byte) (int, error) {
	<-c.closeCh
	return 0, net.ErrClosed
}
func (c *tcpAbortConn) Write(p []byte) (int, error) { return c.writeFn(p) }
func (c *tcpAbortConn) SetLinger(seconds int) error {
	c.lingered.Store(seconds == 0)
	return nil
}
func (c *tcpAbortConn) Close() error {
	c.closed.Store(true)
	c.closeOnce.Do(func() { close(c.closeCh) })
	return nil
}
func (c *tcpAbortConn) LocalAddr() net.Addr         { return &net.TCPAddr{} }
func (c *tcpAbortConn) RemoteAddr() net.Addr        { return &net.TCPAddr{} }
func (c *tcpAbortConn) SetDeadline(time.Time) error { return nil }
func (c *tcpAbortConn) SetReadDeadline(time.Time) error {
	return nil
}
func (c *tcpAbortConn) SetWriteDeadline(time.Time) error {
	return nil
}
