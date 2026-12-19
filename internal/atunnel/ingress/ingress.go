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

// Package ingress carries actor ingress through a worker pod.
package ingress

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.ate.dev/substrate/internal/atenet"
	"go.ate.dev/substrate/internal/credbundle"
	"go.ate.dev/substrate/internal/resources"
)

const (
	// DefaultConnectPort is the worker port on which atunnel accepts inbound
	// mTLS CONNECT tunnels from the ingress router.
	DefaultConnectPort = 8443

	// StaleAssignmentHeader distinguishes an atunnel routing rejection from a
	// 421 returned by the actor application itself.
	StaleAssignmentHeader = "X-Ate-Assignment-Stale"
	// TargetPortHeader carries the port to reach on the actor: the CONNECT
	// :authority's port for arbitrary-port ingress, or the default 80
	// otherwise (see atenet-router's HandleRequestHeaders). cfg.Upstream is
	// fixed for the Server's lifetime, so this lets the port vary per
	// request; stripped before the request reaches the actor.
	TargetPortHeader = "X-Ate-Target-Port"
)

// ParsePort parses s as a TCP port number, returning ok=false for anything
// outside the valid 1-65535 range (including non-numeric input).
func ParsePort(s string) (port int, ok bool) {
	p, err := strconv.Atoi(s)
	if err != nil || p < 1 || p > 65535 {
		return 0, false
	}
	return p, true
}

// DialFunc dials a network address. It matches net.Dialer.DialContext.
type DialFunc func(ctx context.Context, network, address string) (net.Conn, error)

// Config configures an ingress Server.
type Config struct {
	CredentialBundlePath string
	TrustBundlePath      string
	AllowedClientIDs     []string
	Upstream             *url.URL
}

// Server is an HTTPS reverse proxy for the worker's active actors.
type Server struct {
	credentialBundlePath string
	tlsConfig            *tls.Config
	upstream             *url.URL
	// Overridable by tests to avoid dialing real sandboxes.
	newProxy func(DialFunc) *httputil.ReverseProxy

	mu sync.Mutex
	// Keyed by the request's actor identity.
	active map[resources.ActorRef]*activation
}

type activation struct {
	ref resources.ActorRef
	// Distinguishes incarnations of an actor that reuse its name.
	uid    string
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	// Connects through the actor's namespace.
	dial DialFunc
	// Connection pools must not be shared across activations.
	proxy *httputil.ReverseProxy
}

// NewServer creates a Server and validates its TLS material.
func NewServer(cfg Config) (*Server, error) {
	if cfg.CredentialBundlePath == "" {
		return nil, fmt.Errorf("ingress: credential bundle path is required")
	}
	if cfg.TrustBundlePath == "" {
		return nil, fmt.Errorf("ingress: trust bundle path is required")
	}
	if len(cfg.AllowedClientIDs) == 0 || slices.Contains(cfg.AllowedClientIDs, "") {
		return nil, fmt.Errorf("ingress: allowed client identity is required")
	}
	if cfg.Upstream == nil || cfg.Upstream.Scheme == "" || cfg.Upstream.Host == "" {
		return nil, fmt.Errorf("ingress: upstream URL is required")
	}

	// Load once at startup so a malformed or missing projection fails the pod
	// promptly. GetCertificate reloads the bundle for every new TLS connection,
	// allowing kubelet's projected certificate rotation to take effect.
	if _, err := loadCredentialBundle(cfg.CredentialBundlePath); err != nil {
		return nil, err
	}
	loadClientCAs := credbundle.PoolLoader(cfg.TrustBundlePath)
	if _, err := loadClientCAs(); err != nil {
		return nil, fmt.Errorf("ingress: loading trust bundle: %w", err)
	}

	s := &Server{
		credentialBundlePath: cfg.CredentialBundlePath,
		upstream:             cfg.Upstream,
		active:               map[resources.ActorRef]*activation{},
	}
	s.newProxy = func(dial DialFunc) *httputil.ReverseProxy {
		return newActorProxy(cfg.Upstream, dial)
	}
	verifyConnection := func(cs tls.ConnectionState) error {
		if len(cs.PeerCertificates) == 0 {
			return fmt.Errorf("ingress: client certificate is required")
		}
		for _, uri := range cs.PeerCertificates[0].URIs {
			if slices.Contains(cfg.AllowedClientIDs, uri.String()) {
				return nil
			}
		}
		return fmt.Errorf("ingress: client is not %q", strings.Join(cfg.AllowedClientIDs, ","))
	}
	s.tlsConfig = &tls.Config{
		MinVersion: tls.VersionTLS12,
		// GetConfigForClient reloads the trust bundle per connection: kubelet
		// keeps the projected ClusterTrustBundle in sync with the signer, and
		// this is what lets a long-lived worker see a CA rotation without a
		// pod restart. Its returned Config replaces this one entirely for the
		// handshake, so NextProtos must be repeated here rather than left to
		// the outer Config.
		GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
			clientCAs, err := loadClientCAs()
			if err != nil {
				return nil, err
			}
			return &tls.Config{
				MinVersion: tls.VersionTLS12,
				NextProtos: []string{"h2", "http/1.1"},
				GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
					return loadCredentialBundle(s.credentialBundlePath)
				},
				ClientAuth:       tls.RequireAndVerifyClientCert,
				ClientCAs:        clientCAs,
				VerifyConnection: verifyConnection,
				// Disable session tickets:
				//
				// Go defaults to a 7-day expiry and this is much longer than the validity
				// period of worker cert and caused issues with use of an expired certificate
				// from the Ingress.
				SessionTicketsDisabled: true,
			}, nil
		},
	}
	return s, nil
}

// newActorProxy builds a reverse proxy using the actor's dialer.
func newActorProxy(upstream *url.URL, dial DialFunc) *httputil.ReverseProxy {
	return &httputil.ReverseProxy{
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.SetURL(upstream)
			// Retain the client's Host rather than the upstream's, matching
			// NewSingleHostReverseProxy's default behavior.
			pr.Out.Host = pr.In.Host

			port := pr.In.Header.Get(TargetPortHeader)
			pr.Out.Header.Del(TargetPortHeader)
			pr.Out.Header.Del(atenet.TargetActorHeader)
			if p, ok := ParsePort(port); ok {
				pr.Out.URL.Host = net.JoinHostPort(upstream.Hostname(), strconv.Itoa(p))
			}
			pr.SetXForwarded()
		},
		// Prevent untrusted actor responses from spoofing routing rejections
		// to trigger cache evictions and stream restarts in the ingress router.
		ModifyResponse: func(resp *http.Response) error {
			resp.Header.Del(StaleAssignmentHeader)
			return nil
		},
		Transport: newProtocolMirrorTransport(dial),
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			slog.WarnContext(r.Context(), "atunnel upstream request failed", slog.Any("err", err))
			http.Error(w, "bad gateway", http.StatusBadGateway)
		},
	}
}

// isGRPC reports whether an incoming HTTP request conforms to the gRPC over
// HTTP/2 specification: HTTP/2 framing, POST method, and a Content-Type of
// "application/grpc" (optionally with a "+<subtype>" or ";<parameters>").
// Notably this excludes gRPC-Web that works over HTTP/1.1.
// See https://github.com/grpc/grpc/blob/master/doc/PROTOCOL-HTTP2.md#requests
func isGRPC(r *http.Request) bool {
	if r.ProtoMajor != 2 || r.Method != http.MethodPost {
		return false
	}
	ct := strings.ToLower(r.Header.Get("Content-Type"))
	const base = "application/grpc"
	if ct == base {
		return true
	}
	if strings.HasPrefix(ct, base) {
		switch ct[len(base)] {
		case '+', ';':
			return true
		}
	}
	return false
}

// protocolMirrorTransport picks the actor-leg protocol per request. gRPC goes
// out as prior-knowledge h2c, since it needs HTTP/2 trailers and full-duplex
// streaming; everything else is translated to HTTP/1.1 even if it arrived over
// HTTP/2 at the edge. This is to not break previous logic so an HTTP/1.1-only actor keeps working whatever the
// client negotiated.
type protocolMirrorTransport struct {
	h1, h2c *http.Transport
}

func newProtocolMirrorTransport(dial DialFunc) protocolMirrorTransport {
	h1 := http.DefaultTransport.(*http.Transport).Clone()
	h2c := http.DefaultTransport.(*http.Transport).Clone()
	if dial != nil {
		h1.DialContext = dial
		h2c.DialContext = dial
	}
	protocols := new(http.Protocols)
	protocols.SetUnencryptedHTTP2(true)
	h2c.Protocols = protocols
	return protocolMirrorTransport{h1: h1, h2c: h2c}
}

func (t protocolMirrorTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if isGRPC(r) {
		return t.h2c.RoundTrip(r)
	}
	return t.h1.RoundTrip(r)
}

// CloseIdleConnections keeps Deactivate's idle-connection cleanup working:
// closeIdleUpstreamConnections discovers it through a duck-typed interface
// assertion that silently returns false if the method disappears, so pin it
// at compile time.
var _ interface{ CloseIdleConnections() } = protocolMirrorTransport{}

func (t protocolMirrorTransport) CloseIdleConnections() {
	t.h1.CloseIdleConnections()
	t.h2c.CloseIdleConnections()
}

func loadCredentialBundle(path string) (*tls.Certificate, error) {
	pemBytes, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("ingress: reading credential bundle: %w", err)
	}
	cert, err := tls.X509KeyPair(pemBytes, pemBytes)
	if err != nil {
		return nil, fmt.Errorf("ingress: parsing credential bundle: %w", err)
	}
	return &cert, nil
}

// Serve serves HTTPS on lis until ctx is canceled or the server fails.
func (s *Server) Serve(ctx context.Context, lis net.Listener) error {
	return s.serve(ctx, lis, s, s.tlsConfig)
}

// ServeConnect serves the mTLS CONNECT endpoint. CONNECT is deliberately on a
// separate listener so ordinary actor ingress remains a request proxy, while
// the router can use this listener for a bidirectional tunnel. The router's
// actor cluster mirrors the downstream protocol, so either can arrive here.
// The tunnel itself relays opaque bytes, so protocolMirrorTransport's
// gRPC-only gate does not apply to CONNECT traffic — and that is the point:
// this listener is the basis of the planned tunnel-based ingress, where
// ordinary actor traffic arrives here as a spliced tunnel and all protocol
// decisions move to the router's route config, leaving atunnel with no
// request parsing at all.
func (s *Server) ServeConnect(ctx context.Context, lis net.Listener) error {
	return s.serve(ctx, lis, http.HandlerFunc(s.serveConnectHTTP), s.tlsConfig)
}

func (s *Server) serve(ctx context.Context, lis net.Listener, handler http.Handler, tlsConfig *tls.Config) error {
	httpServer := &http.Server{
		Handler:           handler,
		TLSConfig:         tlsConfig,
		ReadHeaderTimeout: 10 * time.Second,
		// Close a connection the router stopped reading. A write to it blocks
		// its handler, a stream reset queues behind that write, and
		// Deactivate waits for the handler.
		HTTP2: &http.HTTP2Config{WriteByteTimeout: 10 * time.Second},
	}
	done := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			_ = httpServer.Close()
		case <-done:
		}
	}()
	err := httpServer.ServeTLS(lis, "", "")
	close(done)
	if errors.Is(err, http.ErrServerClosed) && ctx.Err() != nil {
		return nil
	}
	return err
}

// serveConnectHTTP accepts a router-authenticated CONNECT request and relays
// its tunnel to the named port on the currently active actor.
func (s *Server) serveConnectHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodConnect {
		http.Error(w, "CONNECT required", http.StatusMethodNotAllowed)
		return
	}
	active, ctx, release, ok := s.authorize(r)
	if !ok {
		slog.DebugContext(r.Context(), "atunnel CONNECT rejected", slog.Any("actor_header", r.Header.Values(atenet.TargetActorHeader)))
		sendRejectResponse(w)
		return
	}
	defer release()

	_, port, err := net.SplitHostPort(r.Host)
	if err != nil {
		slog.DebugContext(r.Context(), "atunnel CONNECT rejected: no port", slog.Any("actor", active.ref), slog.String("authority", r.Host))
		http.Error(w, "CONNECT authority must include a port", http.StatusBadRequest)
		return
	}
	if _, ok := ParsePort(port); !ok {
		slog.DebugContext(r.Context(), "atunnel CONNECT rejected: invalid port", slog.Any("actor", active.ref), slog.String("authority", r.Host))
		http.Error(w, "invalid CONNECT port", http.StatusBadRequest)
		return
	}

	dialCtx, cancelDial := context.WithTimeout(ctx, 5*time.Second)
	defer cancelDial()
	upstream, err := active.dial(dialCtx, "tcp", net.JoinHostPort(s.upstream.Hostname(), port))
	if err != nil {
		slog.WarnContext(r.Context(), "atunnel CONNECT upstream failed", slog.Any("actor", active.ref), slog.String("port", port), slog.Any("err", err))
		http.Error(w, "bad gateway", http.StatusBadGateway)
		return
	}
	defer upstream.Close()

	log := slog.With(slog.Any("actor", active.ref), slog.String("port", port), slog.String("proto", r.Proto))
	log.DebugContext(ctx, "atunnel CONNECT opened")
	if r.ProtoMajor == 2 {
		s.serveH2Connect(w, r, upstream, ctx, log)
		return
	}
	s.serveH1Connect(w, upstream, ctx, log)
}

func (s *Server) serveH1Connect(w http.ResponseWriter, upstream net.Conn, ctx context.Context, log *slog.Logger) {
	hj, ok := w.(http.Hijacker)
	if !ok {
		http.Error(w, "CONNECT hijacking unsupported", http.StatusInternalServerError)
		return
	}
	downstream, rw, err := hj.Hijack()
	if err != nil {
		return
	}
	defer downstream.Close()
	if _, err := rw.WriteString("HTTP/1.1 200 Connection Established\r\n\r\n"); err != nil {
		return
	}
	if err := rw.Flush(); err != nil {
		return
	}

	relayWithHalfClose(ctx, log, upstream, rw, downstream, downstream, func() { _ = downstream.Close() })
}

func (s *Server) serveH2Connect(w http.ResponseWriter, r *http.Request, upstream net.Conn, ctx context.Context, log *slog.Logger) {
	// A HTTP/2 CONNECT tunnel is a pair of streams, not a hijackable TCP
	// socket. Send the response headers before copying so the peer can start
	// sending DATA frames, then flush each upstream write promptly.
	rc := http.NewResponseController(w)
	w.WriteHeader(http.StatusOK)
	if err := rc.Flush(); err != nil {
		return
	}

	// A write deadline in the past resets the stream, so a copy blocked on
	// the router's flow-control window returns and the relay can finish
	// before this handler does. The deadline is a fixed time: time.Now() can
	// equal the server's clock, and the reset then runs from a timer. A
	// stream the router reset, or one whose connection closed, is closed
	// already and its writes fail, so it gets no reset.
	abort := func() {
		if r.Context().Err() == nil {
			_ = rc.SetWriteDeadline(time.Unix(1, 0))
		}
	}
	relayWithHalfClose(ctx, log, upstream, r.Body, flushingWriter{ResponseWriter: w}, r.Body, abort)
}

// relayWithHalfClose copies a CONNECT stream between the router
// (downstream) and the actor (upstream). It half-closes the actor connection
// when the router stops sending, and closes the downstream when the actor
// does, so a router that reuses tunnels doesn't send into a dead one. On
// cancel it aborts the downstream and waits for the actor-to-router copy: an
// HTTP/2 ResponseWriter must not be used once its handler returned.
func relayWithHalfClose(ctx context.Context, log *slog.Logger, upstream net.Conn, downstreamReader io.Reader, downstreamWriter io.Writer, downstreamCloser io.Closer, abortDownstream func()) {
	start := time.Now()
	go func() {
		n, err := io.Copy(upstream, downstreamReader)
		log.DebugContext(ctx, "atunnel CONNECT router stopped sending", slog.Int64("bytes", n), slog.Any("err", err), slog.Duration("after", time.Since(start)))
		closeWrite(upstream)
	}()
	actorDone := make(chan struct{})
	go func() {
		n, err := io.Copy(downstreamWriter, upstream)
		log.DebugContext(ctx, "atunnel CONNECT actor stopped sending", slog.Int64("bytes", n), slog.Any("err", err), slog.Duration("after", time.Since(start)))
		close(actorDone)
	}()
	select {
	case <-ctx.Done():
		log.DebugContext(ctx, "atunnel CONNECT canceled", slog.Any("cause", context.Cause(ctx)), slog.Duration("after", time.Since(start)))
		_ = upstream.Close()
		abortDownstream()
		<-actorDone
	case <-actorDone:
	}
	_ = downstreamCloser.Close()
}

type flushingWriter struct {
	http.ResponseWriter
}

func (w flushingWriter) Write(p []byte) (int, error) {
	n, err := w.ResponseWriter.Write(p)
	if err != nil {
		return n, err
	}
	if err := http.NewResponseController(w.ResponseWriter).Flush(); err != nil {
		return n, err
	}
	return n, nil
}

// Activate routes requests for the actor through its namespace-specific dialer.
// Requests are routed by name, so an older incarnation still active under the
// same name is replaced.
func (s *Server) Activate(atespace, actorName, actorUID string, dial DialFunc) error {
	if !resources.IsValidResourceName(atespace) || !resources.IsValidResourceName(actorName) {
		return fmt.Errorf("ingress: invalid actor reference %q/%q", atespace, actorName)
	}
	if dial == nil {
		return fmt.Errorf("ingress: actor dialer is required")
	}
	ref := resources.ActorRef{Atespace: atespace, Name: actorName}

	s.mu.Lock()
	defer s.mu.Unlock()
	if old, ok := s.active[ref]; ok {
		if old.uid == actorUID {
			return fmt.Errorf("ingress: actor %s is already active", ref)
		}
		old.cancel()
		closeIdleUpstreamConnections(old)
	}
	ctx, cancel := context.WithCancel(context.Background())
	dial = activationDialer(ctx, dial)
	s.active[ref] = &activation{
		ref:    ref,
		uid:    actorUID,
		ctx:    ctx,
		cancel: cancel,
		dial:   dial,
		proxy:  s.newProxy(dial),
	}
	return nil
}

func activationDialer(activeCtx context.Context, dial DialFunc) DialFunc {
	return func(ctx context.Context, network, address string) (net.Conn, error) {
		if err := activeCtx.Err(); err != nil {
			return nil, err
		}
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		stop := context.AfterFunc(activeCtx, cancel)
		defer stop()
		conn, err := dial(ctx, network, address)
		if canceled := errors.Join(activeCtx.Err(), ctx.Err()); canceled != nil {
			if conn != nil {
				_ = conn.Close()
			}
			return nil, canceled
		}
		return conn, err
	}
}

// Deactivate rejects new requests for the actor and cancels and drains its
// handlers. It leaves a newer incarnation under the same name alone.
func (s *Server) Deactivate(ctx context.Context, atespace, actorName, actorUID string) error {
	ref := resources.ActorRef{Atespace: atespace, Name: actorName}
	s.mu.Lock()
	active := s.active[ref]
	if active != nil && active.uid != actorUID {
		active = nil
	}
	if active != nil {
		delete(s.active, ref)
		active.cancel()
	}
	s.mu.Unlock()
	if active == nil {
		return nil
	}

	done := make(chan struct{})
	go func() {
		active.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		closeIdleUpstreamConnections(active)
		return nil
	case <-ctx.Done():
		closeIdleUpstreamConnections(active)
		return fmt.Errorf("ingress: waiting for active requests to stop: %w", ctx.Err())
	}
}

func closeIdleUpstreamConnections(active *activation) {
	if transport, ok := active.proxy.Transport.(interface{ CloseIdleConnections() }); ok {
		transport.CloseIdleConnections()
	}
}

// ServeHTTP validates the actor routing header on every request before proxying it.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	active, requestCtx, release, ok := s.authorize(r)
	if !ok {
		sendRejectResponse(w)
		return
	}
	defer release()

	active.proxy.ServeHTTP(w, r.WithContext(requestCtx))
}

func (s *Server) authorize(r *http.Request) (*activation, context.Context, func(), bool) {
	vals := r.Header.Values(atenet.TargetActorHeader)
	if len(vals) != 1 {
		return nil, nil, nil, false
	}
	ref, err := atenet.ParseTargetActor(vals[0])
	if err != nil {
		return nil, nil, nil, false
	}

	s.mu.Lock()
	active, ok := s.active[ref]
	if !ok {
		s.mu.Unlock()
		return nil, nil, nil, false
	}
	active.wg.Add(1)
	s.mu.Unlock()
	requestCtx, cancel := context.WithCancelCause(r.Context())
	stop := context.AfterFunc(active.ctx, func() { cancel(errActorDeactivated) })
	release := func() {
		active.wg.Done()
		stop()
		cancel(nil)
	}
	return active, requestCtx, release, true
}

// errActorDeactivated is the cancel cause of a request whose actor was
// deactivated, which tells a suspend apart from the router hanging up.
var errActorDeactivated = errors.New("ingress: actor deactivated")

func sendRejectResponse(w http.ResponseWriter) {
	w.Header().Set(StaleAssignmentHeader, "true")
	http.Error(w, "misdirected request", http.StatusMisdirectedRequest)
}

func closeWrite(conn net.Conn) {
	if conn, ok := conn.(interface{ CloseWrite() error }); ok {
		_ = conn.CloseWrite()
	}
}
