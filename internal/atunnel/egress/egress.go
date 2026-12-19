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
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// tunnelDialer opens an authenticated tunnel to an original destination.
type tunnelDialer interface {
	DialContext(context.Context, string) (net.Conn, error)
	Close() error
}

type actorCertificateSource interface {
	MintWorkerCertificate(context.Context) (time.Time, error)
}

// originalDestinationFunc returns the address that a transparently intercepted
// connection originally targeted.
type originalDestinationFunc func(net.Conn) (string, error)

// Proxy proxies actor TCP connections through an egress CONNECT dialer. It is
// long-lived across actor activations, but only carries traffic while an actor
// is assigned to its worker.
type Proxy struct {
	originalDestination originalDestinationFunc
	// configureAcceptedSock is a hook that runs on every socket accepted by
	// the atunnel egress. This can be used to configure socket-level settings
	// such as socket buffers.
	configureAcceptedSock func(net.Conn) error
	// tunnelOpenTimeout bounds the wait for the gateway's CONNECT answer.
	tunnelOpenTimeout time.Duration

	mu sync.Mutex
	// Keyed by actor UID, supplied by the namespace-specific listener.
	active map[string]*activation
}

type activation struct {
	actorUID          string
	dialer            tunnelDialer
	certificateSource actorCertificateSource
	expiresAt         time.Time

	// ctx scopes certificate renewal and every tunnel opened by this activation. wg
	// lets Deactivate wait until both renewal and tunnel forwarding have exited.
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// Option customizes a Proxy.
type Option func(*Proxy)

// WithConfigureAcceptedSock sets the hook that configures every socket the
// egress accepts, before it is proxied. A socket the hook fails on is closed.
func WithConfigureAcceptedSock(configure func(net.Conn) error) Option {
	return func(e *Proxy) { e.configureAcceptedSock = configure }
}

// New creates an activation-aware egress proxy.
func New(originalDestination originalDestinationFunc, opts ...Option) (*Proxy, error) {
	if originalDestination == nil {
		return nil, fmt.Errorf("egress: original destination resolver is required")
	}
	// The gateway answers within its 5s authorization timeout; a longer wait
	// means it has queued the CONNECT behind its connection cap, and closing
	// the connection is what frees that queue slot.
	const tunnelOpenTimeout = 10 * time.Second
	e := &Proxy{
		originalDestination:   originalDestination,
		configureAcceptedSock: func(net.Conn) error { return nil },
		tunnelOpenTimeout:     tunnelOpenTimeout,
		active:                map[string]*activation{},
	}
	for _, opt := range opts {
		opt(e)
	}
	return e, nil
}

// Bind captures the actor's activation before its listeners start serving.
func (e *Proxy) Bind(actorUID string) (func(context.Context, net.Listener) error, error) {
	if actorUID == "" {
		return nil, fmt.Errorf("egress: actor UID is required")
	}
	e.mu.Lock()
	active := e.activationLocked(actorUID)
	e.mu.Unlock()
	return func(ctx context.Context, listener net.Listener) error {
		defer func() {
			e.mu.Lock()
			defer e.mu.Unlock()
			if e.active[actorUID] == active && active.dialer == nil {
				delete(e.active, actorUID)
				active.cancel()
			}
		}()
		return e.serve(ctx, listener, active)
	}, nil
}

func (e *Proxy) activationLocked(actorUID string) *activation {
	active := e.active[actorUID]
	if active == nil {
		ctx, cancel := context.WithCancel(context.Background())
		active = &activation{actorUID: actorUID, ctx: ctx, cancel: cancel}
		e.active[actorUID] = active
	}
	return active
}

func (e *Proxy) serve(ctx context.Context, listener net.Listener, active *activation) error {
	done := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			_ = listener.Close()
		case <-active.ctx.Done():
			_ = listener.Close()
		case <-done:
		}
	}()
	defer close(done)

	for {
		conn, err := listener.Accept()
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return nil
			}
			return fmt.Errorf("egress: accepting actor egress connection: %w", err)
		}
		e.handle(conn, active)
	}
}

// Activate enables the actor's egress and certificate renewal until deactivation.
func (e *Proxy) Activate(actorUID string, dialer tunnelDialer, certificateSource actorCertificateSource, expiresAt time.Time) error {
	if actorUID == "" {
		return fmt.Errorf("egress: actor UID is required")
	}
	if dialer == nil {
		return fmt.Errorf("egress: dialer is required")
	}
	if certificateSource == nil {
		return fmt.Errorf("egress: actor certificate source is required")
	}
	if !expiresAt.After(time.Now()) {
		return fmt.Errorf("egress: valid actor certificate is required")
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	active := e.activationLocked(actorUID)
	if active.dialer != nil {
		return fmt.Errorf("egress: actor %s already has active egress", actorUID)
	}
	active.dialer = dialer
	active.certificateSource = certificateSource
	active.expiresAt = expiresAt
	active.wg.Add(1)
	go e.renew(active, expiresAt)
	return nil
}

func (e *Proxy) renew(active *activation, expiresAt time.Time) {
	defer active.wg.Done()
	// Schedule from the credential's remaining lifetime: renew at 90%, then
	// keep retrying after expiry so egress can recover without reactivation.
	delay := renewAfter(expiresAt)
	expired := false
	for waitForRenewal(active.ctx, delay) {
		if !expiresAt.After(time.Now()) && !expired {
			slog.WarnContext(active.ctx, "Atunnel actor certificate expired; blocking new egress connections",
				slog.Time("expiredAt", expiresAt))
			expired = true
		}
		nextExpiry, err := active.certificateSource.MintWorkerCertificate(active.ctx)
		if err != nil {
			code := status.Code(err)
			// Don't retry on these codes.  (No retries in worker will fix
			// Aborted, it indicates that worker is running an out-of-date
			// actor.)
			if code == codes.Aborted || code == codes.FailedPrecondition || code == codes.PermissionDenied {
				e.mu.Lock()
				active.expiresAt = time.Time{}
				e.mu.Unlock()
				slog.WarnContext(active.ctx, "Atunnel actor certificate renewal was denied; blocking new egress connections",
					slog.Any("err", err))
				return
			}
			delay = retryAfter(expiresAt)
			continue
		}
		if !nextExpiry.After(time.Now()) {
			delay = retryAfter(expiresAt)
			continue
		}
		e.mu.Lock()
		// Check cancellation under the same lock as Deactivate. Whichever wins
		// the lock last either installs a live expiry or leaves the activation empty;
		// renewal can never restore a credential after deactivation cleared it.
		if active.ctx.Err() != nil {
			e.mu.Unlock()
			return
		}
		active.expiresAt = nextExpiry
		e.mu.Unlock()
		if expired {
			slog.InfoContext(active.ctx, "Atunnel actor certificate renewed; allowing new egress connections",
				slog.Time("expiresAt", nextExpiry))
			expired = false
		}
		expiresAt = nextExpiry
		delay = renewAfter(expiresAt)
	}
}

func renewAfter(expiresAt time.Time) time.Duration {
	remaining := time.Until(expiresAt)
	return remaining - remaining/10
}

func retryAfter(expiresAt time.Time) time.Duration {
	remaining := time.Until(expiresAt)
	if remaining <= 0 {
		return 25*time.Second + rand.N(10*time.Second)
	}
	return min(30*time.Second, max(time.Second, remaining/10), remaining)
}

func waitForRenewal(ctx context.Context, delay time.Duration) bool {
	if delay <= 0 {
		return false
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// Deactivate disables the actor's egress and closes and drains its streams.
func (e *Proxy) Deactivate(ctx context.Context, actorUID string) error {
	e.mu.Lock()
	active := e.active[actorUID]
	delete(e.active, actorUID)
	if active != nil {
		active.expiresAt = time.Time{}
		active.cancel()
	}
	e.mu.Unlock()
	if active == nil {
		return nil
	}

	done := make(chan struct{})
	go func() {
		active.wg.Wait()
		close(done)
	}()
	var err error
	select {
	case <-done:
	case <-ctx.Done():
		err = fmt.Errorf("egress: waiting for active egress streams to stop: %w", ctx.Err())
	}
	if active.dialer != nil {
		err = errors.Join(err, active.dialer.Close())
	}
	return err
}

func (e *Proxy) handle(downstream net.Conn, active *activation) {
	e.mu.Lock()
	if active == nil || active.ctx.Err() != nil {
		e.mu.Unlock()
		_ = downstream.Close()
		return
	}
	if active.dialer == nil {
		e.mu.Unlock()
		// The actor sees this as a connection that closes right away, like a
		// network failure. This logs at Debug because an actor without an
		// egress gateway hits this on every outbound connection.
		slog.DebugContext(active.ctx, "atunnel dropped an egress connection: actor egress is not active",
			slog.String("actorUID", active.actorUID))
		_ = downstream.Close()
		return
	}
	if time.Now().Compare(active.expiresAt) >= 0 {
		// Expiry blocks only new tunnels. Connections admitted with a valid
		// certificate have completed mTLS and are allowed to drain normally.
		e.mu.Unlock()
		// renew logs the expiry or the denied renewal once at Warn.
		slog.DebugContext(active.ctx, "atunnel dropped an egress connection: actor has no valid certificate",
			slog.String("actorUID", active.actorUID))
		_ = downstream.Close()
		return
	}
	active.wg.Add(1)
	e.mu.Unlock()

	go func() {
		defer active.wg.Done()
		defer downstream.Close()

		if err := e.configureAcceptedSock(downstream); err != nil {
			slog.ErrorContext(active.ctx, "atunnel configureAcceptedSock failed", slog.Any("err", err))
			return
		}
		destination, err := e.originalDestination(downstream)
		if err != nil {
			slog.WarnContext(active.ctx, "atunnel failed to resolve original egress destination", slog.Any("err", err))
			return
		}
		dialCtx, cancelDial := context.WithTimeout(active.ctx, e.tunnelOpenTimeout)
		upstream, err := active.dialer.DialContext(dialCtx, destination)
		cancelDial()
		if err != nil {
			slog.WarnContext(active.ctx, "atunnel failed to open egress tunnel", slog.String("destination", destination), slog.Any("err", err))
			return
		}
		defer upstream.Close()

		stop := context.AfterFunc(active.ctx, func() {
			_ = downstream.Close()
			_ = upstream.Close()
		})
		defer stop()

		res := copyBothWays(active.ctx, downstream, upstream)
		if res.upstreamReadErr != nil {
			slog.WarnContext(active.ctx, "atunnel egress tunnel read failed; resetting actor connection",
				slog.String("destination", destination), slog.Any("err", res.upstreamReadErr))
		} else if err := errors.Join(res.downstreamWriteErr, res.downstreamReadErr, res.upstreamWriteErr); err != nil {
			slog.DebugContext(active.ctx, "atunnel egress tunnel ended with error",
				slog.String("destination", destination), slog.Any("err", err))
		}
	}()
}

type relayResult struct {
	downstreamReadErr  error
	downstreamWriteErr error
	upstreamReadErr    error
	upstreamWriteErr   error
}

func copyBothWays(ctx context.Context, downstream, upstream net.Conn) relayResult {
	var res relayResult
	// Mark each side before closing it so teardown errors in the other goroutine
	// do not trigger a false warning or redundant reset.
	var downstreamClosed, upstreamClosed atomic.Bool
	done := make(chan struct{}, 2)
	go func() {
		_, err := copyConn(downstream, upstream)
		switch {
		case err == nil:
			closeWrite(downstream)
		case isWriteCopyError(err):
			if ctx.Err() == nil {
				res.downstreamWriteErr = err
				downstreamClosed.Store(true)
				upstreamClosed.Store(true)
				abortConn(downstream)
				abortConn(upstream)
			}
		default:
			// Fail closed: any non-write error means upstream did not reach a
			// clean EOF. Abort downstream with TCP RST so the actor sees an
			// interrupted transfer instead of a silent truncation.
			if ctx.Err() == nil && !upstreamClosed.Load() {
				res.upstreamReadErr = err
				downstreamClosed.Store(true)
				upstreamClosed.Store(true)
				abortConn(downstream)
				abortConn(upstream)
			}
		}
		done <- struct{}{}
	}()
	go func() {
		_, err := copyConn(upstream, downstream)
		switch {
		case err == nil:
			closeWrite(upstream)
		case isWriteCopyError(err):
			// Leave downstream open and upstream intact: an HTTP/2 server
			// finishing a response early sends DATA(END_STREAM) followed by
			// RST_STREAM(NO_ERROR), which fails request writes while the
			// response direction still drains cleanly.
			if ctx.Err() == nil && !upstreamClosed.Load() {
				res.upstreamWriteErr = err
			}
		default:
			if ctx.Err() == nil && !downstreamClosed.Load() {
				res.downstreamReadErr = err
				upstreamClosed.Store(true)
				abortConn(upstream)
			}
		}
		done <- struct{}{}
	}()
	<-done
	<-done
	return res
}

// abortConn terminates conn abnormally so the peer sees an interrupted transfer
// rather than a clean EOF. For HTTP/2 and HTTP/1.1 tunnels it cancels or resets
// without a clean close handshake; for TCP sockets it sets SO_LINGER(0).
func abortConn(conn net.Conn) {
	if stream, ok := conn.(interface{ abort() error }); ok {
		_ = stream.abort()
		return
	}
	if linger, ok := conn.(interface{ SetLinger(int) error }); ok {
		_ = linger.SetLinger(0)
	}
	_ = conn.Close()
}

// copyConn copies src to dst until EOF. Unlike io.Copy, it doesn't hold a 32 KiB
// buffer per direction while the tunnel is idle.
func copyConn(dst, src net.Conn) (int64, error) {
	if stream, ok := src.(*h2StreamConn); ok {
		return stream.writeTo(dst)
	}
	return (&streamCopy{dest: dst, src: src}).do()
}

func closeWrite(conn net.Conn) {
	if conn, ok := conn.(interface{ CloseWrite() error }); ok {
		_ = conn.CloseWrite()
	}
}

// PortFromListenAddr is the port from a listen address, which each sandbox's
// redirect aims at. The address itself is never bound: egress is served from
// inside the sandbox namespaces.
func PortFromListenAddr(listenAddress string) (uint16, error) {
	_, port, err := net.SplitHostPort(listenAddress)
	if err != nil {
		return 0, fmt.Errorf("egress: listen address %q: %w", listenAddress, err)
	}
	p, ok := parsePort(port)
	if !ok {
		return 0, fmt.Errorf("egress: listen address %q has no usable port", listenAddress)
	}
	return uint16(p), nil
}

// parsePort parses s as a TCP port number, returning ok=false for anything
// outside the valid 1-65535 range (including non-numeric input).
func parsePort(s string) (port int, ok bool) {
	p, err := strconv.Atoi(s)
	if err != nil || p < 1 || p > 65535 {
		return 0, false
	}
	return p, true
}
