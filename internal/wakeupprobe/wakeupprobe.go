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

// Package wakeupprobe polls a container's HTTP wakeup endpoint from inside an
// worker. The intent is to detect the moment a container's HTTP server
// starts accepting connections with single-millisecond latency: while the
// server is still booting the kernel returns RST in microseconds, so a
// sub-millisecond poll loop spends almost no time blocked, and once the
// listen socket is up the next iteration completes the GET on veth-local
// latency.
package wakeupprobe

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.ate.dev/substrate/internal/proto/ateworkerpb"
	"golang.org/x/sync/errgroup"
)

// Tuning knobs. Sized for actor cold-start where the HTTP server may take
// a few seconds to bind; HTTPClient below is a var so tests can substitute
// a transport that targets a test server's loopback address.
const (
	RequestTimeout = 250 * time.Millisecond
	PollInterval   = 1 * time.Millisecond
	// ExitWatchDelay is how long Wait polls before starting the container exit
	// watch. Probes that pass within this window avoid spawning a runtime wait
	// subprocess.
	ExitWatchDelay   = 250 * time.Millisecond
	maxIdleConnsHost = 1
)

// DialFunc reaches the actor, which lives in its own network namespace and is
// not addressable from the caller's. Nil dials from the caller's namespace.
type DialFunc func(ctx context.Context, network, addr string) (net.Conn, error)

// HTTPClient builds a keep-alive HTTP client tuned for fast, repeated
// probing of a single endpoint. Exposed as a var so tests can substitute a
// transport that targets a test server's loopback address.
var HTTPClient = func() *http.Client { return newClient(nil) }

// newClient probes through dial, or from the caller's namespace when nil.
func newClient(dial DialFunc) *http.Client {
	if dial == nil {
		dial = (&net.Dialer{Timeout: RequestTimeout}).DialContext
	}
	tr := &http.Transport{
		DisableCompression:    true,
		MaxIdleConnsPerHost:   maxIdleConnsHost,
		DialContext:           dial,
		ResponseHeaderTimeout: RequestTimeout,
	}
	return &http.Client{Transport: tr, Timeout: RequestTimeout}
}

// ExitFunc blocks until containerName exits and returns an error describing the
// exit, or nil to let probing continue. ExitFunc must return promptly when ctx
// is canceled because Wait waits for it to finish before returning.
type ExitFunc func(ctx context.Context, containerName string) error

type options struct {
	waitExit ExitFunc
}

// Option configures Wait and WaitAll.
type Option func(*options)

// WithExitFunc configures a function that blocks until a container exits during
// probing. Wait starts it only if probing has not passed after ExitWatchDelay.
func WithExitFunc(fn ExitFunc) Option {
	return func(o *options) {
		o.waitExit = fn
	}
}

// WaitAll blocks until every container with a wakeup probe set reports 200 through dial,
// or returns the first error. Containers without a probe are skipped (their
// absence means "no wakeup gate").
func WaitAll(ctx context.Context, containers []*ateworkerpb.Container, actorIP string, dial DialFunc, opts ...Option) error {
	g, gctx := errgroup.WithContext(ctx)
	for _, ac := range containers {
		if ac.GetWakeupProbe() == nil {
			continue
		}
		ac := ac
		g.Go(func() error {
			return Wait(gctx, ac.GetName(), ac.GetWakeupProbe(), actorIP, dial, opts...)
		})
	}
	return g.Wait()
}

// Wait polls the configured HTTP endpoint through dial until it returns 200,
// the context is canceled, the overall deadline is exceeded, or the container
// exits.
func Wait(ctx context.Context, containerName string, probe *ateworkerpb.WakeupProbe, actorIP string, dial DialFunc, opts ...Option) error {
	var o options
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}

	url, err := URL(probe, actorIP)
	if err != nil {
		return fmt.Errorf("invalid wakeup probe config for %q: %w", containerName, err)
	}
	timeout, err := pollTimeout(probe)
	if err != nil {
		return fmt.Errorf("invalid wakeup probe config for %q: %w", containerName, err)
	}

	client := HTTPClient()
	if dial != nil {
		client = newClient(dial)
	}
	defer client.CloseIdleConnections()

	probeCtx, cancelProbe := context.WithCancel(ctx)
	var exitWG sync.WaitGroup
	var exitTimer *time.Timer
	exitErrCh := make(chan error, 1)
	if o.waitExit != nil {
		exitWG.Add(1)
		exitTimer = time.AfterFunc(ExitWatchDelay, func() {
			defer exitWG.Done()
			if probeCtx.Err() != nil {
				return
			}
			err := o.waitExit(probeCtx, containerName)
			if err != nil && probeCtx.Err() == nil {
				select {
				case exitErrCh <- err:
				default:
				}
				cancelProbe()
			}
		})
	}
	defer func() {
		cancelProbe()
		if exitTimer != nil {
			if exitTimer.Stop() {
				exitWG.Done()
			}
			exitWG.Wait()
		}
	}()

	start := time.Now()
	deadline := start.Add(timeout)
	attempts := 0
	var lastErr error
	for {
		select {
		case err := <-exitErrCh:
			return fmt.Errorf("container %q exited during wakeup probe: %w", containerName, err)
		default:
		}
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("wakeup probe cancelled for %q after %s (%d attempts, last error: %v): %w",
				containerName, time.Since(start), attempts, lastErr, err)
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("wakeup probe for %q never returned 200 within %s (%d attempts, last error: %v)",
				containerName, timeout, attempts, lastErr)
		}

		attempts++
		ok, err := tryOnce(probeCtx, client, url)
		if err != nil {
			lastErr = err
		}
		if ok {
			slog.InfoContext(ctx, "Wakeup probe reached 200",
				slog.String("container", containerName),
				slog.String("url", url),
				slog.Duration("elapsed", time.Since(start)),
				slog.Int("attempts", attempts))
			return nil
		}

		// Sleep instead of busy-loop. The interval bounds the worst-case
		// detection delay; pre-readiness, each attempt also blocks for
		// tens of µs in the kernel waiting for the RST, so the actual
		// per-iteration period is somewhat longer than the sleep alone.
		pollTimer := time.NewTimer(PollInterval)
		select {
		case err := <-exitErrCh:
			pollTimer.Stop()
			return fmt.Errorf("container %q exited during wakeup probe: %w", containerName, err)
		case <-probeCtx.Done():
			pollTimer.Stop()
		case <-pollTimer.C:
		}
	}
}

func pollTimeout(probe *ateworkerpb.WakeupProbe) (time.Duration, error) {
	s := probe.GetTimeoutSeconds()
	if s <= 0 {
		return 0, fmt.Errorf("timeout_seconds must be positive, got %d", s)
	}
	return time.Duration(s) * time.Second, nil
}

func tryOnce(ctx context.Context, client *http.Client, url string) (bool, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return false, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return false, err
	}
	// Drain so the connection can be reused by the keep-alive pool.
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return false, fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	return true, nil
}

// URL builds the probe endpoint URL. Exported so callers and tests can
// validate a probe spec before kicking off a Wait.
func URL(probe *ateworkerpb.WakeupProbe, actorIP string) (string, error) {
	hg := probe.GetHttpGet()
	if hg == nil {
		return "", fmt.Errorf("httpGet is required")
	}
	port := hg.GetPort()
	if port < 1 || port > 65535 {
		return "", fmt.Errorf("invalid port %d", port)
	}
	path := hg.GetPath()
	if path == "" {
		return "", fmt.Errorf("path is required")
	}
	if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	decodedPath, err := url.PathUnescape(path)
	if err != nil {
		return "", fmt.Errorf("invalid path %q: %w", path, err)
	}
	return (&url.URL{
		Scheme:  "http",
		Host:    net.JoinHostPort(actorIP, strconv.Itoa(int(port))),
		Path:    decodedPath,
		RawPath: path,
	}).String(), nil
}
