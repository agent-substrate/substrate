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

package wakeupprobe

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"go.ate.dev/substrate/internal/proto/ateworkerpb"
)

func TestURL(t *testing.T) {
	tests := []struct {
		name    string
		probe   *ateworkerpb.WakeupProbe
		actorIP string
		want    string
		wantErr bool
	}{
		{
			name:    "missing path",
			probe:   &ateworkerpb.WakeupProbe{HttpGet: &ateworkerpb.HttpGetAction{Port: 8080}},
			actorIP: "169.254.17.2",
			wantErr: true,
		},
		{
			name:    "explicit path",
			probe:   &ateworkerpb.WakeupProbe{HttpGet: &ateworkerpb.HttpGetAction{Path: "/health", Port: 9000}},
			actorIP: "169.254.17.2",
			want:    "http://169.254.17.2:9000/health",
		},
		{
			name:    "path without leading slash is normalized",
			probe:   &ateworkerpb.WakeupProbe{HttpGet: &ateworkerpb.HttpGetAction{Path: "ready", Port: 80}},
			actorIP: "10.0.0.1",
			want:    "http://10.0.0.1:80/ready",
		},
		{
			name:    "escaped path",
			probe:   &ateworkerpb.WakeupProbe{HttpGet: &ateworkerpb.HttpGetAction{Path: "/ready%20now", Port: 80}},
			actorIP: "169.254.17.2",
			want:    "http://169.254.17.2:80/ready%20now",
		},
		{
			name:    "missing httpGet",
			probe:   &ateworkerpb.WakeupProbe{},
			actorIP: "1.2.3.4",
			wantErr: true,
		},
		{
			name:    "port zero",
			probe:   &ateworkerpb.WakeupProbe{HttpGet: &ateworkerpb.HttpGetAction{Port: 0}},
			actorIP: "1.2.3.4",
			wantErr: true,
		},
		{
			name:    "port too large",
			probe:   &ateworkerpb.WakeupProbe{HttpGet: &ateworkerpb.HttpGetAction{Port: 70000}},
			actorIP: "1.2.3.4",
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := URL(tt.probe, tt.actorIP)
			if (err != nil) != tt.wantErr {
				t.Fatalf("err = %v, wantErr = %v", err, tt.wantErr)
			}
			if got != tt.want {
				t.Errorf("URL = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestWait_ReturnsOnFirst200(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/readyz" {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	ip, port := splitHostPort(t, srv.URL)
	probe := &ateworkerpb.WakeupProbe{HttpGet: &ateworkerpb.HttpGetAction{Path: "/readyz", Port: int32(port)}, TimeoutSeconds: 1}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := Wait(ctx, "main", probe, ip, nil); err != nil {
		t.Fatalf("Wait returned error: %v", err)
	}
}

func TestWait_WaitsForServerToBecomeReady(t *testing.T) {
	var ready atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if !ready.Load() {
			http.Error(w, "not yet", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	ip, port := splitHostPort(t, srv.URL)
	probe := &ateworkerpb.WakeupProbe{HttpGet: &ateworkerpb.HttpGetAction{Path: "/readyz", Port: int32(port)}, TimeoutSeconds: 1}

	flipAt := time.Now().Add(50 * time.Millisecond)
	go func() {
		time.Sleep(time.Until(flipAt))
		ready.Store(true)
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	start := time.Now()
	if err := Wait(ctx, "main", probe, ip, nil); err != nil {
		t.Fatalf("Wait returned error: %v", err)
	}
	elapsed := time.Since(start)
	if elapsed < 40*time.Millisecond {
		t.Errorf("Wait returned suspiciously early: %v (server became ready at +50ms)", elapsed)
	}
	if elapsed > 500*time.Millisecond {
		t.Errorf("Wait returned too late: %v (expected ~50ms + poll interval)", elapsed)
	}
}

func TestWait_ContextCancellation(t *testing.T) {
	// Bind a port and immediately close to ensure connect-refused, so the
	// poll loop is exercised but no server ever returns 200.
	port := pickFreePort(t)
	probe := &ateworkerpb.WakeupProbe{HttpGet: &ateworkerpb.HttpGetAction{Path: "/readyz", Port: int32(port)}, TimeoutSeconds: 1}

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(30 * time.Millisecond)
		cancel()
	}()

	err := Wait(ctx, "main", probe, "127.0.0.1", nil)
	if err == nil {
		t.Fatalf("Wait returned nil, expected cancellation error")
	}
}

func TestPollTimeout(t *testing.T) {
	tests := []struct {
		name    string
		probe   *ateworkerpb.WakeupProbe
		want    time.Duration
		wantErr bool
	}{
		{
			name:    "unset is rejected",
			probe:   &ateworkerpb.WakeupProbe{},
			wantErr: true,
		},
		{
			name:  "explicit value is honored",
			probe: &ateworkerpb.WakeupProbe{TimeoutSeconds: 300},
			want:  300 * time.Second,
		},
		{
			name:    "negative is rejected",
			probe:   &ateworkerpb.WakeupProbe{TimeoutSeconds: -1},
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := pollTimeout(tt.probe)
			if (err != nil) != tt.wantErr {
				t.Fatalf("err = %v, wantErr = %v", err, tt.wantErr)
			}
			if got != tt.want {
				t.Errorf("pollTimeout = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestWait_GivesUpAtProbeTimeout(t *testing.T) {
	// Nothing ever binds this port, so the poll loop runs until the
	// probe's own deadline rather than the package default.
	port := pickFreePort(t)
	probe := &ateworkerpb.WakeupProbe{
		HttpGet:        &ateworkerpb.HttpGetAction{Path: "/readyz", Port: int32(port)},
		TimeoutSeconds: 1,
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	start := time.Now()
	err := Wait(ctx, "main", probe, "127.0.0.1", nil)
	if err == nil {
		t.Fatalf("Wait returned nil, expected a timeout error")
	}
	if !strings.Contains(err.Error(), "never returned 200") {
		t.Errorf("Wait error = %v, want a probe-timeout error", err)
	}
	elapsed := time.Since(start)
	if elapsed < time.Second {
		t.Errorf("Wait gave up after %v, before the probe's 1s timeout", elapsed)
	}
	if elapsed > 5*time.Second {
		t.Errorf("Wait took %v; the probe's 1s timeout was not honored", elapsed)
	}
}

func TestWaitAll_SkipsContainersWithoutProbe(t *testing.T) {
	// No server bound, but no probes => should return nil immediately.
	containers := []*ateworkerpb.Container{
		{Name: "a"},
		{Name: "b"},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if err := WaitAll(ctx, containers, "127.0.0.1", nil); err != nil {
		t.Fatalf("WaitAll with no probes returned error: %v", err)
	}
}

// pipeHTTPDialer serves HTTP responses over in-memory net.Pipe connections so
// synctest bubbles can drive Wait deterministically without real sockets or sleeps.
// A status of 0 simulates connection refused.
func pipeHTTPDialer(statusFn func() int) DialFunc {
	return func(context.Context, string, string) (net.Conn, error) {
		code := statusFn()
		if code == 0 {
			return nil, errors.New("connection refused")
		}
		clientConn, serverConn := net.Pipe()
		go func() {
			defer serverConn.Close()
			req, err := http.ReadRequest(bufio.NewReader(serverConn))
			if err != nil {
				return
			}
			_, _ = io.Copy(io.Discard, req.Body)
			_ = req.Body.Close()
			resp := &http.Response{
				StatusCode:    code,
				ProtoMajor:    1,
				ProtoMinor:    1,
				Header:        http.Header{"Connection": []string{"close"}},
				Body:          io.NopCloser(strings.NewReader("")),
				ContentLength: 0,
				Close:         true,
			}
			_ = resp.Write(serverConn)
		}()
		return clientConn, nil
	}
}

func TestWait_ExitWatchDelay(t *testing.T) {
	probe := &ateworkerpb.WakeupProbe{
		HttpGet:        &ateworkerpb.HttpGetAction{Path: "/readyz", Port: 8080},
		TimeoutSeconds: 10,
	}

	t.Run("fast probe skips exit watch", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var ready atomic.Bool
			go func() {
				time.Sleep(50 * time.Millisecond)
				ready.Store(true)
			}()
			dial := pipeHTTPDialer(func() int {
				if ready.Load() {
					return http.StatusOK
				}
				return 0
			})

			var watchCalls atomic.Int32
			waitExit := func(ctx context.Context, _ string) error {
				watchCalls.Add(1)
				<-ctx.Done()
				return ctx.Err()
			}

			if err := Wait(context.Background(), "app", probe, "127.0.0.1", dial, WithExitFunc(waitExit)); err != nil {
				t.Fatalf("Wait returned error: %v", err)
			}
			if got := watchCalls.Load(); got != 0 {
				t.Errorf("waitExit calls = %d, want 0 for fast probe", got)
			}
		})
	})

	t.Run("slow probe starts and cancels exit watch", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var ready atomic.Bool
			started := make(chan struct{})
			var watcherExited atomic.Bool

			go func() {
				<-started
				ready.Store(true)
			}()
			dial := pipeHTTPDialer(func() int {
				if ready.Load() {
					return http.StatusOK
				}
				return http.StatusServiceUnavailable
			})

			waitExit := func(ctx context.Context, _ string) error {
				close(started)
				<-ctx.Done()
				watcherExited.Store(true)
				return ctx.Err()
			}

			if err := Wait(context.Background(), "app", probe, "127.0.0.1", dial, WithExitFunc(waitExit)); err != nil {
				t.Fatalf("Wait returned error: %v", err)
			}
			if !watcherExited.Load() {
				t.Error("Wait returned before exit watcher finished after cancellation")
			}
		})
	})

	t.Run("context canceled before delay skips exit watch", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), ExitWatchDelay/2)
			defer cancel()

			dial := pipeHTTPDialer(func() int { return 0 })
			var watchCalls atomic.Int32
			waitExit := func(ctx context.Context, _ string) error {
				watchCalls.Add(1)
				<-ctx.Done()
				return ctx.Err()
			}

			if err := Wait(ctx, "app", probe, "127.0.0.1", dial, WithExitFunc(waitExit)); err == nil {
				t.Fatal("Wait returned nil, want cancellation error")
			}
			if got := watchCalls.Load(); got != 0 {
				t.Errorf("waitExit calls = %d, want 0 when canceled before delay", got)
			}
		})
	})
}

func TestWait_ContainerExits(t *testing.T) {
	tests := []struct {
		name          string
		hangRequest   bool
		exitAfter     time.Duration
		exitErr       error
		wantElapsed   time.Duration
		wantSubstring string
	}{
		{
			name:          "exits before delay elapses",
			exitAfter:     0,
			exitErr:       fmt.Errorf("exit status 2: flag provided but not defined: -invalid-flag-exit-immediately"),
			wantElapsed:   ExitWatchDelay,
			wantSubstring: `container "counter" exited during wakeup probe: exit status 2: flag provided but not defined`,
		},
		{
			name:          "exits after exit watch starts",
			exitAfter:     150 * time.Millisecond,
			exitErr:       fmt.Errorf("exit status 137"),
			wantElapsed:   ExitWatchDelay + 150*time.Millisecond,
			wantSubstring: `container "counter" exited during wakeup probe: exit status 137`,
		},
		{
			name:          "exits during in-flight request",
			hangRequest:   true,
			exitAfter:     50 * time.Millisecond,
			exitErr:       fmt.Errorf("exit status 137"),
			wantElapsed:   ExitWatchDelay + 50*time.Millisecond,
			wantSubstring: `container "counter" exited during wakeup probe: exit status 137`,
		},
	}

	probe := &ateworkerpb.WakeupProbe{
		HttpGet:        &ateworkerpb.HttpGetAction{Path: "/readyz", Port: 8080},
		TimeoutSeconds: 10,
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				dial := pipeHTTPDialer(func() int { return 0 })
				if tc.hangRequest {
					dial = func(context.Context, string, string) (net.Conn, error) {
						clientConn, serverConn := net.Pipe()
						go func() {
							defer serverConn.Close()
							_, _ = io.Copy(io.Discard, serverConn)
						}()
						return clientConn, nil
					}
				}
				waitExit := func(ctx context.Context, _ string) error {
					if tc.exitAfter > 0 {
						timer := time.NewTimer(tc.exitAfter)
						defer timer.Stop()
						select {
						case <-ctx.Done():
							return ctx.Err()
						case <-timer.C:
						}
					}
					return tc.exitErr
				}

				start := time.Now()
				err := Wait(context.Background(), "counter", probe, "127.0.0.1", dial, WithExitFunc(waitExit))
				elapsed := time.Since(start)

				if err == nil {
					t.Fatal("Wait returned nil, want container exit error")
				}
				if elapsed != tc.wantElapsed {
					t.Errorf("Wait elapsed = %v, want %v", elapsed, tc.wantElapsed)
				}
				if !strings.Contains(err.Error(), tc.wantSubstring) {
					t.Errorf("Wait error = %q, want substring %q", err.Error(), tc.wantSubstring)
				}
			})
		})
	}
}

func TestWaitAll_ContainerExited(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		containers := []*ateworkerpb.Container{
			{
				Name: "crash",
				WakeupProbe: &ateworkerpb.WakeupProbe{
					HttpGet:        &ateworkerpb.HttpGetAction{Path: "/readyz", Port: 8080},
					TimeoutSeconds: 10,
				},
			},
			{
				Name: "slow",
				WakeupProbe: &ateworkerpb.WakeupProbe{
					HttpGet:        &ateworkerpb.HttpGetAction{Path: "/readyz", Port: 8081},
					TimeoutSeconds: 10,
				},
			},
		}

		dial := pipeHTTPDialer(func() int { return 0 })
		waitExit := func(ctx context.Context, containerName string) error {
			if containerName == "crash" {
				return fmt.Errorf("exit status 1")
			}
			<-ctx.Done()
			return ctx.Err()
		}

		start := time.Now()
		err := WaitAll(context.Background(), containers, "127.0.0.1", dial, WithExitFunc(waitExit))
		if err == nil {
			t.Fatal("WaitAll returned nil, want error")
		}
		if elapsed := time.Since(start); elapsed != ExitWatchDelay {
			t.Errorf("WaitAll elapsed = %v, want %v", elapsed, ExitWatchDelay)
		}
		if !strings.Contains(err.Error(), `container "crash" exited during wakeup probe: exit status 1`) {
			t.Errorf("WaitAll error = %q, want container exit error", err.Error())
		}
	})
}

func splitHostPort(t *testing.T, raw string) (string, int) {
	t.Helper()
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatalf("parse url: %v", err)
	}
	host, portStr, err := net.SplitHostPort(u.Host)
	if err != nil {
		t.Fatalf("split host:port: %v", err)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		t.Fatalf("port atoi: %v", err)
	}
	return host, port
}

func pickFreePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	l.Close()
	return port
}
