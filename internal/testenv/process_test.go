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

package testenv

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/signal"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/util/wait"
)

const helperArgPrefix = "--substrate-testenv-helper="

func TestTailBuffer(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		max    int
		writes []string
		want   string
	}{
		{
			name:   "fits within limit",
			max:    5,
			writes: []string{"he", "llo"},
			want:   "hello",
		},
		{
			name:   "partial overflow keeps tail",
			max:    5,
			writes: []string{"abc", "defg"},
			want:   "... (truncated 2 bytes)\ncdefg",
		},
		{
			name:   "repeated overflows accumulate dropped count",
			max:    4,
			writes: []string{"ab", "cde", "fgh"},
			want:   "... (truncated 4 bytes)\nefgh",
		},
		{
			name:   "write of exact max replaces prior bytes",
			max:    4,
			writes: []string{"ab", "cdef"},
			want:   "... (truncated 2 bytes)\ncdef",
		},
		{
			name:   "single write larger than max keeps tail",
			max:    4,
			writes: []string{"ab", "cdefgh"},
			want:   "... (truncated 4 bytes)\nefgh",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			buf := &tailBuffer{max: tc.max}
			for _, w := range tc.writes {
				n, err := buf.Write([]byte(w))
				if err != nil || n != len(w) {
					t.Fatalf("Write(%q) = (%d, %v), want (%d, nil)", w, n, err, len(w))
				}
			}
			if got := buf.String(); got != tc.want {
				t.Fatalf("String() = %q, want %q", got, tc.want)
			}
		})
	}
}

func startHelperProcess(t *testing.T) *process {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}
	proc, err := startProcess(exe, "-test.run=^TestHelperProcess$", "--", helperArgPrefix+"wait-term")
	if err != nil {
		t.Fatalf("startProcess: %v", err)
	}
	t.Cleanup(func() { _ = proc.stop() })

	err = wait.PollUntilContextTimeout(t.Context(), 10*time.Millisecond, 10*time.Second, true, func(context.Context) (bool, error) {
		select {
		case <-proc.done:
			return false, proc.exitedError()
		default:
		}
		return strings.Contains(proc.output.String(), "helper ready"), nil
	})
	if err != nil {
		t.Fatalf("helper did not become ready: %v", err)
	}
	return proc
}

func TestProcessWaitHTTPSucceeds(t *testing.T) {
	t.Parallel()
	proc := startHelperProcess(t)

	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if calls.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	if err := proc.waitHTTP(t.Context(), srv.URL, srv.Client(), time.Millisecond, 5*time.Second); err != nil {
		t.Fatalf("waitHTTP: %v", err)
	}
	if calls.Load() < 2 {
		t.Fatalf("calls = %d, want retry after 503", calls.Load())
	}
}

func TestProcessEarlyExitReportsOutput(t *testing.T) {
	t.Parallel()
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}
	notReady := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer notReady.Close()

	proc, err := startProcess(exe, "-test.run=^TestHelperProcess$", "--", helperArgPrefix+"exit")
	if err != nil {
		t.Fatalf("startProcess: %v", err)
	}
	t.Cleanup(func() { _ = proc.stop() })

	err = proc.waitHTTP(t.Context(), notReady.URL, notReady.Client(), 10*time.Millisecond, 5*time.Second)
	if err == nil {
		t.Fatal("waitHTTP succeeded, want early exit error")
	}
	if !errors.Is(err, errProcessExited) {
		t.Errorf("waitHTTP error = %v, want errors.Is(errProcessExited)", err)
	}
	if !strings.Contains(err.Error(), "helper boom") {
		t.Fatalf("waitHTTP error = %q, want output %q", err.Error(), "helper boom")
	}
}

func TestProcessWaitHTTPCanceled(t *testing.T) {
	t.Parallel()
	proc := startHelperProcess(t)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	var calls atomic.Int32
	notReady := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if calls.Add(1) >= 2 {
			cancel()
		}
		http.Error(w, "poststarthook/example failed", http.StatusInternalServerError)
	}))
	defer notReady.Close()

	err := proc.waitHTTP(ctx, notReady.URL, notReady.Client(), time.Millisecond, 5*time.Second)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("waitHTTP error = %v, want context.Canceled", err)
	}
	for _, want := range []string{"HTTP 500", "poststarthook/example failed", "helper ready"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("waitHTTP error = %q, want %q", err.Error(), want)
		}
	}
}

func TestProcessStop(t *testing.T) {
	t.Parallel()
	proc := startHelperProcess(t)

	select {
	case <-proc.done:
		t.Fatal("helper exited before stop was called")
	default:
	}

	if err := proc.stop(); err != nil {
		t.Fatalf("stop: %v", err)
	}
	select {
	case <-proc.done:
	default:
		t.Fatal("helper still running after stop")
	}
	// second stop is a no-op
	if err := proc.stop(); err != nil {
		t.Fatalf("second stop: %v", err)
	}
}

// TestHelperProcess is re-execed by process tests via helperArgPrefix.
func TestHelperProcess(t *testing.T) {
	args := flag.Args()
	if len(args) == 0 {
		return
	}
	mode, ok := strings.CutPrefix(args[0], helperArgPrefix)
	if !ok {
		return
	}
	switch mode {
	case "exit":
		fmt.Fprintln(os.Stderr, "helper boom")
		os.Exit(2)
	case "wait-term":
		sig := make(chan os.Signal, 1)
		signal.Notify(sig, syscall.SIGTERM)
		fmt.Fprintln(os.Stderr, "helper ready")
		<-sig
		os.Exit(0)
	}
}
