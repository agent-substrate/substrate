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
	"errors"
	"net"
	"strings"
	"testing"
	"time"
)

func TestServeTCP(t *testing.T) {
	ln := listenLoopback(t)
	errCh := make(chan error, 1)
	go func() { errCh <- serveTCP(ln, defaultTCPBanner) }()
	t.Cleanup(func() {
		_ = ln.Close()
		if err := <-errCh; err != nil && !errors.Is(err, net.ErrClosed) {
			t.Errorf("serveTCP: %v", err)
		}
	})

	conn, err := net.DialTimeout("tcp", ln.Addr().String(), 2*time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(2 * time.Second))

	r := bufio.NewReader(conn)
	banner, err := r.ReadString('\n')
	if err != nil {
		t.Fatalf("reading banner: %v", err)
	}
	if got := strings.TrimRight(banner, "\r\n"); got != defaultTCPBanner {
		t.Fatalf("banner = %q, want %q", got, defaultTCPBanner)
	}
	if _, err := conn.Write([]byte("hello\n")); err != nil {
		t.Fatalf("write: %v", err)
	}
	reply, err := r.ReadString('\n')
	if err != nil {
		t.Fatalf("reading reply: %v", err)
	}
	if got := strings.TrimRight(reply, "\r\n"); got != "ECHO hello" {
		t.Fatalf("reply = %q, want %q", got, "ECHO hello")
	}
}
