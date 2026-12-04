//go:build linux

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

package kata

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestWaitForSocketAlreadyPresent(t *testing.T) {
	path := filepath.Join(t.TempDir(), "vfsd.sock")
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	if err := waitForSocket(context.Background(), path, time.Second, nil); err != nil {
		t.Errorf("waitForSocket on an existing path: %v", err)
	}
}

func TestWaitForSocketTimesOut(t *testing.T) {
	path := filepath.Join(t.TempDir(), "never.sock")
	err := waitForSocket(context.Background(), path, 20*time.Millisecond, nil)
	if err == nil {
		t.Fatal("waitForSocket on a socket that never appears = nil, want error")
	}
	if !errors.Is(err, context.Canceled) && err.Error() == "" {
		t.Errorf("unhelpful error: %v", err)
	}
}

func TestWaitForSocketHonoursContext(t *testing.T) {
	path := filepath.Join(t.TempDir(), "never.sock")
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(10 * time.Millisecond)
		cancel()
	}()
	if err := waitForSocket(ctx, path, 5*time.Second, nil); !errors.Is(err, context.Canceled) {
		t.Errorf("waitForSocket after cancel = %v, want context.Canceled", err)
	}
}

func TestWaitForSocketExitsEarlyOnProcessExit(t *testing.T) {
	path := filepath.Join(t.TempDir(), "never.sock")
	exited := make(chan struct{})
	go func() {
		time.Sleep(10 * time.Millisecond)
		close(exited)
	}()
	start := time.Now()
	err := waitForSocket(context.Background(), path, 5*time.Second, exited)
	if !errors.Is(err, errVirtiofsdExited) {
		t.Fatalf("waitForSocket on exited process = %v, want errVirtiofsdExited", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Errorf("waitForSocket took %s, expected fast return on process exit", elapsed)
	}
}

func TestStartVirtiofsdReturnsExitStatusAndLogTail(t *testing.T) {
	dir := t.TempDir()
	bin := filepath.Join(dir, "fake-virtiofsd")
	script := "#!/bin/sh\necho 'failed to bind socket' >&2\nexit 7\n"
	if err := os.WriteFile(bin, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	logFile, err := os.CreateTemp(dir, "virtiofsd-*.log")
	if err != nil {
		t.Fatal(err)
	}
	defer logFile.Close()

	start := time.Now()
	_, err = StartVirtiofsd(context.Background(), VirtiofsdOptions{
		Binary:     bin,
		SocketPath: filepath.Join(dir, "vfsd.sock"),
		SharedDir:  dir,
		Log:        logFile,
	})
	if err == nil {
		t.Fatal("StartVirtiofsd with exiting binary = nil, want error")
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Errorf("StartVirtiofsd took %s, expected immediate exit error", elapsed)
	}
	msg := err.Error()
	if !strings.Contains(msg, "exit status 7") {
		t.Errorf("error %q missing exit status", msg)
	}
	if !strings.Contains(msg, "failed to bind socket") {
		t.Errorf("error %q missing log tail", msg)
	}
}
