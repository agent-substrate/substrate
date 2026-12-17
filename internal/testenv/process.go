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
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"k8s.io/apimachinery/pkg/util/wait"
)

const (
	stopTimeout    = 10 * time.Second
	maxOutputBytes = 64 * 1024 // diagnostic tail cap for child output
	maxBodyBytes   = 4 * 1024  // diagnostic cap for readiness probe bodies
)

var errProcessExited = errors.New("exited before ready")

type process struct {
	name    string
	cmd     *exec.Cmd
	output  *tailBuffer
	done    chan struct{}
	exitErr error // written once before closing done
}

func startProcess(path string, args ...string) (*process, error) {
	output := &tailBuffer{max: maxOutputBytes}
	cmd := exec.Command(path, args...)
	cmd.Stdout = output
	cmd.Stderr = output
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	p := &process{
		name:   filepath.Base(path),
		cmd:    cmd,
		output: output,
		done:   make(chan struct{}),
	}
	go func() {
		p.exitErr = cmd.Wait()
		close(p.done)
	}()
	return p, nil
}

func (p *process) exitedError() error {
	suffix := formatOutput(p.output.String())
	if p.exitErr != nil {
		return fmt.Errorf("%s %w: %w%s", p.name, errProcessExited, p.exitErr, suffix)
	}
	return fmt.Errorf("%s %w (status 0)%s", p.name, errProcessExited, suffix)
}

func (p *process) waitHTTP(ctx context.Context, url string, client *http.Client, interval, timeout time.Duration) error {
	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	// abort in-flight probes immediately if the child exits
	probeCtx, cancelProbe := context.WithCancel(waitCtx)
	defer cancelProbe()
	go func() {
		select {
		case <-p.done:
			cancelProbe()
		case <-probeCtx.Done():
		}
	}()

	var lastProbe string
	err := wait.PollUntilContextCancel(probeCtx, interval, true, func(ctx context.Context) (bool, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			return false, err
		}
		resp, err := client.Do(req)
		if err != nil {
			// keep the prior probe failure instead of overwriting it with context deadline/cancel
			if lastProbe == "" || waitCtx.Err() == nil {
				lastProbe = err.Error()
			}
			return false, nil
		}
		body, _ := io.ReadAll(io.LimitReader(resp.Body, maxBodyBytes))
		_ = resp.Body.Close()
		if resp.StatusCode == http.StatusOK {
			return true, nil
		}
		lastProbe = fmt.Sprintf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
		return false, nil
	})
	// report child exit ahead of ready/timeout so a crash is never masked
	select {
	case <-p.done:
		return p.exitedError()
	default:
	}
	if err != nil {
		suffix := formatOutput(p.output.String())
		if lastProbe != "" {
			return fmt.Errorf("%s did not become ready at %s (%s): %w%s", p.name, url, lastProbe, waitCtx.Err(), suffix)
		}
		return fmt.Errorf("%s did not become ready at %s: %w%s", p.name, url, waitCtx.Err(), suffix)
	}
	return nil
}

func (p *process) stop() error {
	select {
	case <-p.done:
		return nil
	default:
	}

	if err := p.cmd.Process.Signal(syscall.SIGTERM); err != nil && !errors.Is(err, os.ErrProcessDone) {
		return err
	}
	select {
	case <-p.done:
		return nil
	case <-time.After(stopTimeout):
		if err := p.cmd.Process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
			return err
		}
		<-p.done
		return fmt.Errorf("%s did not exit after SIGTERM and was killed", p.name)
	}
}

func formatOutput(s string) string {
	if s == "" {
		return ""
	}
	return "\n" + s
}

// tailBuffer keeps the last max bytes written without blocking or returning
// short writes. Keeping the tail preserves fatal startup errors after verbose
// flag dumps at process start.
type tailBuffer struct {
	mu      sync.Mutex
	buf     []byte
	max     int // must be >= 0
	dropped int
}

func (b *tailBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(p) >= b.max {
		b.dropped += len(b.buf) + len(p) - b.max
		b.buf = slices.Clone(p[len(p)-b.max:])
		return len(p), nil
	}
	overflow := len(b.buf) + len(p) - b.max
	if overflow > 0 {
		copy(b.buf, b.buf[overflow:])
		b.buf = b.buf[:len(b.buf)-overflow]
		b.dropped += overflow
	}
	b.buf = append(b.buf, p...)
	return len(p), nil
}

func (b *tailBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.dropped > 0 {
		return fmt.Sprintf("... (truncated %d bytes)\n%s", b.dropped, string(b.buf))
	}
	return string(b.buf)
}
