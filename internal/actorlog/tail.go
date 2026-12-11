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

package actorlog

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"
)

const (
	// maxTailLines is the number of recent log lines retained by a LogTail for
	// startup failure diagnostics.
	maxTailLines = 10

	// maxTailBytes bounds the joined byte length of retained lines so untrusted
	// container output cannot bloat RPC errors or exceed the 4096-byte crash
	// message limit.
	maxTailBytes = 2048

	// tailDrainTimeout bounds how long Lines waits for the container's log pipe
	// to reach EOF after the container process exits. A container that forks a
	// child holding stdout open will not close the pipe on exit.
	tailDrainTimeout = 50 * time.Millisecond
)

// LogTail retains up to maxTailLines recent log lines (bounded to maxTailBytes
// total) from one container log stream while active. Callers must create a
// LogTail with NewLogTail. Call Stop once startup diagnostics are no longer
// needed so later log lines pay no locking or allocation cost.
type LogTail struct {
	stopped  atomic.Bool
	mu       sync.Mutex
	lines    []string
	bytes    int
	done     chan struct{}
	doneOnce sync.Once
}

// NewLogTail returns an active LogTail for WrapContainerLogsWithTail.
func NewLogTail() *LogTail {
	return &LogTail{done: make(chan struct{})}
}

func (t *LogTail) recordBytes(line []byte) {
	if t.stopped.Load() {
		return
	}
	// Cap before converting to string so oversized lines do not allocate a full
	// 32 KiB buffer. Keep utf8.UTFMax extra bytes so a valid multi-byte rune
	// straddling maxTailBytes is not split before UTF-8 validation.
	if len(line) > maxTailBytes+utf8.UTFMax {
		line = line[:maxTailBytes+utf8.UTFMax]
	}
	s := truncateUTF8(strings.ToValidUTF8(string(line), "\ufffd"), maxTailBytes)
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.stopped.Load() {
		return
	}
	t.lines = append(t.lines, s)
	t.bytes += len(s)
	for len(t.lines) > maxTailLines || (len(t.lines) > 1 && t.bytes+len(t.lines)-1 > maxTailBytes) {
		t.bytes -= len(t.lines[0])
		copy(t.lines, t.lines[1:])
		t.lines[len(t.lines)-1] = ""
		t.lines = t.lines[:len(t.lines)-1]
	}
}

func truncateUTF8(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}

func (t *LogTail) markDone() {
	t.doneOnce.Do(func() {
		if t.done != nil {
			close(t.done)
		}
	})
}

// Lines waits briefly for the wrapped stream to reach EOF or for ctx to be
// canceled, then returns a copy of the retained lines. It returns nil once
// Stop has been called.
func (t *LogTail) Lines(ctx context.Context) []string {
	if t.stopped.Load() {
		return nil
	}
	if t.done != nil {
		select {
		case <-t.done:
		default:
			timer := time.NewTimer(tailDrainTimeout)
			defer timer.Stop()
			select {
			case <-t.done:
			case <-ctx.Done():
			case <-timer.C:
			}
		}
	}

	t.mu.Lock()
	defer t.mu.Unlock()
	if t.stopped.Load() || len(t.lines) == 0 {
		return nil
	}
	cp := make([]string, len(t.lines))
	copy(cp, t.lines)
	return cp
}

// Stop discards any retained lines, stops recording future lines, and unblocks
// any caller waiting in Lines.
func (t *LogTail) Stop() {
	t.stopped.Store(true)
	t.mu.Lock()
	t.lines = nil
	t.bytes = 0
	t.mu.Unlock()
	t.markDone()
}
