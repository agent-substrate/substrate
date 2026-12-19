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
	"bytes"
	"context"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
	"unicode/utf8"
)

func TestLogTail_Lines(t *testing.T) {
	var many strings.Builder
	for i := 1; i <= maxTailLines+5; i++ {
		fmt.Fprintf(&many, "entry %d\n", i)
	}
	wantEvicted := make([]string, maxTailLines)
	for i := range maxTailLines {
		wantEvicted[i] = fmt.Sprintf("entry %d", i+6)
	}

	longA := strings.Repeat("a", 1200)
	longB := strings.Repeat("b", 1200)
	// Place multi-byte runes straddling maxTailBytes to verify rune-boundary truncation.
	utf8Boundary3 := strings.Repeat("x", maxTailBytes-1)
	utf8Boundary4 := strings.Repeat("y", maxTailBytes-3)

	tests := []struct {
		name  string
		input string
		want  []string
	}{
		{
			name:  "empty stream",
			input: "",
			want:  nil,
		},
		{
			name:  "plain and structured json lines",
			input: "line 1\n{\"message\":\"startup failed\",\"error\":\"missing API_KEY\"}\n{\"code\":500}\nline 4",
			want:  []string{"line 1", `{"message":"startup failed","error":"missing API_KEY"}`, `{"code":500}`, "line 4"},
		},
		{
			name:  "evicts oldest lines beyond maxTailLines",
			input: many.String(),
			want:  wantEvicted,
		},
		{
			name:  "evicts oldest lines beyond maxTailBytes",
			input: longA + "\n" + longB + "\n",
			want:  []string{longB},
		},
		{
			name:  "truncates oversized line on 3-byte UTF-8 boundary",
			input: utf8Boundary3 + "界tail\n",
			want:  []string{utf8Boundary3},
		},
		{
			name:  "truncates oversized line on 4-byte UTF-8 boundary",
			input: utf8Boundary4 + "😀tail\n",
			want:  []string{utf8Boundary4},
		},
		{
			name:  "sanitizes invalid UTF-8 bytes",
			input: "bad\xffutf8\n",
			want:  []string{"bad\ufffdutf8"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			al := NewActorLogger(io.Discard, false)
			tail := NewLogTail()
			al.WrapContainerLogsWithTail(strings.NewReader(tc.input), testAttribution, testContainer, "", tail)

			got := tail.Lines(context.Background())
			if !slices.Equal(got, tc.want) {
				t.Errorf("Lines() = %v, want %v", got, tc.want)
			}
			joined := strings.Join(got, "\n")
			if len(joined) > maxTailBytes {
				t.Errorf("joined length = %d, want <= %d", len(joined), maxTailBytes)
			}
			if !utf8.ValidString(joined) {
				t.Errorf("joined lines contain invalid UTF-8: %q", joined)
			}
		})
	}
}

func TestLogTail_WaitForEOF(t *testing.T) {
	t.Run("drains trailing line on EOF", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r, w := io.Pipe()
			defer r.Close()
			defer w.Close()

			al := NewActorLogger(io.Discard, false)
			tail := NewLogTail()
			go al.WrapContainerLogsWithTail(r, testAttribution, testContainer, "", tail)

			gotCh := make(chan []string, 1)
			go func() {
				gotCh <- tail.Lines(context.Background())
			}()
			synctest.Wait()

			if _, err := io.WriteString(w, "fatal: bad flag"); err != nil {
				t.Fatal(err)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			synctest.Wait()

			got := <-gotCh
			want := []string{"fatal: bad flag"}
			if !slices.Equal(got, want) {
				t.Errorf("Lines() = %v, want %v", got, want)
			}
		})
	})

	t.Run("returns after drain timeout when pipe stays open", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r, w := io.Pipe()
			defer r.Close()
			defer w.Close()

			al := NewActorLogger(io.Discard, false)
			tail := NewLogTail()
			go al.WrapContainerLogsWithTail(r, testAttribution, testContainer, "", tail)

			if _, err := io.WriteString(w, "before child kept stdout open\n"); err != nil {
				t.Fatal(err)
			}
			synctest.Wait()

			start := time.Now()
			got := tail.Lines(context.Background())
			if elapsed := time.Since(start); elapsed != tailDrainTimeout {
				t.Errorf("Lines() waited %v, want %v", elapsed, tailDrainTimeout)
			}
			want := []string{"before child kept stdout open"}
			if !slices.Equal(got, want) {
				t.Errorf("Lines() = %v, want %v", got, want)
			}
			_ = w.Close()
			synctest.Wait()
		})
	})

	t.Run("returns when context is canceled", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r, w := io.Pipe()
			defer r.Close()
			defer w.Close()

			al := NewActorLogger(io.Discard, false)
			tail := NewLogTail()
			go al.WrapContainerLogsWithTail(r, testAttribution, testContainer, "", tail)

			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			start := time.Now()
			_ = tail.Lines(ctx)
			if elapsed := time.Since(start); elapsed != 0 {
				t.Errorf("Lines(canceled) waited %v, want 0", elapsed)
			}
			_ = w.Close()
			synctest.Wait()
		})
	})
}

func TestLogTail_Stop(t *testing.T) {
	t.Run("discards lines and stops recording", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r, w := io.Pipe()
			defer r.Close()
			defer w.Close()

			var out bytes.Buffer
			al := NewActorLogger(NewSyncedWriter(&out), false)
			tail := NewLogTail()
			go al.WrapContainerLogsWithTail(r, testAttribution, testContainer, "", tail)

			if _, err := io.WriteString(w, "during startup\n"); err != nil {
				t.Fatal(err)
			}
			synctest.Wait()

			tail.Stop()
			if _, err := io.WriteString(w, "after startup\n"); err != nil {
				t.Fatal(err)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			synctest.Wait()

			if got := tail.Lines(context.Background()); got != nil {
				t.Errorf("Lines() after Stop = %v, want nil", got)
			}
			if !strings.Contains(out.String(), "after startup") {
				t.Errorf("output missing line logged after Stop: %s", out.String())
			}
		})
	})

	t.Run("unblocks waiting Lines caller immediately", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r, w := io.Pipe()
			defer r.Close()
			defer w.Close()

			al := NewActorLogger(io.Discard, false)
			tail := NewLogTail()
			go al.WrapContainerLogsWithTail(r, testAttribution, testContainer, "", tail)

			start := time.Now()
			doneCh := make(chan []string, 1)
			go func() {
				doneCh <- tail.Lines(context.Background())
			}()
			synctest.Wait()

			tail.Stop()
			synctest.Wait()

			if got := <-doneCh; got != nil {
				t.Errorf("Lines() after concurrent Stop = %v, want nil", got)
			}
			if elapsed := time.Since(start); elapsed != 0 {
				t.Errorf("Lines() waited %v after Stop, want 0", elapsed)
			}
			_ = w.Close()
			synctest.Wait()
		})
	})
}

func TestLogTail_ConcurrentRecordAndStop(t *testing.T) {
	al := NewActorLogger(io.Discard, false)
	const streams = 8
	var wg sync.WaitGroup
	for i := range streams {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			tail := NewLogTail()
			r, w := io.Pipe()
			var readerWG sync.WaitGroup
			readerWG.Add(1)
			go func() {
				defer readerWG.Done()
				al.WrapContainerLogsWithTail(r, testAttribution, fmt.Sprintf("ctr-%d", idx), "", tail)
				_ = r.Close()
			}()
			for j := range 20 {
				_, _ = fmt.Fprintf(w, "ctr-%d-line-%d\n", idx, j)
				if j == 10 {
					tail.Stop()
				}
			}
			_ = w.Close()
			_ = tail.Lines(context.Background())
			readerWG.Wait()
		}(i)
	}
	wg.Wait()
}
