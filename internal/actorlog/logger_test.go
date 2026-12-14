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
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"

	"go.opentelemetry.io/otel/trace"

	"go.ate.dev/substrate/internal/ateattr"
	"go.ate.dev/substrate/internal/resources"
)

const (
	testAtespace     = "default"
	testActorName    = "act-1"
	testActorUID     = "uid-1"
	testTemplateNS   = "tmpl-ns"
	testTemplateName = "tmpl-1"
	testContainer    = "ctr-1"
)

var testAttribution = resources.ActorAttribution{
	Ref:              resources.ActorRef{Atespace: testAtespace, Name: testActorName},
	UID:              testActorUID,
	TemplateAtespace: testTemplateNS,
	TemplateName:     testTemplateName,
}

// The registry owns the spellings (pinned by ateattr.TestKeySpellings), so the
// tests read them from there rather than restating them and drifting.
var (
	atespaceLabel      = string(ateattr.AtespaceKey)
	actorNameLabel     = string(ateattr.ActorNameKey)
	actorUIDLabel      = string(ateattr.ActorUIDKey)
	containerNameLabel = string(ateattr.ActorContainerNameKey)
	templateNSLabel    = string(ateattr.TemplateAtespaceKey)
	templateNameLabel  = string(ateattr.TemplateNameKey)
	logPartialKey      = string(ateattr.LogPartialKey)
	logIostreamKey     = string(ateattr.LogIostreamKey)
)

// decodeLine parses the single record written to buf, preserving number literals
// so precision checks are meaningful.
func decodeLine(t *testing.T, buf *bytes.Buffer) map[string]any {
	t.Helper()
	dec := json.NewDecoder(bytes.NewReader(buf.Bytes()))
	dec.UseNumber()
	var m map[string]any
	if err := dec.Decode(&m); err != nil {
		t.Fatalf("failed to parse JSON output: %v", err)
	}
	return m
}

func labelGroup(t *testing.T, al *ActorLogger, m map[string]any) map[string]any {
	t.Helper()
	labelsAny, ok := m[al.labelsKey]
	if !ok {
		t.Fatal("missing labels group")
	}
	labels, ok := labelsAny.(map[string]any)
	if !ok {
		t.Fatalf("labels group is not a map: %T", labelsAny)
	}
	return labels
}

func assertLabels(t *testing.T, labels map[string]any, want map[string]string) {
	t.Helper()
	for k, wv := range want {
		if got := labels[k]; got != wv {
			t.Errorf("label %s = %v, want %q", k, got, wv)
		}
	}
}

// identityLabels is the full set every container record carries.
func identityLabels() map[string]string {
	return map[string]string{
		atespaceLabel:      testAtespace,
		actorNameLabel:     testActorName,
		actorUIDLabel:      testActorUID,
		containerNameLabel: testContainer,
		templateNSLabel:    testTemplateNS,
		templateNameLabel:  testTemplateName,
	}
}

func TestWrapContainerLogs(t *testing.T) {
	var buf bytes.Buffer
	al := NewActorLogger(&buf, false)
	al.WrapContainerLogs(strings.NewReader("Test application log output\n"), testAttribution, testContainer, "")

	m := decodeLine(t, &buf)

	if m["message"] != "Test application log output" {
		t.Errorf("got message = %v, want 'Test application log output'", m["message"])
	}
	if _, ok := m["level"]; ok {
		t.Errorf("level should be absent for plain text logs (no guessing)")
	}

	assertLabels(t, labelGroup(t, al, m), identityLabels())
}

func TestWrapContainerLogs_JSONInput(t *testing.T) {
	// A large 64-bit integer and a pre-existing time field: neither may be
	// rewritten on the way through.
	input := `{"level":"info","msg":"Started container","custom_attr":"value","count":1234567890123456789,"time":"2026-05-16T01:03:37Z"}` + "\n"

	var buf bytes.Buffer
	al := NewActorLogger(&buf, false)
	al.WrapContainerLogs(strings.NewReader(input), testAttribution, testContainer, "")

	m := decodeLine(t, &buf)

	if m["msg"] != "Started container" {
		t.Errorf("got msg = %v, want 'Started container'", m["msg"])
	}
	if m["level"] != "info" {
		t.Errorf("got level = %v, want 'info'", m["level"])
	}
	if m["custom_attr"] != "value" {
		t.Errorf("got custom_attr = %v, want 'value'", m["custom_attr"])
	}
	if m["time"] != "2026-05-16T01:03:37Z" {
		t.Errorf("got time = %v, want '2026-05-16T01:03:37Z' (pre-existing time should be preserved)", m["time"])
	}
	if m["count"] != json.Number("1234567890123456789") {
		t.Errorf("got count = %v, want json.Number('1234567890123456789') (large integer should be preserved exactly)", m["count"])
	}

	assertLabels(t, labelGroup(t, al, m), identityLabels())
}

func TestWrapContainerLogs_TextOnly(t *testing.T) {
	line := `{"level":30,"msg":"App log","time":1715821417000,"` + actorNameLabel + `":"forged",` +
		`"` + logIostreamKey + `":"forged","labels":{"app":"my-app"}}`

	var buf bytes.Buffer
	al := NewActorLogger(&buf, false, WithTextOnly(true))
	al.WrapContainerLogs(strings.NewReader(line+"\n"), testAttribution, testContainer, ateattr.LogIostreamStderr)

	m := decodeLine(t, &buf)
	var keys []string
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	if want := []string{"labels", logIostreamKey, "message", "time"}; !slices.Equal(keys, want) {
		t.Errorf("got keys %v, want %v", keys, want)
	}
	if m["message"] != line {
		t.Errorf("got message = %v, want the line verbatim", m["message"])
	}
	if _, ok := m["time"].(string); !ok {
		t.Errorf("got time = %v, want the forwarder's RFC 3339 string", m["time"])
	}
	if m[logIostreamKey] != ateattr.LogIostreamStderr {
		t.Errorf("got %s = %v, want stderr", logIostreamKey, m[logIostreamKey])
	}
	labels := labelGroup(t, al, m)
	if len(labels) != len(identityLabels()) {
		t.Errorf("got labels %v, want only the identity labels", labels)
	}
	assertLabels(t, labels, identityLabels())
}

// TestWrapContainerLogs_ActorTraceContextPassthrough covers the only way an actor
// log line can join a trace: the actor emitting the spec fields itself. worker
// cannot supply them, because one forwarder covers a whole stream.
func TestWrapContainerLogs_ActorTraceContextPassthrough(t *testing.T) {
	const (
		traceID = "4bf92f3577b34da6a3ce929d0e0e4736"
		spanID  = "00f067aa0ba902b7"
	)
	input := `{"msg":"handled","` + ateattr.LogTraceIDField + `":"` + traceID + `","` + ateattr.LogSpanIDField + `":"` + spanID + `"}` + "\n"

	var buf bytes.Buffer
	al := NewActorLogger(&buf, false)
	al.WrapContainerLogs(strings.NewReader(input), testAttribution, testContainer, "")

	m := decodeLine(t, &buf)
	if m[ateattr.LogTraceIDField] != traceID {
		t.Errorf("got %s = %v, want %q", ateattr.LogTraceIDField, m[ateattr.LogTraceIDField], traceID)
	}
	if m[ateattr.LogSpanIDField] != spanID {
		t.Errorf("got %s = %v, want %q", ateattr.LogSpanIDField, m[ateattr.LogSpanIDField], spanID)
	}
}

func TestSyncedWriter_Concurrency(t *testing.T) {
	var buf bytes.Buffer
	sw := NewSyncedWriter(&buf)

	const numWorkers = 10
	const writesPerWorker = 100
	const lineLen = 10
	var wg sync.WaitGroup

	wg.Add(numWorkers)
	for i := 0; i < numWorkers; i++ {
		go func() {
			defer wg.Done()
			for j := 0; j < writesPerWorker; j++ {
				if _, err := sw.Write([]byte(strings.Repeat("a", lineLen) + "\n")); err != nil {
					t.Errorf("write failed: %v", err)
				}
			}
		}()
	}
	wg.Wait()

	lines := strings.Split(strings.TrimSuffix(buf.String(), "\n"), "\n")
	if len(lines) != numWorkers*writesPerWorker {
		t.Errorf("got %d lines, want %d", len(lines), numWorkers*writesPerWorker)
	}
	for i, line := range lines {
		if len(line) != lineLen {
			t.Errorf("line %d has length %d, want %d (interleaved write detected?): %q", i, len(line), lineLen, line)
		}
	}
}

func TestWrapContainerLogs_MergeLabels(t *testing.T) {
	input := `{"level":"info","msg":"App log","labels":{"app":"my-app","version":"v1"}}` + "\n"

	var buf bytes.Buffer
	al := NewActorLogger(&buf, false)
	al.WrapContainerLogs(strings.NewReader(input), testAttribution, testContainer, "")

	labels := labelGroup(t, al, decodeLine(t, &buf))

	want := identityLabels()
	want["app"] = "my-app"
	want["version"] = "v1"
	assertLabels(t, labels, want)
}

// TestWrapContainerLogs_ReservedNamespace pins that an actor cannot write into
// substrate's namespace: not the identity labels it would be forging, and not any
// other ate.* key that would read as platform-issued attribution downstream.
func TestWrapContainerLogs_ReservedNamespace(t *testing.T) {
	input := `{"level":"info","msg":"App log","` + actorNameLabel + `":"top-level-forgery","ate.tenant":"forged",` +
		`"` + logPartialKey + `":true,"partial":true,` +
		`"labels":{"` + actorNameLabel + `":"malicious-name","` + actorUIDLabel + `":"malicious-uid","ate.tenant":"forged","app":"my-app"}}` + "\n"

	var buf bytes.Buffer
	al := NewActorLogger(&buf, false)
	al.WrapContainerLogs(strings.NewReader(input), testAttribution, testContainer, "")

	m := decodeLine(t, &buf)
	for _, k := range []string{actorNameLabel, "ate.tenant", logPartialKey} {
		if v, ok := m[k]; ok {
			t.Errorf("reserved top-level key %s survived with value %v", k, v)
		}
	}
	if m["partial"] != true {
		t.Errorf("actor field partial = %v, want true", m["partial"])
	}

	labels := labelGroup(t, al, m)
	if _, ok := labels["ate.tenant"]; ok {
		t.Error("unrecognized reserved label ate.tenant survived; it reads as platform-issued")
	}
	want := identityLabels()
	want["app"] = "my-app"
	assertLabels(t, labels, want)
}

// TestWrapContainerLogs_ForeignLabelGroup covers the label group this logger does
// not write. An actor can set either spelling, and the unwritten one is not inert:
// off GCE a forged logging.googleapis.com/labels is the very key Cloud Logging
// promotes into LogEntry.labels, so leaving it alone would let the actor outrank
// substrate's own attribution, and let it match another actor's kubectl ate logs
// stream. Both spellings fold into one sanitized group.
func TestWrapContainerLogs_ForeignLabelGroup(t *testing.T) {
	tests := []struct {
		name    string
		onGCE   bool
		foreign string
	}{
		{name: "on GCE the plain group is the foreign one", onGCE: true, foreign: labelsKeyPlain},
		{name: "off GCE the Cloud Logging group is the foreign one", onGCE: false, foreign: labelsKeyGCE},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			input := `{"msg":"App log","` + tt.foreign + `":{"` + actorNameLabel + `":"forged-name",` +
				`"ate.tenant":"forged","app":"my-app"}}` + "\n"

			var buf bytes.Buffer
			al := NewActorLogger(&buf, tt.onGCE)
			al.WrapContainerLogs(strings.NewReader(input), testAttribution, testContainer, "")

			m := decodeLine(t, &buf)
			if _, ok := m[tt.foreign]; ok {
				t.Errorf("foreign label group %q survived: %v", tt.foreign, m[tt.foreign])
			}

			labels := labelGroup(t, al, m)
			if _, ok := labels["ate.tenant"]; ok {
				t.Error("reserved label ate.tenant survived the fold")
			}
			want := identityLabels()
			want["app"] = "my-app"
			assertLabels(t, labels, want)
			if len(labels) != len(want) {
				t.Errorf("got %d labels, want %d: %v", len(labels), len(want), labels)
			}
		})
	}
}

// TestWrapContainerLogs_NonStringLabelValue guards the GKE label contract: one
// non-string value under logging.googleapis.com/labels costs the whole record its
// labels, so actor-supplied values are stringified rather than forwarded as-is.
func TestWrapContainerLogs_NonStringLabelValue(t *testing.T) {
	input := `{"msg":"App log","labels":{"replicas":3,"enabled":true,"nested":{"a":1},"empty":null}}` + "\n"

	var buf bytes.Buffer
	al := NewActorLogger(&buf, false)
	al.WrapContainerLogs(strings.NewReader(input), testAttribution, testContainer, "")

	labels := labelGroup(t, al, decodeLine(t, &buf))
	for k, v := range labels {
		if _, ok := v.(string); !ok {
			t.Errorf("label %s = %v (%T), want a string", k, v, v)
		}
	}
	assertLabels(t, labels, map[string]string{
		"replicas": "3",
		"enabled":  "true",
		"nested":   `{"a":1}`,
		"empty":    "",
	})
}

func TestWrapContainerLogs_JSONNull(t *testing.T) {
	var buf bytes.Buffer
	al := NewActorLogger(&buf, false)
	al.WrapContainerLogs(strings.NewReader("null\n"), testAttribution, testContainer, "")

	m := decodeLine(t, &buf)
	if m["message"] != "null" {
		t.Errorf("got message = %v, want 'null'", m["message"])
	}
	assertLabels(t, labelGroup(t, al, m), identityLabels())
}

func TestWrapContainerLogs_TrailingGarbage(t *testing.T) {
	const line = `{"count": 1} garbage`

	var buf bytes.Buffer
	al := NewActorLogger(&buf, false)
	al.WrapContainerLogs(strings.NewReader(line+"\n"), testAttribution, testContainer, "")

	m := decodeLine(t, &buf)
	if m["message"] != line {
		t.Errorf("got message = %v, want %q", m["message"], line)
	}
	assertLabels(t, labelGroup(t, al, m), identityLabels())
}

func TestWrapContainerLogs_LongLines(t *testing.T) {
	const lineLimit = 32 << 10
	long := func(n int) string { return strings.Repeat("a", n) }
	longJSON := `{"msg":"` + long(lineLimit) + `"}`
	cappedMessage := long(lineLimit - len(`{"msg":""}`))
	cappedJSON := `{"msg":"` + cappedMessage + `"}`

	type testCase struct {
		name  string
		input string
		want  []string
		field string
		more  []int // indexes of non-final chunks
	}
	tests := []testCase{
		{
			name:  "exactly the cap with a newline is one record",
			input: long(lineLimit) + "\n",
			want:  []string{long(lineLimit)},
		},
		{
			name:  "JSON at the cap with a newline stays structured",
			input: cappedJSON + "\n",
			want:  []string{cappedMessage},
			field: "msg",
		},
		{
			name:  "JSON at the cap ending at EOF stays structured",
			input: cappedJSON,
			want:  []string{cappedMessage},
			field: "msg",
		},
		{
			name:  "one byte over the cap splits",
			input: long(lineLimit+1) + "\n",
			want:  []string{long(lineLimit), "a"},
			more:  []int{0},
		},
		{
			name:  "newline-free stream ending at EOF",
			input: long(2*lineLimit + 10),
			want:  []string{long(lineLimit), long(lineLimit), long(10)},
			more:  []int{0, 1},
		},
		{
			name:  "final chunk at the cap ends the line",
			input: long(lineLimit) + cappedJSON + "\n",
			want:  []string{long(lineLimit), cappedJSON},
			more:  []int{0},
		},
		{
			name:  "short lines around a long one are untouched",
			input: "before\n" + long(lineLimit+5) + "\nafter\n",
			want:  []string{"before", long(lineLimit), long(5), "after"},
			more:  []int{1},
		},
		{
			name:  "oversized JSON is logged as text chunks",
			input: longJSON + "\n",
			want:  []string{longJSON[:lineLimit], longJSON[lineLimit:]},
			more:  []int{0},
		},
	}
	for _, text := range []string{"é", "界", "😀"} {
		for offset := 1; offset < len(text); offset++ {
			prefix := long(lineLimit - offset)
			tests = append(tests, testCase{
				name:  fmt.Sprintf("UTF-8 boundary %s byte %d", text, offset),
				input: prefix + text + "\nafter\n",
				want:  []string{prefix, text, "after"},
				more:  []int{0},
			})
		}
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.field == "" {
				tt.field = "message"
			}
			var buf bytes.Buffer
			al := NewActorLogger(&buf, false)
			al.WrapContainerLogs(strings.NewReader(tt.input), testAttribution, testContainer, "")

			var got []string
			for i, rec := range bytes.Split(bytes.TrimSuffix(buf.Bytes(), []byte("\n")), []byte("\n")) {
				var m map[string]any
				if err := json.Unmarshal(rec, &m); err != nil {
					t.Fatalf("record is not JSON: %v", err)
				}
				msg, ok := m[tt.field].(string)
				if !ok {
					t.Fatalf("record has no %s: %.100s", tt.field, rec)
				}
				assertLabels(t, labelGroup(t, al, m), identityLabels())
				partial, ok := m[logPartialKey]
				if slices.Contains(tt.more, i) {
					if partial != true {
						t.Errorf("record %d: %s = %v, want true", i, logPartialKey, partial)
					}
				} else if ok {
					t.Errorf("record %d: %s = %v, want field omitted", i, logPartialKey, partial)
				}
				got = append(got, msg)
			}
			if !slices.Equal(got, tt.want) {
				t.Errorf("got %d messages with lengths %v, want %d with lengths %v",
					len(got), lengths(got), len(tt.want), lengths(tt.want))
			}
		})
	}
}

func TestWrapContainerLogs_EmitsBeforeEOF(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r, w := io.Pipe()
		defer r.Close()
		defer w.Close()

		var buf bytes.Buffer
		al := NewActorLogger(&buf, false)
		go al.WrapContainerLogs(r, testAttribution, testContainer, "")

		const half = maxLineBytes / 2
		first := strings.Repeat("a", maxLineBytes)
		second := strings.Repeat("b", maxLineBytes)
		tail := strings.Repeat("c", half)
		for i, step := range []struct{ write, want string }{
			{first + second[:half], first},
			{second[half:] + tail, second},
			{"", tail}, // Close the pipe to flush the tail.
		} {
			if step.write == "" {
				if err := w.Close(); err != nil {
					t.Fatal(err)
				}
			} else if _, err := io.WriteString(w, step.write); err != nil {
				t.Fatalf("write log line: %v", err)
			}
			synctest.Wait()

			var m map[string]any
			if err := json.Unmarshal(buf.Bytes(), &m); err != nil {
				t.Fatalf("step %d: want exactly one JSON record: %v", i, err)
			}
			buf.Reset()
			if m["message"] != step.want {
				t.Errorf("step %d: message differs from %d copies of %q", i, len(step.want), step.want[0])
			}
			if partial, ok := m[logPartialKey]; step.write != "" {
				if partial != true {
					t.Errorf("step %d: %s = %v, want true", i, logPartialKey, partial)
				}
			} else if ok {
				t.Errorf("at EOF: %s = %v, want field omitted", logPartialKey, partial)
			}
		}
	})
}

func TestWrapContainerLogs_IOStream(t *testing.T) {
	input := "plain text\n" + `{"msg":"structured log","` + logIostreamKey + `":"application"}` + "\n" +
		strings.Repeat("a", maxLineBytes+1) + "\n"
	for _, tt := range []struct {
		name   string
		stream string
		want   string
	}{
		{name: "stdout", stream: ateattr.LogIostreamStdout, want: "stdout"},
		{name: "stderr", stream: ateattr.LogIostreamStderr, want: "stderr"},
		{name: "combined"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var buf bytes.Buffer
			al := NewActorLogger(&buf, false)
			al.WrapContainerLogs(strings.NewReader(input), testAttribution, testContainer, tt.stream)

			records := bytes.Split(bytes.TrimSuffix(buf.Bytes(), []byte("\n")), []byte("\n"))
			if len(records) != 4 {
				t.Fatalf("got %d records, want 4", len(records))
			}
			for i, rec := range records {
				var m map[string]any
				if err := json.Unmarshal(rec, &m); err != nil {
					t.Fatalf("decode record %d: %v", i, err)
				}
				got, ok := m[logIostreamKey]
				if tt.want == "" {
					if ok {
						t.Errorf("record %d: %s = %v, want absent", i, logIostreamKey, got)
					}
				} else if got != tt.want {
					t.Errorf("record %d: %s = %v, want %q", i, logIostreamKey, got, tt.want)
				}
				assertLabels(t, labelGroup(t, al, m), identityLabels())
			}
		})
	}
}

func lengths(ss []string) []int {
	n := make([]int, len(ss))
	for i, s := range ss {
		n[i] = len(s)
	}
	return n
}

func TestEmitLifecycleLog(t *testing.T) {
	const (
		traceID = "4bf92f3577b34da6a3ce929d0e0e4736"
		spanID  = "00f067aa0ba902b7"
		msg     = "Actor restored"
	)

	sampled := trace.SpanContextConfig{
		TraceID:    mustTraceID(t, traceID),
		SpanID:     mustSpanID(t, spanID),
		TraceFlags: trace.FlagsSampled,
	}
	unsampled := sampled
	unsampled.TraceFlags = 0

	tests := []struct {
		name           string
		ctx            context.Context
		wantTraceID    string
		wantSpanID     string
		wantTraceFlags string
	}{
		{
			name: "no span in context",
			ctx:  context.Background(),
		},
		{
			name: "invalid span context contributes nothing",
			ctx:  trace.ContextWithSpanContext(context.Background(), trace.NewSpanContext(trace.SpanContextConfig{})),
		},
		{
			name:           "sampled span",
			ctx:            trace.ContextWithSpanContext(context.Background(), trace.NewSpanContext(sampled)),
			wantTraceID:    traceID,
			wantSpanID:     spanID,
			wantTraceFlags: "01",
		},
		{
			name:           "unsampled span still correlates",
			ctx:            trace.ContextWithSpanContext(context.Background(), trace.NewSpanContext(unsampled)),
			wantTraceID:    traceID,
			wantSpanID:     spanID,
			wantTraceFlags: "00",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var buf bytes.Buffer
			al := NewActorLogger(&buf, false)
			al.EmitLifecycleLog(tt.ctx, msg, testAttribution)

			m := decodeLine(t, &buf)
			if m["message"] != msg {
				t.Errorf("got message = %v, want %q", m["message"], msg)
			}
			if m["time"] == nil {
				t.Error("lifecycle records must carry a timestamp")
			}

			for field, want := range map[string]string{
				ateattr.LogTraceIDField:    tt.wantTraceID,
				ateattr.LogSpanIDField:     tt.wantSpanID,
				ateattr.LogTraceFlagsField: tt.wantTraceFlags,
			} {
				got, present := m[field]
				if want == "" {
					if present {
						t.Errorf("%s = %v, want absent", field, got)
					}
					continue
				}
				if got != want {
					t.Errorf("%s = %v, want %q", field, got, want)
				}
			}

			labels := labelGroup(t, al, m)
			// A lifecycle event is actor-scoped: no container produced it.
			if v, ok := labels[containerNameLabel]; ok {
				t.Errorf("%s = %v, want absent on a lifecycle record", containerNameLabel, v)
			}
			want := identityLabels()
			delete(want, containerNameLabel)
			assertLabels(t, labels, want)
			if len(labels) != len(want) {
				t.Errorf("got %d labels, want %d: %v", len(labels), len(want), labels)
			}
		})
	}
}

func mustTraceID(t *testing.T, s string) trace.TraceID {
	t.Helper()
	id, err := trace.TraceIDFromHex(s)
	if err != nil {
		t.Fatalf("TraceIDFromHex(%q): %v", s, err)
	}
	return id
}

func mustSpanID(t *testing.T, s string) trace.SpanID {
	t.Helper()
	id, err := trace.SpanIDFromHex(s)
	if err != nil {
		t.Fatalf("SpanIDFromHex(%q): %v", s, err)
	}
	return id
}

// TestLabelsKeyFor pins the one place the label group's spelling is chosen: the
// GCE spelling is the key Cloud Logging promotes into LogEntry.labels.
func TestLabelsKeyFor(t *testing.T) {
	if got := labelsKeyFor(false); got != "labels" {
		t.Errorf("labelsKeyFor(false) = %q, want labels", got)
	}
	if got := labelsKeyFor(true); got != "logging.googleapis.com/labels" {
		t.Errorf("labelsKeyFor(true) = %q, want logging.googleapis.com/labels", got)
	}
}
