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
	"bytes"
	"context"
	"errors"
	"io/fs"
	"log/slog"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
)

func TestWatermarks(t *testing.T) {
	tests := []struct {
		name        string
		usedBytes   int64 // of 1000
		wantDrained bool
		wantBytes   int64
	}{
		{name: "at the low mark is drained", usedBytes: 750, wantDrained: true},
		{name: "between the marks frees nothing", usedBytes: 780},
		{name: "at the high mark frees nothing", usedBytes: 800},
		{name: "over the high mark frees down to the low mark", usedBytes: 820, wantBytes: 70},
		{name: "a full disk frees down to the low mark", usedBytes: 1000, wantBytes: 250},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			usage := fsUsage{totalBytes: 1000, usedBytes: tc.usedBytes}
			if gotDrained := kubeletDiskMarks.drained(usage); gotDrained != tc.wantDrained {
				t.Errorf("drained(%+v) = %v, want %v", usage, gotDrained, tc.wantDrained)
			}
			if gotBytes := kubeletDiskMarks.bytesToFree(usage); gotBytes != tc.wantBytes {
				t.Errorf("bytesToFree(%+v) = %d, want %d", usage, gotBytes, tc.wantBytes)
			}
		})
	}
}

// fakeSnapshotDisk is a snapshotDisk with fixed answers.
type fakeSnapshotDisk struct {
	usageResult fsUsage
	usageErr    error
	separate    bool
	separateErr error
}

func (disk *fakeSnapshotDisk) usage() (fsUsage, error)   { return disk.usageResult, disk.usageErr }
func (disk *fakeSnapshotDisk) isSeparate() (bool, error) { return disk.separate, disk.separateErr }

// fakeFreer is a durableLocalFreer that records the targets it's asked for.
type fakeFreer struct {
	detachingBytes int64
	err            error
	panics         bool
	// cancel, when set, ends the pass's context during the call, as atelet's
	// shutdown does.
	cancel  context.CancelFunc
	targets []int64
}

func (freer *fakeFreer) FreeDurableLocal(_ context.Context, targetBytes int64) (int64, error) {
	freer.targets = append(freer.targets, targetBytes)
	if freer.panics {
		panic("boom")
	}
	if freer.cancel != nil {
		freer.cancel()
	}
	return freer.detachingBytes, freer.err
}

// captureDebugLogs sends slog's default logger, at every level including
// debug, to a buffer for the rest of the test.
func captureDebugLogs(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return &buf
}

// levelsOf returns the level of each log line whose message contains message.
func levelsOf(logs *bytes.Buffer, message string) []string {
	var levels []string
	for _, line := range strings.Split(logs.String(), "\n") {
		if !strings.Contains(line, message) {
			continue
		}
		for _, field := range strings.Fields(line) {
			if level, ok := strings.CutPrefix(field, "level="); ok {
				levels = append(levels, level)
			}
		}
	}
	return levels
}

// usedPct is a 1000-byte filesystem with pct percent used.
func usedPct(pct int64) fsUsage {
	return fsUsage{totalBytes: 1000, usedBytes: pct * 10}
}

func TestEarlyDetachPassTarget(t *testing.T) {
	tests := []struct {
		name        string
		disk        fakeSnapshotDisk
		wantTargets []int64
	}{
		{name: "kubelet's disk over 80% frees to 75%", disk: fakeSnapshotDisk{usageResult: usedPct(82)}, wantTargets: []int64{70}},
		{name: "kubelet's disk between the marks frees nothing", disk: fakeSnapshotDisk{usageResult: usedPct(78)}},
		{name: "a separate disk under 90% frees nothing", disk: fakeSnapshotDisk{usageResult: usedPct(88), separate: true}},
		{name: "a separate disk over 90% frees to 85%", disk: fakeSnapshotDisk{usageResult: usedPct(92), separate: true}, wantTargets: []int64{70}},
		{name: "a failed disk check uses kubelet's marks", disk: fakeSnapshotDisk{usageResult: usedPct(88), separateErr: errors.New("boom")}, wantTargets: []int64{130}},
		{name: "a missing snapshots directory frees nothing", disk: fakeSnapshotDisk{usageErr: fs.ErrNotExist}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			captureDebugLogs(t)
			freer := &fakeFreer{detachingBytes: 1000}
			newEarlyDetachLoop(freer, &tc.disk).pass(t.Context())
			if !slices.Equal(freer.targets, tc.wantTargets) {
				t.Errorf("FreeDurableLocal targets = %v, want %v", freer.targets, tc.wantTargets)
			}
		})
	}
}

func TestEarlyDetachPassShortfallStreak(t *testing.T) {
	logs := captureDebugLogs(t)
	disk := &fakeSnapshotDisk{usageResult: usedPct(82)}
	freer := &fakeFreer{}
	loop := newEarlyDetachLoop(freer, disk)
	passAt := func(pct int64) {
		disk.usageResult = usedPct(pct)
		loop.pass(t.Context())
	}
	for range earlyDetachWarnFirst + 1 {
		passAt(82)
	}
	// Between the marks the streak goes on, so the next shortfall stays quiet.
	passAt(78)
	passAt(82)
	// Drained, the streak ends, so the next shortfall warns again.
	passAt(70)
	passAt(82)
	// A pass that covers its target ends the streak too.
	freer.detachingBytes = 1000
	passAt(82)
	freer.detachingBytes = 0
	passAt(82)
	got := levelsOf(logs, "can't free enough")
	want := []string{"WARN", "WARN", "WARN", "DEBUG", "DEBUG", "WARN", "WARN"}
	if !slices.Equal(got, want) {
		t.Errorf("shortfall log levels = %v, want %v", got, want)
	}
}

// An error warns even while shortfalls are past their warning limit.
func TestEarlyDetachPassErrorsWarnSeparately(t *testing.T) {
	logs := captureDebugLogs(t)
	freer := &fakeFreer{}
	loop := newEarlyDetachLoop(freer, &fakeSnapshotDisk{usageResult: usedPct(82)})
	for range earlyDetachWarnFirst + 1 {
		loop.pass(t.Context())
	}
	freer.err = errors.New("boom")
	for range earlyDetachWarnFirst + 1 {
		loop.pass(t.Context())
	}
	if got, want := levelsOf(logs, "Freeing durable local snapshots failed"), []string{"WARN", "WARN", "WARN", "DEBUG"}; !slices.Equal(got, want) {
		t.Errorf("error log levels = %v, want %v", got, want)
	}
}

func TestEarlyDetachPassDiskCheckFailureWarnsOnce(t *testing.T) {
	logs := captureDebugLogs(t)
	loop := newEarlyDetachLoop(&fakeFreer{detachingBytes: 1000}, &fakeSnapshotDisk{usageResult: usedPct(82), separateErr: errors.New("boom")})
	for range 3 {
		loop.pass(t.Context())
	}
	if got, want := levelsOf(logs, "Failed to tell whether"), []string{"WARN", "DEBUG", "DEBUG"}; !slices.Equal(got, want) {
		t.Errorf("disk check log levels = %v, want %v", got, want)
	}
}

func TestEarlyDetachPassQuietOnShutdown(t *testing.T) {
	logs := captureDebugLogs(t)
	ctx, cancel := context.WithCancel(t.Context())
	freer := &fakeFreer{err: context.Canceled, cancel: cancel}
	newEarlyDetachLoop(freer, &fakeSnapshotDisk{usageResult: usedPct(82)}).pass(ctx)
	if logs.Len() != 0 {
		t.Errorf("pass logged during shutdown: %s", logs)
	}
}

func TestEarlyDetachPassRecoversFromPanic(t *testing.T) {
	logs := captureDebugLogs(t)
	newEarlyDetachLoop(&fakeFreer{panics: true}, &fakeSnapshotDisk{usageResult: usedPct(82)}).pass(t.Context())
	if got, want := levelsOf(logs, "panicked"), []string{"ERROR"}; !slices.Equal(got, want) {
		t.Errorf("panic log levels = %v, want %v", got, want)
	}
}

func TestIsSeparateDisk(t *testing.T) {
	tests := []struct {
		name                     string
		snapshotsDir, kubeletDir string
		linuxOnly                bool
		want                     bool
		wantErr                  bool
	}{
		{name: "a directory on kubelet's filesystem", snapshotsDir: t.TempDir(), kubeletDir: t.TempDir()},
		{name: "a missing directory", snapshotsDir: filepath.Join(t.TempDir(), "missing"), kubeletDir: t.TempDir(), linuxOnly: true, wantErr: true},
		{name: "a mount root on kubelet's filesystem", snapshotsDir: "/", kubeletDir: "/", linuxOnly: true},
		{name: "a mount root on another filesystem", snapshotsDir: "/proc", kubeletDir: t.TempDir(), linuxOnly: true, want: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if tc.linuxOnly && runtime.GOOS != "linux" {
				t.Skip("isMountRoot reports false off Linux")
			}
			got, err := isSeparateDisk(tc.snapshotsDir, tc.kubeletDir)
			if (err != nil) != tc.wantErr {
				t.Errorf("isSeparateDisk error = %v, want error = %v", err, tc.wantErr)
			}
			if got != tc.want {
				t.Errorf("isSeparateDisk = %v, want %v", got, tc.want)
			}
		})
	}
}
