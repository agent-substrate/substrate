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
	"log/slog"
	"path/filepath"
	"runtime"
	"testing"
	"time"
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

func TestEarlyDetachLoopRecordPass(t *testing.T) {
	start := time.Unix(1_700_000_000, 0)
	type pass struct {
		shortfall bool
		after     time.Duration // since start
		wantLevel slog.Level
	}
	tests := []struct {
		name   string
		passes []pass
	}{
		{
			name: "the first shortfalls in a row warn, then the rest log at debug",
			passes: []pass{
				{shortfall: true, wantLevel: slog.LevelWarn},
				{shortfall: true, after: earlyDetachPeriod, wantLevel: slog.LevelWarn},
				{shortfall: true, after: 2 * earlyDetachPeriod, wantLevel: slog.LevelWarn},
				{shortfall: true, after: 3 * earlyDetachPeriod, wantLevel: slog.LevelDebug},
			},
		},
		{
			name: "past the limit, a shortfall warns once an hour after the last warning",
			passes: []pass{
				{shortfall: true, wantLevel: slog.LevelWarn},
				{shortfall: true, wantLevel: slog.LevelWarn},
				{shortfall: true, wantLevel: slog.LevelWarn},
				{shortfall: true, after: earlyDetachShortfallWarnEvery - time.Second, wantLevel: slog.LevelDebug},
				{shortfall: true, after: earlyDetachShortfallWarnEvery, wantLevel: slog.LevelWarn},
				{shortfall: true, after: earlyDetachShortfallWarnEvery + earlyDetachPeriod, wantLevel: slog.LevelDebug},
			},
		},
		{
			name: "a pass that isn't short logs at debug and starts the count again",
			passes: []pass{
				{shortfall: true, wantLevel: slog.LevelWarn},
				{shortfall: true, wantLevel: slog.LevelWarn},
				{shortfall: true, wantLevel: slog.LevelWarn},
				{wantLevel: slog.LevelDebug},
				{shortfall: true, after: earlyDetachPeriod, wantLevel: slog.LevelWarn},
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			loop := &earlyDetachLoop{}
			for passIndex, pass := range tc.passes {
				if gotLevel := loop.recordPass(pass.shortfall, start.Add(pass.after)); gotLevel != pass.wantLevel {
					t.Errorf("pass %d: recordPass(%v) = %v, want %v", passIndex, pass.shortfall, gotLevel, pass.wantLevel)
				}
			}
		})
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
