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
	"testing"
	"time"

	"go.ate.dev/substrate/cmd/atelet/internal/snapshottracker"
)

func TestBytesOverLowWatermark(t *testing.T) {
	tests := []struct {
		name                  string
		totalBytes, usedBytes int64
		wantBytes             int64
	}{
		{name: "at the high mark frees nothing", totalBytes: 1000, usedBytes: 800},
		{name: "over the high mark frees down to the low mark", totalBytes: 1000, usedBytes: 820, wantBytes: 70},
		{name: "a full disk frees down to the low mark", totalBytes: 1000, usedBytes: 1000, wantBytes: 250},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if gotBytes := bytesOverLowWatermark(tc.totalBytes, tc.usedBytes, 80, 75); gotBytes != tc.wantBytes {
				t.Errorf("bytesOverLowWatermark(%d, %d, 80, 75) = %d, want %d", tc.totalBytes, tc.usedBytes, gotBytes, tc.wantBytes)
			}
		})
	}
}

func TestLocalSnapshotGCShouldWarn(t *testing.T) {
	lastWarning := time.Unix(1_700_000_000, 0)
	tests := []struct {
		name                  string
		consecutiveShortfalls int
		sinceLastWarning      time.Duration
		want                  bool
	}{
		{name: "first shortfall", consecutiveShortfalls: 1, sinceLastWarning: localSnapshotGCPeriod, want: true},
		{name: "at the shortfall limit", consecutiveShortfalls: localSnapshotShortfallLimit, sinceLastWarning: localSnapshotGCPeriod, want: true},
		{name: "past the limit, quiet", consecutiveShortfalls: localSnapshotShortfallLimit + 1, sinceLastWarning: localSnapshotGCPeriod},
		{name: "past the limit, just before the hourly warning", consecutiveShortfalls: localSnapshotShortfallLimit + 1, sinceLastWarning: localSnapshotShortfallWarnEvery - time.Second},
		{name: "past the limit, hourly warning due", consecutiveShortfalls: localSnapshotShortfallLimit + 1, sinceLastWarning: localSnapshotShortfallWarnEvery, want: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			gc := &localSnapshotGC{consecutiveShortfalls: tc.consecutiveShortfalls, lastShortfallWarning: lastWarning}
			if got := gc.shouldWarn(lastWarning.Add(tc.sinceLastWarning)); got != tc.want {
				t.Errorf("shouldWarn = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestIsShortfall(t *testing.T) {
	tests := []struct {
		name   string
		result snapshottracker.FreeLocalResult
		want   bool
	}{
		{name: "covered", result: snapshottracker.FreeLocalResult{DetachingBytes: 100}},
		{name: "short but started new work, as during a burst", result: snapshottracker.FreeLocalResult{DetachingBytes: 60, StartedBytes: 20}},
		{name: "short with nothing new to start", result: snapshottracker.FreeLocalResult{DetachingBytes: 60}, want: true},
		{name: "nothing to free at all", result: snapshottracker.FreeLocalResult{}, want: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := isShortfall(tc.result, 100); got != tc.want {
				t.Errorf("isShortfall(%+v, 100) = %v, want %v", tc.result, got, tc.want)
			}
		})
	}
}
