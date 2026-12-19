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

package main

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"time"

	"go.ate.dev/substrate/cmd/ateworker-gvisor/internal/cgroupstats"
	"go.ate.dev/substrate/internal/actorlock"
	"go.ate.dev/substrate/internal/ateattr"
	"go.ate.dev/substrate/internal/ocispec"
	"go.ate.dev/substrate/internal/proto/ateworkerpb"
	"go.ate.dev/substrate/internal/workerstats"
	"go.ate.dev/substrate/internal/workerstats/workerstatstest"
)

func withUsageRecorder(s *AteWorkerService) *workerstatstest.Recorder {
	e, rec := workerstatstest.NewEmitter()
	s.usage = e
	return rec
}

// hostWithEpoch hosts testActor; running means its initial reading is done.
func hostWithEpoch(s *AteWorkerService, epoch time.Time, running bool) *hostedActor {
	ctx, cancel := context.WithCancel(context.Background())
	h := &hostedActor{attribution: testActor, usage: workerstats.NewActivation(epoch, false), ctx: ctx, cancel: cancel}
	if running {
		h.usage.Initial(nil, nil)
	}
	s.actorsMu.Lock()
	s.actors = map[string]*hostedActor{testActor.UID: h}
	s.actorsMu.Unlock()
	return h
}

func TestSweepStampsEpochAndDiscoveryServesIt(t *testing.T) {
	s := newStatsService(t, healthyCgroup)
	epoch := time.Unix(1700, 0)
	h := hostWithEpoch(s, epoch, true)

	before, err := s.GetActiveWorkloadStats(context.Background(), &ateworkerpb.GetActiveWorkloadStatsRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if got := before.GetSamples()[0]; got.GetSource() != ateworkerpb.StatsSource_STATS_SOURCE_UNSPECIFIED || got.GetEpochUnixNano() != epoch.UnixNano() {
		t.Errorf("before a sweep: source %v epoch %d, want pending with epoch %d", got.GetSource(), got.GetEpochUnixNano(), epoch.UnixNano())
	}

	s.sweepUsage(context.Background())
	after, err := s.GetActiveWorkloadStats(context.Background(), &ateworkerpb.GetActiveWorkloadStatsRequest{})
	if err != nil {
		t.Fatal(err)
	}
	got := after.GetSamples()[0]
	if got != h.usage.Latest() {
		t.Error("discovery read did not serve the swept sample")
	}
	if got.GetEpochUnixNano() != epoch.UnixNano() || got.GetCpuUsageUsec() != healthyCPUUsec {
		t.Errorf("served epoch %d cpu %d, want epoch %d cpu %d", got.GetEpochUnixNano(), got.GetCpuUsageUsec(), epoch.UnixNano(), healthyCPUUsec)
	}
}

func TestGetWorkloadStatsStampsEpoch(t *testing.T) {
	s := newStatsService(t, healthyCgroup)
	epoch := time.Unix(1700, 0)
	hostWithEpoch(s, epoch, true)
	got, err := s.GetWorkloadStats(context.Background(), &ateworkerpb.GetWorkloadStatsRequest{ActorUid: testActor.UID})
	if err != nil {
		t.Fatal(err)
	}
	if got.GetSample().GetEpochUnixNano() != epoch.UnixNano() {
		t.Errorf("epoch = %d, want %d", got.GetSample().GetEpochUnixNano(), epoch.UnixNano())
	}
}

func TestRecordInitialAndFinal(t *testing.T) {
	s := newStatsService(t, healthyCgroup)
	rec := withUsageRecorder(s)
	h := hostWithEpoch(s, time.Now(), false)

	s.recordInitial(context.Background(), h)
	if h.usage.Latest() == nil {
		t.Error("initial sample was not stored for the discovery read")
	}
	s.recordFinal(context.Background(), h)

	want := []string{ateattr.StatsKindInitial, ateattr.StatsKindFinal}
	if len(rec.Kinds()) != 2 || rec.Kinds()[0] != want[0] || rec.Kinds()[1] != want[1] {
		t.Errorf("record kinds = %v, want %v", rec.Kinds(), want)
	}
	for _, src := range rec.Sources() {
		if src != ateattr.StatsSourceCgroup {
			t.Errorf("record source = %q, want measured", src)
		}
	}
}

// TestRecordFinalIfEnded pins that the final record waits for the actor to be
// unhosted, as a teardown does even when a later step fails.
func TestRecordFinalIfEnded(t *testing.T) {
	s := newStatsService(t, healthyCgroup)
	rec := withUsageRecorder(s)
	h := hostWithEpoch(s, time.Now(), true)

	s.recordFinalIfEnded(context.Background(), h)
	if got := rec.Kinds(); len(got) != 0 {
		t.Fatalf("records while hosted = %v, want none", got)
	}
	setHostedActor(s, nil)
	s.recordFinalIfEnded(context.Background(), h)
	if got := rec.Kinds(); len(got) != 1 || got[0] != ateattr.StatsKindFinal {
		t.Errorf("records after unhosting = %v, want one final", got)
	}
}

// TestGracefulShutdownWritesFinal pins that the drain ends each hosted
// activation with a final record, read before its containers are killed.
func TestGracefulShutdownWritesFinal(t *testing.T) {
	s := newStatsService(t, healthyCgroup)
	s.inFlight = actorlock.NewInFlight()
	rec := withUsageRecorder(s)
	h := hostWithEpoch(s, time.Now(), true)
	s.actorsMu.Lock()
	h.session = &workloadSession{}
	s.actorsMu.Unlock()

	s.gracefulShutdown(context.Background())
	if got := rec.Kinds(); len(got) != 1 || got[0] != ateattr.StatsKindFinal {
		t.Fatalf("records = %v, want one final", got)
	}
	if got := rec.Sources(); got[0] != ateattr.StatsSourceCgroup {
		t.Errorf("final record source = %q, want measured", got[0])
	}
}

// TestRecordFinalAfterSandboxGone pins that a final read that finds the cgroup
// gone falls back to the latest sample, and to a pending record when there is
// none.
func TestRecordFinalAfterSandboxGone(t *testing.T) {
	s := newStatsService(t, healthyCgroup)
	rec := withUsageRecorder(s)
	h := hostWithEpoch(s, time.Now(), true)
	s.sweepUsage(context.Background())
	if err := os.RemoveAll(filepath.Join(s.cgroupRoot, ocispec.GVisorCgroupLeaf(testActor.UID, sandboxCgroupContainer))); err != nil {
		t.Fatal(err)
	}
	s.readFinal(context.Background(), h)
	s.recordFinal(context.Background(), h)

	fresh := hostWithEpoch(s, time.Now(), true)
	s.readFinal(context.Background(), fresh)
	s.recordFinal(context.Background(), fresh)

	var finals []string
	for i, kind := range rec.Kinds() {
		if kind == ateattr.StatsKindFinal {
			finals = append(finals, rec.Sources()[i])
		}
	}
	if want := []string{ateattr.StatsSourceCgroup, ateattr.StatsSourceUnspecified}; !slices.Equal(finals, want) {
		t.Errorf("final record sources = %v, want %v", finals, want)
	}
}

// TestReadFinalWritesNothingUntilRecorded pins the checkpoint's order: the
// reading taken before the snapshot writes no record on its own, and the final
// record, written once the checkpoint succeeds, carries that reading.
func TestReadFinalWritesNothingUntilRecorded(t *testing.T) {
	s := newStatsService(t, healthyCgroup)
	rec := withUsageRecorder(s)
	h := hostWithEpoch(s, time.Now(), true)

	s.readFinal(context.Background(), h)
	if got := rec.Kinds(); len(got) != 0 {
		t.Fatalf("records after the pre-snapshot read = %v, want none", got)
	}
	read := h.usage.Latest()
	if read == nil || read.GetSource() != ateworkerpb.StatsSource_STATS_SOURCE_CGROUP {
		t.Fatalf("pre-snapshot read stored %v, want a measured sample", read)
	}
	if err := os.RemoveAll(filepath.Join(s.cgroupRoot, ocispec.GVisorCgroupLeaf(testActor.UID, sandboxCgroupContainer))); err != nil {
		t.Fatal(err)
	}

	s.recordFinal(context.Background(), h)
	if got := rec.Kinds(); len(got) != 1 || got[0] != ateattr.StatsKindFinal {
		t.Fatalf("records after the checkpoint = %v, want one final", got)
	}
	if got := rec.Sources(); got[0] != ateattr.StatsSourceCgroup {
		t.Errorf("final record source = %q, want the pre-snapshot reading", got[0])
	}
}

// TestSweepWaitsForInitialAndStopsAtFinal pins that the sweep reads no actor
// before its initial reading or after its final record.
func TestSweepWaitsForInitialAndStopsAtFinal(t *testing.T) {
	s := newStatsService(t, healthyCgroup)
	rec := withUsageRecorder(s)
	h := hostWithEpoch(s, time.Now(), false)

	s.sweepUsage(context.Background())
	s.recordInitial(context.Background(), h)
	s.sweepUsage(context.Background())
	s.recordFinal(context.Background(), h)
	s.sweepUsage(context.Background())
	want := []string{ateattr.StatsKindInitial, ateattr.StatsKindPeriodic, ateattr.StatsKindFinal}
	if got := rec.Kinds(); !slices.Equal(got, want) {
		t.Errorf("records = %v, want %v", got, want)
	}
}

// TestGetWorkloadStatsStoresItsSample pins that the keyed read, which advances
// the activation's CPU, also updates the sample the cache serves.
func TestGetWorkloadStatsStoresItsSample(t *testing.T) {
	s := newStatsService(t, healthyCgroup)
	h := hostWithEpoch(s, time.Now(), true)
	got, err := s.GetWorkloadStats(context.Background(), &ateworkerpb.GetWorkloadStatsRequest{ActorUid: testActor.UID})
	if err != nil {
		t.Fatal(err)
	}
	if h.usage.Latest() != got.GetSample() {
		t.Error("the keyed read's sample is not the one the cache serves")
	}
}

// TestFrozenLeafReadsAsBefore verifies that readings taken while the
// leaf's reading is frozen repeats the last one.
func TestFrozenLeafReadsAsBefore(t *testing.T) {
	ctx := context.Background()
	s := newStatsService(t, healthyCgroup)
	h := hostWithEpoch(s, time.Now(), true)
	leaf := filepath.Join(s.cgroupRoot, ocispec.GVisorCgroupLeaf(testActor.UID, sandboxCgroupContainer))

	s.readFinal(ctx, h)
	before := h.usage.Latest()
	h.leaf.freezeReading()
	// The snapshot's page cache.
	for _, name := range []string{"memory.current", "memory.peak"} {
		if err := os.WriteFile(filepath.Join(leaf, name), []byte("4309647360\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	s.sweepUsage(ctx)
	frozen := h.usage.Latest()
	if frozen == before {
		t.Fatal("no sample stored while frozen")
	}
	if frozen.GetMemoryCurrentBytes() != before.GetMemoryCurrentBytes() || frozen.GetMemoryPeakBytes() != before.GetMemoryPeakBytes() {
		t.Errorf("sample while frozen: current %d peak %d, want current %d peak %d from before",
			frozen.GetMemoryCurrentBytes(), frozen.GetMemoryPeakBytes(), before.GetMemoryCurrentBytes(), before.GetMemoryPeakBytes())
	}
}

// TestLeafUsagePeakAfterFailure verifies the peak a sandbox leaf reads with
// after a failed checkpoint.
func TestLeafUsagePeakAfterFailure(t *testing.T) {
	// leaf is a sandbox leaf's memory.current and memory.peak.
	// Zero peak leaves memory.peak out (Linux < 5.19)
	type leaf struct{ current, peak uint64 }
	for _, tc := range []struct {
		name string
		// before is the leaf at the reading before the first checkpoint.
		before leaf
		// failed is the leaf when each failed checkpoint thaws it, one
		// checkpoint after the other.
		failed []leaf
		// after is the leaf at each reading after the last checkpoint, and
		// wantPeak is the expected peak reading at that corresponding point.
		after    []leaf
		wantPeak []uint64
	}{
		{
			name:     "the cache raised memory.peak",
			before:   leaf{current: 900, peak: 1000},
			failed:   []leaf{{current: 950, peak: 4110}},
			after:    []leaf{{current: 950, peak: 4110}, {current: 1200, peak: 4110}, {current: 800, peak: 4110}},
			wantPeak: []uint64{1000, 1200, 1200},
		},
		{
			name:     "memory.peak rises past the cache",
			before:   leaf{current: 900, peak: 1000},
			failed:   []leaf{{current: 950, peak: 4110}},
			after:    []leaf{{current: 950, peak: 4110}, {current: 800, peak: 4200}},
			wantPeak: []uint64{1000, 4200},
		},
		{
			name:     "a second failed checkpoint",
			before:   leaf{current: 900, peak: 1000},
			failed:   []leaf{{current: 1100, peak: 4110}, {current: 950, peak: 4110}},
			after:    []leaf{{current: 950, peak: 4110}},
			wantPeak: []uint64{1100},
		},
		{
			name:     "no memory.peak",
			before:   leaf{current: 900},
			failed:   []leaf{{current: 950}},
			after:    []leaf{{current: 950}},
			wantPeak: []uint64{0},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			set := func(l leaf) {
				t.Helper()
				files := map[string]uint64{"memory.current": l.current}
				if l.peak != 0 {
					files["memory.peak"] = l.peak
				}
				for name, v := range files {
					if err := os.WriteFile(filepath.Join(dir, name), []byte(strconv.FormatUint(v, 10)), 0o600); err != nil {
						t.Fatal(err)
					}
				}
			}
			var u leafUsage
			set(tc.before)
			for _, l := range tc.failed {
				if _, err := u.read(dir, cgroupstats.Read); err != nil {
					t.Fatalf("read before the checkpoint: %v", err)
				}
				u.freezeReading()
				set(l)
				u.thawReading()
			}
			for i, l := range tc.after {
				set(l)
				got, err := u.read(dir, cgroupstats.Read)
				if err != nil {
					t.Fatalf("read %d after the checkpoint: %v", i, err)
				}
				if got.MemoryCurrentBytes != l.current || got.MemoryPeakBytes != tc.wantPeak[i] {
					t.Errorf("read %d after the checkpoint: current %d peak %d, want current %d peak %d",
						i, got.MemoryCurrentBytes, got.MemoryPeakBytes, l.current, tc.wantPeak[i])
				}
			}
		})
	}
}

// TestLeafUsageWithoutReading verifies that a leaf with no prior reading
// still reads the real value from the kernel, frozen or just thawed.
func TestLeafUsageWithoutReading(t *testing.T) {
	for _, tc := range []struct {
		name string
		thaw bool
	}{
		{name: "frozen"},
		{name: "thawed", thaw: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			for name, v := range map[string]string{"memory.current": "950", "memory.peak": "4110"} {
				if err := os.WriteFile(filepath.Join(dir, name), []byte(v), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			var u leafUsage
			u.freezeReading()
			if tc.thaw {
				u.thawReading()
			}
			if got, err := u.read(dir, cgroupstats.Read); err != nil || got.MemoryCurrentBytes != 950 || got.MemoryPeakBytes != 4110 {
				t.Errorf("read of a leaf with no prior reading = current %d peak %d, err %v, want current 950 peak 4110",
					got.MemoryCurrentBytes, got.MemoryPeakBytes, err)
			}
		})
	}
}
