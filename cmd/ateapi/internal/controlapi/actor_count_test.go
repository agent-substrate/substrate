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

package controlapi

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/internal/ateattr"
	"go.ate.dev/substrate/internal/resources"
)

var countTemplate = resources.ActorTemplateRef{Atespace: "team-a", Name: "coding-agent"}

func newActorCountReader(t *testing.T, c *ActorCounter) *sdkmetric.ManualReader {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	if err := RegisterActorCounts(mp.Meter("ateapi"), c); err != nil {
		t.Fatalf("RegisterActorCounts: %v", err)
	}
	return reader
}

type countSeries struct{ atespace, name, state string }

func actorCountSeries(t *testing.T, m metricdata.Metrics) map[countSeries]int64 {
	t.Helper()
	sum, ok := m.Data.(metricdata.Sum[int64])
	if !ok || sum.IsMonotonic {
		t.Fatalf("%s is %T (monotonic %v), want a non-monotonic Sum", m.Name, m.Data, sum.IsMonotonic)
	}
	got := map[countSeries]int64{}
	for _, dp := range sum.DataPoints {
		atespace, _ := dp.Attributes.Value(ateattr.TemplateAtespaceKey)
		name, _ := dp.Attributes.Value(ateattr.TemplateNameKey)
		state, _ := dp.Attributes.Value(ateattr.ActorStateKey)
		if dp.Attributes.Len() != 3 {
			t.Errorf("%s point has attributes %v, want only the template and the state", m.Name, dp.Attributes.ToSlice())
		}
		got[countSeries{atespace.AsString(), name.AsString(), state.AsString()}] = dp.Value
	}
	return got
}

func singleInt(t *testing.T, m metricdata.Metrics) int64 {
	t.Helper()
	switch d := m.Data.(type) {
	case metricdata.Gauge[int64]:
		if len(d.DataPoints) == 1 {
			return d.DataPoints[0].Value
		}
	case metricdata.Sum[int64]:
		if len(d.DataPoints) == 1 {
			return d.DataPoints[0].Value
		}
	}
	t.Fatalf("%s = %+v, want one point", m.Name, m.Data)
	return 0
}

func TestActorCountMetrics(t *testing.T) {
	const interval = time.Minute
	counts := &store.ActorCounts{Counts: map[store.ActorCountKey]int64{
		{Template: countTemplate, State: ateapi.ActorState_ACTOR_STATE_SUSPENDED}: 40,
		{Template: countTemplate, State: ateapi.ActorState_ACTOR_STATE_RUNNING}:   2,
		{Template: countTemplate, State: ateapi.ActorState_ACTOR_STATE_CRASHED}:   0,
	}}
	tests := []struct {
		name         string
		leading      bool
		sweep        store.ActorCountSweep
		counts       *store.ActorCounts
		countedAgo   time.Duration
		wantReported bool
		wantReady    int64
		wantProgress *int64
		wantCounts   map[countSeries]int64
	}{
		{name: "standby replica reports nothing", leading: false, sweep: store.ActorCountSweep{Done: true}, counts: counts},
		{
			name: "first count running", leading: true, sweep: store.ActorCountSweep{Counted: 500},
			wantReported: true, wantReady: 0, wantProgress: ptr(int64(500)),
		},
		{
			name: "counted", leading: true, sweep: store.ActorCountSweep{Done: true, Counted: 42}, counts: counts,
			wantReported: true, wantReady: 1,
			wantCounts: map[countSeries]int64{
				{"team-a", "coding-agent", ateattr.ActorStateSuspended}: 40,
				{"team-a", "coding-agent", ateattr.ActorStateRunning}:   2,
				{"team-a", "coding-agent", ateattr.ActorStateCrashed}:   0,
			},
		},
		{
			name: "stale counts are not reported", leading: true, sweep: store.ActorCountSweep{Done: true}, counts: counts,
			countedAgo: 3*interval + time.Second, wantReported: true, wantReady: 0,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := NewActorCounter(nil, interval)
			c.leading, c.sweep, c.counts = tt.leading, tt.sweep, tt.counts
			c.countedAt = time.Now().Add(-tt.countedAgo)
			reader := newActorCountReader(t, c)

			ready, ok := collectMetric(t, reader, actorCountingReadyMetric)
			if ok != tt.wantReported {
				t.Fatalf("%s reported = %v, want %v", actorCountingReadyMetric, ok, tt.wantReported)
			}
			if ok {
				if _, isGauge := ready.Data.(metricdata.Gauge[int64]); !isGauge || ready.Unit != "1" {
					t.Errorf("%s is %T with unit %q, want a gauge with unit 1", ready.Name, ready.Data, ready.Unit)
				}
				if got := singleInt(t, ready); got != tt.wantReady {
					t.Errorf("%s = %d, want %d", ready.Name, got, tt.wantReady)
				}
			}

			progress, ok := collectMetric(t, reader, actorCountingProgressMetric)
			if ok != (tt.wantProgress != nil) {
				t.Fatalf("%s reported = %v, want %v", actorCountingProgressMetric, ok, tt.wantProgress != nil)
			}
			if ok {
				if got := singleInt(t, progress); got != *tt.wantProgress || progress.Unit != "{actor}" {
					t.Errorf("%s = %d %s, want %d {actor}", progress.Name, got, progress.Unit, *tt.wantProgress)
				}
			}

			count, ok := collectMetric(t, reader, actorCountMetric)
			if ok != (tt.wantCounts != nil) {
				t.Fatalf("%s reported = %v, want %v", actorCountMetric, ok, tt.wantCounts != nil)
			}
			if ok {
				if count.Unit != "{actor}" {
					t.Errorf("%s unit = %q, want {actor}", count.Name, count.Unit)
				}
				got := actorCountSeries(t, count)
				if fmt.Sprint(got) != fmt.Sprint(tt.wantCounts) {
					t.Errorf("%s = %v, want %v", count.Name, got, tt.wantCounts)
				}
			}
		})
	}
}

func ptr[T any](v T) *T { return &v }

// fakeCountStore plays the store for ActorCounter: a lease the test can end,
// sweep steps in order, and fixed counts.
type fakeCountStore struct {
	mu        sync.Mutex
	leaseErr  error
	endLease  context.CancelFunc
	sweeps    []sweepStep
	sweepCall int
	counts    store.ActorCounts
	// hang makes CountActors wait until its context ends, like a query on a
	// store that stopped answering.
	hang bool
}

type sweepStep struct {
	sweep store.ActorCountSweep
	err   error
}

func (f *fakeCountStore) AcquireLease(ctx context.Context, _ string) (*store.Lease, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.leaseErr != nil {
		return nil, f.leaseErr
	}
	leaseCtx, cancel := context.WithCancel(ctx)
	f.endLease = cancel
	return store.NewLease(leaseCtx, cancel), nil
}

func (f *fakeCountStore) SweepActorCounts(context.Context, int) (store.ActorCountSweep, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	step := f.sweeps[min(f.sweepCall, len(f.sweeps)-1)]
	f.sweepCall++
	return step.sweep, step.err
}

func (f *fakeCountStore) CountActors(ctx context.Context) (store.ActorCounts, error) {
	if f.hang {
		<-ctx.Done()
		return store.ActorCounts{}, ctx.Err()
	}
	return f.counts, nil
}

func (f *fakeCountStore) end() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.endLease()
}

// TestActorCounterLeadership checks a leadership term: the first count goes
// on after older replicas leave, the counts appear once it is done, and they
// are dropped when the lease is lost.
func TestActorCounterLeadership(t *testing.T) {
	key := store.ActorCountKey{Template: countTemplate, State: ateapi.ActorState_ACTOR_STATE_SUSPENDED}
	f := &fakeCountStore{
		sweeps: []sweepStep{
			{err: fmt.Errorf("%w: connected as old from 10.0.0.1", store.ErrActorCountSweepBlocked)},
			{sweep: store.ActorCountSweep{Counted: 1000}},
			{sweep: store.ActorCountSweep{Done: true, Counted: 1500}},
		},
		counts: store.ActorCounts{Counts: map[store.ActorCountKey]int64{key: 1500}},
	}
	c := NewActorCounter(f, time.Hour)
	c.retry = time.Millisecond

	done := make(chan struct{})
	go func() {
		defer close(done)
		c.tryLead(t.Context())
	}()
	deadline := time.Now().Add(10 * time.Second)
	for {
		leading, sweep, counts := c.observe()
		if leading && sweep.Done && counts != nil {
			if counts.Counts[key] != 1500 || sweep.Counted != 1500 {
				t.Errorf("observe = %+v %+v, want 1500 counted and reported", sweep, counts)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("no counts after the first count: leading %v sweep %+v", leading, sweep)
		}
		time.Sleep(time.Millisecond)
	}
	if f.sweepCall != 3 {
		t.Errorf("SweepActorCounts called %d times, want 3", f.sweepCall)
	}

	f.end()
	<-done
	if leading, sweep, counts := c.observe(); leading || counts != nil || sweep.Done {
		t.Errorf("after losing the lease: leading %v sweep %+v counts %v, want nothing", leading, sweep, counts)
	}
}

func TestActorCounterStandby(t *testing.T) {
	f := &fakeCountStore{leaseErr: store.ErrLeaseConflict}
	c := NewActorCounter(f, time.Hour)
	c.tryLead(t.Context())
	if leading, _, _ := c.observe(); leading {
		t.Error("a replica that did not get the lease reports itself leading")
	}
	if f.sweepCall != 0 {
		t.Errorf("a standby replica ran %d sweep steps, want 0", f.sweepCall)
	}
}

func TestNegativeCounts(t *testing.T) {
	other := resources.ActorTemplateRef{Atespace: "team-a", Name: "browser-agent"}
	key := func(t resources.ActorTemplateRef, st ateapi.ActorState) store.ActorCountKey {
		return store.ActorCountKey{Template: t, State: st}
	}
	suspended := ateapi.ActorState_ACTOR_STATE_SUSPENDED
	crashed := ateapi.ActorState_ACTOR_STATE_CRASHED
	tests := []struct {
		name   string
		counts map[store.ActorCountKey]int64
		want   []store.ActorCountKey
	}{
		{name: "none", counts: nil},
		{name: "zeros are fine", counts: map[store.ActorCountKey]int64{key(countTemplate, suspended): 0, key(countTemplate, crashed): 3}},
		{
			name: "every negative group, sorted",
			counts: map[store.ActorCountKey]int64{
				key(countTemplate, suspended): -2,
				key(countTemplate, crashed):   1,
				key(other, crashed):           -1,
			},
			want: []store.ActorCountKey{key(other, crashed), key(countTemplate, suspended)},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := negativeCounts(store.ActorCounts{Counts: tt.counts})
			if !slices.Equal(got, tt.want) {
				t.Errorf("negativeCounts = %v, want %v", got, tt.want)
			}
		})
	}
}

// TestActorCounterCountGivesUp checks that a count on a store that stopped
// answering ends after one interval, so the leader keeps its loop and its
// last counts age out instead of freezing.
func TestActorCounterCountGivesUp(t *testing.T) {
	const interval = 50 * time.Millisecond
	c := NewActorCounter(&fakeCountStore{hang: true}, interval)
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.count(t.Context())
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("count did not give up on a store that stopped answering")
	}
	if _, _, counts := c.observe(); counts != nil {
		t.Errorf("a failed count reported %v", counts)
	}
}
