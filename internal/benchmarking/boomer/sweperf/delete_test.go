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

package sweperf

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/ateinterceptors"
	"go.ate.dev/substrate/internal/benchmarking/boomer/boomerutil"
	"go.ate.dev/substrate/internal/benchmarking/boomer/dynconfig"
	"go.ate.dev/substrate/internal/benchmarking/boomer/userclass"
	"go.opentelemetry.io/otel"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// withFastDeleteRetry shortens the DeleteActor retry budget and backoff.
func withFastDeleteRetry(t *testing.T, budget time.Duration) {
	t.Helper()
	prevBudget, prevInitial, prevMax := deleteRetryBudget, deleteRetryInitialBackoff, deleteRetryMaxBackoff
	deleteRetryBudget, deleteRetryInitialBackoff, deleteRetryMaxBackoff = budget, 5*time.Millisecond, 20*time.Millisecond
	t.Cleanup(func() {
		deleteRetryBudget, deleteRetryInitialBackoff, deleteRetryMaxBackoff = prevBudget, prevInitial, prevMax
	})
}

// failDeletes makes the first n DeleteActor calls fail with err and returns
// the number of calls made.
func failDeletes(fakeCtrl *fakeControlClient, n int32, err error) *atomic.Int32 {
	var calls atomic.Int32
	fakeCtrl.beforeDelete = func() {
		c := calls.Add(1)
		fakeCtrl.mu.Lock()
		defer fakeCtrl.mu.Unlock()
		if c <= n {
			fakeCtrl.deleteErr = err
		} else {
			fakeCtrl.deleteErr = nil
		}
	}
	return &calls
}

func TestDeleteTreatsNotFoundAsSuccess(t *testing.T) {
	cfg, _, fakeCtrl := newTestConfig(t, http.HandlerFunc(nil))
	fakeCtrl.deleteErr = status.Error(codes.NotFound, "actor not found")
	r := newSweperfRuntime(cfg)
	u := &sweperfUser{cfg: cfg, actorName: "act", userClass: sweperfUserClass}

	before := readStats(t)
	if err := r.deleteWithRetry(context.Background(), u); err != nil {
		t.Fatalf("deleteWithRetry = %v on NotFound, want nil", err)
	}
	if got := recordedSince(t, before, "DeleteActor", "failure"); got.count != 0 {
		t.Errorf("DeleteActor recorded %d failures on NotFound, want 0", got.count)
	}
	if got := r.deleteRetries.Load(); got != 0 {
		t.Errorf("deleteRetries = %d, want 0", got)
	}
}

// trailerDeletes sets the server-elapsed trailer on every DeleteActor, as the
// real server does, so tracedCall would write a <row>_rtt sample.
type trailerDeletes struct{ ateapi.ControlClient }

func (c trailerDeletes) DeleteActor(ctx context.Context, in *ateapi.DeleteActorRequest, opts ...grpc.CallOption) (*ateapi.Actor, error) {
	setTrailer(opts, metadata.Pairs(ateinterceptors.ServerElapsedTrailer, "5000"))
	return c.ControlClient.DeleteActor(ctx, in, opts...)
}

func TestDeleteRetriesRetryableErrors(t *testing.T) {
	for _, code := range []codes.Code{codes.Aborted, codes.Unavailable, codes.DeadlineExceeded} {
		t.Run(code.String(), func(t *testing.T) {
			withFastDeleteRetry(t, time.Minute)
			cfg, _, fakeCtrl := newTestConfig(t, asyncJobHandler())
			calls := failDeletes(fakeCtrl, 3, status.Errorf(code, "try again"))
			cfg.APIStub = trailerDeletes{cfg.APIStub}
			r := newSweperfRuntime(cfg)
			u := &sweperfUser{cfg: cfg, actorName: "act-1", userClass: sweperfUserClass, chunks: []chunk{{0, 5}}}
			r.users.Store(boomerutil.GoroutineID(), u)

			before := readStats(t)
			r.iterate() // the only cycle, then retireUser

			if got := calls.Load(); got != 4 {
				t.Errorf("DeleteActor calls = %d, want 3 failures and 1 success", got)
			}
			// One DeleteActor request per actor; the retries have their own row.
			first := recordedSince(t, before, "DeleteActor", "failure").count
			firstOK := recordedSince(t, before, "DeleteActor", "success").count
			retryFail := recordedSince(t, before, deleteActorRetryMetric, "failure").count
			retryOK := recordedSince(t, before, deleteActorRetryMetric, "success").count
			if got, want := [4]uint64{first, firstOK, retryFail, retryOK}, [4]uint64{1, 0, 2, 1}; got != want {
				t.Errorf("DeleteActor failures/successes, %s failures/successes = %v, want %v", deleteActorRetryMetric, got, want)
			}
			if got, want := [2]int64{r.deleteRetries.Load(), r.deleteFailures.Load()}, [2]int64{3, 0}; got != want {
				t.Errorf("deleteRetries, deleteFailures = %v, want %v", got, want)
			}
			// The first attempt goes through tracedCall and gets an _rtt
			// sample. Retries do not: tracedCall would also send their
			// failures to locust, where they would count against the run.
			if got := recordedSince(t, before, "DeleteActor_rtt", "failure").count; got != 1 {
				t.Errorf("DeleteActor_rtt failures = %d, want 1", got)
			}
			rttFail := recordedSince(t, before, deleteActorRetryMetric+"_rtt", "failure").count
			rttOK := recordedSince(t, before, deleteActorRetryMetric+"_rtt", "success").count
			if rttFail != 0 || rttOK != 0 {
				t.Errorf("%s_rtt = %d failures, %d successes, want none: a retry went through tracedCall", deleteActorRetryMetric, rttFail, rttOK)
			}
		})
	}
}

func TestDeleteGivesUpAfterBudget(t *testing.T) {
	withFastDeleteRetry(t, 50*time.Millisecond)
	cfg, _, fakeCtrl := newTestConfig(t, http.HandlerFunc(nil))
	fakeCtrl.deleteErr = status.Error(codes.Aborted, "another operation is in progress for this actor")
	r := newSweperfRuntime(cfg)
	u := &sweperfUser{cfg: cfg, actorName: "act", userClass: sweperfUserClass}

	before := readStats(t)
	if err := r.deleteWithRetry(context.Background(), u); status.Code(err) != codes.Aborted {
		t.Fatalf("deleteWithRetry = %v, want Aborted once the budget runs out", err)
	}
	if got := r.deleteRetries.Load(); got < 1 {
		t.Errorf("deleteRetries = %d, want at least 1", got)
	}
	if got := r.deleteFailures.Load(); got != 1 {
		t.Errorf("deleteFailures = %d, want 1", got)
	}
	if got := recordedSince(t, before, deleteActorGiveUpMetric, "failure").count; got != 1 {
		t.Errorf("%s failures = %d, want 1", deleteActorGiveUpMetric, got)
	}
}

func TestShutdownRetriesDoNotBlockOtherDeletes(t *testing.T) {
	// The backoff outlasts the test, so the second half of the actors can
	// start only if a slot is released before the backoff.
	withFastDeleteRetry(t, time.Minute)
	deleteRetryInitialBackoff, deleteRetryMaxBackoff = time.Minute, time.Minute
	cfg, _, fakeCtrl := newTestConfig(t, http.HandlerFunc(nil))
	const actors = 2 * shutdownConcurrency
	allTried := make(chan struct{})
	tried := map[string]bool{}
	fakeCtrl.deleteHook = func(name string) error {
		if !tried[name] {
			tried[name] = true
			if len(tried) == actors {
				close(allTried)
			}
		}
		return status.Error(codes.Aborted, "another operation is in progress for this actor")
	}
	r := newSweperfRuntime(cfg)
	for i := range actors {
		r.users.Store(int64(i), &sweperfUser{cfg: cfg, actorName: fmt.Sprintf("act-%d", i), userClass: sweperfUserClass})
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		r.shutdown(ctx)
		close(done)
	}()
	select {
	case <-allTried:
	case <-time.After(10 * time.Second):
		t.Errorf("not every actor got a first DeleteActor: slots are held through the backoff")
	}
	cancel()
	<-done
}

func TestShutdownWaitsForIterationPastInflightWaitCap(t *testing.T) {
	prev := inflightWaitTimeout
	inflightWaitTimeout = 50 * time.Millisecond
	t.Cleanup(func() { inflightWaitTimeout = prev })
	logs := captureLogs(t)

	cfg, _, fakeCtrl := newTestConfig(t, asyncJobHandler())
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	fakeCtrl.beforeDelete = func() {
		once.Do(func() { close(entered) })
		<-release
	}
	unblock := sync.OnceFunc(func() { close(release) })
	t.Cleanup(unblock)
	r := newSweperfRuntime(cfg)
	r.liveActors.Store(1)
	u := &sweperfUser{cfg: cfg, actorName: "act-1", userClass: sweperfUserClass, chunks: []chunk{{0, 5}}}
	go func() {
		r.users.Store(boomerutil.GoroutineID(), u)
		r.iterate()
	}()
	<-entered // retireUser is inside a DeleteActor that outlasts the in-flight cap

	done := make(chan struct{})
	go func() {
		r.shutdown(context.Background())
		close(done)
	}()
	select {
	case <-done:
		t.Fatalf("shutdown returned while an iteration was still deleting its actor")
	case <-time.After(5 * inflightWaitTimeout):
	}
	unblock()
	<-done

	end := onlyLine(t, logs(), "sweperf shutdown finished")
	if end["actors_left"] != 0.0 {
		t.Errorf("shutdown finished with actors_left = %v, want 0", end["actors_left"])
	}
}

func TestDeleteRetrySuccessRecordsTotalWallTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fakeCtrl := &fakeControlClient{}
		failDeletes(fakeCtrl, 2, status.Error(codes.Aborted, "busy"))
		cfg := &userclass.Config{
			APIStub:  trailerDeletes{fakeCtrl},
			Atespace: "benchmark-test",
			Tracer:   otel.Tracer("test-sweperf"),
		}
		r := newSweperfRuntime(cfg)
		u := &sweperfUser{cfg: cfg, actorName: "act-1", userClass: sweperfUserClass}

		before := readStats(t)
		if err := r.deleteWithRetry(context.Background(), u); err != nil {
			t.Fatalf("deleteWithRetry = %v, want nil", err)
		}

		// Two failed attempts sleep 100ms + 200ms = 300ms before the third succeeds.
		wantTotalMs := float64((deleteRetryInitialBackoff + 2*deleteRetryInitialBackoff).Milliseconds())
		gotOK := recordedSince(t, before, deleteActorRetryMetric, "success")
		if gotOK.count != 1 || gotOK.sumMs < wantTotalMs {
			t.Errorf("%s success = %+v, want count=1 and sumMs>=%v", deleteActorRetryMetric, gotOK, wantTotalMs)
		}
		// The failed retry (attempt 2) keeps its per-attempt 5ms server trailer latency.
		gotFail := recordedSince(t, before, deleteActorRetryMetric, "failure")
		if gotFail.count != 1 || gotFail.sumMs != 5 {
			t.Errorf("%s failure = %+v, want count=1 and sumMs=5", deleteActorRetryMetric, gotFail)
		}
	})
}

type funcDeleteClient struct {
	ateapi.ControlClient
	onDelete func(ctx context.Context, name string) error
}

func (c funcDeleteClient) DeleteActor(ctx context.Context, in *ateapi.DeleteActorRequest, _ ...grpc.CallOption) (*ateapi.Actor, error) {
	if err := c.onDelete(ctx, in.GetActor().GetName()); err != nil {
		return nil, err
	}
	return &ateapi.Actor{}, nil
}

func TestShutdownSweepsWhileRetireDeleteRetries(t *testing.T) {
	logs := captureLogs(t)
	synctest.Test(t, func(t *testing.T) {
		retiringRetrying := make(chan struct{})
		releaseRetiring := make(chan struct{})
		boundDeleted := make(chan struct{})
		unblock := sync.OnceFunc(func() { close(releaseRetiring) })
		defer unblock()

		var retiringCalls, boundCalls atomic.Int32
		cfg := &userclass.Config{
			APIStub: funcDeleteClient{
				onDelete: func(_ context.Context, name string) error {
					switch name {
					case "retiring":
						if retiringCalls.Add(1) == 1 {
							return status.Error(codes.Aborted, "busy")
						}
						close(retiringRetrying)
						<-releaseRetiring
						return nil
					case "bound":
						if boundCalls.Add(1) == 1 {
							close(boundDeleted)
						}
						return nil
					default:
						return fmt.Errorf("unexpected actor %q", name)
					}
				},
			},
			Atespace: "benchmark-test",
			Dyn:      dynconfig.Static(knobs{}),
			Tracer:   otel.Tracer("test-sweperf"),
		}
		r := newSweperfRuntime(cfg)
		r.liveActors.Store(2)

		// Pre-completed session so iterate goes straight to retireUser without HTTP.
		retiring := &sweperfUser{cfg: cfg, actorName: "retiring", userClass: sweperfUserClass, chunks: []chunk{{0, 5}}, cycleIndex: 1}
		bound := &sweperfUser{cfg: cfg, actorName: "bound", userClass: sweperfUserClass, chunks: []chunk{{0, 5}}}
		r.users.Store(int64(999999), bound)

		go func() {
			r.users.Store(boomerutil.GoroutineID(), retiring)
			r.iterate()
		}()
		<-retiringRetrying

		shutdownStart := time.Now()
		shutdownDone := make(chan struct{})
		go func() {
			r.shutdown(context.Background())
			close(shutdownDone)
		}()
		synctest.Wait()

		select {
		case <-boundDeleted:
		default:
			t.Fatal("sweep did not start while retiring delete was still retrying")
		}
		if d := time.Since(shutdownStart); d >= inflightWaitTimeout {
			t.Errorf("sweep waited %v (>= inflightWaitTimeout %v)", d, inflightWaitTimeout)
		}
		select {
		case <-shutdownDone:
			t.Fatal("shutdown returned while retiring delete was still retrying")
		default:
		}

		unblock()
		<-shutdownDone

		if got := boundCalls.Load(); got != 1 {
			t.Errorf("bound DeleteActor calls = %d, want 1", got)
		}
		if got := retiringCalls.Load(); got != 2 {
			t.Errorf("retiring DeleteActor calls = %d, want 2", got)
		}
		end := onlyLine(t, logs(), "sweperf shutdown finished")
		if end["actors_left"] != 0.0 {
			t.Errorf("shutdown finished with actors_left = %v, want 0", end["actors_left"])
		}
	})
}
