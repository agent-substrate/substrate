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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/ateinterceptors"
	"go.ate.dev/substrate/internal/atenet"
	"go.ate.dev/substrate/internal/benchmarking/boomer/boomerutil"
	"go.ate.dev/substrate/internal/benchmarking/boomer/dynconfig"
	"go.ate.dev/substrate/internal/benchmarking/boomer/userclass"
	"go.opentelemetry.io/otel"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// statKey identifies one locust_request_duration_milliseconds series.
type statKey struct {
	name   string
	status string
}

// statSample is what that series has observed.
type statSample struct {
	count uint64
	sumMs float64
}

// readStats snapshots every stats row bmetrics has recorded. The registry is
// global to the test binary, so a test reads it twice and compares.
func readStats(t *testing.T) map[statKey]statSample {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
	}
	out := map[statKey]statSample{}
	for _, mf := range families {
		if mf.GetName() != "locust_request_duration_milliseconds" {
			continue
		}
		for _, m := range mf.GetMetric() {
			var key statKey
			for _, lp := range m.GetLabel() {
				switch lp.GetName() {
				case "name":
					key.name = lp.GetValue()
				case "status":
					key.status = lp.GetValue()
				}
			}
			h := m.GetHistogram()
			prev := out[key]
			out[key] = statSample{count: prev.count + h.GetSampleCount(), sumMs: prev.sumMs + h.GetSampleSum()}
		}
	}
	return out
}

// recordedSince returns what one row observed after the given snapshot.
func recordedSince(t *testing.T, before map[statKey]statSample, name, status string) statSample {
	t.Helper()
	key := statKey{name: name, status: status}
	now := readStats(t)[key]
	was := before[key]
	return statSample{count: now.count - was.count, sumMs: now.sumMs - was.sumMs}
}

type fakeControlClient struct {
	ateapi.ControlClient
	mu               sync.Mutex
	calls            []string
	createdTemplates []string
	createSpaceErr   error
	createActorErr   error
	resumeErr        error
	resumeErrs       []error
	suspendErr       error
	deleteErr        error
	suspendReqs      []*ateapi.SuspendActorRequest
	// Make ResumeActor take time and report a smaller server-side elapsed.
	resumeDelay     time.Duration
	resumeElapsedUs string
	// onResume, if set, runs on each ResumeActor call.
	onResume func()
	// beforeDelete, if set, runs at the start of each DeleteActor, outside mu.
	beforeDelete func()
	// deleteHook, if set, picks each DeleteActor's error by actor name,
	// under mu.
	deleteHook func(name string) error
}

func (f *fakeControlClient) CreateAtespace(ctx context.Context, in *ateapi.CreateAtespaceRequest, opts ...grpc.CallOption) (*ateapi.Atespace, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, "CreateAtespace")
	if f.createSpaceErr != nil {
		return nil, f.createSpaceErr
	}
	return &ateapi.Atespace{}, nil
}

func (f *fakeControlClient) CreateActor(ctx context.Context, in *ateapi.CreateActorRequest, opts ...grpc.CallOption) (*ateapi.Actor, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, "CreateActor")
	if in.GetActor().GetActorTemplate() != nil {
		f.createdTemplates = append(f.createdTemplates, in.GetActor().GetActorTemplate().GetName())
	}
	if f.createActorErr != nil {
		return nil, f.createActorErr
	}
	return &ateapi.Actor{}, nil
}

func (f *fakeControlClient) ResumeActor(ctx context.Context, in *ateapi.ResumeActorRequest, opts ...grpc.CallOption) (*ateapi.ResumeActorResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, "ResumeActor")
	if f.onResume != nil {
		f.onResume()
	}
	time.Sleep(f.resumeDelay)
	if f.resumeElapsedUs != "" {
		setTrailer(opts, metadata.Pairs(ateinterceptors.ServerElapsedTrailer, f.resumeElapsedUs))
	}
	if len(f.resumeErrs) > 0 {
		err := f.resumeErrs[0]
		f.resumeErrs = f.resumeErrs[1:]
		if err != nil {
			return nil, err
		}
	}
	if f.resumeErr != nil {
		return nil, f.resumeErr
	}
	return &ateapi.ResumeActorResponse{}, nil
}

// setTrailer fills the metadata that grpc.Trailer asked the call to populate.
func setTrailer(opts []grpc.CallOption, md metadata.MD) {
	for _, o := range opts {
		if to, ok := o.(grpc.TrailerCallOption); ok {
			*to.TrailerAddr = md
		}
	}
}

func (f *fakeControlClient) SuspendActor(ctx context.Context, in *ateapi.SuspendActorRequest, opts ...grpc.CallOption) (*ateapi.SuspendActorResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, "SuspendActor")
	f.suspendReqs = append(f.suspendReqs, in)
	if f.suspendErr != nil {
		return nil, f.suspendErr
	}
	return &ateapi.SuspendActorResponse{}, nil
}

func (f *fakeControlClient) DeleteActor(ctx context.Context, in *ateapi.DeleteActorRequest, opts ...grpc.CallOption) (*ateapi.Actor, error) {
	if f.beforeDelete != nil {
		f.beforeDelete()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, "DeleteActor")
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if f.deleteErr != nil {
		return nil, f.deleteErr
	}
	if f.deleteHook != nil {
		if err := f.deleteHook(in.GetActor().GetName()); err != nil {
			return nil, err
		}
	}
	return &ateapi.Actor{}, nil
}

func (f *fakeControlClient) recordedCalls() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.calls...)
}

func newTestConfig(t *testing.T, handler http.Handler) (*userclass.Config, *httptest.Server, *fakeControlClient) {
	t.Helper()
	ts := httptest.NewServer(handler)
	t.Cleanup(ts.Close)

	fakeCtrl := &fakeControlClient{}
	cfg := &userclass.Config{
		APIStub:    fakeCtrl,
		HTTPClient: ts.Client(),
		RouterURL:  ts.URL,
		Atespace:   "benchmark-test",
		Dyn:        dynconfig.Static(knobs{}),
		Tracer:     otel.Tracer("test-sweperf"),
	}
	return cfg, ts, fakeCtrl
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// newBubbleConfig builds a test Config backed by an in-memory RoundTripper so
// tests can run u.step inside a synctest.Test bubble without network I/O.
func newBubbleConfig(handler http.Handler) (*userclass.Config, *fakeControlClient) {
	fakeCtrl := &fakeControlClient{}
	cfg := &userclass.Config{
		APIStub: fakeCtrl,
		HTTPClient: &http.Client{
			Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				rec := httptest.NewRecorder()
				handler.ServeHTTP(rec, req)
				return rec.Result(), nil
			}),
		},
		RouterURL: "http://router.test",
		Atespace:  "benchmark-test",
		Dyn:       dynconfig.Static(knobs{}),
		Tracer:    otel.Tracer("test-sweperf"),
	}
	return cfg, fakeCtrl
}

func TestActorRoutingHeader(t *testing.T) {
	var mu sync.Mutex
	var gotHeaders []string

	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotHeaders = append(gotHeaders, r.Header.Get(atenet.TargetActorHeader))
		mu.Unlock()

		if r.URL.Path == "/status" {
			json.NewEncoder(w).Encode(statusResponse{Status: "up"})
			return
		}
		exitCode := 0
		json.NewEncoder(w).Encode(executeResponse{Status: "COMPLETED", ExitCode: exitCode})
	})

	cfg, _, _ := newTestConfig(t, handler)
	u := &sweperfUser{cfg: cfg, actorName: "test-actor", userClass: sweperfUserClass}

	if err := u.pollLiveness(context.Background()); err != nil {
		t.Fatalf("pollLiveness: %v", err)
	}
	if _, _, err := u.execute(context.Background(), 1, 0, 5); err != nil {
		t.Fatalf("execute: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(gotHeaders) == 0 {
		t.Fatal("no requests reached the router")
	}
	want := "benchmark-test/test-actor"
	for i, got := range gotHeaders {
		if got != want {
			t.Errorf("request %d: %s = %q, want %q", i, atenet.TargetActorHeader, got, want)
		}
	}
}

func TestGenerateDynamicChunks(t *testing.T) {
	tests := []struct {
		name       string
		totalSteps int
		numCycles  int
		want       []chunk
	}{
		{
			name:       "default 21 steps into 4 cycles",
			totalSteps: 21,
			numCycles:  4,
			want:       []chunk{{0, 6}, {6, 11}, {11, 16}, {16, 21}},
		},
		{
			name:       "single cycle",
			totalSteps: 10,
			numCycles:  1,
			want:       []chunk{{0, 10}},
		},
		{
			name:       "numCycles greater than totalSteps",
			totalSteps: 2,
			numCycles:  5,
			want:       []chunk{{0, 1}, {1, 2}},
		},
		{
			name:       "zero steps",
			totalSteps: 0,
			numCycles:  1,
			want:       []chunk{{0, 0}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := generateDynamicChunks(tt.totalSteps, tt.numCycles)
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("generateDynamicChunks(%d, %d) = %v, want %v", tt.totalSteps, tt.numCycles, got, tt.want)
			}
		})
	}
}

func TestResolveConfig(t *testing.T) {
	t.Run("default fallback values", func(t *testing.T) {
		rt := &sweperfRuntime{
			cfg: &userclass.Config{
				Dyn: dynconfig.Static(knobs{}),
			},
		}
		tmpl, steps, cycles, perTask := rt.resolveConfig()
		if perTask {
			t.Errorf("perTask = true, want false")
		}
		if tmpl != defaultSweperfTemplate {
			t.Errorf("template = %q, want %q", tmpl, defaultSweperfTemplate)
		}
		if steps != defaultSweperfTotalSteps {
			t.Errorf("totalSteps = %d, want %d", steps, defaultSweperfTotalSteps)
		}
		if cycles != defaultSweperfNumCycles {
			t.Errorf("numCycles = %d, want %d", cycles, defaultSweperfNumCycles)
		}
	})

	t.Run("dynamic config overrides", func(t *testing.T) {
		rt := &sweperfRuntime{
			cfg: &userclass.Config{
				Dyn: dynconfig.Static(knobs{
					Template:   "custom-template",
					TotalSteps: 50,
					NumCycles:  5,
				}),
			},
		}
		tmpl, steps, cycles, perTask := rt.resolveConfig()
		if perTask {
			t.Errorf("perTask = true, want false")
		}
		if tmpl != "custom-template" {
			t.Errorf("template = %q, want %q", tmpl, "custom-template")
		}
		if steps != 50 {
			t.Errorf("totalSteps = %d, want 50", steps)
		}
		if cycles != 5 {
			t.Errorf("numCycles = %d, want 5", cycles)
		}
	})

	t.Run("sweperf_tasks supersedes template and total_steps and wraps round-robin", func(t *testing.T) {
		rt := &sweperfRuntime{
			cfg: &userclass.Config{
				Dyn: dynconfig.Static(knobs{
					Template:   "sweperf-ignored",
					TotalSteps: 99,
					Tasks: []taskSpec{
						{Template: "sweperf-django-11099", Steps: 15},
						{Template: "sweperf-sympy-13647", Steps: 33},
					},
					NumCycles: 3,
				}),
			},
		}
		want := []taskSpec{
			{Template: "sweperf-django-11099", Steps: 15},
			{Template: "sweperf-sympy-13647", Steps: 33},
			{Template: "sweperf-django-11099", Steps: 15},
			{Template: "sweperf-sympy-13647", Steps: 33},
		}
		for i, w := range want {
			tmpl, steps, cycles, perTask := rt.resolveConfig()
			if tmpl != w.Template || steps != w.Steps || cycles != 3 || !perTask {
				t.Errorf("call %d = (%q, %d, %d, %v), want (%q, %d, 3, true)",
					i, tmpl, steps, cycles, perTask, w.Template, w.Steps)
			}
		}
	})

	t.Run("single-task sweperf_tasks sets perTask false", func(t *testing.T) {
		rt := &sweperfRuntime{
			cfg: &userclass.Config{
				Dyn: dynconfig.Static(knobs{
					Template:   "sweperf-ignored",
					TotalSteps: 99,
					Tasks:      []taskSpec{{Template: "sweperf-django-11099", Steps: 15}},
				}),
			},
		}
		tmpl, steps, cycles, perTask := rt.resolveConfig()
		if tmpl != "sweperf-django-11099" || steps != 15 || cycles != defaultSweperfNumCycles || perTask {
			t.Errorf("got (%q, %d, %d, %v), want (sweperf-django-11099, 15, %d, false)",
				tmpl, steps, cycles, perTask, defaultSweperfNumCycles)
		}
	})

	t.Run("concurrent resolveConfig distributes evenly", func(t *testing.T) {
		rt := &sweperfRuntime{
			cfg: &userclass.Config{
				Dyn: dynconfig.Static(knobs{
					Tasks: []taskSpec{
						{Template: "sweperf-django-11099", Steps: 15},
						{Template: "sweperf-sympy-13647", Steps: 33},
					},
				}),
			},
		}
		var mu sync.Mutex
		counts := map[string]int{}
		var wg sync.WaitGroup
		for range 4 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for range 5 {
					tmpl, _, _, perTask := rt.resolveConfig()
					if !perTask {
						t.Errorf("perTask = false, want true")
					}
					mu.Lock()
					counts[tmpl]++
					mu.Unlock()
				}
			}()
		}
		wg.Wait()
		for _, tmpl := range []string{"sweperf-django-11099", "sweperf-sympy-13647"} {
			if counts[tmpl] != 10 {
				t.Errorf("count[%s] = %d, want 10", tmpl, counts[tmpl])
			}
		}
	})
}

func TestPollInterval(t *testing.T) {
	for _, tt := range []struct {
		ms   int
		want time.Duration
	}{
		{0, defaultSweperfPollInterval},
		{250, 250 * time.Millisecond},
	} {
		cfg := &userclass.Config{Dyn: dynconfig.Static(knobs{PollIntervalMs: tt.ms})}
		if got := pollInterval(cfg); got != tt.want {
			t.Errorf("pollInterval(%d) = %v, want %v", tt.ms, got, tt.want)
		}
	}
}

func TestSweperfUserCycleSequence(t *testing.T) {
	var httpCalls []string
	var mu sync.Mutex

	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		httpCalls = append(httpCalls, r.URL.Path+"?"+r.URL.RawQuery)
		mu.Unlock()

		switch r.URL.Path {
		case "/status":
			jobID := r.URL.Query().Get("job_id")
			if jobID == "" {
				// Liveness probe
				json.NewEncoder(w).Encode(statusResponse{Status: "up"})
			} else {
				// Job completion probe
				exitCode := 0
				json.NewEncoder(w).Encode(jobStatusResponse{
					JobID:    jobID,
					Status:   "COMPLETED",
					ExitCode: &exitCode,
				})
			}
		case "/execute":
			var req executeRequest
			json.NewDecoder(r.Body).Decode(&req)
			json.NewEncoder(w).Encode(executeResponse{
				JobID:  fmt.Sprintf("job-%d-%d", req.StartStep, req.EndStep),
				Status: "RUNNING",
			})
		default:
			http.NotFound(w, r)
		}
	})

	cfg, _, fakeCtrl := newTestConfig(t, handler)
	u := &sweperfUser{
		cfg:          cfg,
		actorName:    "test-actor",
		templateName: defaultSweperfTemplate,
		userClass:    sweperfUserClass,
		chunks:       []chunk{{0, 5}, {5, 10}},
		cycleIndex:   0,
	}

	// Run step 1
	u.step(context.Background())

	if u.cycleIndex != 1 {
		t.Errorf("cycleIndex = %d, want 1", u.cycleIndex)
	}

	grpcCalls := fakeCtrl.recordedCalls()
	wantGRPCCalls := []string{"ResumeActor", "SuspendActor"}
	if !reflect.DeepEqual(grpcCalls, wantGRPCCalls) {
		t.Errorf("gRPC calls: got %v, want %v", grpcCalls, wantGRPCCalls)
	}
	fakeCtrl.mu.Lock()
	suspendReqs := fakeCtrl.suspendReqs
	fakeCtrl.mu.Unlock()
	for _, req := range suspendReqs {
		if got := req.GetOptions().GetMode(); got != ateapi.DurabilityMode_DURABILITY_MODE_ASYNCHRONOUS {
			t.Errorf("suspend mode = %v, want %v", got, ateapi.DurabilityMode_DURABILITY_MODE_ASYNCHRONOUS)
		}
	}

	mu.Lock()
	defer mu.Unlock()
	wantHTTPCalls := []string{"/execute?", "/status?job_id=job-1-5"}
	if !reflect.DeepEqual(httpCalls, wantHTTPCalls) {
		t.Errorf("HTTP calls: got %v, want %v", httpCalls, wantHTTPCalls)
	}
}

// TestSuspendLifecycleMode checks that lifecycle_mode picks the durability
// mode of the SuspendActor that ends each cycle, and that the first cycle's
// suspend has a row of its own.
func TestSuspendLifecycleMode(t *testing.T) {
	for _, tt := range []struct {
		mode       string
		cycleIndex int
		want       ateapi.DurabilityMode
		wantMetric string
	}{
		{"", 1, ateapi.DurabilityMode_DURABILITY_MODE_ASYNCHRONOUS, "SuspendActorAsync"},
		{dynconfig.LifecycleModeSync, 1, ateapi.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS, "SuspendActor"},
		{dynconfig.LifecycleModeAsync, 1, ateapi.DurabilityMode_DURABILITY_MODE_ASYNCHRONOUS, "SuspendActorAsync"},
		{dynconfig.LifecycleModeSync, 0, ateapi.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS, "SuspendActorFirstSuspend"},
		{dynconfig.LifecycleModeAsync, 0, ateapi.DurabilityMode_DURABILITY_MODE_ASYNCHRONOUS, "SuspendActorAsyncFirstSuspend"},
	} {
		t.Run(fmt.Sprintf("mode=%s/cycle=%d", tt.mode, tt.cycleIndex), func(t *testing.T) {
			cfg, _, fakeCtrl := newTestConfig(t, http.NotFoundHandler())
			cfg.Dyn = dynconfig.Static(knobs{Lifecycle: dynconfig.Lifecycle{LifecycleMode: tt.mode}})
			u := &sweperfUser{cfg: cfg, actorName: "test-actor", userClass: sweperfUserClass, cycleIndex: tt.cycleIndex}
			before := readStats(t)
			if !u.suspend(context.Background()) {
				t.Fatal("suspend() = false, want true")
			}
			if got := recordedSince(t, before, tt.wantMetric, "success"); got.count != 1 {
				t.Errorf("%s recorded %d samples, want 1", tt.wantMetric, got.count)
			}
			fakeCtrl.mu.Lock()
			defer fakeCtrl.mu.Unlock()
			if len(fakeCtrl.suspendReqs) != 1 {
				t.Fatalf("got %d SuspendActor requests, want 1", len(fakeCtrl.suspendReqs))
			}
			if got := fakeCtrl.suspendReqs[0].GetOptions().GetMode(); got != tt.want {
				t.Errorf("suspend mode = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestEnsureAtespaceHandling(t *testing.T) {
	t.Run("treats AlreadyExists error as success", func(t *testing.T) {
		cfg, _, fakeCtrl := newTestConfig(t, http.HandlerFunc(nil))
		fakeCtrl.createSpaceErr = status.Error(codes.AlreadyExists, "atespace already exists")
		u := &sweperfUser{cfg: cfg, actorName: "act"}

		if err := u.ensureAtespace(context.Background()); err != nil {
			t.Errorf("ensureAtespace failed on AlreadyExists error: %v", err)
		}
	})

	t.Run("returns unexpected gRPC error", func(t *testing.T) {
		cfg, _, fakeCtrl := newTestConfig(t, http.HandlerFunc(nil))
		fakeCtrl.createSpaceErr = status.Error(codes.Internal, "internal database error")
		u := &sweperfUser{cfg: cfg, actorName: "act"}

		if err := u.ensureAtespace(context.Background()); err == nil {
			t.Errorf("ensureAtespace expected error, got nil")
		}
	})
}

func TestAtespaceCreatedOncePerWorker(t *testing.T) {
	cfg, _, fakeCtrl := newTestConfig(t, asyncJobHandler())
	r := newSweperfRuntime(cfg)
	countCreateAtespace := func() int {
		n := 0
		for _, c := range fakeCtrl.recordedCalls() {
			if c == "CreateAtespace" {
				n++
			}
		}
		return n
	}

	for range 2 {
		if _, err := r.startUser(context.Background(), nil); err != nil {
			t.Fatalf("startUser: %v", err)
		}
	}
	if n := countCreateAtespace(); n != 1 {
		t.Errorf("CreateAtespace sent %d times for two actors, want 1", n)
	}

	// A missing atespace comes back from CreateActor as FailedPrecondition;
	// the next start recreates it.
	fakeCtrl.createActorErr = status.Error(codes.FailedPrecondition, "Atespace benchmark-test not found")
	if _, err := r.startUser(context.Background(), nil); err == nil {
		t.Fatalf("startUser succeeded despite CreateActor failing")
	}
	fakeCtrl.createActorErr = nil
	if _, err := r.startUser(context.Background(), nil); err != nil {
		t.Fatalf("startUser: %v", err)
	}
	if n := countCreateAtespace(); n != 2 {
		t.Errorf("CreateAtespace sent %d times, want 2 after the atespace went missing", n)
	}
}

func TestControlClientErrors(t *testing.T) {
	t.Run("ResumeActor error returns false", func(t *testing.T) {
		cfg, _, fakeCtrl := newTestConfig(t, http.HandlerFunc(nil))
		fakeCtrl.resumeErr = errors.New("resume RPC failed")
		u := &sweperfUser{cfg: cfg, actorName: "act"}

		if u.resume(context.Background()).ok {
			t.Errorf("resume = true on RPC failure, want false")
		}
	})

	t.Run("SuspendActor error returns false", func(t *testing.T) {
		cfg, _, fakeCtrl := newTestConfig(t, http.HandlerFunc(nil))
		fakeCtrl.suspendErr = errors.New("suspend failed")
		u := &sweperfUser{cfg: cfg, actorName: "act"}

		if ok := u.suspend(context.Background()); ok {
			t.Errorf("suspend = true on RPC failure, want false")
		}
	})

	t.Run("DeleteActor error handled gracefully", func(t *testing.T) {
		cfg, _, fakeCtrl := newTestConfig(t, http.HandlerFunc(nil))
		fakeCtrl.deleteErr = errors.New("delete failed")
		u := &sweperfUser{cfg: cfg, actorName: "act"}

		_ = u.deleteRPC(context.Background(), &metadata.MD{})
	})
}

func TestExecuteSyncExitCodeFailure(t *testing.T) {
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(executeResponse{
			JobID:    "",
			Status:   "FAILED",
			ExitCode: 2,
			Stderr:   "command not found",
		})
	})
	cfg, _, _ := newTestConfig(t, handler)
	u := &sweperfUser{cfg: cfg, actorName: "act"}

	_, _, err := u.execute(context.Background(), 1, 0, 5)
	if err == nil {
		t.Fatalf("execute expected error on non-zero exit code, got nil")
	}
	wantSubstring := "exit code 2, stderr: command not found"
	if !strings.Contains(err.Error(), wantSubstring) {
		t.Errorf("execute error = %q, want substring %q", err.Error(), wantSubstring)
	}
}

func TestExecuteHTTPStatusError(t *testing.T) {
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "internal server error", http.StatusInternalServerError)
	})
	cfg, _, _ := newTestConfig(t, handler)
	u := &sweperfUser{cfg: cfg, actorName: "act"}

	_, _, err := u.execute(context.Background(), 1, 0, 5)
	if err == nil {
		t.Fatalf("execute expected error on HTTP 500, got nil")
	}
}

func TestSweperfPollLiveness(t *testing.T) {
	t.Run("liveness succeeds when server is up", func(t *testing.T) {
		handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			json.NewEncoder(w).Encode(statusResponse{Status: "up"})
		})
		cfg, _, _ := newTestConfig(t, handler)
		u := &sweperfUser{cfg: cfg, actorName: "act"}

		if err := u.pollLiveness(context.Background()); err != nil {
			t.Errorf("pollLiveness failed unexpectedly: %v", err)
		}
	})

	t.Run("liveness fails when context is canceled", func(t *testing.T) {
		handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusServiceUnavailable)
		})
		cfg, _, _ := newTestConfig(t, handler)
		u := &sweperfUser{cfg: cfg, actorName: "act"}

		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()

		if err := u.pollLiveness(ctx); err == nil {
			t.Errorf("pollLiveness expected error on timeout, got nil")
		}
	})

	t.Run("retries at the sweperf poll interval", func(t *testing.T) {
		var mu sync.Mutex
		calls := 0
		handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			calls++
			n := calls
			mu.Unlock()
			if n < 3 {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			json.NewEncoder(w).Encode(statusResponse{Status: "up"})
		})
		cfg, _, _ := newTestConfig(t, handler)
		cfg.Dyn = dynconfig.Static(knobs{PollIntervalMs: 10})
		u := &sweperfUser{cfg: cfg, actorName: "act"}

		start := time.Now()
		if err := u.pollLiveness(context.Background()); err != nil {
			t.Fatalf("pollLiveness: %v", err)
		}
		// Two retries at a fixed 2s interval would take 4s.
		if d := time.Since(start); d > time.Second {
			t.Errorf("pollLiveness took %v for two retries at a 10ms interval", d)
		}
	})
}

func TestStartupFailureLogsUserActorAndTemplate(t *testing.T) {
	logs := captureLogs(t)
	cfg, _, fakeCtrl := newTestConfig(t, asyncJobHandler())
	fakeCtrl.createActorErr = errors.New("quota exceeded")
	r := newSweperfRuntime(cfg)

	if _, err := r.startUser(context.Background(), nil); err == nil {
		t.Fatalf("startUser succeeded despite CreateActor failing")
	}

	failure := onlyLine(t, logs(), startupFailedMsg)
	if actor, _ := failure["actor"].(string); !strings.HasPrefix(actor, "sb-") {
		t.Errorf("failure log actor = %q, want the new actor's name", actor)
	}
	if got := failure["template"]; got != defaultSweperfTemplate {
		t.Errorf("failure log template = %v, want %q", got, defaultSweperfTemplate)
	}
	if got := failure["user"]; got != float64(boomerutil.GoroutineID()) {
		t.Errorf("failure log user = %v, want this goroutine's ID", got)
	}
}

func TestSweperfPollJobCompletion(t *testing.T) {
	t.Run("job completes with exit code 0", func(t *testing.T) {
		// Literal payload from replay.py, so a wrong json tag fails here.
		handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			fmt.Fprint(w, `{"job_id":"job-1","status":"COMPLETED","exit_code":0,"completed_step":5,"execution_duration_ms":1234.5}`)
		})
		cfg, _, _ := newTestConfig(t, handler)
		u := &sweperfUser{cfg: cfg, actorName: "act"}

		got, err := u.pollJobCompletion(context.Background(), "job-1", 1)
		if err != nil {
			t.Errorf("pollJobCompletion failed unexpectedly: %v", err)
		}
		if want := 1234500 * time.Microsecond; got != want {
			t.Errorf("pollJobCompletion returned %v, want the reported %v", got, want)
		}
	})

	t.Run("job fails with non-zero exit code", func(t *testing.T) {
		handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			exitCode := 1
			json.NewEncoder(w).Encode(jobStatusResponse{
				JobID:    "job-1",
				Status:   "FAILED",
				ExitCode: &exitCode,
				Error:    "step execution failed",
			})
		})
		cfg, _, _ := newTestConfig(t, handler)
		u := &sweperfUser{cfg: cfg, actorName: "act"}

		if _, err := u.pollJobCompletion(context.Background(), "job-1", 1); err == nil {
			t.Errorf("pollJobCompletion expected error on failed job, got nil")
		}
	})
}

func TestSweperfUserIsDone(t *testing.T) {
	u := &sweperfUser{
		chunks:     []chunk{{0, 5}, {5, 10}},
		cycleIndex: 0,
	}

	if u.isDone() {
		t.Errorf("isDone = true, want false")
	}

	u.cycleIndex = 2
	if !u.isDone() {
		t.Errorf("isDone = false, want true")
	}
}

func TestDynamicWait(t *testing.T) {
	t.Run("returns MinWait when MaxWait <= MinWait", func(t *testing.T) {
		rt := &sweperfRuntime{
			cfg: &userclass.Config{
				Dyn: dynconfig.Static(knobs{
					WaitTime: dynconfig.WaitTime{MinWait: dynconfig.Seconds(100 * time.Millisecond), MaxWait: dynconfig.Seconds(50 * time.Millisecond)},
				}),
			},
		}
		if got := rt.dynamicWait(); got != 100*time.Millisecond {
			t.Errorf("dynamicWait = %v, want 100ms", got)
		}
	})

	t.Run("returns value in range [MinWait, MaxWait]", func(t *testing.T) {
		minW := 10 * time.Millisecond
		maxW := 50 * time.Millisecond
		rt := &sweperfRuntime{
			cfg: &userclass.Config{
				Dyn: dynconfig.Static(knobs{
					WaitTime: dynconfig.WaitTime{MinWait: dynconfig.Seconds(minW), MaxWait: dynconfig.Seconds(maxW)},
				}),
			},
		}
		got := rt.dynamicWait()
		if got < minW || got > maxW {
			t.Errorf("dynamicWait = %v out of range [%v, %v]", got, minW, maxW)
		}
	})
}

func TestInitSweperfAndTaskFn(t *testing.T) {
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/status":
			json.NewEncoder(w).Encode(statusResponse{Status: "up"})
		case "/execute":
			json.NewEncoder(w).Encode(executeResponse{JobID: "", Status: "COMPLETED", ExitCode: 0})
		}
	})
	cfg, _, _ := newTestConfig(t, handler)
	cfg.Dyn = dynconfig.Static(knobs{
		WaitTime: dynconfig.WaitTime{MinWait: dynconfig.Seconds(time.Millisecond), MaxWait: dynconfig.Seconds(2 * time.Millisecond)},
	})

	taskFn, shutdownFn := initSweperf(cfg)
	if taskFn == nil || shutdownFn == nil {
		t.Fatalf("initSweperf returned nil functions")
	}

	// Run taskFn once
	taskFn()

	// Shutdown
	shutdownFn(context.Background())
}

// asyncJobHandler answers liveness, accepts every /execute and reports the job
// completed.
func asyncJobHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/execute":
			json.NewEncoder(w).Encode(executeResponse{JobID: "job-1", Status: "ACCEPTED"})
		case r.URL.Path == "/status" && r.URL.Query().Get("job_id") != "":
			exitCode := 0
			json.NewEncoder(w).Encode(jobStatusResponse{
				JobID: "job-1", Status: "COMPLETED", ExitCode: &exitCode, ExecutionDurationMs: 1200,
			})
		case r.URL.Path == "/status":
			json.NewEncoder(w).Encode(statusResponse{Status: "up"})
		default:
			http.NotFound(w, r)
		}
	}
}

func TestNoopFirstResumeNotRecorded(t *testing.T) {
	cfg, _, fakeCtrl := newTestConfig(t, asyncJobHandler())
	fakeCtrl.resumeElapsedUs = "5000"
	rt := newSweperfRuntime(cfg)
	beforeStart := readStats(t)
	u, err := rt.startUser(context.Background(), nil)
	if err != nil {
		t.Fatalf("startUser: %v", err)
	}
	if got := recordedSince(t, beforeStart, "ColdStart", "success"); got.count != 1 {
		t.Errorf("ColdStart recorded %d samples, want 1", got.count)
	}
	// No extra lifecycle ops at setup: the benchmark flow must match the CUJ.
	if got, want := fakeCtrl.recordedCalls(), []string{"CreateAtespace", "CreateActor"}; !reflect.DeepEqual(got, want) {
		t.Errorf("recordedCalls after startUser = %v, want %v", got, want)
	}
	u.chunks = []chunk{{0, 5}, {5, 10}}
	// Cycle 2's resume is the first after a suspend, so it has its own rows.
	resumeRows := []string{"ResumeActorAfterFirstSuspend", "ResumeActorAfterFirstSuspend_rtt", "ResumeWithRetry", "ResumeToFirstExec"}

	before := readStats(t)
	u.step(context.Background())
	for _, name := range resumeRows {
		if got := recordedSince(t, before, name, "success"); got.count != 0 {
			t.Errorf("cycle 1: %s recorded %d samples, want 0 for the no-op resume", name, got.count)
		}
	}
	if got := recordedSince(t, before, "CycleCEL", "success"); got.count != 1 {
		t.Errorf("cycle 1: CycleCEL recorded %d samples, want 1", got.count)
	}

	before = readStats(t)
	u.step(context.Background())
	for _, name := range resumeRows {
		if got := recordedSince(t, before, name, "success"); got.count != 1 {
			t.Errorf("cycle 2: %s recorded %d samples, want 1", name, got.count)
		}
	}
}

func TestNoopFirstResumeFailureStillRecorded(t *testing.T) {
	cfg, _, fakeCtrl := newTestConfig(t, asyncJobHandler())
	fakeCtrl.resumeErr = errors.New("resume failed")
	u := &sweperfUser{
		cfg:       cfg,
		actorName: "act",
		userClass: sweperfUserClass,
		chunks:    []chunk{{0, 5}},
		awake:     true,
	}

	before := readStats(t)
	u.step(context.Background())
	for _, name := range []string{"ResumeActor", "ResumeWithRetry", "ResumeToFirstExec"} {
		if got := recordedSince(t, before, name, "failure"); got.count != 1 {
			t.Errorf("%s recorded %d failures, want 1", name, got.count)
		}
	}
}

func TestStartupFailureDeletesWithoutSuspend(t *testing.T) {
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "server not ready", http.StatusInternalServerError)
	})
	cfg, _, fakeCtrl := newTestConfig(t, handler)

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	rt := newSweperfRuntime(cfg)
	_, err := rt.startUser(ctx, nil)
	if err == nil {
		t.Fatalf("startUser expected error on liveness failure, got nil")
	}

	if got, want := fakeCtrl.recordedCalls(), []string{"CreateAtespace", "CreateActor", "DeleteActor"}; !reflect.DeepEqual(got, want) {
		t.Errorf("recordedCalls = %v, want %v", got, want)
	}
}

func TestShutdownDeletesWithoutSuspend(t *testing.T) {
	cfg, _, fakeCtrl := newTestConfig(t, http.HandlerFunc(nil))

	u := &sweperfUser{
		cfg:       cfg,
		actorName: "swe-actor",
		userClass: sweperfUserClass,
	}

	rt := newSweperfRuntime(cfg)
	rt.users.Store("goroutine-1", u)
	rt.shutdown(context.Background())

	if got, want := fakeCtrl.recordedCalls(), []string{"DeleteActor"}; !reflect.DeepEqual(got, want) {
		t.Errorf("recordedCalls = %v, want %v", got, want)
	}
}

func TestTracedCallRecordsBothLatencies(t *testing.T) {
	cfg, _, fakeCtrl := newTestConfig(t, http.HandlerFunc(nil))
	// 30ms on the wire, 5ms reported by the server.
	fakeCtrl.resumeDelay = 30 * time.Millisecond
	fakeCtrl.resumeElapsedUs = "5000"
	u := &sweperfUser{cfg: cfg, actorName: "act", userClass: sweperfUserClass}

	before := readStats(t)
	if !u.resume(context.Background()).ok {
		t.Fatalf("resume failed")
	}

	server := recordedSince(t, before, "ResumeActor", "success")
	client := recordedSince(t, before, "ResumeActor_rtt", "success")

	if server.count != 1 || client.count != 1 {
		t.Fatalf("want one sample each, got ResumeActor=%d ResumeActor_rtt=%d", server.count, client.count)
	}
	if server.sumMs != 5 {
		t.Errorf("ResumeActor = %vms, want the 5ms from the trailer", server.sumMs)
	}
	if client.sumMs < 30 {
		t.Errorf("ResumeActor_rtt = %vms, want at least the 30ms spent on the wire", client.sumMs)
	}
}

func TestTracedCallSkipsRTTRowWithoutTrailer(t *testing.T) {
	cfg, _, _ := newTestConfig(t, http.HandlerFunc(nil))
	u := &sweperfUser{cfg: cfg, actorName: "act", userClass: sweperfUserClass}

	before := readStats(t)
	if !u.resume(context.Background()).ok {
		t.Fatalf("resume failed")
	}

	// Without a trailer both figures are the client's, so the second row
	// would only duplicate the first.
	if got := recordedSince(t, before, "ResumeActor_rtt", "success"); got.count != 0 {
		t.Errorf("ResumeActor_rtt recorded %d samples, want none without a trailer", got.count)
	}
}

func TestResumeToFirstExecStopsBeforeJobPolling(t *testing.T) {
	const pollDelay = 60 * time.Millisecond
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/execute":
			// Accepted at once; the work happens in the background.
			json.NewEncoder(w).Encode(executeResponse{JobID: "job-1", Status: "ACCEPTED"})
		case r.URL.Path == "/status" && r.URL.Query().Get("job_id") != "":
			time.Sleep(pollDelay)
			exitCode := 0
			json.NewEncoder(w).Encode(jobStatusResponse{
				JobID: "job-1", Status: "COMPLETED", ExitCode: &exitCode,
			})
		default:
			http.NotFound(w, r)
		}
	})
	cfg, _, _ := newTestConfig(t, handler)
	u := &sweperfUser{
		cfg:       cfg,
		actorName: "act",
		userClass: sweperfUserClass,
		chunks:    []chunk{{0, 5}},
	}

	before := readStats(t)
	u.step(context.Background())

	ttfe := recordedSince(t, before, "ResumeToFirstExec", "success")
	cycle := recordedSince(t, before, "Workload_Cycle_1", "success")

	if ttfe.count != 1 {
		t.Fatalf("ResumeToFirstExec recorded %d samples, want 1", ttfe.count)
	}
	if cycle.sumMs < float64(pollDelay.Milliseconds()) {
		t.Fatalf("Workload_Cycle_1 = %vms, want at least the %v spent polling", cycle.sumMs, pollDelay)
	}
	if ttfe.sumMs >= cycle.sumMs {
		t.Errorf("ResumeToFirstExec = %vms, want well under Workload_Cycle_1 = %vms; it is timing the workload",
			ttfe.sumMs, cycle.sumMs)
	}
}

func TestTaskCELOnlyOnFullTrajectory(t *testing.T) {
	// Chunk 1 reports 1200ms of container time, chunk 2 reports 1800ms.
	durations := map[string]string{"job-1": "1200", "job-2": "1800"}
	cycle := 0
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/execute":
			cycle++
			fmt.Fprintf(w, `{"job_id":"job-%d","status":"ACCEPTED"}`, cycle)
		case "/status":
			jobID := r.URL.Query().Get("job_id")
			fmt.Fprintf(w, `{"job_id":%q,"status":"COMPLETED","exit_code":0,"execution_duration_ms":%s}`,
				jobID, durations[jobID])
		default:
			http.NotFound(w, r)
		}
	})
	cfg, _, _ := newTestConfig(t, handler)
	r := newSweperfRuntime(cfg)
	u := &sweperfUser{
		cfg:       cfg,
		actorName: "act",
		userClass: sweperfUserClass,
		chunks:    []chunk{{0, 5}, {5, 10}},
	}
	// Preloaded so iterate() skips startUser and runs the cycles directly.
	r.users.Store(boomerutil.GoroutineID(), u)

	before := readStats(t)

	r.iterate()
	if want := 1200 * time.Millisecond; u.loopCEL != want {
		t.Fatalf("loopCEL = %v after one cycle, want the reported %v", u.loopCEL, want)
	}
	if got := recordedSince(t, before, "TaskCEL", "success"); got.count != 0 {
		t.Fatalf("TaskCEL recorded %d samples mid-trajectory, want none", got.count)
	}

	r.iterate()
	if got := recordedSince(t, before, "CycleCEL", "success"); got.count != 2 || got.sumMs != 3000 {
		t.Errorf("CycleCEL recorded %d samples totalling %vms, want 2 totalling 3000", got.count, got.sumMs)
	}
	got := recordedSince(t, before, "TaskCEL", "success")
	if got.count != 1 {
		t.Fatalf("TaskCEL recorded %d samples, want 1", got.count)
	}
	if got.sumMs != 3000 {
		t.Errorf("TaskCEL = %vms, want the summed 3000ms", got.sumMs)
	}
	if gotWall := recordedSince(t, before, "TaskWallClock", "success"); gotWall.count != 1 {
		t.Errorf("TaskWallClock recorded %d samples, want 1", gotWall.count)
	}
	if u.loopCEL != 0 || u.loopWall != 0 || u.loopFailed {
		t.Errorf("after the task loopCEL=%v loopWall=%v loopFailed=%v, want all rearmed",
			u.loopCEL, u.loopWall, u.loopFailed)
	}
}

func TestFinishedTrajectoryDeletesActorAndStartsFresh(t *testing.T) {
	cfg, _, fakeCtrl := newTestConfig(t, asyncJobHandler())
	r := newSweperfRuntime(cfg)
	gid := boomerutil.GoroutineID()
	u := &sweperfUser{
		cfg:       cfg,
		actorName: "act-1",
		userClass: sweperfUserClass,
		chunks:    []chunk{{0, 5}},
	}
	r.users.Store(gid, u)

	// The single cycle finishes the trajectory, so the actor must go.
	r.iterate()
	if !u.cleanedUp.Load() {
		t.Errorf("cleanedUp = false after the trajectory finished; the actor was not deleted")
	}
	// The final cycle is not suspended; the actor is deleted straight away.
	if got, want := fakeCtrl.recordedCalls(), []string{"ResumeActor", "DeleteActor"}; !reflect.DeepEqual(got, want) {
		t.Errorf("recordedCalls = %v, want %v", got, want)
	}
	if _, ok := r.users.Load(gid); ok {
		t.Fatalf("finished session still bound to its goroutine; the next iterate would reuse it")
	}

	// The next iterate creates a brand-new actor for the next trajectory.
	before := len(fakeCtrl.recordedCalls())
	r.iterate()
	val, ok := r.users.Load(gid)
	if !ok {
		t.Fatalf("no session bound after the next iterate; want a fresh actor")
	}
	next := val.(*sweperfUser)
	if next == u || next.actorName == u.actorName {
		t.Errorf("next session reuses actor %q, want a new one", u.actorName)
	}
	newCalls := fakeCtrl.recordedCalls()[before:]
	if len(newCalls) < 2 || newCalls[0] != "CreateAtespace" || newCalls[1] != "CreateActor" {
		t.Errorf("next iterate calls = %v, want to start with CreateAtespace, CreateActor", newCalls)
	}
	r.shutdown(context.Background())
}

func TestRetireRetriesFailedDeleteOnce(t *testing.T) {
	cfg, _, fakeCtrl := newTestConfig(t, asyncJobHandler())
	fakeCtrl.deleteErr = errors.New("delete failed")
	r := newSweperfRuntime(cfg)
	u := &sweperfUser{cfg: cfg, actorName: "act-1", userClass: sweperfUserClass, chunks: []chunk{{0, 5}}}
	r.users.Store(boomerutil.GoroutineID(), u)

	r.iterate()

	// One retry, then the actor is given up on rather than retried forever.
	want := []string{"ResumeActor", "DeleteActor", "DeleteActor"}
	if got := fakeCtrl.recordedCalls(); !reflect.DeepEqual(got, want) {
		t.Errorf("recordedCalls = %v, want %v", got, want)
	}
}

func TestRetireRetryGetsFreshTimeout(t *testing.T) {
	prev := teardownTimeout
	teardownTimeout = 50 * time.Millisecond
	t.Cleanup(func() { teardownTimeout = prev })

	cfg, _, fakeCtrl := newTestConfig(t, asyncJobHandler())
	// The first DeleteActor outlasts its teardown context; the retry is quick.
	var once sync.Once
	fakeCtrl.beforeDelete = func() { once.Do(func() { time.Sleep(100 * time.Millisecond) }) }
	r := newSweperfRuntime(cfg)
	u := &sweperfUser{cfg: cfg, actorName: "act-1", userClass: sweperfUserClass, chunks: []chunk{{0, 5}}}
	r.users.Store(boomerutil.GoroutineID(), u)

	before := readStats(t)
	r.iterate()

	if got := recordedSince(t, before, "DeleteActor", "failure"); got.count != 1 {
		t.Errorf("DeleteActor recorded %d failures, want 1 for the timed-out first attempt", got.count)
	}
	if got := recordedSince(t, before, deleteActorRetryMetric, "success"); got.count != 1 {
		t.Errorf("%s recorded %d successes, want the retry to succeed on a fresh context", deleteActorRetryMetric, got.count)
	}
}

func TestOnlyFinalCycleSkipsSuspend(t *testing.T) {
	cfg, _, fakeCtrl := newTestConfig(t, asyncJobHandler())
	r := newSweperfRuntime(cfg)
	u := &sweperfUser{cfg: cfg, actorName: "act-1", userClass: sweperfUserClass, chunks: []chunk{{0, 2}, {2, 5}}}
	r.users.Store(boomerutil.GoroutineID(), u)

	r.iterate()
	r.iterate()

	want := []string{"ResumeActor", "SuspendActor", "ResumeActor", "DeleteActor"}
	if got := fakeCtrl.recordedCalls(); !reflect.DeepEqual(got, want) {
		t.Errorf("recordedCalls = %v, want %v", got, want)
	}
}

func TestShutdownAndRetireDeleteOnce(t *testing.T) {
	cfg, _, fakeCtrl := newTestConfig(t, asyncJobHandler())
	r := newSweperfRuntime(cfg)
	gid := boomerutil.GoroutineID()
	u := &sweperfUser{cfg: cfg, actorName: "act-1", userClass: sweperfUserClass, chunks: []chunk{{0, 5}}}
	r.users.Store(gid, u)

	// Shutdown claims the actor first; a late retire must not delete it again.
	r.shutdown(context.Background())
	r.retireUser(gid, u, nil)

	n := 0
	for _, c := range fakeCtrl.recordedCalls() {
		if c == "DeleteActor" {
			n++
		}
	}
	if n != 1 {
		t.Errorf("DeleteActor sent %d times, want 1", n)
	}
}

func TestCycleCELUsesContainerDurationNotWallClock(t *testing.T) {
	// Three polls, so wall clock dwarfs the reported 10ms.
	polls := 0
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/execute":
			fmt.Fprint(w, `{"job_id":"job-1","status":"ACCEPTED"}`)
		case "/status":
			polls++
			if polls <= 2 {
				fmt.Fprint(w, `{"job_id":"job-1","status":"RUNNING"}`)
				return
			}
			fmt.Fprint(w, `{"job_id":"job-1","status":"COMPLETED","exit_code":0,"execution_duration_ms":10}`)
		default:
			http.NotFound(w, r)
		}
	})
	cfg, _, _ := newTestConfig(t, handler)
	u := &sweperfUser{
		cfg:       cfg,
		actorName: "act",
		userClass: sweperfUserClass,
		chunks:    []chunk{{0, 5}},
	}

	before := readStats(t)
	u.step(context.Background())

	if want := 10 * time.Millisecond; u.loopCEL != want {
		t.Errorf("loopCEL = %v, want the reported %v; it is timing the client", u.loopCEL, want)
	}
	if got := recordedSince(t, before, "CycleCEL", "success"); got.count != 1 || got.sumMs != 10 {
		t.Errorf("CycleCEL recorded %d samples totalling %vms, want 1 totalling 10", got.count, got.sumMs)
	}
	if u.loopWall < 75*time.Millisecond {
		t.Errorf("loopWall = %v, want at least the 75ms spent polling", u.loopWall)
	}
}

func TestStepSuspendFailureFailsTask(t *testing.T) {
	cfg, _, fakeCtrl := newTestConfig(t, asyncJobHandler())
	fakeCtrl.suspendErr = errors.New("suspend failed")
	u := &sweperfUser{
		cfg:       cfg,
		actorName: "act",
		userClass: sweperfUserClass,
		// Two cycles: the final one is never suspended.
		chunks: []chunk{{0, 2}, {2, 5}},
	}

	u.step(context.Background())

	if !u.loopFailed {
		t.Errorf("loopFailed = false after SuspendActor failed; the task would be recorded as a success")
	}
	if u.failStep != "suspend" || u.failCycle != 1 {
		t.Errorf("first failure = %q in cycle %d, want suspend in cycle 1", u.failStep, u.failCycle)
	}
}

func TestStepSyncExitSkipsResumeToFirstExec(t *testing.T) {
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(executeResponse{Status: "FAILED", ExitCode: 2, Stderr: "boom"})
	})
	cfg, _, _ := newTestConfig(t, handler)
	u := &sweperfUser{
		cfg:       cfg,
		actorName: "act",
		userClass: sweperfUserClass,
		chunks:    []chunk{{0, 5}},
	}

	before := readStats(t)
	u.step(context.Background())

	// The resume worked; only the command failed, so there is no row to record.
	for _, result := range []string{"success", "failure"} {
		if got := recordedSince(t, before, "ResumeToFirstExec", result); got.count != 0 {
			t.Errorf("ResumeToFirstExec %s recorded %d samples on a synchronous reply, want none", result, got.count)
		}
	}
	if !u.loopFailed {
		t.Errorf("loopFailed = false after the command exited non-zero")
	}
}

// usersGauge reads the locust_users gauge for the sweperf user class. The
// registry is global to the test binary, so tests using it must not run in
// parallel.
func usersGauge(t *testing.T) float64 {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
	}
	for _, mf := range families {
		if mf.GetName() != "locust_users" {
			continue
		}
		for _, m := range mf.GetMetric() {
			for _, lp := range m.GetLabel() {
				if lp.GetName() == "user_class" && lp.GetValue() == sweperfUserClass {
					return m.GetGauge().GetValue()
				}
			}
		}
	}
	return 0
}

func TestPollLivenessFailureDecrementsUsersOnce(t *testing.T) {
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "server not ready", http.StatusInternalServerError)
	})
	cfg, _, _ := newTestConfig(t, handler)
	r := newSweperfRuntime(cfg)

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	before := usersGauge(t)
	if _, err := r.startUser(ctx, nil); err == nil {
		t.Fatalf("startUser expected error on liveness failure, got nil")
	}
	if got := usersGauge(t); got != before {
		t.Errorf("locust_users = %v after a failed start, want %v unchanged", got, before)
	}
}

func TestNoNewActorAfterShutdown(t *testing.T) {
	cfg, _, fakeCtrl := newTestConfig(t, asyncJobHandler())
	r := newSweperfRuntime(cfg)

	r.shutdown(context.Background())
	r.iterate()

	if calls := fakeCtrl.recordedCalls(); len(calls) != 0 {
		t.Errorf("iterate after shutdown sent %v, want no calls", calls)
	}
	if _, ok := r.users.Load(boomerutil.GoroutineID()); ok {
		t.Errorf("iterate after shutdown bound a session")
	}
}

func TestShutdownCancelsSlowStartup(t *testing.T) {
	entered := make(chan struct{})
	var once sync.Once
	handler := http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		once.Do(func() { close(entered) })
		<-req.Context().Done() // the sandbox never comes up
	})
	cfg, _, fakeCtrl := newTestConfig(t, handler)
	r := newSweperfRuntime(cfg)

	before := usersGauge(t)
	go r.iterate()
	<-entered

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	start := time.Now()
	r.shutdown(ctx)
	if d := time.Since(start); d > 2*time.Second {
		t.Errorf("shutdown took %v; the liveness poll was not canceled", d)
	}

	if got, want := fakeCtrl.recordedCalls(), []string{"CreateAtespace", "CreateActor", "DeleteActor"}; !reflect.DeepEqual(got, want) {
		t.Errorf("recordedCalls = %v, want %v: the starting actor deleted despite cancellation", got, want)
	}
	if got := usersGauge(t); got != before {
		t.Errorf("locust_users = %v after shutdown, want %v unchanged", got, before)
	}
}

func TestTracedCallSkipsFailureWhenCanceled(t *testing.T) {
	cfg, _, fakeCtrl := newTestConfig(t, http.HandlerFunc(nil))
	// gRPC reports cancellation as a status, which errors.Is does not match.
	fakeCtrl.resumeErr = status.Error(codes.Canceled, "context canceled")
	fakeCtrl.resumeElapsedUs = "5000"
	u := &sweperfUser{cfg: cfg, actorName: "act", userClass: sweperfUserClass}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	before := readStats(t)
	if u.resume(ctx).ok {
		t.Fatalf("resume = true on RPC failure, want false")
	}
	for _, name := range []string{"ResumeActor", "ResumeActor_rtt", "ResumeWithRetry"} {
		if got := recordedSince(t, before, name, "failure"); got.count != 0 {
			t.Errorf("%s recorded %d failures for a canceled call, want 0", name, got.count)
		}
	}
}

func TestShutdownMidCycleRecordsNoFailures(t *testing.T) {
	entered := make(chan struct{})
	var once sync.Once
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/execute":
			json.NewEncoder(w).Encode(executeResponse{JobID: "job-1", Status: "ACCEPTED"})
		case r.URL.Path == "/status" && r.URL.Query().Get("job_id") != "":
			once.Do(func() { close(entered) })
			<-r.Context().Done() // the job never finishes
		default:
			http.NotFound(w, r)
		}
	})
	cfg, _, fakeCtrl := newTestConfig(t, handler)
	cfg.Dyn = dynconfig.Static(knobs{PollIntervalMs: 10})
	r := newSweperfRuntime(cfg)
	// The last cycle, so an interrupted task would also emit task rows.
	u := &sweperfUser{cfg: cfg, actorName: "act-1", userClass: sweperfUserClass, chunks: []chunk{{0, 5}}}

	before := readStats(t)
	go func() {
		r.users.Store(boomerutil.GoroutineID(), u)
		r.iterate()
	}()
	<-entered // the cycle is polling its job

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	r.shutdown(ctx)

	for _, name := range []string{
		"ResumeActor", "ResumeActor_rtt", "ResumeActorRefused", "ResumeWithRetry", "ResumeRetryGiveUp", "ResumeToFirstExec", "Workload_Cycle_1",
		"CycleCEL", "TaskCEL", "TaskWallClock", "SuspendActor", "DeleteActor",
	} {
		if got := recordedSince(t, before, name, "failure"); got.count != 0 {
			t.Errorf("%s recorded %d failures after shutdown canceled the cycle, want 0", name, got.count)
		}
	}
	if got, want := fakeCtrl.recordedCalls(), []string{"ResumeActor", "DeleteActor"}; !reflect.DeepEqual(got, want) {
		t.Errorf("recordedCalls = %v, want %v: the interrupted actor deleted by the sweep", got, want)
	}
}

func TestShutdownWaitsForRetire(t *testing.T) {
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
	u := &sweperfUser{cfg: cfg, actorName: "act-1", userClass: sweperfUserClass, chunks: []chunk{{0, 5}}}

	// Sessions are keyed by goroutine, so bind u on the goroutine that iterates.
	go func() {
		r.users.Store(boomerutil.GoroutineID(), u)
		r.iterate()
	}()
	<-entered // retireUser is inside DeleteActor

	done := make(chan struct{})
	go func() {
		r.shutdown(context.Background())
		close(done)
	}()
	select {
	case <-done:
		t.Fatalf("shutdown returned mid-DeleteActor; the process would exit and leak the actor")
	case <-time.After(50 * time.Millisecond):
	}

	unblock()
	<-done
	n := 0
	for _, c := range fakeCtrl.recordedCalls() {
		if c == "DeleteActor" {
			n++
		}
	}
	if n != 1 {
		t.Errorf("DeleteActor sent %d times, want 1", n)
	}
}

func TestTeardownClaimsOnce(t *testing.T) {
	cfg, _, fakeCtrl := newTestConfig(t, http.HandlerFunc(nil))
	r := newSweperfRuntime(cfg)
	u := &sweperfUser{cfg: cfg, actorName: "act", userClass: sweperfUserClass}

	// Shutdown's sweep and a goroutine it stopped waiting for may both try to
	// tear the actor down; only one may.
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r.teardown(context.Background(), u)
		}()
	}
	wg.Wait()

	n := 0
	for _, c := range fakeCtrl.recordedCalls() {
		if c == "DeleteActor" {
			n++
		}
	}
	if n != 1 {
		t.Errorf("DeleteActor sent %d times, want 1", n)
	}
}

func TestShutdownSweepsConcurrently(t *testing.T) {
	cfg, _, fakeCtrl := newTestConfig(t, http.HandlerFunc(nil))
	fakeCtrl.beforeDelete = func() { time.Sleep(50 * time.Millisecond) }
	r := newSweperfRuntime(cfg)
	const n = 20
	for i := range n {
		r.users.Store(int64(i), &sweperfUser{cfg: cfg, actorName: fmt.Sprintf("act-%d", i), userClass: sweperfUserClass})
	}

	start := time.Now()
	r.shutdown(context.Background())

	// A serial sweep would take n * 50ms = 1s.
	if d := time.Since(start); d > 500*time.Millisecond {
		t.Errorf("shutdown took %v for %d actors; the sweep is not concurrent", d, n)
	}
	deletes := 0
	for _, c := range fakeCtrl.recordedCalls() {
		if c == "DeleteActor" {
			deletes++
		}
	}
	if deletes != n {
		t.Errorf("DeleteActor sent %d times, want %d", deletes, n)
	}
}

func TestShutdownSweepsAfterInflightWaitCap(t *testing.T) {
	prev := inflightWaitTimeout
	inflightWaitTimeout = 50 * time.Millisecond
	t.Cleanup(func() { inflightWaitTimeout = prev })

	cfg, _, fakeCtrl := newTestConfig(t, http.HandlerFunc(nil))
	start := time.Now()
	var deleteAfter atomic.Int64
	fakeCtrl.beforeDelete = func() { deleteAfter.Store(int64(time.Since(start))) }
	r := newSweperfRuntime(cfg)
	r.users.Store(int64(1), &sweperfUser{cfg: cfg, actorName: "act-1", userClass: sweperfUserClass})
	// An iteration that never finishes.
	r.inflight.Add(1)
	r.running.Add(1)
	t.Cleanup(r.inflight.Done)
	t.Cleanup(r.running.Done)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	r.shutdown(ctx)

	if d := time.Duration(deleteAfter.Load()); d == 0 {
		t.Errorf("the sweep sent no DeleteActor")
	} else if d > 500*time.Millisecond {
		t.Errorf("sweep deleted after %v; the in-flight wait used the whole budget", d)
	}
	if got, want := fakeCtrl.recordedCalls(), []string{"DeleteActor"}; !reflect.DeepEqual(got, want) {
		t.Errorf("recordedCalls = %v, want the bound actor swept despite the stuck iteration", got)
	}
}

const (
	taskRecordMsg     = "sweperf task record"
	completedCycleMsg = "Completed sweperf cycle"
	shutdownMsg       = "sweperf shutdown started"
	startupFailedMsg  = "sweperf on_start failed; goroutine will retry next iter"
)

// syncWriter serializes writes from goroutines logging while a test reads.
type syncWriter struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (w *syncWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.Write(p)
}

// captureLogs routes slog to JSON in memory for the rest of the test and
// returns a reader of every line logged so far, in order.
func captureLogs(t *testing.T) func() []map[string]any {
	t.Helper()
	w := &syncWriter{}
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(w, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return func() []map[string]any {
		w.mu.Lock()
		defer w.mu.Unlock()
		var out []map[string]any
		for _, line := range strings.Split(w.buf.String(), "\n") {
			var rec map[string]any
			if json.Unmarshal([]byte(line), &rec) == nil {
				out = append(out, rec)
			}
		}
		return out
	}
}

// linesWith returns the lines whose msg is msg.
func linesWith(lines []map[string]any, msg string) []map[string]any {
	var out []map[string]any
	for _, l := range lines {
		if l["msg"] == msg {
			out = append(out, l)
		}
	}
	return out
}

// onlyLine returns the single line whose msg is msg.
func onlyLine(t *testing.T, lines []map[string]any, msg string) map[string]any {
	t.Helper()
	got := linesWith(lines, msg)
	if len(got) != 1 {
		t.Fatalf("%d %q lines, want 1: %v", len(got), msg, got)
	}
	return got[0]
}

func TestTaskRecordForCleanTask(t *testing.T) {
	logs := captureLogs(t)
	cfg, _, fakeCtrl := newTestConfig(t, asyncJobHandler())
	fakeCtrl.resumeElapsedUs = "5000"
	cfg.Dyn = dynconfig.Static(knobs{
		WaitTime:   dynconfig.WaitTime{MinWait: dynconfig.Seconds(3 * time.Millisecond), MaxWait: dynconfig.Seconds(3 * time.Millisecond)},
		TotalSteps: 10, NumCycles: 2,
	})
	r := newSweperfRuntime(cfg)
	t.Cleanup(func() { r.shutdown(context.Background()) })

	r.iterate() // starts the actor and runs cycle 1 (no-op resume)
	r.iterate() // cycle 2, the last, ends the task
	lines := logs()

	cycles := linesWith(lines, completedCycleMsg)
	if len(cycles) != 2 {
		t.Fatalf("%d completed cycles, want 2", len(cycles))
	}
	first, last := cycles[0], cycles[1]
	if first["resume_ms"] != nil || first["ttfe_ms"] != nil {
		t.Errorf("cycle 1 resume_ms = %v, ttfe_ms = %v; want neither for a no-op resume",
			first["resume_ms"], first["ttfe_ms"])
	}
	if first["cel_ms"] != 1200.0 || first["ok"] != true {
		t.Errorf("cycle 1 cel_ms = %v, ok = %v; want 1200, true", first["cel_ms"], first["ok"])
	}
	// The last cycle is not suspended, and is still ok.
	if last["ok"] != true || last["resume_ms"] != 5.0 || last["ttfe_ms"] == nil {
		t.Errorf("cycle 2 ok = %v, resume_ms = %v, ttfe_ms = %v; want true, the server's 5ms, set",
			last["ok"], last["resume_ms"], last["ttfe_ms"])
	}

	rec := onlyLine(t, lines, taskRecordMsg)
	// One think time between the two cycles; none after the last.
	want := map[string]any{"v": 1.0, "user": float64(boomerutil.GoroutineID()), "template": defaultSweperfTemplate,
		"cycles": 2.0, "steps": 10.0,
		"cel_ms": 2400.0, "think_ms": 3.0, "resume_max_ms": 5.0, "retries": 0.0,
		"failed": false, "fail_step": "", "fail_cycle": 0.0}
	for k, v := range want {
		if rec[k] != v {
			t.Errorf("record %s = %v, want %v", k, rec[k], v)
		}
	}
	if actor, _ := rec["actor"].(string); !strings.HasPrefix(actor, "sb-") {
		t.Errorf("record actor = %q, want the session's sb- actor", actor)
	}
	if rec["startup_ms"].(float64) <= 0 || rec["ttfe_max_ms"] == nil {
		t.Errorf("record startup_ms = %v, ttfe_max_ms = %v; want > 0 and set", rec["startup_ms"], rec["ttfe_max_ms"])
	}
	if sum := first["wall_ms"].(float64) + last["wall_ms"].(float64); rec["wall_ms"].(float64) < sum {
		t.Errorf("record wall_ms = %v, want at least the cycles' %v", rec["wall_ms"], sum)
	}
	start, _ := time.Parse(time.RFC3339Nano, rec["task_start"].(string))
	end, _ := time.Parse(time.RFC3339Nano, rec["end"].(string))
	if start.IsZero() || !end.After(start) {
		t.Errorf("record task_start = %v, end = %v; want start set and before end", rec["task_start"], rec["end"])
	}
}

func TestTaskRecordResumeFailureAndRetry(t *testing.T) {
	logs := captureLogs(t)
	cfg, _, fakeCtrl := newTestConfig(t, asyncJobHandler())
	cfg.Dyn = dynconfig.Static(knobs{
		WaitTime: dynconfig.WaitTime{MinWait: dynconfig.Seconds(4 * time.Millisecond), MaxWait: dynconfig.Seconds(4 * time.Millisecond)},
	})
	r := newSweperfRuntime(cfg)
	u := &sweperfUser{cfg: cfg, actorName: "act", userClass: sweperfUserClass, chunks: []chunk{{0, 5}, {5, 10}}}
	r.users.Store(boomerutil.GoroutineID(), u)

	fakeCtrl.resumeErr = errors.New("resume failed")
	r.iterate() // cycle 1 fails at resume
	fakeCtrl.mu.Lock()
	fakeCtrl.resumeErr = nil
	fakeCtrl.mu.Unlock()
	r.iterate() // cycle 1 retried
	r.iterate() // cycle 2 ends the task
	lines := logs()

	rec := onlyLine(t, lines, taskRecordMsg)
	// The wait after the failed resume is a retry, not think time.
	want := map[string]any{"retries": 1.0, "failed": true, "fail_step": "resume", "fail_cycle": 1.0, "think_ms": 4.0,
		"cycles": 2.0, "steps": 10.0}
	for k, v := range want {
		if rec[k] != v {
			t.Errorf("record %s = %v, want %v", k, rec[k], v)
		}
	}
	// The failed attempt has no cycle line, but its wall time is part of the task's.
	sum := onlyLine(t, lines, "ResumeActor failed in step")["wall_ms"].(float64)
	for _, c := range linesWith(lines, completedCycleMsg) {
		sum += c["wall_ms"].(float64)
	}
	if rec["wall_ms"].(float64) < sum {
		t.Errorf("record wall_ms = %v, want at least %v including the failed resume", rec["wall_ms"], sum)
	}
}

func TestTaskRecordCountsFollowConfigChange(t *testing.T) {
	logs := captureLogs(t)
	cfg, _, _ := newTestConfig(t, asyncJobHandler())
	cfg.Dyn = dynconfig.Static(knobs{TotalSteps: 4, NumCycles: 2})
	r := newSweperfRuntime(cfg)
	t.Cleanup(func() { r.shutdown(context.Background()) })

	r.iterate() // task 1, cycle 1
	// A change mid-task applies from the next task on.
	if _, _, err := cfg.Dyn.Apply([]byte(`{"sweperf_total_steps": 3, "sweperf_num_cycles": 5}`)); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	r.iterate() // task 1, cycle 2, the last
	for range 3 {
		r.iterate() // task 2: five cycles over three steps run as three
	}

	recs := linesWith(logs(), taskRecordMsg)
	if len(recs) != 2 {
		t.Fatalf("%d task records, want 2", len(recs))
	}
	for i, want := range []struct{ cycles, steps float64 }{{2, 4}, {3, 3}} {
		if recs[i]["cycles"] != want.cycles || recs[i]["steps"] != want.steps {
			t.Errorf("record %d cycles = %v, steps = %v; want %v, %v",
				i+1, recs[i]["cycles"], recs[i]["steps"], want.cycles, want.steps)
		}
	}
}

func TestTaskRecordExecuteFailureOnLastCycle(t *testing.T) {
	logs := captureLogs(t)
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "boom", http.StatusInternalServerError)
	})
	cfg, _, _ := newTestConfig(t, handler)
	u := &sweperfUser{cfg: cfg, actorName: "act", userClass: sweperfUserClass, chunks: []chunk{{0, 5}}}

	u.step(context.Background())
	u.recordTaskMetrics()
	lines := logs()

	if cyc := onlyLine(t, lines, completedCycleMsg); cyc["ok"] != false || cyc["cel_ms"] != 0.0 || cyc["ttfe_ms"] != nil {
		t.Errorf("cycle ok = %v, cel_ms = %v, ttfe_ms = %v; want false, 0, unset", cyc["ok"], cyc["cel_ms"], cyc["ttfe_ms"])
	}
	rec := onlyLine(t, lines, taskRecordMsg)
	if rec["failed"] != true || rec["fail_step"] != "execute" || rec["fail_cycle"] != 1.0 || rec["ttfe_max_ms"] != nil {
		t.Errorf("record failed = %v, fail_step = %v, fail_cycle = %v, ttfe_max_ms = %v; want true, execute, 1, unset",
			rec["failed"], rec["fail_step"], rec["fail_cycle"], rec["ttfe_max_ms"])
	}
}

func TestShutdownCutsOffInFlightCycle(t *testing.T) {
	for _, tc := range []struct {
		name   string
		chunks []chunk
	}{
		{name: "last cycle", chunks: []chunk{{0, 5}}},
		{name: "earlier cycle", chunks: []chunk{{0, 5}, {5, 10}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logs := captureLogs(t)
			entered := make(chan struct{})
			var once sync.Once
			handler := http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				// Read the body so the server notices when the client cancels.
				json.NewDecoder(req.Body).Decode(&executeRequest{})
				once.Do(func() { close(entered) })
				<-req.Context().Done() // the chunk is still running when shutdown begins
			})
			cfg, _, _ := newTestConfig(t, handler)
			r := newSweperfRuntime(cfg)
			u := &sweperfUser{cfg: cfg, actorName: "act", userClass: sweperfUserClass, chunks: tc.chunks}

			// Sessions are keyed by goroutine, so bind u on the goroutine that iterates.
			go func() {
				r.users.Store(boomerutil.GoroutineID(), u)
				r.iterate()
			}()
			<-entered
			r.shutdown(context.Background())
			lines := logs()

			onlyLine(t, lines, shutdownMsg)
			if cycs := linesWith(lines, completedCycleMsg); len(cycs) != 0 {
				t.Errorf("completed cycle logged for a canceled cycle: %v", cycs)
			}
			if recs := linesWith(lines, taskRecordMsg); len(recs) != 0 {
				t.Errorf("task record logged for a canceled task: %v", recs)
			}
		})
	}
}

func TestResumeRetryWhileFleetIsFull(t *testing.T) {
	for _, tc := range []struct {
		name               string
		awake              bool
		wantResumeSuccess  uint64
		wantCycleRetries   any
		wantResumeMaxAtMin bool
	}{
		{
			name:               "retries capacity errors within budget and records refusals apart from the final attempt",
			awake:              false,
			wantResumeSuccess:  1,
			wantCycleRetries:   2.0,
			wantResumeMaxAtMin: true,
		},
		{
			name:               "no-op resume that succeeds after retries still counts capacity_retries",
			awake:              true,
			wantResumeSuccess:  0,
			wantCycleRetries:   nil,
			wantResumeMaxAtMin: false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				logs := captureLogs(t)
				cfg, fakeCtrl := newBubbleConfig(asyncJobHandler())
				fakeCtrl.resumeErrs = []error{
					status.Error(codes.ResourceExhausted, "no worker has room for the actor"),
					status.Error(codes.Unavailable, "worker transiently unavailable"),
				}
				cfg.Dyn = dynconfig.Static(knobs{
					ResumeRetryBudget: dynconfig.Seconds(5 * time.Second),
				})
				u := &sweperfUser{
					cfg:       cfg,
					actorName: "act-retry",
					userClass: sweperfUserClass,
					chunks:    []chunk{{0, 5}},
					awake:     tc.awake,
				}

				before := readStats(t)
				u.step(context.Background())

				if u.cycleIndex != 1 || u.loopFailed {
					t.Fatalf("after retried resume: cycleIndex=%d loopFailed=%v, want 1/false", u.cycleIndex, u.loopFailed)
				}
				if got := recordedSince(t, before, "ResumeActorRefused", "failure"); got.count != 2 {
					t.Errorf("ResumeActorRefused failures = %d, want 2", got.count)
				}
				if got := recordedSince(t, before, "ResumeActor", "failure"); got.count != 0 {
					t.Errorf("ResumeActor failures = %d, want 0 (retried refusals go to ResumeActorRefused)", got.count)
				}
				if got := recordedSince(t, before, "ResumeActor", "success"); got.count != tc.wantResumeSuccess {
					t.Errorf("ResumeActor successes = %d, want %d", got.count, tc.wantResumeSuccess)
				}
				if got := recordedSince(t, before, "ResumeWithRetry", "success"); got.count != tc.wantResumeSuccess {
					t.Errorf("ResumeWithRetry successes = %d, want %d", got.count, tc.wantResumeSuccess)
				}
				if got := recordedSince(t, before, "ResumeRetryGiveUp", "failure"); got.count != 0 {
					t.Errorf("ResumeRetryGiveUp failures = %d, want 0", got.count)
				}
				cyc := onlyLine(t, logs(), completedCycleMsg)
				if cyc["resume_retries"] != tc.wantCycleRetries {
					t.Errorf("cycle log resume_retries = %v, want %v", cyc["resume_retries"], tc.wantCycleRetries)
				}
				u.recordTaskMetrics()
				rec := onlyLine(t, logs(), taskRecordMsg)
				if rec["capacity_retries"] != 2.0 {
					t.Errorf("task record capacity_retries = %v, want 2", rec["capacity_retries"])
				}
				gotMax, _ := rec["resume_max_ms"].(float64)
				if tc.wantResumeMaxAtMin {
					// The two waits alone are at least 50ms + 100ms.
					if gotMax < 150 {
						t.Errorf("task record resume_max_ms = %v, want >= 150 (includes the retry waits)", rec["resume_max_ms"])
					}
				} else if gotMax != 0 {
					t.Errorf("task record resume_max_ms = %v, want 0 for no-op resume", rec["resume_max_ms"])
				}
			})
		})
	}

	t.Run("gives up after retry budget and records ResumeRetryGiveUp", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			logs := captureLogs(t)
			cfg, fakeCtrl := newBubbleConfig(asyncJobHandler())
			fakeCtrl.resumeErr = status.Error(codes.ResourceExhausted, "no worker has room for the actor")
			const (
				budget = 30 * time.Second
				// With 50ms-to-4s backoff and 0-10% jitter, 12 waits take 26.35-28.985s and 13 take at least 30.35s.
				wantRefusals = 12
			)
			cfg.Dyn = dynconfig.Static(knobs{
				ResumeRetryBudget: dynconfig.Seconds(budget),
			})
			u := &sweperfUser{
				cfg:       cfg,
				actorName: "act-giveup",
				userClass: sweperfUserClass,
				chunks:    []chunk{{0, 5}},
			}

			before := readStats(t)
			u.step(context.Background())

			if u.cycleIndex != 0 || !u.loopFailed {
				t.Fatalf("after give-up: cycleIndex=%d loopFailed=%v, want 0/true", u.cycleIndex, u.loopFailed)
			}
			if got := recordedSince(t, before, "ResumeActorRefused", "failure"); got.count != wantRefusals {
				t.Errorf("ResumeActorRefused failures = %d, want %d within %v budget", got.count, wantRefusals, budget)
			}
			if got := recordedSince(t, before, "ResumeActor", "failure"); got.count != 1 {
				t.Errorf("ResumeActor failures = %d, want 1 (the attempt that gave up)", got.count)
			}
			if got := recordedSince(t, before, "ResumeWithRetry", "failure"); got.count != 1 {
				t.Errorf("ResumeWithRetry failures = %d, want 1", got.count)
			}
			if got := recordedSince(t, before, "ResumeRetryGiveUp", "failure"); got.count != 1 {
				t.Errorf("ResumeRetryGiveUp failures = %d, want 1", got.count)
			}
			failLine := onlyLine(t, logs(), "ResumeActor failed in step")
			if failLine["gave_up"] != true {
				t.Errorf("failLine gave_up = %v, want true", failLine["gave_up"])
			}
			if u.capacityRetries != wantRefusals {
				t.Errorf("capacityRetries = %d after give-up, want %d", u.capacityRetries, wantRefusals)
			}
		})
	})

	t.Run("context canceled during capacity error records no failures", func(t *testing.T) {
		cfg, _, fakeCtrl := newTestConfig(t, asyncJobHandler())
		ctx, cancel := context.WithCancel(context.Background())
		fakeCtrl.onResume = cancel
		fakeCtrl.resumeErr = status.Error(codes.ResourceExhausted, "no worker has room for the actor")
		cfg.Dyn = dynconfig.Static(knobs{
			ResumeRetryBudget: dynconfig.Seconds(5 * time.Second),
		})
		u := &sweperfUser{
			cfg:       cfg,
			actorName: "act-canceled",
			userClass: sweperfUserClass,
			chunks:    []chunk{{0, 5}},
		}

		before := readStats(t)
		u.step(ctx)

		if u.loopFailed {
			t.Errorf("loopFailed = true on canceled resume, want false")
		}
		for _, name := range []string{"ResumeActor", "ResumeActorRefused", "ResumeWithRetry", "ResumeRetryGiveUp"} {
			if got := recordedSince(t, before, name, "failure"); got.count != 0 {
				t.Errorf("%s failures = %d on canceled resume, want 0", name, got.count)
			}
		}
	})

	t.Run("default zero budget does not retry capacity errors", func(t *testing.T) {
		cfg, _, fakeCtrl := newTestConfig(t, asyncJobHandler())
		fakeCtrl.resumeErr = status.Error(codes.ResourceExhausted, "no worker has room for the actor")
		u := &sweperfUser{
			cfg:       cfg,
			actorName: "act-nobudget",
			userClass: sweperfUserClass,
			chunks:    []chunk{{0, 5}},
		}

		before := readStats(t)
		u.step(context.Background())

		if got := recordedSince(t, before, "ResumeActor", "failure"); got.count != 1 {
			t.Errorf("ResumeActor failures = %d with 0 budget, want 1", got.count)
		}
		if got := recordedSince(t, before, "ResumeActorRefused", "failure"); got.count != 0 {
			t.Errorf("ResumeActorRefused failures = %d with 0 budget, want 0", got.count)
		}
		if got := recordedSince(t, before, "ResumeRetryGiveUp", "failure"); got.count != 0 {
			t.Errorf("ResumeRetryGiveUp failures = %d with 0 budget, want 0", got.count)
		}
		if u.capacityRetries != 0 {
			t.Errorf("capacityRetries = %d with 0 budget, want 0", u.capacityRetries)
		}
	})

	t.Run("non-capacity error returns immediately without retry", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			cfg, fakeCtrl := newBubbleConfig(asyncJobHandler())
			fakeCtrl.resumeErrs = []error{
				status.Error(codes.ResourceExhausted, "no worker has room"),
				status.Error(codes.Aborted, "actor crashed"),
				nil,
			}
			cfg.Dyn = dynconfig.Static(knobs{
				ResumeRetryBudget: dynconfig.Seconds(5 * time.Second),
			})
			u := &sweperfUser{
				cfg:       cfg,
				actorName: "act-aborted",
				userClass: sweperfUserClass,
				chunks:    []chunk{{0, 5}},
			}

			before := readStats(t)
			u.step(context.Background())

			if got := recordedSince(t, before, "ResumeActorRefused", "failure"); got.count != 1 {
				t.Errorf("ResumeActorRefused failures = %d, want 1 (the retried capacity error)", got.count)
			}
			if got := recordedSince(t, before, "ResumeActor", "failure"); got.count != 1 {
				t.Errorf("ResumeActor failures = %d, want 1 (the Aborted attempt)", got.count)
			}
			if got := recordedSince(t, before, "ResumeRetryGiveUp", "failure"); got.count != 0 {
				t.Errorf("ResumeRetryGiveUp failures = %d on Aborted, want 0", got.count)
			}
		})
	})

	t.Run("rejects negative sweperf_resume_retry_budget", func(t *testing.T) {
		if err := knobsCodec.Validate(knobs{ResumeRetryBudget: -1}); err == nil {
			t.Error("Validate accepted negative sweperf_resume_retry_budget")
		}
	})
}

func TestNextResumeBackoff(t *testing.T) {
	for _, tc := range []struct{ in, want time.Duration }{
		{50 * time.Millisecond, 100 * time.Millisecond},
		{2 * time.Second, 4 * time.Second},
		{3 * time.Second, 4 * time.Second},
		{4 * time.Second, 4 * time.Second},
	} {
		if got := nextResumeBackoff(tc.in); got != tc.want {
			t.Errorf("nextResumeBackoff(%v) = %v, want %v", tc.in, got, tc.want)
		}
	}
}

// TestResumeAfterFailedFirstSuspend checks that a resume gets the
// ResumeActorAfterFirstSuspend row only after cycle 1's suspend succeeded,
// and keeps it until a resume succeeds.
func TestResumeAfterFailedFirstSuspend(t *testing.T) {
	for _, tt := range []struct {
		name       string
		suspendErr error
		resumeErrs []error
		want       string
	}{
		{"suspended", nil, nil, "ResumeActorAfterFirstSuspend"},
		{"suspend failed", errors.New("suspend failed"), nil, "ResumeActor"},
		{"resume retried", nil, []error{errors.New("resume failed")}, "ResumeActorAfterFirstSuspend"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			logs := captureLogs(t)
			cfg, _, fakeCtrl := newTestConfig(t, asyncJobHandler())
			fakeCtrl.suspendErr = tt.suspendErr
			u := &sweperfUser{cfg: cfg, actorName: "test-actor", userClass: sweperfUserClass,
				chunks: []chunk{{0, 5}, {5, 10}, {10, 15}}, awake: true}
			u.step(context.Background())
			if tt.suspendErr != nil {
				// The log line keeps the base name, so it matches later cycles'.
				onlyLine(t, logs(), "SuspendActorAsync failed")
			}
			fakeCtrl.mu.Lock()
			fakeCtrl.suspendErr = nil
			fakeCtrl.resumeErrs = tt.resumeErrs
			fakeCtrl.mu.Unlock()
			before := readStats(t)
			// Each failed resume fails its step, and the next step retries it.
			for range len(tt.resumeErrs) + 1 {
				u.step(context.Background())
			}
			if got := recordedSince(t, before, tt.want, "success"); got.count != 1 {
				t.Errorf("%s recorded %d successes, want 1", tt.want, got.count)
			}
			if got := recordedSince(t, before, tt.want, "failure"); got.count != uint64(len(tt.resumeErrs)) {
				t.Errorf("%s recorded %d failures, want %d", tt.want, got.count, len(tt.resumeErrs))
			}
		})
	}
}

func TestMultiTaskDistributionStepCountsAndPerTaskMetrics(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := captureLogs(t)
		var execMu sync.Mutex
		execByActor := map[string][]executeRequest{}
		inner := asyncJobHandler()
		handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/execute" {
				body, _ := io.ReadAll(r.Body)
				var req executeRequest
				_ = json.Unmarshal(body, &req)
				actor := r.Header.Get(atenet.TargetActorHeader)
				execMu.Lock()
				execByActor[actor] = append(execByActor[actor], req)
				execMu.Unlock()
				r.Body = io.NopCloser(bytes.NewReader(body))
			}
			inner.ServeHTTP(w, r)
		})

		cfg, fakeCtrl := newBubbleConfig(handler)
		cfg.Dyn = dynconfig.Static(knobs{
			Tasks: []taskSpec{
				{Template: "sweperf-django-11099", Steps: 4},
				{Template: "sweperf-sympy-13647", Steps: 6},
			},
			NumCycles:      2,
			PollIntervalMs: 1,
		})
		r := newSweperfRuntime(cfg)
		t.Cleanup(func() { r.shutdown(context.Background()) })

		before := readStats(t)
		// Run 4 full 2-cycle sessions (2 per task in round-robin).
		for range 8 {
			r.iterate()
		}

		fakeCtrl.mu.Lock()
		gotTemplates := append([]string(nil), fakeCtrl.createdTemplates...)
		fakeCtrl.mu.Unlock()
		wantTemplates := []string{
			"sweperf-django-11099",
			"sweperf-sympy-13647",
			"sweperf-django-11099",
			"sweperf-sympy-13647",
		}
		if !reflect.DeepEqual(gotTemplates, wantTemplates) {
			t.Fatalf("created templates = %v, want %v", gotTemplates, wantTemplates)
		}

		recs := linesWith(logs(), taskRecordMsg)
		if len(recs) != 4 {
			t.Fatalf("got %d task records, want 4", len(recs))
		}
		wantSteps := map[string]float64{
			"sweperf-django-11099": 4,
			"sweperf-sympy-13647":  6,
		}
		for i, rec := range recs {
			tmpl := rec["template"].(string)
			if rec["steps"] != wantSteps[tmpl] {
				t.Errorf("record %d (%s) steps = %v, want %v", i, tmpl, rec["steps"], wantSteps[tmpl])
			}
			actorKey := cfg.Atespace + "/" + rec["actor"].(string)
			reqs := execByActor[actorKey]
			if len(reqs) != 2 || reqs[0].StartStep != 1 || reqs[1].EndStep != int(wantSteps[tmpl]) {
				t.Errorf("actor %s (%s) execute ranges = %+v, want 2 cycles covering 1..%d",
					actorKey, tmpl, reqs, int(wantSteps[tmpl]))
			}
		}

		// Per-task rows are recorded for each task.
		for _, tmpl := range []string{"sweperf-django-11099", "sweperf-sympy-13647"} {
			for _, tc := range []struct {
				name string
				want uint64
			}{
				{taskCELMetric + " " + tmpl, 2},
				{taskWallClockMetric + " " + tmpl, 2},
				{cycleCELMetric + " " + tmpl, 4},
				{resumeToFirstExecMetric + " " + tmpl, 2},
				{"Workload_Cycle_1 " + tmpl, 2},
				{"Workload_Cycle_2 " + tmpl, 2},
			} {
				if got := recordedSince(t, before, tc.name, "success").count; got != tc.want {
					t.Errorf("%s success count = %d, want %d", tc.name, got, tc.want)
				}
			}
		}
		// Bare task-dependent rows must not be incremented in multi-task mode.
		for _, bare := range []string{taskCELMetric, taskWallClockMetric, cycleCELMetric, resumeToFirstExecMetric, "Workload_Cycle_1", "Workload_Cycle_2"} {
			if got := recordedSince(t, before, bare, "success").count; got != 0 {
				t.Errorf("bare %s success count = %d, want 0 in multi-task mode", bare, got)
			}
		}
		// Control-plane RPC rows stay shared.
		if got := recordedSince(t, before, "CreateActor", "success").count; got != 4 {
			t.Errorf("CreateActor success count = %d, want 4", got)
		}
		if got := recordedSince(t, before, "DeleteActor", "success").count; got != 4 {
			t.Errorf("DeleteActor success count = %d, want 4", got)
		}
	})
}

func TestSingleTaskInTasksListKeepsBareMetrics(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg, fakeCtrl := newBubbleConfig(asyncJobHandler())
		cfg.Dyn = dynconfig.Static(knobs{
			Tasks:          []taskSpec{{Template: "sweperf-django-11099", Steps: 4}},
			NumCycles:      2,
			PollIntervalMs: 1,
		})
		r := newSweperfRuntime(cfg)
		t.Cleanup(func() { r.shutdown(context.Background()) })

		before := readStats(t)
		r.iterate()
		r.iterate()

		fakeCtrl.mu.Lock()
		gotTemplates := append([]string(nil), fakeCtrl.createdTemplates...)
		fakeCtrl.mu.Unlock()
		if !reflect.DeepEqual(gotTemplates, []string{"sweperf-django-11099"}) {
			t.Fatalf("created templates = %v, want [sweperf-django-11099]", gotTemplates)
		}
		for _, tc := range []struct {
			name string
			want uint64
		}{
			{taskCELMetric, 1},
			{taskWallClockMetric, 1},
			{cycleCELMetric, 2},
			{resumeToFirstExecMetric, 1},
			{"Workload_Cycle_1", 1},
			{"Workload_Cycle_2", 1},
		} {
			if got := recordedSince(t, before, tc.name, "success").count; got != tc.want {
				t.Errorf("bare %s success count = %d, want %d", tc.name, got, tc.want)
			}
		}
		if got := recordedSince(t, before, taskCELMetric+" sweperf-django-11099", "success").count; got != 0 {
			t.Errorf("suffixed TaskCEL count = %d, want 0 in single-task mode", got)
		}
	})
}

func TestMultiTaskResumeFailureUsesPerTaskMetric(t *testing.T) {
	cfg, _, fakeCtrl := newTestConfig(t, asyncJobHandler())
	fakeCtrl.resumeErr = errors.New("resume failed")
	u := &sweperfUser{
		cfg:            cfg,
		actorName:      "act",
		templateName:   "sweperf-django-11099",
		perTaskMetrics: true,
		userClass:      sweperfUserClass,
		chunks:         []chunk{{0, 4}},
	}
	before := readStats(t)
	u.step(context.Background())
	if got := recordedSince(t, before, resumeToFirstExecMetric+" sweperf-django-11099", "failure").count; got != 1 {
		t.Errorf("suffixed ResumeToFirstExec failure count = %d, want 1", got)
	}
	if got := recordedSince(t, before, resumeToFirstExecMetric, "failure").count; got != 0 {
		t.Errorf("bare ResumeToFirstExec failure count = %d, want 0", got)
	}
}
