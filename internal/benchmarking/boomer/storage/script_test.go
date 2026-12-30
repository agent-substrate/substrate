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

package storage

import (
	"context"
	"errors"
	"io"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/atenet"
	ateenvv1alpha "go.ate.dev/substrate/internal/proto/ateenv/v1alpha"
	"go.opentelemetry.io/otel"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func (f *fakeControlClient) CreateActorEgressPolicy(ctx context.Context, req *ateapi.CreateActorEgressPolicyRequest, _ ...grpc.CallOption) (*ateapi.EgressPolicy, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.recordPreview(ctx)
	return req.GetEgressPolicy(), nil
}

type fakeProcessClient struct {
	ateenvv1alpha.ProcessServiceClient

	mu           sync.Mutex
	commands     [][]string
	targets      []string
	getMD        []metadata.MD
	startMD      []metadata.MD
	startRunning bool
	startErr     error
	startFn      func(ctx context.Context, req *ateenvv1alpha.StartProcessRequest) (*ateenvv1alpha.Process, error)
	processID    string
	startState   *ateenvv1alpha.ProcessState
	exitCode     int32
	stderrChunks [][]byte
}

func (f *fakeProcessClient) GetProcess(ctx context.Context, req *ateenvv1alpha.GetProcessRequest, _ ...grpc.CallOption) (*ateenvv1alpha.Process, error) {
	f.mu.Lock()
	md, _ := metadata.FromOutgoingContext(ctx)
	f.getMD = append(f.getMD, md.Copy())
	exitCode := f.exitCode
	f.mu.Unlock()

	if req.GetProcessId() == "storage-ready-check" {
		return nil, status.Error(codes.NotFound, "not found")
	}
	now := time.Now()
	return &ateenvv1alpha.Process{
		ProcessId:  req.GetProcessId(),
		State:      ateenvv1alpha.ProcessState_PROCESS_STATE_EXITED,
		ExitCode:   exitCode,
		StartedAt:  timestamppb.New(now.Add(-50 * time.Millisecond)),
		FinishedAt: timestamppb.New(now),
	}, nil
}

func (f *fakeProcessClient) StartProcess(ctx context.Context, req *ateenvv1alpha.StartProcessRequest, _ ...grpc.CallOption) (*ateenvv1alpha.Process, error) {
	f.mu.Lock()
	md, _ := metadata.FromOutgoingContext(ctx)
	f.startMD = append(f.startMD, md.Copy())
	if vals := md.Get(atenet.TargetActorHeader); len(vals) > 0 {
		f.targets = append(f.targets, vals[0])
	}
	f.commands = append(f.commands, req.GetCommand())
	startFn := f.startFn
	startErr := f.startErr
	startRunning := f.startRunning
	processID := f.processID
	startState := f.startState
	exitCode := f.exitCode
	f.mu.Unlock()

	if startFn != nil {
		return startFn(ctx, req)
	}
	if startErr != nil {
		return nil, startErr
	}
	if processID == "" && startState == nil {
		processID = "proc-1"
	}
	state := ateenvv1alpha.ProcessState_PROCESS_STATE_EXITED
	if startState != nil {
		state = *startState
	} else if startRunning {
		state = ateenvv1alpha.ProcessState_PROCESS_STATE_RUNNING
	}
	now := time.Now()
	return &ateenvv1alpha.Process{
		ProcessId:  processID,
		State:      state,
		ExitCode:   exitCode,
		StartedAt:  timestamppb.New(now.Add(-50 * time.Millisecond)),
		FinishedAt: timestamppb.New(now),
	}, nil
}

type fakeOutputStream struct {
	grpc.ServerStreamingClient[ateenvv1alpha.ProcessOutput]
	chunks [][]byte
	idx    int
}

func (s *fakeOutputStream) Recv() (*ateenvv1alpha.ProcessOutput, error) {
	if s.idx >= len(s.chunks) {
		return nil, io.EOF
	}
	c := s.chunks[s.idx]
	s.idx++
	return &ateenvv1alpha.ProcessOutput{
		Output: &ateenvv1alpha.ProcessOutput_Stderr{Stderr: c},
	}, nil
}

func (f *fakeProcessClient) StreamProcessOutput(_ context.Context, _ *ateenvv1alpha.StreamProcessOutputRequest, _ ...grpc.CallOption) (grpc.ServerStreamingClient[ateenvv1alpha.ProcessOutput], error) {
	f.mu.Lock()
	chunks := slices.Clone(f.stderrChunks)
	f.mu.Unlock()
	return &fakeOutputStream{chunks: chunks}, nil
}

func TestBuiltinScriptsParse(t *testing.T) {
	want := map[string][]string{
		"build": {
			"clone", "", "git-status-after-resume", "build", "",
			"git-status-after-resume", "edit-commit", "",
			"git-status-after-resume", "incremental-build",
		},
		"gitrepos": {
			"clone", "", "git-status-after-resume", "git-status-again",
			"checkout", "", "git-status-after-resume", "git-status-again",
			"edit-commit", "", "git-grep-after-resume", "git-grep-again",
			"", "git-status-after-resume", "git-status-again",
		},
	}
	for name, wantNames := range want {
		steps, err := loadScriptSteps(name, "")
		if err != nil {
			t.Fatalf("builtin script %q failed to parse: %v", name, err)
		}
		if len(steps) != len(wantNames) {
			t.Fatalf("builtin script %q: got %d steps, want %d", name, len(steps), len(wantNames))
		}
		for i, wantName := range wantNames {
			if steps[i].name != wantName {
				t.Errorf("builtin script %q step %d: got name %q, want %q", name, i, steps[i].name, wantName)
			}
			if wantName == "" && steps[i].command != "" {
				t.Errorf("builtin script %q step %d: cycle has command %q", name, i, steps[i].command)
			}
			if wantName != "" && steps[i].command == "" {
				t.Errorf("builtin script %q step %d (%s): empty command", name, i, wantName)
			}
		}
	}
}

func TestParseAllowHTTPValidation(t *testing.T) {
	for _, bad := range []string{":8080", "example.com:8080abc", "example.com:0", "example.com:99999"} {
		if _, err := parseAllowHTTP(bad); err == nil {
			t.Errorf("parseAllowHTTP(%q) succeeded, want error", bad)
		}
	}
	rules, err := parseAllowHTTP("git-mirror.benchmarking.svc:80")
	if err != nil || len(rules) != 1 {
		t.Fatalf("parseAllowHTTP valid input: rules=%v err=%v", rules, err)
	}
}

func TestParseScriptTabsAndBuiltinEnv(t *testing.T) {
	steps, err := loadScriptSteps("run\tstep1\techo\thi\ncycle", "")
	if err != nil || len(steps) != 2 || steps[0].name != "step1" || steps[0].command != "echo\thi" {
		t.Fatalf("tab-separated script: steps=%+v err=%v", steps, err)
	}
	if err := validateBuiltinEnv("build", "", map[string]string{"MIRROR": "http://m"}); err == nil {
		t.Error("expected missing JOBS error for builtin build script")
	}
	if err := validateBuiltinEnv("build", "", map[string]string{"MIRROR": "http://m", "JOBS": "3"}); err != nil {
		t.Errorf("unexpected error for valid build env: %v", err)
	}
}

func TestScriptModeHappyPath(t *testing.T) {
	stub := &fakeControlClient{}
	guest := &fakeProcessClient{}

	rt, events, mu := newTestRuntime(t, stub, map[string]any{
		"storage_mode":       "script",
		"storage_actors":     2,
		"storage_script":     "run step1 echo hi\ncycle\nrun step2 echo bye",
		"storage_idle":       0,
		"storage_env":        "MIRROR=http://git-mirror:8080,JOBS=4",
		"storage_allow_http": "git-mirror.benchmark-workloads.svc:8080",
	})
	rt.pollInterval = time.Millisecond
	rt.dialProcessClient = func() (ateenvv1alpha.ProcessServiceClient, io.Closer, error) {
		return guest, nil, nil
	}

	rt.run(rt.runCtx)

	if len(stub.created) != 2 || len(stub.resumed) != 4 || len(stub.suspended) != 2 || len(stub.deleted) != 2 {
		t.Fatalf("unexpected counts: created=%d resumed=%d suspended=%d deleted=%d",
			len(stub.created), len(stub.resumed), len(stub.suspended), len(stub.deleted))
	}
	for i, mode := range stub.suspendModes {
		if mode != ateapi.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS {
			t.Fatalf("suspend call %d: got mode %v, want %v", i, mode, ateapi.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS)
		}
	}
	if len(guest.commands) != 4 {
		t.Fatalf("commands=%d, want 4 (2 actors x 2 steps)", len(guest.commands))
	}
	if len(guest.targets) != 4 {
		t.Fatalf("targets=%d, want 4", len(guest.targets))
	}
	if len(rt.trackedActors()) != 0 {
		t.Fatalf("leaked tracked actors: %v", rt.trackedActors())
	}

	mu.Lock()
	defer mu.Unlock()
	counts := make(map[string]int)
	for _, e := range *events {
		if e.errMsg != "" {
			t.Fatalf("unexpected failure event: %+v", e)
		}
		counts[e.category+":"+e.name]++
	}
	for _, want := range []struct {
		key   string
		count int
	}{
		{"grpc:CreateActor", 2},
		{"grpc:CreateActorEgressPolicy", 2},
		{"grpc:ResumeActorFirstResume", 2},
		{"grpc:SuspendActor", 2},
		{"grpc:ResumeActor", 2},
		{"grpc:DeleteActor", 2},
		{"script:step1", 2},
		{"script:step2", 2},
		{"summary:StorageRunDone", 1},
	} {
		if counts[want.key] != want.count {
			t.Errorf("%s: got %d, want %d", want.key, counts[want.key], want.count)
		}
	}
}

func TestScriptSuspendDurabilityMode(t *testing.T) {
	tests := []struct {
		name       string
		cfg        map[string]any
		wantMode   ateapi.DurabilityMode
		wantMetric string
	}{
		{
			name: "default sync",
			cfg: map[string]any{
				"storage_mode":   "script",
				"storage_actors": 1,
				"storage_script": "run step1 echo hi\ncycle",
				"storage_idle":   0,
			},
			wantMode:   ateapi.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS,
			wantMetric: "grpc:SuspendActor",
		},
		{
			name: "explicit async",
			cfg: map[string]any{
				"storage_mode":   "script",
				"storage_actors": 1,
				"storage_script": "run step1 echo hi\ncycle",
				"storage_idle":   0,
				"lifecycle_mode": "async",
			},
			wantMode:   ateapi.DurabilityMode_DURABILITY_MODE_ASYNCHRONOUS,
			wantMetric: "grpc:SuspendActorAsync",
		},
		{
			name: "null lifecycle_mode from /boomer-config defaults sync",
			cfg: map[string]any{
				"storage_mode":   "script",
				"storage_actors": 1,
				"storage_script": "run step1 echo hi\ncycle",
				"storage_idle":   0,
				"lifecycle_mode": nil,
			},
			wantMode:   ateapi.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS,
			wantMetric: "grpc:SuspendActor",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			stub := &fakeControlClient{}
			guest := &fakeProcessClient{}
			rt, events, mu := newTestRuntime(t, stub, tc.cfg)
			rt.pollInterval = time.Millisecond
			rt.dialProcessClient = func() (ateenvv1alpha.ProcessServiceClient, io.Closer, error) {
				return guest, nil, nil
			}

			rt.run(rt.runCtx)

			if len(stub.suspendModes) != 1 || stub.suspendModes[0] != tc.wantMode {
				t.Fatalf("suspendModes=%v, want [%v]", stub.suspendModes, tc.wantMode)
			}
			mu.Lock()
			defer mu.Unlock()
			var gotMetric bool
			for _, e := range *events {
				if e.category+":"+e.name == tc.wantMetric && e.errMsg == "" {
					gotMetric = true
				}
			}
			if !gotMetric {
				t.Errorf("missing expected metric %q in events: %+v", tc.wantMetric, *events)
			}
		})
	}
}

func TestRunGuestStepPropagatesTraceparent(t *testing.T) {
	prevProp := otel.GetTextMapPropagator()
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() {
		otel.SetTextMapPropagator(prevProp)
	})

	sr := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithSampler(sdktrace.AlwaysSample()),
		sdktrace.WithSpanProcessor(sr),
	)
	t.Cleanup(func() {
		_ = tp.Shutdown(context.Background())
	})

	stub := &fakeControlClient{}
	rt, _, _ := newTestRuntime(t, stub, nil)
	rt.cfg.Tracer = tp.Tracer("test-sampled")
	rt.pollInterval = time.Millisecond

	guest := &fakeProcessClient{startRunning: true}
	step := scriptStep{name: "clone", command: "echo hi"}
	if err := rt.runGuestStep(rt.runCtx, guest, "actor-1", step, nil); err != nil {
		t.Fatalf("runGuestStep unexpected err: %v", err)
	}

	guest.mu.Lock()
	getMD := append([]metadata.MD(nil), guest.getMD...)
	startMD := append([]metadata.MD(nil), guest.startMD...)
	guest.mu.Unlock()

	if len(getMD) != 2 {
		t.Fatalf("GetProcess calls=%d, want 2 (ready-check + poll)", len(getMD))
	}
	if len(startMD) != 1 {
		t.Fatalf("StartProcess calls=%d, want 1", len(startMD))
	}

	var wantTraceparent string
	for i, md := range append(getMD, startMD...) {
		vals := md.Get("traceparent")
		if len(vals) != 1 || vals[0] == "" {
			t.Fatalf("call %d: missing traceparent in outgoing metadata: %v", i, md)
		}
		if wantTraceparent == "" {
			wantTraceparent = vals[0]
		} else if vals[0] != wantTraceparent {
			t.Errorf("call %d: traceparent=%q, want same step span %q", i, vals[0], wantTraceparent)
		}
	}

	ended := sr.Ended()
	if len(ended) != 1 || ended[0].Name() != "clone" {
		t.Fatalf("ended spans=%d, want 1 named %q", len(ended), "clone")
	}
	if ended[0].Status().Code == otelcodes.Error {
		t.Errorf("successful step span has Error status: %+v", ended[0].Status())
	}

	// Verify failure path records error status on the span.
	failGuest := &fakeProcessClient{startErr: status.Error(codes.Internal, "boom")}
	if err := rt.runGuestStep(rt.runCtx, failGuest, "actor-1", scriptStep{name: "build", command: "make"}, nil); err == nil {
		t.Fatal("expected error when StartProcess fails, got nil")
	}
	ended = sr.Ended()
	if len(ended) != 2 || ended[1].Name() != "build" {
		t.Fatalf("ended spans=%d, want 2 with second named %q", len(ended), "build")
	}
	if ended[1].Status().Code != otelcodes.Error {
		t.Errorf("failed step span status=%v, want %v", ended[1].Status().Code, otelcodes.Error)
	}
}

func TestRunGuestStepGuardsAndStderrTail(t *testing.T) {
	t.Run("empty process_id fails loudly", func(t *testing.T) {
		stub := &fakeControlClient{}
		rt, _, _ := newTestRuntime(t, stub, nil)
		unspecified := ateenvv1alpha.ProcessState_PROCESS_STATE_EXITED
		guest := &fakeProcessClient{processID: "", startState: &unspecified}
		err := rt.runGuestStep(rt.runCtx, guest, "actor-1", scriptStep{name: "clone", command: "echo"}, nil)
		if err == nil || !strings.Contains(err.Error(), "empty process_id") {
			t.Fatalf("got err=%v, want empty process_id error", err)
		}
	})

	t.Run("unexpected process state fails loudly", func(t *testing.T) {
		stub := &fakeControlClient{}
		rt, _, _ := newTestRuntime(t, stub, nil)
		unspecified := ateenvv1alpha.ProcessState_PROCESS_STATE_UNSPECIFIED
		guest := &fakeProcessClient{processID: "proc-1", startState: &unspecified}
		err := rt.runGuestStep(rt.runCtx, guest, "actor-1", scriptStep{name: "clone", command: "echo"}, nil)
		if err == nil || !strings.Contains(err.Error(), "unexpected state") {
			t.Fatalf("got err=%v, want unexpected state error", err)
		}
	})

	t.Run("non-zero exit captures truncated stderr tail", func(t *testing.T) {
		stub := &fakeControlClient{}
		rt, _, _ := newTestRuntime(t, stub, nil)
		prefix := strings.Repeat("x", 250)
		suffix := "END_OF_STDERR"
		guest := &fakeProcessClient{
			exitCode:     2,
			stderrChunks: [][]byte{[]byte(prefix), []byte(suffix)},
		}
		err := rt.runGuestStep(rt.runCtx, guest, "actor-1", scriptStep{name: "build", command: "make"}, nil)
		if err == nil {
			t.Fatal("expected error for non-zero exit code")
		}
		if !strings.Contains(err.Error(), "exited 2") || !strings.Contains(err.Error(), suffix) {
			t.Fatalf("err=%q, want exit code 2 and stderr tail %q", err.Error(), suffix)
		}
		if len(err.Error()) > 260 {
			t.Fatalf("err too long (%d bytes), expected 200-byte stderr tail truncation", len(err.Error()))
		}
	})
}

func TestScriptModeRespectsDeleteConcurrencyAndBatchesCancelCleanup(t *testing.T) {
	t.Run("normal deletes respect DeleteConcurrency", func(t *testing.T) {
		const (
			actors      = 6
			deleteLimit = 2
		)
		var (
			started     atomic.Int32
			allStarted  = make(chan struct{})
			startOnce   sync.Once
			inFlight    atomic.Int32
			maxInFlight atomic.Int32
			reachedCap  = make(chan struct{})
			release     = make(chan struct{})
			once        sync.Once
		)
		stub := &fakeControlClient{
			deleteHookFn: func(_ context.Context, _ string) error {
				cur := inFlight.Add(1)
				defer inFlight.Add(-1)
				for {
					prev := maxInFlight.Load()
					if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
						break
					}
				}
				if cur == deleteLimit {
					once.Do(func() { close(reachedCap) })
					<-release
				}
				return nil
			},
		}
		rt, _, _ := newTestRuntime(t, stub, map[string]any{
			"storage_mode":               "script",
			"storage_script":             "run noop true",
			"storage_actors":             actors,
			"storage_create_concurrency": actors,
			"storage_delete_concurrency": deleteLimit,
		})
		guest := &fakeProcessClient{
			startFn: func(ctx context.Context, _ *ateenvv1alpha.StartProcessRequest) (*ateenvv1alpha.Process, error) {
				if started.Add(1) == actors {
					startOnce.Do(func() { close(allStarted) })
				}
				select {
				case <-allStarted:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
				return &ateenvv1alpha.Process{
					ProcessId: "proc-1",
					State:     ateenvv1alpha.ProcessState_PROCESS_STATE_EXITED,
				}, nil
			},
		}
		rt.dialProcessClient = func() (ateenvv1alpha.ProcessServiceClient, io.Closer, error) {
			return guest, nil, nil
		}

		done := make(chan error, 1)
		go func() {
			done <- rt.runScriptMode(rt.runCtx, rt.knobs(), retryPolicy{sleep: rt.sleep}, true, "delcap")
		}()

		select {
		case <-reachedCap:
			close(release)
		case err := <-done:
			if err != nil {
				t.Fatalf("runScriptMode failed early: %v", err)
			}
			goto check
		case <-time.After(5 * time.Second):
			close(release)
			t.Fatal("timed out waiting for concurrent deletes")
		}

		if err := <-done; err != nil {
			t.Fatalf("runScriptMode unexpected err: %v", err)
		}
	check:
		if got := maxInFlight.Load(); got > deleteLimit {
			t.Fatalf("max concurrent DeleteActor = %d, want <= %d", got, deleteLimit)
		}
		if len(stub.deleted) != actors {
			t.Fatalf("deleted=%d, want %d", len(stub.deleted), actors)
		}
	})

	t.Run("cancel cleanup batches deletes concurrently", func(t *testing.T) {
		const actors = 4
		var (
			rt          *storageRuntime
			started     atomic.Int32
			delInFlight atomic.Int32
			allInDelete = make(chan struct{})
			once        sync.Once
		)
		stub := &fakeControlClient{
			deleteHookFn: func(ctx context.Context, _ string) error {
				if delInFlight.Add(1) == actors {
					once.Do(func() { close(allInDelete) })
				}
				select {
				case <-allInDelete:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			},
		}
		rt, _, _ = newTestRuntime(t, stub, map[string]any{
			"storage_mode":               "script",
			"storage_script":             "run hold sleep 60",
			"storage_actors":             actors,
			"storage_create_concurrency": actors,
			"storage_delete_concurrency": 0,
		})
		guest := &fakeProcessClient{
			startFn: func(ctx context.Context, _ *ateenvv1alpha.StartProcessRequest) (*ateenvv1alpha.Process, error) {
				if started.Add(1) == actors {
					rt.cancelRun()
				}
				<-ctx.Done()
				return nil, ctx.Err()
			},
		}
		rt.dialProcessClient = func() (ateenvv1alpha.ProcessServiceClient, io.Closer, error) {
			return guest, nil, nil
		}

		err := rt.runScriptMode(rt.runCtx, rt.knobs(), retryPolicy{sleep: rt.sleep}, true, "cancelbatch")
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("got err=%v, want context.Canceled", err)
		}
		if len(stub.deleted) != actors {
			t.Fatalf("deleted=%d, want %d (cancel cleanup must batch concurrently)", len(stub.deleted), actors)
		}
		if len(rt.trackedActors()) != 0 {
			t.Fatalf("leaked tracked actors: %v", rt.trackedActors())
		}
	})
}
