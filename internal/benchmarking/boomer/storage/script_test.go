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
	"io"
	"sync"
	"testing"
	"time"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/atenet"
	ateenvv1alpha "go.ate.dev/substrate/internal/proto/ateenv/v1alpha"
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

	mu       sync.Mutex
	commands [][]string
	targets  []string
	exitCode int32
}

func (f *fakeProcessClient) GetProcess(ctx context.Context, req *ateenvv1alpha.GetProcessRequest, _ ...grpc.CallOption) (*ateenvv1alpha.Process, error) {
	if req.GetProcessId() == "storage-ready-check" {
		return nil, status.Error(codes.NotFound, "not found")
	}
	now := time.Now()
	return &ateenvv1alpha.Process{
		ProcessId:  req.GetProcessId(),
		State:      ateenvv1alpha.ProcessState_PROCESS_STATE_EXITED,
		ExitCode:   f.exitCode,
		StartedAt:  timestamppb.New(now.Add(-50 * time.Millisecond)),
		FinishedAt: timestamppb.New(now),
	}, nil
}

func (f *fakeProcessClient) StartProcess(ctx context.Context, req *ateenvv1alpha.StartProcessRequest, _ ...grpc.CallOption) (*ateenvv1alpha.Process, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	md, _ := metadata.FromOutgoingContext(ctx)
	if vals := md.Get(atenet.TargetActorHeader); len(vals) > 0 {
		f.targets = append(f.targets, vals[0])
	}
	f.commands = append(f.commands, req.GetCommand())
	now := time.Now()
	return &ateenvv1alpha.Process{
		ProcessId:  "proc-1",
		State:      ateenvv1alpha.ProcessState_PROCESS_STATE_EXITED,
		ExitCode:   f.exitCode,
		StartedAt:  timestamppb.New(now.Add(-50 * time.Millisecond)),
		FinishedAt: timestamppb.New(now),
	}, nil
}

func TestBuiltinScriptsParse(t *testing.T) {
	for _, name := range []string{"build", "gitrepos"} {
		steps, err := loadScriptSteps(name, "")
		if err != nil {
			t.Fatalf("builtin script %q failed to parse: %v", name, err)
		}
		if len(steps) < 5 {
			t.Fatalf("builtin script %q has too few steps: %d", name, len(steps))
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
	if err != nil || len(steps) != 2 || steps[0].name != "step1" {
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
