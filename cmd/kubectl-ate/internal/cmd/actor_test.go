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

package cmd

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/resources"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/testing/protocmp"
	"google.golang.org/protobuf/types/known/timestamppb"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestActorCommandArgs(t *testing.T) {
	runCommandArgsTests(t, []commandArgsTest{
		{name: "list", command: getActorsCmd},
		{name: "get", command: getActorsCmd, args: []string{"actor-1"}},
		{name: "get multiple", command: getActorsCmd, args: []string{"actor-1", "actor-2"}},
	})
}

type fakeActorDeleter struct {
	fn func(ctx context.Context, req *ateapi.DeleteActorRequest) error
}

func (f *fakeActorDeleter) DeleteActor(ctx context.Context, in *ateapi.DeleteActorRequest, _ ...grpc.CallOption) (*ateapi.Actor, error) {
	if err := f.fn(ctx, in); err != nil {
		return nil, err
	}
	return &ateapi.Actor{}, nil
}

func TestDeleteActors(t *testing.T) {
	notFound := status.Error(codes.NotFound, "not found")
	unavailable := status.Error(codes.Unavailable, "unavailable")

	tests := []struct {
		name           string
		names          []string
		ignoreNotFound bool
		errsByName     map[string]error
		wantErrSubstr  string
		wantDeleted    []string
	}{
		{
			name:        "single actor succeeds",
			names:       []string{"a1"},
			wantDeleted: []string{"a1"},
		},
		{
			name:          "single actor not found fails by default",
			names:         []string{"a1"},
			errsByName:    map[string]error{"a1": notFound},
			wantErrSubstr: "NotFound",
		},
		{
			name:           "single actor not found ignored",
			names:          []string{"a1"},
			ignoreNotFound: true,
			errsByName:     map[string]error{"a1": notFound},
		},
		{
			name:           "multiple actors ignore not found and delete the rest",
			names:          []string{"a1", "a2", "a3"},
			ignoreNotFound: true,
			errsByName:     map[string]error{"a2": notFound},
			wantDeleted:    []string{"a1", "a3"},
		},
		{
			name:           "multiple actors partial failure still deletes remaining actors",
			names:          []string{"a1", "a2", "a3"},
			ignoreNotFound: true,
			errsByName:     map[string]error{"a1": notFound, "a2": unavailable},
			wantErrSubstr:  "failed to delete 1 of 3 actors",
			wantDeleted:    []string{"a3"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var mu sync.Mutex
			var seen []string
			client := &fakeActorDeleter{fn: func(_ context.Context, req *ateapi.DeleteActorRequest) error {
				if got := req.GetActor().GetAtespace(); got != "benchmark-workloads" {
					t.Errorf("atespace = %q, want benchmark-workloads", got)
				}
				name := req.GetActor().GetName()
				mu.Lock()
				seen = append(seen, name)
				mu.Unlock()
				return tc.errsByName[name]
			}}

			var out bytes.Buffer
			err := deleteActors(context.Background(), client, "benchmark-workloads", tc.names, tc.ignoreNotFound, &out)
			if tc.wantErrSubstr == "" {
				if err != nil {
					t.Fatalf("deleteActors() error = %v, want nil", err)
				}
			} else if err == nil || !strings.Contains(err.Error(), tc.wantErrSubstr) {
				t.Fatalf("deleteActors() error = %v, want substring %q", err, tc.wantErrSubstr)
			}

			slices.Sort(seen)
			wantSeen := slices.Clone(tc.names)
			slices.Sort(wantSeen)
			if !slices.Equal(seen, wantSeen) {
				t.Errorf("called DeleteActor for %v, want %v", seen, wantSeen)
			}

			var gotLines []string
			for line := range strings.SplitSeq(strings.TrimSpace(out.String()), "\n") {
				if line != "" {
					gotLines = append(gotLines, line)
				}
			}
			slices.Sort(gotLines)
			var wantLines []string
			for _, name := range tc.wantDeleted {
				wantLines = append(wantLines, fmt.Sprintf("actor %q deleted", name))
			}
			slices.Sort(wantLines)
			if !slices.Equal(gotLines, wantLines) {
				t.Errorf("stdout lines = %v, want %v", gotLines, wantLines)
			}
		})
	}
}

func TestDeleteActorsConcurrentAndErrorCap(t *testing.T) {
	// Verify multiple actors execute concurrently and never exceed deleteActorConcurrency.
	const n = deleteActorConcurrency * 2
	names := make([]string, n)
	for i := range n {
		names[i] = fmt.Sprintf("a-%d", i)
	}
	var inFlight atomic.Int32
	var maxInFlight atomic.Int32
	release := make(chan struct{})
	capReached := make(chan struct{}, 1)

	client := &fakeActorDeleter{fn: func(_ context.Context, _ *ateapi.DeleteActorRequest) error {
		cur := inFlight.Add(1)
		for {
			prev := maxInFlight.Load()
			if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
				break
			}
		}
		if cur >= deleteActorConcurrency {
			select {
			case capReached <- struct{}{}:
			default:
			}
		}
		<-release
		inFlight.Add(-1)
		return nil
	}}

	go func() {
		<-capReached
		close(release)
	}()

	var out bytes.Buffer
	if err := deleteActors(context.Background(), client, "s", names, true, &out); err != nil {
		t.Fatalf("deleteActors() error = %v", err)
	}
	if got := int(maxInFlight.Load()); got < 2 || got > deleteActorConcurrency {
		t.Errorf("max concurrent DeleteActor calls = %d, want in [2, %d]", got, deleteActorConcurrency)
	}

	// Verify error reporting caps at maxReportedDeleteErrors and summarizes the rest.
	errClient := &fakeActorDeleter{fn: func(_ context.Context, _ *ateapi.DeleteActorRequest) error {
		return status.Error(codes.Unavailable, "down")
	}}
	err := deleteActors(context.Background(), errClient, "s", names, true, &bytes.Buffer{})
	if err == nil {
		t.Fatal("expected error when all deletes fail")
	}
	wantSummary := fmt.Sprintf("... and %d more errors", n-maxReportedDeleteErrors)
	if !strings.Contains(err.Error(), wantSummary) {
		t.Errorf("error = %q, want substring %q", err.Error(), wantSummary)
	}
}

func TestDeleteActorsContextCancellation(t *testing.T) {
	const n = 200
	names := make([]string, n)
	for i := range n {
		names[i] = fmt.Sprintf("a-%d", i)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var calls atomic.Int32
	client := &fakeActorDeleter{fn: func(callCtx context.Context, _ *ateapi.DeleteActorRequest) error {
		if calls.Add(1) == 1 {
			cancel()
			return nil
		}
		<-callCtx.Done()
		return callCtx.Err()
	}}

	var out bytes.Buffer
	err := deleteActors(ctx, client, "s", names, true, &out)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("deleteActors() error = %v, want context.Canceled", err)
	}
	if got := int(calls.Load()); got >= n {
		t.Errorf("DeleteActor called %d times, want < %d after mid-batch cancellation", got, n)
	}
}

func TestBuildCreateActorRequest(t *testing.T) {
	tests := []struct {
		name        string
		templateRef string
		tag         string
		want        *ateapi.Actor
		wantErr     bool
	}{
		{
			name:        "bare template name defaults to the actor's atespace",
			templateRef: "counter",
			want: &ateapi.Actor{
				Metadata:      &ateapi.ResourceMetadata{Atespace: "demo", Name: "my-counter"},
				ActorTemplate: &ateapi.ObjectRef{Atespace: "demo", Name: "counter"},
			},
		},
		{
			name:        "bare tag name defaults to the actor's atespace",
			templateRef: "counter",
			tag:         "before-upgrade",
			want: &ateapi.Actor{
				Metadata:      &ateapi.ResourceMetadata{Atespace: "demo", Name: "my-counter"},
				ActorTemplate: &ateapi.ObjectRef{Atespace: "demo", Name: "counter"},
				SourceTag:     &ateapi.ObjectRef{Atespace: "demo", Name: "before-upgrade"},
			},
		},
		{
			name:        "qualified tag in a different atespace",
			templateRef: "counter",
			tag:         "other-atespace/before-upgrade",
			want: &ateapi.Actor{
				Metadata:      &ateapi.ResourceMetadata{Atespace: "demo", Name: "my-counter"},
				ActorTemplate: &ateapi.ObjectRef{Atespace: "demo", Name: "counter"},
				SourceTag:     &ateapi.ObjectRef{Atespace: "other-atespace", Name: "before-upgrade"},
			},
		},
		{
			name:        "qualified template in a different atespace",
			templateRef: "shared-templates/counter",
			want: &ateapi.Actor{
				Metadata:      &ateapi.ResourceMetadata{Atespace: "demo", Name: "my-counter"},
				ActorTemplate: &ateapi.ObjectRef{Atespace: "shared-templates", Name: "counter"},
			},
		},
		{name: "malformed template ref", templateRef: "a/b/c", wantErr: true},
		{name: "malformed tag", templateRef: "counter", tag: "a/b/c", wantErr: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := buildCreateActorRequest("my-counter", "demo", test.templateRef, test.tag)
			if (err != nil) != test.wantErr {
				t.Fatalf("buildCreateActorRequest error = %v, wantErr %t", err, test.wantErr)
			}
			if test.wantErr {
				return
			}
			want := &ateapi.CreateActorRequest{Actor: test.want}
			if diff := cmp.Diff(want, got, protocmp.Transform()); diff != "" {
				t.Errorf("request mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestBuildSuspendActorRequest(t *testing.T) {
	tests := []struct {
		name string
		mode ateapi.DurabilityMode
	}{
		{name: "async", mode: ateapi.DurabilityMode_DURABILITY_MODE_ASYNCHRONOUS},
		{name: "sync", mode: ateapi.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := buildSuspendActorRequest(resources.ActorRef{Atespace: "demo", Name: "my-counter"}, test.mode)
			want := &ateapi.SuspendActorRequest{
				Actor:   &ateapi.ObjectRef{Atespace: "demo", Name: "my-counter"},
				Options: &ateapi.SuspendOptions{Mode: test.mode},
			}
			if diff := cmp.Diff(want, got, protocmp.Transform()); diff != "" {
				t.Errorf("request mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestParseSuspendMode(t *testing.T) {
	tests := []struct {
		name    string
		mode    string
		want    ateapi.DurabilityMode
		wantErr string
	}{
		{name: "async", mode: "async", want: ateapi.DurabilityMode_DURABILITY_MODE_ASYNCHRONOUS},
		{name: "sync", mode: "sync", want: ateapi.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS},
		{name: "empty", mode: "", wantErr: `invalid --mode "": must be one of async, sync`},
		{name: "unknown", mode: "durable", wantErr: `invalid --mode "durable": must be one of async, sync`},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := parseSuspendMode(test.mode)
			if test.wantErr != "" {
				if err == nil || err.Error() != test.wantErr {
					t.Fatalf("got err %v, want %q", err, test.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != test.want {
				t.Errorf("got %v, want %v", got, test.want)
			}
		})
	}
}

func TestSuspendActorModeFlagDefault(t *testing.T) {
	flag := suspendActorCmd.Flags().Lookup("mode")
	if flag == nil {
		t.Fatal("suspend actor has no --mode flag")
	}
	if got, want := flag.DefValue, suspendModeAsync; got != want {
		t.Errorf("--mode default = %q, want %q", got, want)
	}
}

func TestParseWorkerSelector(t *testing.T) {
	tests := []struct {
		name    string
		raw     string
		want    *ateapi.Selector
		wantErr string
	}{
		{
			name: "empty string clears selector",
			raw:  "",
			want: nil,
		},
		{
			name: "single label",
			raw:  "tier=paid",
			want: &ateapi.Selector{MatchLabels: map[string]string{"tier": "paid"}},
		},
		{
			name: "multiple labels with prefixed key and empty value",
			raw:  "ate.dev/pool=fast,tier=paid,empty=",
			want: &ateapi.Selector{MatchLabels: map[string]string{
				"ate.dev/pool": "fast",
				"tier":         "paid",
				"empty":        "",
			}},
		},
		{
			name: "exactly 10 labels is allowed",
			raw:  "k1=v1,k2=v2,k3=v3,k4=v4,k5=v5,k6=v6,k7=v7,k8=v8,k9=v9,k10=v10",
			want: &ateapi.Selector{MatchLabels: map[string]string{
				"k1": "v1", "k2": "v2", "k3": "v3", "k4": "v4", "k5": "v5",
				"k6": "v6", "k7": "v7", "k8": "v8", "k9": "v9", "k10": "v10",
			}},
		},
		{
			name:    "more than 10 labels is rejected",
			raw:     "k1=v1,k2=v2,k3=v3,k4=v4,k5=v5,k6=v6,k7=v7,k8=v8,k9=v9,k10=v10,k11=v11",
			wantErr: "at most 10 labels are allowed, got 11",
		},
		{
			name:    "missing equals sign",
			raw:     "tier",
			wantErr: `entry "tier" must be in key=value format`,
		},
		{
			name:    "trailing comma produces empty entry",
			raw:     "tier=paid,",
			wantErr: `entry "" must be in key=value format`,
		},
		{
			name:    "duplicate key",
			raw:     "tier=free,tier=paid",
			wantErr: `duplicate label key "tier"`,
		},
		{
			name:    "invalid label key",
			raw:     "bad key!=paid",
			wantErr: `invalid label key "bad key!"`,
		},
		{
			name:    "invalid label value",
			raw:     "tier=not valid!",
			wantErr: `invalid label value "not valid!" for key "tier"`,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parseWorkerSelector(tc.raw)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("parseWorkerSelector(%q) error = %v, want substring %q", tc.raw, err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("parseWorkerSelector(%q) unexpected error: %v", tc.raw, err)
			}
			if diff := cmp.Diff(tc.want, got, protocmp.Transform()); diff != "" {
				t.Errorf("parseWorkerSelector(%q) mismatch (-want +got):\n%s", tc.raw, diff)
			}
		})
	}
}

type fakeActorUpdater struct {
	actor     *ateapi.Actor
	getErr    error
	updateErr error

	getCalls  int
	updateReq *ateapi.UpdateActorRequest
}

func (f *fakeActorUpdater) GetActor(_ context.Context, _ *ateapi.GetActorRequest, _ ...grpc.CallOption) (*ateapi.Actor, error) {
	f.getCalls++
	if f.getErr != nil {
		return nil, f.getErr
	}
	return proto.Clone(f.actor).(*ateapi.Actor), nil
}

func (f *fakeActorUpdater) UpdateActor(_ context.Context, in *ateapi.UpdateActorRequest, _ ...grpc.CallOption) (*ateapi.Actor, error) {
	f.updateReq = in
	if f.updateErr != nil {
		return nil, f.updateErr
	}
	updated := proto.Clone(in.GetActor()).(*ateapi.Actor)
	updated.Metadata.Version++
	return updated, nil
}

func TestUpdateActor(t *testing.T) {
	baseActor := func() *ateapi.Actor {
		return &ateapi.Actor{
			Metadata: &ateapi.ResourceMetadata{
				Atespace: "demo",
				Name:     "my-counter",
				Uid:      "8ba9b6ee-2e1a-4c0f-9f4e-2f0a0f1c3d55",
				Version:  3,
			},
			ActorTemplate:  &ateapi.ObjectRef{Atespace: "demo", Name: "counter-v1"},
			WorkerSelector: &ateapi.Selector{MatchLabels: map[string]string{"tier": "free"}},
			SourceTag:      &ateapi.ObjectRef{Atespace: "demo", Name: "seed-tag"},
			Status:         &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_SUSPENDED},
		}
	}

	tests := []struct {
		name         string
		mutate       func(*ateapi.Actor)
		wantTemplate *ateapi.ObjectRef
		wantSelector *ateapi.Selector
	}{
		{
			name: "repoint template keeps worker selector",
			mutate: func(a *ateapi.Actor) {
				a.ActorTemplate = &ateapi.ObjectRef{Atespace: "shared", Name: "counter-v2"}
			},
			wantTemplate: &ateapi.ObjectRef{Atespace: "shared", Name: "counter-v2"},
			wantSelector: &ateapi.Selector{MatchLabels: map[string]string{"tier": "free"}},
		},
		{
			name: "update worker selector keeps template",
			mutate: func(a *ateapi.Actor) {
				a.WorkerSelector = &ateapi.Selector{MatchLabels: map[string]string{"tier": "paid", "env": "prod"}}
			},
			wantTemplate: &ateapi.ObjectRef{Atespace: "demo", Name: "counter-v1"},
			wantSelector: &ateapi.Selector{MatchLabels: map[string]string{"tier": "paid", "env": "prod"}},
		},
		{
			name:         "nil worker selector clears existing selector",
			mutate:       func(a *ateapi.Actor) { a.WorkerSelector = nil },
			wantTemplate: &ateapi.ObjectRef{Atespace: "demo", Name: "counter-v1"},
			wantSelector: nil,
		},
		{
			name: "update both template and worker selector",
			mutate: func(a *ateapi.Actor) {
				a.ActorTemplate = &ateapi.ObjectRef{Atespace: "demo", Name: "counter-v2"}
				a.WorkerSelector = &ateapi.Selector{MatchLabels: map[string]string{"tier": "paid"}}
			},
			wantTemplate: &ateapi.ObjectRef{Atespace: "demo", Name: "counter-v2"},
			wantSelector: &ateapi.Selector{MatchLabels: map[string]string{"tier": "paid"}},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			client := &fakeActorUpdater{actor: baseActor()}
			ref := &ateapi.ObjectRef{Atespace: "demo", Name: "my-counter"}

			got, err := updateActor(context.Background(), client, ref, tc.mutate)
			if err != nil {
				t.Fatalf("updateActor() unexpected error: %v", err)
			}
			if client.getCalls != 1 {
				t.Errorf("GetActor called %d times, want 1", client.getCalls)
			}

			want := baseActor()
			want.ActorTemplate = tc.wantTemplate
			want.WorkerSelector = tc.wantSelector
			want.Metadata.Version = 4
			if diff := cmp.Diff(want, got, protocmp.Transform()); diff != "" {
				t.Errorf("updated actor mismatch (-want +got):\n%s", diff)
			}
		})
	}

	t.Run("GetActor error is propagated", func(t *testing.T) {
		client := &fakeActorUpdater{getErr: status.Error(codes.NotFound, "not found")}
		ref := &ateapi.ObjectRef{Atespace: "demo", Name: "my-counter"}
		_, err := updateActor(context.Background(), client, ref, func(*ateapi.Actor) {})
		if status.Code(err) != codes.NotFound {
			t.Fatalf("updateActor() error = %v, want NotFound", err)
		}
		if client.updateReq != nil {
			t.Errorf("UpdateActor called after GetActor failed")
		}
	})

	t.Run("UpdateActor error is propagated", func(t *testing.T) {
		client := &fakeActorUpdater{
			actor:     baseActor(),
			updateErr: status.Error(codes.FailedPrecondition, "actor must be SUSPENDED"),
		}
		ref := &ateapi.ObjectRef{Atespace: "demo", Name: "my-counter"}
		_, err := updateActor(context.Background(), client, ref, func(*ateapi.Actor) {})
		if status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("updateActor() error = %v, want FailedPrecondition", err)
		}
	})
}

func TestFilterAndDisplayLogLine(t *testing.T) {
	tests := []struct {
		name        string
		line        string
		target      resources.ActorRef
		uid         string
		source      string
		container   string
		wantMatched bool
		wantOutput  string
	}{
		{
			name:        "matching actor, JSON log with RFC3339Nano",
			line:        `{"time":"2026-05-16T01:03:38.602878302Z","level":"info","msg":"Count","logging.googleapis.com/labels":{"ate.atespace":"space-1","ate.actor.name":"act-1"}}`,
			target:      resources.ActorRef{Atespace: "space-1", Name: "act-1"},
			wantMatched: true,
			wantOutput:  `{"time":"2026-05-16T01:03:38.602878302Z","level":"info","msg":"Count"}`,
		},
		{
			name:        "matching actor, plain text log",
			line:        `{"time":"2026-05-16T01:03:38Z","message":"Hello","logging.googleapis.com/labels":{"ate.atespace":"space-1","ate.actor.name":"act-1"}}`,
			target:      resources.ActorRef{Atespace: "space-1", Name: "act-1"},
			wantMatched: true,
			wantOutput:  `{"time":"2026-05-16T01:03:38Z","message":"Hello"}`,
		},
		{
			name:        "matching actor, JSON log with no timestamp fallback",
			line:        `{"level":"error","msg":"Failed","logging.googleapis.com/labels":{"ate.atespace":"space-1","ate.actor.name":"act-1"}}`,
			target:      resources.ActorRef{Atespace: "space-1", Name: "act-1"},
			wantMatched: true,
			wantOutput:  `{"level":"error","msg":"Failed"}`,
		},
		{
			name:        "matching actor, fallback to standard labels key",
			line:        `{"time":"2026-05-16T01:03:38.602878302Z","level":"info","msg":"Count","labels":{"ate.atespace":"space-1","ate.actor.name":"act-1"}}`,
			target:      resources.ActorRef{Atespace: "space-1", Name: "act-1"},
			wantMatched: true,
			wantOutput:  `{"time":"2026-05-16T01:03:38.602878302Z","level":"info","msg":"Count"}`,
		},
		{
			name:        "non-matching actor",
			line:        `{"time":"2026-05-16T01:03:38Z","message":"Hello world","logging.googleapis.com/labels":{"ate.atespace":"space-1","ate.actor.name":"act-2"}}`,
			target:      resources.ActorRef{Atespace: "space-1", Name: "act-1"},
			wantMatched: false,
			wantOutput:  "",
		},
		{
			name:        "same actor name in a different atespace",
			line:        `{"time":"2026-05-16T01:03:38Z","message":"Hello world","logging.googleapis.com/labels":{"ate.atespace":"space-2","ate.actor.name":"act-1"}}`,
			target:      resources.ActorRef{Atespace: "space-1", Name: "act-1"},
			wantMatched: false,
			wantOutput:  "",
		},
		{
			name:        "matching actor name without atespace label",
			line:        `{"time":"2026-05-16T01:03:38Z","message":"Hello world","logging.googleapis.com/labels":{"ate.actor.name":"act-1"}}`,
			target:      resources.ActorRef{Atespace: "space-1", Name: "act-1"},
			wantMatched: false,
			wantOutput:  "",
		},
		{
			name:        "empty target atespace does not match empty atespace label",
			line:        `{"time":"2026-05-16T01:03:38Z","message":"Hello world","logging.googleapis.com/labels":{"ate.atespace":"","ate.actor.name":"act-1"}}`,
			target:      resources.ActorRef{Atespace: "", Name: "act-1"},
			wantMatched: false,
			wantOutput:  "",
		},
		{
			name:        "empty target actor name does not match empty name label",
			line:        `{"time":"2026-05-16T01:03:38Z","message":"Hello world","logging.googleapis.com/labels":{"ate.atespace":"space-1","ate.actor.name":""}}`,
			target:      resources.ActorRef{Atespace: "space-1", Name: ""},
			wantMatched: false,
			wantOutput:  "",
		},
		{
			name:        "invalid json line",
			line:        "not a json line",
			target:      resources.ActorRef{Atespace: "space-1", Name: "act-1"},
			wantMatched: false,
			wantOutput:  "",
		},
		{
			name:        "matching actor, flat JSON log",
			line:        `{"time":"2026-05-16T01:03:38Z","level":"info","msg":"Hello","traceID":"abc-123","err":"timeout","logging.googleapis.com/labels":{"ate.atespace":"space-1","ate.actor.name":"act-1"}}`,
			target:      resources.ActorRef{Atespace: "space-1", Name: "act-1"},
			wantMatched: true,
			wantOutput:  `{"time":"2026-05-16T01:03:38Z","err":"timeout","level":"info","msg":"Hello","traceID":"abc-123"}`,
		},
		{
			name:        "matching actor, severity and message keys",
			line:        `{"time":"2026-05-16T01:03:38Z","severity":"error","message":"Disk full","custom_tag":"alert","logging.googleapis.com/labels":{"ate.atespace":"space-1","ate.actor.name":"act-1"}}`,
			target:      resources.ActorRef{Atespace: "space-1", Name: "act-1"},
			wantMatched: true,
			wantOutput:  `{"time":"2026-05-16T01:03:38Z","custom_tag":"alert","message":"Disk full","severity":"error"}`,
		},
		{
			name:        "matching actor, 2-field structured log without time",
			line:        `{"message":"login failed","code":401,"logging.googleapis.com/labels":{"ate.atespace":"space-1","ate.actor.name":"act-1"}}`,
			target:      resources.ActorRef{Atespace: "space-1", Name: "act-1"},
			wantMatched: true,
			wantOutput:  `{"code":401,"message":"login failed"}`,
		},
		{
			name:        "matching actor, JSON log with custom application labels",
			line:        `{"time":"2026-05-16T01:03:38Z","level":"info","msg":"Hello","logging.googleapis.com/labels":{"ate.atespace":"space-1","ate.actor.name":"act-1","app":"my-app"}}`,
			target:      resources.ActorRef{Atespace: "space-1", Name: "act-1"},
			wantMatched: true,
			wantOutput:  `{"time":"2026-05-16T01:03:38Z","level":"info","logging.googleapis.com/labels":{"app":"my-app"},"msg":"Hello"}`,
		},
		{
			// worker drops these at the producer; the CLI strips the whole reserved
			// namespace too, so a label that reached the stream some other way is
			// never printed as platform attribution.
			name:        "matching actor, label in substrate's reserved namespace is stripped",
			line:        `{"time":"2026-05-16T01:03:38Z","msg":"Hello","logging.googleapis.com/labels":{"ate.atespace":"space-1","ate.actor.name":"act-1","ate.tenant":"forged","app":"my-app"}}`,
			target:      resources.ActorRef{Atespace: "space-1", Name: "act-1"},
			wantMatched: true,
			wantOutput:  `{"time":"2026-05-16T01:03:38Z","logging.googleapis.com/labels":{"app":"my-app"},"msg":"Hello"}`,
		},
		{
			name:        "no filter shows a container line",
			line:        `{"time":"2026-05-16T01:03:38Z","level":"info","msg":"hi","logging.googleapis.com/labels":{"ate.atespace":"space-1","ate.actor.name":"act-1","ate.actor.container.name":"counter"}}`,
			target:      resources.ActorRef{Atespace: "space-1", Name: "act-1"},
			wantMatched: true,
			wantOutput:  `{"time":"2026-05-16T01:03:38Z","level":"info","msg":"hi"}`,
		},
		{
			name:        "container filter matches the named container",
			line:        `{"time":"2026-05-16T01:03:38Z","level":"info","msg":"hi","logging.googleapis.com/labels":{"ate.atespace":"space-1","ate.actor.name":"act-1","ate.actor.container.name":"counter"}}`,
			target:      resources.ActorRef{Atespace: "space-1", Name: "act-1"},
			container:   "counter",
			wantMatched: true,
			wantOutput:  `{"time":"2026-05-16T01:03:38Z","level":"info","msg":"hi"}`,
		},
		{
			name:        "no filter excludes sandbox diagnostics",
			line:        `{"time":"2026-05-16T01:03:38Z","message":"Args: [runsc create _sandbox]","labels":{"ate.atespace":"space-1","ate.actor.name":"act-1","ate.actor.container.name":"_sandbox"}}`,
			target:      resources.ActorRef{Atespace: "space-1", Name: "act-1"},
			wantMatched: false,
		},
		{
			name:        "explicit sandbox filter shows runsc diagnostics",
			line:        `{"time":"2026-05-16T01:03:38Z","message":"Args: [runsc create _sandbox]","logging.googleapis.com/labels":{"ate.atespace":"space-1","ate.actor.name":"act-1","ate.actor.container.name":"_sandbox"}}`,
			target:      resources.ActorRef{Atespace: "space-1", Name: "act-1"},
			container:   "_sandbox",
			wantMatched: true,
			wantOutput:  `{"time":"2026-05-16T01:03:38Z","message":"Args: [runsc create _sandbox]"}`,
		},
		{
			name:        "application filter excludes sandbox diagnostics",
			line:        `{"time":"2026-05-16T01:03:38Z","message":"Args: [runsc create _sandbox]","logging.googleapis.com/labels":{"ate.atespace":"space-1","ate.actor.name":"act-1","ate.actor.container.name":"_sandbox"}}`,
			target:      resources.ActorRef{Atespace: "space-1", Name: "act-1"},
			container:   "counter",
			wantMatched: false,
		},
		{
			name:        "no filter shows lifecycle events",
			line:        `{"time":"2026-05-16T01:03:38Z","message":"Actor started","labels":{"ate.atespace":"space-1","ate.actor.name":"act-1"}}`,
			target:      resources.ActorRef{Atespace: "space-1", Name: "act-1"},
			wantMatched: true,
			wantOutput:  `{"time":"2026-05-16T01:03:38Z","message":"Actor started"}`,
		},
		{
			name:        "container filter excludes a different container",
			line:        `{"time":"2026-05-16T01:03:38Z","level":"info","msg":"hi","logging.googleapis.com/labels":{"ate.atespace":"space-1","ate.actor.name":"act-1","ate.actor.container.name":"sidecar"}}`,
			target:      resources.ActorRef{Atespace: "space-1", Name: "act-1"},
			container:   "counter",
			wantMatched: false,
			wantOutput:  "",
		},
		{
			name:        "container filter excludes a lifecycle event",
			line:        `{"time":"2026-05-16T01:03:38Z","message":"Actor started","logging.googleapis.com/labels":{"ate.atespace":"space-1","ate.actor.name":"act-1"}}`,
			target:      resources.ActorRef{Atespace: "space-1", Name: "act-1"},
			container:   "counter",
			wantMatched: false,
			wantOutput:  "",
		},
		{
			name:        "source=all shows a lifecycle event",
			line:        `{"time":"2026-05-16T01:03:38Z","message":"Actor started","logging.googleapis.com/labels":{"ate.atespace":"space-1","ate.actor.name":"act-1"}}`,
			target:      resources.ActorRef{Atespace: "space-1", Name: "act-1"},
			source:      "all",
			wantMatched: true,
			wantOutput:  `{"time":"2026-05-16T01:03:38Z","message":"Actor started"}`,
		},
		{
			name:        "source=lifecycle shows a lifecycle event",
			line:        `{"time":"2026-05-16T01:03:38Z","message":"Actor checkpointing","logging.googleapis.com/labels":{"ate.atespace":"space-1","ate.actor.name":"act-1"}}`,
			target:      resources.ActorRef{Atespace: "space-1", Name: "act-1"},
			source:      "lifecycle",
			wantMatched: true,
			wantOutput:  `{"time":"2026-05-16T01:03:38Z","message":"Actor checkpointing"}`,
		},
		{
			name:        "source=lifecycle excludes a container line",
			line:        `{"time":"2026-05-16T01:03:38Z","level":"info","msg":"hi","logging.googleapis.com/labels":{"ate.atespace":"space-1","ate.actor.name":"act-1","ate.actor.container.name":"counter"}}`,
			target:      resources.ActorRef{Atespace: "space-1", Name: "act-1"},
			source:      "lifecycle",
			wantMatched: false,
			wantOutput:  "",
		},
		{
			name:        "source=lifecycle excludes another actor's lifecycle event",
			line:        `{"time":"2026-05-16T01:03:38Z","message":"Actor started","logging.googleapis.com/labels":{"ate.atespace":"space-1","ate.actor.name":"act-2"}}`,
			target:      resources.ActorRef{Atespace: "space-1", Name: "act-1"},
			source:      "lifecycle",
			wantMatched: false,
			wantOutput:  "",
		},
		{
			name:        "same UID",
			line:        `{"time":"2026-05-16T01:03:38Z","message":"Hello","logging.googleapis.com/labels":{"ate.atespace":"space-1","ate.actor.name":"act-1","ate.actor.uid":"uid-2"}}`,
			target:      resources.ActorRef{Atespace: "space-1", Name: "act-1"},
			uid:         "uid-2",
			wantMatched: true,
			wantOutput:  `{"time":"2026-05-16T01:03:38Z","message":"Hello"}`,
		},
		{
			name:   "deleted actor with the same name",
			line:   `{"time":"2026-05-16T01:03:38Z","message":"Hello","logging.googleapis.com/labels":{"ate.atespace":"space-1","ate.actor.name":"act-1","ate.actor.uid":"uid-1"}}`,
			target: resources.ActorRef{Atespace: "space-1", Name: "act-1"},
			uid:    "uid-2",
		},
		{
			name:   "line without a UID",
			line:   `{"time":"2026-05-16T01:03:38Z","message":"Hello","logging.googleapis.com/labels":{"ate.atespace":"space-1","ate.actor.name":"act-1"}}`,
			target: resources.ActorRef{Atespace: "space-1", Name: "act-1"},
			uid:    "uid-2",
		},
		{
			name:        "source=containers shows any container's line",
			line:        `{"time":"2026-05-16T01:03:38Z","level":"info","msg":"hi","logging.googleapis.com/labels":{"ate.atespace":"space-1","ate.actor.name":"act-1","ate.actor.container.name":"sidecar"}}`,
			target:      resources.ActorRef{Atespace: "space-1", Name: "act-1"},
			source:      "containers",
			wantMatched: true,
			wantOutput:  `{"time":"2026-05-16T01:03:38Z","level":"info","msg":"hi"}`,
		},
		{
			name:        "source=containers excludes a lifecycle event",
			line:        `{"time":"2026-05-16T01:03:38Z","message":"Actor restored","logging.googleapis.com/labels":{"ate.atespace":"space-1","ate.actor.name":"act-1"}}`,
			target:      resources.ActorRef{Atespace: "space-1", Name: "act-1"},
			source:      "containers",
			wantMatched: false,
			wantOutput:  "",
		},
		{
			name:        "source=containers with container filter keeps only the named container",
			line:        `{"time":"2026-05-16T01:03:38Z","level":"info","msg":"hi","logging.googleapis.com/labels":{"ate.atespace":"space-1","ate.actor.name":"act-1","ate.actor.container.name":"sidecar"}}`,
			target:      resources.ActorRef{Atespace: "space-1", Name: "act-1"},
			source:      "containers",
			container:   "counter",
			wantMatched: false,
			wantOutput:  "",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var outBuf bytes.Buffer
			var errBuf bytes.Buffer
			matched := filterAndDisplayLogLine(tc.line, logLineFilter{target: tc.target, uid: tc.uid, source: logSource(tc.source), container: tc.container}, &outBuf, &errBuf)

			if matched != tc.wantMatched {
				t.Errorf("got matched = %v, want %v", matched, tc.wantMatched)
			}

			gotOutput := strings.TrimSpace(outBuf.String())
			if gotOutput != tc.wantOutput {
				t.Errorf("got output %q, want %q", gotOutput, tc.wantOutput)
			}
			if errBuf.Len() != 0 {
				t.Errorf("got unexpected error output %q", errBuf.String())
			}
		})
	}
}

func TestNewLogLineFilter(t *testing.T) {
	target := resources.ActorRef{Atespace: "space-1", Name: "act-1"}

	tests := []struct {
		name      string
		source    string
		container string
		wantErr   string
	}{
		{name: "explicit empty source", source: "", wantErr: `invalid --source ""`},
		{name: "all", source: "all"},
		{name: "containers", source: "containers"},
		{name: "lifecycle", source: "lifecycle"},
		{name: "all with container", source: "all", container: "counter"},
		{name: "containers with container", source: "containers", container: "counter"},
		{name: "lifecycle with container", source: "lifecycle", container: "counter", wantErr: "--container cannot be combined with --source=lifecycle"},
		{name: "unknown source", source: "supervisor", wantErr: `invalid --source "supervisor"`},
		{name: "source is case-sensitive", source: "Lifecycle", wantErr: `invalid --source "Lifecycle"`},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := newLogLineFilter(target, tc.source, tc.container)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("got err %v, want it to contain %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			want := logLineFilter{target: target, source: logSource(tc.source), container: tc.container}
			if got != want {
				t.Errorf("got %+v, want %+v", got, want)
			}
		})
	}
}

type mockAteAPIClient struct {
	GetActorFunc func(ctx context.Context, in *ateapi.GetActorRequest, opts ...grpc.CallOption) (*ateapi.Actor, error)
	CloseCalls   int
}

func (m *mockAteAPIClient) GetActor(ctx context.Context, in *ateapi.GetActorRequest, opts ...grpc.CallOption) (*ateapi.Actor, error) {
	if m.GetActorFunc != nil {
		return m.GetActorFunc(ctx, in, opts...)
	}
	return nil, fmt.Errorf("GetActorFunc not implemented")
}

func (m *mockAteAPIClient) Close() {
	m.CloseCalls++
}

type mockPodLogsStreamer struct {
	StreamLogsFunc func(ctx context.Context, namespace, podName string, opts *corev1.PodLogOptions) (io.ReadCloser, error)
}

func (m *mockPodLogsStreamer) StreamLogs(ctx context.Context, namespace, podName string, opts *corev1.PodLogOptions) (io.ReadCloser, error) {
	if m.StreamLogsFunc != nil {
		return m.StreamLogsFunc(ctx, namespace, podName, opts)
	}
	return nil, fmt.Errorf("StreamLogsFunc not implemented")
}

func TestLogsActorRunner_Run_OneShotSuccess(t *testing.T) {
	actorName := "act-123"
	podName := "pod-xyz"
	namespace := "ns-abc"

	mockAPI := &mockAteAPIClient{
		GetActorFunc: func(ctx context.Context, in *ateapi.GetActorRequest, opts ...grpc.CallOption) (*ateapi.Actor, error) {
			if in.GetActor().GetName() != actorName {
				return nil, fmt.Errorf("unexpected actor name: %s", in.GetActor().GetName())
			}
			return &ateapi.Actor{
				Metadata: &ateapi.ResourceMetadata{Name: actorName, Uid: "uid-2"},
				Status: &ateapi.ActorStatus{
					State: ateapi.ActorState_ACTOR_STATE_RUNNING,
					WorkerAssignment: &ateapi.WorkerAssignment{
						WorkerPod:       podName,
						WorkerNamespace: namespace,
					},
				},
			}, nil
		},
	}

	// The first line is from a deleted actor with the same name.
	logLine := `{"time":"2026-05-16T01:03:37Z","level":"info","msg":"Goodbye","logging.googleapis.com/labels":{"ate.atespace":"space-1","ate.actor.name":"act-123","ate.actor.uid":"uid-1"}}` + "\n" +
		`{"time":"2026-05-16T01:03:38Z","level":"info","msg":"Hello world","logging.googleapis.com/labels":{"ate.atespace":"space-1","ate.actor.name":"act-123","ate.actor.uid":"uid-2"}}`
	mockStreamer := &mockPodLogsStreamer{
		StreamLogsFunc: func(ctx context.Context, ns, name string, opts *corev1.PodLogOptions) (io.ReadCloser, error) {
			if ns != namespace || name != podName {
				return nil, fmt.Errorf("unexpected pod %s/%s", ns, name)
			}
			if opts.Follow {
				return nil, fmt.Errorf("expected follow to be false in one-shot mode")
			}
			return io.NopCloser(strings.NewReader(logLine + "\n")), nil
		},
	}

	var stdout, stderr bytes.Buffer
	runner := &LogsActorRunner{
		apiClient: mockAPI,
		actorRef:  resources.ActorRef{Atespace: "space-1", Name: actorName},
		filter:    logLineFilter{target: resources.ActorRef{Atespace: "space-1", Name: actorName}},
		streamer:  mockStreamer,
		stdout:    &stdout,
		stderr:    &stderr,
		follow:    false,
	}

	err := runner.Run(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if mockAPI.CloseCalls != 1 {
		t.Errorf("expected Close to be called once, got %d", mockAPI.CloseCalls)
	}

	gotOutput := strings.TrimSpace(stdout.String())
	wantOutput := `{"time":"2026-05-16T01:03:38Z","level":"info","msg":"Hello world"}`
	if gotOutput != wantOutput {
		t.Errorf("got stdout %q, want %q", gotOutput, wantOutput)
	}
}

// TestLogsActorRunner_Run_OneShot_SourceFilter exercises the --source and
// --container selection against one stream that interleaves two containers
// and lifecycle events.
func TestLogsActorRunner_Run_OneShot_SourceFilter(t *testing.T) {
	actorName := "act-123"

	startedLine := `{"time":"2026-05-16T01:03:37Z","message":"Actor started","logging.googleapis.com/labels":{"ate.atespace":"space-1","ate.actor.name":"act-123"}}`
	counterLine := `{"time":"2026-05-16T01:03:38Z","level":"info","msg":"from counter","logging.googleapis.com/labels":{"ate.atespace":"space-1","ate.actor.name":"act-123","ate.actor.container.name":"counter"}}`
	sidecarLine := `{"time":"2026-05-16T01:03:39Z","level":"info","msg":"from sidecar","logging.googleapis.com/labels":{"ate.atespace":"space-1","ate.actor.name":"act-123","ate.actor.container.name":"sidecar"}}`
	sandboxLine := `{"time":"2026-05-16T01:03:39Z","message":"Args: [runsc create _sandbox]","logging.googleapis.com/labels":{"ate.atespace":"space-1","ate.actor.name":"act-123","ate.actor.container.name":"_sandbox"}}`
	checkpointingLine := `{"time":"2026-05-16T01:03:40Z","message":"Actor checkpointing","logging.googleapis.com/labels":{"ate.atespace":"space-1","ate.actor.name":"act-123"}}`
	stream := strings.Join([]string{startedLine, counterLine, sidecarLine, sandboxLine, checkpointingLine}, "\n") + "\n"

	tests := []struct {
		name       string
		source     string
		container  string
		wantOutput []string
	}{
		{
			name:       "no filter shows application and lifecycle logs",
			wantOutput: []string{"Actor started", "from counter", "from sidecar", "Actor checkpointing"},
		},
		{
			name:       "source=all excludes sandbox diagnostics",
			source:     "all",
			wantOutput: []string{"Actor started", "from counter", "from sidecar", "Actor checkpointing"},
		},
		{
			name:       "container filter",
			container:  "counter",
			wantOutput: []string{"from counter"},
		},
		{
			name:       "explicit sandbox filter",
			container:  "_sandbox",
			wantOutput: []string{"Args: [runsc create _sandbox]"},
		},
		{
			name:       "source=containers with explicit sandbox filter",
			source:     "containers",
			container:  "_sandbox",
			wantOutput: []string{"Args: [runsc create _sandbox]"},
		},
		{
			name:       "source=containers drops lifecycle events",
			source:     "containers",
			wantOutput: []string{"from counter", "from sidecar"},
		},
		{
			name:       "source=containers with container filter",
			source:     "containers",
			container:  "sidecar",
			wantOutput: []string{"from sidecar"},
		},
		{
			name:       "source=lifecycle keeps only lifecycle events",
			source:     "lifecycle",
			wantOutput: []string{"Actor started", "Actor checkpointing"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mockAPI := &mockAteAPIClient{
				GetActorFunc: func(ctx context.Context, in *ateapi.GetActorRequest, opts ...grpc.CallOption) (*ateapi.Actor, error) {
					return &ateapi.Actor{
						Metadata: &ateapi.ResourceMetadata{Name: actorName},
						Status: &ateapi.ActorStatus{
							State: ateapi.ActorState_ACTOR_STATE_RUNNING,
							WorkerAssignment: &ateapi.WorkerAssignment{
								WorkerPod:       "pod-xyz",
								WorkerNamespace: "ns-abc",
							},
						},
					}, nil
				},
			}
			streamCalls := 0
			mockStreamer := &mockPodLogsStreamer{
				StreamLogsFunc: func(ctx context.Context, ns, name string, opts *corev1.PodLogOptions) (io.ReadCloser, error) {
					streamCalls++
					return io.NopCloser(strings.NewReader(stream)), nil
				},
			}

			var stdout, stderr bytes.Buffer
			runner := &LogsActorRunner{
				apiClient: mockAPI,
				actorRef:  resources.ActorRef{Atespace: "space-1", Name: actorName},
				streamer:  mockStreamer,
				stdout:    &stdout,
				stderr:    &stderr,
				filter:    logLineFilter{target: resources.ActorRef{Atespace: "space-1", Name: actorName}, source: logSource(tc.source), container: tc.container},
			}

			err := runner.Run(context.Background())
			if mockAPI.CloseCalls != 1 {
				t.Errorf("api client Close called %d times, want 1", mockAPI.CloseCalls)
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if streamCalls != 1 {
				t.Errorf("streamed %d times, want 1", streamCalls)
			}

			var gotLines []string
			if got := strings.TrimSpace(stdout.String()); got != "" {
				gotLines = strings.Split(got, "\n")
			}
			if len(gotLines) != len(tc.wantOutput) {
				t.Fatalf("got %d lines %q, want %d", len(gotLines), gotLines, len(tc.wantOutput))
			}
			for i, want := range tc.wantOutput {
				if !strings.Contains(gotLines[i], want) {
					t.Errorf("line %d = %q, want it to contain %q", i, gotLines[i], want)
				}
			}
		})
	}
}

func TestLogsActorRunner_Run_OneShot_ActorNotRunning(t *testing.T) {
	const notRunning = "actor space-1/act-123 is not currently running on any worker pod"
	crashTime := timestamppb.New(time.Date(2026, 11, 27, 16, 0, 0, 0, time.FixedZone("UTC+8", 8*60*60)))

	tests := []struct {
		name    string
		status  *ateapi.ActorStatus
		wantErr string
	}{
		{
			name:    "suspended",
			status:  &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_SUSPENDED},
			wantErr: notRunning + " (state=ACTOR_STATE_SUSPENDED)",
		},
		{
			name: "crashed with time and message",
			status: &ateapi.ActorStatus{
				State: ateapi.ActorState_ACTOR_STATE_CRASHED,
				Crash: &ateapi.ActorCrash{Message: "worker pod lost", CrashTime: crashTime},
			},
			wantErr: notRunning + " (state=ACTOR_STATE_CRASHED): crashed at 2026-11-27T08:00:00Z: worker pod lost",
		},
		{
			name: "crashed without time",
			status: &ateapi.ActorStatus{
				State: ateapi.ActorState_ACTOR_STATE_CRASHED,
				Crash: &ateapi.ActorCrash{Message: "worker pod lost"},
			},
			wantErr: notRunning + " (state=ACTOR_STATE_CRASHED): worker pod lost",
		},
		{
			name: "crashed with invalid time",
			status: &ateapi.ActorStatus{
				State: ateapi.ActorState_ACTOR_STATE_CRASHED,
				Crash: &ateapi.ActorCrash{Message: "worker pod lost", CrashTime: &timestamppb.Timestamp{Nanos: -1}},
			},
			wantErr: notRunning + " (state=ACTOR_STATE_CRASHED): worker pod lost",
		},
		{
			name: "crashed without message",
			status: &ateapi.ActorStatus{
				State: ateapi.ActorState_ACTOR_STATE_CRASHED,
				Crash: &ateapi.ActorCrash{CrashTime: crashTime},
			},
			wantErr: notRunning + " (state=ACTOR_STATE_CRASHED): crashed at 2026-11-27T08:00:00Z",
		},
		{
			name:    "crashed with nil crash",
			status:  &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_CRASHED},
			wantErr: notRunning + " (state=ACTOR_STATE_CRASHED)",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mockAPI := &mockAteAPIClient{
				GetActorFunc: func(ctx context.Context, in *ateapi.GetActorRequest, opts ...grpc.CallOption) (*ateapi.Actor, error) {
					return &ateapi.Actor{
						Metadata: &ateapi.ResourceMetadata{Name: "act-123"},
						Status:   tc.status,
					}, nil
				},
			}
			mockStreamer := &mockPodLogsStreamer{
				StreamLogsFunc: func(ctx context.Context, ns, name string, opts *corev1.PodLogOptions) (io.ReadCloser, error) {
					return nil, fmt.Errorf("StreamLogs should not be called")
				},
			}

			var stdout, stderr bytes.Buffer
			runner := &LogsActorRunner{
				apiClient: mockAPI,
				actorRef:  resources.ActorRef{Atespace: "space-1", Name: "act-123"},
				filter:    logLineFilter{target: resources.ActorRef{Atespace: "space-1", Name: "act-123"}},
				streamer:  mockStreamer,
				stdout:    &stdout,
				stderr:    &stderr,
				follow:    false,
			}

			err := runner.Run(context.Background())
			if err == nil || err.Error() != tc.wantErr {
				t.Errorf("Run() error = %v, want %q", err, tc.wantErr)
			}
			if stdout.Len() != 0 {
				t.Errorf("stdout = %q, want empty", stdout.String())
			}
			if mockAPI.CloseCalls != 1 {
				t.Errorf("expected Close to be called once, got %d", mockAPI.CloseCalls)
			}
		})
	}
}

func TestLogsActorRunner_Run_Follow_SuspendedToRunning(t *testing.T) {
	setVerbosity(t, 0)
	actorName := "act-123"
	podName := "pod-xyz"
	namespace := "ns-abc"

	var getActorCalls int
	var getActorMu sync.Mutex

	mockAPI := &mockAteAPIClient{
		GetActorFunc: func(ctx context.Context, in *ateapi.GetActorRequest, opts ...grpc.CallOption) (*ateapi.Actor, error) {
			getActorMu.Lock()
			defer getActorMu.Unlock()
			getActorCalls++

			if getActorCalls == 1 {
				// First call: suspended
				return &ateapi.Actor{
					Metadata: &ateapi.ResourceMetadata{Name: actorName},
					Status:   &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_SUSPENDED},
				}, nil
			}

			// Subsequent calls: running
			return &ateapi.Actor{
				Metadata: &ateapi.ResourceMetadata{Name: actorName},
				Status: &ateapi.ActorStatus{
					State: ateapi.ActorState_ACTOR_STATE_RUNNING,
					WorkerAssignment: &ateapi.WorkerAssignment{
						WorkerPod:       podName,
						WorkerNamespace: namespace,
					},
				},
			}, nil
		},
	}

	// As the kubelet streams it with Timestamps set.
	logLine := `2026-05-16T01:03:38.500000000Z {"time":"2026-05-16T01:03:38Z","level":"info","msg":"Follow hello","logging.googleapis.com/labels":{"ate.atespace":"space-1","ate.actor.name":"act-123"}}`

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	mockStreamer := &mockPodLogsStreamer{
		StreamLogsFunc: func(streamCtx context.Context, ns, name string, opts *corev1.PodLogOptions) (io.ReadCloser, error) {
			if ns != namespace || name != podName {
				return nil, fmt.Errorf("unexpected pod %s/%s", ns, name)
			}
			if !opts.Follow || !opts.Timestamps {
				return nil, fmt.Errorf("expected follow and timestamps to be set in follow mode")
			}

			// Cancel main context soon to break the outer infinite loop
			go func() {
				time.Sleep(100 * time.Millisecond)
				cancel()
			}()

			if opts.SinceTime != nil {
				return io.NopCloser(strings.NewReader("")), nil
			}

			return io.NopCloser(strings.NewReader(logLine + "\n")), nil
		},
	}

	var stdout, stderr bytes.Buffer
	runner := &LogsActorRunner{
		apiClient:         mockAPI,
		actorRef:          resources.ActorRef{Atespace: "space-1", Name: actorName},
		filter:            logLineFilter{target: resources.ActorRef{Atespace: "space-1", Name: actorName}},
		streamer:          mockStreamer,
		stdout:            &stdout,
		stderr:            &stderr,
		follow:            true,
		pollInterval:      1 * time.Millisecond,
		reconnectInterval: 1 * time.Millisecond,
		tickerInterval:    1 * time.Millisecond,
	}

	err := runner.Run(ctx)
	if err != nil && err != context.Canceled {
		t.Fatalf("unexpected error: %v", err)
	}

	if mockAPI.CloseCalls != 1 {
		t.Errorf("expected Close to be called once, got %d", mockAPI.CloseCalls)
	}

	gotStderr := stderr.String()
	for _, want := range []string{
		"Actor space-1/act-123 is not running (state=ACTOR_STATE_SUSPENDED); waiting for worker assignment...\n",
		fmt.Sprintf("Actor is currently running on pod %s/%s\n", namespace, podName),
	} {
		if !strings.Contains(gotStderr, want) {
			t.Errorf("got stderr %q, want it to contain %q", gotStderr, want)
		}
	}

	gotStdout := strings.TrimSpace(stdout.String())
	wantStdout := `{"time":"2026-05-16T01:03:38Z","level":"info","msg":"Follow hello"}`
	if gotStdout != wantStdout {
		t.Errorf("got stdout %q, want %q", gotStdout, wantStdout)
	}
}

func TestLogsActorRunner_Run_Follow_ActorCrashed(t *testing.T) {
	const actorName = "act-crashed"
	crashed := &ateapi.Actor{
		Metadata: &ateapi.ResourceMetadata{Name: actorName},
		Status: &ateapi.ActorStatus{
			State: ateapi.ActorState_ACTOR_STATE_CRASHED,
			Crash: &ateapi.ActorCrash{
				Message:   "worker pod lost",
				CrashTime: timestamppb.New(time.Date(2026, 11, 27, 8, 0, 0, 0, time.UTC)),
			},
		},
	}
	running := &ateapi.Actor{
		Metadata: &ateapi.ResourceMetadata{Name: actorName},
		Status: &ateapi.ActorStatus{
			State:            ateapi.ActorState_ACTOR_STATE_RUNNING,
			WorkerAssignment: &ateapi.WorkerAssignment{WorkerPod: "pod-1", WorkerNamespace: "ns"},
		},
	}
	const wantErr = "actor space-1/act-crashed is not currently running on any worker pod (state=ACTOR_STATE_CRASHED): crashed at 2026-11-27T08:00:00Z: worker pod lost"

	tests := []struct {
		name          string
		startsRunning bool
		wantStdout    string
	}{
		{name: "crashed before follow"},
		{name: "crashes mid-stream", startsRunning: true, wantStdout: `{"time":"2026-11-27T07:59:59Z","level":"info","msg":"before crash"}` + "\n"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()

			lineRead := make(chan struct{})
			var mu sync.Mutex
			var getActorCalls int
			mockAPI := &mockAteAPIClient{
				GetActorFunc: func(ctx context.Context, in *ateapi.GetActorRequest, opts ...grpc.CallOption) (*ateapi.Actor, error) {
					mu.Lock()
					getActorCalls++
					call := getActorCalls
					mu.Unlock()
					if !tc.startsRunning {
						return crashed, nil
					}
					if call == 1 {
						return running, nil
					}
					select {
					case <-lineRead:
					case <-ctx.Done():
						return nil, ctx.Err()
					}
					return crashed, nil
				},
			}

			var streamCalls int
			mockStreamer := &mockPodLogsStreamer{
				StreamLogsFunc: func(streamCtx context.Context, ns, name string, opts *corev1.PodLogOptions) (io.ReadCloser, error) {
					mu.Lock()
					streamCalls++
					call := streamCalls
					mu.Unlock()
					if !tc.startsRunning || call > 1 {
						return nil, fmt.Errorf("unexpected StreamLogs call %d", call)
					}
					pr, pw := io.Pipe()
					go func() {
						fmt.Fprintln(pw, `{"time":"2026-11-27T07:59:59Z","level":"info","msg":"before crash","logging.googleapis.com/labels":{"ate.atespace":"space-1","ate.actor.name":"act-crashed"}}`)
						close(lineRead)
						<-streamCtx.Done()
						pw.Close()
					}()
					return pr, nil
				},
			}

			var stdout, stderr bytes.Buffer
			runner := &LogsActorRunner{
				apiClient:         mockAPI,
				actorRef:          resources.ActorRef{Atespace: "space-1", Name: actorName},
				filter:            logLineFilter{target: resources.ActorRef{Atespace: "space-1", Name: actorName}},
				streamer:          mockStreamer,
				stdout:            &stdout,
				stderr:            &stderr,
				follow:            true,
				pollInterval:      1 * time.Millisecond,
				reconnectInterval: 1 * time.Millisecond,
				tickerInterval:    1 * time.Millisecond,
			}

			err := runner.Run(ctx)
			if err == nil || err.Error() != wantErr {
				t.Errorf("Run() error = %v, want %q", err, wantErr)
			}
			if got := stdout.String(); got != tc.wantStdout {
				t.Errorf("stdout = %q, want %q", got, tc.wantStdout)
			}
			if !tc.startsRunning && stderr.Len() != 0 {
				t.Errorf("stderr = %q, want empty", stderr.String())
			}
		})
	}
}

func TestLogsActorRunner_Run_Follow_NotFoundActor(t *testing.T) {
	actorName := "act-notfound"

	mockAPI := &mockAteAPIClient{
		GetActorFunc: func(ctx context.Context, in *ateapi.GetActorRequest, opts ...grpc.CallOption) (*ateapi.Actor, error) {
			return nil, status.Error(codes.NotFound, "actor not found")
		},
	}

	mockStreamer := &mockPodLogsStreamer{
		StreamLogsFunc: func(ctx context.Context, ns, name string, opts *corev1.PodLogOptions) (io.ReadCloser, error) {
			return nil, fmt.Errorf("StreamLogs should not be called")
		},
	}

	var stdout, stderr bytes.Buffer
	runner := &LogsActorRunner{
		apiClient:         mockAPI,
		actorRef:          resources.ActorRef{Atespace: "space-1", Name: actorName},
		filter:            logLineFilter{target: resources.ActorRef{Atespace: "space-1", Name: actorName}},
		streamer:          mockStreamer,
		stdout:            &stdout,
		stderr:            &stderr,
		follow:            true,
		pollInterval:      1 * time.Millisecond,
		reconnectInterval: 1 * time.Millisecond,
		tickerInterval:    1 * time.Millisecond,
	}

	err := runner.Run(context.Background())
	if err == nil {
		t.Fatal("expected error, got nil")
	}

	wantErrMsg := "actor space-1/act-notfound not found"
	if !strings.Contains(err.Error(), wantErrMsg) {
		t.Errorf("unexpected error: %v (expected %q)", err, wantErrMsg)
	}
}

func TestLogsActorRunner_Run_Follow_ActorMigration(t *testing.T) {
	actorName := "act-migrate"

	var getActorCalls int
	var getActorMu sync.Mutex

	lineRead := make(chan struct{})

	mockAPI := &mockAteAPIClient{
		GetActorFunc: func(ctx context.Context, in *ateapi.GetActorRequest, opts ...grpc.CallOption) (*ateapi.Actor, error) {
			getActorMu.Lock()
			defer getActorMu.Unlock()
			getActorCalls++

			if getActorCalls == 1 {
				// 1. Initial call for stream 1: pod-1
				return &ateapi.Actor{
					Metadata: &ateapi.ResourceMetadata{Name: actorName},
					Status: &ateapi.ActorStatus{
						State: ateapi.ActorState_ACTOR_STATE_RUNNING,
						WorkerAssignment: &ateapi.WorkerAssignment{
							WorkerPod:       "pod-1",
							WorkerNamespace: "ns",
						},
					},
				}, nil
			}

			// 2. Poll call or reconnect call: pod-2
			// Wait until the first log line is actually read by the scanner to prevent premature cancellation
			select {
			case <-lineRead:
			case <-ctx.Done():
				return nil, ctx.Err()
			}

			return &ateapi.Actor{
				Metadata: &ateapi.ResourceMetadata{Name: actorName},
				Status: &ateapi.ActorStatus{
					State: ateapi.ActorState_ACTOR_STATE_RUNNING,
					WorkerAssignment: &ateapi.WorkerAssignment{
						WorkerPod:       "pod-2",
						WorkerNamespace: "ns",
					},
				},
			}, nil
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var streamCalls int
	var streamMu sync.Mutex

	mockStreamer := &mockPodLogsStreamer{
		StreamLogsFunc: func(streamCtx context.Context, ns, name string, opts *corev1.PodLogOptions) (io.ReadCloser, error) {
			streamMu.Lock()
			defer streamMu.Unlock()
			streamCalls++

			if streamCalls == 1 {
				if name != "pod-1" {
					return nil, fmt.Errorf("expected pod-1, got %s", name)
				}
				// Return a read closer that blocks or keeps stream open
				// So the migration checking ticker gets triggered.
				pr, pw := io.Pipe()
				go func() {
					// write one line and then keep it open
					fmt.Fprintln(pw, `{"time":"2026-05-16T01:03:38Z","level":"info","msg":"line 1 from pod-1","logging.googleapis.com/labels":{"ate.atespace":"space-1","ate.actor.name":"act-migrate"}}`)
					close(lineRead) // guaranteed to have been read because io.Pipe is unbuffered!
					// wait until context is cancelled
					<-streamCtx.Done()
					pw.Close()
				}()
				return pr, nil
			}

			// Reconnection to pod-2!
			if name != "pod-2" {
				return nil, fmt.Errorf("expected pod-2, got %s", name)
			}

			// Now we can cancel the main context to exit the follow loop
			cancel()

			return io.NopCloser(strings.NewReader(`{"time":"2026-05-16T01:03:39Z","level":"info","msg":"line 1 from pod-2","logging.googleapis.com/labels":{"ate.atespace":"space-1","ate.actor.name":"act-migrate"}}` + "\n")), nil
		},
	}

	var stdout, stderr bytes.Buffer
	runner := &LogsActorRunner{
		apiClient:         mockAPI,
		actorRef:          resources.ActorRef{Atespace: "space-1", Name: actorName},
		filter:            logLineFilter{target: resources.ActorRef{Atespace: "space-1", Name: actorName}},
		streamer:          mockStreamer,
		stdout:            &stdout,
		stderr:            &stderr,
		follow:            true,
		pollInterval:      1 * time.Millisecond,
		reconnectInterval: 1 * time.Millisecond,
		tickerInterval:    1 * time.Millisecond,
	}

	err := runner.Run(ctx)
	if err != nil && err != context.Canceled {
		t.Fatalf("unexpected error: %v", err)
	}

	stdoutStr := stdout.String()
	if !strings.Contains(stdoutStr, "line 1 from pod-1") {
		t.Errorf("expected output to contain log from pod-1, got %q", stdoutStr)
	}
	if !strings.Contains(stdoutStr, "line 1 from pod-2") {
		t.Errorf("expected output to contain log from pod-2, got %q", stdoutStr)
	}
}

func TestLogsActorRunner_Run_Follow_ActorSuspendedMidStream(t *testing.T) {
	actorName := "act-suspended-mid"

	var getActorCalls int
	var getActorMu sync.Mutex

	lineRead := make(chan struct{})

	mockAPI := &mockAteAPIClient{
		GetActorFunc: func(ctx context.Context, in *ateapi.GetActorRequest, opts ...grpc.CallOption) (*ateapi.Actor, error) {
			getActorMu.Lock()
			defer getActorMu.Unlock()
			getActorCalls++

			// 1. Initial call: running on pod-1
			if getActorCalls == 1 {
				return &ateapi.Actor{
					Metadata: &ateapi.ResourceMetadata{Name: actorName},
					Status: &ateapi.ActorStatus{
						State: ateapi.ActorState_ACTOR_STATE_RUNNING,
						WorkerAssignment: &ateapi.WorkerAssignment{
							WorkerPod:       "pod-1",
							WorkerNamespace: "ns",
						},
					},
				}, nil
			}

			// 2. Poll call from background ticker: suspended
			if getActorCalls == 2 {
				// Wait until the scanner has actually read the initial log line
				select {
				case <-lineRead:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
				return &ateapi.Actor{
					Metadata: &ateapi.ResourceMetadata{Name: actorName},
					Status:   &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_SUSPENDED},
				}, nil
			}

			// 3. Loop reconnection call: suspended (still suspended, so it will wait)
			if getActorCalls == 3 {
				return &ateapi.Actor{
					Metadata: &ateapi.ResourceMetadata{Name: actorName},
					Status:   &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_SUSPENDED},
				}, nil
			}

			// 4. Subsequent loop reconnection call: running again on pod-1
			return &ateapi.Actor{
				Metadata: &ateapi.ResourceMetadata{Name: actorName},
				Status: &ateapi.ActorStatus{
					State: ateapi.ActorState_ACTOR_STATE_RUNNING,
					WorkerAssignment: &ateapi.WorkerAssignment{
						WorkerPod:       "pod-1",
						WorkerNamespace: "ns",
					},
				},
			}, nil
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var streamCalls int
	var streamMu sync.Mutex

	mockStreamer := &mockPodLogsStreamer{
		StreamLogsFunc: func(streamCtx context.Context, ns, name string, opts *corev1.PodLogOptions) (io.ReadCloser, error) {
			streamMu.Lock()
			defer streamMu.Unlock()
			streamCalls++

			if streamCalls == 1 {
				pr, pw := io.Pipe()
				go func() {
					fmt.Fprintln(pw, `{"time":"2026-05-16T01:03:38Z","level":"info","msg":"before suspend","logging.googleapis.com/labels":{"ate.atespace":"space-1","ate.actor.name":"act-suspended-mid"}}`)
					close(lineRead) // guaranteed to have been read!
					<-streamCtx.Done()
					pw.Close()
				}()
				return pr, nil
			}

			// Second stream (after resuming): cancel context to stop test
			cancel()

			return io.NopCloser(strings.NewReader(`{"time":"2026-05-16T01:03:40Z","level":"info","msg":"after resume","logging.googleapis.com/labels":{"ate.atespace":"space-1","ate.actor.name":"act-suspended-mid"}}` + "\n")), nil
		},
	}

	var stdout, stderr bytes.Buffer
	runner := &LogsActorRunner{
		apiClient:         mockAPI,
		actorRef:          resources.ActorRef{Atespace: "space-1", Name: actorName},
		filter:            logLineFilter{target: resources.ActorRef{Atespace: "space-1", Name: actorName}},
		streamer:          mockStreamer,
		stdout:            &stdout,
		stderr:            &stderr,
		follow:            true,
		pollInterval:      1 * time.Millisecond,
		reconnectInterval: 1 * time.Millisecond,
		tickerInterval:    1 * time.Millisecond,
	}

	err := runner.Run(ctx)
	if err != nil && err != context.Canceled {
		t.Fatalf("unexpected error: %v", err)
	}

	stdoutStr := stdout.String()
	if !strings.Contains(stdoutStr, "before suspend") {
		t.Errorf("expected output to contain 'before suspend', got %q", stdoutStr)
	}
	if !strings.Contains(stdoutStr, "after resume") {
		t.Errorf("expected output to contain 'after resume', got %q", stdoutStr)
	}
}

// A followed actor that is deleted and recreated on the same pod gets a new
// stream filtered by the new UID. The new stream starts from the top of the
// pod log, because the old stream read and skipped the new actor's first lines.
func TestLogsActorRunner_Run_Follow_ActorRecreatedOnSamePod(t *testing.T) {
	actorName := "act-recreated"

	running := func(uid string) *ateapi.Actor {
		return &ateapi.Actor{
			Metadata: &ateapi.ResourceMetadata{Name: actorName, Uid: uid},
			Status: &ateapi.ActorStatus{
				State: ateapi.ActorState_ACTOR_STATE_RUNNING,
				WorkerAssignment: &ateapi.WorkerAssignment{
					WorkerPod:       "pod-1",
					WorkerNamespace: "ns",
				},
			},
		}
	}

	var getActorCalls int
	var getActorMu sync.Mutex
	lineRead := make(chan struct{})

	mockAPI := &mockAteAPIClient{
		GetActorFunc: func(ctx context.Context, in *ateapi.GetActorRequest, opts ...grpc.CallOption) (*ateapi.Actor, error) {
			getActorMu.Lock()
			defer getActorMu.Unlock()
			getActorCalls++
			if getActorCalls == 1 {
				return running("uid-1"), nil
			}
			// The monitor sees the new actor only after the first line is read.
			select {
			case <-lineRead:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			return running("uid-2"), nil
		},
	}

	// The timeout only bounds a failure: a stream that is never cancelled.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Each line has the kubelet's timestamp prefix, so the resume cursor is used.
	line := func(stamp, uid, msg string) string {
		return fmt.Sprintf(`%s {"time":"2026-05-16T01:03:38Z","msg":%q,"logging.googleapis.com/labels":{"ate.atespace":"space-1","ate.actor.name":%q,"ate.actor.uid":%q}}`, stamp, msg, actorName, uid)
	}
	podLog := line("2026-05-16T01:03:38.1Z", "uid-1", "first actor") + "\n" +
		line("2026-05-16T01:03:39.1Z", "uid-2", "second actor") + "\n"

	var streamCalls int
	var streamMu sync.Mutex
	mockStreamer := &mockPodLogsStreamer{
		StreamLogsFunc: func(streamCtx context.Context, ns, name string, opts *corev1.PodLogOptions) (io.ReadCloser, error) {
			streamMu.Lock()
			defer streamMu.Unlock()
			streamCalls++

			if streamCalls == 1 {
				pr, pw := io.Pipe()
				go func() {
					// The second actor starts before the monitor sees it.
					fmt.Fprint(pw, podLog)
					close(lineRead)
					<-streamCtx.Done()
					pw.Close()
				}()
				return pr, nil
			}

			if opts.SinceTime != nil {
				t.Errorf("got SinceTime %v for a new actor, want none", opts.SinceTime)
			}
			cancel()
			return io.NopCloser(strings.NewReader(podLog)), nil
		},
	}

	var stdout, stderr bytes.Buffer
	runner := &LogsActorRunner{
		apiClient:         mockAPI,
		actorRef:          resources.ActorRef{Atespace: "space-1", Name: actorName},
		filter:            logLineFilter{target: resources.ActorRef{Atespace: "space-1", Name: actorName}},
		streamer:          mockStreamer,
		stdout:            &stdout,
		stderr:            &stderr,
		follow:            true,
		pollInterval:      1 * time.Millisecond,
		reconnectInterval: 1 * time.Millisecond,
		tickerInterval:    1 * time.Millisecond,
	}

	if err := runner.Run(ctx); err != nil && err != context.Canceled {
		t.Fatalf("unexpected error: %v", err)
	}

	want := `{"time":"2026-05-16T01:03:38Z","msg":"first actor"}` + "\n" +
		`{"time":"2026-05-16T01:03:38Z","msg":"second actor"}` + "\n"
	if got := stdout.String(); got != want {
		t.Errorf("got stdout %q, want %q", got, want)
	}
}

// The follow resume cursor is the kubelet's timestamp on the last line read,
// displayed or not. Not the last displayed line: under a sparse filter such
// as --source=lifecycle a reconnect would replay everything since the last
// match. Not the line's own time either: an actor's record keeps a time the
// actor wrote, which can run ahead of the node's clock and would make a
// reconnect skip lines. On reconnect, lines up to the cursor are dropped,
// since SinceTime only has second precision.
func TestLogsActorRunner_Run_Follow_CursorIsKubeletTimestampOfLastLineRead(t *testing.T) {
	actorName := "act-123"

	mockAPI := &mockAteAPIClient{
		GetActorFunc: func(ctx context.Context, in *ateapi.GetActorRequest, opts ...grpc.CallOption) (*ateapi.Actor, error) {
			return &ateapi.Actor{
				Metadata: &ateapi.ResourceMetadata{Name: actorName},
				Status: &ateapi.ActorStatus{
					State: ateapi.ActorState_ACTOR_STATE_RUNNING,
					WorkerAssignment: &ateapi.WorkerAssignment{
						WorkerPod:       "pod-xyz",
						WorkerNamespace: "ns-abc",
					},
				},
			}, nil
		},
	}

	// Lines as the kubelet streams them with Timestamps set. Under
	// --source=lifecycle only the first is displayed. The container line's
	// own time is far ahead of the node's clock.
	lifecycleLine := `2026-05-16T01:03:38.100000000Z {"time":"2026-05-16T01:03:38Z","message":"Actor started","logging.googleapis.com/labels":{"ate.atespace":"space-1","ate.actor.name":"act-123"}}`
	foreignLine := `2026-05-16T01:03:39.200000000Z {"time":"2026-05-16T01:03:39Z","message":"not mine","logging.googleapis.com/labels":{"ate.atespace":"space-1","ate.actor.name":"other"}}`
	counterLine := `2026-05-16T01:03:40.300000000Z {"time":"2099-01-01T00:00:00Z","level":"info","msg":"from counter","logging.googleapis.com/labels":{"ate.atespace":"space-1","ate.actor.name":"act-123","ate.actor.container.name":"counter"}}`
	// After the reconnect the kubelet re-sends the cursor's second: the
	// counter line again, then a new lifecycle event in the same second.
	laterLine := `2026-05-16T01:03:40.900000000Z {"time":"2026-05-16T01:03:40Z","message":"Actor checkpointing","logging.googleapis.com/labels":{"ate.atespace":"space-1","ate.actor.name":"act-123"}}`
	wantSince := time.Date(2026, 5, 16, 1, 3, 40, 300000000, time.UTC)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var mu sync.Mutex
	var streamCalls int
	var reconnectSince *metav1.Time
	var reconnectTimestamps bool
	thirdCall := make(chan struct{})

	mockStreamer := &mockPodLogsStreamer{
		StreamLogsFunc: func(streamCtx context.Context, ns, name string, opts *corev1.PodLogOptions) (io.ReadCloser, error) {
			mu.Lock()
			defer mu.Unlock()
			streamCalls++
			switch streamCalls {
			case 1:
				return io.NopCloser(strings.NewReader(lifecycleLine + "\n" + foreignLine + "\n" + counterLine + "\n")), nil
			case 2:
				reconnectSince = opts.SinceTime
				reconnectTimestamps = opts.Timestamps
				return io.NopCloser(strings.NewReader(counterLine + "\n" + laterLine + "\n")), nil
			case 3:
				close(thirdCall)
			}
			return io.NopCloser(strings.NewReader("")), nil
		},
	}

	var stdout bytes.Buffer
	runner := &LogsActorRunner{
		apiClient:         mockAPI,
		actorRef:          resources.ActorRef{Atespace: "space-1", Name: actorName},
		streamer:          mockStreamer,
		stdout:            &stdout,
		stderr:            &bytes.Buffer{},
		follow:            true,
		filter:            logLineFilter{target: resources.ActorRef{Atespace: "space-1", Name: actorName}, source: logSourceLifecycle},
		pollInterval:      1 * time.Millisecond,
		reconnectInterval: 1 * time.Millisecond,
		tickerInterval:    time.Hour, // keep the migration monitor out of the way
	}

	done := make(chan struct{})
	go func() {
		_ = runner.Run(ctx)
		close(done)
	}()

	select {
	case <-thirdCall:
	case <-time.After(2 * time.Second):
		cancel()
		<-done
		t.Fatal("the third StreamLogs call never happened")
	}

	cancel()
	<-done

	mu.Lock()
	defer mu.Unlock()
	if !reconnectTimestamps {
		t.Error("follow did not ask the kubelet for timestamps")
	}
	if reconnectSince == nil {
		t.Fatal("reconnect carried no SinceTime cursor")
	}
	if !reconnectSince.Time.Equal(wantSince) {
		t.Errorf("reconnect SinceTime = %v, want %v: the kubelet's timestamp on the last line read, not the last line displayed and not the line's own time", reconnectSince.Time, wantSince)
	}
	want := "{\"time\":\"2026-05-16T01:03:38Z\",\"message\":\"Actor started\"}\n" +
		"{\"time\":\"2026-05-16T01:03:40Z\",\"message\":\"Actor checkpointing\"}\n"
	if got := stdout.String(); got != want {
		t.Errorf("output =\n%s\nwant\n%s", got, want)
	}
}

func TestSplitKubeletTimestamp(t *testing.T) {
	tests := []struct {
		name     string
		line     string
		wantOK   bool
		wantTime time.Time
		wantRest string
	}{
		{
			name:     "kubelet timestamp prefix",
			line:     `2026-05-16T01:03:40.300000000Z {"msg":"hi"}`,
			wantOK:   true,
			wantTime: time.Date(2026, 5, 16, 1, 3, 40, 300000000, time.UTC),
			wantRest: `{"msg":"hi"}`,
		},
		{
			name:     "no prefix",
			line:     `{"msg":"hi there"}`,
			wantOK:   false,
			wantRest: `{"msg":"hi there"}`,
		},
		{
			name:     "no space at all",
			line:     `plain`,
			wantOK:   false,
			wantRest: `plain`,
		},
		{
			name:     "a space but not a timestamp",
			line:     `not-a-time {"msg":"hi"}`,
			wantOK:   false,
			wantRest: `not-a-time {"msg":"hi"}`,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			stamp, rest, ok := splitKubeletTimestamp(tc.line)
			if ok != tc.wantOK || rest != tc.wantRest || !stamp.Equal(tc.wantTime) {
				t.Errorf("splitKubeletTimestamp(%q) = %v, %q, %v; want %v, %q, %v", tc.line, stamp, rest, ok, tc.wantTime, tc.wantRest, tc.wantOK)
			}
		})
	}
}
