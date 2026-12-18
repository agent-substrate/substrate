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

package actorhook

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/api/hook/v1"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/principal"
	"go.ate.dev/substrate/pkg/proto/ateconfigpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/testing/protocmp"
	"google.golang.org/protobuf/types/known/durationpb"
)

type fakeHookClient struct {
	onCreate func(context.Context, *hook.OnCreateActorRequest) (*hook.OnCreateActorResponse, error)
	onUpdate func(context.Context, *hook.OnUpdateActorRequest) (*hook.OnUpdateActorResponse, error)
	onDelete func(context.Context, *hook.OnDeleteActorRequest) (*hook.OnDeleteActorResponse, error)

	mu          sync.Mutex
	createReqs  []*hook.OnCreateActorRequest
	updateReqs  []*hook.OnUpdateActorRequest
	deleteReqs  []*hook.OnDeleteActorRequest
	rollbackErr []error
}

func (f *fakeHookClient) OnCreateActor(ctx context.Context, in *hook.OnCreateActorRequest, _ ...grpc.CallOption) (*hook.OnCreateActorResponse, error) {
	f.mu.Lock()
	f.createReqs = append(f.createReqs, in)
	f.mu.Unlock()
	if f.onCreate != nil {
		return f.onCreate(ctx, in)
	}
	return &hook.OnCreateActorResponse{Decision: hook.Decision_DECISION_ALLOW}, nil
}

func (f *fakeHookClient) OnUpdateActor(ctx context.Context, in *hook.OnUpdateActorRequest, _ ...grpc.CallOption) (*hook.OnUpdateActorResponse, error) {
	f.mu.Lock()
	f.updateReqs = append(f.updateReqs, in)
	f.mu.Unlock()
	if f.onUpdate != nil {
		return f.onUpdate(ctx, in)
	}
	return &hook.OnUpdateActorResponse{Decision: hook.Decision_DECISION_ALLOW}, nil
}

func (f *fakeHookClient) OnDeleteActor(ctx context.Context, in *hook.OnDeleteActorRequest, _ ...grpc.CallOption) (*hook.OnDeleteActorResponse, error) {
	f.mu.Lock()
	f.deleteReqs = append(f.deleteReqs, in)
	f.rollbackErr = append(f.rollbackErr, ctx.Err())
	f.mu.Unlock()
	if f.onDelete != nil {
		return f.onDelete(ctx, in)
	}
	return &hook.OnDeleteActorResponse{}, nil
}

func baseHookConfig() *ateconfigpb.APIActorHooksConfig {
	return &ateconfigpb.APIActorHooksConfig{
		Hooks: []*ateconfigpb.APIActorHookTarget{
			{
				Name:     "test-hook",
				Endpoint: "dns:///hook.example.svc:8443",
				Timeout:  durationpb.New(50 * time.Millisecond),
				Tls:      &ateconfigpb.APIActorHookTLSConfig{ServerName: "hook.example.svc"},
			},
		},
	}
}

func TestNewClientValidation(t *testing.T) {
	if _, err := NewClient(&ateconfigpb.APIActorHooksConfig{}); err == nil {
		t.Fatal("NewClient(empty hooks) error = nil, want non-nil")
	}
	multi := baseHookConfig()
	multi.Hooks = append(multi.Hooks, &ateconfigpb.APIActorHookTarget{
		Name:     "second-hook",
		Endpoint: "dns:///hook2.example.svc:8443",
		Tls:      &ateconfigpb.APIActorHookTLSConfig{ServerName: "hook2.example.svc"},
	})
	if _, err := NewClient(multi); err == nil {
		t.Fatal("NewClient(multiple hooks) error = nil, want non-nil")
	}
}

func TestClientEnabled(t *testing.T) {
	var nilClient *Client
	if nilClient.Enabled(false) {
		t.Errorf("nil Client.Enabled(false) = true, want false")
	}

	tests := []struct {
		name      string
		goldenCfg bool
		queryGold bool
		want      bool
	}{
		{name: "regular actor enabled", want: true},
		{name: "golden bypassed by default", queryGold: true, want: false},
		{name: "golden enabled when configured", goldenCfg: true, queryGold: true, want: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := baseHookConfig()
			cfg.Hooks[0].IncludeGoldenActors = tc.goldenCfg
			c, err := NewClient(cfg, WithHookClient(&fakeHookClient{}))
			if err != nil {
				t.Fatalf("NewClient: %v", err)
			}
			if got := c.Enabled(tc.queryGold); got != tc.want {
				t.Errorf("Enabled(%v) = %v, want %v", tc.queryGold, got, tc.want)
			}
		})
	}
}

func TestClientDecisionMapping(t *testing.T) {
	tests := []struct {
		name           string
		decision       hook.Decision
		statusMessage  string
		rpcErr         error
		wantCode       codes.Code
		wantCreateRoll bool
	}{
		{name: "allow", decision: hook.Decision_DECISION_ALLOW, wantCode: codes.OK, wantCreateRoll: true},
		{name: "permission denied", decision: hook.Decision_DECISION_PERMISSION_DENIED, statusMessage: "forbidden", wantCode: codes.PermissionDenied},
		{name: "invalid argument", decision: hook.Decision_DECISION_INVALID_ARGUMENT, statusMessage: "bad field", wantCode: codes.InvalidArgument},
		{name: "resource exhausted", decision: hook.Decision_DECISION_RESOURCE_EXHAUSTED, statusMessage: "quota full", wantCode: codes.ResourceExhausted},
		{name: "unspecified fails closed as unavailable", decision: hook.Decision_DECISION_UNSPECIFIED, wantCode: codes.Unavailable, wantCreateRoll: true},
		{name: "unknown enum value fails closed as unavailable", decision: hook.Decision(99), wantCode: codes.Unavailable, wantCreateRoll: true},
		{name: "rpc transport error maps to unavailable", rpcErr: status.Error(codes.DeadlineExceeded, "timed out"), wantCode: codes.Unavailable, wantCreateRoll: true},
	}

	actor := &ateapi.Actor{Metadata: &ateapi.ResourceMetadata{Atespace: "team-a", Name: "a1", Uid: "uid-1"}}
	oldActor := &ateapi.Actor{Metadata: &ateapi.ResourceMetadata{Atespace: "team-a", Name: "a1", Uid: "uid-1", Version: 1}}
	caller := &hook.CallerPrincipal{Principal: &hook.CallerPrincipal_Mtls{Mtls: &hook.MTLSPrincipal{SpiffeId: "spiffe://cluster.local/ns/a/sa/b"}}}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			fake := &fakeHookClient{
				onCreate: func(context.Context, *hook.OnCreateActorRequest) (*hook.OnCreateActorResponse, error) {
					if tc.rpcErr != nil {
						return nil, tc.rpcErr
					}
					return &hook.OnCreateActorResponse{Decision: tc.decision, StatusMessage: tc.statusMessage}, nil
				},
				onUpdate: func(context.Context, *hook.OnUpdateActorRequest) (*hook.OnUpdateActorResponse, error) {
					if tc.rpcErr != nil {
						return nil, tc.rpcErr
					}
					return &hook.OnUpdateActorResponse{Decision: tc.decision, StatusMessage: tc.statusMessage}, nil
				},
			}
			c, err := NewClient(baseHookConfig(), WithHookClient(fake))
			if err != nil {
				t.Fatalf("NewClient: %v", err)
			}

			outcome, err := c.OnCreateActor(context.Background(), actor, caller)
			if got := apierror.Code(err); got != tc.wantCode {
				t.Errorf("OnCreateActor code = %v, want %v (err=%v)", got, tc.wantCode, err)
			}
			if gotRoll := outcome != nil; gotRoll != tc.wantCreateRoll {
				t.Errorf("OnCreateActor outcome!=nil = %v, want %v", gotRoll, tc.wantCreateRoll)
			}

			err = c.OnUpdateActor(context.Background(), oldActor, actor, caller)
			if got := apierror.Code(err); got != tc.wantCode {
				t.Errorf("OnUpdateActor code = %v, want %v (err=%v)", got, tc.wantCode, err)
			}
			if tc.rpcErr != nil && err != nil {
				if st, ok := apierror.FromError(err); !ok || strings.Contains(st.Message(), tc.rpcErr.Error()) {
					t.Errorf("client status leaked raw rpcErr: msg=%q rpcErr=%q", st.Message(), tc.rpcErr)
				}
			}
		})
	}
}

func TestClientRollbackWithoutCancelAndIdempotency(t *testing.T) {
	fake := &fakeHookClient{}
	c, err := NewClient(baseHookConfig(), WithHookClient(fake))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	actor := &ateapi.Actor{Metadata: &ateapi.ResourceMetadata{Atespace: "team-a", Name: "a1", Uid: "uid-1"}}
	caller := &hook.CallerPrincipal{Principal: &hook.CallerPrincipal_Jwt{Jwt: &hook.JWTPrincipal{Subject: "sub-1", Issuer: "https://idp.example"}}}

	outcome, err := c.OnCreateActor(context.Background(), actor, caller)
	if err != nil {
		t.Fatalf("OnCreateActor: %v", err)
	}

	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	outcome.Rollback(canceledCtx)
	outcome.Rollback(canceledCtx)

	fake.mu.Lock()
	defer fake.mu.Unlock()
	if len(fake.deleteReqs) != 1 {
		t.Fatalf("deleteReqs len = %d, want 1", len(fake.deleteReqs))
	}
	if fake.rollbackErr[0] != nil {
		t.Errorf("rollback ctx.Err() = %v, want nil (detached cancel)", fake.rollbackErr[0])
	}
	wantDel := &hook.OnDeleteActorRequest{Atespace: "team-a", Name: "a1", Uid: "uid-1", CallerPrincipal: caller}
	if diff := cmp.Diff(wantDel, fake.deleteReqs[0], protocmp.Transform()); diff != "" {
		t.Errorf("OnDeleteActorRequest mismatch (-want +got):\n%s", diff)
	}
}

func TestClientOnDeleteActorBestEffort(t *testing.T) {
	fake := &fakeHookClient{
		onDelete: func(context.Context, *hook.OnDeleteActorRequest) (*hook.OnDeleteActorResponse, error) {
			return nil, errors.New("boom")
		},
	}
	c, err := NewClient(baseHookConfig(), WithHookClient(fake))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	c.OnDeleteActor(context.Background(), "team-a", "a1", "uid-1", nil)
	fake.mu.Lock()
	defer fake.mu.Unlock()
	if len(fake.deleteReqs) != 1 {
		t.Fatalf("deleteReqs len = %d, want 1", len(fake.deleteReqs))
	}
}

func TestCallerPrincipalFromContext(t *testing.T) {
	tests := []struct {
		name string
		ctx  context.Context
		want *hook.CallerPrincipal
	}{
		{name: "no principal", ctx: context.Background(), want: nil},
		{name: "empty ID", ctx: principal.InjectContext(context.Background(), principal.PrincipalInfo{Kind: principal.KindMTLS}), want: nil},
		{name: "unknown kind", ctx: principal.InjectContext(context.Background(), principal.PrincipalInfo{ID: "x", Kind: "other"}), want: nil},
		{
			name: "mtls spiffe",
			ctx: principal.InjectContext(context.Background(), principal.PrincipalInfo{
				ID:   "spiffe://cluster.local/ns/a/sa/b",
				Kind: principal.KindMTLS,
			}),
			want: &hook.CallerPrincipal{
				Principal: &hook.CallerPrincipal_Mtls{Mtls: &hook.MTLSPrincipal{SpiffeId: "spiffe://cluster.local/ns/a/sa/b"}},
			},
		},
		{
			name: "jwt subject and issuer",
			ctx: principal.InjectContext(context.Background(), principal.PrincipalInfo{
				ID:     "alice",
				Kind:   principal.KindJWT,
				Issuer: "https://idp.example",
			}),
			want: &hook.CallerPrincipal{
				Principal: &hook.CallerPrincipal_Jwt{Jwt: &hook.JWTPrincipal{Subject: "alice", Issuer: "https://idp.example"}},
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := CallerPrincipalFromContext(tc.ctx)
			if diff := cmp.Diff(tc.want, got, protocmp.Transform()); diff != "" {
				t.Errorf("CallerPrincipalFromContext mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
