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
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/api/hook/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/actorhook"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/cmd/ateapi/internal/store/storetest"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/preview"
	"go.ate.dev/substrate/internal/principal"
	"go.ate.dev/substrate/internal/resources"
	"go.ate.dev/substrate/pkg/proto/ateconfigpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/testing/protocmp"
	"google.golang.org/protobuf/types/known/durationpb"
)

type fakeHookRPCClient struct {
	mu           sync.Mutex
	discardCalls bool
	onCreate     func(context.Context, *hook.OnCreateActorRequest) (*hook.OnCreateActorResponse, error)
	onUpdate     func(context.Context, *hook.OnUpdateActorRequest) (*hook.OnUpdateActorResponse, error)
	onDelete     func(context.Context, *hook.OnDeleteActorRequest) (*hook.OnDeleteActorResponse, error)
	creates      []*hook.OnCreateActorRequest
	updates      []*hook.OnUpdateActorRequest
	deletes      []*hook.OnDeleteActorRequest
}

func (f *fakeHookRPCClient) OnCreateActor(ctx context.Context, in *hook.OnCreateActorRequest, _ ...grpc.CallOption) (*hook.OnCreateActorResponse, error) {
	f.mu.Lock()
	if !f.discardCalls {
		f.creates = append(f.creates, in)
	}
	fn := f.onCreate
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx, in)
	}
	return &hook.OnCreateActorResponse{Decision: hook.Decision_DECISION_ALLOW}, nil
}

func (f *fakeHookRPCClient) OnUpdateActor(ctx context.Context, in *hook.OnUpdateActorRequest, _ ...grpc.CallOption) (*hook.OnUpdateActorResponse, error) {
	f.mu.Lock()
	f.updates = append(f.updates, in)
	fn := f.onUpdate
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx, in)
	}
	return &hook.OnUpdateActorResponse{Decision: hook.Decision_DECISION_ALLOW}, nil
}

func (f *fakeHookRPCClient) OnDeleteActor(ctx context.Context, in *hook.OnDeleteActorRequest, _ ...grpc.CallOption) (*hook.OnDeleteActorResponse, error) {
	f.mu.Lock()
	f.deletes = append(f.deletes, in)
	fn := f.onDelete
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx, in)
	}
	return &hook.OnDeleteActorResponse{}, nil
}

func (f *fakeHookRPCClient) counts() (creates, updates, deletes int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.creates), len(f.updates), len(f.deletes)
}

type leaseTrackingStore struct {
	store.Interface
	mu             sync.Mutex
	actorLeases    int
	failNextCreate error
}

func (s *leaseTrackingStore) AcquireLease(ctx context.Context, key string) (*store.Lease, error) {
	if strings.HasPrefix(key, "lease:actor:") {
		s.mu.Lock()
		s.actorLeases++
		s.mu.Unlock()
	}
	return s.Interface.AcquireLease(ctx, key)
}

func (s *leaseTrackingStore) CreateActor(ctx context.Context, actor *ateapi.Actor) (*ateapi.Actor, error) {
	s.mu.Lock()
	err := s.failNextCreate
	s.failNextCreate = nil
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return s.Interface.CreateActor(ctx, actor)
}

func (s *leaseTrackingStore) actorLeaseCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.actorLeases
}

func newTestHookClient(t testing.TB, client *fakeHookRPCClient, includeGolden bool) actorhook.Hooks {
	t.Helper()
	dir := t.TempDir()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create CA: %v", err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatalf("marshal key: %v", err)
	}
	caPath := filepath.Join(dir, "ca.pem")
	credPath := filepath.Join(dir, "cred.pem")
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	bundlePEM := append(certPEM, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})...)
	if err := os.WriteFile(caPath, certPEM, 0o600); err != nil {
		t.Fatalf("write ca: %v", err)
	}
	if err := os.WriteFile(credPath, bundlePEM, 0o600); err != nil {
		t.Fatalf("write cred: %v", err)
	}

	hc, err := actorhook.NewClient(&ateconfigpb.APIActorHooksConfig{
		Hooks: []*ateconfigpb.APIActorHookTarget{
			{
				Name:     "test-hook",
				Endpoint: "dns:///hook.example.svc:8443",
				Timeout:  durationpb.New(50 * time.Millisecond),
				Tls: &ateconfigpb.APIActorHookTLSConfig{
					CaBundleFile:         caPath,
					ClientCredBundleFile: credPath,
					ServerName:           "hook.example.svc",
				},
				IncludeGoldenActors: includeGolden,
			},
		},
	}, actorhook.WithHookClient(client))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(func() { _ = hc.Close() })
	return hc
}

func setupControlWithHooks(t *testing.T, gateOn bool, hooks actorhook.Hooks) (*RPCService, *ServiceImpl, *ActorWorkflow, *leaseTrackingStore, *ateapi.ActorTemplate) {
	t.Helper()
	gates := preview.NewForTest(t)
	if gateOn {
		gates = preview.NewForTest(t, string(preview.GateAPIActorHooks))
	}
	tracked := &leaseTrackingStore{Interface: newTestPersistence(t)}
	storetest.MustCreateAtespace(t, t.Context(), tracked, testAtespace)
	svc, impl := NewRPCService(tracked, nil, nil, nil, "", nil, nil, "", nil, nil, "", gates, WithActorHooks(hooks))
	impl.clusterSnapshotLocation = "gs://cluster-bucket/"
	w := newTestActorWorkflow(t, tracked, testAtespace, "tmpl")
	w.gates = gates
	w.hooks = hooks
	svc.actorWorkflow = w

	tmpl, err := svc.CreateActorTemplate(t.Context(), &ateapi.CreateActorTemplateRequest{
		ActorTemplate: validActorTemplate(func(at *ateapi.ActorTemplate) {
			at.Metadata = &ateapi.ResourceMetadata{Atespace: testAtespace, Name: "tmpl-hook"}
		}),
	})
	if err != nil {
		t.Fatalf("CreateActorTemplate: %v", err)
	}
	return svc, impl, w, tracked, tmpl
}

func TestCreateActorHooks(t *testing.T) {
	tests := []struct {
		name           string
		gateOn         bool
		failStoreWrite error
		principalInfo  principal.PrincipalInfo
		onCreate       func(context.Context, *hook.OnCreateActorRequest) (*hook.OnCreateActorResponse, error)
		wantCode       codes.Code
		wantCreates    int
		wantDeletes    int
		wantLeases     int
		wantCaller     *hook.CallerPrincipal
	}{
		{
			name:          "gate off skips hooks and lease",
			gateOn:        false,
			principalInfo: principal.PrincipalInfo{ID: "spiffe://cluster.local/ns/a/sa/b", Kind: principal.KindMTLS},
			onCreate: func(context.Context, *hook.OnCreateActorRequest) (*hook.OnCreateActorResponse, error) {
				return &hook.OnCreateActorResponse{Decision: hook.Decision_DECISION_PERMISSION_DENIED}, nil
			},
			wantCode: codes.OK,
		},
		{
			name:          "mtls caller allows and observes finalized actor",
			gateOn:        true,
			principalInfo: principal.PrincipalInfo{ID: "spiffe://cluster.local/ns/a/sa/b", Kind: principal.KindMTLS},
			wantCode:      codes.OK,
			wantCreates:   1,
			wantLeases:    1,
			wantCaller:    &hook.CallerPrincipal{Principal: &hook.CallerPrincipal_Mtls{Mtls: &hook.MTLSPrincipal{SpiffeId: "spiffe://cluster.local/ns/a/sa/b"}}},
		},
		{
			name:          "jwt caller preserves subject and issuer",
			gateOn:        true,
			principalInfo: principal.PrincipalInfo{ID: "alice", Kind: principal.KindJWT, Issuer: "https://idp.example"},
			wantCode:      codes.OK,
			wantCreates:   1,
			wantLeases:    1,
			wantCaller:    &hook.CallerPrincipal{Principal: &hook.CallerPrincipal_Jwt{Jwt: &hook.JWTPrincipal{Subject: "alice", Issuer: "https://idp.example"}}},
		},
		{
			name:   "permission denied aborts without rollback",
			gateOn: true,
			onCreate: func(context.Context, *hook.OnCreateActorRequest) (*hook.OnCreateActorResponse, error) {
				return &hook.OnCreateActorResponse{Decision: hook.Decision_DECISION_PERMISSION_DENIED, StatusMessage: "denied"}, nil
			},
			wantCode:    codes.PermissionDenied,
			wantCreates: 1,
			wantLeases:  1,
		},
		{
			name:   "invalid argument aborts without rollback",
			gateOn: true,
			onCreate: func(context.Context, *hook.OnCreateActorRequest) (*hook.OnCreateActorResponse, error) {
				return &hook.OnCreateActorResponse{Decision: hook.Decision_DECISION_INVALID_ARGUMENT, StatusMessage: "bad field"}, nil
			},
			wantCode:    codes.InvalidArgument,
			wantCreates: 1,
			wantLeases:  1,
		},
		{
			name:   "resource exhausted aborts without rollback",
			gateOn: true,
			onCreate: func(context.Context, *hook.OnCreateActorRequest) (*hook.OnCreateActorResponse, error) {
				return &hook.OnCreateActorResponse{Decision: hook.Decision_DECISION_RESOURCE_EXHAUSTED, StatusMessage: "quota exceeded"}, nil
			},
			wantCode:    codes.ResourceExhausted,
			wantCreates: 1,
			wantLeases:  1,
		},
		{
			name:   "unspecified decision fails closed with rollback",
			gateOn: true,
			onCreate: func(context.Context, *hook.OnCreateActorRequest) (*hook.OnCreateActorResponse, error) {
				return &hook.OnCreateActorResponse{Decision: hook.Decision_DECISION_UNSPECIFIED}, nil
			},
			wantCode:    codes.Unavailable,
			wantCreates: 1,
			wantDeletes: 1,
			wantLeases:  1,
		},
		{
			name:   "timeout fails closed with rollback",
			gateOn: true,
			onCreate: func(ctx context.Context, _ *hook.OnCreateActorRequest) (*hook.OnCreateActorResponse, error) {
				<-ctx.Done()
				return nil, ctx.Err()
			},
			wantCode:    codes.Unavailable,
			wantCreates: 1,
			wantDeletes: 1,
			wantLeases:  1,
		},
		{
			name:           "db failure after allow sends compensating delete",
			gateOn:         true,
			failStoreWrite: errors.New("db write failed"),
			wantCode:       codes.Internal,
			wantCreates:    1,
			wantDeletes:    1,
			wantLeases:     1,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			client := &fakeHookRPCClient{onCreate: tc.onCreate}
			hooks := newTestHookClient(t, client, false)
			svc, _, _, tracked, tmpl := setupControlWithHooks(t, tc.gateOn, hooks)
			tracked.failNextCreate = tc.failStoreWrite

			ctx := t.Context()
			if tc.principalInfo.ID != "" {
				ctx = principal.InjectContext(ctx, tc.principalInfo)
			}

			actorRef := resources.ActorRef{Atespace: testAtespace, Name: "actor-1"}
			created, err := svc.CreateActor(ctx, &ateapi.CreateActorRequest{
				Actor: &ateapi.Actor{
					Metadata:      &ateapi.ResourceMetadata{Atespace: testAtespace, Name: actorRef.Name},
					ActorTemplate: resources.ActorTemplateRefFromActorTemplate(tmpl).ToObjectRef(),
				},
			})
			if got := apierror.Code(err); got != tc.wantCode {
				t.Fatalf("CreateActor code = %v (err: %v), want %v", got, err, tc.wantCode)
			}
			creates, _, deletes := client.counts()
			if creates != tc.wantCreates {
				t.Errorf("OnCreateActor calls = %d, want %d", creates, tc.wantCreates)
			}
			if deletes != tc.wantDeletes {
				t.Errorf("OnDeleteActor calls = %d, want %d", deletes, tc.wantDeletes)
			}
			if tracked.actorLeaseCount() != tc.wantLeases {
				t.Errorf("actor lease acquisitions = %d, want %d", tracked.actorLeaseCount(), tc.wantLeases)
			}

			stored, getErr := tracked.GetActor(ctx, actorRef)
			if tc.wantCode == codes.OK && getErr != nil {
				t.Fatalf("actor missing after OK create: %v", getErr)
			}
			if tc.wantCode != codes.OK && !errors.Is(getErr, store.ErrNotFound) {
				t.Fatalf("actor present after failed create (err: %v)", getErr)
			}
			if tc.wantCreates == 0 {
				return
			}
			req := client.creates[0]
			if diff := cmp.Diff(tc.wantCaller, req.GetCallerPrincipal(), protocmp.Transform()); diff != "" {
				t.Errorf("CallerPrincipal mismatch (-want +got):\n%s", diff)
			}
			if tc.wantDeletes == 1 && tc.wantCode != codes.OK {
				if gotUID, wantUID := client.deletes[0].GetUid(), req.GetActor().GetMetadata().GetUid(); gotUID == "" || gotUID != wantUID {
					t.Errorf("rollback uid = %q, want %q", gotUID, wantUID)
				}
			}
			if tc.wantCode != codes.OK {
				return
			}
			if diff := cmp.Diff(created, req.GetActor(), protocmp.Transform()); diff != "" {
				t.Errorf("hook Actor != CreateActor response (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(stored, req.GetActor(), protocmp.Transform()); diff != "" {
				t.Errorf("hook Actor != stored Actor (-want +got):\n%s", diff)
			}
		})
	}
}

func TestUpdateActorHooks(t *testing.T) {
	tests := []struct {
		name        string
		gateOn      bool
		onUpdate    func(context.Context, *hook.OnUpdateActorRequest) (*hook.OnUpdateActorResponse, error)
		wantCode    codes.Code
		wantUpdates int
	}{
		{
			name:        "update allows and persists change",
			gateOn:      true,
			wantCode:    codes.OK,
			wantUpdates: 1,
		},
		{
			name:   "update permission denied aborts write",
			gateOn: true,
			onUpdate: func(context.Context, *hook.OnUpdateActorRequest) (*hook.OnUpdateActorResponse, error) {
				return &hook.OnUpdateActorResponse{Decision: hook.Decision_DECISION_PERMISSION_DENIED, StatusMessage: "blocked"}, nil
			},
			wantCode:    codes.PermissionDenied,
			wantUpdates: 1,
		},
		{
			name:   "update timeout returns unavailable and aborts write",
			gateOn: true,
			onUpdate: func(ctx context.Context, _ *hook.OnUpdateActorRequest) (*hook.OnUpdateActorResponse, error) {
				<-ctx.Done()
				return nil, ctx.Err()
			},
			wantCode:    codes.Unavailable,
			wantUpdates: 1,
		},
		{
			name:   "gate off skips OnUpdateActor",
			gateOn: false,
			onUpdate: func(context.Context, *hook.OnUpdateActorRequest) (*hook.OnUpdateActorResponse, error) {
				return &hook.OnUpdateActorResponse{Decision: hook.Decision_DECISION_PERMISSION_DENIED}, nil
			},
			wantCode: codes.OK,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			client := &fakeHookRPCClient{onUpdate: tc.onUpdate}
			hooks := newTestHookClient(t, client, false)
			svc, impl, _, tracked, tmpl := setupControlWithHooks(t, tc.gateOn, hooks)

			ctx := principal.InjectContext(t.Context(), principal.PrincipalInfo{ID: "spiffe://cluster.local/ns/a/sa/updater", Kind: principal.KindMTLS})
			created, err := svc.CreateActor(ctx, &ateapi.CreateActorRequest{
				Actor: &ateapi.Actor{
					Metadata:      &ateapi.ResourceMetadata{Atespace: testAtespace, Name: "actor-u"},
					ActorTemplate: resources.ActorTemplateRefFromActorTemplate(tmpl).ToObjectRef(),
				},
			})
			if err != nil {
				t.Fatalf("CreateActor: %v", err)
			}

			// Internal ServiceImpl.UpdateActor writes (as workflows do) must never call OnUpdateActor.
			internalUpdated, err := impl.UpdateActor(ctx, resources.ActorRefFromActor(created), store.PreconditionFrom(created), func(a *ateapi.Actor) error {
				a.WorkerSelector = &ateapi.Selector{MatchLabels: map[string]string{"phase": "internal"}}
				return nil
			})
			if err != nil {
				t.Fatalf("internal UpdateActor: %v", err)
			}
			if _, updates, _ := client.counts(); updates != 0 {
				t.Fatalf("internal UpdateActor triggered OnUpdateActor %d times, want 0", updates)
			}

			candidate := resources.ActorRefFromActor(internalUpdated)
			reqActor := &ateapi.Actor{
				Metadata: &ateapi.ResourceMetadata{
					Atespace: candidate.Atespace,
					Name:     candidate.Name,
					Uid:      internalUpdated.GetMetadata().GetUid(),
					Version:  internalUpdated.GetMetadata().GetVersion(),
				},
				ActorTemplate:  internalUpdated.GetActorTemplate(),
				WorkerSelector: &ateapi.Selector{MatchLabels: map[string]string{"tier": "updated"}},
			}
			updated, err := svc.UpdateActor(ctx, &ateapi.UpdateActorRequest{Actor: reqActor})
			if got := apierror.Code(err); got != tc.wantCode {
				t.Fatalf("RPCService.UpdateActor code = %v (err: %v), want %v", got, err, tc.wantCode)
			}
			_, updates, _ := client.counts()
			if updates != tc.wantUpdates {
				t.Fatalf("OnUpdateActor calls = %d, want %d", updates, tc.wantUpdates)
			}

			stored, err := tracked.GetActor(ctx, candidate)
			if err != nil {
				t.Fatalf("GetActor: %v", err)
			}
			if tc.wantCode != codes.OK {
				if got := stored.GetWorkerSelector().GetMatchLabels()["phase"]; got != "internal" {
					t.Errorf("stored selector mutated on rejected update: %v", stored.GetWorkerSelector())
				}
				return
			}
			if got := updated.GetWorkerSelector().GetMatchLabels()["tier"]; got != "updated" {
				t.Errorf("updated selector = %q, want updated", got)
			}
			if tc.wantUpdates == 1 {
				req := client.updates[0]
				if req.GetOldActor().GetWorkerSelector().GetMatchLabels()["phase"] != "internal" {
					t.Errorf("old_actor selector = %v, want internal", req.GetOldActor().GetWorkerSelector())
				}
				if req.GetActor().GetWorkerSelector().GetMatchLabels()["tier"] != "updated" {
					t.Errorf("new actor selector = %v, want updated", req.GetActor().GetWorkerSelector())
				}
				wantCaller := &hook.CallerPrincipal{Principal: &hook.CallerPrincipal_Mtls{Mtls: &hook.MTLSPrincipal{SpiffeId: "spiffe://cluster.local/ns/a/sa/updater"}}}
				if diff := cmp.Diff(wantCaller, req.GetCallerPrincipal(), protocmp.Transform()); diff != "" {
					t.Errorf("CallerPrincipal mismatch (-want +got):\n%s", diff)
				}
			}
		})
	}
}

func TestDeleteAndGoldenActorHooks(t *testing.T) {
	tests := []struct {
		name           string
		includeGolden  bool
		wantGoldenHook int
	}{
		{name: "golden bypassed by default", includeGolden: false, wantGoldenHook: 0},
		{name: "golden hooked when enabled with nil caller", includeGolden: true, wantGoldenHook: 1},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			client := &fakeHookRPCClient{
				onDelete: func(context.Context, *hook.OnDeleteActorRequest) (*hook.OnDeleteActorResponse, error) {
					return nil, errors.New("hook down")
				},
			}
			hooks := newTestHookClient(t, client, tc.includeGolden)
			svc, _, w, tracked, tmpl := setupControlWithHooks(t, true, hooks)
			tmplRef := resources.ActorTemplateRefFromActorTemplate(tmpl)
			ctx := principal.InjectContext(t.Context(), principal.PrincipalInfo{ID: "spiffe://cluster.local/ns/a/sa/caller", Kind: principal.KindMTLS})

			goldenRef := resources.ActorRef{Atespace: testAtespace, Name: tmpl.GetMetadata().GetUid()}
			if _, err := svc.CreateActor(withInternalGoldenActor(ctx), &ateapi.CreateActorRequest{
				Actor: &ateapi.Actor{
					Metadata:      &ateapi.ResourceMetadata{Atespace: testAtespace, Name: goldenRef.Name},
					ActorTemplate: tmplRef.ToObjectRef(),
				},
			}); err != nil {
				t.Fatalf("CreateActor golden: %v", err)
			}
			creates, _, _ := client.counts()
			if creates != tc.wantGoldenHook {
				t.Fatalf("golden OnCreateActor calls = %d, want %d", creates, tc.wantGoldenHook)
			}
			if tc.wantGoldenHook == 1 && client.creates[0].GetCallerPrincipal() != nil {
				t.Errorf("golden OnCreateActor caller_principal = %v, want nil", client.creates[0].GetCallerPrincipal())
			}

			// DeleteActorTemplate deletes the golden actor under withInternalGoldenActor.
			if _, err := w.DeleteActorTemplate(ctx, tmplRef, store.Precondition{}); err != nil {
				t.Fatalf("DeleteActorTemplate: %v", err)
			}
			_, _, deletes := client.counts()
			if deletes != tc.wantGoldenHook {
				t.Fatalf("golden OnDeleteActor calls = %d, want %d", deletes, tc.wantGoldenHook)
			}
			if tc.wantGoldenHook == 1 && client.deletes[0].GetCallerPrincipal() != nil {
				t.Errorf("golden OnDeleteActor caller_principal = %v, want nil", client.deletes[0].GetCallerPrincipal())
			}

			// Normal actor DeleteActor still succeeds even when OnDeleteActor fails.
			tmpl2, err := svc.CreateActorTemplate(ctx, &ateapi.CreateActorTemplateRequest{
				ActorTemplate: validActorTemplate(func(at *ateapi.ActorTemplate) {
					at.Metadata = &ateapi.ResourceMetadata{Atespace: testAtespace, Name: "tmpl-user"}
				}),
			})
			if err != nil {
				t.Fatalf("CreateActorTemplate tmpl2: %v", err)
			}
			actorRef := resources.ActorRef{Atespace: testAtespace, Name: "user-actor"}
			created, err := svc.CreateActor(ctx, &ateapi.CreateActorRequest{
				Actor: &ateapi.Actor{
					Metadata:      &ateapi.ResourceMetadata{Atespace: testAtespace, Name: actorRef.Name},
					ActorTemplate: resources.ActorTemplateRefFromActorTemplate(tmpl2).ToObjectRef(),
				},
			})
			if err != nil {
				t.Fatalf("CreateActor user: %v", err)
			}
			if _, err := w.DeleteActor(ctx, actorRef, store.Precondition{}); err != nil {
				t.Fatalf("DeleteActor with failing hook: %v", err)
			}
			if _, err := tracked.GetActor(ctx, actorRef); !errors.Is(err, store.ErrNotFound) {
				t.Fatalf("actor still present after DeleteActor (err=%v)", err)
			}
			_, _, deletesAfter := client.counts()
			if deletesAfter != tc.wantGoldenHook+1 {
				t.Fatalf("total OnDeleteActor calls = %d, want %d", deletesAfter, tc.wantGoldenHook+1)
			}
			delReq := client.deletes[deletesAfter-1]
			wantDel := &hook.OnDeleteActorRequest{
				Atespace:        testAtespace,
				Name:            actorRef.Name,
				Uid:             created.GetMetadata().GetUid(),
				CallerPrincipal: &hook.CallerPrincipal{Principal: &hook.CallerPrincipal_Mtls{Mtls: &hook.MTLSPrincipal{SpiffeId: "spiffe://cluster.local/ns/a/sa/caller"}}},
			}
			if diff := cmp.Diff(wantDel, delReq, protocmp.Transform()); diff != "" {
				t.Errorf("OnDeleteActorRequest mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

type benchHookStore struct {
	store.Interface
	tmpl *ateapi.ActorTemplate
	tag  *ateapi.Tag
}

func (s *benchHookStore) AcquireLease(ctx context.Context, _ string) (*store.Lease, error) {
	return store.NewLease(ctx, func() {}), nil
}

func (s *benchHookStore) GetActor(context.Context, resources.ActorRef) (*ateapi.Actor, error) {
	return nil, store.ErrNotFound
}

func (s *benchHookStore) GetActorTemplate(context.Context, resources.ActorTemplateRef) (*ateapi.ActorTemplate, error) {
	return s.tmpl, nil
}

func (s *benchHookStore) GetTag(context.Context, resources.TagRef) (*ateapi.Tag, error) {
	return s.tag, nil
}

func (s *benchHookStore) CreateActor(_ context.Context, actor *ateapi.Actor) (*ateapi.Actor, error) {
	return actor, nil
}

func BenchmarkCreateActorHooks(b *testing.B) {
	const tmplUID = "11111111-1111-4111-8111-111111111111"
	tmpl := validActorTemplate(func(at *ateapi.ActorTemplate) {
		at.Metadata = &ateapi.ResourceMetadata{Atespace: testAtespace, Name: "tmpl-bench", Uid: tmplUID}
		at.Status = &ateapi.ActorTemplateStatus{
			GoldenSnapshotStatus: &ateapi.GoldenSnapshotStatus{
				GoldenTag: &ateapi.ObjectRef{Atespace: testAtespace, Name: "golden-bench"},
			},
		}
	})
	tag := &ateapi.Tag{
		Metadata: &ateapi.ResourceMetadata{Atespace: testAtespace, Name: "golden-bench", Uid: "22222222-2222-4222-8222-222222222222"},
		Scope:    ateapi.TagScope_TAG_SCOPE_ATESPACE,
		Status: &ateapi.TagStatus{
			ActorTemplateUid: tmplUID,
			Snapshot: &ateapi.Snapshot{
				Uuid:             "33333333-3333-4333-8333-333333333333",
				Generation:       1,
				Owner:            ateapi.SnapshotOwner_SNAPSHOT_OWNER_ACTOR,
				Fidelity:         ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY,
				ActorTemplateUid: tmplUID,
				DurableSnapshot: &ateapi.SnapshotStorage{
					State:  ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED,
					Object: &ateapi.ObjectSnapshot{SnapshotUri: "gs://cluster-bucket/golden"},
				},
			},
		},
	}
	st := &benchHookStore{tmpl: tmpl, tag: tag}
	gates := preview.NewForTest(b, string(preview.GateAPIActorHooks))

	for _, tc := range []struct {
		name    string
		enabled bool
	}{
		{name: "disabled", enabled: false},
		{name: "enabled", enabled: true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			var hooks actorhook.Hooks
			if tc.enabled {
				client := &fakeHookRPCClient{discardCalls: true}
				hooks = newTestHookClient(b, client, false)
			}
			svc, impl := NewRPCService(st, nil, nil, nil, "", nil, nil, "", nil, nil, "", gates, WithActorHooks(hooks))
			impl.clusterSnapshotLocation = "gs://cluster-bucket/"
			ctx := principal.InjectContext(b.Context(), principal.PrincipalInfo{
				ID:   "spiffe://cluster.local/ns/a/sa/bench",
				Kind: principal.KindMTLS,
			})
			req := &ateapi.CreateActorRequest{
				Actor: &ateapi.Actor{
					Metadata:      &ateapi.ResourceMetadata{Atespace: testAtespace, Name: "actor-bench"},
					ActorTemplate: &ateapi.ObjectRef{Atespace: testAtespace, Name: "tmpl-bench"},
				},
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if _, err := svc.CreateActor(ctx, req); err != nil {
					b.Fatalf("CreateActor: %v", err)
				}
			}
		})
	}
}
