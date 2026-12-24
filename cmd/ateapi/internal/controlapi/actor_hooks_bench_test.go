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
	"testing"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/actorhook"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/internal/preview"
	"go.ate.dev/substrate/internal/principal"
	"go.ate.dev/substrate/internal/resources"
)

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
				hooks = newTestHookClient(b, client)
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
