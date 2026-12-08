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

package atepg

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/jackc/pgx/v5"
	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/internal/resources"
)

var testVolumeRef = resources.ExternalVolumeRef{Atespace: "team-a", Name: "scratch"}

func createTestVolume(t *testing.T, s *Persistence) {
	t.Helper()
	if _, err := s.CreateExternalVolume(t.Context(), &ateapi.ExternalVolume{
		Metadata: &ateapi.ResourceMetadata{Atespace: testVolumeRef.Atespace, Name: testVolumeRef.Name},
	}); err != nil {
		t.Fatalf("CreateExternalVolume failed: %v", err)
	}
}

func TestUpdateExternalVolumeReferencePolicy_DiscardsMetadataEdits(t *testing.T) {
	testUpdateDiscardsMetadataEdits(t,
		func(t *testing.T, s *Persistence) *ateapi.ReferencePolicy {
			createTestVolume(t, s)
			created, err := s.CreateExternalVolumeReferencePolicy(t.Context(), testVolumeRef, &ateapi.ReferencePolicy{
				Metadata: &ateapi.ResourceMetadata{Atespace: testVolumeRef.Atespace, Name: resources.SingletonName},
			})
			if err != nil {
				t.Fatalf("CreateExternalVolumeReferencePolicy failed: %v", err)
			}
			return created
		},
		func(ctx context.Context, s *Persistence, pc store.Precondition, mutate func(*ateapi.ReferencePolicy) error) (*ateapi.ReferencePolicy, error) {
			return s.UpdateExternalVolumeReferencePolicy(ctx, testVolumeRef, pc, mutate)
		},
		func(ctx context.Context, s *Persistence) (*ateapi.ReferencePolicy, error) {
			return s.GetExternalVolumeReferencePolicy(ctx, testVolumeRef)
		})
}

// referenceGrants returns the consumers in the grant rows of testVolumeRef,
// and whether its all-atespaces row exists.
func referenceGrants(t *testing.T, s *Persistence) ([]string, bool) {
	t.Helper()
	rows, err := s.pool.Query(t.Context(), `
		SELECT atespace FROM external_volume_reference_grants
		WHERE volume_atespace = $1 AND volume_name = $2 ORDER BY atespace`, testVolumeRef.Atespace, testVolumeRef.Name)
	if err != nil {
		t.Fatalf("reading reference grants: %v", err)
	}
	consumers, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatalf("reading reference grants: %v", err)
	}
	var all bool
	if err := s.pool.QueryRow(t.Context(), `
		SELECT EXISTS (SELECT 1 FROM external_volume_all_atespace_grants WHERE volume_atespace = $1 AND volume_name = $2)`,
		testVolumeRef.Atespace, testVolumeRef.Name).Scan(&all); err != nil {
		t.Fatalf("reading all-atespace grants: %v", err)
	}
	return consumers, all
}

func checkReferenceGrants(t *testing.T, s *Persistence, wantConsumers []string, wantAll bool) {
	t.Helper()
	if consumers, all := referenceGrants(t, s); !slices.Equal(consumers, wantConsumers) || all != wantAll {
		t.Errorf("grants = %v, all = %v; want %v, %v", consumers, all, wantConsumers, wantAll)
	}
}

// setupReferencePolicy creates the atespaces named, testVolumeRef, and a
// policy on it listing consumers.
func setupReferencePolicy(t *testing.T, atespaces []string, consumers ...string) (*Persistence, *ateapi.ReferencePolicy) {
	t.Helper()
	s := setupPostgresPersistence(t)
	for _, atespace := range append([]string{testVolumeRef.Atespace}, atespaces...) {
		createTestAtespace(t, s, atespace)
	}
	createTestVolume(t, s)
	policy := &ateapi.ReferencePolicy{Metadata: &ateapi.ResourceMetadata{Atespace: testVolumeRef.Atespace, Name: resources.SingletonName}}
	for _, consumer := range consumers {
		policy.Atespaces = append(policy.Atespaces, &ateapi.ObjectRef{Name: consumer})
	}
	created, err := s.CreateExternalVolumeReferencePolicy(t.Context(), testVolumeRef, policy)
	if err != nil {
		t.Fatalf("CreateExternalVolumeReferencePolicy failed: %v", err)
	}
	return s, created
}

// TestExternalVolumeReferencePolicy_Grants checks that the grant tables follow
// the policy through create, update and delete.
func TestExternalVolumeReferencePolicy_Grants(t *testing.T) {
	s, policy := setupReferencePolicy(t, []string{"team-b", "team-c", "team-d"}, "team-b", "team-c")
	ctx := t.Context()
	checkReferenceGrants(t, s, []string{"team-b", "team-c"}, false)

	update := func(mutate func(*ateapi.ReferencePolicy)) {
		t.Helper()
		var err error
		policy, err = s.UpdateExternalVolumeReferencePolicy(ctx, testVolumeRef, store.PreconditionFrom(policy), func(p *ateapi.ReferencePolicy) error {
			mutate(p)
			return nil
		})
		if err != nil {
			t.Fatalf("UpdateExternalVolumeReferencePolicy failed: %v", err)
		}
	}
	update(func(p *ateapi.ReferencePolicy) { p.Atespaces = []*ateapi.ObjectRef{{Name: "team-c"}, {Name: "team-d"}} })
	checkReferenceGrants(t, s, []string{"team-c", "team-d"}, false)
	update(func(p *ateapi.ReferencePolicy) { p.Atespaces = nil; p.AllAtespaces = true })
	checkReferenceGrants(t, s, nil, true)
	update(func(p *ateapi.ReferencePolicy) {
		p.AllAtespaces = false
		p.Atespaces = []*ateapi.ObjectRef{{Name: "team-b"}}
	})
	checkReferenceGrants(t, s, []string{"team-b"}, false)

	if _, err := s.DeleteExternalVolumeReferencePolicy(ctx, testVolumeRef, store.Precondition{}); err != nil {
		t.Fatalf("DeleteExternalVolumeReferencePolicy failed: %v", err)
	}
	checkReferenceGrants(t, s, nil, false)
}

// TestUpdateExternalVolumeReferencePolicy_ConcurrentUpdate commits a second
// update while the first one runs mutate. The first one must fail with
// ErrVersionConflict and leave the second one's grants in place.
func TestUpdateExternalVolumeReferencePolicy_ConcurrentUpdate(t *testing.T) {
	s, created := setupReferencePolicy(t, []string{"team-b", "team-c", "team-d"}, "team-b")
	ctx := t.Context()

	_, err := s.UpdateExternalVolumeReferencePolicy(ctx, testVolumeRef, store.PreconditionFrom(created), func(p *ateapi.ReferencePolicy) error {
		if _, err := s.UpdateExternalVolumeReferencePolicy(ctx, testVolumeRef, store.PreconditionFrom(created), func(inner *ateapi.ReferencePolicy) error {
			inner.Atespaces = []*ateapi.ObjectRef{{Name: "team-c"}}
			return nil
		}); err != nil {
			t.Fatalf("concurrent UpdateExternalVolumeReferencePolicy failed: %v", err)
		}
		p.Atespaces = []*ateapi.ObjectRef{{Name: "team-d"}}
		return nil
	})
	if !errors.Is(err, store.ErrVersionConflict) {
		t.Fatalf("UpdateExternalVolumeReferencePolicy racing another update = %v, want ErrVersionConflict", err)
	}
	checkReferenceGrants(t, s, []string{"team-c"}, false)
	got, err := s.GetExternalVolumeReferencePolicy(ctx, testVolumeRef)
	if err != nil || got.GetMetadata().GetVersion() != 2 || len(got.GetAtespaces()) != 1 || got.GetAtespaces()[0].GetName() != "team-c" {
		t.Errorf("GetExternalVolumeReferencePolicy = %v, %v; want team-c at version 2", got, err)
	}
}

// TestDeleteAtespace_LeavesReferenceGrants checks that deleting a consumer
// atespace leaves its grant rows, since entries match atespaces by name.
func TestDeleteAtespace_LeavesReferenceGrants(t *testing.T) {
	s, _ := setupReferencePolicy(t, []string{"team-b", "team-c"}, "team-b", "team-c")
	if _, err := s.DeleteAtespace(t.Context(), "team-b", store.Precondition{}); err != nil {
		t.Fatalf("DeleteAtespace failed: %v", err)
	}
	checkReferenceGrants(t, s, []string{"team-b", "team-c"}, false)
}
