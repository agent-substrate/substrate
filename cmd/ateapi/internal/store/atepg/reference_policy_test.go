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
	"slices"
	"testing"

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

// TestExternalVolumeReferencePolicy_Columns checks that the atespaces and
// all_atespaces columns follow the proto through create and update.
func TestExternalVolumeReferencePolicy_Columns(t *testing.T) {
	s := setupPostgresPersistence(t)
	ctx := t.Context()
	createTestAtespace(t, s, testVolumeRef.Atespace)
	createTestVolume(t, s)

	check := func(wantAtespaces []string, wantAll bool) {
		t.Helper()
		var atespaces []string
		var all bool
		if err := s.pool.QueryRow(ctx, `
			SELECT atespaces, all_atespaces FROM external_volume_reference_policies
			WHERE atespace = $1 AND volume_name = $2`, testVolumeRef.Atespace, testVolumeRef.Name).Scan(&atespaces, &all); err != nil {
			t.Fatalf("reading columns: %v", err)
		}
		if !slices.Equal(atespaces, wantAtespaces) || all != wantAll {
			t.Errorf("columns = %v, %v; want %v, %v", atespaces, all, wantAtespaces, wantAll)
		}
	}

	policy, err := s.CreateExternalVolumeReferencePolicy(ctx, testVolumeRef, &ateapi.ReferencePolicy{
		Metadata:  &ateapi.ResourceMetadata{Atespace: testVolumeRef.Atespace, Name: resources.SingletonName},
		Atespaces: []*ateapi.ObjectRef{{Name: "team-b"}, {Name: "team-c"}},
	})
	if err != nil {
		t.Fatalf("CreateExternalVolumeReferencePolicy failed: %v", err)
	}
	check([]string{"team-b", "team-c"}, false)

	update := func(mutate func(*ateapi.ReferencePolicy)) {
		t.Helper()
		policy, err = s.UpdateExternalVolumeReferencePolicy(ctx, testVolumeRef, store.PreconditionFrom(policy), func(p *ateapi.ReferencePolicy) error {
			mutate(p)
			return nil
		})
		if err != nil {
			t.Fatalf("UpdateExternalVolumeReferencePolicy failed: %v", err)
		}
	}
	update(func(p *ateapi.ReferencePolicy) { p.Atespaces = []*ateapi.ObjectRef{{Name: "team-d"}} })
	check([]string{"team-d"}, false)
	update(func(p *ateapi.ReferencePolicy) { p.Atespaces = nil; p.AllAtespaces = true })
	check([]string{}, true)
	update(func(p *ateapi.ReferencePolicy) { p.AllAtespaces = false })
	check([]string{}, false)
}
