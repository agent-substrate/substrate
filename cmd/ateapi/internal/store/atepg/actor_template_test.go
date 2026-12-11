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
	"fmt"
	"testing"

	"github.com/google/go-cmp/cmp"
	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/internal/resources"
	"google.golang.org/protobuf/testing/protocmp"
)

func createTestActorTemplate(t *testing.T, s *Persistence, atespace, name string) {
	t.Helper()
	if _, err := s.CreateActorTemplate(context.Background(), &ateapi.ActorTemplate{
		Metadata: &ateapi.ResourceMetadata{Atespace: atespace, Name: name},
	}); err != nil {
		t.Fatalf("CreateActorTemplate(%q/%q) failed: %v", atespace, name, err)
	}
}

func TestUpdateActorTemplate_ConcurrentWriteReturnsConflict(t *testing.T) {
	s := setupPostgresPersistence(t)
	ctx := context.Background()
	createTestAtespace(t, s, "team-a")
	createTestActorTemplate(t, s, "team-a", "template-a")
	templateRef := resources.ActorTemplateRef{Atespace: "team-a", Name: "template-a"}
	created, err := s.GetActorTemplate(ctx, templateRef)
	if err != nil {
		t.Fatalf("GetActorTemplate failed: %v", err)
	}

	mutations := 0
	_, err = s.UpdateActorTemplate(ctx, templateRef, store.PreconditionFrom(created), func(toUpdate *ateapi.ActorTemplate) error {
		mutations++
		if _, err := s.UpdateActorTemplate(ctx, templateRef, store.PreconditionFrom(created), func(concurrent *ateapi.ActorTemplate) error {
			concurrent.WorkerSelector = &ateapi.Selector{MatchLabels: map[string]string{"tier": "paid"}}
			return nil
		}); err != nil {
			return fmt.Errorf("concurrent actor template update: %w", err)
		}
		toUpdate.Status = &ateapi.ActorTemplateStatus{GoldenSnapshotStatus: &ateapi.GoldenSnapshotStatus{
			ErrorMessage: "LosingUpdate",
		}}
		return nil
	})
	if !errors.Is(err, store.ErrVersionConflict) {
		t.Fatalf("UpdateActorTemplate error = %v, want ErrVersionConflict", err)
	}
	if mutations != 1 {
		t.Errorf("mutation ran %d times, want 1", mutations)
	}
	stored, err := s.GetActorTemplate(ctx, templateRef)
	if err != nil {
		t.Fatalf("GetActorTemplate failed: %v", err)
	}
	if got := stored.GetWorkerSelector().GetMatchLabels()["tier"]; got != "paid" {
		t.Errorf("worker selector tier = %q, want paid", got)
	}
	if got := stored.GetStatus().GetGoldenSnapshotStatus().GetErrorMessage(); got != "" {
		t.Errorf("status error message = %q, want empty: losing update was persisted", got)
	}
}

func TestGetActorTemplate_BackfillsDefaults(t *testing.T) {
	s := setupPostgresPersistence(t)
	ctx := context.Background()
	createTestAtespace(t, s, "team-a")

	if _, err := s.CreateActorTemplate(ctx, &ateapi.ActorTemplate{
		Metadata:       &ateapi.ResourceMetadata{Atespace: "team-a", Name: "template-a"},
		SnapshotConfig: &ateapi.SnapshotConfig{},
	}); err != nil {
		t.Fatalf("CreateActorTemplate failed: %v", err)
	}

	templateRef := resources.ActorTemplateRef{Atespace: "team-a", Name: "template-a"}
	got, err := s.GetActorTemplate(ctx, templateRef)
	if err != nil {
		t.Fatalf("GetActorTemplate failed: %v", err)
	}
	want := &ateapi.SnapshotConfig{
		PreferredFidelity:    ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY,
		GoldenSnapshotConfig: &ateapi.GoldenSnapshotConfig{Mode: ateapi.GoldenSnapshotMode_GOLDEN_SNAPSHOT_MODE_ENABLED},
	}
	if diff := cmp.Diff(want, got.GetSnapshotConfig(), protocmp.Transform()); diff != "" {
		t.Errorf("GetActorTemplate did not backfill snapshot_config defaults (-want +got):\n%s", diff)
	}

	// ListActorTemplates decodes rows on its own path; it must backfill too.
	page, err := s.ListActorTemplates(ctx, "team-a", store.ListOptions{PageSize: 10})
	if err != nil {
		t.Fatalf("ListActorTemplates failed: %v", err)
	}
	if len(page.Items) != 1 {
		t.Fatalf("ListActorTemplates returned %d items, want 1", len(page.Items))
	}
	if diff := cmp.Diff(want, page.Items[0].GetSnapshotConfig(), protocmp.Transform()); diff != "" {
		t.Errorf("ListActorTemplates did not backfill snapshot_config defaults (-want +got):\n%s", diff)
	}
}

func TestUpdateActorTemplate_DiscardsMetadataEdits(t *testing.T) {
	ref := resources.ActorTemplateRef{Atespace: "team-a", Name: "template-a"}
	testUpdateDiscardsMetadataEdits(t,
		func(t *testing.T, s *Persistence) *ateapi.ActorTemplate {
			createTestActorTemplate(t, s, ref.Atespace, ref.Name)
			tmpl, err := s.GetActorTemplate(t.Context(), ref)
			if err != nil {
				t.Fatalf("GetActorTemplate failed: %v", err)
			}
			return tmpl
		},
		func(ctx context.Context, s *Persistence, pc store.Precondition, mutate func(*ateapi.ActorTemplate) error) (*ateapi.ActorTemplate, error) {
			return s.UpdateActorTemplate(ctx, ref, pc, mutate)
		},
		func(ctx context.Context, s *Persistence) (*ateapi.ActorTemplate, error) {
			return s.GetActorTemplate(ctx, ref)
		})
}

func TestListPendingGoldenActorTemplates(t *testing.T) {
	s := setupPostgresPersistence(t)
	ctx := context.Background()
	createTestAtespace(t, s, "team-a")

	// 1. Disabled golden snapshot -> never returned by ListPendingGoldenActorTemplates.
	if _, err := s.CreateActorTemplate(ctx, &ateapi.ActorTemplate{
		Metadata: &ateapi.ResourceMetadata{Atespace: "team-a", Name: "t-disabled"},
		SnapshotConfig: &ateapi.SnapshotConfig{
			GoldenSnapshotConfig: &ateapi.GoldenSnapshotConfig{
				Mode: ateapi.GoldenSnapshotMode_GOLDEN_SNAPSHOT_MODE_DISABLED,
			},
		},
	}); err != nil {
		t.Fatalf("CreateActorTemplate(disabled): %v", err)
	}

	// 2. Enabled golden snapshot (pending) -> returned until updated to terminal status.
	pending, err := s.CreateActorTemplate(ctx, &ateapi.ActorTemplate{
		Metadata: &ateapi.ResourceMetadata{Atespace: "team-a", Name: "t-pending"},
		SnapshotConfig: &ateapi.SnapshotConfig{
			GoldenSnapshotConfig: &ateapi.GoldenSnapshotConfig{
				Mode: ateapi.GoldenSnapshotMode_GOLDEN_SNAPSHOT_MODE_ENABLED,
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateActorTemplate(pending): %v", err)
	}

	page, err := s.ListPendingGoldenActorTemplates(ctx, store.ListOptions{PageSize: 10})
	if err != nil {
		t.Fatalf("ListPendingGoldenActorTemplates: %v", err)
	}
	if len(page.Items) != 1 || page.Items[0].GetMetadata().GetName() != "t-pending" {
		t.Fatalf("pending items = %v, want only [t-pending]", page.Items)
	}

	// Updating to a terminal golden tag clears golden_snapshot_pending.
	ref := resources.ActorTemplateRef{Atespace: "team-a", Name: "t-pending"}
	if _, err := s.UpdateActorTemplate(ctx, ref, store.PreconditionFrom(pending), func(tmpl *ateapi.ActorTemplate) error {
		tmpl.Status = &ateapi.ActorTemplateStatus{
			GoldenSnapshotStatus: &ateapi.GoldenSnapshotStatus{
				GoldenTag: &ateapi.ObjectRef{Atespace: "team-a", Name: "tag-1"},
			},
		}
		return nil
	}); err != nil {
		t.Fatalf("UpdateActorTemplate: %v", err)
	}

	page, err = s.ListPendingGoldenActorTemplates(ctx, store.ListOptions{PageSize: 10})
	if err != nil {
		t.Fatalf("ListPendingGoldenActorTemplates after done: %v", err)
	}
	if len(page.Items) != 0 {
		t.Fatalf("pending items after done = %d, want 0", len(page.Items))
	}

	// Simulate a pre-migration row defaulted to golden_snapshot_pending=TRUE and verify lazy clearing.
	if _, err := s.pool.Exec(ctx, `UPDATE actor_templates SET golden_snapshot_pending = TRUE WHERE atespace = 'team-a' AND name = 't-disabled'`); err != nil {
		t.Fatalf("seed pre-migration row: %v", err)
	}
	disabled, err := s.GetActorTemplate(ctx, resources.ActorTemplateRef{Atespace: "team-a", Name: "t-disabled"})
	if err != nil {
		t.Fatalf("GetActorTemplate(disabled): %v", err)
	}
	if err := s.ClearActorTemplateGoldenPending(ctx, resources.ActorTemplateRef{Atespace: "team-a", Name: "t-disabled"}, disabled.GetMetadata().GetVersion()); err != nil {
		t.Fatalf("ClearActorTemplateGoldenPending: %v", err)
	}
	page, err = s.ListPendingGoldenActorTemplates(ctx, store.ListOptions{PageSize: 10})
	if err != nil {
		t.Fatalf("ListPendingGoldenActorTemplates after clear: %v", err)
	}
	if len(page.Items) != 0 {
		t.Fatalf("pending items after clear = %d, want 0", len(page.Items))
	}
}
