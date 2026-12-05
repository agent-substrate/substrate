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
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/cmd/ateapi/internal/store/storetest"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/objectstoreplugin/objectstoreplugintest"
	"go.ate.dev/substrate/internal/preview"
	"go.ate.dev/substrate/internal/resources"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/testing/protocmp"
)

// validActorTemplate returns the smallest template that passes create
// validation; mutations tweak it per test case. The snapshot scopes and
// resume policy are set explicitly because TestValidateActorTemplate
// exercises validation directly, without defaulting.
func validActorTemplate(mutations ...func(*ateapi.ActorTemplate)) *ateapi.ActorTemplate {
	template := &ateapi.ActorTemplate{
		Metadata:   &ateapi.ResourceMetadata{Atespace: "ns1", Name: "tmpl-a"},
		Containers: []*ateapi.Container{{Name: "main", Image: "example.com/app:v1@sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"}},
		SnapshotConfig: &ateapi.SnapshotConfig{
			PreferredFidelity: ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY,
		},
		Resources: &ateapi.ResourceRequirements{Limits: resources.CPUMemory(1000, 512<<20)},
	}
	for _, m := range mutations {
		m(template)
	}
	return template
}

// TestCreateActorTemplate covers the atespace precondition: creation fails
// while the atespace is missing, and succeeds once the atespace exists.
func TestCreateActorTemplate(t *testing.T) {
	persistence := newTestPersistence(t)
	impl := newServiceImpl(persistence, nil, testGates)
	impl.clusterSnapshotLocation = "gs://cluster-bucket/"
	s := &RPCService{gates: testGates, impl: impl}
	ctx := context.Background()
	req := func(atespace, name string) *ateapi.CreateActorTemplateRequest {
		return &ateapi.CreateActorTemplateRequest{ActorTemplate: validActorTemplate(func(tmpl *ateapi.ActorTemplate) {
			tmpl.Metadata = &ateapi.ResourceMetadata{Atespace: atespace, Name: name}
		})}
	}

	if _, err := s.CreateActorTemplate(ctx, req("ns-missing", "tmpl-a")); apierror.Code(err) != codes.FailedPrecondition {
		t.Errorf("CreateActorTemplate in missing atespace = %v, want FailedPrecondition", err)
	}

	if _, err := persistence.CreateAtespace(ctx, &ateapi.Atespace{Metadata: &ateapi.ResourceMetadata{Name: "ns1"}}); err != nil {
		t.Fatalf("CreateAtespace failed: %v", err)
	}
	created, err := s.CreateActorTemplate(ctx, req("ns1", "tmpl-a"))
	if err != nil {
		t.Fatalf("CreateActorTemplate failed: %v", err)
	}
	if created.GetMetadata().GetName() != "tmpl-a" {
		t.Errorf("created name = %q, want tmpl-a", created.GetMetadata().GetName())
	}
}

// TestCreateActorTemplate_RequiresSnapshotLocation pins that create rejects,
// with FailedPrecondition, a template whose actors would have no snapshot
// location: neither storageLocation nor --snapshot-location.
func TestCreateActorTemplate_RequiresSnapshotLocation(t *testing.T) {
	tests := []struct {
		name                    string
		gates                   []string
		optOut                  bool
		clusterSnapshotLocation string
		location                string
		wantCode                codes.Code
	}{{
		name:                    "gate off, cluster location set",
		clusterSnapshotLocation: "gs://cluster-bucket/",
		wantCode:                codes.OK,
	}, {
		name:     "gate off, no cluster location",
		wantCode: codes.FailedPrecondition,
	}, {
		name:     "gate on, location set, no cluster location",
		gates:    []string{"PerTemplateSnapshotLocation"},
		location: "gs://my-bucket/snapshots",
		wantCode: codes.OK,
	}, {
		name:                    "gate on, no location, cluster location set",
		gates:                   []string{"PerTemplateSnapshotLocation"},
		clusterSnapshotLocation: "gs://cluster-bucket/",
		wantCode:                codes.OK,
	}, {
		name:                    "gate on, opted out, no location, cluster location set",
		gates:                   []string{"PerTemplateSnapshotLocation"},
		optOut:                  true,
		clusterSnapshotLocation: "gs://cluster-bucket/",
		wantCode:                codes.OK,
	}, {
		name:     "gate on, no location, no cluster location",
		gates:    []string{"PerTemplateSnapshotLocation"},
		wantCode: codes.FailedPrecondition,
	}}
	for i, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gates := preview.NewForTest(t, tt.gates...)
			persistence := newTestPersistence(t)
			impl := newServiceImpl(persistence, nil, gates)
			impl.clusterSnapshotLocation = tt.clusterSnapshotLocation
			s := &RPCService{gates: gates, impl: impl}
			ctx := context.Background()
			if _, err := persistence.CreateAtespace(ctx, &ateapi.Atespace{Metadata: &ateapi.ResourceMetadata{Name: "ns1"}}); err != nil {
				t.Fatalf("CreateAtespace failed: %v", err)
			}
			if tt.optOut {
				ctx = preview.ContextWithOptOut(ctx)
			}
			req := &ateapi.CreateActorTemplateRequest{ActorTemplate: validActorTemplate(func(tmpl *ateapi.ActorTemplate) {
				tmpl.Metadata = &ateapi.ResourceMetadata{Atespace: "ns1", Name: fmt.Sprintf("tmpl-%d", i)}
				tmpl.SnapshotConfig.StorageLocation = tt.location
			})}
			if _, err := s.CreateActorTemplate(ctx, req); apierror.Code(err) != tt.wantCode {
				t.Errorf("CreateActorTemplate error = %v, want code %v", err, tt.wantCode)
			}
		})
	}
}

// TestCreateActorTemplateIgnoresServerOwnedFields pins the create contract:
// status on the request is dropped and new templates start with an empty
// status. The store persists whatever the handler hands it, so the handler is
// the only guard.
func TestCreateActorTemplateIgnoresServerOwnedFields(t *testing.T) {
	persistence := newTestPersistence(t)
	impl := newServiceImpl(persistence, nil, testGates)
	impl.clusterSnapshotLocation = "gs://cluster-bucket/"
	s := &RPCService{gates: testGates, impl: impl}
	ctx := context.Background()

	if _, err := persistence.CreateAtespace(ctx, &ateapi.Atespace{Metadata: &ateapi.ResourceMetadata{Name: "ns1"}}); err != nil {
		t.Fatalf("CreateAtespace failed: %v", err)
	}

	in := validActorTemplate(func(tmpl *ateapi.ActorTemplate) {
		tmpl.Metadata.Uid = "11111111-1111-1111-1111-111111111111"
		tmpl.Metadata.Version = 42
		tmpl.WorkerSelector = &ateapi.Selector{MatchLabels: map[string]string{"pool": "default"}}
		tmpl.Containers = []*ateapi.Container{{Name: "main", Image: "example.com/app:v1@sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"}}
		tmpl.Resources = &ateapi.ResourceRequirements{Limits: resources.CPUMemory(1000, 1<<30)}
		// Server-owned status a client must not be able to set.
		tmpl.Status = &ateapi.ActorTemplateStatus{
			GoldenSnapshotStatus: &ateapi.GoldenSnapshotStatus{
				GoldenTag: &ateapi.ObjectRef{Atespace: "ns1", Name: "golden-tag"},
			},
		}
	})
	created, err := s.CreateActorTemplate(ctx, &ateapi.CreateActorTemplateRequest{ActorTemplate: in})
	if err != nil {
		t.Fatalf("CreateActorTemplate failed: %v", err)
	}

	want := validActorTemplate(func(tmpl *ateapi.ActorTemplate) {
		tmpl.Metadata.Version = 1
		tmpl.SnapshotConfig.GoldenSnapshotConfig = &ateapi.GoldenSnapshotConfig{Mode: ateapi.GoldenSnapshotMode_GOLDEN_SNAPSHOT_MODE_ENABLED}
		tmpl.WorkerSelector = in.GetWorkerSelector()
		tmpl.Containers = in.GetContainers()
		tmpl.Resources = in.GetResources()
		tmpl.Status = &ateapi.ActorTemplateStatus{}
	})
	if diff := cmp.Diff(want, created, protocmp.Transform(), ignoreUID, ignoreTimestamps); diff != "" {
		t.Errorf("CreateActorTemplate response mismatch (-want +got):\n%s", diff)
	}
	if got := created.GetMetadata().GetUid(); got == "" || got == in.GetMetadata().GetUid() {
		t.Errorf("created uid = %q, want a fresh server-assigned uid", got)
	}
}

// TestCreateActorTemplateDefaultsOmittedSnapshotConfig pins that
// snapshot_config is optional: create fills an omitted one with every default.
func TestCreateActorTemplateDefaultsOmittedSnapshotConfig(t *testing.T) {
	persistence := newTestPersistence(t)
	impl := newServiceImpl(persistence, nil, testGates)
	impl.clusterSnapshotLocation = "gs://cluster-bucket/"
	s := &RPCService{gates: testGates, impl: impl}
	ctx := context.Background()
	if _, err := persistence.CreateAtespace(ctx, &ateapi.Atespace{Metadata: &ateapi.ResourceMetadata{Name: "ns1"}}); err != nil {
		t.Fatalf("CreateAtespace failed: %v", err)
	}

	created, err := s.CreateActorTemplate(ctx, &ateapi.CreateActorTemplateRequest{ActorTemplate: validActorTemplate(func(tmpl *ateapi.ActorTemplate) {
		tmpl.SnapshotConfig = nil
	})})
	if err != nil {
		t.Fatalf("CreateActorTemplate failed: %v", err)
	}
	want := &ateapi.SnapshotConfig{
		PreferredFidelity:    ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY,
		GoldenSnapshotConfig: &ateapi.GoldenSnapshotConfig{Mode: ateapi.GoldenSnapshotMode_GOLDEN_SNAPSHOT_MODE_ENABLED},
	}
	if diff := cmp.Diff(want, created.GetSnapshotConfig(), protocmp.Transform()); diff != "" {
		t.Errorf("CreateActorTemplate snapshot_config mismatch (-want +got):\n%s", diff)
	}
}

func TestDeleteActorTemplate(t *testing.T) {
	tests := []struct {
		name            string
		actorDeleted    bool
		tagDeleted      bool
		pendingTag      bool
		completedGolden bool
		// failPrefix makes object storage fail cleanup for this resource kind.
		failPrefix            string
		wantActorAfterFailure bool
		staleGuard            bool
	}{
		{name: "golden actor and tag"},
		{name: "golden actor already deleted", actorDeleted: true},
		{name: "golden tag absent", tagDeleted: true},
		{name: "no golden resources", actorDeleted: true, tagDeleted: true},
		{name: "incomplete golden tag", pendingTag: true},
		{name: "actor recreated after golden snapshot completes", completedGolden: true},
		{name: "actor cleanup failure", failPrefix: "/actors/", wantActorAfterFailure: true},
		{name: "tag cleanup failure", failPrefix: "/tags/"},
		{name: "stale guard refused before cleanup", staleGuard: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			persistence := newTestPersistence(t)
			tmpl := seedSubstrateTemplate(t, ctx, persistence, "tmpl")
			templateRef := resources.ActorTemplateRefFromActorTemplate(tmpl)
			goldenRef := resources.ActorRef{Atespace: "team-a", Name: tmpl.GetMetadata().GetUid()}
			actor := storetest.MustCreateActor(t, ctx, persistence, &ateapi.Actor{
				Metadata:      &ateapi.ResourceMetadata{Atespace: goldenRef.Atespace, Name: goldenRef.Name},
				ActorTemplate: templateRef.ToObjectRef(),
				Status:        &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_SUSPENDED},
			})
			workflow, objects := newFinalizeWorkflow(persistence)
			actorURI := mustActorSnapshotURI(t, tmpl, actor, "snapshot")
			objects.PutSnapshot(t, actorURI, "manifest.json")
			actor = mustUpdateActorStatus(t, ctx, persistence, actor, func(s *ateapi.ActorStatus) {
				s.LastAssignedGeneration = 1
				s.Snapshots = []*ateapi.Snapshot{
					newDurableSnapshot(1, ateapi.SnapshotOwner_SNAPSHOT_OWNER_ACTOR, ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY, tmpl.GetMetadata().GetUid(), actorURI.Name(), actorURI.String(), ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED),
				}
			})
			var tag *ateapi.Tag
			if tt.pendingTag {
				tagRef := resources.TagRef(goldenRef)
				snapshot := findLatestDurableSnapshot(actor.GetStatus(), ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED)
				var err error
				tag, err = workflow.ensureTagReserved(ctx, tagRef, actor, snapshot, tagToCreate(goldenRef, goldenRef.Name))
				if err != nil {
					t.Fatal(err)
				}
				tag, _, err = workflow.ensureTagSnapshotRecorded(ctx, tag, tmpl, snapshot)
				if err != nil {
					t.Fatal(err)
				}
			} else {
				var err error
				tag, err = workflow.TagActorSnapshot(ctx, tagToCreate(goldenRef, goldenRef.Name))
				if err != nil {
					t.Fatal(err)
				}
			}
			tagRef := resources.TagRefFromTag(tag)
			tagURI := mustReservedTagSnapshotURI(t, tag)
			objects.PutSnapshot(t, tagURI, "manifest.json")
			svc := &RPCService{gates: testGates, impl: newServiceImpl(persistence, nil, testGates), actorWorkflow: workflow, objectStorePlugin: objectstoreplugintest.ControlClient(objects)}
			// The handler must clean up an active golden actor.
			mustUpdateActorStatus(t, ctx, persistence, actor, func(s *ateapi.ActorStatus) {
				s.State = ateapi.ActorState_ACTOR_STATE_RUNNING
			})
			var replacement *ateapi.Actor
			if tt.completedGolden {
				reconciler := &ActorTemplateReconciler{persistence: persistence, control: svc}
				if err := reconciler.saveGoldenTag(ctx, tmpl, goldenRef.ToObjectRef()); err != nil {
					t.Fatal(err)
				}
				var err error
				tmpl, err = persistence.GetActorTemplate(ctx, templateRef)
				if err != nil {
					t.Fatal(err)
				}
				replacement, err = svc.CreateActor(ctx, &ateapi.CreateActorRequest{Actor: &ateapi.Actor{
					Metadata:      &ateapi.ResourceMetadata{Atespace: goldenRef.Atespace, Name: goldenRef.Name},
					ActorTemplate: templateRef.ToObjectRef(),
				}})
				if err != nil {
					t.Fatal(err)
				}
			}
			if tt.actorDeleted {
				if _, err := workflow.DeleteActor(ctx, goldenRef, store.Precondition{}); err != nil {
					t.Fatal(err)
				}
			}
			if tt.tagDeleted {
				// DeleteTag refuses the golden tag of a live template.
				if _, err := workflow.DeleteTag(ctx, tagRef, store.Precondition{}); err != nil {
					t.Fatal(err)
				}
			}
			if tt.failPrefix != "" {
				objects.OnDelete = func(_, key string) error {
					if strings.Contains(key, tt.failPrefix) {
						return errObjectStore
					}
					return nil
				}
			}
			if tt.staleGuard {
				current, err := persistence.GetActorTemplate(ctx, templateRef)
				if err != nil {
					t.Fatal(err)
				}
				stale := store.Precondition{UID: current.GetMetadata().GetUid(), Version: current.GetMetadata().GetVersion() + 1}
				if _, err := workflow.DeleteActorTemplate(ctx, templateRef, stale); apierror.Code(err) != codes.Aborted {
					t.Fatalf("DeleteActorTemplate with a stale version = %v, want code Aborted", err)
				}
				if _, err := persistence.GetActor(ctx, goldenRef); err != nil {
					t.Fatalf("golden actor after the refused delete: %v", err)
				}
				if _, err := persistence.GetTag(ctx, tagRef); err != nil {
					t.Fatalf("golden tag after the refused delete: %v", err)
				}
				if current, err := persistence.GetActorTemplate(ctx, templateRef); err != nil || current.GetMetadata().GetDeleteTime() != nil {
					t.Fatalf("template after the refused delete = %v, %v; want it present and not marked", current, err)
				}
			}
			req := &ateapi.DeleteActorTemplateRequest{ActorTemplate: templateRef.ToObjectRef()}
			deleted, err := svc.DeleteActorTemplate(ctx, req)
			if tt.failPrefix != "" {
				if !isObjectStoreErr(err) {
					t.Fatalf("DeleteActorTemplate = %v, want object storage error", err)
				}
				admitted, getErr := persistence.GetActorTemplate(ctx, templateRef)
				if getErr != nil {
					t.Fatalf("template lost after cleanup failure: %v", getErr)
				}
				if admitted.GetMetadata().GetDeleteTime() == nil {
					t.Fatal("a failed delete left delete_time unset")
				}
				if _, err := persistence.GetTag(ctx, tagRef); err != nil {
					t.Fatalf("tag lost after cleanup failure: %v", err)
				}
				_, actorErr := persistence.GetActor(ctx, goldenRef)
				if tt.wantActorAfterFailure && actorErr != nil || !tt.wantActorAfterFailure && !errors.Is(actorErr, store.ErrNotFound) {
					t.Fatalf("GetActor after failure = %v, want present %v", actorErr, tt.wantActorAfterFailure)
				}
				if _, err := svc.DeleteActorTemplate(ctx, req); !isObjectStoreErr(err) {
					t.Fatalf("retried DeleteActorTemplate = %v, want object storage error", err)
				}
				retried, retryErr := persistence.GetActorTemplate(ctx, templateRef)
				if retryErr != nil {
					t.Fatalf("template lost after a retried cleanup failure: %v", retryErr)
				}
				if got, want := retried.GetMetadata().GetVersion(), admitted.GetMetadata().GetVersion(); got != want {
					t.Errorf("a retried delete moved the version to %d, want %d", got, want)
				}
				objects.OnDelete = nil
				deleted, err = svc.DeleteActorTemplate(ctx, req)
			}
			if err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(tmpl, deleted, protocmp.Transform(), ignoreVersion, ignoreTimestamps); diff != "" {
				t.Fatalf("deleted template mismatch (-want +got):\n%s", diff)
			}
			if deleted.GetMetadata().GetDeleteTime() == nil {
				t.Fatal("the deleted template carries no delete_time")
			}
			if _, err := persistence.GetActorTemplate(ctx, templateRef); !errors.Is(err, store.ErrNotFound) {
				t.Fatalf("GetActorTemplate after delete = %v, want NotFound", err)
			}
			gotActor, err := persistence.GetActor(ctx, goldenRef)
			if replacement != nil {
				if err != nil {
					t.Fatalf("replacement actor after template deletion: %v", err)
				}
				if diff := cmp.Diff(replacement, gotActor, protocmp.Transform()); diff != "" {
					t.Errorf("replacement actor changed (-want +got):\n%s", diff)
				}
			} else if !errors.Is(err, store.ErrNotFound) {
				t.Fatalf("GetActor after delete = %v, want NotFound", err)
			}
			if _, err := persistence.GetTag(ctx, tagRef); !errors.Is(err, store.ErrNotFound) {
				t.Fatalf("GetTag after delete = %v, want NotFound", err)
			}
			for _, uri := range []resources.SnapshotURI{actorURI, tagURI} {
				if got := objects.Snapshot(t, uri); len(got) != 0 {
					t.Errorf("snapshot %s still holds %v", uri, got)
				}
			}
			if _, err := svc.DeleteActorTemplate(ctx, req); apierror.Code(err) != codes.NotFound {
				t.Fatalf("delete missing template = %v, want NotFound", err)
			}
		})
	}
}

func TestDeleteActorTemplatePreservesUnrelatedResources(t *testing.T) {
	for _, tt := range []struct {
		name          string
		disabled      bool
		sameTemplate  bool
		otherAtespace bool
	}{
		{name: "disabled golden snapshots", disabled: true},
		{name: "disabled golden snapshots with matching template", disabled: true, sameTemplate: true},
		{name: "another template"},
		{name: "another actor from the same template", sameTemplate: true},
		{name: "same template name in another atespace", otherAtespace: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			persistence := newTestPersistence(t)
			workflow, objects := newFinalizeWorkflow(persistence)
			workflow.clusterSnapshotLocation = testStorageLocation
			impl := newServiceImpl(persistence, nil, testGates)
			impl.clusterSnapshotLocation = testStorageLocation
			svc := &RPCService{gates: testGates, impl: impl, actorWorkflow: workflow, objectStorePlugin: objectstoreplugintest.ControlClient(objects)}
			mode := ateapi.GoldenSnapshotMode_GOLDEN_SNAPSHOT_MODE_ENABLED
			if tt.disabled {
				mode = ateapi.GoldenSnapshotMode_GOLDEN_SNAPSHOT_MODE_DISABLED
			}
			template, err := svc.CreateActorTemplate(ctx, &ateapi.CreateActorTemplateRequest{ActorTemplate: validActorTemplate(func(tmpl *ateapi.ActorTemplate) {
				tmpl.Metadata = &ateapi.ResourceMetadata{Atespace: "team-a", Name: "target"}
				tmpl.SnapshotConfig.GoldenSnapshotConfig = &ateapi.GoldenSnapshotConfig{Mode: mode}
			})})
			if err != nil {
				t.Fatal(err)
			}
			actorTemplate := template
			if !tt.sameTemplate {
				atespace, name := "team-a", "other"
				if tt.otherAtespace {
					atespace, name = "team-b", template.GetMetadata().GetName()
					storetest.MustCreateAtespace(t, ctx, persistence, atespace)
				}
				actorTemplate, err = svc.CreateActorTemplate(ctx, &ateapi.CreateActorTemplateRequest{ActorTemplate: validActorTemplate(func(tmpl *ateapi.ActorTemplate) {
					tmpl.Metadata = &ateapi.ResourceMetadata{Atespace: atespace, Name: name}
					tmpl.SnapshotConfig.GoldenSnapshotConfig = &ateapi.GoldenSnapshotConfig{Mode: ateapi.GoldenSnapshotMode_GOLDEN_SNAPSHOT_MODE_DISABLED}
				})})
				if err != nil {
					t.Fatal(err)
				}
			}
			actorName := template.GetMetadata().GetUid()
			if tt.sameTemplate && !tt.disabled {
				actorName = "ordinary-actor"
			}
			actor, err := svc.CreateActor(ctx, &ateapi.CreateActorRequest{Actor: &ateapi.Actor{
				Metadata:      &ateapi.ResourceMetadata{Atespace: "team-a", Name: actorName},
				ActorTemplate: resources.ActorTemplateRefFromActorTemplate(actorTemplate).ToObjectRef(),
			}})
			if err != nil {
				t.Fatal(err)
			}
			actorRef := resources.ActorRefFromActor(actor)
			actorURI, err := resources.NewActorSnapshotURI(testStorageLocation, actorRef.Atespace, actor.GetMetadata().GetUid(), "snapshot")
			if err != nil {
				t.Fatal(err)
			}
			objects.PutSnapshot(t, actorURI, "manifest.json")
			actor = mustUpdateActorStatus(t, ctx, persistence, actor, func(s *ateapi.ActorStatus) {
				s.LastAssignedGeneration = 1
				s.Snapshots = []*ateapi.Snapshot{newDurableSnapshot(1, ateapi.SnapshotOwner_SNAPSHOT_OWNER_ACTOR, ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY, actorTemplate.GetMetadata().GetUid(), actorURI.Name(), actorURI.String(), ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED)}
			})
			tagRequest := tagToCreate(actorRef, template.GetMetadata().GetUid())
			tagRequest.Metadata.Atespace = actorRef.Atespace
			tag, err := svc.CreateTag(ctx, &ateapi.CreateTagRequest{Tag: tagRequest})
			if err != nil {
				t.Fatal(err)
			}
			tagURI := mustReservedTagSnapshotURI(t, tag)
			if _, err := svc.DeleteActorTemplate(ctx, &ateapi.DeleteActorTemplateRequest{ActorTemplate: resources.ActorTemplateRefFromActorTemplate(template).ToObjectRef()}); err != nil {
				t.Fatal(err)
			}
			if _, err := persistence.GetActorTemplate(ctx, resources.ActorTemplateRefFromActorTemplate(template)); !errors.Is(err, store.ErrNotFound) {
				t.Errorf("GetActorTemplate after deletion = %v, want NotFound", err)
			}
			retainedActor, err := persistence.GetActor(ctx, actorRef)
			if err != nil {
				t.Errorf("unrelated actor after template deletion: %v", err)
			} else if diff := cmp.Diff(actor, retainedActor, protocmp.Transform()); diff != "" {
				t.Errorf("unrelated actor changed (-want +got):\n%s", diff)
			}
			retainedTag, err := persistence.GetTag(ctx, resources.TagRefFromTag(tag))
			if err != nil {
				t.Errorf("unrelated tag after template deletion: %v", err)
			} else if diff := cmp.Diff(tag, retainedTag, protocmp.Transform()); diff != "" {
				t.Errorf("unrelated tag changed (-want +got):\n%s", diff)
			}
			for _, uri := range []resources.SnapshotURI{actorURI, tagURI} {
				if got := objects.Snapshot(t, uri); len(got) == 0 {
					t.Errorf("unrelated snapshot %s was collected", uri)
				}
			}
		})
	}
}

func TestDeleteActorTemplateResourcesChangedBeforeCleanup(t *testing.T) {
	for _, name := range []string{"actor repointed", "actor replaced", "tag replaced"} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			persistence := newTestPersistence(t)
			workflow, objects := newFinalizeWorkflow(persistence)
			workflow.clusterSnapshotLocation = testStorageLocation
			impl := newServiceImpl(persistence, nil, testGates)
			impl.clusterSnapshotLocation = testStorageLocation
			svc := &RPCService{gates: testGates, impl: impl, actorWorkflow: workflow, objectStorePlugin: objectstoreplugintest.ControlClient(objects)}
			createTemplate := func(name string) *ateapi.ActorTemplate {
				t.Helper()
				tmpl, err := svc.CreateActorTemplate(ctx, &ateapi.CreateActorTemplateRequest{ActorTemplate: validActorTemplate(func(tmpl *ateapi.ActorTemplate) {
					tmpl.Metadata = &ateapi.ResourceMetadata{Atespace: "team-a", Name: name}
				})})
				if err != nil {
					t.Fatal(err)
				}
				return tmpl
			}
			createActor := func(tmpl *ateapi.ActorTemplate, name string) *ateapi.Actor {
				t.Helper()
				actor, err := svc.CreateActor(ctx, &ateapi.CreateActorRequest{Actor: &ateapi.Actor{
					Metadata:      &ateapi.ResourceMetadata{Atespace: "team-a", Name: name},
					ActorTemplate: resources.ActorTemplateRefFromActorTemplate(tmpl).ToObjectRef(),
				}})
				if err != nil {
					t.Fatal(err)
				}
				uri, err := resources.NewActorSnapshotURI(testStorageLocation, "team-a", actor.GetMetadata().GetUid(), "snapshot")
				if err != nil {
					t.Fatal(err)
				}
				objects.PutSnapshot(t, uri, "manifest.json")
				return mustUpdateActorStatus(t, ctx, persistence, actor, func(s *ateapi.ActorStatus) {
					s.LastAssignedGeneration = 1
					s.Snapshots = []*ateapi.Snapshot{newDurableSnapshot(1, ateapi.SnapshotOwner_SNAPSHOT_OWNER_ACTOR, ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY, tmpl.GetMetadata().GetUid(), uri.Name(), uri.String(), ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED)}
				})
			}
			tmpl, other := createTemplate("target"), createTemplate("other")
			goldenName := tmpl.GetMetadata().GetUid()
			actor := createActor(tmpl, goldenName)
			actorRef := resources.ActorRefFromActor(actor)
			createTag := func(source *ateapi.Actor) *ateapi.Tag {
				t.Helper()
				req := tagToCreate(resources.ActorRefFromActor(source), goldenName)
				req.Metadata.Atespace = "team-a"
				tag, err := svc.CreateTag(ctx, &ateapi.CreateTagRequest{Tag: req})
				if err != nil {
					t.Fatal(err)
				}
				return tag
			}
			var retainedActor *ateapi.Actor
			var retainedTag *ateapi.Tag
			hooked := &hookedStore{Interface: persistence, beforeLeaseKey: actorLeaseKey(actorRef)}
			switch name {
			case "actor repointed":
				hooked.beforeLease = func() {
					var err error
					retainedActor, err = svc.UpdateActor(ctx, &ateapi.UpdateActorRequest{Actor: &ateapi.Actor{
						Metadata:      proto.CloneOf(actor.GetMetadata()),
						ActorTemplate: resources.ActorTemplateRefFromActorTemplate(other).ToObjectRef(),
					}})
					if err != nil {
						t.Fatal(err)
					}
					if retainedActor.GetMetadata().GetUid() != actor.GetMetadata().GetUid() || retainedActor.GetMetadata().GetVersion() == actor.GetMetadata().GetVersion() {
						t.Fatal("repoint must preserve the UID and change the version")
					}
				}
			case "actor replaced":
				hooked.beforeLease = func() {
					if _, err := svc.DeleteActor(ctx, &ateapi.DeleteActorRequest{Actor: actorRef.ToObjectRef()}); err != nil {
						t.Fatal(err)
					}
					retainedActor = createActor(other, goldenName)
					if retainedActor.GetMetadata().GetUid() == actor.GetMetadata().GetUid() || retainedActor.GetMetadata().GetVersion() != actor.GetMetadata().GetVersion() {
						t.Fatal("replacement must change the UID at the same version")
					}
				}
			case "tag replaced":
				tag := createTag(actor)
				tagRef := resources.TagRefFromTag(tag)
				retainedActor = createActor(other, "other-actor")
				hooked.beforeLeaseKey = "lease:tag:" + tagRef.Atespace + ":" + tagRef.Name
				hooked.beforeLease = func() {
					if _, err := svc.DeleteTag(ctx, &ateapi.DeleteTagRequest{Tag: tagRef.ToObjectRef()}); err != nil {
						t.Fatal(err)
					}
					retainedTag = createTag(retainedActor)
					if retainedTag.GetMetadata().GetUid() == tag.GetMetadata().GetUid() || retainedTag.GetMetadata().GetVersion() != tag.GetMetadata().GetVersion() {
						t.Fatal("replacement must change the UID at the same version")
					}
				}
			}
			workflow.store = hooked
			req := &ateapi.DeleteActorTemplateRequest{ActorTemplate: resources.ActorTemplateRefFromActorTemplate(tmpl).ToObjectRef()}
			for _, wantCode := range []codes.Code{codes.Aborted, codes.OK} {
				if _, err := svc.DeleteActorTemplate(ctx, req); apierror.Code(err) != wantCode {
					t.Errorf("DeleteActorTemplate = %v, want code %v", err, wantCode)
				}
				if hooked.beforeLease != nil || retainedActor == nil {
					t.Fatal("cleanup did not reach the resource lease")
				}
				got, err := persistence.GetActor(ctx, resources.ActorRefFromActor(retainedActor))
				if err != nil {
					t.Errorf("retained actor: %v", err)
				} else if diff := cmp.Diff(retainedActor, got, protocmp.Transform()); diff != "" {
					t.Errorf("retained actor changed (-want +got):\n%s", diff)
				}
				if retainedTag != nil {
					got, err := persistence.GetTag(ctx, resources.TagRefFromTag(retainedTag))
					if err != nil {
						t.Errorf("retained tag: %v", err)
					} else if diff := cmp.Diff(retainedTag, got, protocmp.Transform()); diff != "" {
						t.Errorf("retained tag changed (-want +got):\n%s", diff)
					}
					if len(objects.Snapshot(t, mustReservedTagSnapshotURI(t, retainedTag))) == 0 {
						t.Error("retained tag snapshot was collected")
					}
				}
				uri, err := resources.NewActorSnapshotURI(testStorageLocation, "team-a", retainedActor.GetMetadata().GetUid(), "snapshot")
				if err != nil {
					t.Fatal(err)
				}
				if len(objects.Snapshot(t, uri)) == 0 {
					t.Error("retained actor snapshot was collected")
				}
			}
			if _, err := persistence.GetActorTemplate(ctx, resources.ActorTemplateRefFromActorTemplate(tmpl)); !errors.Is(err, store.ErrNotFound) {
				t.Errorf("template after retry = %v, want NotFound", err)
			}
		})
	}
}

// seedSubstrateTemplate stores a minimal substrate ActorTemplate in team-a.
func seedSubstrateTemplate(t *testing.T, ctx context.Context, persistence store.Interface, name string) *ateapi.ActorTemplate {
	t.Helper()
	created, err := persistence.CreateActorTemplate(ctx, &ateapi.ActorTemplate{
		Metadata: &ateapi.ResourceMetadata{Atespace: "team-a", Name: name},
		SnapshotConfig: &ateapi.SnapshotConfig{
			StorageLocation: "gs://ate-snapshots/team-a/",
		},
	})
	if err != nil {
		t.Fatalf("CreateActorTemplate: %v", err)
	}
	stored, err := persistence.GetActorTemplate(ctx, resources.ActorTemplateRefFromActorTemplate(created))
	if err != nil {
		t.Fatalf("GetActorTemplate: %v", err)
	}
	return stored
}

// TestResolveActorTemplate verifies the resolver reads the substrate resource
// the actor's actor_template reference names.
func TestResolveActorTemplate(t *testing.T) {
	ctx := context.Background()
	persistence := newTestPersistence(t)
	stored := seedSubstrateTemplate(t, ctx, persistence, "sub-tmpl")

	t.Run("ref reads the store", func(t *testing.T) {
		actor := &ateapi.Actor{ActorTemplate: &ateapi.ObjectRef{Atespace: "team-a", Name: "sub-tmpl"}}
		got, err := resolveActorTemplate(ctx, persistence, actor)
		if err != nil {
			t.Fatalf("resolveActorTemplate: %v", err)
		}
		if got.GetMetadata().GetUid() != stored.GetMetadata().GetUid() {
			t.Errorf("template uid = %q, want the stored substrate template %q", got.GetMetadata().GetUid(), stored.GetMetadata().GetUid())
		}
	})

	t.Run("ref to a missing template is FailedPrecondition", func(t *testing.T) {
		actor := &ateapi.Actor{ActorTemplate: &ateapi.ObjectRef{Atespace: "team-a", Name: "absent"}}
		_, err := resolveActorTemplate(ctx, persistence, actor)
		if got := apierror.Code(err); got != codes.FailedPrecondition {
			t.Fatalf("status.Code = %v, want FailedPrecondition (err: %v)", got, err)
		}
	})
}

// TestResolveActorTemplate_NotFound verifies a vanished template and an actor
// naming no template at all surface errActorTemplateNotFound, so callers like
// delete can tolerate them.
func TestResolveActorTemplate_NotFound(t *testing.T) {
	ctx := context.Background()
	persistence := newTestPersistence(t)
	stored := seedSubstrateTemplate(t, ctx, persistence, "sub-tmpl")

	tests := []struct {
		name         string
		actor        *ateapi.Actor
		wantNotFound bool
	}{
		{"ref resolves", &ateapi.Actor{ActorTemplate: &ateapi.ObjectRef{Atespace: "team-a", Name: "sub-tmpl"}}, false},
		{"ref to deleted template", &ateapi.Actor{ActorTemplate: &ateapi.ObjectRef{Atespace: "team-a", Name: "gone"}}, true},
		{"no template named at all", &ateapi.Actor{}, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := resolveActorTemplate(ctx, persistence, tc.actor)
			if tc.wantNotFound {
				if !errors.Is(err, errActorTemplateNotFound) {
					t.Fatalf("resolveActorTemplate err = %v, want errActorTemplateNotFound", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("resolveActorTemplate: %v", err)
			}
			if got.GetMetadata().GetUid() != stored.GetMetadata().GetUid() {
				t.Errorf("template uid = %q, want %q", got.GetMetadata().GetUid(), stored.GetMetadata().GetUid())
			}
		})
	}
}

// TestUpdateActorTemplateMetadata checks that a server-owned status write
// bumps the version, and that an update or mark for deletion that changes
// metadata is rejected.
func TestUpdateActorTemplateMetadata(t *testing.T) {
	persistence := newTestPersistence(t)
	impl := newServiceImpl(persistence, nil, testGates)
	ctx := context.Background()

	if _, err := persistence.CreateAtespace(ctx, &ateapi.Atespace{Metadata: &ateapi.ResourceMetadata{Name: "ns1"}}); err != nil {
		t.Fatalf("CreateAtespace failed: %v", err)
	}
	created, err := persistence.CreateActorTemplate(ctx, validActorTemplate())
	if err != nil {
		t.Fatalf("CreateActorTemplate failed: %v", err)
	}
	ref := resources.ActorTemplateRefFromActorTemplate(created)

	updated, err := impl.UpdateActorTemplate(ctx, ref, store.PreconditionFrom(created), func(tmpl *ateapi.ActorTemplate) error {
		tmpl.Status = &ateapi.ActorTemplateStatus{GoldenSnapshotStatus: &ateapi.GoldenSnapshotStatus{
			GoldenTag: &ateapi.ObjectRef{Atespace: "ns1", Name: "golden-tag"},
		}}
		return nil
	})
	if err != nil {
		t.Fatalf("UpdateActorTemplate failed: %v", err)
	}
	if got, want := updated.GetMetadata().GetVersion(), created.GetMetadata().GetVersion()+1; got != want {
		t.Errorf("updated version = %d, want %d", got, want)
	}

	for name, mutate := range map[string]func(*ateapi.ActorTemplate) error{
		"atespace": func(tmpl *ateapi.ActorTemplate) error { tmpl.Metadata.Atespace = "ns2"; return nil },
		"name":     func(tmpl *ateapi.ActorTemplate) error { tmpl.Metadata.Name = "tmpl-b"; return nil },
		"uid": func(tmpl *ateapi.ActorTemplate) error {
			tmpl.Metadata.Uid = "1e186271-b829-4085-b2b1-6b665c1a4f42"
			return nil
		},
	} {
		if _, err := impl.UpdateActorTemplate(ctx, ref, store.PreconditionFrom(updated), mutate); apierror.Code(err) != codes.Internal {
			t.Errorf("UpdateActorTemplate mutating %s: error = %v, want an Internal error", name, err)
		}
		if _, err := impl.MarkActorTemplateForDeletion(ctx, ref, store.Precondition{UID: updated.GetMetadata().GetUid(), Version: updated.GetMetadata().GetVersion()}, mutate); apierror.Code(err) != codes.Internal {
			t.Errorf("MarkActorTemplateForDeletion mutating %s: error = %v, want an Internal error", name, err)
		}
	}
}
