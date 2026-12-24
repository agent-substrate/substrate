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
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/apivalidation"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/cmd/ateapi/internal/store/storetest"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/ateattr"
	"go.ate.dev/substrate/internal/localca"
	"go.ate.dev/substrate/internal/preview"
	"go.ate.dev/substrate/internal/resources"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/testing/protocmp"
	"google.golang.org/protobuf/types/known/timestamppb"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

func TestValidateActorStatusCrash(t *testing.T) {
	crashPath := field.NewPath("status", "crash")
	withCrash := func(mutate ...func(*ateapi.ActorCrash)) func(*ateapi.Actor) {
		return withActorStatus(func(s *ateapi.ActorStatus) {
			s.State = ateapi.ActorState_ACTOR_STATE_CRASHED
			s.Crash = &ateapi.ActorCrash{
				Message:   crashMessageWorkerDraining,
				CrashTime: &timestamppb.Timestamp{Seconds: 867},
			}
			for _, m := range mutate {
				m(s.Crash)
			}
		})
	}

	tests := []struct {
		name   string
		oldVal *ateapi.Actor
		newVal *ateapi.Actor
		want   field.ErrorList
	}{
		{
			name:   "set crash",
			oldVal: validActor(withActorStatus()),
			newVal: validActor(withCrash()),
		},
		{
			name:   "set empty crash",
			oldVal: validActor(withActorStatus()),
			newVal: validActor(withCrash(func(c *ateapi.ActorCrash) { *c = ateapi.ActorCrash{} })),
		},
		{
			name:   "clear crash",
			oldVal: validActor(withCrash()),
			newVal: validActor(withActorStatus()),
		},
		{
			name:   "replace crash",
			oldVal: validActor(withCrash()),
			newVal: validActor(withCrash(func(c *ateapi.ActorCrash) {
				c.Message = crashMessageWorkerDraining
				c.CrashTime = &timestamppb.Timestamp{Seconds: 5309}
			})),
		},
		{
			name:   "message at max length",
			oldVal: validActor(withActorStatus()),
			newVal: validActor(withCrash(func(c *ateapi.ActorCrash) { c.Message = strings.Repeat("x", 4096) })),
		},
		{
			name:   "message too long",
			oldVal: validActor(withActorStatus()),
			newVal: validActor(withCrash(func(c *ateapi.ActorCrash) { c.Message = strings.Repeat("x", 4097) })),
			want:   field.ErrorList{field.TooLong(crashPath.Child("message"), nil, 4096).WithOrigin("maxLength")},
		},
		{
			name:   "truncated crash message fits",
			oldVal: validActor(withActorStatus()),
			newVal: validActor(withCrash(func(c *ateapi.ActorCrash) {
				c.Message = newActorCrash(ateattr.OperationSuspend, strings.Repeat("x", 2*maxCrashMessageBytes)).GetMessage()
			})),
		},
		{
			// Unchanged fields are not revalidated on update, so a crash stored
			// before a limit was tightened does not block later status writes.
			name:   "unchanged overlong crash is not revalidated",
			oldVal: validActor(withCrash(func(c *ateapi.ActorCrash) { c.Message = strings.Repeat("x", 4097) })),
			newVal: validActor(withCrash(func(c *ateapi.ActorCrash) { c.Message = strings.Repeat("x", 4097) })),
		},
		{
			name:   "changed overlong crash is revalidated",
			oldVal: validActor(withCrash(func(c *ateapi.ActorCrash) { c.Message = strings.Repeat("x", 4097) })),
			newVal: validActor(withCrash(func(c *ateapi.ActorCrash) { c.Message = strings.Repeat("y", 4097) })),
			want:   field.ErrorList{field.TooLong(crashPath.Child("message"), nil, 4096).WithOrigin("maxLength")},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertValidateErr(t, apivalidation.ValidateActorUpdate(context.Background(), testGates, nil, tt.newVal, tt.oldVal, true), tt.want)
		})
	}
}

func TestUpdateActor(t *testing.T) {
	const templateNS, templateName = "ns1", "tmpl1"

	tests := []struct {
		name     string
		stored   *ateapi.Actor
		req      *ateapi.Actor
		want     *ateapi.Actor
		wantCode codes.Code
		// leaseConflict holds the actor lease across the update,
		// as a running workflow does.
		leaseConflict bool
	}{
		{
			name:   "sets a worker_selector the stored actor does not have",
			stored: &ateapi.Actor{},
			req: &ateapi.Actor{
				ActorTemplate:  &ateapi.ObjectRef{Atespace: templateNS, Name: templateName},
				WorkerSelector: &ateapi.Selector{MatchLabels: map[string]string{"tier": "paid"}},
			},
			want: &ateapi.Actor{WorkerSelector: &ateapi.Selector{MatchLabels: map[string]string{"tier": "paid"}}},
		},
		{
			name:   "overwrites an existing worker_selector",
			stored: &ateapi.Actor{WorkerSelector: &ateapi.Selector{MatchLabels: map[string]string{"tier": "free"}}},
			req: &ateapi.Actor{
				ActorTemplate:  &ateapi.ObjectRef{Atespace: templateNS, Name: templateName},
				WorkerSelector: &ateapi.Selector{MatchLabels: map[string]string{"tier": "paid"}},
			},
			want: &ateapi.Actor{WorkerSelector: &ateapi.Selector{MatchLabels: map[string]string{"tier": "paid"}}},
		},
		{
			name:   "an omitted worker_selector is cleared",
			stored: &ateapi.Actor{WorkerSelector: &ateapi.Selector{MatchLabels: map[string]string{"tier": "free"}}},
			req: &ateapi.Actor{
				ActorTemplate: &ateapi.ObjectRef{Atespace: templateNS, Name: templateName},
			},
			want: &ateapi.Actor{},
		},
		{
			name:   "SourceTag immutable field is kept",
			stored: &ateapi.Actor{SourceTag: &ateapi.ObjectRef{Atespace: testAtespace, Name: "tag1"}},
			req: &ateapi.Actor{
				ActorTemplate:  &ateapi.ObjectRef{Atespace: templateNS, Name: templateName},
				SourceTag:      &ateapi.ObjectRef{Atespace: testAtespace, Name: "tag1"},
				WorkerSelector: &ateapi.Selector{MatchLabels: map[string]string{"tier": "paid"}},
			},
			want: &ateapi.Actor{
				SourceTag:      &ateapi.ObjectRef{Atespace: testAtespace, Name: "tag1"},
				WorkerSelector: &ateapi.Selector{MatchLabels: map[string]string{"tier": "paid"}},
			},
		},
		{
			name:   "changes to status in the request are ignored",
			stored: &ateapi.Actor{},
			req: &ateapi.Actor{
				ActorTemplate: &ateapi.ObjectRef{Atespace: templateNS, Name: templateName},
				Status:        &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_RUNNING},
			},
			want: &ateapi.Actor{},
		},
		{
			name:   "an omitted immutable field is rejected",
			stored: &ateapi.Actor{SourceTag: &ateapi.ObjectRef{Atespace: testAtespace, Name: "tag1"}},
			req: &ateapi.Actor{
				ActorTemplate: &ateapi.ObjectRef{Atespace: templateNS, Name: templateName},
				// Omitted SourceTag
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name:   "an immutable field the request rewrites is rejected",
			stored: &ateapi.Actor{SourceTag: &ateapi.ObjectRef{Atespace: testAtespace, Name: "tag1"}},
			req: &ateapi.Actor{
				ActorTemplate: &ateapi.ObjectRef{Atespace: "attacker-ns", Name: "attacker-tmpl"},
				SourceTag:     &ateapi.ObjectRef{Atespace: testAtespace, Name: "tag2"},
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name:   "refused while another operation holds the actor",
			stored: &ateapi.Actor{},
			req: &ateapi.Actor{
				ActorTemplate:  &ateapi.ObjectRef{Atespace: templateNS, Name: templateName},
				WorkerSelector: &ateapi.Selector{MatchLabels: map[string]string{"tier": "paid"}},
			},
			leaseConflict: true,
			wantCode:      codes.Aborted,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.stored.Metadata = &ateapi.ResourceMetadata{Atespace: testAtespace, Name: testActorID}
			tt.stored.ActorTemplate = &ateapi.ObjectRef{Atespace: templateNS, Name: templateName}
			tt.stored.Status = &ateapi.ActorStatus{
				State: ateapi.ActorState_ACTOR_STATE_SUSPENDED,
			}

			svc, created := rpcServiceWithActor(t, tt.stored)
			actorRef := resources.ActorRefFromActor(created)

			if tt.leaseConflict {
				lease, err := svc.impl.AcquireLease(context.Background(), actorLeaseKey(actorRef))
				if err != nil {
					t.Fatalf("AcquireLease() failed: %v", err)
				}
				defer lease.Close()
			}

			tt.req.Metadata = created.GetMetadata()
			updated, err := svc.UpdateActor(context.Background(), &ateapi.UpdateActorRequest{Actor: tt.req})

			if tt.wantCode != codes.OK {
				if code := apierror.Code(err); code != tt.wantCode {
					t.Errorf("UpdateActor error = %v (code %v), want code %v", err, code, tt.wantCode)
				}
				got, err := svc.impl.GetActor(context.Background(), actorRef)
				if err != nil {
					t.Fatal(err)
				}
				if got.GetMetadata().GetVersion() != created.GetMetadata().GetVersion() {
					t.Errorf("a refused update wrote the actor: version %d, want %d", got.GetMetadata().GetVersion(), created.GetMetadata().GetVersion())
				}
				return
			}
			if err != nil {
				t.Fatalf("UpdateActor failed: %v", err)
			}

			tt.want.Metadata = &ateapi.ResourceMetadata{Atespace: testAtespace, Name: testActorID, Version: 2}
			tt.want.ActorTemplate = &ateapi.ObjectRef{Atespace: templateNS, Name: templateName}
			tt.want.Status = &ateapi.ActorStatus{
				State: ateapi.ActorState_ACTOR_STATE_SUSPENDED,
			}
			if diff := cmp.Diff(tt.want, updated, protocmp.Transform(), ignoreUID, ignoreTimestamps); diff != "" {
				t.Errorf("UpdateActor response mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

// TestUpdateActor_RepointTemplate covers the mutable actor_template ref: an
// update may point a suspended actor at a different template (it takes effect
// on the next ResumeActor), but the actor must be suspended, the new ref must
// resolve, and the replacement's sandbox config, volumes, and volume mounts
// must match the old template's.
func TestUpdateActor_RepointTemplate(t *testing.T) {
	ctx := context.Background()
	persistence, cleanup := storetest.SetupTestStore(t)
	t.Cleanup(cleanup)

	storetest.MustCreateAtespace(t, ctx, persistence, testAtespace)
	// tmpl-a and tmpl-b are volume-compatible; tmpl-c mounts the data volume
	// elsewhere, and tmpl-d declares an extra volume.
	dataVolume := &ateapi.Volume{Name: "data", DurableDir: &ateapi.DurableDirVolumeSource{}}
	scratchVolume := &ateapi.Volume{Name: "scratch", DurableDir: &ateapi.DurableDirVolumeSource{}}
	templates := map[string]struct {
		mountPath string
		volumes   []*ateapi.Volume
	}{
		"tmpl-a": {"/data", []*ateapi.Volume{dataVolume}},
		"tmpl-b": {"/data", []*ateapi.Volume{dataVolume}},
		"tmpl-c": {"/mnt/data", []*ateapi.Volume{dataVolume}},
		"tmpl-d": {"/data", []*ateapi.Volume{dataVolume, scratchVolume}},
	}
	for name, tmpl := range templates {
		if _, err := persistence.CreateActorTemplate(ctx, &ateapi.ActorTemplate{
			Metadata: &ateapi.ResourceMetadata{Atespace: testAtespace, Name: name},
			Containers: []*ateapi.Container{{
				Name:         "main",
				Image:        "example.com/app:v1",
				VolumeMounts: []*ateapi.VolumeMount{{Name: "data", MountPath: tmpl.mountPath}},
			}},
			Volumes:        tmpl.volumes,
			SnapshotConfig: &ateapi.SnapshotConfig{StorageLocation: "gs://my-bucket/snapshots"},
			Resources:      &ateapi.ResourceRequirements{Limits: resources.CPUMemory(1000, 512<<20)},
		}); err != nil {
			t.Fatalf("creating template %s: %v", name, err)
		}
	}

	created := storetest.MustCreateActor(t, ctx, persistence, &ateapi.Actor{
		Metadata:      &ateapi.ResourceMetadata{Atespace: testAtespace, Name: testActorID},
		ActorTemplate: &ateapi.ObjectRef{Atespace: testAtespace, Name: "tmpl-a"},
		Status:        &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_SUSPENDED},
	})
	svc := &RPCService{gates: testGates, impl: newServiceImpl(persistence, testGates)}

	// Repointing at a template that does not exist is rejected.
	_, err := svc.UpdateActor(ctx, &ateapi.UpdateActorRequest{Actor: &ateapi.Actor{
		Metadata:      created.GetMetadata(),
		ActorTemplate: &ateapi.ObjectRef{Atespace: testAtespace, Name: "absent"},
	}})
	if got := apierror.Code(err); got != codes.FailedPrecondition {
		t.Fatalf("UpdateActor to an absent template = %v, want FailedPrecondition (err: %v)", got, err)
	}

	// Repointing at a template with different volume mounts is rejected.
	_, err = svc.UpdateActor(ctx, &ateapi.UpdateActorRequest{Actor: &ateapi.Actor{
		Metadata:      created.GetMetadata(),
		ActorTemplate: &ateapi.ObjectRef{Atespace: testAtespace, Name: "tmpl-c"},
	}})
	if got := apierror.Code(err); got != codes.FailedPrecondition {
		t.Fatalf("UpdateActor to a template with different mounts = %v, want FailedPrecondition (err: %v)", got, err)
	}

	// Repointing at a template with different volumes is rejected.
	_, err = svc.UpdateActor(ctx, &ateapi.UpdateActorRequest{Actor: &ateapi.Actor{
		Metadata:      created.GetMetadata(),
		ActorTemplate: &ateapi.ObjectRef{Atespace: testAtespace, Name: "tmpl-d"},
	}})
	if got := apierror.Code(err); got != codes.FailedPrecondition {
		t.Fatalf("UpdateActor to a template with different volumes = %v, want FailedPrecondition (err: %v)", got, err)
	}

	// Repointing at an existing template with identical volumes and mounts
	// succeeds.
	updated, err := svc.UpdateActor(ctx, &ateapi.UpdateActorRequest{Actor: &ateapi.Actor{
		Metadata:      created.GetMetadata(),
		ActorTemplate: &ateapi.ObjectRef{Atespace: testAtespace, Name: "tmpl-b"},
	}})
	if err != nil {
		t.Fatalf("UpdateActor failed: %v", err)
	}
	if got, want := updated.GetActorTemplate().GetName(), "tmpl-b"; got != want {
		t.Errorf("updated actor_template.name = %q, want %q", got, want)
	}

	// When the old template no longer exists there is nothing left to
	// compare the full layout against. The external volume names must still
	// match the actor's records.
	orphan := storetest.MustCreateActor(t, ctx, persistence, &ateapi.Actor{
		Metadata:      &ateapi.ResourceMetadata{Atespace: testAtespace, Name: "orphan-actor"},
		ActorTemplate: &ateapi.ObjectRef{Atespace: testAtespace, Name: "tmpl-gone"},
		Status:        &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_SUSPENDED},
	})
	repointed, err := svc.UpdateActor(ctx, &ateapi.UpdateActorRequest{Actor: &ateapi.Actor{
		Metadata:      orphan.GetMetadata(),
		ActorTemplate: &ateapi.ObjectRef{Atespace: testAtespace, Name: "tmpl-d"},
	}})
	if err != nil {
		t.Fatalf("UpdateActor from a deleted template failed: %v", err)
	}
	if got, want := repointed.GetActorTemplate().GetName(), "tmpl-d"; got != want {
		t.Errorf("updated actor_template.name = %q, want %q", got, want)
	}

	// Repointing an actor that is not suspended is rejected, even at a
	// compatible template.
	running := storetest.MustCreateActor(t, ctx, persistence, &ateapi.Actor{
		Metadata:      &ateapi.ResourceMetadata{Atespace: testAtespace, Name: "running-actor"},
		ActorTemplate: &ateapi.ObjectRef{Atespace: testAtespace, Name: "tmpl-a"},
		Status:        &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_RUNNING},
	})
	_, err = svc.UpdateActor(ctx, &ateapi.UpdateActorRequest{Actor: &ateapi.Actor{
		Metadata:      running.GetMetadata(),
		ActorTemplate: &ateapi.ObjectRef{Atespace: testAtespace, Name: "tmpl-b"},
	}})
	if got := apierror.Code(err); got != codes.FailedPrecondition {
		t.Fatalf("UpdateActor repointing a running actor = %v, want FailedPrecondition (err: %v)", got, err)
	}

	// Repointing a suspended actor is allowed even when it holds a node-local
	// snapshot.
	for _, name := range []string{"paused-actor", "uploaded-paused-actor"} {
		paused := storetest.MustCreateActor(t, ctx, persistence, &ateapi.Actor{
			Metadata:      &ateapi.ResourceMetadata{Atespace: testAtespace, Name: name},
			ActorTemplate: &ateapi.ObjectRef{Atespace: testAtespace, Name: "tmpl-a"},
			Status:        &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_SUSPENDED},
		})
		uploaded := mustActorSnapshotURI(t, &ateapi.ActorTemplate{SnapshotConfig: &ateapi.SnapshotConfig{StorageLocation: "gs://my-bucket/snapshots"}}, paused, "pause-snap")
		paused = mustUpdateActorStatus(t, ctx, persistence, paused, func(s *ateapi.ActorStatus) {
			snap := newPausedSnapshot(t, 1, ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY, "", "pause-snap", "node-1")
			if name == "uploaded-paused-actor" {
				snap.DurableSnapshot = &ateapi.SnapshotStorage{
					State:  ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED,
					Object: &ateapi.ObjectSnapshot{SnapshotUri: uploaded.String()},
				}
			}
			s.AssignedNode = "node-1"
			s.LastAssignedGeneration = 1
			s.Snapshots = []*ateapi.Snapshot{snap}
		})
		repointedPaused, err := svc.UpdateActor(ctx, &ateapi.UpdateActorRequest{Actor: &ateapi.Actor{
			Metadata:      paused.GetMetadata(),
			ActorTemplate: &ateapi.ObjectRef{Atespace: testAtespace, Name: "tmpl-b"},
		}})
		if err != nil {
			t.Fatalf("UpdateActor repointing %s failed: %v", name, err)
		}
		if got, want := repointedPaused.GetActorTemplate().GetName(), "tmpl-b"; got != want {
			t.Errorf("%s actor_template.name = %q, want %q", name, got, want)
		}
	}

	// An update that keeps the template ref is still allowed while running:
	// the suspended-state gate applies only to repoints.
	kept, err := svc.UpdateActor(ctx, &ateapi.UpdateActorRequest{Actor: &ateapi.Actor{
		Metadata:       running.GetMetadata(),
		ActorTemplate:  &ateapi.ObjectRef{Atespace: testAtespace, Name: "tmpl-a"},
		WorkerSelector: &ateapi.Selector{MatchLabels: map[string]string{"tier": "paid"}},
	}})
	if err != nil {
		t.Fatalf("UpdateActor keeping the template on a running actor failed: %v", err)
	}
	if got, want := kept.GetActorTemplate().GetName(), "tmpl-a"; got != want {
		t.Errorf("updated actor_template.name = %q, want %q", got, want)
	}
}

// TestUpdateActor_RepointTemplateStorageLocation covers the storage location
// check on a repoint: an actor that owns an external snapshot may only move to
// a template storing snapshots under the same location, so deleting the actor
// still collects everything it wrote. Stored data the check cannot parse is a
// server fault: the error carries no status, which ServerUnaryInterceptor
// answers with INTERNAL. With the PerTemplateSnapshotLocation preview gate off,
// every template resolves to --snapshot-location, so template locations
// cannot block a repoint.
func TestUpdateActor_RepointTemplateStorageLocation(t *testing.T) {
	ctx := context.Background()
	persistence, cleanup := storetest.SetupTestStore(t)
	t.Cleanup(cleanup)

	storetest.MustCreateAtespace(t, ctx, persistence, testAtespace)
	const (
		sameLocation      = "gs://my-bucket/snapshots"
		differentLocation = "gs://other-bucket/snapshots"
	)
	// same-location-slash spells sameLocation differently but resolves to the
	// same prefix. corrupt has no bucket, which template validation rejects, so
	// only a write straight to the store can leave it behind.
	for name, location := range map[string]string{
		"same-location":       sameLocation,
		"same-location-slash": sameLocation + "/",
		"different-location":  differentLocation,
		"corrupt":             "gs:///snapshots",
	} {
		if _, err := persistence.CreateActorTemplate(ctx, &ateapi.ActorTemplate{
			Metadata:       &ateapi.ResourceMetadata{Atespace: testAtespace, Name: name},
			SnapshotConfig: &ateapi.SnapshotConfig{StorageLocation: location},
		}); err != nil {
			t.Fatalf("creating template %s: %v", name, err)
		}
	}

	snapshotOwnedByActor := func(t *testing.T, actor *ateapi.Actor) string {
		t.Helper()
		uri, err := resources.NewActorSnapshotURI(sameLocation, testAtespace, actor.GetMetadata().GetUid(), "snap")
		if err != nil {
			t.Fatalf("NewActorSnapshotURI: %v", err)
		}
		return uri.String()
	}
	snapshotOwnedByTag := func(t *testing.T, _ *ateapi.Actor) string {
		t.Helper()
		uri, err := resources.NewTagSnapshotURI(sameLocation, testAtespace, "0c6e2f4a-8b1d-4e57-a3f9-2d7c5b8e1a60")
		if err != nil {
			t.Fatalf("NewTagSnapshotURI: %v", err)
		}
		return uri.String()
	}
	tests := []struct {
		name     string
		template string
		snapshot func(*testing.T, *ateapi.Actor) string
		// pending leaves the snapshot's upload PENDING, as an async suspend does.
		pending bool
		// lastAssignedGen overrides status.LastAssignedGeneration when > 0
		// (e.g. after a reverted or crashed suspend pruned a higher
		// pending generation).
		lastAssignedGen int32
		repointTo       string
		// gateOff disables the PerTemplateSnapshotLocation preview gate, so
		// every template resolves to clusterSnapshotLocation.
		gateOff                 bool
		clusterSnapshotLocation string
		wantCode                codes.Code
	}{
		{
			name:      "no external snapshot moves freely",
			template:  "same-location",
			repointTo: "different-location",
			wantCode:  codes.OK,
		},
		{
			name:      "snapshot borrowed from a tag moves freely",
			template:  "same-location",
			snapshot:  snapshotOwnedByTag,
			repointTo: "different-location",
			wantCode:  codes.OK,
		},
		{
			name:      "owned snapshot moves to the same location spelled differently",
			template:  "same-location",
			snapshot:  snapshotOwnedByActor,
			repointTo: "same-location-slash",
			wantCode:  codes.OK,
		},
		{
			name:      "owned snapshot cannot move to another location",
			template:  "same-location",
			snapshot:  snapshotOwnedByActor,
			repointTo: "different-location",
			wantCode:  codes.FailedPrecondition,
		},
		{
			name:      "pending owned upload moves to the same location",
			template:  "same-location",
			snapshot:  snapshotOwnedByActor,
			pending:   true,
			repointTo: "same-location-slash",
			wantCode:  codes.OK,
		},
		{
			name:      "pending owned upload cannot move to another location",
			template:  "same-location",
			snapshot:  snapshotOwnedByActor,
			pending:   true,
			repointTo: "different-location",
			wantCode:  codes.FailedPrecondition,
		},
		{
			name:            "owned snapshot after reverted later generation cannot move to another location",
			template:        "same-location",
			snapshot:        snapshotOwnedByActor,
			lastAssignedGen: 2,
			repointTo:       "different-location",
			wantCode:        codes.FailedPrecondition,
		},
		{
			name:      "snapshot location repoint is checked even when old template is gone",
			template:  "gone",
			snapshot:  snapshotOwnedByActor,
			repointTo: "different-location",
			wantCode:  codes.FailedPrecondition,
		},
		{
			name:      "invalid storage location on the new template",
			template:  "same-location",
			snapshot:  snapshotOwnedByActor,
			repointTo: "corrupt",
			wantCode:  codes.Internal,
		},
		{
			name:                    "gate off: owned snapshot moves between template locations, which are ignored",
			template:                "same-location",
			snapshot:                snapshotOwnedByActor,
			repointTo:               "different-location",
			gateOff:                 true,
			clusterSnapshotLocation: sameLocation,
			wantCode:                codes.OK,
		},
		{
			name:                    "gate off: an invalid template location is ignored",
			template:                "same-location",
			snapshot:                snapshotOwnedByActor,
			repointTo:               "corrupt",
			gateOff:                 true,
			clusterSnapshotLocation: sameLocation,
			wantCode:                codes.OK,
		},
		{
			name:      "gate off without --snapshot-location has no location to check",
			template:  "same-location",
			snapshot:  snapshotOwnedByActor,
			repointTo: "different-location",
			gateOff:   true,
			wantCode:  codes.FailedPrecondition,
		},
	}
	for i, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gates := testGates
			if tt.gateOff {
				gates = preview.NewForTest(t)
			}
			impl := newServiceImpl(persistence, gates)
			impl.clusterSnapshotLocation = tt.clusterSnapshotLocation
			svc := &RPCService{gates: gates, impl: impl}
			actor := storetest.MustCreateActor(t, ctx, persistence, &ateapi.Actor{
				Metadata:      &ateapi.ResourceMetadata{Atespace: testAtespace, Name: fmt.Sprintf("actor-%d", i)},
				ActorTemplate: &ateapi.ObjectRef{Atespace: testAtespace, Name: tt.template},
				Status:        &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_SUSPENDED},
			})
			if tt.snapshot != nil {
				uri := tt.snapshot(t, actor)
				storageState := ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED
				if tt.pending {
					storageState = ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_PENDING
				}
				actor = mustUpdateActorStatus(t, ctx, persistence, actor, func(s *ateapi.ActorStatus) {
					s.LastAssignedGeneration = 1
					if tt.lastAssignedGen > 0 {
						s.LastAssignedGeneration = tt.lastAssignedGen
					}
					s.Snapshots = []*ateapi.Snapshot{
						newDurableSnapshot(1, ateapi.SnapshotOwner_SNAPSHOT_OWNER_ACTOR, ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY, "", "snapshot", uri, storageState),
					}
				})
			}

			updated, err := svc.UpdateActor(ctx, &ateapi.UpdateActorRequest{Actor: &ateapi.Actor{
				Metadata:      actor.GetMetadata(),
				ActorTemplate: &ateapi.ObjectRef{Atespace: testAtespace, Name: tt.repointTo},
			}})
			if got := apierror.Code(err); got != tt.wantCode {
				t.Fatalf("UpdateActor to %s = %v, want %v (err: %v)", tt.repointTo, got, tt.wantCode, err)
			}
			if err == nil {
				if got := updated.GetActorTemplate().GetName(); got != tt.repointTo {
					t.Errorf("updated actor_template.name = %q, want %q", got, tt.repointTo)
				}
			}
		})
	}
}

// TestValidateTemplateVolumesUnchanged exercises the volumes and
// per-container mount comparison applied when an actor is repointed at a
// replacement template.
func TestValidateTemplateVolumesUnchanged(t *testing.T) {
	dataVolume := &ateapi.Volume{Name: "data", DurableDir: &ateapi.DurableDirVolumeSource{}}
	scratchVolume := &ateapi.Volume{Name: "scratch", DurableDir: &ateapi.DurableDirVolumeSource{}}
	template := func(volumes []*ateapi.Volume, containers ...*ateapi.Container) *ateapi.ActorTemplate {
		return &ateapi.ActorTemplate{Volumes: volumes, Containers: containers}
	}
	container := func(name string, mounts ...*ateapi.VolumeMount) *ateapi.Container {
		return &ateapi.Container{Name: name, Image: "example.com/app:v1", VolumeMounts: mounts}
	}
	dataMount := &ateapi.VolumeMount{Name: "data", MountPath: "/data"}
	scratchMount := &ateapi.VolumeMount{Name: "scratch", MountPath: "/scratch"}

	oneVolume := []*ateapi.Volume{dataVolume}
	twoVolumes := []*ateapi.Volume{dataVolume, scratchVolume}

	tests := []struct {
		name             string
		oldTmpl, newTmpl *ateapi.ActorTemplate
		wantErr          bool
	}{{
		name:    "identical volumes and mounts",
		oldTmpl: template(oneVolume, container("main", dataMount)),
		newTmpl: template(oneVolume, container("main", dataMount)),
	}, {
		name:    "no volumes or mounts on either side",
		oldTmpl: template(nil, container("main")),
		newTmpl: template(nil, container("other")),
	}, {
		name:    "volume added",
		oldTmpl: template(oneVolume, container("main", dataMount)),
		newTmpl: template(twoVolumes, container("main", dataMount)),
		wantErr: true,
	}, {
		name:    "volume removed",
		oldTmpl: template(twoVolumes, container("main", dataMount)),
		newTmpl: template(oneVolume, container("main", dataMount)),
		wantErr: true,
	}, {
		name:    "volume renamed",
		oldTmpl: template(oneVolume, container("main", dataMount)),
		newTmpl: template([]*ateapi.Volume{{Name: "data2", DurableDir: &ateapi.DurableDirVolumeSource{}}}, container("main", dataMount)),
		wantErr: true,
	}, {
		name:    "volume source changed",
		oldTmpl: template(oneVolume, container("main", dataMount)),
		newTmpl: template([]*ateapi.Volume{{Name: "data", Image: &ateapi.ImageVolumeSource{Reference: "example.com/data@sha256:0f9c04b7387d13ba9d15ec50355f9ad533fee2e5ad25378753a30671f8f9b938"}}}, container("main", dataMount)),
		wantErr: true,
	}, {
		name:    "volume order changed",
		oldTmpl: template(twoVolumes, container("main", dataMount)),
		newTmpl: template([]*ateapi.Volume{scratchVolume, dataVolume}, container("main", dataMount)),
		wantErr: true,
	}, {
		name:    "mount path changed",
		oldTmpl: template(oneVolume, container("main", dataMount)),
		newTmpl: template(oneVolume, container("main", &ateapi.VolumeMount{Name: "data", MountPath: "/mnt/data"})),
		wantErr: true,
	}, {
		name:    "mount added",
		oldTmpl: template(twoVolumes, container("main", dataMount)),
		newTmpl: template(twoVolumes, container("main", dataMount, scratchMount)),
		wantErr: true,
	}, {
		name:    "mount removed",
		oldTmpl: template(oneVolume, container("main", dataMount)),
		newTmpl: template(oneVolume, container("main")),
		wantErr: true,
	}, {
		name:    "mounted container renamed",
		oldTmpl: template(oneVolume, container("main", dataMount)),
		newTmpl: template(oneVolume, container("renamed", dataMount)),
	}, {
		name:    "container added with mounts",
		oldTmpl: template(twoVolumes, container("main", dataMount)),
		newTmpl: template(twoVolumes, container("main", dataMount), container("sidecar", scratchMount)),
	}, {
		name:    "mount order changed",
		oldTmpl: template(twoVolumes, container("main", dataMount, scratchMount)),
		newTmpl: template(twoVolumes, container("main", scratchMount, dataMount)),
		wantErr: true,
	}, {
		name:    "mountless container renamed",
		oldTmpl: template(oneVolume, container("main", dataMount), container("sidecar")),
		newTmpl: template(oneVolume, container("main", dataMount), container("helper")),
	}}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateTemplateVolumesUnchanged(tt.oldTmpl, tt.newTmpl)
			if gotErr := err != nil; gotErr != tt.wantErr {
				t.Fatalf("validateVolumeMountsUnchanged() error = %v, wantErr %v", err, tt.wantErr)
			}
			if err != nil {
				if got := apierror.Code(err); got != codes.FailedPrecondition {
					t.Errorf("status code = %v, want FailedPrecondition", got)
				}
			}
		})
	}
}

// TestUpdateActor_DeleteRecreateRace checks that an update is not applied
// if an actor was deleted and recreated during the update operation.
func TestUpdateActor_DeleteRecreateRace(t *testing.T) {
	ctx := context.Background()
	persistence, cleanup := storetest.SetupTestStore(t)
	t.Cleanup(cleanup)

	actorRef := resources.ActorRef{Atespace: testAtespace, Name: testActorID}

	// Actor A: what the client reads, and what its uid precondition names.
	// Freshly created, so it sits at version 1.
	original := storetest.MustCreateActor(t, ctx, persistence, &ateapi.Actor{
		Metadata:      &ateapi.ResourceMetadata{Atespace: testAtespace, Name: testActorID},
		ActorTemplate: &ateapi.ObjectRef{Atespace: "ns1", Name: "tmpl1"},
		Status: &ateapi.ActorStatus{
			State:            ateapi.ActorState_ACTOR_STATE_RUNNING,
			WorkerAssignment: &ateapi.WorkerAssignment{WorkerPod: "pod-a"},
		},
	})

	// A concurrent client deletes A and recreates the same atespace/name as a
	// brand new actor B, in the window the handler used to leave open between
	// its own read and the store's WATCH.
	var recreated *ateapi.Actor
	var err error
	racing := &conflictInjectingStore{
		Interface: persistence,
		inject: func() {
			// A delete releases the Actor's worker before removing it.
			if _, err := persistence.MarkActorForDeletion(ctx, actorRef, store.Precondition{}, func(a *ateapi.Actor) error {
				a.Status.WorkerAssignment = nil
				return nil
			}); err != nil {
				t.Fatalf("racing writer: mark for deletion: %v", err)
			}
			if _, err := persistence.DeleteActor(ctx, actorRef, store.Precondition{}); err != nil {
				t.Fatalf("racing writer: DeleteActor: %v", err)
			}
			recreated, err = persistence.CreateActor(ctx, &ateapi.Actor{
				Metadata:      &ateapi.ResourceMetadata{Atespace: testAtespace, Name: testActorID},
				ActorTemplate: &ateapi.ObjectRef{Atespace: "ns1", Name: "tmpl1"},
				Status:        &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_SUSPENDED},
			})
			if err != nil {
				t.Fatalf("racing writer: recreate CreateActor: %v", err)
			}
		},
	}
	svc := &RPCService{gates: testGates, impl: newServiceImpl(racing, testGates)}

	// The client asserts "only update the actor with uid A".
	original.WorkerSelector = &ateapi.Selector{MatchLabels: map[string]string{"tier": "paid"}}
	_, err = svc.UpdateActor(ctx, &ateapi.UpdateActorRequest{Actor: original})
	if code := apierror.Code(err); code != codes.Aborted {
		t.Errorf("UpdateActor error = %v (code %v), want code Aborted: the actor holding uid %s was deleted mid-update",
			err, code, original.GetMetadata().GetUid())
	}
	wantUIDMsg := fmt.Sprintf("Actor %s does not have uid %s", actorRef, original.GetMetadata().GetUid())
	if err == nil || !strings.Contains(err.Error(), wantUIDMsg) {
		t.Errorf("UpdateActor error = %v, want substring %q", err, wantUIDMsg)
	}

	stored, err := persistence.GetActor(ctx, actorRef)
	if err != nil {
		t.Fatalf("GetActor: %v", err)
	}
	if got, want := stored.GetMetadata().GetUid(), recreated.GetMetadata().GetUid(); got != want {
		t.Fatalf("stored uid = %s, want recreated actor's uid %s", got, want)
	}
	// The stored record must still be actor B as its creator left it. Any of A's
	// state showing up here is the clobber.
	if got := stored.GetStatus().GetState(); got != ateapi.ActorState_ACTOR_STATE_SUSPENDED {
		t.Errorf("stored state = %v, want %v: recreated actor was overwritten with the deleted actor's state",
			got, ateapi.ActorState_ACTOR_STATE_SUSPENDED)
	}
	if got := stored.GetStatus().GetWorkerAssignment(); got != nil {
		t.Errorf("stored worker_assignment = %v, want nil: recreated actor inherited the deleted actor's worker", got)
	}
	if got := stored.GetWorkerSelector(); got != nil {
		t.Errorf("stored worker_selector = %v, want nil: update meant for the deleted actor was applied", got)
	}
}

// TestUpdateActor_ConcurrentDisjointUpdates checks that a concurrent write is
// reported even when it touched a field the update does not. The version guards
// the whole actor, not a single field, so the server cannot know the two
// writes commute: it reports the conflict and leaves reconciling to the client.
func TestUpdateActor_ConcurrentDisjointUpdates(t *testing.T) {
	ctx := context.Background()
	persistence, cleanup := storetest.SetupTestStore(t)
	t.Cleanup(cleanup)

	actorRef := resources.ActorRef{Atespace: testAtespace, Name: testActorID}

	original := storetest.MustCreateActor(t, ctx, persistence, &ateapi.Actor{
		Metadata:      &ateapi.ResourceMetadata{Atespace: testAtespace, Name: testActorID},
		ActorTemplate: &ateapi.ObjectRef{Atespace: "ns1", Name: "tmpl1"},
		Status:        &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_RUNNING},
	})

	// A suspend workflow bumps state (a field that a later update operation will not touch)
	// inside the handler's read-modify-write window.
	racing := &conflictInjectingStore{
		Interface: persistence,
		inject: func() {
			if _, err := persistence.UpdateActor(ctx, actorRef, store.PreconditionFrom(original), func(toUpdate *ateapi.Actor) error {
				toUpdate.Status.State = ateapi.ActorState_ACTOR_STATE_SUSPENDING
				return nil
			}); err != nil {
				t.Fatalf("racing writer: mark suspending: %v", err)
			}
		},
	}
	svc := &RPCService{gates: testGates, impl: newServiceImpl(racing, testGates)}

	// Update operation is changing the worker_selector field, not the actor's state (like the concurrent op)
	// This update must fail: the racing update bumped the version.
	original.WorkerSelector = &ateapi.Selector{MatchLabels: map[string]string{"tier": "paid"}}
	_, err := svc.UpdateActor(ctx, &ateapi.UpdateActorRequest{Actor: original})
	if code := apierror.Code(err); code != codes.Aborted {
		t.Errorf("UpdateActor error = %v (code %v), want code Aborted: the guarded version moved under the update", err, code)
	}

	stored, err := persistence.GetActor(ctx, actorRef)
	if err != nil {
		t.Fatalf("GetActor: %v", err)
	}
	// The concurrent writer's field survives; the rejected update wrote nothing.
	if got := stored.GetWorkerSelector(); got != nil {
		t.Errorf("stored worker_selector = %v, want nil: the rejected update was applied anyway", got)
	}
	if got := stored.GetStatus().GetState(); got != ateapi.ActorState_ACTOR_STATE_SUSPENDING {
		t.Errorf("stored state = %v, want %v: the concurrent writer's field must survive", got, ateapi.ActorState_ACTOR_STATE_SUSPENDING)
	}
}

// validActor returns a minimal Actor which should pass input validation.
func validActor(mods ...func(*ateapi.Actor)) *ateapi.Actor {
	a := &ateapi.Actor{
		Metadata:      &ateapi.ResourceMetadata{Atespace: "ns1", Name: "id1"},
		ActorTemplate: &ateapi.ObjectRef{Atespace: "ns1", Name: "tmpl1"},
	}
	for _, m := range mods {
		m(a)
	}
	return a
}

// withActorStatus returns a modifier func (see validActor) which sets the
// actor's status to a valid value.
func withActorStatus(mods ...func(*ateapi.ActorStatus)) func(*ateapi.Actor) {
	return func(a *ateapi.Actor) {
		a.Status = &ateapi.ActorStatus{
			State: ateapi.ActorState_ACTOR_STATE_SUSPENDED,
		}
		for _, m := range mods {
			m(a.Status)
		}
	}
}

// rpcServiceWithActor seeds one actor in a PostgreSQL-backed store and returns an
// RPCService over it.
func rpcServiceWithActor(t *testing.T, actor *ateapi.Actor) (*RPCService, *ateapi.Actor) {
	t.Helper()
	persistence, cleanup := storetest.SetupTestStore(t)
	t.Cleanup(cleanup)

	created := storetest.MustCreateActor(t, context.Background(), persistence, actor)
	return &RPCService{gates: testGates, impl: newServiceImpl(persistence, testGates)}, created
}

func TestCreateActor_DoesNotInheritGoldenEgressPolicy(t *testing.T) {
	gates := preview.NewForTest(t, "GoldenEgressPolicy")
	for _, tt := range []struct {
		name   string
		policy *ateapi.EgressPolicyTemplate
	}{
		{name: "absent"},
		{name: "configured", policy: &ateapi.EgressPolicyTemplate{Rules: []*ateapi.EgressRule{
			{Http: &ateapi.HttpRule{Hostnames: []string{"api.example.com"}}},
			{Https: &ateapi.HttpsRule{Hostnames: []string{"api.example.com"}}},
		}}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			persistence := newTestPersistence(t)
			impl := newServiceImpl(persistence, gates)
			impl.clusterSnapshotLocation = "gs://cluster-bucket/"
			svc := &RPCService{gates: gates, impl: impl}
			storetest.MustCreateAtespace(t, ctx, persistence, "templates")
			storetest.MustCreateAtespace(t, ctx, persistence, "actors")
			tmpl, err := svc.CreateActorTemplate(ctx, &ateapi.CreateActorTemplateRequest{ActorTemplate: validActorTemplate(func(tmpl *ateapi.ActorTemplate) {
				tmpl.Metadata = &ateapi.ResourceMetadata{Atespace: "templates", Name: "tmpl"}
				tmpl.GoldenEgressPolicy = tt.policy
			})})
			if err != nil {
				t.Fatal(err)
			}
			tmplRef := resources.ActorTemplateRefFromActorTemplate(tmpl).ToObjectRef()
			// Existing templates remain usable without the preview gate.
			impl.gates = preview.NewForTest(t)
			svc.gates = impl.gates
			for _, target := range []resources.ActorRef{
				{Atespace: "actors", Name: "alpha"},
				{Atespace: "actors", Name: tmpl.GetMetadata().GetUid()},
				{Atespace: tmpl.GetMetadata().GetAtespace(), Name: tmpl.GetMetadata().GetUid()},
			} {
				actor, err := svc.CreateActor(ctx, &ateapi.CreateActorRequest{Actor: &ateapi.Actor{
					Metadata: &ateapi.ResourceMetadata{Atespace: target.Atespace, Name: target.Name}, ActorTemplate: tmplRef,
				}})
				if err != nil {
					t.Fatal(err)
				}
				ref := resources.ActorRefFromActor(actor).ToObjectRef()
				if _, err := svc.GetActorEgressPolicy(ctx, &ateapi.GetActorEgressPolicyRequest{Actor: ref, Name: resources.SingletonName}); apierror.Code(err) != codes.NotFound {
					t.Fatalf("actor %v inherited golden policy: %v, want NotFound", target, err)
				}
				if _, err := svc.CreateActorEgressPolicy(ctx, &ateapi.CreateActorEgressPolicyRequest{
					Actor: ref,
					EgressPolicy: &ateapi.EgressPolicy{
						Metadata: &ateapi.ResourceMetadata{Atespace: target.Atespace, Name: resources.SingletonName},
						Rules:    []*ateapi.EgressRule{{Https: &ateapi.HttpsRule{Hostnames: []string{"runtime.example.com"}}}},
					},
				}); err != nil {
					t.Fatalf("creating the actor's runtime policy: %v", err)
				}
			}
			gotTemplate, err := svc.GetActorTemplate(ctx, &ateapi.GetActorTemplateRequest{ActorTemplate: tmplRef})
			if err != nil || !proto.Equal(gotTemplate, tmpl) {
				t.Fatalf("creating runtime policies changed the template: %v, %v", gotTemplate, err)
			}
		})
	}
}

func TestCreateActor_GoldenTagDefault(t *testing.T) {
	for _, scenario := range []string{"default", "explicit tag", "own snapshot", "missing", "pending", "wrong template", "data scope"} {
		t.Run(scenario, func(t *testing.T) {
			ctx := t.Context()
			persistence := newTestPersistence(t)
			storetest.MustCreateAtespace(t, ctx, persistence, "team-a")
			tmpl := seedSubstrateTemplate(t, ctx, persistence, "tmpl")
			ref := &ateapi.ObjectRef{Atespace: "team-a", Name: tmpl.GetMetadata().GetUid()}
			tag := &ateapi.Tag{
				Metadata:    &ateapi.ResourceMetadata{Atespace: ref.Atespace, Name: ref.Name},
				SourceActor: ref,
				Scope:       ateapi.TagScope_TAG_SCOPE_PUBLISHED,
				Status: &ateapi.TagStatus{
					ActorTemplateUid: tmpl.GetMetadata().GetUid(),
					Snapshot:         newDurableSnapshot(1, ateapi.SnapshotOwner_SNAPSHOT_OWNER_TAG, ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY, tmpl.GetMetadata().GetUid(), someActorUID, "gs://bucket/atespaces/team-a/tags/"+someActorUID, ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED),
				},
			}
			wantCode := codes.OK
			switch scenario {
			case "missing":
				wantCode = codes.FailedPrecondition
			case "pending":
				tag.Status.Snapshot = nil
				wantCode = codes.FailedPrecondition
			case "wrong template":
				tag.Status.ActorTemplateUid = "other"
				wantCode = codes.FailedPrecondition
			case "data scope":
				tag.Status.Snapshot.Fidelity = ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_VOLUMES
			}
			if scenario != "missing" {
				if _, err := persistence.CreateTag(ctx, tag); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := persistence.UpdateActorTemplate(ctx, resources.ActorTemplateRefFromActorTemplate(tmpl), store.PreconditionFrom(tmpl), func(db *ateapi.ActorTemplate) error {
				db.Status = &ateapi.ActorTemplateStatus{GoldenSnapshotStatus: &ateapi.GoldenSnapshotStatus{GoldenTag: ref}}
				db.GoldenEgressPolicy = &ateapi.EgressPolicyTemplate{Rules: []*ateapi.EgressRule{{Https: &ateapi.HttpsRule{Hostnames: []string{"init.example.com"}, Ports: &ateapi.Ports{Numbers: []int32{443}}}}}}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			actor := &ateapi.Actor{Metadata: &ateapi.ResourceMetadata{Atespace: "team-a", Name: "actor"}, ActorTemplate: resources.ActorTemplateRefFromActorTemplate(tmpl).ToObjectRef()}
			if scenario == "explicit tag" {
				tag.Metadata.Name = "explicit"
				tag.Status.Snapshot = newDurableSnapshot(1, ateapi.SnapshotOwner_SNAPSHOT_OWNER_TAG, ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY, tmpl.GetMetadata().GetUid(), "explicit", "gs://bucket/atespaces/team-a/tags/explicit", ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED)
				if _, err := persistence.CreateTag(ctx, tag); err != nil {
					t.Fatal(err)
				}
				actor.SourceTag = &ateapi.ObjectRef{Atespace: ref.Atespace, Name: "explicit"}
			}
			svc := &ServiceImpl{gates: testGates, store: persistence}
			created, err := svc.CreateActor(ctx, actor)
			if apierror.Code(err) != wantCode {
				t.Fatalf("CreateActor = %v, want %v", err, wantCode)
			}
			if err != nil {
				return
			}
			gotSnap := findLatestDurableSnapshot(created.GetStatus(), ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED)
			if gotSnap.GetDurableSnapshot().GetObject().GetSnapshotUri() != tagDurableSnapshotURI(tag, ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED) || gotSnap.GetActorTemplateUid() != tmpl.GetMetadata().GetUid() {
				t.Fatalf("incorrect initial status: %v", created.GetStatus())
			}
			if _, err := persistence.GetEgressPolicy(ctx, resources.ActorRefFromActor(created)); !errors.Is(err, store.ErrNotFound) {
				t.Fatalf("actor restored from a tag inherited golden policy: %v, want NotFound", err)
			}
			if scenario == "own snapshot" {
				uri, err := resources.NewActorSnapshotURI(tmpl.GetSnapshotConfig().GetStorageLocation(), "team-a", created.GetMetadata().GetUid(), "snapshot")
				if err != nil {
					t.Fatal(err)
				}
				if _, err := persistence.UpdateActor(ctx, resources.ActorRefFromActor(created), store.PreconditionFrom(created), func(db *ateapi.Actor) error {
					db.Status.LastAssignedGeneration = 1
					db.Status.Snapshots = []*ateapi.Snapshot{
						newDurableSnapshot(1, ateapi.SnapshotOwner_SNAPSHOT_OWNER_ACTOR, ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY, tmpl.GetMetadata().GetUid(), uri.Name(), uri.String(), ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED),
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
			}
			workflow := &ActorWorkflow{gates: testGates, store: persistence}
			actorRef := resources.ActorRefFromActor(created)
			loaded, _, err := workflow.loadActorForResume(ctx, actorRef, store.Precondition{})
			if err != nil {
				t.Fatal(err)
			}
			if snapshotToResume(loaded.GetStatus()) == nil {
				t.Fatalf("missing snapshot source for %s", scenario)
			}
		})
	}
}

// TestMarkActorForDeletion checks that ServiceImpl validates the Actor a
// mark-for-deletion writes, as it does for an update.
func TestMarkActorForDeletion(t *testing.T) {
	ctx := context.Background()
	persistence, cleanup := storetest.SetupTestStore(t)
	t.Cleanup(cleanup)
	impl := newServiceImpl(persistence, testGates)

	actor := storetest.MustCreateActor(t, ctx, persistence, &ateapi.Actor{
		Metadata:      &ateapi.ResourceMetadata{Atespace: testAtespace, Name: testActorID},
		ActorTemplate: &ateapi.ObjectRef{Atespace: "ns1", Name: "tmpl1"},
		Status:        &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_SUSPENDED},
	})
	ref := resources.ActorRefFromActor(actor)
	precondition := store.PreconditionFrom(actor)

	if _, err := impl.MarkActorForDeletion(ctx, ref, precondition, func(toUpdate *ateapi.Actor) error {
		toUpdate.SourceTag = &ateapi.ObjectRef{Atespace: testAtespace, Name: "tag-a"}
		return nil
	}); apierror.Code(err) != codes.InvalidArgument {
		t.Errorf("MarkActorForDeletion setting source_tag: error = %v, want code InvalidArgument", err)
	}

	marked, err := impl.MarkActorForDeletion(ctx, ref, precondition, func(toUpdate *ateapi.Actor) error {
		toUpdate.Status.State = ateapi.ActorState_ACTOR_STATE_DELETING
		return nil
	})
	if err != nil {
		t.Fatalf("MarkActorForDeletion failed: %v", err)
	}
	if marked.GetMetadata().GetDeleteTime() == nil || marked.GetStatus().GetState() != ateapi.ActorState_ACTOR_STATE_DELETING {
		t.Errorf("marked actor = %v, want delete_time set and state DELETING", marked)
	}

	if _, err := impl.MarkActorForDeletion(ctx, ref, store.PreconditionFrom(marked), nil); err != nil {
		t.Errorf("MarkActorForDeletion with a nil mutate failed: %v", err)
	}
}

// TestActorCustomMethods_Preconditions checks that Suspend, Resume and Revert
// refuse an actor that no longer matches the caller's guards with ABORTED, and
// leave it untouched. The refused calls' lifecycle metric carries no labels
// from the stored actor. Each seed state completes without atelet, so the
// matching call succeeds.
func TestActorCustomMethods_Preconditions(t *testing.T) {
	const foreignUID = "1a7e4c83-6d20-4f95-b3c8-9e0a2f6d4b17"
	actorRef := resources.ActorRef{Atespace: testAtespace, Name: testActorID}
	ref := &ateapi.ObjectRef{Atespace: actorRef.Atespace, Name: actorRef.Name}

	methods := []struct {
		name  string
		state ateapi.ActorState
		call  func(ctx context.Context, svc *RPCService, p store.Precondition) error
	}{
		{
			// SUSPENDED takes the shortcut that reports success without writing.
			name:  "SuspendActor",
			state: ateapi.ActorState_ACTOR_STATE_SUSPENDED,
			call: func(ctx context.Context, svc *RPCService, p store.Precondition) error {
				_, err := svc.SuspendActor(ctx, &ateapi.SuspendActorRequest{
					Actor: ref,
					Options: &ateapi.SuspendOptions{
						Mode:    ateapi.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS,
						Uid:     p.UID,
						Version: p.Version,
					},
				})
				return err
			},
		},
		{
			// RUNNING takes the fast path that returns before the lease.
			name:  "ResumeActor",
			state: ateapi.ActorState_ACTOR_STATE_RUNNING,
			call: func(ctx context.Context, svc *RPCService, p store.Precondition) error {
				_, err := svc.ResumeActor(ctx, &ateapi.ResumeActorRequest{
					Actor:   ref,
					Options: &ateapi.ResumeActorRequest_Options{Uid: p.UID, Version: p.Version},
				})
				return err
			},
		},
		{
			// A CRASHED actor with no node reverts without atelet.
			name:  "RevertActor",
			state: ateapi.ActorState_ACTOR_STATE_CRASHED,
			call: func(ctx context.Context, svc *RPCService, p store.Precondition) error {
				_, err := svc.RevertActor(ctx, &ateapi.RevertActorRequest{
					Actor:   ref,
					Options: &ateapi.RevertActorRequest_Options{Uid: p.UID, Version: p.Version},
				})
				return err
			},
		},
	}
	for _, m := range methods {
		t.Run(m.name, func(t *testing.T) {
			ctx := context.Background()
			st, cleanup := storetest.SetupTestStore(t)
			t.Cleanup(cleanup)
			w := newTestActorWorkflow(t, st, "ns", "tmpl1")
			inst, reader := newTestInstruments(t)
			w.instruments = inst
			svc := &RPCService{gates: testGates, impl: newServiceImpl(st, testGates), actorWorkflow: w}
			seedWorkflowActor(t, ctx, st, actorRef, "ns", "tmpl1", m.state)
			seeded := mustReadActor(t, ctx, st, actorRef)
			md := seeded.GetMetadata()

			for _, tc := range []struct {
				name string
				p    store.Precondition
			}{
				{"stale version", store.Precondition{Version: md.GetVersion() + 7}},
				{"foreign uid", store.Precondition{UID: foreignUID}},
				{"foreign uid, matching version", store.Precondition{UID: foreignUID, Version: md.GetVersion()}},
			} {
				if err := m.call(ctx, svc, tc.p); apierror.Code(err) != codes.Aborted {
					t.Errorf("%s: code = %v (err %v), want %v", tc.name, apierror.Code(err), err, codes.Aborted)
				}
			}
			if diff := cmp.Diff(seeded, mustReadActor(t, ctx, st, actorRef), protocmp.Transform()); diff != "" {
				t.Errorf("refused calls changed the actor (-seeded +stored):\n%s", diff)
			}
			for _, dp := range mustMetric(t, reader, lifecycleOpDurationMetric).Data.(metricdata.Histogram[float64]).DataPoints {
				if name, ok := attrString(dp, ateattr.TemplateNameKey); ok {
					t.Errorf("refused call recorded template %q, want no template label", name)
				}
			}

			if err := m.call(ctx, svc, store.Precondition{UID: md.GetUid(), Version: md.GetVersion()}); err != nil {
				t.Errorf("matching preconditions failed: %v", err)
			}
		})
	}
}

type fakeActorServiceStore struct {
	serviceStore
	actors map[resources.ActorRef]*ateapi.Actor
}

func (f *fakeActorServiceStore) GetActor(_ context.Context, actorRef resources.ActorRef) (*ateapi.Actor, error) {
	a, ok := f.actors[actorRef]
	if !ok {
		return nil, store.ErrNotFound
	}
	return a, nil
}

func TestMintActorCertificate(t *testing.T) {
	ctx := peer.NewContext(context.Background(), &peer.Peer{
		AuthInfo: credentials.TLSInfo{
			State: tls.ConnectionState{
				PeerCertificates: []*x509.Certificate{{}},
				VerifiedChains:   [][]*x509.Certificate{{{}}},
			},
		},
	})

	actorUID := "3b9f1e77-2c4d-4a80-91be-6d5c8f0a7e21"
	created := &ateapi.Actor{
		Metadata:      &ateapi.ResourceMetadata{Atespace: testAtespace, Name: testActorID, Uid: actorUID},
		ActorTemplate: &ateapi.ObjectRef{Atespace: testAtespace, Name: "tmpl-1"},
		Status:        &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_RUNNING},
	}
	fakeStore := &fakeActorServiceStore{
		actors: map[resources.ActorRef]*ateapi.Actor{
			{Atespace: testAtespace, Name: testActorID}: created,
		},
	}

	ca, err := localca.GenerateCA("1", localca.KeyTypeECDSAP256, 24*time.Hour)
	if err != nil {
		t.Fatalf("GenerateCA: %v", err)
	}
	caPool := &localca.ConcretePool{
		CAs:              []*localca.CA{ca},
		ActiveForSigning: "1",
	}

	svc := &RPCService{
		impl:          fakeStore,
		actorIDCAPool: caPool,
		gates:         testGates,
	}

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	csr, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{}, key)
	if err != nil {
		t.Fatalf("CreateCertificateRequest: %v", err)
	}

	resp, err := svc.MintActorCertificate(ctx, &ateapi.MintActorCertificateRequest{
		Actor:                     &ateapi.ObjectRef{Atespace: testAtespace, Name: testActorID},
		ActorUid:                  created.GetMetadata().GetUid(),
		CertificateSigningRequest: csr,
	})
	if err != nil {
		t.Fatalf("MintActorCertificate() failed: %v", err)
	}

	chain := resp.GetActorCertificates()
	if len(chain) == 0 {
		t.Fatal("MintActorCertificate() returned empty chain")
	}

	leaf, err := x509.ParseCertificate(chain[0])
	if err != nil {
		t.Fatalf("ParseCertificate: %v", err)
	}
	if !key.PublicKey.Equal(leaf.PublicKey) {
		t.Error("leaf public key does not match CSR key")
	}
	if diff := cmp.Diff([]x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}, leaf.ExtKeyUsage); diff != "" {
		t.Errorf("leaf extended key usages mismatch (-want +got):\n%s", diff)
	}
	if validity := leaf.NotAfter.Sub(leaf.NotBefore); validity != time.Hour+5*time.Minute {
		t.Errorf("leaf validity = %s, want one hour plus five minutes of clock skew", validity)
	}

	wantURI := fmt.Sprintf("spiffe://substrate-actor.local/actor/%s/%s", testAtespace, testActorID)
	if len(leaf.URIs) != 1 || leaf.URIs[0].String() != wantURI {
		t.Errorf("leaf URIs = %v, want [%s]", leaf.URIs, wantURI)
	}

	for _, extension := range leaf.Extensions {
		if extension.Id.String() == "1.3.6.1.4.1.11129.2.12.2" {
			t.Error("leaf contains the WorkerForActorIdentity extension")
		}
	}

	tamperedCSR := append([]byte(nil), csr...)
	tamperedCSR[len(tamperedCSR)-1] ^= 1
	_, err = svc.MintActorCertificate(ctx, &ateapi.MintActorCertificateRequest{
		Actor:                     &ateapi.ObjectRef{Atespace: testAtespace, Name: testActorID},
		ActorUid:                  created.GetMetadata().GetUid(),
		CertificateSigningRequest: tamperedCSR,
	})
	if got := apierror.Code(err); got != codes.InvalidArgument {
		t.Errorf("MintActorCertificate() with tampered CSR code = %v, want %v (err: %v)", got, codes.InvalidArgument, err)
	}

	_, err = svc.MintActorCertificate(ctx, &ateapi.MintActorCertificateRequest{
		Actor:                     &ateapi.ObjectRef{Atespace: testAtespace, Name: testActorID},
		ActorUid:                  "4c73e15c-e122-455f-8138-397f83668bd6",
		CertificateSigningRequest: csr,
	})
	if got := apierror.Code(err); got != codes.Aborted {
		t.Errorf("MintActorCertificate() with replaced actor UID code = %v, want %v (err: %v)", got, codes.Aborted, err)
	}
}

func TestMintActorCertificateRequiresVerifiedMTLS(t *testing.T) {
	svc := &RPCService{gates: testGates}
	req := &ateapi.MintActorCertificateRequest{
		Actor:                     &ateapi.ObjectRef{Atespace: testAtespace, Name: testActorID},
		ActorUid:                  "3b9f1e77-2c4d-4a80-91be-6d5c8f0a7e21",
		CertificateSigningRequest: []byte("csr"),
	}

	tests := []struct {
		name string
		ctx  context.Context
	}{
		{
			name: "no TLS information",
			ctx:  context.Background(),
		},
		{
			name: "unverified client certificate",
			ctx: peer.NewContext(context.Background(), &peer.Peer{
				AuthInfo: credentials.TLSInfo{
					State: tls.ConnectionState{
						PeerCertificates: []*x509.Certificate{{}},
					},
				},
			}),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := svc.MintActorCertificate(tt.ctx, req)
			if got := apierror.Code(err); got != codes.Unauthenticated {
				t.Errorf("MintActorCertificate() code = %v, want %v (err: %v)", got, codes.Unauthenticated, err)
			}
		})
	}
}

// replacingLeaseStore runs replace once, just before the first lease is taken.
type replacingLeaseStore struct {
	store.Interface
	replace func()
}

func (s *replacingLeaseStore) AcquireLease(ctx context.Context, key string) (*store.Lease, error) {
	if s.replace != nil {
		s.replace()
		s.replace = nil
	}
	return s.Interface.AcquireLease(ctx, key)
}

// TestResumeActor_PreconditionCheckedUnderLease covers an actor deleted and
// recreated between ResumeActor's read before the lease and its read under it.
func TestResumeActor_PreconditionCheckedUnderLease(t *testing.T) {
	ctx := context.Background()
	persistence, cleanup := storetest.SetupTestStore(t)
	t.Cleanup(cleanup)
	actorRef := resources.ActorRef{Atespace: testAtespace, Name: testActorID}
	st := &replacingLeaseStore{Interface: persistence}
	w := newTestActorWorkflow(t, st, "ns", "tmpl1")
	seedWorkflowActor(t, ctx, persistence, actorRef, "ns", "tmpl1", ateapi.ActorState_ACTOR_STATE_SUSPENDED)
	original := mustReadActor(t, ctx, persistence, actorRef)

	var recreated *ateapi.Actor
	st.replace = func() {
		if _, err := persistence.MarkActorForDeletion(ctx, actorRef, store.Precondition{}, nil); err != nil {
			t.Fatalf("MarkActorForDeletion: %v", err)
		}
		if _, err := persistence.DeleteActor(ctx, actorRef, store.Precondition{}); err != nil {
			t.Fatalf("DeleteActor: %v", err)
		}
		seedWorkflowActor(t, ctx, persistence, actorRef, "ns", "tmpl1", ateapi.ActorState_ACTOR_STATE_SUSPENDED)
		recreated = mustReadActor(t, ctx, persistence, actorRef)
	}

	_, _, err := w.ResumeActor(ctx, actorRef, store.Precondition{UID: original.GetMetadata().GetUid()})
	if apierror.Code(err) != codes.Aborted {
		t.Fatalf("ResumeActor code = %v (err %v), want %v", apierror.Code(err), err, codes.Aborted)
	}
	if diff := cmp.Diff(recreated, mustReadActor(t, ctx, persistence, actorRef), protocmp.Transform()); diff != "" {
		t.Errorf("ResumeActor changed the recreated actor (-recreated +stored):\n%s", diff)
	}
}

type templateLookupStore struct {
	store.Interface
	templates map[resources.ActorTemplateRef]*ateapi.ActorTemplate
}

func (s *templateLookupStore) GetActorTemplate(_ context.Context, ref resources.ActorTemplateRef) (*ateapi.ActorTemplate, error) {
	tmpl, ok := s.templates[ref]
	if !ok {
		return nil, store.ErrNotFound
	}
	return proto.CloneOf(tmpl), nil
}

func TestValidatedActorMutation_ExternalVolumeNames(t *testing.T) {
	const pinnedImg = "example.com/app:v1@sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	buildTemplate := func(name string, externals, durableDirs []string) *ateapi.ActorTemplate {
		tmpl := &ateapi.ActorTemplate{
			Metadata:   &ateapi.ResourceMetadata{Atespace: testAtespace, Name: name},
			Containers: []*ateapi.Container{{Name: "main", Image: pinnedImg}},
		}
		for _, v := range externals {
			tmpl.Volumes = append(tmpl.Volumes, &ateapi.Volume{
				Name: v,
				External: &ateapi.ExternalVolumeSource{Template: &ateapi.ExternalVolumeTemplate{
					ExternalVolumeClass: &ateapi.ObjectRef{Name: "standard"},
					CapacityBytes:       1 << 30,
				}},
			})
			tmpl.Containers[0].VolumeMounts = append(tmpl.Containers[0].VolumeMounts, &ateapi.VolumeMount{Name: v, MountPath: "/" + v})
		}
		for _, v := range durableDirs {
			tmpl.Volumes = append(tmpl.Volumes, &ateapi.Volume{
				Name:       v,
				DurableDir: &ateapi.DurableDirVolumeSource{},
			})
			tmpl.Containers[0].VolumeMounts = append(tmpl.Containers[0].VolumeMounts, &ateapi.VolumeMount{Name: v, MountPath: "/" + v})
		}
		return tmpl
	}

	for _, tc := range []struct {
		name        string
		recorded    []*ateapi.ActorExternalVolume
		oldDeclared []string
		declared    []string
		durableDirs []string
		recreateOld bool
		wantCode    codes.Code
	}{
		{name: "missing old template, added external volume", declared: []string{"data"}, wantCode: codes.FailedPrecondition},
		{
			name:     "missing old template, removed provisioned external volume",
			recorded: []*ateapi.ActorExternalVolume{{Name: "data", ExternalVolume: &ateapi.ObjectRef{Atespace: testAtespace, Name: "ev-data"}}},
			wantCode: codes.FailedPrecondition,
		},
		{name: "missing old template, renamed external volume", recorded: []*ateapi.ActorExternalVolume{{Name: "data"}}, declared: []string{"cache"}, wantCode: codes.FailedPrecondition},
		{name: "missing old template, extra external volume", recorded: []*ateapi.ActorExternalVolume{{Name: "data"}}, declared: []string{"data", "cache"}, wantCode: codes.FailedPrecondition},
		{name: "missing old template, external changed to durableDir", recorded: []*ateapi.ActorExternalVolume{{Name: "data"}}, durableDirs: []string{"data"}, wantCode: codes.FailedPrecondition},
		{name: "missing old template, pending volumes reordered", recorded: []*ateapi.ActorExternalVolume{{Name: "data"}, {Name: "cache"}}, declared: []string{"cache", "data"}},
		{name: "missing old template, no external volumes"},
		{name: "recreated old template adds volume matching target", oldDeclared: []string{"data"}, declared: []string{"data"}, recreateOld: true, wantCode: codes.FailedPrecondition},
		{
			name:        "recreated old template omits provisioned volume matching target",
			recorded:    []*ateapi.ActorExternalVolume{{Name: "data", ExternalVolume: &ateapi.ObjectRef{Atespace: testAtespace, Name: "ev-data"}}},
			recreateOld: true,
			wantCode:    codes.FailedPrecondition,
		},
		{name: "recreated old template differs from target external volumes", recorded: []*ateapi.ActorExternalVolume{{Name: "data"}}, oldDeclared: []string{"other"}, declared: []string{"data"}, recreateOld: true, wantCode: codes.FailedPrecondition},
		{
			name:        "recreated old template matches provisioned volume",
			recorded:    []*ateapi.ActorExternalVolume{{Name: "data", ExternalVolume: &ateapi.ObjectRef{Atespace: testAtespace, Name: "ev-data"}}},
			oldDeclared: []string{"data"},
			declared:    []string{"data"},
			recreateOld: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			templates := map[resources.ActorTemplateRef]*ateapi.ActorTemplate{
				{Atespace: testAtespace, Name: "tmpl-b"}: buildTemplate("tmpl-b", tc.declared, tc.durableDirs),
			}
			if tc.recreateOld {
				templates[resources.ActorTemplateRef{Atespace: testAtespace, Name: "tmpl-a"}] = buildTemplate("tmpl-a", tc.oldDeclared, tc.durableDirs)
			}
			impl := newServiceImpl(&templateLookupStore{templates: templates}, testGates)
			actor := &ateapi.Actor{
				Metadata:      &ateapi.ResourceMetadata{Atespace: testAtespace, Name: "actor-1", Uid: "3b9f1e77-2c4d-4a80-91be-6d5c8f0a7e21", Version: 1},
				ActorTemplate: &ateapi.ObjectRef{Atespace: testAtespace, Name: "tmpl-a"},
				Status:        &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_SUSPENDED, ExternalVolumes: proto.CloneOf(&ateapi.ActorStatus{ExternalVolumes: tc.recorded}).GetExternalVolumes()},
			}
			mutate := impl.validatedActorMutation(context.Background(), func(a *ateapi.Actor) error {
				a.ActorTemplate = &ateapi.ObjectRef{Atespace: testAtespace, Name: "tmpl-b"}
				return nil
			})
			err := mutate(actor)
			if got := apierror.Code(err); got != tc.wantCode {
				t.Fatalf("validatedActorMutation = %v (code %v), want %v", err, got, tc.wantCode)
			}
		})
	}
}
