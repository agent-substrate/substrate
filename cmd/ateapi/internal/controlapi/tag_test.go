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
	"sync"
	"testing"

	"github.com/google/go-cmp/cmp"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/testing/protocmp"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/cmd/ateapi/internal/store/storetest"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/resources"
)

// TestListTags checks the atespace scoping and the paging of the
// list handler.
func TestListTags(t *testing.T) {
	ctx := context.Background()
	persistence, cleanup := storetest.SetupTestStore(t)
	t.Cleanup(cleanup)
	svc := &RPCService{gates: testGates, impl: newServiceImpl(persistence, nil, testGates)}

	const otherAtespace = "other-atespace"
	seedTag := func(atespace, name string) {
		t.Helper()
		actor := newTestSuspendedActor(t, ctx, persistence, atespace, "actor-"+name)
		storetest.MustCreateTag(t, ctx, persistence, newTestTag(t, name, actor))
	}
	seedTag(testAtespace, "v1")
	seedTag(testAtespace, "v2")
	seedTag(otherAtespace, "v1")

	// list collects every page, so the assertions below cover the page token
	// round-trip as well as the contents.
	list := func(req *ateapi.ListTagsRequest) []string {
		t.Helper()
		var got []string
		for {
			resp, err := svc.ListTags(ctx, req)
			if err != nil {
				t.Fatalf("ListTags(%v) failed: %v", req, err)
			}
			for _, tag := range resp.GetTags() {
				got = append(got, tag.GetMetadata().GetAtespace()+"/"+tag.GetMetadata().GetName())
			}
			if resp.GetNextPageToken() == "" {
				return got
			}
			req.Options = &ateapi.ListOptions{PageSize: req.GetOptions().GetPageSize(), PageToken: resp.GetNextPageToken()}
		}
	}

	tests := []struct {
		name string
		req  *ateapi.ListTagsRequest
		want []string
	}{
		{
			name: "atespace scoped",
			req:  &ateapi.ListTagsRequest{Atespace: testAtespace},
			want: []string{testAtespace + "/v1", testAtespace + "/v2"},
		},
		{
			name: "empty atespace lists all atespaces",
			req:  &ateapi.ListTagsRequest{},
			want: []string{otherAtespace + "/v1", testAtespace + "/v1", testAtespace + "/v2"},
		},
		{
			name: "one tag per page",
			req:  &ateapi.ListTagsRequest{Options: &ateapi.ListOptions{PageSize: 1}},
			want: []string{otherAtespace + "/v1", testAtespace + "/v1", testAtespace + "/v2"},
		},
		{
			name: "atespace with no tags",
			req:  &ateapi.ListTagsRequest{Atespace: "empty-atespace"},
			want: nil,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if diff := cmp.Diff(tt.want, list(tt.req)); diff != "" {
				t.Errorf("ListTags mismatch (-want +got):\n%s", diff)
			}
		})
	}

	_, err := svc.ListTags(ctx, &ateapi.ListTagsRequest{Options: &ateapi.ListOptions{PageToken: "not-a-token"}})
	if code := apierror.Code(err); code != codes.InvalidArgument {
		t.Errorf("ListTags(bad page_token) error = %v (code %v), want code InvalidArgument", err, code)
	}
}

func TestUpdateTag(t *testing.T) {
	tests := []struct {
		name     string
		stored   *ateapi.Tag
		req      *ateapi.Tag
		want     *ateapi.Tag
		wantCode codes.Code
	}{
		{
			name:   "publishes an atespace-scoped tag",
			stored: &ateapi.Tag{Scope: ateapi.TagScope_TAG_SCOPE_ATESPACE},
			req:    &ateapi.Tag{Scope: ateapi.TagScope_TAG_SCOPE_PUBLISHED},
			want:   &ateapi.Tag{Scope: ateapi.TagScope_TAG_SCOPE_PUBLISHED},
		},
		{
			name:   "unchanged metadata labels are kept",
			stored: &ateapi.Tag{Scope: ateapi.TagScope_TAG_SCOPE_ATESPACE, Metadata: &ateapi.ResourceMetadata{Labels: map[string]string{"team": "payments"}}},
			req:    &ateapi.Tag{Scope: ateapi.TagScope_TAG_SCOPE_PUBLISHED, Metadata: &ateapi.ResourceMetadata{Labels: map[string]string{"team": "payments"}}},
			want:   &ateapi.Tag{Scope: ateapi.TagScope_TAG_SCOPE_PUBLISHED, Metadata: &ateapi.ResourceMetadata{Labels: map[string]string{"team": "payments"}}},
		},
		{
			name:     "changed metadata labels are rejected",
			stored:   &ateapi.Tag{Scope: ateapi.TagScope_TAG_SCOPE_ATESPACE, Metadata: &ateapi.ResourceMetadata{Labels: map[string]string{"team": "payments"}}},
			req:      &ateapi.Tag{Scope: ateapi.TagScope_TAG_SCOPE_PUBLISHED, Metadata: &ateapi.ResourceMetadata{Labels: map[string]string{"team": "other"}}},
			wantCode: codes.InvalidArgument,
		},
		{
			name:     "omitted metadata labels are rejected",
			stored:   &ateapi.Tag{Scope: ateapi.TagScope_TAG_SCOPE_ATESPACE, Metadata: &ateapi.ResourceMetadata{Labels: map[string]string{"team": "payments"}}},
			req:      &ateapi.Tag{Scope: ateapi.TagScope_TAG_SCOPE_PUBLISHED},
			wantCode: codes.InvalidArgument,
		},
		{
			name:   "unpublishes a published tag",
			stored: &ateapi.Tag{Scope: ateapi.TagScope_TAG_SCOPE_PUBLISHED},
			req:    &ateapi.Tag{Scope: ateapi.TagScope_TAG_SCOPE_ATESPACE},
			want:   &ateapi.Tag{Scope: ateapi.TagScope_TAG_SCOPE_ATESPACE},
		},
		{
			// scope is the only field a client owns: a request rewriting
			// server-owned fields is applied as a scope change alone.
			name:   "server-owned fields in the request are ignored",
			stored: &ateapi.Tag{Scope: ateapi.TagScope_TAG_SCOPE_ATESPACE},
			req: &ateapi.Tag{
				Scope: ateapi.TagScope_TAG_SCOPE_PUBLISHED,
				Status: &ateapi.TagStatus{
					Snapshot:         newDurableSnapshot(1, ateapi.SnapshotOwner_SNAPSHOT_OWNER_TAG, ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_VOLUMES, "", "elsewhere", "gs://attacker/elsewhere", ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED),
					ActorTemplateUid: "other-template-uid",
				},
			},
			want: &ateapi.Tag{Scope: ateapi.TagScope_TAG_SCOPE_PUBLISHED},
		},
		{
			// A tag never moves between snapshots, so it never moves between
			// sources either.
			name:   "repointing source_actor is rejected",
			stored: &ateapi.Tag{Scope: ateapi.TagScope_TAG_SCOPE_ATESPACE},
			req: &ateapi.Tag{
				Scope:       ateapi.TagScope_TAG_SCOPE_PUBLISHED,
				SourceActor: &ateapi.ObjectRef{Atespace: testAtespace, Name: "someone-elses-actor"},
			},
			wantCode: codes.InvalidArgument,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.stored.Metadata = &ateapi.ResourceMetadata{Atespace: testAtespace, Name: "tag1", Labels: tt.stored.GetMetadata().GetLabels()}
			svc, stored := rpcServiceWithTag(t, tt.stored)

			labels := tt.req.GetMetadata().GetLabels()
			tt.req.Metadata = proto.CloneOf(stored.GetMetadata())
			tt.req.Metadata.Labels = labels
			// source_actor is immutable, so an ordinary update echoes back the
			// one it read; only the case that repoints it names its own.
			if tt.req.GetSourceActor() == nil {
				tt.req.SourceActor = stored.GetSourceActor()
			}

			updated, err := svc.UpdateTag(context.Background(), &ateapi.UpdateTagRequest{Tag: tt.req})

			if tt.wantCode != codes.OK {
				if code := apierror.Code(err); code != tt.wantCode {
					t.Errorf("UpdateTag error = %v (code %v), want code %v", err, code, tt.wantCode)
				}
				return
			}
			if err != nil {
				t.Fatalf("UpdateTag failed: %v", err)
			}

			tt.want.Metadata = &ateapi.ResourceMetadata{Atespace: testAtespace, Name: "tag1", Version: 2, Labels: tt.want.GetMetadata().GetLabels()}
			tt.want.Status, tt.want.SourceActor = stored.GetStatus(), stored.GetSourceActor()
			if diff := cmp.Diff(tt.want, updated, protocmp.Transform(), ignoreUID, ignoreTimestamps); diff != "" {
				t.Errorf("UpdateTag response mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

// TestUpdateTag_BlindWrite checks that an update naming neither a
// uid nor a version is rejected. The schema does not require them — the store
// does, because a caller that read nothing has nothing to lose a race with.
func TestUpdateTag_BlindWrite(t *testing.T) {
	svc, stored := rpcServiceWithTag(t, &ateapi.Tag{
		Metadata: &ateapi.ResourceMetadata{Atespace: testAtespace, Name: "tag1"},
		Scope:    ateapi.TagScope_TAG_SCOPE_ATESPACE,
	})

	stored.Metadata.Uid, stored.Metadata.Version = "", 0
	stored.Scope = ateapi.TagScope_TAG_SCOPE_PUBLISHED
	_, err := svc.UpdateTag(context.Background(), &ateapi.UpdateTagRequest{Tag: stored})
	if code := apierror.Code(err); code != codes.InvalidArgument {
		t.Errorf("UpdateTag error = %v (code %v), want code InvalidArgument", err, code)
	}
}

// TestUpdateTag_UnsetScopeDoesNotUnpublish checks that an update
// leaving scope unset is rejected.
func TestUpdateTag_UnsetScopeDoesNotUnpublish(t *testing.T) {
	ctx := context.Background()
	svc, stored := rpcServiceWithTag(t, &ateapi.Tag{
		Metadata: &ateapi.ResourceMetadata{Atespace: testAtespace, Name: "tag1"},
		Scope:    ateapi.TagScope_TAG_SCOPE_PUBLISHED,
	})

	// The guards are the ones the client read, so the rejection can only come
	// from the unset scope.
	stored.Scope = ateapi.TagScope_TAG_SCOPE_UNSPECIFIED
	_, err := svc.UpdateTag(ctx, &ateapi.UpdateTagRequest{
		Tag: stored,
	})
	if code := apierror.Code(err); code != codes.InvalidArgument {
		t.Errorf("UpdateTag error = %v (code %v), want code InvalidArgument", err, code)
	}

	current, err := svc.impl.GetTag(ctx, resources.TagRef{Atespace: testAtespace, Name: "tag1"})
	if err != nil {
		t.Fatalf("GetTag: %v", err)
	}
	if got, want := current.GetScope(), ateapi.TagScope_TAG_SCOPE_PUBLISHED; got != want {
		t.Errorf("stored scope = %v, want %v: the rejected update must not have unpublished the tag", got, want)
	}
	if got, want := current.GetMetadata().GetVersion(), stored.GetMetadata().GetVersion(); got != want {
		t.Errorf("stored version = %d, want %d: the rejected update must not have written", got, want)
	}
}

// newTestSuspendedActor creates a suspended actor holding an external snapshot.
func newTestSuspendedActor(t *testing.T, ctx context.Context, st store.Interface, atespace, name string) *ateapi.Actor {
	t.Helper()
	actor := storetest.MustCreateActor(t, ctx, st, &ateapi.Actor{
		Metadata:      &ateapi.ResourceMetadata{Atespace: atespace, Name: name},
		ActorTemplate: &ateapi.ObjectRef{Atespace: "default", Name: "template-1"},
		Status:        &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_SUSPENDED},
	})
	// The snapshot sits under the actor's own prefix, which is keyed on the UID
	// the store assigns, so it can only be recorded once the row exists.
	uri, err := resources.NewActorSnapshotURI(testStorageLocation, atespace, actor.GetMetadata().GetUid(), name)
	if err != nil {
		t.Fatalf("NewActorSnapshotURI: %v", err)
	}
	return mustUpdateActorStatus(t, ctx, st, actor, func(status *ateapi.ActorStatus) {
		status.LastAssignedGeneration = 1
		status.Snapshots = []*ateapi.Snapshot{
			newDurableSnapshot(1, ateapi.SnapshotOwner_SNAPSHOT_OWNER_ACTOR, ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY, "", uri.Name(), uri.String(), ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED),
		}
	})
}

// newTestTag builds a finished tag of actor: the shape
// CreateTag leaves behind, pointing at the tag's own copy of the
// actor's external snapshot rather than at the actor's.
func newTestTag(t *testing.T, name string, actor *ateapi.Actor) *ateapi.Tag {
	t.Helper()
	atespace := actor.GetMetadata().GetAtespace()
	uri, err := resources.NewTagSnapshotURI(testStorageLocation, atespace, name)
	if err != nil {
		t.Fatalf("NewTagSnapshotURI: %v", err)
	}
	actorSnap := findLatestDurableSnapshot(actor.GetStatus(), ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED)
	return &ateapi.Tag{
		Metadata:    &ateapi.ResourceMetadata{Atespace: atespace, Name: name},
		Scope:       ateapi.TagScope_TAG_SCOPE_ATESPACE,
		SourceActor: resources.ActorRefFromActor(actor).ToObjectRef(),
		Status: &ateapi.TagStatus{
			Snapshot: newDurableSnapshot(1, ateapi.SnapshotOwner_SNAPSHOT_OWNER_TAG, actorSnap.GetFidelity(), actorSnap.GetActorTemplateUid(), uri.Name(), uri.String(), ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED),
		},
	}
}

// newPendingTestTag builds the tag a create leaves behind when it dies between
// reserving the name and finishing the copy: the row names the prefix it was
// writing into as PENDING.
func newPendingTestTag(t *testing.T, name string, actor *ateapi.Actor) *ateapi.Tag {
	t.Helper()
	tag := newTestTag(t, name, actor)
	tag.Status.Snapshot.DurableSnapshot.State = ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_PENDING
	return tag
}

// rpcServiceWithTag seeds a suspended actor and a tag over its
// external snapshot in a PostgreSQL-backed store, and returns an RPCService
// over it.
func rpcServiceWithTag(t *testing.T, tag *ateapi.Tag) (*RPCService, *ateapi.Tag) {
	t.Helper()
	ctx := context.Background()
	persistence, cleanup := storetest.SetupTestStore(t)
	t.Cleanup(cleanup)

	atespace, name := tag.GetMetadata().GetAtespace(), tag.GetMetadata().GetName()
	actor := newTestSuspendedActor(t, ctx, persistence, atespace, "actor-"+name)
	seeded := newTestTag(t, name, actor)
	seeded.Scope = tag.GetScope()
	seeded.Metadata.Labels = tag.GetMetadata().GetLabels()
	created := storetest.MustCreateTag(t, ctx, persistence, seeded)
	return &RPCService{gates: testGates, impl: newServiceImpl(persistence, nil, testGates)}, created
}

// TestUpdateTag_DeleteRecreateRace checks that an update is not
// applied if a tag was deleted and re-created during the update operation.
func TestUpdateTag_DeleteRecreateRace(t *testing.T) {
	ctx := context.Background()
	persistence, cleanup := storetest.SetupTestStore(t)
	t.Cleanup(cleanup)
	actorOne := newTestSuspendedActor(t, ctx, persistence, testAtespace, "actor-1")
	actorTwo := newTestSuspendedActor(t, ctx, persistence, testAtespace, "actor-2")

	const tagName = "before-upgrade"
	// Tag A: what the client reads, and what its uid precondition names.
	// Freshly created, so it sits at version 1.
	originalTag := storetest.MustCreateTag(t, ctx, persistence, newTestTag(t, tagName, actorOne))

	// A concurrent client deletes A and re-tags the same atespace/name as a
	// brand new tag B, pointed at another snapshot.
	var recreatedTag *ateapi.Tag
	racing := &conflictInjectingStore{
		Interface: persistence,
		inject: func() {
			tagRef := resources.TagRef{Atespace: testAtespace, Name: tagName}
			if _, err := persistence.MarkTagForDeletion(ctx, tagRef, store.Precondition{}, nil); err != nil {
				t.Fatalf("Racing writer: MarkTagForDeletion: %v", err)
			}
			if _, err := persistence.DeleteTag(ctx, tagRef, store.Precondition{}); err != nil {
				t.Fatalf("Racing writer: DeleteTag: %v", err)
			}
			recreatedTag = storetest.MustCreateTag(t, ctx, persistence, newTestTag(t, tagName, actorTwo))
		},
	}
	svc := &RPCService{gates: testGates, impl: newServiceImpl(racing, nil, testGates)}

	// The client asserts "only update the tag with uid A". Its version guard is
	// satisfied by B as well, because re-tagging resets the version to 1: the
	// uid is the only thing that can tell the two lifecycles apart.
	originalTag.Scope = ateapi.TagScope_TAG_SCOPE_PUBLISHED
	_, err := svc.UpdateTag(ctx, &ateapi.UpdateTagRequest{
		Tag: originalTag,
	})
	if code := apierror.Code(err); code != codes.Aborted {
		t.Errorf("UpdateTag error = %v (code %v), want code Aborted: the tag holding uid %s was deleted mid-update",
			err, code, originalTag.GetMetadata().GetUid())
	}

	storedTag, err := persistence.GetTag(ctx, resources.TagRef{Atespace: testAtespace, Name: tagName})
	if err != nil {
		t.Fatalf("GetTag: %v", err)
	}
	// The stored record must still be tag B as its creator left it. Any of A's
	// state showing up here is the clobber.
	if diff := cmp.Diff(recreatedTag, storedTag, protocmp.Transform()); diff != "" {
		t.Errorf("Update meant for the deleted tag was applied to the recreated one (-recreated +stored):\n%s", diff)
	}
}

// TestUpdateTag_ConcurrentUpdate checks that a write landing in
// the handler's read-modify-write window is reported as Aborted rather than
// absorbed. Every update guards on a version, so there is no unguarded update left
// for the server to resolve on the client's behalf.
func TestUpdateTag_ConcurrentUpdate(t *testing.T) {
	ctx := context.Background()
	persistence, cleanup := storetest.SetupTestStore(t)
	t.Cleanup(cleanup)
	actor := newTestSuspendedActor(t, ctx, persistence, testAtespace, "actor-1")

	const tagName = "before-upgrade"
	originalTag := storetest.MustCreateTag(t, ctx, persistence, newTestTag(t, tagName, actor))

	// A concurrent client moves the tag past the version the caller could have
	// observed, in the window the handler used to leave open between its own
	// read and the store's WATCH.
	racing := &conflictInjectingStore{
		Interface: persistence,
		inject: func() {
			if _, err := persistence.UpdateTag(ctx, resources.TagRef{Atespace: testAtespace, Name: tagName}, store.PreconditionFrom(originalTag), func(toUpdate *ateapi.Tag) error {
				toUpdate.Scope = ateapi.TagScope_TAG_SCOPE_ATESPACE
				return nil
			}); err != nil {
				t.Fatalf("Racing writer: UpdateTag: %v", err)
			}
		},
	}
	svc := &RPCService{gates: testGates, impl: newServiceImpl(racing, nil, testGates)}

	originalTag.Scope = ateapi.TagScope_TAG_SCOPE_PUBLISHED
	_, err := svc.UpdateTag(ctx, &ateapi.UpdateTagRequest{
		Tag: originalTag,
	})
	if code := apierror.Code(err); code != codes.Aborted {
		t.Errorf("UpdateTag error = %v (code %v), want code Aborted: the guarded version moved under the update", err, code)
	}

	storedTag, err := persistence.GetTag(ctx, resources.TagRef{Atespace: testAtespace, Name: tagName})
	if err != nil {
		t.Fatalf("Failed to GetTag(%s/%s): %v", testAtespace, tagName, err)
	}
	// Only the concurrent writer's version bump landed: the rejected update
	// wrote nothing.
	if got, want := storedTag.GetMetadata().GetVersion(), originalTag.GetMetadata().GetVersion()+1; got != want {
		t.Errorf("stored version = %d, want %d", got, want)
	}
	if got, want := storedTag.GetScope(), ateapi.TagScope_TAG_SCOPE_ATESPACE; got != want {
		t.Errorf("Stored scope = %v, want %v: the rejected update was applied anyway", got, want)
	}
}

// TestUpdateTag_PendingTag verifies a tag whose create never
// finished cannot be published: it names a copy that may be partial, so it must
// not become usable until the create completes.
func TestUpdateTag_PendingTag(t *testing.T) {
	ctx := context.Background()
	persistence, cleanup := storetest.SetupTestStore(t)
	t.Cleanup(cleanup)
	svc := &RPCService{gates: testGates, impl: newServiceImpl(persistence, nil, testGates)}

	actor := newTestSuspendedActor(t, ctx, persistence, testAtespace, "actor-1")
	tag := storetest.MustCreateTag(t, ctx, persistence, newPendingTestTag(t, "v1", actor))

	tag.Scope = ateapi.TagScope_TAG_SCOPE_PUBLISHED
	_, err := svc.UpdateTag(ctx, &ateapi.UpdateTagRequest{Tag: tag})
	if code := apierror.Code(err); code != codes.FailedPrecondition {
		t.Fatalf("UpdateTag error = %v (code %v), want code FailedPrecondition", err, code)
	}

	stored, err := persistence.GetTag(ctx, resources.TagRefFromTag(tag))
	if err != nil {
		t.Fatalf("GetTag: %v", err)
	}
	if got, want := stored.GetScope(), ateapi.TagScope_TAG_SCOPE_ATESPACE; got != want {
		t.Errorf("stored scope = %v, want %v: the rejected update published a pending tag", got, want)
	}
}

// TestUpdateTagStatus checks that ServiceImpl lets a write complete a pending
// tag's snapshot, and rejects writes that repoint it.
func TestUpdateTagStatus(t *testing.T) {
	ctx := context.Background()
	persistence, cleanup := storetest.SetupTestStore(t)
	t.Cleanup(cleanup)
	impl := newServiceImpl(persistence, nil, testGates)

	actor := newTestSuspendedActor(t, ctx, persistence, testAtespace, "actor-1")
	tag := storetest.MustCreateTag(t, ctx, persistence, newPendingTestTag(t, "v1", actor))
	ref := resources.TagRefFromTag(tag)
	repoint := func(toUpdate *ateapi.Tag) error {
		toUpdate.Status.Snapshot.DurableSnapshot.Object.SnapshotUri += "-elsewhere"
		return nil
	}

	if _, err := impl.UpdateTag(ctx, ref, store.PreconditionFrom(tag), repoint); apierror.Code(err) != codes.InvalidArgument {
		t.Errorf("UpdateTag repointing the snapshot: error = %v, want code InvalidArgument", err)
	}
	if _, err := impl.MarkTagForDeletion(ctx, ref, store.Precondition{UID: tag.GetMetadata().GetUid(), Version: tag.GetMetadata().GetVersion()}, repoint); apierror.Code(err) != codes.InvalidArgument {
		t.Errorf("MarkTagForDeletion repointing the snapshot: error = %v, want code InvalidArgument", err)
	}
	if _, err := impl.UpdateTag(ctx, ref, store.PreconditionFrom(tag), func(toUpdate *ateapi.Tag) error {
		toUpdate.Status.Snapshot.DurableSnapshot.State = ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED
		return nil
	}); err != nil {
		t.Errorf("UpdateTag completing the snapshot failed: %v", err)
	}
}

// TestDeleteTag_GoldenTag checks that DeleteTag refuses the golden tag a live
// ActorTemplate records, or the finished one it is about to record, and
// deletes every other tag.
func TestDeleteTag_GoldenTag(t *testing.T) {
	const missingTemplateUID = "00000000-0000-4000-8000-000000000000"
	tests := []struct {
		name string
		// tagName and tagTemplateUID default to the template's UID.
		tagName        string
		tagTemplateUID string
		// fromUserActor takes the tag from an ordinary actor of the template,
		// not its golden actor.
		fromUserActor     bool
		pending           bool
		recorded          bool
		templateFailed    bool
		deleteTemplate    bool
		markedForDeletion bool
		// duringDelete changes the tag after DeleteTag checks it and before
		// the workflow marks it for deletion.
		duringDelete func(t *testing.T, ctx context.Context, persistence store.Interface, tag *ateapi.Tag)
		wantCode     codes.Code
	}{
		{name: "golden tag the template records", recorded: true, wantCode: codes.FailedPrecondition},
		{name: "finished golden tag the template has not recorded yet", wantCode: codes.FailedPrecondition},
		{name: "unfinished golden tag", pending: true, wantCode: codes.OK},
		{name: "golden tag finished during the delete", pending: true, duringDelete: finishTag, wantCode: codes.Aborted},
		{name: "golden tag of a template whose golden failed", templateFailed: true, wantCode: codes.OK},
		{name: "golden tag whose delete failed partway", recorded: true, markedForDeletion: true, wantCode: codes.OK},
		{name: "golden tag of a template being deleted", recorded: true, deleteTemplate: true, wantCode: codes.OK},
		{name: "golden tag of a missing template", tagName: missingTemplateUID, tagTemplateUID: missingTemplateUID, wantCode: codes.OK},
		{name: "user tag named after the template", fromUserActor: true, wantCode: codes.OK},
		{name: "user tag named after the template after its golden failed", fromUserActor: true, templateFailed: true, wantCode: codes.OK},
		{name: "user tag replaced by the golden tag during the delete", fromUserActor: true, duringDelete: replaceWithGoldenTag, wantCode: codes.Aborted},
		{name: "ordinary tag taken under the template", tagName: "v1", fromUserActor: true, wantCode: codes.OK},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			persistence := newTestPersistence(t)
			template := seedSubstrateTemplate(t, ctx, persistence, "tmpl")
			templateUID := template.GetMetadata().GetUid()
			tagName, tagTemplateUID := tt.tagName, tt.tagTemplateUID
			if tagName == "" {
				tagName = templateUID
			}
			if tagTemplateUID == "" {
				tagTemplateUID = templateUID
			}
			actor := newTestSuspendedActor(t, ctx, persistence, "team-a", "actor-1")
			seeded := newTestTag(t, tagName, actor)
			if tt.pending {
				seeded = newPendingTestTag(t, tagName, actor)
			}
			if !tt.fromUserActor {
				seeded.SourceActor = &ateapi.ObjectRef{Atespace: "team-a", Name: tagTemplateUID}
			}
			seeded.Status.ActorTemplateUid = tagTemplateUID
			tag := storetest.MustCreateTag(t, ctx, persistence, seeded)
			tagRef := resources.TagRefFromTag(tag)

			if tt.recorded || tt.templateFailed {
				templateRef := resources.ActorTemplateRefFromActorTemplate(template)
				if _, err := persistence.UpdateActorTemplate(ctx, templateRef, store.PreconditionFrom(template), func(dbTemplate *ateapi.ActorTemplate) error {
					dbTemplate.Status = &ateapi.ActorTemplateStatus{GoldenSnapshotStatus: &ateapi.GoldenSnapshotStatus{}}
					if tt.recorded {
						dbTemplate.Status.GoldenSnapshotStatus.GoldenTag = tagRef.ToObjectRef()
					}
					if tt.templateFailed {
						dbTemplate.Status.GoldenSnapshotStatus.ErrorMessage = "golden tag belongs to another actor or template"
					}
					return nil
				}); err != nil {
					t.Fatalf("UpdateActorTemplate: %v", err)
				}
			}
			if tt.deleteTemplate {
				if _, err := persistence.MarkActorTemplateForDeletion(ctx, resources.ActorTemplateRefFromActorTemplate(template), store.Precondition{}, nil); err != nil {
					t.Fatalf("MarkActorTemplateForDeletion: %v", err)
				}
			}
			if tt.markedForDeletion {
				if _, err := persistence.MarkTagForDeletion(ctx, tagRef, store.Precondition{}, nil); err != nil {
					t.Fatalf("MarkTagForDeletion: %v", err)
				}
			}

			w, _ := newFinalizeWorkflow(persistence)
			if tt.duringDelete != nil {
				w.store = &beforeMarkTagStore{Interface: persistence, before: func() {
					tt.duringDelete(t, ctx, persistence, tag)
				}}
			}
			s := &RPCService{gates: testGates, impl: newServiceImpl(persistence, nil, testGates), actorWorkflow: w}
			_, err := s.DeleteTag(ctx, &ateapi.DeleteTagRequest{Tag: tagRef.ToObjectRef()})
			if code := apierror.Code(err); code != tt.wantCode {
				t.Fatalf("DeleteTag = %v (code %v), want code %v", err, code, tt.wantCode)
			}
			_, err = persistence.GetTag(ctx, tagRef)
			if tt.wantCode == codes.OK {
				if !errors.Is(err, store.ErrNotFound) {
					t.Errorf("GetTag after DeleteTag = %v, want ErrNotFound", err)
				}
			} else if err != nil {
				t.Errorf("GetTag after a refused DeleteTag = %v, want the tag kept", err)
			}
		})
	}
}

// finishTag completes the copy of a pending tag.
func finishTag(t *testing.T, ctx context.Context, persistence store.Interface, tag *ateapi.Tag) {
	t.Helper()
	if _, err := persistence.UpdateTag(ctx, resources.TagRefFromTag(tag), store.PreconditionFrom(tag), func(toUpdate *ateapi.Tag) error {
		toUpdate.Status.Snapshot.DurableSnapshot.State = ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED
		return nil
	}); err != nil {
		t.Errorf("finishing the tag: %v", err)
	}
}

// replaceWithGoldenTag deletes tag and creates, under its name, a finished copy
// of the golden actor of the template the tag was taken under.
func replaceWithGoldenTag(t *testing.T, ctx context.Context, persistence store.Interface, tag *ateapi.Tag) {
	t.Helper()
	tagRef := resources.TagRefFromTag(tag)
	if _, err := persistence.MarkTagForDeletion(ctx, tagRef, store.Precondition{}, nil); err != nil {
		t.Errorf("MarkTagForDeletion: %v", err)
		return
	}
	if _, err := persistence.DeleteTag(ctx, tagRef, store.Precondition{}); err != nil {
		t.Errorf("DeleteTag: %v", err)
		return
	}
	golden := proto.CloneOf(tag)
	golden.Metadata = &ateapi.ResourceMetadata{Atespace: tagRef.Atespace, Name: tagRef.Name}
	golden.SourceActor = &ateapi.ObjectRef{Atespace: tagRef.Atespace, Name: tag.GetStatus().GetActorTemplateUid()}
	storetest.MustCreateTag(t, ctx, persistence, golden)
}

// beforeMarkTagStore calls before ahead of the first MarkTagForDeletion.
type beforeMarkTagStore struct {
	store.Interface
	once   sync.Once
	before func()
}

func (b *beforeMarkTagStore) MarkTagForDeletion(ctx context.Context, tagRef resources.TagRef, precondition store.Precondition, mutate func(*ateapi.Tag) error) (*ateapi.Tag, error) {
	b.once.Do(b.before)
	return b.Interface.MarkTagForDeletion(ctx, tagRef, precondition, mutate)
}
