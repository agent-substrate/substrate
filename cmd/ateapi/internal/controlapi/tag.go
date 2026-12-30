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
	"log/slog"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/apivalidation"
	"go.ate.dev/substrate/cmd/ateapi/internal/defaults"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/preview"
	"go.ate.dev/substrate/internal/resources"
	"google.golang.org/protobuf/proto"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

// CreateTag tags the external snapshot a suspended Actor holds, giving the
// tag its own copy of that snapshot so the Actor being suspended
// again or deleted cannot collect it. The work is a workflow because it spans
// two transactions around an object copy; see TagActorSnapshot.
func (s *RPCService) CreateTag(ctx context.Context, req *ateapi.CreateTagRequest) (*ateapi.Tag, error) {
	// First scrub any fields that users are not allowed to set, then fill the
	// defaults so validation sees the final resource state.
	inTag := req.Tag
	if inTag != nil { // otherwise validation will flag it
		scrubResourceMetadataForCreate(inTag.Metadata)
		inTag.Status = nil
		defaults.Apply(inTag)
	}

	if errs := apivalidation.ValidateCreateTagRequest(ctx, s.gates, req); len(errs) > 0 {
		return nil, resources.ToAPIError(errs)
	}
	actorRef := resources.ActorRefFromObjectRef(req.GetTag().GetSourceActor())
	setSpanActorRefAttributes(ctx, actorRef)

	tag, err := s.actorWorkflow.TagActorSnapshot(ctx, req.GetTag(), req.GetExternalVolumes())
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, apierror.FailedPrecondition("Actor %s not found", actorRef).WithCause(err)
		}
		return nil, err
	}
	return tag, nil
}

func (s *ServiceImpl) CreateTag(ctx context.Context, tag *ateapi.Tag) (*ateapi.Tag, error) {
	// TODO: implement this
	return s.store.CreateTag(ctx, tag)
}

func (s *RPCService) GetTag(ctx context.Context, req *ateapi.GetTagRequest) (*ateapi.Tag, error) {
	if errs := apivalidation.ValidateGetTagRequest(ctx, s.gates, req); len(errs) > 0 {
		return nil, resources.ToAPIError(errs)
	}
	tagRef := resources.TagRefFromObjectRef(req.GetTag())
	tag, err := s.impl.GetTag(ctx, tagRef)
	if errors.Is(err, store.ErrNotFound) {
		return nil, apierror.NotFound("Tag %s not found", tagRef).WithCause(err)
	}
	if err != nil {
		return nil, fmt.Errorf("while getting tag: %w", err)
	}
	refreshed, err := refreshTagVolumeSnapshots(ctx, s, s.impl, tag)
	if err != nil {
		slog.WarnContext(ctx, "Could not refresh tag volume snapshot readiness", slog.String("tag", tagRef.String()), slog.Any("error", err))
	} else if refreshed != nil {
		tag = refreshed
	}
	return tag, nil
}

func (s *ServiceImpl) GetTag(ctx context.Context, tagRef resources.TagRef) (*ateapi.Tag, error) {
	// TODO: implement this
	return s.store.GetTag(ctx, tagRef)
}

func (s *RPCService) ListTags(ctx context.Context, req *ateapi.ListTagsRequest) (*ateapi.ListTagsResponse, error) {
	if errs := apivalidation.ValidateListTagsRequest(ctx, s.gates, req); len(errs) > 0 {
		return nil, resources.ToAPIError(errs)
	}
	page, err := s.impl.ListTags(ctx, req.GetAtespace(), toStoreListOptions(req.GetOptions()))
	if err != nil {
		return nil, mapListError(fmt.Errorf("while listing tags: %w", err))
	}
	return &ateapi.ListTagsResponse{Tags: page.Items, NextPageToken: page.NextPageToken}, nil
}

func (s *ServiceImpl) ListTags(ctx context.Context, atespace string, opts store.ListOptions) (store.ListResponse[*ateapi.Tag], error) {
	// TODO: implement this
	return s.store.ListTags(ctx, atespace, opts)
}

// errTagPending and errTagDeleting are what the update's mutate closure
// returns when the stored tag's create never finished or its delete has
// started, so the caller can tell them apart from a store failure and answer
// FAILED_PRECONDITION.
var (
	errTagPending  = errors.New("tag is still being created")
	errTagDeleting = errors.New("tag is being deleted")
)

func (s *RPCService) UpdateTag(ctx context.Context, req *ateapi.UpdateTagRequest) (*ateapi.Tag, error) {
	// First scrub any fields that users are not allowed to set.
	inTag := req.Tag
	if inTag != nil { // otherwise validation will flag it
		scrubResourceMetadataForUpdate(inTag.Metadata)
		inTag.Status = nil
	}

	if errs := apivalidation.ValidateUpdateTagRequest(ctx, s.gates, req); len(errs) > 0 {
		return nil, resources.ToAPIError(errs)
	}
	in := req.GetTag()
	tagRef := resources.TagRefFromTag(in)

	storedTag, err := s.impl.UpdateTag(ctx, tagRef, store.PreconditionFrom(in), func(toUpdate *ateapi.Tag) error {
		if toUpdate.GetMetadata().GetDeleteTime() != nil {
			return errTagDeleting
		}
		// A tag whose create never finished names a partial copy. Publishing it
		// — or changing its scope at all — would hand out content that is still
		// being written, or may never be.
		if tagDurableSnapshotURI(toUpdate, ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED) == "" {
			return errTagPending
		}
		// Metadata and status are server-owned fields.
		metadata, tagStatus := toUpdate.GetMetadata(), toUpdate.GetStatus()
		// Whole-object replace: clear first, so a field the client left unset is
		// cleared rather than kept from the stored tag. Merge cannot smuggle in
		// unknown fields because the interceptor rejected them outside status
		// and in.Status is nil. A source the client did not echo back is caught
		// by the immutability check the impl runs on the merged tag: a tag never
		// moves between snapshots, so it never moves between sources either.
		proto.Reset(toUpdate)
		proto.Merge(toUpdate, in)
		// Restore the server-owned fields, discarding whatever the request
		// carried in them.
		toUpdate.Metadata, toUpdate.Status = metadata, tagStatus
		defaults.Apply(toUpdate)
		return nil
	})
	if err != nil {
		if errors.Is(err, errTagPending) {
			return nil, apierror.FailedPrecondition("Tag %s/%s is still being created", tagRef.Atespace, tagRef.Name).WithCause(err)
		}
		if errors.Is(err, errTagDeleting) {
			return nil, apierror.FailedPrecondition("Tag %s/%s is being deleted", tagRef.Atespace, tagRef.Name).WithCause(err)
		}
		if errors.Is(err, store.ErrVersionConflict) {
			return nil, apierror.Aborted("concurrent update conflict, please retry").WithCause(err)
		}
		if errors.Is(err, store.ErrUIDConflict) {
			return nil, apierror.Aborted("Tag %s/%s not found with uid %s", tagRef.Atespace, tagRef.Name, in.GetMetadata().GetUid()).WithCause(err)
		}
		if errors.Is(err, store.ErrNotFound) {
			return nil, apierror.NotFound("Tag %s/%s not found", tagRef.Atespace, tagRef.Name).WithCause(err)
		}
		if errors.Is(err, store.ErrPreconditionRequired) {
			return nil, apierror.InvalidArgument("while updating tag %s/%s: %v", tagRef.Atespace, tagRef.Name, err)
		}
		return nil, fmt.Errorf("while updating tag: %w", err)
	}
	return storedTag, nil
}

func (s *ServiceImpl) UpdateTag(ctx context.Context, tagRef resources.TagRef, precondition store.Precondition, mutate func(toUpdate *ateapi.Tag) error) (*ateapi.Tag, error) {
	return s.store.UpdateTag(ctx, tagRef, precondition, validatedTagMutation(ctx, s.gates, mutate))
}

// validatedTagMutation wraps mutate so the Tag it writes is validated as an
// update of the stored Tag. RPCService.UpdateTag merges the client's tag into
// the stored one, and its request validation cannot compare the two, so a
// failure here is an API error.
func validatedTagMutation(ctx context.Context, gates *preview.Gates, mutate func(*ateapi.Tag) error) func(*ateapi.Tag) error {
	return func(toUpdate *ateapi.Tag) error {
		oldVal := proto.CloneOf(toUpdate)
		if mutate != nil {
			if err := mutate(toUpdate); err != nil {
				return err
			}
		}
		if errs := apivalidation.ValidateTagUpdate(ctx, gates, field.NewPath("tag"), toUpdate, oldVal); len(errs) > 0 {
			return resources.ToAPIError(errs)
		}
		return nil
	}
}

// DeleteTag removes the tag and collects the external snapshot it owns.
func (s *RPCService) DeleteTag(ctx context.Context, req *ateapi.DeleteTagRequest) (*ateapi.Tag, error) {
	if errs := apivalidation.ValidateDeleteTagRequest(ctx, s.gates, req); len(errs) > 0 {
		return nil, resources.ToAPIError(errs)
	}
	tagRef := resources.TagRefFromObjectRef(req.GetTag())
	tag, err := s.impl.GetTag(ctx, tagRef)
	if errors.Is(err, store.ErrNotFound) {
		return nil, apierror.NotFound("Tag %s not found", tagRef).WithCause(err)
	}
	if err != nil {
		return nil, fmt.Errorf("while getting tag: %w", err)
	}
	if err := s.checkNotLiveGoldenTag(ctx, tag); err != nil {
		return nil, err
	}
	precondition := toPreconditions(req.GetOptions())
	// The check read the tag before ActorWorkflow.DeleteTag takes the tag
	// lease. Pin the tag it read where the caller set no guard, so a tag that
	// changes in between, such as a golden tag finishing or replacing it,
	// fails the delete with Aborted.
	if precondition.UID == "" {
		precondition.UID = tag.GetMetadata().GetUid()
	}
	if precondition.Version == 0 {
		precondition.Version = tag.GetMetadata().GetVersion()
	}
	return s.actorWorkflow.DeleteTag(ctx, tagRef, precondition)
}

// checkNotLiveGoldenTag refuses to delete a live ActorTemplate's golden tag:
// the tag the template records, which CreateActor without a sourceTag starts
// from, or a finished golden tag the template controller is about to record.
// The controller records that tag without checking that it still exists, and
// does not build a new golden once it has recorded one, so deleting either
// would break CreateActor for the template until it is recreated.
//
// Every other tag may be deleted: one the template doesn't use, an unfinished
// golden tag (the controller deletes one itself before it retries the copy),
// the golden tag of a template whose golden failed, and one already marked for
// deletion, which CreateActor rejects, so that a delete that failed partway
// can finish. DeleteActorTemplate removes the golden tag through
// ActorWorkflow.DeleteTag, not this RPC.
func (s *RPCService) checkNotLiveGoldenTag(ctx context.Context, tag *ateapi.Tag) error {
	// A golden tag is named after the template it was captured under, so no
	// other tag needs the template lookup.
	templateUID := tag.GetStatus().GetActorTemplateUid()
	if templateUID == "" || tag.GetMetadata().GetName() != templateUID || tag.GetMetadata().GetDeleteTime() != nil {
		return nil
	}
	tagRef := resources.TagRefFromTag(tag)
	tmpl, err := s.findActorTemplateByUID(ctx, tagRef.Atespace, templateUID)
	if err != nil {
		return err
	}
	if tmpl == nil || tmpl.GetMetadata().GetDeleteTime() != nil {
		return nil
	}
	golden := tmpl.GetStatus().GetGoldenSnapshotStatus()
	if recorded := golden.GetGoldenTag(); recorded != nil {
		if resources.TagRefFromObjectRef(recorded) != tagRef {
			return nil
		}
	} else if golden.GetErrorMessage() != "" || !isFinishedGoldenTag(tag, tmpl) {
		return nil
	}
	return apierror.FailedPrecondition("Tag %s is the golden snapshot of ActorTemplate %s; delete the ActorTemplate to remove it", tagRef, resources.ActorTemplateRefFromActorTemplate(tmpl))
}

// isFinishedGoldenTag reports whether tag is a finished copy of tmpl's golden
// actor, which the template controller records as tmpl's golden tag.
func isFinishedGoldenTag(tag *ateapi.Tag, tmpl *ateapi.ActorTemplate) bool {
	goldenActor := resources.ActorRef{Atespace: tmpl.GetMetadata().GetAtespace(), Name: tmpl.GetMetadata().GetUid()}
	return resources.ActorRefFromObjectRef(tag.GetSourceActor()) == goldenActor &&
		tagDurableSnapshotURI(tag, ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED) != ""
}

// findActorTemplateByUID returns the ActorTemplate in atespace with the given
// UID, or nil if there is none.
func (s *RPCService) findActorTemplateByUID(ctx context.Context, atespace, uid string) (*ateapi.ActorTemplate, error) {
	opts := store.ListOptions{}
	for {
		page, err := s.impl.ListActorTemplates(ctx, atespace, opts)
		if err != nil {
			return nil, fmt.Errorf("while listing actor templates: %w", err)
		}
		for _, tmpl := range page.Items {
			if tmpl.GetMetadata().GetUid() == uid {
				return tmpl, nil
			}
		}
		if page.NextPageToken == "" {
			return nil, nil
		}
		opts.PageToken = page.NextPageToken
	}
}

func (s *ServiceImpl) MarkTagForDeletion(ctx context.Context, tagRef resources.TagRef, precondition store.Precondition, mutate func(*ateapi.Tag) error) (*ateapi.Tag, error) {
	return s.store.MarkTagForDeletion(ctx, tagRef, precondition, validatedTagMutation(ctx, s.gates, mutate))
}

func (s *ServiceImpl) DeleteTag(ctx context.Context, tagRef resources.TagRef, precondition store.Precondition) (*ateapi.Tag, error) {
	// TODO: implement this
	return s.store.DeleteTag(ctx, tagRef, precondition)
}
