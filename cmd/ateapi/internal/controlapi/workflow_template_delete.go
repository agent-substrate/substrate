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
	"cmp"
	"context"
	"errors"
	"fmt"
	"time"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/preview"
	"go.ate.dev/substrate/internal/resources"
	"google.golang.org/grpc/codes"
)

// DeleteActorTemplate executes the workflow to delete an ActorTemplate. The
// golden actor and tag go first and the row last, so a failed attempt leaves
// the row for a retry to rediscover them by.
func (w *ActorWorkflow) DeleteActorTemplate(ctx context.Context, templateRef resources.ActorTemplateRef, precondition store.Precondition) (*ateapi.ActorTemplate, error) {
	ctx = preview.ContextWithOptIn(ctx)
	precondition, err := w.templateDeletePrecondition(ctx, templateRef, precondition)
	if err != nil {
		return nil, err
	}
	callCtx := ctx // acquireLease returns a nil ctx on error.
	// Serializes against the reconciler, which creates the golden actor and
	// tag under the same lease.
	ctx, lease, err := acquireLease(ctx, w.store, templateLeaseKey(templateRef), "ActorTemplate "+templateRef.String())
	if err != nil {
		// Another operation holding the lease doesn't block the delete.
		var marked *ateapi.ActorTemplate
		ctx, lease, marked, err = w.waitForTemplateDeleteLease(callCtx, templateRef, precondition, err)
		if err != nil {
			return nil, err
		}
		// The mark already checked the request's precondition and bumped
		// the version; keep only the uid, so a recreated template is safe.
		precondition = store.Precondition{UID: marked.GetMetadata().GetUid()}
	}
	defer lease.Close()

	tmpl, err := w.ensureTemplateMarkedForDeletion(ctx, templateRef, precondition)
	if err != nil {
		return nil, err
	}

	// Both are named after the template's UID, in the template's atespace.
	goldenName := tmpl.GetMetadata().GetUid()
	if err := w.ensureGoldenActorDeleted(ctx, resources.ActorRef{Atespace: templateRef.Atespace, Name: goldenName}); err != nil {
		return nil, err
	}
	if err := w.ensureGoldenTagDeleted(ctx, resources.TagRef{Atespace: templateRef.Atespace, Name: goldenName}); err != nil {
		return nil, err
	}
	return w.finalizeTemplateDeleted(ctx, tmpl)
}

// ensureTemplateMarkedForDeletion sets the template's delete_time, checking
// precondition, and returns the stored copy. Skips when a previous attempt
// already marked the template.
func (w *ActorWorkflow) ensureTemplateMarkedForDeletion(ctx context.Context, templateRef resources.ActorTemplateRef, precondition store.Precondition) (_ *ateapi.ActorTemplate, err error) {
	ctx, done := stepSpan(ctx, "MarkTemplateForDeletion")
	defer func() { err = done(err) }()

	var alreadyDeleting *ateapi.ActorTemplate
	marked, err := w.store.MarkActorTemplateForDeletion(ctx, templateRef, precondition, func(toUpdate *ateapi.ActorTemplate) error {
		if toUpdate.GetMetadata().GetDeleteTime() != nil {
			alreadyDeleting = toUpdate
			return errAlreadyMarked
		}
		return nil
	})
	if errors.Is(err, errAlreadyMarked) {
		markSkipped(ctx, "template already marked for deletion")
		return alreadyDeleting, nil
	}
	if err != nil {
		if errors.Is(err, store.ErrUIDConflict) {
			return nil, apierror.Aborted("ActorTemplate %s does not have uid %s", templateRef, precondition.UID).WithCause(err)
		}
		if errors.Is(err, store.ErrVersionConflict) {
			return nil, apierror.Aborted("concurrent update conflict, please retry").WithCause(err)
		}
		if errors.Is(err, store.ErrNotFound) {
			return nil, apierror.NotFound("ActorTemplate %s not found", templateRef).WithCause(err)
		}
		return nil, fmt.Errorf("while marking actor template %s for deletion: %w", templateRef, err)
	}
	return marked, nil
}

// ensureGoldenActorDeleted removes the template's golden actor, whatever state
// it is in. Absent is the ordinary case for a template whose golden snapshot
// never finished.
func (w *ActorWorkflow) ensureGoldenActorDeleted(ctx context.Context, goldenRef resources.ActorRef) (err error) {
	ctx, done := stepSpan(ctx, "DeleteGoldenActor")
	defer func() { err = done(err) }()

	if _, err := w.DeleteActor(ctx, goldenRef, store.Precondition{}); err != nil {
		if apierror.Code(err) == codes.NotFound {
			markSkipped(ctx, "golden actor already deleted")
			return nil
		}
		return fmt.Errorf("while deleting golden actor: %w", err)
	}
	return nil
}

// ensureGoldenTagDeleted removes the template's golden tag and the snapshot it
// holds.
func (w *ActorWorkflow) ensureGoldenTagDeleted(ctx context.Context, goldenTagRef resources.TagRef) (err error) {
	ctx, done := stepSpan(ctx, "DeleteGoldenTag")
	defer func() { err = done(err) }()

	if _, err := w.DeleteTag(ctx, goldenTagRef, store.Precondition{}); err != nil {
		if apierror.Code(err) == codes.NotFound {
			markSkipped(ctx, "golden tag already deleted")
			return nil
		}
		return fmt.Errorf("while deleting golden tag: %w", err)
	}
	return nil
}

// finalizeTemplateDeleted removes the template from the store and returns the
// deleted record.
func (w *ActorWorkflow) finalizeTemplateDeleted(ctx context.Context, tmpl *ateapi.ActorTemplate) (_ *ateapi.ActorTemplate, err error) {
	ctx, done := stepSpan(ctx, "FinalizeTemplateDeleted")
	defer func() { err = done(err) }()

	templateRef := resources.ActorTemplateRefFromActorTemplate(tmpl)
	precondition := store.Precondition{UID: tmpl.GetMetadata().GetUid()}
	deleted, err := w.store.DeleteActorTemplate(ctx, templateRef, precondition)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, apierror.NotFound("ActorTemplate %s not found", templateRef).WithCause(err)
		}
		if errors.Is(err, store.ErrUIDConflict) {
			return nil, apierror.Aborted("ActorTemplate %s does not have uid %s", templateRef, precondition.UID).WithCause(err)
		}
		if errors.Is(err, store.ErrVersionConflict) {
			return nil, apierror.Aborted("concurrent update conflict, please retry").WithCause(err)
		}
		return nil, fmt.Errorf("while deleting actor template from DB: %w", err)
	}
	return deleted, nil
}

const (
	// defaultTemplateDeleteLeaseWait bounds how long DeleteActorTemplate
	// waits for another operation to release the template's lease.
	defaultTemplateDeleteLeaseWait = 90 * time.Second
	// defaultTemplateDeleteLeasePoll is the wait between two tries of the
	// lease.
	defaultTemplateDeleteLeasePoll = 2 * time.Second
)

// templateLeaseKey names the lease that serializes the golden snapshot
// build and the delete of an ActorTemplate.
func templateLeaseKey(templateRef resources.ActorTemplateRef) string {
	return "lease:actortemplate:" + templateRef.Atespace + ":" + templateRef.Name
}

// templateDeletePrecondition returns the precondition the delete checks. A
// template that an earlier delete already marked has a newer version than
// the caller read, so a retry that names its uid (or none) checks the uid
// only.
func (w *ActorWorkflow) templateDeletePrecondition(ctx context.Context, templateRef resources.ActorTemplateRef, precondition store.Precondition) (store.Precondition, error) {
	if precondition.Version == 0 {
		return precondition, nil
	}
	current, err := w.store.GetActorTemplate(ctx, templateRef)
	if errors.Is(err, store.ErrNotFound) {
		return precondition, nil
	}
	if err != nil {
		return precondition, fmt.Errorf("while getting actor template %s: %w", templateRef, err)
	}
	uid := current.GetMetadata().GetUid()
	if current.GetMetadata().GetDeleteTime() == nil || (precondition.UID != "" && precondition.UID != uid) {
		return precondition, nil
	}
	return store.Precondition{UID: uid}, nil
}

// waitForTemplateDeleteLease handles a delete whose first try of the
// template's lease failed with leaseErr. If another operation holds the lease,
// it marks the template for deletion, so reconcileOne starts no new golden
// attempt, then waits for the lease. MarkActorTemplateForDeletion is one
// conditional write, and the rest of the delete runs under the lease. It
// returns the marked template, whose version the mark bumped.
func (w *ActorWorkflow) waitForTemplateDeleteLease(ctx context.Context, templateRef resources.ActorTemplateRef, precondition store.Precondition, leaseErr error) (context.Context, *store.Lease, *ateapi.ActorTemplate, error) {
	if apierror.Code(leaseErr) != codes.Aborted {
		return nil, nil, nil, leaseErr
	}
	marked, err := w.ensureTemplateMarkedForDeletion(ctx, templateRef, precondition)
	if err != nil {
		return nil, nil, nil, err
	}
	key := templateLeaseKey(templateRef)
	poll := cmp.Or(w.templateDeleteLeasePoll, defaultTemplateDeleteLeasePoll)
	deadline := time.Now().Add(cmp.Or(w.templateDeleteLeaseWait, defaultTemplateDeleteLeaseWait))
	timer := time.NewTimer(poll)
	defer timer.Stop()
	for {
		lease, err := w.store.AcquireLease(ctx, key)
		if err == nil {
			return lease.Context(), lease, marked, nil
		}
		if !errors.Is(err, store.ErrLeaseConflict) {
			return nil, nil, nil, err
		}
		if time.Now().After(deadline) {
			return nil, nil, nil, apierror.Aborted("ActorTemplate %s is marked for deletion, but a golden snapshot attempt still holds it; retry shortly", templateRef).WithCause(err)
		}
		timer.Reset(poll)
		select {
		case <-ctx.Done():
			return nil, nil, nil, apierror.Aborted("ActorTemplate %s is marked for deletion; retry to finish deleting it", templateRef).WithCause(ctx.Err())
		case <-timer.C:
		}
	}
}
