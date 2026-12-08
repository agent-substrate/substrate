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
	"slices"
	"time"

	"github.com/google/uuid"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/scheduling"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/ateattr"
	"go.ate.dev/substrate/internal/hardware"
	"go.ate.dev/substrate/internal/preview"
	"go.ate.dev/substrate/internal/proto/ateletpb"
	"go.ate.dev/substrate/internal/resources"
	"go.ate.dev/substrate/internal/volume"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/wait"
)

// restoreTelemetry labels the restore operation for the resume lifecycle
// metric. WireFidelity describes the restore requested, not the stored
// snapshot's scope: a MEMORY snapshot restored under a replaced template goes
// out as data.
type restoreTelemetry struct {
	SnapshotKind string
	WireFidelity string
}

// ResumeActor executes the workflow to resume a suspended actor. Idempotent:
// a re-entered workflow fast-forwards past the steps a previous attempt
// completed, deriving progress from the persisted actor alone.
// Fails with ABORTED if the actor does not match precondition.
func (w *ActorWorkflow) ResumeActor(ctx context.Context, actorRef resources.ActorRef, precondition store.Precondition) (_ *ateapi.Actor, resumed bool, err error) {
	ctx = preview.ContextWithOptIn(ctx)
	start := time.Now()
	var actor *ateapi.Actor
	var actorTemplate *ateapi.ActorTemplate
	var tele restoreTelemetry
	var wasRunning bool

	// Recorded before the lease so lease contention still counts as an attempt.
	// Clean already-running no-ops are skipped: the router resumes per routed
	// request, and recording those would sample at router QPS and bury
	// cold-resume latency.
	defer func() {
		if err == nil && wasRunning {
			return
		}
		w.instruments.recordLifecycleOp(ctx, ateattr.OperationResume, start, err,
			lifecycleOpAttrs(actor, tele.SnapshotKind, tele.WireFidelity)...)
	}()

	// Routed requests call ResumeActor even when the actor is already running,
	// crashed, or deleting. Read before taking the distributed lease so those
	// checks do not upsert and delete a PostgreSQL lease row. Transitional
	// states (SUSPENDING, REVERTING) still acquire the lease so callers
	// contending with an in-flight suspend or revert receive retryable Aborted
	// instead of FailedPrecondition; every remaining state is re-checked under
	// the lease below.
	// actor stays nil until the guards match, so a refused call does not label
	// its metric with another actor's template and pool.
	observed, err := w.store.GetActor(ctx, actorRef)
	if err != nil {
		return nil, false, err
	}
	if err = checkActorPreconditions(actorRef, precondition, observed); err != nil {
		return nil, false, err
	}
	actor = observed
	switch state := actor.GetStatus().GetState(); state {
	case ateapi.ActorState_ACTOR_STATE_RUNNING:
		wasRunning = true
		return actor, false, nil
	case ateapi.ActorState_ACTOR_STATE_CRASHED, ateapi.ActorState_ACTOR_STATE_DELETING:
		return nil, false, apierror.FailedPrecondition("Actor %s cannot be resumed from %v", actorRef, state)
	}

	leaseCtx, lease, err := w.acquireActorLease(ctx, actorRef)
	if err != nil {
		return nil, false, err
	}
	defer lease.Close()

	actor, actorTemplate, err = w.loadActorForResume(leaseCtx, actorRef, precondition)
	if err != nil {
		return nil, false, err
	}
	switch state := actor.GetStatus().GetState(); state {
	case ateapi.ActorState_ACTOR_STATE_RUNNING:
		wasRunning = true
		return actor, false, nil
	case ateapi.ActorState_ACTOR_STATE_SUSPENDED, ateapi.ActorState_ACTOR_STATE_RESUMING:
	default:
		return nil, false, apierror.FailedPrecondition("Actor %s cannot be resumed from %v", actorRef, state)
	}
	var created *ateapi.Actor
	var volumes []actorVolume
	if created, volumes, err = w.ensureVolumesCreated(leaseCtx, actorRef, actor, actorTemplate); err != nil {
		return nil, false, err
	}
	actor = created
	var worker *ateapi.Worker
	var assigned *ateapi.Actor
	assigned, worker, err = w.ensureWorkerAssigned(leaseCtx, actorRef, actor, actorTemplate, precondition)
	if err != nil {
		return nil, false, err
	}
	actor = assigned
	volumePublishContexts, err := w.ensureVolumesAttached(leaseCtx, actor, volumes, worker, actorTemplate)
	if err != nil {
		return nil, false, err
	}
	var workerEpoch int64
	var activationUID string
	if tele, workerEpoch, activationUID, err = w.ensureAteletRestored(leaseCtx, actorRef, actor, actorTemplate, volumes, volumePublishContexts); err != nil {
		return nil, false, err
	}
	var running *ateapi.Actor
	if running, err = w.finalizeRunning(leaseCtx, actorRef, workerEpoch, activationUID); err != nil {
		return nil, false, err
	}
	actor = running
	return actor, true, nil
}

// loadActorForResume fetches the current actor record, checks it against
// precondition, and fetches its template when the actor is SUSPENDED or
// RESUMING.
func (w *ActorWorkflow) loadActorForResume(ctx context.Context, actorRef resources.ActorRef, precondition store.Precondition) (_ *ateapi.Actor, _ *ateapi.ActorTemplate, err error) {
	ctx, done := stepSpan(ctx, "LoadActorForResume")
	defer func() { err = done(err) }()

	actor, err := w.store.GetActor(ctx, actorRef)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, nil, apierror.NotFound("Actor %s not found", actorRef).WithCause(err)
		}
		return nil, nil, fmt.Errorf("while getting actor from DB: %w", err)
	}
	if err := checkActorPreconditions(actorRef, precondition, actor); err != nil {
		return nil, nil, err
	}

	// Only SUSPENDED and RESUMING actors have a restore to prepare for.
	// Short-circuit all other states to avoid an unnecessary template read.
	switch actor.GetStatus().GetState() {
	case ateapi.ActorState_ACTOR_STATE_SUSPENDED, ateapi.ActorState_ACTOR_STATE_RESUMING:
	default:
		return actor, nil, nil
	}

	actorTemplate, err := resolveActorTemplate(ctx, w.store, actor)
	if err != nil {
		return nil, nil, err
	}
	return actor, actorTemplate, nil
}

// checkSnapshotUpload fails with DataLoss when snapshotToResume records no
// upload. A local restore also names the snapshot's upload.
func checkSnapshotUpload(actorRef resources.ActorRef, actor *ateapi.Actor) error {
	if snap := snapshotToResume(actor.GetStatus()); snap != nil && snap.GetDurableSnapshot() == nil {
		return apierror.DataLoss("Actor %s snapshot %s records no upload", actorRef, snap.GetUuid())
	}
	return nil
}

// templateReplaced reports whether snap was captured under a different
// ActorTemplate than tmpl. An unstamped snapshot is treated as matching.
func templateReplaced(snap *ateapi.Snapshot, tmpl *ateapi.ActorTemplate) bool {
	capturedUnder := snap.GetActorTemplateUid()
	return capturedUnder != "" && capturedUnder != tmpl.GetMetadata().GetUid()
}

// snapshotSharing is what a restore declares about a snapshot with the
// given owner. A tag's snapshot is immutable once published and read by
// every actor created from it, so atelet may serve its files from the
// node-local cache; the actor's own is replaced by its next suspend, so
// never, and so is one whose owner is not recorded.
func snapshotSharing(owner ateapi.SnapshotOwner) ateletpb.SnapshotSharing {
	if owner == ateapi.SnapshotOwner_SNAPSHOT_OWNER_TAG {
		return ateletpb.SnapshotSharing_SNAPSHOT_SHARING_SHARED
	}
	return ateletpb.SnapshotSharing_SNAPSHOT_SHARING_PRIVATE
}

// ensureVolumesCreated provisions the actor's external volumes that are not
// provisioned yet and returns the stored actor with its volumes. An actor
// being deleted gets no new volumes.
//
// Each volume gets an ExternalVolume, which the actor references before the
// volume is created, and the created volume is then recorded on it. So a
// volume the actor does not reference has no storage.
func (w *ActorWorkflow) ensureVolumesCreated(ctx context.Context, actorRef resources.ActorRef, actor *ateapi.Actor, actorTemplate *ateapi.ActorTemplate) (_ *ateapi.Actor, _ []actorVolume, err error) {
	ctx, done := stepSpan(ctx, "CreateVolumes")
	defer func() { err = done(err) }()

	volumes, err := resolveActorVolumes(ctx, w.store, actor)
	if err != nil {
		return nil, nil, err
	}
	if !slices.ContainsFunc(volumes, func(vol actorVolume) bool { return vol.csi == nil }) {
		markSkipped(ctx, "no volumes awaiting creation")
		return actor, volumes, nil
	}
	if st := actor.GetStatus().GetState(); st == ateapi.ActorState_ACTOR_STATE_DELETING {
		return nil, nil, apierror.FailedPrecondition("cannot create volumes for Actor %s in state %s", actorRef, st)
	}

	unrecorded := slices.ContainsFunc(actor.GetStatus().GetExternalVolumes(), func(vol *ateapi.ActorExternalVolume) bool {
		return vol.GetExternalVolume() == nil
	})
	if unrecorded {
		recorded, err := recordActorVolumes(ctx, w.store, actor)
		if err != nil {
			return nil, nil, err
		}
		precondition := store.PreconditionFrom(actor)
		stored, err := w.store.UpdateActor(ctx, actorRef, precondition, func(toUpdate *ateapi.Actor) error {
			toUpdate.Status.ExternalVolumes = recorded
			return nil
		})
		if err != nil {
			// The actor is read again because the store behind the workflow
			// maps the write's errors, so they do not say whether the actor
			// is gone.
			current, getErr := w.store.GetActor(ctx, actorRef)
			if errors.Is(getErr, store.ErrNotFound) || (getErr == nil && current.GetMetadata().GetUid() != actor.GetMetadata().GetUid()) {
				// The actor was deleted since it was read, which takes losing
				// its lease. Nothing would delete the records just created
				// for it, and they would block DeleteAtespace.
				//
				// TODO(#1637): this is best effort. A crash before it still
				// leaves the records. Revisit once an ExternalVolume is tied
				// to its actor in the store.
				deleteUnprovisionedRecords(ctx, w.store, actor)
			}
			return nil, nil, fmt.Errorf("while updating actor volumes: %w", actorWriteError(actorRef, precondition.UID, err))
		}
		actor = stored
	}

	volumes, err = provisionActorVolumes(ctx, w.pluginRegistry, w.store, w.store, actor, actorTemplate)
	if err != nil {
		return nil, nil, err
	}
	return actor, volumes, nil
}

// ensureWorkerAssigned assigns a worker and leaves the actor RESUMING.
// Re-entry validates the recorded assignment before reuse.
// Version conflicts re-read the actor before retrying, unless the caller
// passed a version guard.
func (w *ActorWorkflow) ensureWorkerAssigned(ctx context.Context, actorRef resources.ActorRef, actor *ateapi.Actor, actorTemplate *ateapi.ActorTemplate, precondition store.Precondition) (_ *ateapi.Actor, _ *ateapi.Worker, err error) {
	ctx, done := stepSpan(ctx, "AssignWorker")
	defer func() { err = done(err) }()

	switch actor.GetStatus().GetState() {
	case ateapi.ActorState_ACTOR_STATE_RESUMING:
		worker, err := w.validateAssignedWorker(ctx, actorRef, actor, actorTemplate)
		if err != nil {
			return nil, nil, err
		}
		markSkipped(ctx, "actor already RESUMING with a valid worker assignment")
		return actor, worker, nil
	case ateapi.ActorState_ACTOR_STATE_SUSPENDED:
	default:
		return nil, nil, apierror.FailedPrecondition("AssignWorker prerequisite not met for Actor: %s (got: %v, want %s)", actorRef, actor.GetStatus().GetState(), ateapi.ActorState_ACTOR_STATE_SUSPENDED)
	}

	var assignedActor *ateapi.Actor
	var assignedWorker *ateapi.Worker
	// ctxErr marks the loop ending between attempts, where no attempt ran and
	// so none recorded.
	var ctxErr error
	// lastAttempt times only the last attempt that ran, excluding any node
	// detach, as every other record on the histogram does. The backoff can
	// sleep once more after the last attempt before it gives up, so the time
	// since that attempt began is too long. attempted is false if the context
	// ended before the first attempt.
	var lastAttempt time.Duration
	attempted := false
	err = wait.ExponentialBackoff(assignmentBackoff, func() (bool, error) {
		if err := ctx.Err(); err != nil {
			ctxErr = err
			return false, err
		}
		attemptStart := time.Now()
		attemptActor, attemptWorker, detachTime, attemptErr := w.assignWorkerAttempt(ctx, actorRef, actor, actorTemplate, precondition)
		lastAttempt = time.Since(attemptStart) - detachTime
		attempted = true
		if attemptErr == nil {
			assignedActor, assignedWorker = attemptActor, attemptWorker
			return true, nil
		}
		if errors.Is(attemptErr, store.ErrVersionConflict) || errors.Is(attemptErr, errWorkerFilledUp) {
			if attemptActor != nil {
				actor = attemptActor // retry with the refreshed actor
			}
			return false, nil
		}
		return false, attemptErr
	})
	// The retried attempts hid their own records, so the resume would leave no
	// trace on the histogram without one here.
	//
	// wait.Interrupted also matches a context error, which an attempt returns
	// when the context ends inside it; that attempt recorded itself. Only the
	// timeout of the backoff means that the retries ran out.
	exhausted := wait.Interrupted(err) && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded)
	if exhausted && ctx.Err() != nil {
		// The context ended in the sleep after the last attempt.
		ctxErr = ctx.Err()
		err = ctxErr
	}
	switch {
	case err == nil:
		return assignedActor, assignedWorker, nil
	case ctxErr != nil:
		if attempted {
			w.recordExhaustedAssignment(ctx, lastAttempt, actor, ctxErr)
		}
		return nil, nil, err
	case exhausted:
		err = apierror.Aborted("concurrent update conflict, please retry: %w", store.ErrVersionConflict)
		w.recordExhaustedAssignment(ctx, lastAttempt, actor, err)
		return nil, nil, err
	default:
		// assignWorkerAttempt recorded this outcome, or skipped it on a
		// precondition failure or a failed detach.
		return nil, nil, err
	}
}

// assignmentBackoff bounds the retries of an assignment attempt that loses a
// race for a worker. The delay reaches Cap after 5 attempts, which ends the
// retries before Steps runs out, so the loop takes about 0.5 to 1 s.
var assignmentBackoff = wait.Backoff{
	Steps:    12,
	Duration: 15 * time.Millisecond,
	Factor:   2.0,
	Jitter:   1.0,
	Cap:      250 * time.Millisecond,
}

// recordExhaustedAssignment writes the one record of an assignment loop that
// ended without assigning. No worker was assigned, so no pool is named.
func (w *ActorWorkflow) recordExhaustedAssignment(ctx context.Context, elapsed time.Duration, actor *ateapi.Actor, err error) {
	w.instruments.recordSchedulerAssignment(ctx, elapsed, ateattr.SchedulerOutcomeError, "", "", snapshotSandboxClass(actor), err)
}

// validateAssignedWorker checks a RESUMING actor's persisted assignment
// against the current worker record. It crashes an actor whose worker drained
// or is no longer eligible, since such an actor can never make progress on its
// own. A worker that is only unavailable is reported as UNAVAILABLE for the
// caller to retry. A worker that is gone, or no longer holds the actor, is
// reported as ABORTED: a writer that took over under a lease this resume lost
// has already moved the actor on.
func (w *ActorWorkflow) validateAssignedWorker(ctx context.Context, actorRef resources.ActorRef, actor *ateapi.Actor, actorTemplate *ateapi.ActorTemplate) (*ateapi.Worker, error) {
	workerName := actor.GetStatus().GetWorkerAssignment().GetWorker().GetName()
	worker, err := w.store.GetWorker(ctx, workerName)
	if errors.Is(err, store.ErrNotFound) {
		return nil, apierror.Aborted("worker %s of actor %s is gone", workerName, actorRef).WithCause(err)
	}
	if err != nil {
		return nil, fmt.Errorf("failed to get already assigned worker for actor %w", err)
	}
	if worker.GetStatus().GetState() == ateapi.WorkerState_WORKER_STATE_DRAINING {
		slog.InfoContext(ctx, "Assigned worker is draining; crashing actor",
			slog.String("actor", actorRef.String()),
			slog.String("worker", worker.GetWorkerNamespace()+"/"+worker.GetWorkerPod()))
		if cerr := crashActor(ctx, w.store, actorRef, ateattr.OperationResume, crashMessageWorkerDraining); cerr != nil {
			return nil, cerr
		}
		return nil, apierror.Aborted("actor %s crashed", actorRef.String())
	}
	// An unavailable worker may come back with its Actors intact. If its worker
	// process restarted instead, a retried resume restores this Actor on the
	// new process.
	if worker.GetStatus().GetState() == ateapi.WorkerState_WORKER_STATE_UNAVAILABLE {
		return nil, apierror.Unavailable("worker %s assigned to actor %s is unavailable", worker.GetMetadata().GetName(), actorRef)
	}
	if !scheduling.Registered(worker) {
		return nil, apierror.Unavailable("worker %s assigned to actor %s has not finished registering", worker.GetMetadata().GetName(), actorRef)
	}
	// The actor names a worker only while that worker holds its assignment,
	// so a missing assignment means a writer that took over after this resume
	// lost its lease has moved the actor since it was read. Restoring it then
	// would start a sandbox no worker assignment books, and crashing it would
	// crash whatever the actor is now.
	hosted, err := workerHostsActor(ctx, w.store, worker.GetMetadata().GetName(), actor.GetMetadata().GetUid())
	if err != nil {
		return nil, err
	}
	if !hosted {
		return nil, apierror.Aborted("actor %s has moved off worker %s since it was read", actorRef, worker.GetMetadata().GetName())
	}
	constraints := schedulingConstraints(actor, actorTemplate)
	if !w.scheduler.Applies(worker, constraints) {
		slog.ErrorContext(ctx, "crashing actor because previously assigned worker is not eligible anymore")
		// The crash releases the worker, e.g. one whose pool the actor's
		// worker_selector no longer matches after the failed attempt.
		if cerr := crashActor(ctx, w.store, actorRef, ateattr.OperationResume, crashMessageWorkerIneligible); cerr != nil {
			return nil, fmt.Errorf("while crashing actor: %w", cerr)
		}
		return nil, apierror.Aborted("actor %s crashed", actorRef)
	}
	return worker, nil
}

// schedulerRecordable excludes the two errors the assignment loop retries
// transparently. Counting a retried attempt would inflate the error rate and
// double-count the eventual success; ensureWorkerAssigned records a loop that
// never succeeds.
func schedulerRecordable(err error) bool {
	return !errors.Is(err, store.ErrVersionConflict) && !errors.Is(err, errWorkerFilledUp)
}

// assignWorkerAttempt makes one attempt at claiming a worker for the actor
// and persisting RESUMING with the assignment. On a version conflict it
// re-reads the actor: if the fresh copy can still be resumed the refreshed
// actor is returned along with the conflict so the caller retries with clean
// inputs; any other status aborts the resume. Under the caller's version guard
// the conflict aborts the resume instead.
//
// It also returns how long it spent detaching the actor from its node, which
// the records of the attempt leave out.
func (w *ActorWorkflow) assignWorkerAttempt(ctx context.Context, actorRef resources.ActorRef, actor *ateapi.Actor, actorTemplate *ateapi.ActorTemplate, precondition store.Precondition) (_ *ateapi.Actor, _ *ateapi.Worker, _ time.Duration, err error) {
	// Checked before a worker is claimed.
	if err := checkSnapshotUpload(actorRef, actor); err != nil {
		return nil, nil, 0, err
	}
	start := time.Now()
	outcome := ateattr.SchedulerOutcomeError
	poolNamespace := ""
	pool := ""
	class := ""
	record := true
	// detachTime is left out of the recorded duration, since it can include
	// atelet uploading the snapshot.
	var detachTime time.Duration
	defer func() {
		if record && schedulerRecordable(err) {
			w.instruments.recordSchedulerAssignment(ctx, time.Since(start)-detachTime, outcome, poolNamespace, pool, class, err)
		}
	}()

	constraints := schedulingConstraints(actor, actorTemplate)
	snapRuntime := constraints.SnapshotRuntime
	class = constraints.SandboxClass

	placement, err := w.scheduler.Schedule(ctx, constraints)
	if err != nil {
		if errors.Is(err, scheduling.ErrDoesNotFit) {
			return nil, nil, 0, apierror.FailedPrecondition("%w", errActorDoesNotFit).WithCause(err)
		}
		if errors.Is(err, scheduling.ErrNoCapacity) {
			outcome = ateattr.SchedulerOutcomeNoCapacity
			return nil, nil, 0, apierror.ResourceExhausted("%w", errNoWorkerRoom).WithCause(err)
		}
		return nil, nil, 0, err
	}
	assignedWorker := placement.Worker
	slog.InfoContext(ctx, "Picked worker", slog.Any("worker", assignedWorker.String()))

	if assignedWorker.GetNodeName() == "" {
		return nil, nil, 0, apierror.FailedPrecondition("worker %s has no node name", assignedWorker.GetMetadata().GetName())
	}

	// A pinned actor restores its local snapshot only on its node at MEMORY.
	// Any other pick restores from the upload, so the actor detaches first.
	if constraints.PreferredNode != "" && (assignedWorker.GetNodeName() != constraints.PreferredNode || placement.Fidelity < ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY) {
		detachStart := time.Now()
		next, err := w.detachFromNode(ctx, actorRef, actor, precondition)
		detachTime = time.Since(detachStart)
		if err != nil {
			record = false
			// On a version conflict, next is the newer actor to retry with.
			return next, nil, detachTime, err
		}
		actor = next
		if err := checkSnapshotUpload(actorRef, actor); err != nil {
			record = false
			return nil, nil, detachTime, err
		}
		constraints = schedulingConstraints(actor, actorTemplate)
		snapRuntime = constraints.SnapshotRuntime
	}

	assignment := &ateapi.ActorAssignment{
		Actor: &ateapi.ObjectRef{
			Atespace: actor.GetMetadata().GetAtespace(),
			Name:     actor.GetMetadata().GetName(),
		},
		ActorUid: actor.GetMetadata().GetUid(),
	}
	// Record what this claim books so release returns the same amount. It
	// includes the overhead the cached Worker reports, which admit checks
	// again under the row lock.
	assignment.Resources = placement.Booking

	// The candidate came from a watch-fed cache, so it may already be full or no
	// longer eligible. The store re-asks under the Worker's row lock, where the
	// answer holds until the bind commits, so nothing here needs a fresh read
	// and two claims for the last place cannot both be admitted.
	//
	// admit holds the bind to the tier Schedule picked the worker at. A worker
	// that lost the snapshot's runtime since the cache saw it fails admit, and
	// the retry schedules again.
	atPicked := constraints
	atPicked.MinFidelity = placement.Fidelity
	// The bind evaluates the fresh row; record the assignment from the same view.
	bound := assignedWorker
	admit := func(fresh *ateapi.Worker) error {
		if !w.scheduler.Applies(fresh, atPicked) || !w.scheduler.HasRoom(fresh, constraints) {
			return errWorkerFilledUp
		}
		// The Worker re-registered with a different overhead since the cache
		// saw it. Rare, and the retry reads the new one.
		if got, _ := scheduling.Booking(fresh, constraints); !proto.Equal(got, placement.Booking) {
			return errWorkerFilledUp
		}
		bound = fresh
		return nil
	}
	// The Actor is updated in the bind's transaction, so a bind whose Actor
	// changed since it was read fails the precondition and leaves no
	// assignment behind.
	storedActor, err := w.store.BindActorToWorker(ctx, assignedWorker.GetMetadata().GetName(), assignment, admit, actorRef, store.PreconditionFrom(actor), func(toUpdate *ateapi.Actor) error {
		newAssignment := workerAssignmentFrom(bound, snapRuntime)
		toUpdate.Status.State = ateapi.ActorState_ACTOR_STATE_RESUMING
		toUpdate.Status.WorkerAssignment = newAssignment
		toUpdate.Status.AssignedNode = newAssignment.GetNodeName()
		return nil
	})
	if err != nil {
		if errors.Is(err, store.ErrWorkerNotFound) {
			w.workerCache.Forget(assignedWorker.GetMetadata().GetName())
			// actor may have detached above, so the retry starts from it.
			return actor, nil, detachTime, fmt.Errorf("selected worker disappeared before claim: %w", store.ErrVersionConflict)
		}
		if errors.Is(err, store.ErrNotFound) {
			return nil, nil, detachTime, apierror.NotFound("Actor %s not found", actorRef).WithCause(err)
		}
		// errWorkerFilledUp leaves the cache alone: it reports no room for
		// this actor's size, or an overhead the cache hasn't seen yet, so
		// forgetting the worker would hide it from every smaller actor until
		// the next watch event or relist.
		if !errors.Is(err, store.ErrVersionConflict) {
			if errors.Is(err, store.ErrUIDConflict) {
				record = false
			}
			// On errWorkerFilledUp the retry starts from actor, which may
			// have detached above.
			return actor, nil, detachTime, actorWriteError(actorRef, actor.GetMetadata().GetUid(), err)
		}
		// The caller's version guard was checked against actor, so never retry
		// against a version written since.
		if precondition.Version != 0 {
			record = false
			return nil, nil, detachTime, apierror.Aborted("Actor %s changed during the resume, please retry", actorRef).WithCause(err)
		}
		// refresh the version of actor to avoid always failure in rest retries.
		fresh, gerr := w.store.GetActor(ctx, actorRef)
		if gerr != nil {
			slog.WarnContext(ctx, "Failed to refresh actor after assignment conflict", slog.Any("err", gerr))
			// actor may have detached above, so the retry starts from it.
			return actor, nil, detachTime, err
		}
		// The template and the caller's uid guard were checked against the
		// actor read under the lease, so never retry against a recreated one.
		if fresh.GetMetadata().GetUid() != actor.GetMetadata().GetUid() {
			record = false
			return nil, nil, detachTime, actorUIDConflictError(actorRef, actor.GetMetadata().GetUid(), store.ErrUIDConflict)
		}
		switch fresh.GetStatus().GetState() {
		case ateapi.ActorState_ACTOR_STATE_SUSPENDED:
			slog.InfoContext(ctx, "Retrying assignment due to actor version conflict", slog.Any("actor", actorRef))
			return fresh, nil, detachTime, err
		default:
			return nil, nil, detachTime, apierror.Aborted("actor %s is %s and can no longer be resumed", actorRef, fresh.GetStatus().GetState())
		}
	}
	poolNamespace = bound.GetWorkerNamespace()
	pool = bound.GetWorkerPool()
	class = hardware.SandboxClass(bound.GetStatus())
	outcome = ateattr.SchedulerOutcomeAssigned
	logActorStateChanged(ctx, storedActor, ateattr.OperationResume)
	return storedActor, bound, detachTime, nil
}

// errNoWorkerRoom reports that no worker has room for the Actor under its
// constraints.
var errNoWorkerRoom = errors.New("no worker has room for the actor")

// errActorDoesNotFit reports that the Actor would not fit any eligible worker
// even if that worker were empty. Retrying succeeds only once a larger worker
// is active.
var errActorDoesNotFit = errors.New("the actor is larger than every eligible worker")

// errWorkerFilledUp reports that the Worker the scheduler picked would not take
// the Actor once the store asked under its row lock. Retryable: the next
// attempt re-runs scheduling.
var errWorkerFilledUp = errors.New("picked worker no longer has room")

func workerAssignmentFrom(w *ateapi.Worker, snapRuntime hardware.Requirement) *ateapi.WorkerAssignment {
	return &ateapi.WorkerAssignment{
		Worker:          &ateapi.ObjectRef{Name: w.GetMetadata().GetName()},
		WorkerNamespace: w.GetWorkerNamespace(),
		WorkerPool:      w.GetWorkerPool(),
		WorkerPod:       w.GetWorkerPod(),
		WorkerPodUid:    w.GetWorkerPodUid(),
		WorkerPodIps:    slices.Clone(w.GetStatus().GetIps()),
		NodeName:        w.GetNodeName(),
		WorkerSpiffeId:  w.GetWorkerSpiffeId(),
		// The runtime the actor is started or restored under. Snapshots taken
		// during this assignment are stamped with it, so a worker that later
		// changes its default does not relabel state captured on the old one.
		SandboxRuntime: proto.CloneOf(snapRuntime.RuntimeFor(w.GetStatus())),
	}
}

// toAteletSandboxRuntime converts the control plane's ActorSandboxRuntime to
// atelet's, which it mirrors field for field.
func toAteletSandboxRuntime(in *ateapi.ActorSandboxRuntime) *ateletpb.ActorSandboxRuntime {
	if in == nil {
		return nil
	}
	out := &ateletpb.ActorSandboxRuntime{SandboxClass: in.GetSandboxClass()}
	if v := in.GetVersion(); v != nil {
		out.Version = &ateletpb.VersionedSandboxCompat{SchemaVersion: v.GetSchemaVersion()}
		for _, a := range v.GetAttributes() {
			out.Version.Attributes = append(out.Version.Attributes, &ateletpb.AttributeEntry{Key: a.GetKey(), Value: a.GetValue()})
		}
	}
	return out
}

func schedulingConstraints(actor *ateapi.Actor, tmpl *ateapi.ActorTemplate) scheduling.Constraints {
	snap := snapshotToResume(actor.GetStatus())
	// Only a SUSPENDED actor's node holds its local snapshot. A RESUMING
	// actor's is its worker's.
	var preferredNode string
	if actor.GetStatus().GetState() == ateapi.ActorState_ACTOR_STATE_SUSPENDED {
		preferredNode = actor.GetStatus().GetAssignedNode()
	}
	required := requiredSnapshotRuntime(snap, tmpl)
	c := scheduling.Constraints{
		SandboxClass:         snap.GetSandboxRuntime().GetSandboxClass(),
		SnapshotRuntime:      hardware.NewRequirement(required),
		MinFidelity:          ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY,
		RequiredCapabilities: scheduling.NewCapabilityRequirement(snap.GetCapabilities().GetRequired()),
		ActorSelector:        labels.SelectorFromSet(labels.Set(actor.GetWorkerSelector().GetMatchLabels())),
		PreferredNode:        preferredNode,
		Limits:               tmpl.GetResources().GetLimits(),
	}
	if canRelaxRuntime(actor, snap, required) {
		c.MinFidelity = ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS
	}
	if sel := tmpl.GetWorkerSelector(); sel != nil {
		c.TemplateSelector = labels.SelectorFromSet(labels.Set(sel.GetMatchLabels()))
	}
	return c
}

// snapshotToResume returns the snapshot ResumeActor restores from: the latest
// one that is local or has a completed durable copy (a tag borrowed at
// creation included), or nil when the actor has none and cold-boots.
func snapshotToResume(status *ateapi.ActorStatus) *ateapi.Snapshot {
	return latestSnapshot(status, func(s *ateapi.Snapshot) bool {
		return s.GetLocality() != "" || s.GetDurableSnapshot().GetState() == ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED
	})
}

// snapshotSandboxClass returns the sandbox class of snapshotToResume, or ""
// when the actor has none and cold-boots. Unlike requiredSnapshotRuntime it
// does not depend on fidelity: a worker of another class cannot read the
// snapshot's files even for a volumes-only restore.
func snapshotSandboxClass(actor *ateapi.Actor) string {
	return snapshotToResume(actor.GetStatus()).GetSandboxRuntime().GetSandboxClass()
}

// requiredSnapshotRuntime returns the ActorSandboxRuntime stamped on snap, the
// snapshotToResume, when the resume restores its memory state, or nil when it
// does not (cold boot, ROOTFS or VOLUMES fidelity, or replaced template).
func requiredSnapshotRuntime(snap *ateapi.Snapshot, tmpl *ateapi.ActorTemplate) *ateapi.ActorSandboxRuntime {
	if snap.GetFidelity() != ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY || templateReplaced(snap, tmpl) {
		return nil
	}
	return snap.GetSandboxRuntime()
}

// canRelaxRuntime reports whether scheduling may accept a worker that
// restores snap without its memory state.
func canRelaxRuntime(actor *ateapi.Actor, snap *ateapi.Snapshot, required *ateapi.ActorSandboxRuntime) bool {
	if required == nil {
		return false
	}
	status := actor.GetStatus()
	// A pinned actor restores at MEMORY on its node. It detaches before it
	// resumes on another node, and then restores from the upload.
	if status.GetState() == ateapi.ActorState_ACTOR_STATE_SUSPENDED && status.GetAssignedNode() != "" {
		return true
	}
	if snap.GetLocality() == "" {
		return true
	}
	// Its node was deleted, so it restores from its upload, as a durable
	// snapshot does.
	if localElsewhere(snap, status.GetAssignedNode()) {
		return true
	}
	return snap.GetDurableSnapshot().GetState() == ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED
}

// ensureVolumesAttached attaches the actor's mounted external volumes to the
// assigned worker's node and returns each driver's attachment metadata by
// volume name, for the Restore call that follows. Every volume must be
// provisioned; otherwise nothing is attached.
// Attachment is idempotent, so a re-entered workflow safely runs it again.
// TODO replace re-execution with a proper check on the volumes' attach state.
func (w *ActorWorkflow) ensureVolumesAttached(ctx context.Context, actor *ateapi.Actor, volumes []actorVolume, worker *ateapi.Worker, actorTemplate *ateapi.ActorTemplate) (_ map[string]map[string]string, err error) {
	ctx, done := stepSpan(ctx, "AttachVolumes")
	defer func() { err = done(err) }()

	if len(actor.GetStatus().GetExternalVolumes()) > 0 && !w.gates.IsEnabled(preview.GateExternalVolumes) {
		return nil, fmt.Errorf("external volumes are not supported unless the ExternalVolumes preview gate is enabled")
	}

	node := worker.GetNodeName()
	if node == "" {
		return nil, fmt.Errorf("assigned worker has no node name")
	}

	volumes = getMountedActorVolumes(ctx, volumes, actorTemplate)
	// Check every volume before attaching any, so a bad one cannot leave the
	// ones before it published.
	if err := checkVolumesAttachable(volumes); err != nil {
		return nil, err
	}
	volumePublishContexts := make(map[string]map[string]string)
	for _, vol := range volumes {
		slog.InfoContext(ctx, "Attaching volume to node", slog.String("volume_id", vol.csi.GetVolumeId()), slog.String("node", node))
		plugin, release, err := w.pluginRegistry.GetPlugin(ctx, vol.csi.GetDriverName())
		if err != nil {
			return nil, fmt.Errorf("failed to get volume plugin for %q: %w", vol.csi.GetDriverName(), err)
		}
		resp, err := callAttachVolume(ctx, plugin, release, volume.AttachVolumeRequest{
			VolumeID:     vol.csi.GetVolumeId(),
			Node:         node,
			MountOptions: vol.csi.GetMountOptions(),
		})
		if err != nil {
			return nil, fmt.Errorf("failed to attach volume %q to node %q: %w", vol.csi.GetVolumeId(), node, err)
		}
		if len(resp.PublishContext) > 0 {
			volumePublishContexts[vol.name] = resp.PublishContext
		}
	}
	return volumePublishContexts, nil
}

// checkVolumesAttachable returns FailedPrecondition unless every volume is
// provisioned.
func checkVolumesAttachable(volumes []actorVolume) error {
	for _, vol := range volumes {
		if vol.csi == nil {
			return apierror.FailedPrecondition("volume %q is not provisioned and cannot be attached", vol.name)
		}
	}
	return nil
}

// ensureAteletRestored brings the workload up on the assigned worker:
// restoring snapshotToResume, or cold-booting from the template spec when the
// actor has no snapshot. Each call starts a new activation, including when a
// workflow re-enters after losing the previous call's response.
func (w *ActorWorkflow) ensureAteletRestored(ctx context.Context, actorRef resources.ActorRef, actor *ateapi.Actor, actorTemplate *ateapi.ActorTemplate, volumes []actorVolume, volumePublishContexts map[string]map[string]string) (tele restoreTelemetry, workerEpoch int64, activationUID string, err error) {
	ctx, done := stepSpan(ctx, "CallAteletRestore")
	defer func() { err = done(err) }()

	// A re-entered resume skips assignWorkerAttempt, which checks this too.
	if err := checkSnapshotUpload(actorRef, actor); err != nil {
		return tele, 0, "", err
	}

	assignment := actor.GetStatus().GetWorkerAssignment()
	ateletConn, release, err := w.dialer.DialForAteletOnNode(assignment.GetNodeName())
	if err != nil {
		return tele, 0, "", err
	}
	defer release()
	client := ateletpb.NewAteletClient(ateletConn)

	workloadSpec, err := workloadSpecFromActorTemplate(actorTemplate, volumes, volumePublishContexts)
	if err != nil {
		return tele, 0, "", err
	}
	egressGateway := w.egressGateway()

	// The actor's declared limits ride the RPC down to the sandbox so it is sized
	// to the actor (replacing the worker-pod downward-API approach).
	actorResources := toAteletResources(actorTemplate.GetResources())

	snap := snapshotToResume(actor.GetStatus())

	// The assignment is what the next checkpoint is stamped from, so it is also
	// what decides how this restore runs.
	sandboxRuntime := toAteletSandboxRuntime(assignment.GetSandboxRuntime())
	activationUID = uuid.NewString()

	// New actor without any existing snapshots to restore from.
	if snap == nil {
		slog.InfoContext(ctx, "Actor has no snapshot; Booting from ActorTemplate spec")
		tele.SnapshotKind = ateattr.SnapshotKindBoot

		req := &ateletpb.RunRequest{
			ActivationUid:         activationUID,
			WorkerPodUid:          assignment.GetWorkerPodUid(),
			Atespace:              actor.GetMetadata().GetAtespace(),
			ActorName:             actor.GetMetadata().GetName(),
			ActorTemplateAtespace: actor.GetActorTemplate().GetAtespace(),
			ActorTemplateName:     actor.GetActorTemplate().GetName(),
			SandboxRuntime:        sandboxRuntime,
			Spec:                  workloadSpec,
			ActorUid:              actor.GetMetadata().Uid,
			EgressGateway:         egressGateway,
			Resources:             actorResources,
		}
		resp, err := client.Run(ctx, req)
		if err != nil {
			if ctx.Err() == nil && status.Code(err) == codes.ResourceExhausted {
				return tele, 0, "", w.releaseRefusedResume(ctx, actorRef, actor.GetMetadata().GetUid(), assignment, actorTemplate, "Run", err)
			}
			return tele, 0, "", handleAteletError(ctx, w.store, actorRef, ateattr.OperationResume, "Run", false, err)
		}
		return tele, resp.GetWorkerEpoch(), activationUID, nil
	}

	slog.InfoContext(ctx, "Actor has snapshot; Restoring from snapshot", slog.String("snapshot_uuid", snap.GetUuid()))
	tele.SnapshotKind = ateattr.SnapshotKindLatest
	if snap.GetLocality() != "" && snap.GetLocality() == assignment.GetNodeName() {
		tele.SnapshotKind = ateattr.SnapshotKindLocal
	}

	// Exclusive by construction: requiredSnapshotRuntime returns nil when the
	// template changed, so runtimeIncompatible is false when templateReplaced
	// is true.
	requiredRuntime := requiredSnapshotRuntime(snap, actorTemplate)
	runtimeIncompatible := requiredRuntime != nil && !hardware.Matches(assignment.GetSandboxRuntime(), requiredRuntime)

	fidelity := fidelityToAtelet(snap.GetFidelity())
	switch {
	case templateReplaced(snap, actorTemplate):
		fidelity = ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_VOLUMES
	case runtimeIncompatible:
		logRuntimeFallback(ctx, actorRef, assignment, requiredRuntime)
		fidelity = ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS
	}
	tele.WireFidelity = ateattr.SnapshotFidelityValue(fidelity)
	req := &ateletpb.RestoreRequest{
		ActivationUid:         activationUID,
		WorkerPodUid:          assignment.GetWorkerPodUid(),
		Atespace:              actor.GetMetadata().GetAtespace(),
		ActorName:             actor.GetMetadata().GetName(),
		ActorTemplateAtespace: actor.GetActorTemplate().GetAtespace(),
		ActorTemplateName:     actor.GetActorTemplate().GetName(),
		Spec:                  workloadSpec,
		Snapshot: &ateletpb.Snapshot{
			SnapshotUuid: snap.GetUuid(),
			Generation:   snap.GetGeneration(),
			Fidelity:     fidelity,
			// A local snapshot's upload is named even while PENDING: atelet
			// may have uploaded the snapshot and detached the actor before
			// its report of the upload lands. atelet reads it only when it
			// holds no usable local copy, and the manifest, uploaded last,
			// tells a complete upload from a partial one.
			Object: &ateletpb.ObjectStorage{
				SnapshotUri: snap.GetDurableSnapshot().GetObject().GetSnapshotUri(),
				Sharing:     snapshotSharing(snap.GetOwner()),
			},
		},
		SandboxRuntime: sandboxRuntime,
		ActorUid:       actor.GetMetadata().Uid,
		EgressGateway:  egressGateway,
		Resources:      actorResources,
	}
	resp, err := client.Restore(ctx, req)
	if err != nil {
		// The snapshot's node is gone, and atelet found no upload of it.
		if ctx.Err() == nil && status.Code(err) == codes.NotFound && localElsewhere(snap, assignment.GetNodeName()) {
			slog.LogAttrs(ctx, slog.LevelError, "Setting Actor to crashed due to Atelet error",
				append(ateattr.ActorRefLogAttrs(actorRef), slog.Any("err", err))...)
			message := fmt.Sprintf("%s: %s", crashMessageLocalSnapshotNodeGone, ateletCrashMessage("Restore", err))
			return tele, 0, "", crashActorAndFail(ctx, w.store, actorRef, ateattr.OperationResume, message)
		}
		if ctx.Err() == nil && status.Code(err) == codes.ResourceExhausted {
			return tele, 0, "", w.releaseRefusedResume(ctx, actorRef, actor.GetMetadata().GetUid(), assignment, actorTemplate, "Restore", err)
		}
		return tele, 0, "", handleAteletError(ctx, w.store, actorRef, ateattr.OperationResume, "Restore", false, err)
	}
	return tele, resp.GetWorkerEpoch(), activationUID, nil
}

// releaseRefusedResume handles an atelet rpc that failed with
// ResourceExhausted because the worker had no room to start the workload. It
// detaches the actor's volumes, then commits SUSPENDED and releases the worker
// in one write, so the actor is not crashed and a later resume can schedule it
// again. The actor stays on its node only if its latest local snapshot is
// there, as it was before the resume bound it. It returns ResourceExhausted,
// which the caller retries later, or the error of the detach or the write,
// which leaves the actor RESUMING for a retried resume to finish.
func (w *ActorWorkflow) releaseRefusedResume(ctx context.Context, actorRef resources.ActorRef, actorUID string, assignment *ateapi.WorkerAssignment, actorTemplate *ateapi.ActorTemplate, rpc string, refusal error) (err error) {
	ctx, done := stepSpan(ctx, "ReleaseRefusedResume")
	defer func() { err = done(err) }()

	latestActor, err := w.store.GetActor(ctx, actorRef)
	if err != nil {
		return err
	}
	if got := latestActor.GetMetadata().GetUid(); got != actorUID {
		return actorUIDConflictError(actorRef, actorUID, store.ErrUIDConflict)
	}
	if got := latestActor.GetStatus().GetState(); got != ateapi.ActorState_ACTOR_STATE_RESUMING {
		return apierror.FailedPrecondition("ReleaseRefusedResume prerequisite not met for Actor: %s (got: %v, want %s)", actorRef, got, ateapi.ActorState_ACTOR_STATE_RESUMING)
	}
	// The whole assignment, so a newer resume that bound the actor to the same
	// worker is not released.
	workerName := assignment.GetWorker().GetName()
	if !proto.Equal(latestActor.GetStatus().GetWorkerAssignment(), assignment) {
		return apierror.Aborted("actor %s was assigned again since its %s on worker %s was refused", actorRef, rpc, workerName)
	}
	if err := w.ensureVolumesDetached(ctx, latestActor, actorTemplate, "DetachVolumesForRefusedResume", ateattr.OperationResume); err != nil {
		return err
	}

	node := latestActor.GetStatus().GetAssignedNode()
	storedActor, err := w.store.UpdateActorAndRelease(ctx, actorRef, store.PreconditionFrom(latestActor), func(toUpdate *ateapi.Actor) error {
		toUpdate.Status.State = ateapi.ActorState_ACTOR_STATE_SUSPENDED
		toUpdate.Status.WorkerAssignment = nil
		if findLatestLocalSnapshot(toUpdate.Status).GetLocality() != node {
			toUpdate.Status.AssignedNode = ""
		}
		return nil
	})
	if err != nil {
		return actorWriteError(actorRef, latestActor.GetMetadata().GetUid(), err)
	}
	logActorStateChanged(ctx, storedActor, ateattr.OperationResume)
	slog.InfoContext(ctx, "Released actor refused by its worker for lack of room",
		slog.Any("actor", actorRef),
		slog.String("worker", workerName),
		slog.String("node", node),
		slog.String("rpc", rpc))
	return apierror.ResourceExhausted("atelet %s: worker %s has no room for actor %s, please retry", rpc, workerName, actorRef).WithCause(refusal)
}

// logRuntimeFallback records a resume that restores without memory state
// because the assigned worker does not run the runtime the snapshot's memory
// state was captured under.
func logRuntimeFallback(ctx context.Context, actorRef resources.ActorRef, assignment *ateapi.WorkerAssignment, required *ateapi.ActorSandboxRuntime) {
	slog.WarnContext(ctx, "Assigned worker cannot restore the snapshot's runtime; restoring without memory state",
		slog.String("actor", actorRef.String()),
		slog.String("worker", assignment.GetWorkerPod()),
		slog.Any("required_runtime", required),
		slog.Any("assigned_runtime", assignment.GetSandboxRuntime()))
}

func (w *ActorWorkflow) egressGateway() *ateletpb.EgressGateway {
	if w.egressGatewayAddress == "" {
		return nil
	}
	return &ateletpb.EgressGateway{Address: w.egressGatewayAddress}
}

// finalizeRunning re-reads the actor for a fresh version and commits RUNNING,
// stamped with the worker process's epoch and the actor's activation UUID.
//
// The worker process registered that epoch, with its pod IPs, before it took
// the workload. If it is still the Worker's registered epoch, the Actor is
// stamped with it and with those IPs, which a resume bound before the process
// started did not carry. If a later epoch is registered, that process has exited and taken
// the sandbox with it, so RUNNING is not committed: the error is Unavailable,
// and the retried resume restores the Actor on the current process.
func (w *ActorWorkflow) finalizeRunning(ctx context.Context, actorRef resources.ActorRef, workerEpoch int64, activationUID string) (_ *ateapi.Actor, err error) {
	ctx, done := stepSpan(ctx, "FinalizeRunning")
	defer func() { err = done(err) }()

	latestActor, err := w.store.GetActor(ctx, actorRef)
	if err != nil {
		return nil, err
	}

	workerName := latestActor.GetStatus().GetWorkerAssignment().GetWorker().GetName()
	worker, err := w.store.GetWorker(ctx, workerName)
	if errors.Is(err, store.ErrNotFound) {
		return nil, apierror.Aborted("worker %s of actor %s is gone", workerName, actorRef).WithCause(err)
	}
	if err != nil {
		return nil, fmt.Errorf("while getting worker %s: %w", workerName, err)
	}
	switch registered := worker.GetStatus().GetRegisteredEpoch(); {
	case workerEpoch < registered:
		slog.WarnContext(ctx, "Worker process that ran the actor has been replaced; restoring it again",
			slog.String("worker", workerName),
			slog.Int64("worker_epoch", workerEpoch),
			slog.Int64("registered_epoch", registered))
		return nil, apierror.Unavailable("worker %s restarted while actor %s was being restored, please retry", workerName, actorRef)
	case workerEpoch > registered:
		return nil, apierror.Internal("worker %s reported epoch %d, above its registered epoch %d", workerName, workerEpoch, registered)
	}

	storedActor, err := w.store.UpdateActor(ctx, actorRef, store.PreconditionFrom(latestActor), func(toUpdate *ateapi.Actor) error {
		toUpdate.Status.State = ateapi.ActorState_ACTOR_STATE_RUNNING
		toUpdate.Status.WorkerAssignment.WorkerEpoch = workerEpoch
		toUpdate.Status.WorkerAssignment.ActorActivationUid = activationUID
		toUpdate.Status.WorkerAssignment.WorkerPodIps = slices.Clone(worker.GetStatus().GetIps())
		// The workload already runs, so a record that can't take the upload
		// doesn't hold the actor in RESUMING. The next suspend prunes the entry.
		if err := recordRestoredUpload(ctx, toUpdate.Status); err != nil {
			slog.WarnContext(ctx, "Restored a snapshot from its upload but could not record the upload",
				slog.Any("actor", actorRef), slog.Any("err", err))
		}
		return nil
	})
	if err != nil {
		return nil, actorWriteError(actorRef, latestActor.GetMetadata().GetUid(), err)
	}
	logActorStateChanged(ctx, storedActor, ateattr.OperationResume)
	return storedActor, nil
}

// recordRestoredUpload records the upload of a snapshot that resume restored
// on another node after its own node was deleted. The restore proved the
// upload complete, and the deleted node no longer holds a copy. On an error
// it leaves status unchanged.
func recordRestoredUpload(ctx context.Context, status *ateapi.ActorStatus) error {
	snap := snapshotToResume(status)
	if !localElsewhere(snap, status.GetAssignedNode()) {
		return nil
	}
	node := snap.GetLocality()
	if err := applyLatestDurable(ctx, status, &ateapi.SnapshotReport{
		Uuid:       snap.GetUuid(),
		Generation: snap.GetGeneration(),
		Fidelity:   snap.GetFidelity(),
		Object:     snap.GetDurableSnapshot().GetObject(),
	}); err != nil {
		return err
	}
	return applyDetach(status, node, snap.GetGeneration())
}
