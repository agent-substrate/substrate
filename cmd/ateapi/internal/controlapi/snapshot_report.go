// Copyright 2026 The Agent Substrate Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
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

	"google.golang.org/protobuf/proto"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/apivalidation"
	"go.ate.dev/substrate/cmd/ateapi/internal/capabilities"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/preview"
	"go.ate.dev/substrate/internal/proto/ateletpb"
	"go.ate.dev/substrate/internal/resources"
)

// ApplyActorSnapshotState records the snapshot state that the atelet on node
// reports for the Actor. The caller has authenticated that atelet.
func (s *RPCService) ApplyActorSnapshotState(ctx context.Context, actorRef resources.ActorRef, actorUID, node string, state *ateapi.ActorSnapshotState) error {
	setSpanActorRefAttributes(ctx, actorRef)
	return s.actorWorkflow.ApplyReportedSnapshotState(ctx, actorRef, actorUID, node, state)
}

// ApplyReportedSnapshotState applies a report from the atelet on node to the
// Actor. It holds the Actor's lease and applies reports only to a SUSPENDED,
// RUNNING, or CRASHED Actor, so a report never interleaves with a workflow. A
// report that changes nothing writes nothing.
func (w *ActorWorkflow) ApplyReportedSnapshotState(ctx context.Context, actorRef resources.ActorRef, actorUID, node string, state *ateapi.ActorSnapshotState) error {
	ctx = preview.ContextWithOptIn(ctx)
	// Check before taking the lease, so an atelet can't hold the lease of an
	// Actor that isn't on its node. Check again under the lease.
	if _, err := w.loadReportedActor(ctx, actorRef, actorUID, node); err != nil {
		return err
	}
	leaseCtx, lease, err := w.acquireActorLease(ctx, actorRef)
	if err != nil {
		return err
	}
	defer lease.Close()
	before, err := w.loadReportedActor(leaseCtx, actorRef, actorUID, node)
	if err != nil {
		return err
	}

	// A workflow owns a transitioning Actor's snapshots, even after its lease
	// lapses.
	switch st := before.GetStatus().GetState(); st {
	case ateapi.ActorState_ACTOR_STATE_SUSPENDED, ateapi.ActorState_ACTOR_STATE_RUNNING, ateapi.ActorState_ACTOR_STATE_CRASHED:
	case ateapi.ActorState_ACTOR_STATE_SUSPENDING, ateapi.ActorState_ACTOR_STATE_RESUMING,
		ateapi.ActorState_ACTOR_STATE_DELETING, ateapi.ActorState_ACTOR_STATE_REVERTING:
		return apierror.Aborted("actor %s is %s; retry once that finishes", actorRef, st)
	default:
		return apierror.Internal("actor %s has unexpected state %s", actorRef, st)
	}

	applied := proto.Clone(before).(*ateapi.Actor)
	if err := applyActorSnapshotState(leaseCtx, applied.GetStatus(), node, state); err != nil {
		return err
	}
	if proto.Equal(applied.GetStatus(), before.GetStatus()) {
		return nil
	}
	if _, err := w.store.UpdateActor(leaseCtx, actorRef, store.PreconditionFrom(before), func(toUpdate *ateapi.Actor) error {
		toUpdate.Status = applied.GetStatus()
		return nil
	}); err != nil {
		if errors.Is(err, store.ErrVersionConflict) {
			return apierror.Aborted("concurrent update conflict, please retry").WithCause(err)
		}
		return err
	}
	return nil
}

// loadReportedActor returns the Actor if it is the incarnation actorUID names
// and is on node. Otherwise it returns NotFound, so an atelet learns nothing
// about Actors on other nodes.
func (w *ActorWorkflow) loadReportedActor(ctx context.Context, actorRef resources.ActorRef, actorUID, node string) (*ateapi.Actor, error) {
	actor, err := w.store.GetActor(ctx, actorRef)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, apierror.NotFound("Actor %s not found", actorRef).WithCause(err)
		}
		return nil, err
	}
	if got := actor.GetMetadata().GetUid(); got != actorUID {
		slog.WarnContext(ctx, "Refusing a snapshot state report naming a stale actor incarnation",
			slog.Any("actor", actorRef),
			slog.String("requested_uid", actorUID),
			slog.String("actual_uid", got),
			slog.String("caller_node", node))
		return nil, apierror.NotFound("Actor %s not found", actorRef)
	}
	if !actorOnNode(actor, node) {
		slog.WarnContext(ctx, "Refusing a snapshot state report for an actor not on the caller's node",
			slog.Any("actor", actorRef),
			slog.String("caller_node", node),
			slog.String("assigned_node", actor.GetStatus().GetAssignedNode()))
		return nil, apierror.NotFound("Actor %s not found", actorRef)
	}
	return actor, nil
}

// actorOnNode reports whether the Actor is placed on node.
func actorOnNode(actor *ateapi.Actor, node string) bool {
	return actor.GetStatus().GetAssignedNode() == node
}

// Messages logged for a reported durable snapshot that changes nothing.
const (
	msgDurableOlder          = "Ignoring a durable snapshot older than the latest completed one"
	msgDurableNotRecorded    = "Ignoring a durable snapshot at a generation the actor no longer records"
	msgDurableCrashedSuspend = "Ignoring the upload of a snapshot whose suspend crashed"
)

// applyActorSnapshotState applies the two facts a report carries: an upload
// finished, and the atelet on node detached the Actor. A report with neither
// latest_local nor uploading is a detach.
func applyActorSnapshotState(ctx context.Context, status *ateapi.ActorStatus, node string, state *ateapi.ActorSnapshotState) error {
	if err := applyLatestDurable(ctx, status, state.GetLatestDurable()); err != nil {
		return err
	}
	if state.GetLatestLocal() == nil && state.GetUploading() == nil {
		return applyDetach(status, node, state.GetLatestDurable().GetGeneration())
	}
	return nil
}

// applyAteletResponseState records an upload that atelet's state, as returned
// by Checkpoint, PromoteSnapshot, or DetachActor, says finished, with the same
// rules as a report. It records the fidelity atelet reports, which for
// Checkpoint and PromoteSnapshot is the one requested. Unlike a report, a state
// with no local snapshot is not a detach. The workflow that made the call
// records where its snapshot lives. It also applies the capabilities the
// reports carry.
func applyAteletResponseState(ctx context.Context, gates *preview.Gates, actorRef resources.ActorRef, status *ateapi.ActorStatus, state *ateletpb.ActorSnapshotState) error {
	if err := applyLatestDurable(ctx, status, snapshotReportFromAtelet(state.GetLatestDurable())); err != nil {
		return err
	}
	return applyReportedCapabilities(ctx, gates, actorRef, status, state)
}

// errSnapshotCapabilitiesInvalid marks capabilities in an atelet response that
// fail validation.
var errSnapshotCapabilitiesInvalid = errors.New("invalid snapshot capabilities")

// msgCapabilitiesDeduplicated is logged when atelet returns duplicate
// capability tokens on a snapshot being checkpointed.
const msgCapabilitiesDeduplicated = "Deduplicated snapshot capabilities returned by atelet"

// applyReportedCapabilities checks snapshot identity for every report in state
// and records capabilities on the snapshot a suspend is taking.
//
// A report naming an unrecorded generation is ignored, while a report naming a
// recorded generation with a different UUID fails with FailedPrecondition.
//
// A snapshot's capabilities are fixed by its Checkpoint. Only the snapshot at a
// SUSPENDING actor's latest generation has none recorded yet: invalid tokens
// fail validation, the first report that names it sets them, and every other
// report in the same CheckpointResponse that names it must carry the same ones.
// Once recorded, the control plane's record is authoritative and capabilities
// on later reports for that snapshot are ignored, so a stale older generation
// does not crash a healthy newer suspend and corrupted atelet state does not
// wedge PromoteSnapshot or DetachActor.
func applyReportedCapabilities(ctx context.Context, gates *preview.Gates, actorRef resources.ActorRef, status *ateapi.ActorStatus, state *ateletpb.ActorSnapshotState) error {
	var checkpointing *ateapi.Snapshot
	if status.GetState() == ateapi.ActorState_ACTOR_STATE_SUSPENDING {
		checkpointing = snapshotAtLatestGeneration(status)
	}
	recorded := false
	for _, rep := range []*ateletpb.SnapshotReport{state.GetLatestLocal(), state.GetUploading(), state.GetLatestDurable()} {
		reported := rep.GetSnapshot()
		if reported == nil {
			continue
		}
		snap := findSnapshotByGeneration(status.GetSnapshots(), reported.GetGeneration())
		if snap == nil {
			continue
		}
		if snap.GetUuid() != reported.GetSnapshotUuid() {
			return apierror.FailedPrecondition("snapshot generation %d is recorded as %s, not %s", reported.GetGeneration(), snap.GetUuid(), reported.GetSnapshotUuid())
		}
		if snap != checkpointing {
			continue
		}
		caps, err := normalizeAndValidateSnapshotCapabilities(ctx, gates, actorRef, rep.GetCapabilities())
		if err != nil {
			return fmt.Errorf("%w: %w", errSnapshotCapabilitiesInvalid, apierror.InvalidArgument("snapshot generation %d: %v", reported.GetGeneration(), err))
		}
		if !recorded {
			snap.Capabilities = caps
			recorded = true
			continue
		}
		if !proto.Equal(snap.GetCapabilities(), caps) {
			return apierror.FailedPrecondition("snapshot generation %d requires capabilities %v, but atelet reports %v", snap.GetGeneration(), snap.GetCapabilities().GetRequired(), caps.GetRequired())
		}
	}
	return nil
}

// normalizeAndValidateSnapshotCapabilities converts, deduplicates, and
// validates atelet's SnapshotCapabilities. Deduplicating before validation
// avoids crashing an already-checkpointed actor on harmless duplicate tokens.
func normalizeAndValidateSnapshotCapabilities(ctx context.Context, gates *preview.Gates, actorRef resources.ActorRef, in *ateletpb.SnapshotCapabilities) (*ateapi.SnapshotCapabilities, error) {
	raw := in.GetRequired()
	required := capabilities.Normalize(raw)
	if len(required) == 0 {
		return nil, nil
	}
	caps := &ateapi.SnapshotCapabilities{Required: required}
	if errs := apivalidation.ValidateSnapshotCapabilities(ctx, gates, caps); len(errs) > 0 {
		return nil, errs.ToAggregate()
	}
	if len(required) < len(raw) {
		slog.WarnContext(ctx, msgCapabilitiesDeduplicated,
			slog.Any("actor", actorRef),
			slog.Int("raw_count", len(raw)),
			slog.Int("normalized_count", len(required)))
	}
	return caps, nil
}

// applyLatestDurable marks the reported durable snapshot COMPLETED, and records
// its fidelity. Its uuid and upload URI must match the recorded ones, and its
// fidelity must be set. The snapshot keeps its locality, so an Actor with a
// node-local snapshot stays on its node.
//
// A late report changes nothing and is logged at Info. A report is late when
// its generation is older than the latest COMPLETED one, or is no longer in
// status.snapshots, for example because a revert removed it. A CRASHED
// Actor's report of a snapshot whose suspend crashed is logged the same way. A
// repeat of the latest COMPLETED generation also changes nothing, and isn't
// logged.
func applyLatestDurable(ctx context.Context, status *ateapi.ActorStatus, reported *ateapi.SnapshotReport) error {
	if reported == nil {
		return nil
	}
	if latest := findLatestDurableSnapshot(status, ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED); latest.GetGeneration() >= reported.GetGeneration() {
		if latest.GetGeneration() > reported.GetGeneration() {
			slog.InfoContext(ctx, msgDurableOlder,
				slog.Int("generation", int(reported.GetGeneration())),
				slog.String("uuid", reported.GetUuid()),
				slog.Int("latest_completed_generation", int(latest.GetGeneration())))
		}
		return nil
	}
	snap := findSnapshotByGeneration(status.GetSnapshots(), reported.GetGeneration())
	if snap == nil {
		if reported.GetGeneration() <= status.GetLastAssignedGeneration() {
			slog.InfoContext(ctx, msgDurableNotRecorded,
				slog.Int("generation", int(reported.GetGeneration())),
				slog.String("uuid", reported.GetUuid()))
			return nil
		}
		return apierror.FailedPrecondition("snapshot generation %d (%s) is not recorded for this actor", reported.GetGeneration(), reported.GetUuid())
	}
	if snap.GetUuid() != reported.GetUuid() {
		return apierror.FailedPrecondition("snapshot generation %d is recorded as %s, not %s", reported.GetGeneration(), snap.GetUuid(), reported.GetUuid())
	}
	if snap.GetDurableSnapshot() == nil {
		return apierror.FailedPrecondition("snapshot generation %d records no upload", reported.GetGeneration())
	}
	want := snap.GetDurableSnapshot().GetObject().GetSnapshotUri()
	if got := reported.GetObject().GetSnapshotUri(); got != want {
		return apierror.InvalidArgument("snapshot generation %d was uploaded to %q, want %q", reported.GetGeneration(), got, want)
	}
	if reported.GetFidelity() == ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_UNSPECIFIED {
		return apierror.InvalidArgument("snapshot generation %d reports no fidelity", reported.GetGeneration())
	}
	// A crashed Actor keeps its AssignedNode, so only Locality tells a crashed
	// suspend's snapshot from an upload that finished on node: only a finalized
	// suspend sets Locality. Its upload is not recorded, and a revert deletes
	// it with the rest of the discarded execution.
	if status.GetState() == ateapi.ActorState_ACTOR_STATE_CRASHED && snap.GetLocality() == "" {
		slog.InfoContext(ctx, msgDurableCrashedSuspend,
			slog.Int("generation", int(reported.GetGeneration())),
			slog.String("uuid", reported.GetUuid()))
		return nil
	}
	snap.Fidelity = reported.GetFidelity()
	snap.DurableSnapshot.State = ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED
	return nil
}

// applyDetach records that the atelet on node deleted its copies of the
// Actor's snapshots up to generation upTo, the latest snapshot it reported
// durable. A newer snapshot on node postdates the detach, so it stays. A
// SUSPENDED Actor is released from node once none of its snapshots are there.
// It refuses if the latest deleted snapshot isn't durable, so the Actor can't
// resume from an older one. A CRASHED Actor resumes only after a revert, which
// drops its local snapshots and pending uploads, so it is not refused.
func applyDetach(status *ateapi.ActorStatus, node string, upTo int32) error {
	deleted := func(s *ateapi.Snapshot) bool { return s.GetLocality() == node && s.GetGeneration() <= upTo }
	if latest := latestSnapshot(status, deleted); status.GetState() != ateapi.ActorState_ACTOR_STATE_CRASHED && latest != nil &&
		latest.GetDurableSnapshot().GetState() != ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED {
		return apierror.FailedPrecondition("snapshot generation %d on node %s is not durable", latest.GetGeneration(), node)
	}
	for _, snap := range status.GetSnapshots() {
		if deleted(snap) {
			snap.Locality = ""
		}
	}
	onNode := latestSnapshot(status, func(s *ateapi.Snapshot) bool { return s.GetLocality() == node })
	if status.GetState() == ateapi.ActorState_ACTOR_STATE_SUSPENDED && status.GetAssignedNode() == node && onNode == nil {
		status.AssignedNode = ""
	}
	return nil
}
