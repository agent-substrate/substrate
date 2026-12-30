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

// Package store contains common types for the persistence layer.
package store

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/resources"
)

var (
	// ErrNotFound indicates that the given object is not present in the DB.
	ErrNotFound = errors.New("persistence: not found")

	// ErrAlreadyExists indicates that the object already exists in the DB.
	ErrAlreadyExists = errors.New("persistence: already exists")

	// ErrVersionConflict indicates a write lost to a concurrent one: either the
	// write was guarded on a version the stored object is no longer at, or the
	// store's own retry budget was exhausted losing the same race.
	ErrVersionConflict = errors.New("persistence: version conflict")

	// ErrFailedPrecondition indicates the object is not in the required state for the operation.
	ErrFailedPrecondition = errors.New("persistence: failed precondition")

	// ErrDriverNameAlreadyExists indicates that a CSIDriver with the same
	// driver_name is already registered. It wraps ErrFailedPrecondition.
	ErrDriverNameAlreadyExists = fmt.Errorf("%w: driver_name already registered", ErrFailedPrecondition)

	// ErrWorkerNotFound indicates BindActorToWorker found no Worker to bind
	// to. It is distinct from ErrNotFound, which the bind returns for a
	// missing Actor.
	ErrWorkerNotFound = errors.New("persistence: worker not found")

	// ErrLeaseConflict indicates that a distributed lease is already held by another client.
	ErrLeaseConflict = errors.New("persistence: lease conflict")

	// ErrInvalidPageToken indicates that a list page token is malformed or was
	// issued for a different list operation or scope.
	ErrInvalidPageToken = errors.New("persistence: invalid page token")

	// ErrInvalidPageSize indicates that a negative page size was supplied.
	ErrInvalidPageSize = errors.New("persistence: invalid page size")

	// ErrUIDConflict indicates a write was guarded on a uid the stored object does
	// not carry, meaning the name now addresses a different incarnation. Retrying
	// can never resolve it.
	ErrUIDConflict = errors.New("persistence: uid conflict")

	// ErrPreconditionRequired indicates an update was called with a precondition
	// missing either guard (uid or version). Blind writes are not accepted.
	ErrPreconditionRequired = errors.New("persistence: precondition required")
)

// Interface defines the contract for the persistence layer storing actor state.
type Interface interface {
	// Stores a new actor in suspended state and returns the stored resource with
	// server-assigned metadata (uid, version, timestamps). The input is not
	// mutated. Returns ErrAlreadyExists if key is taken, or
	// ErrFailedPrecondition if the actor's atespace does not exist.
	CreateActor(ctx context.Context, actor *ateapi.Actor) (*ateapi.Actor, error)

	// Fetches an actor by reference. Returns ErrNotFound if missing.
	GetActor(ctx context.Context, actorRef resources.ActorRef) (*ateapi.Actor, error)

	// Lists actors in the given atespace (scoped scan), or across ALL atespaces if atespace is
	// empty.
	ListActors(ctx context.Context, atespace string, opts ListOptions) (ListResponse[*ateapi.Actor], error)

	// UpdateActor performs a transactional read-modify-write and returns the stored
	// actor with advanced metadata (version, update_time).
	//
	// precondition guards the write against landing on unexpected state: it is
	// checked against the stored actor before mutate runs. Both the uid and
	// version guards are required.
	//
	// mutate receives the stored actor and edits it in place. The mutated actor is
	// written iff mutate returns nil.
	//
	// mutate may run more than once, because the store retries when a concurrent
	// write invalidates the transaction.
	//
	// Returns ErrPreconditionRequired if the precondition omits either guard,
	// ErrNotFound if missing, ErrUIDConflict or ErrVersionConflict if the
	// precondition no longer holds, ErrVersionConflict if the retry budget is
	// exhausted, or the mutate's error verbatim otherwise. Immutable fields
	// are not checked here; the service layer enforces them via declarative
	// validation before the write.
	UpdateActor(ctx context.Context, actorRef resources.ActorRef, precondition Precondition, mutate func(toUpdate *ateapi.Actor) error) (*ateapi.Actor, error)

	// MarkActorForDeletion initiates the deletion of an actor. It sets
	// metadata.delete_time if unset and applies mutate, if non-nil, so callers can
	// update the actor's status. Returns ErrNotFound if missing,
	// ErrUIDConflict/ErrVersionConflict if precondition fails or a concurrent
	// write wins, or mutate's error.
	// Each precondition guard is optional: an unset one is not checked.
	MarkActorForDeletion(ctx context.Context, actorRef resources.ActorRef, precondition Precondition, mutate func(toUpdate *ateapi.Actor) error) (*ateapi.Actor, error)

	// Removes an actor and returns the deleted resource. Returns ErrNotFound if
	// missing, ErrUIDConflict/ErrVersionConflict if precondition does not
	// describe the actor the caller observed, or ErrFailedPrecondition if the
	// actor's status.worker_assignment is set.
	// Each precondition guard is optional: an unset one is not checked.
	DeleteActor(ctx context.Context, actorRef resources.ActorRef, precondition Precondition) (*ateapi.Actor, error)

	// Creates the 1:1 policy subresource for an existing Actor.
	CreateEgressPolicy(ctx context.Context, actorRef resources.ActorRef, policy *ateapi.EgressPolicy) (*ateapi.EgressPolicy, error)
	// Fetches an Actor's policy subresource.
	GetEgressPolicy(ctx context.Context, actorRef resources.ActorRef) (*ateapi.EgressPolicy, error)
	// Transactionally updates an Actor's policy when its current UID and version
	// match the precondition.
	// Both precondition guards are required. Returns ErrPreconditionRequired if
	// either is unset.
	UpdateEgressPolicy(ctx context.Context, actorRef resources.ActorRef, precondition Precondition, mutate func(*ateapi.EgressPolicy) error) (*ateapi.EgressPolicy, error)
	// Deletes and returns an Actor's policy subresource. Returns ErrNotFound if
	// missing, or ErrUIDConflict/ErrVersionConflict if precondition does not
	// describe the policy the caller observed.
	// Each precondition guard is optional: an unset one is not checked.
	DeleteEgressPolicy(ctx context.Context, actorRef resources.ActorRef, precondition Precondition) (*ateapi.EgressPolicy, error)

	// CreateTag creates an immutable tag to an actor snapshot.
	//
	// Returns ErrAlreadyExists if the name is taken — including by the caller's
	// own unfinished attempt, which it can then read back and resume — or
	// ErrFailedPrecondition if the tag's atespace does not exist.
	CreateTag(ctx context.Context, tag *ateapi.Tag) (*ateapi.Tag, error)

	// Fetches an Atespace-owned tag by reference. Returns ErrNotFound if
	// missing.
	GetTag(ctx context.Context, tagRef resources.TagRef) (*ateapi.Tag, error)

	// Lists Tags in one atespace, or all atespaces when empty.
	ListTags(ctx context.Context, atespace string, opts ListOptions) (ListResponse[*ateapi.Tag], error)

	// UpdateTag performs a transactional read-modify-write on the tag
	// addressed by tagRef, and returns the stored Tag with
	// advanced metadata (version, update_time).
	//
	// precondition guards the write against landing on unexpected state: it is
	// checked against the stored tag before mutate runs. Both the uid and version
	// guards are required.
	//
	// mutate receives the stored tag and edits it in place. The mutated tag is
	// written iff mutate returns nil.
	//
	// mutate may run more than once, because the store retries when a concurrent
	// write invalidates the transaction.
	//
	// Returns ErrPreconditionRequired if the precondition omits either guard,
	// ErrNotFound if missing, ErrUIDConflict or ErrVersionConflict if the
	// respective preconditions fail, ErrVersionConflict if the retry budget is
	// exhausted, or mutate's own error otherwise.
	UpdateTag(ctx context.Context, tagRef resources.TagRef, precondition Precondition, mutate func(toUpdate *ateapi.Tag) error) (*ateapi.Tag, error)

	// MarkTagForDeletion initiates the deletion of a tag. It sets
	// metadata.delete_time if unset and applies mutate, if non-nil, so callers can
	// update the tag's status. Returns ErrNotFound if missing,
	// ErrUIDConflict/ErrVersionConflict if precondition fails or a concurrent
	// write wins, or mutate's error.
	// Each precondition guard is optional: an unset one is not checked.
	MarkTagForDeletion(ctx context.Context, tagRef resources.TagRef, precondition Precondition, mutate func(toUpdate *ateapi.Tag) error) (*ateapi.Tag, error)

	// Deletes and returns a tag. Returns ErrNotFound if missing,
	// ErrUIDConflict/ErrVersionConflict if precondition does not describe the
	// tag the caller observed, or ErrFailedPrecondition if the tag still owns
	// ExternalVolumeSnapshots.
	// Each precondition guard is optional: an unset one is not checked.
	DeleteTag(ctx context.Context, tagRef resources.TagRef, precondition Precondition) (*ateapi.Tag, error)

	// CreateExternalVolumeSnapshot stores a new snapshot and returns it with
	// server-assigned metadata. The input is not mutated.
	//
	// Returns ErrAlreadyExists if the name is taken, or ErrFailedPrecondition
	// if status.owner.tag does not name a stored tag with status.owner.tag_uid,
	// or names one that is being deleted or has no PENDING durable snapshot.
	CreateExternalVolumeSnapshot(ctx context.Context, snapshot *ateapi.ExternalVolumeSnapshot) (*ateapi.ExternalVolumeSnapshot, error)

	// Fetches a snapshot by reference. Returns ErrNotFound if missing.
	GetExternalVolumeSnapshot(ctx context.Context, snapshotRef resources.ExternalVolumeSnapshotRef) (*ateapi.ExternalVolumeSnapshot, error)

	// Lists snapshots in one atespace, or all atespaces when empty.
	ListExternalVolumeSnapshots(ctx context.Context, atespace string, opts ListOptions) (ListResponse[*ateapi.ExternalVolumeSnapshot], error)

	// Lists every snapshot owned by the tag with the given UID, ordered by name.
	ListExternalVolumeSnapshotsByTag(ctx context.Context, tagRef resources.TagRef, tagUID string) ([]*ateapi.ExternalVolumeSnapshot, error)

	// RecordTagVolumeSnapshots atomically inserts every managed snapshot owned
	// by tagRef and records their references in Tag.status.external_volume_snapshots.
	// Returns ErrNotFound if the tag is missing, ErrFailedPrecondition if
	// snapshots is empty, the tag is marked for deletion, has no PENDING
	// durable snapshot, already recorded snapshots, or any snapshot owner does
	// not match tagRef, ErrUIDConflict/ErrVersionConflict if tagPrecondition
	// fails, or ErrAlreadyExists if any snapshot name is taken.
	RecordTagVolumeSnapshots(ctx context.Context, tagRef resources.TagRef, tagPrecondition Precondition, snapshots []*ateapi.ExternalVolumeSnapshot) (*ateapi.Tag, []*ateapi.ExternalVolumeSnapshot, error)

	// Deletes and returns a snapshot. Returns ErrNotFound if missing, or
	// ErrUIDConflict/ErrVersionConflict if precondition fails.
	DeleteExternalVolumeSnapshot(ctx context.Context, snapshotRef resources.ExternalVolumeSnapshotRef, precondition Precondition) (*ateapi.ExternalVolumeSnapshot, error)

	// UpdateExternalVolumeSnapshot performs a read-modify-write on the
	// snapshot as UpdateTag does.
	//
	// Returns ErrPreconditionRequired if the precondition omits either guard,
	// ErrNotFound if missing, ErrUIDConflict or ErrVersionConflict if the
	// precondition no longer holds or the snapshot changed between the read
	// and the write, or mutate's error with nothing written. Changing
	// metadata.atespace, metadata.name, source_external_volume,
	// status.management_mode, status.owner, status.csi.driver_name, or
	// status.source_external_volume_uid returns ErrFailedPrecondition; edits to the
	// other metadata fields are discarded. The store does not validate status.
	UpdateExternalVolumeSnapshot(ctx context.Context, snapshotRef resources.ExternalVolumeSnapshotRef, precondition Precondition, mutate func(toUpdate *ateapi.ExternalVolumeSnapshot) error) (*ateapi.ExternalVolumeSnapshot, error)

	// Stores a new external volume and returns the stored resource with
	// server-assigned metadata. The input is not mutated. Returns
	// ErrAlreadyExists if the name is taken, or ErrFailedPrecondition if the
	// atespace does not exist.
	CreateExternalVolume(ctx context.Context, volume *ateapi.ExternalVolume) (*ateapi.ExternalVolume, error)

	// Fetches an external volume by reference. Returns ErrNotFound if missing.
	GetExternalVolume(ctx context.Context, volumeRef resources.ExternalVolumeRef) (*ateapi.ExternalVolume, error)

	// Lists external volumes in one atespace, or in all atespaces when atespace
	// is empty.
	ListExternalVolumes(ctx context.Context, atespace string, opts ListOptions) (ListResponse[*ateapi.ExternalVolume], error)

	// UpdateExternalVolume performs a read-modify-write on the external volume
	// addressed by volumeRef, as UpdateTag does on a tag, and returns the
	// stored resource. Both precondition guards are required.
	UpdateExternalVolume(ctx context.Context, volumeRef resources.ExternalVolumeRef, precondition Precondition, mutate func(toUpdate *ateapi.ExternalVolume) error) (*ateapi.ExternalVolume, error)

	// Deletes an external volume record and returns it. Returns ErrNotFound if
	// missing, and ErrUIDConflict or ErrVersionConflict when precondition does
	// not match the stored record. The volume's reference policy is deleted
	// with it. The storage the record names is left alone.
	DeleteExternalVolume(ctx context.Context, volumeRef resources.ExternalVolumeRef, precondition Precondition) (*ateapi.ExternalVolume, error)

	// Creates the reference policy of an existing external volume. Returns
	// ErrAlreadyExists if the volume has one, or ErrFailedPrecondition if the
	// volume does not exist.
	CreateExternalVolumeReferencePolicy(ctx context.Context, volumeRef resources.ExternalVolumeRef, policy *ateapi.ReferencePolicy) (*ateapi.ReferencePolicy, error)
	// Fetches an external volume's reference policy. Returns ErrNotFound if
	// missing.
	GetExternalVolumeReferencePolicy(ctx context.Context, volumeRef resources.ExternalVolumeRef) (*ateapi.ReferencePolicy, error)
	// Updates an external volume's reference policy when its current UID and
	// version match the precondition.
	// Both precondition guards are required. Returns ErrPreconditionRequired if
	// either is unset.
	UpdateExternalVolumeReferencePolicy(ctx context.Context, volumeRef resources.ExternalVolumeRef, precondition Precondition, mutate func(*ateapi.ReferencePolicy) error) (*ateapi.ReferencePolicy, error)
	// Deletes and returns an external volume's reference policy. Returns
	// ErrNotFound if missing, or ErrUIDConflict/ErrVersionConflict if
	// precondition does not describe the policy the caller observed.
	// Each precondition guard is optional: an unset one is not checked.
	DeleteExternalVolumeReferencePolicy(ctx context.Context, volumeRef resources.ExternalVolumeRef, precondition Precondition) (*ateapi.ReferencePolicy, error)
	// Lists the external volumes resources in atespace may reference: the
	// ones in atespace, and the ones whose reference policy lists atespace or
	// sets all_atespaces. Ordered by atespace, then name. It does not check
	// that atespace exists.
	ListUsableExternalVolumes(ctx context.Context, atespace string, opts ListOptions) (ListResponse[resources.ExternalVolumeRef], error)

	// Stores a new atespace and returns the stored resource with server-assigned
	// metadata (uid, version, timestamps). The input is not mutated. Returns
	// ErrAlreadyExists if the name is taken.
	CreateAtespace(ctx context.Context, atespace *ateapi.Atespace) (*ateapi.Atespace, error)

	// Fetches an atespace by name. Returns ErrNotFound if missing.
	GetAtespace(ctx context.Context, name string) (*ateapi.Atespace, error)

	// Lists atespaces.
	ListAtespaces(ctx context.Context, opts ListOptions) (ListResponse[*ateapi.Atespace], error)

	// Removes an empty atespace and returns the deleted resource. Reference
	// policies that list the atespace are left unchanged.
	// Returns ErrNotFound if missing, ErrUIDConflict/ErrVersionConflict if precondition
	// does not describe the atespace the caller observed, or
	// ErrFailedPrecondition if the atespace is not empty (e.g. there are actors
	// in it).
	// Each precondition guard is optional: an unset one is not checked.
	DeleteAtespace(ctx context.Context, name string, precondition Precondition) (*ateapi.Atespace, error)

	// Creates the deployment-wide global access policy singleton.
	CreateGlobalAccessPolicy(ctx context.Context, policy *ateapi.AccessPolicy) (*ateapi.AccessPolicy, error)
	// Fetches the deployment-wide global access policy singleton.
	GetGlobalAccessPolicy(ctx context.Context) (*ateapi.AccessPolicy, error)
	// Transactionally updates the deployment-wide global access policy singleton
	// when its current UID and version match the precondition.
	// Both precondition guards are required. Returns ErrPreconditionRequired if
	// either is unset.
	UpdateGlobalAccessPolicy(ctx context.Context, precondition Precondition, mutate func(*ateapi.AccessPolicy) error) (*ateapi.AccessPolicy, error)

	// Creates the 1:1 access policy subresource for an existing Atespace.
	CreateAtespaceAccessPolicy(ctx context.Context, name string, policy *ateapi.AccessPolicy) (*ateapi.AccessPolicy, error)
	// Fetches an Atespace's access policy subresource. Returns ErrNotFound if missing.
	GetAtespaceAccessPolicy(ctx context.Context, name string) (*ateapi.AccessPolicy, error)
	// Transactionally updates an Atespace's access policy when its current UID
	// and version match the precondition.
	// Both precondition guards are required. Returns ErrPreconditionRequired if
	// either is unset.
	UpdateAtespaceAccessPolicy(ctx context.Context, name string, precondition Precondition, mutate func(*ateapi.AccessPolicy) error) (*ateapi.AccessPolicy, error)
	// Deletes and returns an Atespace's access policy subresource. Returns
	// ErrNotFound if missing, or ErrUIDConflict/ErrVersionConflict if
	// precondition does not describe the policy the caller observed.
	// Each precondition guard is optional: an unset one is not checked.
	DeleteAtespaceAccessPolicy(ctx context.Context, name string, precondition Precondition) (*ateapi.AccessPolicy, error)

	// Stores a new CSIDriver and returns the stored resource with
	// server-assigned metadata. Returns ErrAlreadyExists if metadata.name is
	// taken, or ErrDriverNameAlreadyExists (which wraps ErrFailedPrecondition)
	// if driver_name is taken.
	CreateCSIDriver(ctx context.Context, driver *ateapi.CsiDriver) (*ateapi.CsiDriver, error)

	// Fetches a CSIDriver by metadata.name. Returns ErrNotFound if missing.
	GetCSIDriver(ctx context.Context, name string) (*ateapi.CsiDriver, error)

	// Fetches a CSIDriver by driver_name. Returns ErrNotFound if missing.
	GetCSIDriverByDriverName(ctx context.Context, driverName string) (*ateapi.CsiDriver, error)

	// Lists CSIDrivers ordered by metadata.name.
	ListCSIDrivers(ctx context.Context, opts ListOptions) (ListResponse[*ateapi.CsiDriver], error)

	// UpdateCSIDriver updates a CSIDriver via guarded read-modify-write and
	// returns the stored driver with advanced metadata.
	UpdateCSIDriver(ctx context.Context, name string, precondition Precondition, mutate func(toUpdate *ateapi.CsiDriver) error) (*ateapi.CsiDriver, error)

	// Removes a CSIDriver and returns the deleted resource.
	DeleteCSIDriver(ctx context.Context, name string, precondition Precondition) (*ateapi.CsiDriver, error)

	// Stores a new ExternalVolumeClass and returns the stored resource with
	// server-assigned metadata (uid, version, timestamps). The input is not
	// mutated. Returns ErrAlreadyExists if the name is taken.
	CreateExternalVolumeClass(ctx context.Context, class *ateapi.ExternalVolumeClass) (*ateapi.ExternalVolumeClass, error)

	// Fetches an ExternalVolumeClass by name. Returns ErrNotFound if missing.
	GetExternalVolumeClass(ctx context.Context, name string) (*ateapi.ExternalVolumeClass, error)

	// Lists ExternalVolumeClasses.
	ListExternalVolumeClasses(ctx context.Context, opts ListOptions) (ListResponse[*ateapi.ExternalVolumeClass], error)

	// Removes an ExternalVolumeClass and returns the deleted resource. Returns
	// ErrNotFound if missing, or ErrUIDConflict/ErrVersionConflict if
	// precondition does not describe the class the caller observed.
	DeleteExternalVolumeClass(ctx context.Context, name string, precondition Precondition) (*ateapi.ExternalVolumeClass, error)

	// Stores a new ActorTemplate and returns the stored resource with
	// server-assigned metadata (uid, version, timestamps). The input is not
	// mutated. Returns ErrAlreadyExists if the (atespace, name) is taken.
	CreateActorTemplate(ctx context.Context, template *ateapi.ActorTemplate) (*ateapi.ActorTemplate, error)

	// Fetches an ActorTemplate by reference. Returns ErrNotFound if missing.
	GetActorTemplate(ctx context.Context, templateRef resources.ActorTemplateRef) (*ateapi.ActorTemplate, error)

	// Lists ActorTemplates in an atespace, or across all atespaces when
	// atespace is empty.
	ListActorTemplates(ctx context.Context, atespace string, opts ListOptions) (ListResponse[*ateapi.ActorTemplate], error)

	// UpdateActorTemplate performs a transactional read-modify-write and returns
	// the updated template with advanced metadata (version, update_time).
	//
	// precondition guards the write against landing on unexpected state: it is
	// checked against the stored template before mutate runs. Both the uid and
	// version guards are required.
	UpdateActorTemplate(ctx context.Context, templateRef resources.ActorTemplateRef, precondition Precondition, mutate func(dbTemplate *ateapi.ActorTemplate) error) (*ateapi.ActorTemplate, error)

	// MarkActorTemplateForDeletion initiates the deletion of an actor
	// template. It sets metadata.delete_time if unset and applies mutate, if
	// non-nil, so callers can update the template's status. Returns ErrNotFound
	// if missing, ErrUIDConflict/ErrVersionConflict if precondition fails or a
	// concurrent write wins, or mutate's error.
	// Each precondition guard is optional: an unset one is not checked.
	MarkActorTemplateForDeletion(ctx context.Context, templateRef resources.ActorTemplateRef, precondition Precondition, mutate func(toUpdate *ateapi.ActorTemplate) error) (*ateapi.ActorTemplate, error)

	// Removes an ActorTemplate and returns the deleted resource. Returns
	// ErrNotFound if missing, or ErrUIDConflict/ErrVersionConflict if
	// precondition does not describe the template the caller observed.
	// Each precondition guard is optional: an unset one is not checked.
	DeleteActorTemplate(ctx context.Context, templateRef resources.ActorTemplateRef, precondition Precondition) (*ateapi.ActorTemplate, error)

	// Registers a new idle worker and returns the stored resource with
	// server-assigned metadata (uid, version, timestamps). The input is not
	// mutated. Returns ErrAlreadyExists if already registered.
	CreateWorker(ctx context.Context, worker *ateapi.Worker) (*ateapi.Worker, error)

	// Fetches worker state by name. Returns ErrNotFound if missing.
	GetWorker(ctx context.Context, name string) (*ateapi.Worker, error)

	// Lists workers.
	ListWorkers(ctx context.Context, opts ListOptions) (ListResponse[*ateapi.Worker], error)

	// UpdateWorker performs a transactional read-modify-write and returns the
	// stored worker with advanced metadata (version, update_time).
	//
	// precondition guards the write against landing on unexpected state: it is
	// checked against the stored worker before mutate runs. Both the uid and
	// version guards are required.
	//
	// Returns ErrPreconditionRequired if the precondition omits either guard,
	// ErrNotFound if missing, ErrUIDConflict or ErrVersionConflict if the
	// precondition no longer holds, ErrVersionConflict if the retry budget is
	// exhausted, or the mutate's error verbatim otherwise.
	UpdateWorker(ctx context.Context, name string, precondition Precondition, mutate func(toUpdate *ateapi.Worker) error) (*ateapi.Worker, error)

	// MarkWorkerForDeletion initiates the deletion of a worker. It sets
	// metadata.delete_time if unset and applies mutate, if non-nil, so callers can
	// update the worker's status. Returns ErrNotFound if missing,
	// ErrUIDConflict/ErrVersionConflict if precondition fails or a concurrent
	// write wins, or mutate's error.
	// Each precondition guard is optional: an unset one is not checked.
	MarkWorkerForDeletion(ctx context.Context, name string, precondition Precondition, mutate func(toUpdate *ateapi.Worker) error) (*ateapi.Worker, error)

	// Removes a worker by name and returns the deleted resource. Returns
	// ErrNotFound if missing, ErrUIDConflict/ErrVersionConflict if
	// precondition does not describe the worker the caller observed, or
	// ErrFailedPrecondition if the worker still holds an assignment.
	// Each precondition guard is optional: an unset one is not checked.
	DeleteWorker(ctx context.Context, name string, precondition Precondition) (*ateapi.Worker, error)

	// An assignment is written only together with its Actor, and Worker
	// allocation moves with it, so an Actor names a Worker in
	// status.worker_assignment exactly while the Worker holds its assignment.
	// DeleteWorker refuses while the Worker holds an assignment, and
	// DeleteActor while the Actor names a Worker.

	// BindActorToWorker assigns an Actor, updates the Worker's allocation, and
	// applies mutate to the Actor as UpdateActor does, all in one transaction.
	// It returns the updated Actor. precondition must name the assignment's
	// Actor with both guards set, and mutate should point the Actor at the
	// Worker.
	//
	// admit decides whether the Worker will take the Actor, and runs against the
	// Worker as it stands with its row locked, so the answer cannot go stale
	// between the check and the bind. Returning an error from it refuses the
	// bind and is returned unchanged.
	//
	// ErrPreconditionRequired if precondition omits either guard,
	// ErrWorkerNotFound if the Worker is gone, ErrNotFound if the Actor is, and
	// ErrUIDConflict/ErrVersionConflict if precondition fails. Binding an Actor
	// that is already bound is an error. Any error leaves both unchanged.
	BindActorToWorker(ctx context.Context, workerName string, assignment *ateapi.ActorAssignment, admit func(*ateapi.Worker) error, actorRef resources.ActorRef, precondition Precondition, mutate func(toUpdate *ateapi.Actor) error) (*ateapi.Actor, error)

	// UpdateActorAndRelease applies mutate to the Actor as UpdateActor does
	// and, in the same transaction, removes the assignment of the Actor
	// precondition names, on whichever Worker holds it, if any. mutate should
	// clear the Actor's worker assignment. It returns the updated Actor. Any
	// error leaves both unchanged.
	//
	// Both precondition guards are required. Returns ErrPreconditionRequired if
	// either is unset.
	UpdateActorAndRelease(ctx context.Context, actorRef resources.ActorRef, precondition Precondition, mutate func(toUpdate *ateapi.Actor) error) (*ateapi.Actor, error)

	// GetWorkerAssignment returns a Worker's assignment for actorUID, or
	// ErrNotFound when the Worker is not hosting that Actor.
	GetWorkerAssignment(ctx context.Context, workerName, actorUID string) (*ateapi.ActorAssignment, error)

	// ListWorkerAssignments returns a page of the Actors a Worker hosts.
	ListWorkerAssignments(ctx context.Context, workerName string, opts ListOptions) (ListResponse[*ateapi.ActorAssignment], error)

	// WatchWorkers returns an active subscription to track worker state changes.
	// The watch's Events channel is closed when the caller calls Close, the
	// context is cancelled, or the underlying notification system is lost.
	// Callers should treat a closed channel as a signal to re-subscribe, and
	// must Close the watch to release its subscription.
	WatchWorkers(ctx context.Context) (*WorkerWatch, error)

	// AcquireLease attempts to acquire a distributed lease for key. The lease is
	// held and renewed automatically until the returned Lease is closed.
	// Returns ErrLeaseConflict if the lease is already held by another client.
	AcquireLease(ctx context.Context, key string) (*Lease, error)
}

// Precondition holds validation checks that allow callers to enforce that
// a mutated resource has a given UID and/or version. Useful for implementing
// optimistic locking.
type Precondition struct {
	// A precondition that validates the mutated resource still has this
	// UID. If not set, no validation is performed.
	UID string
	// A precondition that validates the mutated resource still is at this
	// version. If not set, no validation is performed.
	Version int64
}

// hasResourceMetadata is an object the store addresses by atespace and name,
// and whose identity a caller can guard with a Precondition.
type hasResourceMetadata interface {
	GetMetadata() *ateapi.ResourceMetadata
}

// PreconditionFrom builds the guards from the object the caller observed: its
// uid and version.
func PreconditionFrom(observed hasResourceMetadata) Precondition {
	md := observed.GetMetadata()
	return Precondition{UID: md.GetUid(), Version: md.GetVersion()}
}

// ValidateRequired reports whether the precondition carries both guards.
//
// Returns an error matching ErrPreconditionRequired.
func (p Precondition) ValidateRequired() error {
	if p.UID == "" {
		return fmt.Errorf("%w: uid", ErrPreconditionRequired)
	}
	if p.Version == 0 {
		return fmt.Errorf("%w: version", ErrPreconditionRequired)
	}
	return nil
}

// Checks whether a given resource passes a given set of preconditions.
// An unset guard is not checked.
// The uid check is reported first: a new incarnation makes the version
// meaningless.
//
// Returns ErrUIDConflict or ErrVersionConflict.
func (p Precondition) Check(md *ateapi.ResourceMetadata) error {
	if p.UID != "" && p.UID != md.GetUid() {
		return ErrUIDConflict
	}
	if p.Version != 0 && p.Version != md.GetVersion() {
		return ErrVersionConflict
	}
	return nil
}

// WorkerEventType indicates the type of change to a Worker.
type WorkerEventType int

const (
	WorkerEventCreated WorkerEventType = iota
	WorkerEventUpdated
	WorkerEventDeleted
)

// WorkerEvent carries a single worker state change notification.
type WorkerEvent struct {
	Type   WorkerEventType
	Worker *ateapi.Worker
}

// WorkerWatch is an active subscription to worker state changes. The caller
// must call Close when done to release the underlying subscription. Events is
// closed when Close is called, the originating context is cancelled, or the
// underlying notification system is lost.
type WorkerWatch struct {
	// Events delivers worker state changes until the watch is torn down.
	Events <-chan WorkerEvent
	// stop releases the subscription backing Events. It is a context.CancelFunc,
	// so it is safe to call multiple times.
	stop context.CancelFunc
}

// NewWorkerWatch builds a WorkerWatch from an events channel and the cancel
// func that tears down its subscription.
func NewWorkerWatch(events <-chan WorkerEvent, stop context.CancelFunc) *WorkerWatch {
	return &WorkerWatch{Events: events, stop: stop}
}

// Close releases the subscription. Safe to call multiple times.
func (w *WorkerWatch) Close() { w.stop() }

// Lease represents a held distributed lease that is renewed automatically
// until Close is called. If renewal cannot keep the lease alive, the context
// returned by Context is cancelled so the caller can detect it may no
// longer have exclusive access.
type Lease struct {
	ctx     context.Context
	closeFn func()
	once    sync.Once
}

// NewLease builds a Lease from its lease context (cancelled on loss or Close)
// and the func that stops lease renewal and releases it.
func NewLease(ctx context.Context, closeFn func()) *Lease {
	return &Lease{ctx: ctx, closeFn: closeFn}
}

// Context returns a context derived from the context AcquireLease was called
// with. It is cancelled when Close is called, or earlier if the lease is
// lost.
func (l *Lease) Context() context.Context { return l.ctx }

// Close stops lease renewal and releases it. Safe to call multiple times.
func (l *Lease) Close() { l.once.Do(l.closeFn) }

// ListOptions carries the pagination parameters common to every List method.
type ListOptions struct {
	// PageSize caps how many items a single call returns.
	PageSize int32
	// PageToken resumes a listing after the page it was issued for. Empty
	// starts from the first page.
	PageToken string
}

// DefaultPageSize is used by store implementations when PageSize is unset.
const DefaultPageSize int32 = 1000

// NormalizeListOptions applies the store default and rejects invalid sizes.
// RPC handlers validate user input separately, but store callers also need a
// safe contract because list implementations use PageSize in slice indexes.
func NormalizeListOptions(opts ListOptions) (ListOptions, error) {
	if opts.PageSize < 0 {
		return ListOptions{}, ErrInvalidPageSize
	}
	if opts.PageSize == 0 {
		opts.PageSize = DefaultPageSize
	}
	return opts, nil
}

// ListResponse is the return value of a List method: the page of items it
// addressed, plus the token to fetch the next page. NextPageToken is empty
// once the listing has reached its last page.
type ListResponse[T any] struct {
	Items         []T
	NextPageToken string
}

// HasNextPage reports whether another page follows this one.
func (r ListResponse[T]) HasNextPage() bool {
	return r.NextPageToken != ""
}
