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
	"time"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/resources"
)

const maxExternalVolumeUpdateRetries = 5

var errExternalVolumeNoOp = errors.New("external volume unchanged")

type goldenActorCreateKey struct{}

func withGoldenActorCreate(ctx context.Context) context.Context {
	return context.WithValue(ctx, goldenActorCreateKey{}, true)
}

func isGoldenActorCreate(ctx context.Context) bool {
	v, _ := ctx.Value(goldenActorCreateKey{}).(bool)
	return v
}

// isGoldenActor reports whether actor is the temporary golden actor built by
// ActorTemplateReconciler for template.
func isGoldenActor(actor *ateapi.Actor, template *ateapi.ActorTemplate) bool {
	if actor == nil || template == nil {
		return false
	}
	return actor.GetMetadata().GetAtespace() == template.GetMetadata().GetAtespace() &&
		actor.GetMetadata().GetName() == template.GetMetadata().GetUid() &&
		template.GetMetadata().GetUid() != ""
}

// templateHasSharedExternalVolume reports whether template references any
// standalone ExternalVolume.
func templateHasSharedExternalVolume(template *ateapi.ActorTemplate) bool {
	for _, vol := range template.GetVolumes() {
		if vol.GetExternal().GetVolume() != nil {
			return true
		}
	}
	return false
}

// templateHasAnyExternalVolume reports whether template uses any external
// volume, either per-actor provisioned or referencing an existing
// ExternalVolume.
func templateHasAnyExternalVolume(template *ateapi.ActorTemplate) bool {
	return templateHasExternalVolumes(template) || templateHasSharedExternalVolume(template)
}

// borrowedExternalVolumes returns the actor's shared ExternalVolume entries.
func borrowedExternalVolumes(actor *ateapi.Actor) []*ateapi.ActorExternalVolume {
	var borrowed []*ateapi.ActorExternalVolume
	for _, vol := range actor.GetStatus().GetExternalVolumes() {
		if vol.GetShared() {
			borrowed = append(borrowed, vol)
		}
	}
	return borrowed
}

type sharedExternalVolumeResolver interface {
	GetExternalVolume(ctx context.Context, volumeRef resources.ExternalVolumeRef) (*ateapi.ExternalVolume, error)
	GetExternalVolumeReferencePolicy(ctx context.Context, volumeRef resources.ExternalVolumeRef) (*ateapi.ReferencePolicy, error)
}

// resolveSharedExternalVolumeRefs validates Actor.external_volume_bindings
// against template's external.volume entries, checks ReferencePolicy for
// cross-atespace volumes, and verifies each referenced ExternalVolume is READY.
// Returns nil for golden actors (which mount empty_dir placeholders instead).
func resolveSharedExternalVolumeRefs(ctx context.Context, resolver sharedExternalVolumeResolver, actor *ateapi.Actor, template *ateapi.ActorTemplate) ([]*ateapi.ActorExternalVolume, error) {
	if isGoldenActor(actor, template) {
		return nil, nil
	}

	unnamedSlots := make(map[string]struct{})
	for _, vol := range template.GetVolumes() {
		ref := vol.GetExternal().GetVolume()
		if ref != nil && ref.GetExternalVolume() == nil {
			unnamedSlots[vol.GetName()] = struct{}{}
		}
	}

	bindings := make(map[string]*ateapi.ObjectRef, len(actor.GetExternalVolumeBindings()))
	for _, b := range actor.GetExternalVolumeBindings() {
		if _, ok := unnamedSlots[b.GetName()]; !ok {
			return nil, apierror.InvalidArgument("external_volume_bindings entry %q does not match an unbound external.volume in template %s/%s",
				b.GetName(), template.GetMetadata().GetAtespace(), template.GetMetadata().GetName())
		}
		bindings[b.GetName()] = b.GetExternalVolume()
	}

	actorAtespace := actor.GetMetadata().GetAtespace()
	var resolved []*ateapi.ActorExternalVolume
	for _, vol := range template.GetVolumes() {
		volRef := vol.GetExternal().GetVolume()
		if volRef == nil {
			continue
		}
		target := volRef.GetExternalVolume()
		if target == nil {
			var ok bool
			target, ok = bindings[vol.GetName()]
			if !ok || target == nil {
				return nil, apierror.InvalidArgument("external_volume_bindings is missing required binding for volume %q", vol.GetName())
			}
		}

		evRef := resources.ExternalVolumeRefFromObjectRef(target)
		ev, err := resolver.GetExternalVolume(ctx, evRef)
		if err != nil {
			if errors.Is(err, store.ErrNotFound) {
				return nil, apierror.FailedPrecondition("ExternalVolume %s not found", evRef).WithCause(err)
			}
			return nil, fmt.Errorf("while getting ExternalVolume %s: %w", evRef, err)
		}
		if evRef.Atespace != actorAtespace {
			if err := checkExternalVolumeReferencePolicy(ctx, resolver, evRef, actorAtespace); err != nil {
				return nil, err
			}
		}
		st := ev.GetStatus()
		if st.GetOwnerActorUid() != "" {
			return nil, apierror.FailedPrecondition("ExternalVolume %s is owned by actor %s/%s and cannot be shared",
				evRef, st.GetOwnerActor().GetAtespace(), st.GetOwnerActor().GetName())
		}
		if st.GetState() != ateapi.ExternalVolumeState_EXTERNAL_VOLUME_STATE_READY || st.GetCsi() == nil {
			return nil, apierror.FailedPrecondition("ExternalVolume %s is not ready (state %v)", evRef, st.GetState())
		}
		resolved = append(resolved, &ateapi.ActorExternalVolume{
			Name:           vol.GetName(),
			ExternalVolume: evRef.ToObjectRef(),
			Shared:         true,
		})
	}
	return resolved, nil
}

func checkExternalVolumeReferencePolicy(ctx context.Context, resolver sharedExternalVolumeResolver, evRef resources.ExternalVolumeRef, callerAtespace string) error {
	policy, err := resolver.GetExternalVolumeReferencePolicy(ctx, evRef)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return apierror.FailedPrecondition("ExternalVolume %s is not shared with atespace %q", evRef, callerAtespace).WithCause(err)
		}
		return fmt.Errorf("while reading ReferencePolicy for ExternalVolume %s: %w", evRef, err)
	}
	if policy.GetAllAtespaces() {
		return nil
	}
	for _, allowed := range policy.GetAtespaces() {
		if allowed.GetName() == callerAtespace {
			return nil
		}
	}
	return apierror.FailedPrecondition("ExternalVolume %s is not shared with atespace %q", evRef, callerAtespace)
}

// updateExternalVolumeWithRetry runs read-modify-write on volumeRef with
// optimistic concurrency retries.
func updateExternalVolumeWithRetry(ctx context.Context, volumeStore externalVolumeStore, volumeRef resources.ExternalVolumeRef, mutate func(*ateapi.ExternalVolume) (bool, error)) (*ateapi.ExternalVolume, error) {
	for range maxExternalVolumeUpdateRetries {
		current, err := volumeStore.GetExternalVolume(ctx, volumeRef)
		if err != nil {
			return nil, err
		}
		updated, err := volumeStore.UpdateExternalVolume(ctx, volumeRef, store.PreconditionFrom(current), func(toUpdate *ateapi.ExternalVolume) error {
			changed, mErr := mutate(toUpdate)
			if mErr != nil {
				return mErr
			}
			if !changed {
				return errExternalVolumeNoOp
			}
			return nil
		})
		if errors.Is(err, errExternalVolumeNoOp) {
			return current, nil
		}
		if errors.Is(err, store.ErrVersionConflict) {
			continue
		}
		if err != nil {
			return nil, err
		}
		return updated, nil
	}
	return nil, apierror.Aborted("concurrent updates to ExternalVolume %s; retry", volumeRef)
}

// claimSharedExternalVolumes marks actor's refs active on every borrowed
// ExternalVolume, enforcing single-writer exclusion. On partial failure, any
// newly activated claims are deactivated before returning.
func claimSharedExternalVolumes(ctx context.Context, volumeStore externalVolumeStore, actor *ateapi.Actor) (err error) {
	borrowed := borrowedExternalVolumes(actor)
	if len(borrowed) == 0 {
		return nil
	}
	actorUID := actor.GetMetadata().GetUid()
	seen := make(map[resources.ExternalVolumeRef]struct{}, len(borrowed))
	var acquired []resources.ExternalVolumeRef
	defer func() {
		if err == nil || len(acquired) == 0 {
			return
		}
		rbCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		if rbErr := deactivateExternalVolumeRefs(rbCtx, volumeStore, actorUID, acquired); rbErr != nil {
			slog.WarnContext(rbCtx, "Failed to roll back partial shared ExternalVolume claims",
				slog.String("actor_uid", actorUID), slog.Any("err", rbErr))
		}
	}()

	for _, vol := range borrowed {
		evRef := resources.ExternalVolumeRefFromObjectRef(vol.GetExternalVolume())
		if _, ok := seen[evRef]; ok {
			continue
		}
		seen[evRef] = struct{}{}

		var newlyActive bool
		_, err = updateExternalVolumeWithRetry(ctx, volumeStore, evRef, func(ev *ateapi.ExternalVolume) (bool, error) {
			st := ev.GetStatus()
			if st.GetState() != ateapi.ExternalVolumeState_EXTERNAL_VOLUME_STATE_READY || st.GetCsi() == nil {
				return false, apierror.FailedPrecondition("ExternalVolume %s is not ready (state %v)", evRef, st.GetState())
			}
			var selfRef *ateapi.ExternalVolumeActorRef
			for _, ref := range st.GetRefs() {
				if ref.GetActorUid() == actorUID {
					selfRef = ref
					continue
				}
				if ref.GetActive() {
					return false, apierror.FailedPrecondition("ExternalVolume %s is already mounted by actor %s/%s",
						evRef, ref.GetActor().GetAtespace(), ref.GetActor().GetName())
				}
			}
			if selfRef == nil {
				return false, apierror.FailedPrecondition("Actor %s is no longer registered on ExternalVolume %s", actorUID, evRef)
			}
			if selfRef.Active {
				newlyActive = false
				return false, nil
			}
			selfRef.Active = true
			newlyActive = true
			return true, nil
		})
		if err != nil {
			if errors.Is(err, store.ErrNotFound) {
				return apierror.FailedPrecondition("ExternalVolume %s not found", evRef).WithCause(err)
			}
			return err
		}
		if newlyActive {
			acquired = append(acquired, evRef)
		}
	}
	return nil
}

// deactivateSharedExternalVolumes clears actor's active claim on every borrowed
// ExternalVolume. Safe to call repeatedly.
func deactivateSharedExternalVolumes(ctx context.Context, volumeStore externalVolumeStore, actor *ateapi.Actor) error {
	borrowed := borrowedExternalVolumes(actor)
	if len(borrowed) == 0 {
		return nil
	}
	seen := make(map[resources.ExternalVolumeRef]struct{}, len(borrowed))
	refs := make([]resources.ExternalVolumeRef, 0, len(borrowed))
	for _, vol := range borrowed {
		evRef := resources.ExternalVolumeRefFromObjectRef(vol.GetExternalVolume())
		if _, ok := seen[evRef]; ok {
			continue
		}
		seen[evRef] = struct{}{}
		refs = append(refs, evRef)
	}
	return deactivateExternalVolumeRefs(ctx, volumeStore, actor.GetMetadata().GetUid(), refs)
}

func deactivateExternalVolumeRefs(ctx context.Context, volumeStore externalVolumeStore, actorUID string, refs []resources.ExternalVolumeRef) error {
	var errs []error
	for _, evRef := range refs {
		_, err := updateExternalVolumeWithRetry(ctx, volumeStore, evRef, func(ev *ateapi.ExternalVolume) (bool, error) {
			for _, ref := range ev.GetStatus().GetRefs() {
				if ref.GetActorUid() == actorUID {
					if !ref.Active {
						return false, nil
					}
					ref.Active = false
					return true, nil
				}
			}
			return false, nil
		})
		if err != nil && !errors.Is(err, store.ErrNotFound) {
			errs = append(errs, fmt.Errorf("deactivating ExternalVolume %s: %w", evRef, err))
		}
	}
	return errors.Join(errs...)
}

// releaseSharedExternalVolumes removes actor's ref from every borrowed
// ExternalVolume after the actor has been terminated and detached.
func releaseSharedExternalVolumes(ctx context.Context, volumeStore externalVolumeStore, actor *ateapi.Actor) error {
	borrowed := borrowedExternalVolumes(actor)
	if len(borrowed) == 0 {
		return nil
	}
	actorUID := actor.GetMetadata().GetUid()
	seen := make(map[resources.ExternalVolumeRef]struct{}, len(borrowed))
	var errs []error
	for _, vol := range borrowed {
		evRef := resources.ExternalVolumeRefFromObjectRef(vol.GetExternalVolume())
		if _, ok := seen[evRef]; ok {
			continue
		}
		seen[evRef] = struct{}{}

		_, err := updateExternalVolumeWithRetry(ctx, volumeStore, evRef, func(ev *ateapi.ExternalVolume) (bool, error) {
			st := ev.GetStatus()
			if st == nil {
				return false, nil
			}
			kept := st.Refs[:0]
			removed := false
			for _, ref := range st.Refs {
				if ref.GetActorUid() == actorUID {
					removed = true
					continue
				}
				kept = append(kept, ref)
			}
			if !removed {
				return false, nil
			}
			st.Refs = kept
			return true, nil
		})
		if err != nil && !errors.Is(err, store.ErrNotFound) {
			errs = append(errs, fmt.Errorf("releasing ExternalVolume %s: %w", evRef, err))
		}
	}
	return errors.Join(errs...)
}
