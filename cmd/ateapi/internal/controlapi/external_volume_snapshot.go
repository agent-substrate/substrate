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

	"github.com/google/uuid"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/apivalidation"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/resources"
	"google.golang.org/protobuf/proto"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

func (s *RPCService) GetExternalVolumeSnapshot(ctx context.Context, req *ateapi.GetExternalVolumeSnapshotRequest) (*ateapi.ExternalVolumeSnapshot, error) {
	if errs := apivalidation.ValidateGetExternalVolumeSnapshotRequest(ctx, s.gates, req); len(errs) > 0 {
		return nil, resources.ToAPIError(errs)
	}
	ref := resources.ExternalVolumeSnapshotRefFromObjectRef(req.GetExternalVolumeSnapshot())
	snapshot, err := s.impl.GetExternalVolumeSnapshot(ctx, ref)
	if errors.Is(err, store.ErrNotFound) {
		return nil, apierror.NotFound("ExternalVolumeSnapshot %s not found", ref)
	}
	if err != nil {
		return nil, fmt.Errorf("while getting external volume snapshot: %w", err)
	}
	refreshed, err := refreshVolumeSnapshotReadiness(ctx, s, s.impl, snapshot)
	if err != nil {
		slog.WarnContext(ctx, "Could not refresh external volume snapshot readiness", slog.String("snapshot", ref.String()), slog.Any("error", err))
	} else if refreshed != nil {
		snapshot = refreshed
	}
	return snapshot, nil
}

func (s *RPCService) ListExternalVolumeSnapshots(ctx context.Context, req *ateapi.ListExternalVolumeSnapshotsRequest) (*ateapi.ListExternalVolumeSnapshotsResponse, error) {
	if errs := apivalidation.ValidateListExternalVolumeSnapshotsRequest(ctx, s.gates, req); len(errs) > 0 {
		return nil, resources.ToAPIError(errs)
	}
	page, err := s.impl.ListExternalVolumeSnapshots(ctx, req.GetAtespace(), toStoreListOptions(req.GetOptions()))
	if err != nil {
		return nil, mapListError(fmt.Errorf("while listing external volume snapshots: %w", err))
	}
	return &ateapi.ListExternalVolumeSnapshotsResponse{ExternalVolumeSnapshots: page.Items, NextPageToken: page.NextPageToken}, nil
}

// CreateExternalVolumeSnapshot validates and stores a snapshot the server
// recorded.
func (s *ServiceImpl) CreateExternalVolumeSnapshot(ctx context.Context, snapshot *ateapi.ExternalVolumeSnapshot) (*ateapi.ExternalVolumeSnapshot, error) {
	if errs := apivalidation.ValidateExternalVolumeSnapshot(ctx, s.gates, snapshot); len(errs) > 0 {
		return nil, resources.ToInternalError(errs)
	}
	return s.store.CreateExternalVolumeSnapshot(ctx, snapshot)
}

// Pass-through.
func (s *ServiceImpl) GetExternalVolumeSnapshot(ctx context.Context, ref resources.ExternalVolumeSnapshotRef) (*ateapi.ExternalVolumeSnapshot, error) {
	return s.store.GetExternalVolumeSnapshot(ctx, ref)
}

// Pass-through.
func (s *ServiceImpl) ListExternalVolumeSnapshots(ctx context.Context, atespace string, opts store.ListOptions) (store.ListResponse[*ateapi.ExternalVolumeSnapshot], error) {
	return s.store.ListExternalVolumeSnapshots(ctx, atespace, opts)
}

// Pass-through.
func (s *ServiceImpl) ListExternalVolumeSnapshotsByTag(ctx context.Context, tagRef resources.TagRef, tagUID string) ([]*ateapi.ExternalVolumeSnapshot, error) {
	return s.store.ListExternalVolumeSnapshotsByTag(ctx, tagRef, tagUID)
}

// RecordTagVolumeSnapshots validates each snapshot and the resulting Tag update,
// then atomically stores them along with Tag.status.external_volume_snapshots.
func (s *ServiceImpl) RecordTagVolumeSnapshots(ctx context.Context, tagRef resources.TagRef, tagPrecondition store.Precondition, snapshots []*ateapi.ExternalVolumeSnapshot) (*ateapi.Tag, []*ateapi.ExternalVolumeSnapshot, error) {
	refs := make([]*ateapi.ExternalVolumeSnapshotRef, 0, len(snapshots))
	for _, snap := range snapshots {
		if errs := apivalidation.ValidateExternalVolumeSnapshot(ctx, s.gates, snap); len(errs) > 0 {
			return nil, nil, resources.ToInternalError(errs)
		}
		refs = append(refs, &ateapi.ExternalVolumeSnapshotRef{
			ExternalVolumeSnapshot: &ateapi.ObjectRef{
				Atespace: snap.GetMetadata().GetAtespace(),
				Name:     snap.GetMetadata().GetName(),
			},
			Uid: uuid.NewString(),
		})
	}
	if tag, err := s.store.GetTag(ctx, tagRef); err == nil {
		updatedTag := proto.CloneOf(tag)
		if updatedTag.Status == nil {
			updatedTag.Status = &ateapi.TagStatus{}
		}
		updatedTag.Status.ExternalVolumeSnapshots = refs
		if errs := apivalidation.ValidateTagUpdate(ctx, s.gates, field.NewPath("tag"), updatedTag, tag); len(errs) > 0 {
			return nil, nil, resources.ToInternalError(errs)
		}
	}
	return s.store.RecordTagVolumeSnapshots(ctx, tagRef, tagPrecondition, snapshots)
}

// Pass-through.
func (s *ServiceImpl) DeleteExternalVolumeSnapshot(ctx context.Context, ref resources.ExternalVolumeSnapshotRef, precondition store.Precondition) (*ateapi.ExternalVolumeSnapshot, error) {
	return s.store.DeleteExternalVolumeSnapshot(ctx, ref, precondition)
}

// UpdateExternalVolumeSnapshot applies mutate and validates the result as an
// update of the stored snapshot. Validation failures return an Internal error.
func (s *ServiceImpl) UpdateExternalVolumeSnapshot(ctx context.Context, ref resources.ExternalVolumeSnapshotRef, precondition store.Precondition, mutate func(*ateapi.ExternalVolumeSnapshot) error) (*ateapi.ExternalVolumeSnapshot, error) {
	return s.store.UpdateExternalVolumeSnapshot(ctx, ref, precondition, func(toUpdate *ateapi.ExternalVolumeSnapshot) error {
		oldVal := proto.CloneOf(toUpdate)
		if err := mutate(toUpdate); err != nil {
			return err
		}
		if errs := apivalidation.ValidateExternalVolumeSnapshotUpdate(ctx, s.gates, toUpdate, oldVal); len(errs) > 0 {
			return resources.ToInternalError(errs)
		}
		return nil
	})
}
