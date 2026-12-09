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

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/apivalidation"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/resources"
)

func (s *RPCService) GetExternalVolume(ctx context.Context, req *ateapi.GetExternalVolumeRequest) (*ateapi.ExternalVolume, error) {
	if errs := apivalidation.ValidateGetExternalVolumeRequest(ctx, s.gates, req); len(errs) > 0 {
		return nil, resources.ToAPIError(errs)
	}

	volumeRef := resources.ExternalVolumeRefFromObjectRef(req.GetExternalVolume())
	volume, err := s.impl.GetExternalVolume(ctx, volumeRef)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, apierror.NotFound("ExternalVolume %s not found", volumeRef).WithCause(err)
		}
		return nil, fmt.Errorf("while getting external volume from DB: %w", err)
	}
	return volume, nil
}

func (s *ServiceImpl) GetExternalVolume(ctx context.Context, volumeRef resources.ExternalVolumeRef) (*ateapi.ExternalVolume, error) {
	return s.store.GetExternalVolume(ctx, volumeRef)
}

func (s *RPCService) ListExternalVolumes(ctx context.Context, req *ateapi.ListExternalVolumesRequest) (*ateapi.ListExternalVolumesResponse, error) {
	if errs := apivalidation.ValidateListExternalVolumesRequest(ctx, s.gates, req); len(errs) > 0 {
		return nil, resources.ToAPIError(errs)
	}

	page, err := s.impl.ListExternalVolumes(ctx, req.GetAtespace(), toStoreListOptions(req.GetOptions()))
	if err != nil {
		return nil, mapListError(fmt.Errorf("while listing external volumes in db: %w", err))
	}
	return &ateapi.ListExternalVolumesResponse{
		ExternalVolumes: page.Items,
		NextPageToken:   page.NextPageToken,
	}, nil
}

func (s *ServiceImpl) ListExternalVolumes(ctx context.Context, atespace string, opts store.ListOptions) (store.ListResponse[*ateapi.ExternalVolume], error) {
	return s.store.ListExternalVolumes(ctx, atespace, opts)
}

func (s *RPCService) ListUsableExternalVolumes(ctx context.Context, req *ateapi.ListUsableExternalVolumesRequest) (*ateapi.ListUsableExternalVolumesResponse, error) {
	if errs := apivalidation.ValidateListUsableExternalVolumesRequest(ctx, s.gates, req); len(errs) > 0 {
		return nil, resources.ToAPIError(errs)
	}
	page, err := s.impl.ListUsableExternalVolumes(ctx, req.GetAtespace().GetName(), toStoreListOptions(req.GetOptions()))
	if err != nil {
		return nil, mapListError(fmt.Errorf("while listing usable external volumes in db: %w", err))
	}
	resp := &ateapi.ListUsableExternalVolumesResponse{NextPageToken: page.NextPageToken}
	for _, ref := range page.Items {
		resp.ExternalVolumes = append(resp.ExternalVolumes, &ateapi.ListUsableExternalVolumesResponse_ExternalVolume{
			ExternalVolume: &ateapi.ObjectRef{Atespace: ref.Atespace, Name: ref.Name},
		})
	}
	return resp, nil
}

func (s *ServiceImpl) ListUsableExternalVolumes(ctx context.Context, atespace string, opts store.ListOptions) (store.ListResponse[resources.ExternalVolumeRef], error) {
	return s.store.ListUsableExternalVolumes(ctx, atespace, opts)
}

func (s *ServiceImpl) CreateExternalVolume(ctx context.Context, volume *ateapi.ExternalVolume) (*ateapi.ExternalVolume, error) {
	return s.store.CreateExternalVolume(ctx, volume)
}

func (s *ServiceImpl) UpdateExternalVolume(ctx context.Context, volumeRef resources.ExternalVolumeRef, precondition store.Precondition, mutate func(toUpdate *ateapi.ExternalVolume) error) (*ateapi.ExternalVolume, error) {
	return s.store.UpdateExternalVolume(ctx, volumeRef, precondition, mutate)
}

func (s *ServiceImpl) DeleteExternalVolume(ctx context.Context, volumeRef resources.ExternalVolumeRef, precondition store.Precondition) (*ateapi.ExternalVolume, error) {
	return s.store.DeleteExternalVolume(ctx, volumeRef, precondition)
}
