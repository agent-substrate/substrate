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
	"go.ate.dev/substrate/cmd/ateapi/internal/defaults"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/resources"
	"google.golang.org/protobuf/proto"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

func (s *RPCService) CreateExternalVolumeReferencePolicy(ctx context.Context, req *ateapi.CreateExternalVolumeReferencePolicyRequest) (*ateapi.ReferencePolicy, error) {
	policy := req.GetReferencePolicy()
	if policy != nil {
		scrubResourceMetadataForCreate(policy.Metadata)
		defaults.Apply(policy)
	}
	if errs := apivalidation.ValidateCreateExternalVolumeReferencePolicyRequest(ctx, s.gates, req); len(errs) > 0 {
		return nil, resources.ToAPIError(errs)
	}
	return s.impl.CreateExternalVolumeReferencePolicy(ctx, resources.ExternalVolumeRefFromObjectRef(req.GetExternalVolume()), policy)
}

func (s *ServiceImpl) CreateExternalVolumeReferencePolicy(ctx context.Context, volumeRef resources.ExternalVolumeRef, policy *ateapi.ReferencePolicy) (*ateapi.ReferencePolicy, error) {
	created, err := s.store.CreateExternalVolumeReferencePolicy(ctx, volumeRef, policy)
	return mapReferencePolicyWrite(volumeRef, created, err)
}

func (s *RPCService) GetExternalVolumeReferencePolicy(ctx context.Context, req *ateapi.GetExternalVolumeReferencePolicyRequest) (*ateapi.ReferencePolicy, error) {
	if errs := apivalidation.ValidateGetExternalVolumeReferencePolicyRequest(ctx, s.gates, req); len(errs) > 0 {
		return nil, resources.ToAPIError(errs)
	}
	return s.impl.GetExternalVolumeReferencePolicy(ctx, resources.ExternalVolumeRefFromObjectRef(req.GetExternalVolume()))
}

func (s *ServiceImpl) GetExternalVolumeReferencePolicy(ctx context.Context, volumeRef resources.ExternalVolumeRef) (*ateapi.ReferencePolicy, error) {
	policy, err := s.store.GetExternalVolumeReferencePolicy(ctx, volumeRef)
	if errors.Is(err, store.ErrNotFound) {
		return nil, apierror.NotFound("ReferencePolicy for ExternalVolume %s not found", volumeRef).WithCause(err)
	}
	if err != nil {
		return nil, fmt.Errorf("while getting ExternalVolume reference policy: %w", err)
	}
	return policy, nil
}

func (s *RPCService) UpdateExternalVolumeReferencePolicy(ctx context.Context, req *ateapi.UpdateExternalVolumeReferencePolicyRequest) (*ateapi.ReferencePolicy, error) {
	policy := req.GetReferencePolicy()
	if policy != nil {
		scrubResourceMetadataForUpdate(policy.Metadata)
	}
	if errs := apivalidation.ValidateUpdateExternalVolumeReferencePolicyRequest(ctx, s.gates, req); len(errs) > 0 {
		return nil, resources.ToAPIError(errs)
	}
	volumeRef := resources.ExternalVolumeRefFromObjectRef(req.GetExternalVolume())
	return s.impl.UpdateExternalVolumeReferencePolicy(ctx, volumeRef, store.PreconditionFrom(policy), func(toUpdate *ateapi.ReferencePolicy) error {
		metadata := toUpdate.GetMetadata()
		proto.Reset(toUpdate)
		proto.Merge(toUpdate, policy)
		toUpdate.Metadata = metadata
		return nil
	})
}

func (s *ServiceImpl) UpdateExternalVolumeReferencePolicy(ctx context.Context, volumeRef resources.ExternalVolumeRef, precondition store.Precondition, mutate func(*ateapi.ReferencePolicy) error) (*ateapi.ReferencePolicy, error) {
	updated, err := s.store.UpdateExternalVolumeReferencePolicy(ctx, volumeRef, precondition, func(toUpdate *ateapi.ReferencePolicy) error {
		oldVal := proto.CloneOf(toUpdate)
		if err := mutate(toUpdate); err != nil {
			return err
		}
		defaults.Apply(toUpdate)
		if errs := apivalidation.ValidateReferencePolicyUpdate(ctx, s.gates, field.NewPath("reference_policy"), toUpdate, oldVal); len(errs) > 0 {
			return resources.ToAPIError(errs)
		}
		return nil
	})
	return mapReferencePolicyWrite(volumeRef, updated, err)
}

func (s *RPCService) DeleteExternalVolumeReferencePolicy(ctx context.Context, req *ateapi.DeleteExternalVolumeReferencePolicyRequest) (*ateapi.ReferencePolicy, error) {
	if errs := apivalidation.ValidateDeleteExternalVolumeReferencePolicyRequest(ctx, s.gates, req); len(errs) > 0 {
		return nil, resources.ToAPIError(errs)
	}
	return s.impl.DeleteExternalVolumeReferencePolicy(ctx, resources.ExternalVolumeRefFromObjectRef(req.GetExternalVolume()), toPreconditions(req.GetOptions()))
}

func (s *ServiceImpl) DeleteExternalVolumeReferencePolicy(ctx context.Context, volumeRef resources.ExternalVolumeRef, precondition store.Precondition) (*ateapi.ReferencePolicy, error) {
	deleted, err := s.store.DeleteExternalVolumeReferencePolicy(ctx, volumeRef, precondition)
	return mapReferencePolicyWrite(volumeRef, deleted, err)
}

func mapReferencePolicyWrite(volumeRef resources.ExternalVolumeRef, policy *ateapi.ReferencePolicy, err error) (*ateapi.ReferencePolicy, error) {
	switch {
	case err == nil:
		return policy, nil
	case errors.Is(err, store.ErrNotFound):
		return nil, apierror.NotFound("ReferencePolicy not found").WithCause(err)
	case errors.Is(err, store.ErrAlreadyExists):
		return nil, apierror.AlreadyExists("ReferencePolicy already exists").WithCause(err)
	case errors.Is(err, store.ErrVersionConflict):
		return nil, apierror.Aborted("ReferencePolicy version conflict").WithCause(err)
	case errors.Is(err, store.ErrUIDConflict):
		return nil, apierror.Aborted("ReferencePolicy UID conflict").WithCause(err)
	case errors.Is(err, store.ErrPreconditionRequired):
		return nil, apierror.InvalidArgument("ReferencePolicy UID and version are required").WithCause(err)
	case errors.Is(err, store.ErrFailedPrecondition):
		return nil, apierror.FailedPrecondition("ExternalVolume %s does not exist", volumeRef).WithCause(err)
	default:
		return nil, fmt.Errorf("while writing ReferencePolicy: %w", err)
	}
}
