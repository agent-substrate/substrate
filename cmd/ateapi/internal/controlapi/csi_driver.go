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
	"maps"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/apivalidation"
	"go.ate.dev/substrate/cmd/ateapi/internal/defaults"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/resources"
	"google.golang.org/protobuf/proto"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

func (s *RPCService) CreateCsiDriver(ctx context.Context, req *ateapi.CreateCsiDriverRequest) (*ateapi.CsiDriver, error) {
	in := proto.CloneOf(req.GetCsiDriver())
	if in != nil {
		scrubResourceMetadataForCreate(in.Metadata)
		defaults.Apply(in)
	}
	if errs := apivalidation.ValidateCreateCSIDriverRequest(ctx, s.gates, &ateapi.CreateCsiDriverRequest{CsiDriver: in}); len(errs) > 0 {
		return nil, resources.ToAPIError(errs)
	}
	return s.impl.CreateCSIDriver(ctx, in)
}

func (s *ServiceImpl) CreateCSIDriver(ctx context.Context, driver *ateapi.CsiDriver) (*ateapi.CsiDriver, error) {
	stored, err := s.store.CreateCSIDriver(ctx, driver)
	if errors.Is(err, store.ErrDriverNameAlreadyExists) {
		return nil, apierror.FailedPrecondition("CsiDriver for driver_name %q already exists", driver.GetDriverName())
	}
	if errors.Is(err, store.ErrAlreadyExists) {
		return nil, apierror.AlreadyExists("CsiDriver %q already exists", driver.GetMetadata().GetName())
	}
	if err != nil {
		return nil, fmt.Errorf("while recording csi driver: %w", err)
	}
	return stored, nil
}

func (s *RPCService) GetCsiDriver(ctx context.Context, req *ateapi.GetCsiDriverRequest) (*ateapi.CsiDriver, error) {
	if errs := apivalidation.ValidateGetCSIDriverRequest(ctx, s.gates, req); len(errs) > 0 {
		return nil, resources.ToAPIError(errs)
	}
	return s.impl.GetCSIDriver(ctx, req.GetCsiDriver().GetName())
}

func (s *ServiceImpl) GetCSIDriver(ctx context.Context, name string) (*ateapi.CsiDriver, error) {
	driver, err := s.store.GetCSIDriver(ctx, name)
	if errors.Is(err, store.ErrNotFound) {
		return nil, apierror.NotFound("CsiDriver %s not found", name)
	}
	if err != nil {
		return nil, fmt.Errorf("while getting csi driver from DB: %w", err)
	}
	return driver, nil
}

func (s *ServiceImpl) GetCSIDriverByDriverName(ctx context.Context, driverName string) (*ateapi.CsiDriver, error) {
	return s.store.GetCSIDriverByDriverName(ctx, driverName)
}

func (s *RPCService) ListCsiDrivers(ctx context.Context, req *ateapi.ListCsiDriversRequest) (*ateapi.ListCsiDriversResponse, error) {
	if errs := apivalidation.ValidateListCSIDriversRequest(ctx, s.gates, req); len(errs) > 0 {
		return nil, resources.ToAPIError(errs)
	}
	page, err := s.impl.ListCSIDrivers(ctx, toStoreListOptions(req.GetOptions()))
	if err != nil {
		return nil, err
	}
	return &ateapi.ListCsiDriversResponse{
		CsiDrivers:    page.Items,
		NextPageToken: page.NextPageToken,
	}, nil
}

func (s *ServiceImpl) ListCSIDrivers(ctx context.Context, opts store.ListOptions) (store.ListResponse[*ateapi.CsiDriver], error) {
	page, err := s.store.ListCSIDrivers(ctx, opts)
	if err != nil {
		return page, mapListError(fmt.Errorf("while listing csi drivers in db: %w", err))
	}
	return page, nil
}

func (s *RPCService) UpdateCsiDriver(ctx context.Context, req *ateapi.UpdateCsiDriverRequest) (*ateapi.CsiDriver, error) {
	in := proto.CloneOf(req.GetCsiDriver())
	if in != nil {
		scrubResourceMetadataForUpdate(in.Metadata)
	}
	if errs := apivalidation.ValidateUpdateCSIDriverRequest(ctx, s.gates, &ateapi.UpdateCsiDriverRequest{CsiDriver: in}); len(errs) > 0 {
		return nil, resources.ToAPIError(errs)
	}
	return s.impl.UpdateCSIDriver(ctx, in.GetMetadata().GetName(), store.PreconditionFrom(in), func(toUpdate *ateapi.CsiDriver) error {
		metadata := toUpdate.GetMetadata()
		metadata.Annotations = maps.Clone(in.GetMetadata().GetAnnotations())
		proto.Reset(toUpdate)
		proto.Merge(toUpdate, in)
		toUpdate.Metadata = metadata
		defaults.Apply(toUpdate)
		return nil
	})
}

func (s *ServiceImpl) UpdateCSIDriver(ctx context.Context, name string, precondition store.Precondition, mutate func(toUpdate *ateapi.CsiDriver) error) (*ateapi.CsiDriver, error) {
	updated, err := s.store.UpdateCSIDriver(ctx, name, precondition, func(toUpdate *ateapi.CsiDriver) error {
		oldVal := proto.CloneOf(toUpdate)
		if mutate != nil {
			if err := mutate(toUpdate); err != nil {
				return err
			}
		}
		if errs := apivalidation.ValidateCSIDriverUpdate(ctx, s.gates, field.NewPath("csi_driver"), toUpdate, oldVal); len(errs) > 0 {
			return resources.ToAPIError(errs)
		}
		return nil
	})
	switch {
	case err == nil:
		return updated, nil
	case errors.Is(err, store.ErrNotFound):
		return nil, apierror.NotFound("CsiDriver %s not found", name)
	case errors.Is(err, store.ErrPreconditionRequired):
		return nil, apierror.InvalidArgument("while updating csi driver %s: %v", name, err)
	case errors.Is(err, store.ErrUIDConflict):
		return nil, apierror.Aborted("CsiDriver %s does not have uid %s", name, precondition.UID)
	case errors.Is(err, store.ErrVersionConflict):
		return nil, apierror.Aborted("concurrent update conflict, please retry")
	default:
		return nil, fmt.Errorf("while updating csi driver: %w", err)
	}
}

func (s *RPCService) DeleteCsiDriver(ctx context.Context, req *ateapi.DeleteCsiDriverRequest) (*ateapi.CsiDriver, error) {
	if errs := apivalidation.ValidateDeleteCSIDriverRequest(ctx, s.gates, req); len(errs) > 0 {
		return nil, resources.ToAPIError(errs)
	}
	return s.impl.DeleteCSIDriver(ctx, req.GetCsiDriver().GetName(), toPreconditions(req.GetOptions()))
}

func (s *ServiceImpl) DeleteCSIDriver(ctx context.Context, name string, precondition store.Precondition) (*ateapi.CsiDriver, error) {
	deleted, err := s.store.DeleteCSIDriver(ctx, name, precondition)
	switch {
	case err == nil:
		return deleted, nil
	case errors.Is(err, store.ErrNotFound):
		return nil, apierror.NotFound("CsiDriver %s not found", name)
	case errors.Is(err, store.ErrUIDConflict):
		return nil, apierror.Aborted("CsiDriver %s does not have uid %s", name, precondition.UID)
	case errors.Is(err, store.ErrVersionConflict):
		return nil, apierror.Aborted("concurrent update conflict, please retry")
	default:
		return nil, fmt.Errorf("while deleting csi driver from DB: %w", err)
	}
}
