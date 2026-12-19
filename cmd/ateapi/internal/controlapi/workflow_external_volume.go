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
	"go.ate.dev/substrate/cmd/ateapi/internal/apivalidation"
	"go.ate.dev/substrate/cmd/ateapi/internal/defaults"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/resources"
	"go.ate.dev/substrate/internal/volume"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

func (s *RPCService) CreateExternalVolume(ctx context.Context, req *ateapi.CreateExternalVolumeRequest) (*ateapi.ExternalVolume, error) {
	inVol := req.GetExternalVolume()
	if inVol != nil {
		scrubResourceMetadataForCreate(inVol.Metadata)
		inVol.Status = nil
		defaults.Apply(inVol)
	}
	if errs := apivalidation.ValidateCreateExternalVolumeRequest(ctx, s.gates, req); len(errs) > 0 {
		return nil, resources.ToAPIError(errs)
	}

	class, err := resolveVolumeClass(ctx, s.impl, inVol.GetTemplate())
	if err != nil {
		return nil, err
	}

	volRef := resources.ExternalVolumeRef{
		Atespace: inVol.GetMetadata().GetAtespace(),
		Name:     inVol.GetMetadata().GetName(),
	}
	lease, err := s.impl.AcquireLease(ctx, "lease:externalvolume:"+volRef.Atespace+":"+volRef.Name)
	if err != nil {
		if errors.Is(err, store.ErrLeaseConflict) {
			return nil, apierror.Aborted("ExternalVolume %s is busy; retry", volRef).WithCause(err)
		}
		return nil, fmt.Errorf("while acquiring lease for ExternalVolume %s: %w", volRef, err)
	}
	defer lease.Close()
	leaseCtx := lease.Context()

	record := proto.CloneOf(inVol)
	record.Status = &ateapi.ExternalVolumeStatus{
		ManagementMode: ateapi.ExternalVolumeManagementMode_EXTERNAL_VOLUME_MANAGEMENT_MODE_MANAGED,
		State:          ateapi.ExternalVolumeState_EXTERNAL_VOLUME_STATE_PENDING,
	}

	created, err := s.impl.CreateExternalVolume(leaseCtx, record)
	if err != nil {
		if errors.Is(err, store.ErrAlreadyExists) {
			return nil, apierror.AlreadyExists("ExternalVolume %s/%s already exists",
				inVol.GetMetadata().GetAtespace(), inVol.GetMetadata().GetName()).WithCause(err)
		}
		if errors.Is(err, store.ErrFailedPrecondition) {
			return nil, apierror.FailedPrecondition("Atespace %s not found", inVol.GetMetadata().GetAtespace()).WithCause(err)
		}
		return nil, fmt.Errorf("while recording external volume: %w", err)
	}

	plugin, release, err := s.GetPlugin(leaseCtx, class.driver)
	if err != nil {
		s.cleanupPendingExternalVolume(leaseCtx, volRef, created)
		return nil, apierror.FailedPrecondition("failed to get volume plugin for driver %q (ExternalVolumeClass %q): %v",
			class.driver, class.name, err)
	}
	resp, err := callCreateVolume(leaseCtx, plugin, release, volume.CreateVolumeRequest{
		Name:          "substrate-ev-" + created.GetMetadata().GetUid(),
		CapacityBytes: inVol.GetTemplate().GetCapacityBytes(),
		Parameters:    class.params,
		MountOptions:  class.mountOptions,
	})
	if err != nil {
		s.cleanupPendingExternalVolume(leaseCtx, volRef, created)
		return nil, apierror.Internal("failed to provision ExternalVolume %s: %v", volRef, err)
	}

	csi := &ateapi.CsiVolumeStatus{
		VolumeId:      resp.VolumeID,
		DriverName:    class.driver,
		VolumeContext: resp.VolumeContext,
		MountOptions:  class.mountOptions,
	}
	if errs := apivalidation.ValidateCSIVolume(leaseCtx, field.NewPath("external_volume", "status", "csi"), csi); len(errs) > 0 {
		s.cleanupProvisionedCSI(leaseCtx, class.driver, resp.VolumeID)
		s.cleanupPendingExternalVolume(leaseCtx, volRef, created)
		return nil, resources.ToInternalError(errs)
	}

	ready, err := s.impl.UpdateExternalVolume(leaseCtx, volRef, store.PreconditionFrom(created), func(toUpdate *ateapi.ExternalVolume) error {
		if toUpdate.Status == nil {
			toUpdate.Status = &ateapi.ExternalVolumeStatus{}
		}
		toUpdate.Status.Csi = csi
		toUpdate.Status.State = ateapi.ExternalVolumeState_EXTERNAL_VOLUME_STATE_READY
		return nil
	})
	if err != nil {
		s.cleanupProvisionedCSI(leaseCtx, class.driver, resp.VolumeID)
		s.cleanupPendingExternalVolume(leaseCtx, volRef, created)
		return nil, fmt.Errorf("while finalizing ExternalVolume %s: %w", volRef, err)
	}
	return ready, nil
}

func (s *RPCService) cleanupProvisionedCSI(ctx context.Context, driverName, volumeID string) {
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer cancel()
	plugin, release, err := s.GetPlugin(cleanupCtx, driverName)
	if err != nil {
		slog.WarnContext(cleanupCtx, "Failed to get volume plugin while cleaning up provisioned CSI volume",
			slog.String("driver", driverName), slog.String("volume_id", volumeID), slog.Any("err", err))
		return
	}
	if err := callDeleteVolume(cleanupCtx, plugin, release, volumeID); err != nil && status.Code(err) != codes.NotFound {
		slog.WarnContext(cleanupCtx, "Failed to delete provisioned CSI volume after error",
			slog.String("driver", driverName), slog.String("volume_id", volumeID), slog.Any("err", err))
	}
}

func (s *RPCService) cleanupPendingExternalVolume(ctx context.Context, volRef resources.ExternalVolumeRef, created *ateapi.ExternalVolume) {
	if _, err := s.impl.DeleteExternalVolume(ctx, volRef, store.PreconditionFrom(created)); err != nil && !errors.Is(err, store.ErrNotFound) {
		slog.WarnContext(ctx, "Failed to clean up pending ExternalVolume after provisioning error",
			slog.String("external_volume", volRef.String()), slog.Any("err", err))
	}
}

func (s *RPCService) DeleteExternalVolume(ctx context.Context, req *ateapi.DeleteExternalVolumeRequest) (*ateapi.ExternalVolume, error) {
	if errs := apivalidation.ValidateDeleteExternalVolumeRequest(ctx, s.gates, req); len(errs) > 0 {
		return nil, resources.ToAPIError(errs)
	}

	volRef := resources.ExternalVolumeRefFromObjectRef(req.GetExternalVolume())
	lease, err := s.impl.AcquireLease(ctx, "lease:externalvolume:"+volRef.Atespace+":"+volRef.Name)
	if err != nil {
		if errors.Is(err, store.ErrLeaseConflict) {
			return nil, apierror.Aborted("ExternalVolume %s is busy; retry", volRef).WithCause(err)
		}
		return nil, fmt.Errorf("while acquiring lease for ExternalVolume %s: %w", volRef, err)
	}
	defer lease.Close()
	leaseCtx := lease.Context()

	stored, err := s.impl.GetExternalVolume(leaseCtx, volRef)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, apierror.NotFound("ExternalVolume %s not found", volRef).WithCause(err)
		}
		return nil, fmt.Errorf("while getting ExternalVolume %s: %w", volRef, err)
	}

	precond := toPreconditions(req.GetOptions())
	if err := precond.Check(stored.GetMetadata()); err != nil {
		return nil, apierror.Aborted("ExternalVolume %s precondition failed: %v", volRef, err).WithCause(err)
	}

	st := stored.GetStatus()
	if st.GetOwnerActorUid() != "" {
		return nil, apierror.FailedPrecondition("ExternalVolume %s is owned by actor %s/%s and is deleted with its actor",
			volRef, st.GetOwnerActor().GetAtespace(), st.GetOwnerActor().GetName())
	}
	if refs := st.GetRefs(); len(refs) > 0 {
		first := refs[0]
		return nil, apierror.FailedPrecondition("ExternalVolume %s is still referenced by %d actor(s), including %s/%s",
			volRef, len(refs), first.GetActor().GetAtespace(), first.GetActor().GetName())
	}

	deleting := stored
	if st.GetState() != ateapi.ExternalVolumeState_EXTERNAL_VOLUME_STATE_DELETING {
		deleting, err = s.impl.UpdateExternalVolume(leaseCtx, volRef, store.PreconditionFrom(stored), func(toUpdate *ateapi.ExternalVolume) error {
			if toUpdate.Status == nil {
				toUpdate.Status = &ateapi.ExternalVolumeStatus{}
			}
			if len(toUpdate.Status.GetRefs()) > 0 {
				return apierror.FailedPrecondition("ExternalVolume %s is still referenced by %d actor(s)", volRef, len(toUpdate.Status.GetRefs()))
			}
			toUpdate.Status.State = ateapi.ExternalVolumeState_EXTERNAL_VOLUME_STATE_DELETING
			return nil
		})
		if err != nil {
			if errors.Is(err, store.ErrVersionConflict) || errors.Is(err, store.ErrUIDConflict) {
				return nil, apierror.Aborted("ExternalVolume %s changed concurrently; retry delete", volRef).WithCause(err)
			}
			return nil, err
		}
	}

	if deleting.GetStatus().GetManagementMode() == ateapi.ExternalVolumeManagementMode_EXTERNAL_VOLUME_MANAGEMENT_MODE_MANAGED {
		if csi := deleting.GetStatus().GetCsi(); csi != nil {
			plugin, release, err := s.GetPlugin(leaseCtx, csi.GetDriverName())
			if err != nil {
				return nil, apierror.FailedPrecondition("failed to get volume plugin for driver %q: %v", csi.GetDriverName(), err)
			}
			if err := callDeleteVolume(leaseCtx, plugin, release, csi.GetVolumeId()); err != nil && status.Code(err) != codes.NotFound {
				return nil, apierror.Internal("failed to delete CSI volume %q for ExternalVolume %s: %v", csi.GetVolumeId(), volRef, err)
			}
		}
	}

	deleted, err := s.impl.DeleteExternalVolume(leaseCtx, volRef, store.PreconditionFrom(deleting))
	if err != nil {
		if errors.Is(err, store.ErrVersionConflict) || errors.Is(err, store.ErrUIDConflict) {
			return nil, apierror.Aborted("ExternalVolume %s changed concurrently during delete; retry", volRef).WithCause(err)
		}
		if errors.Is(err, store.ErrNotFound) {
			return nil, apierror.NotFound("ExternalVolume %s not found", volRef).WithCause(err)
		}
		return nil, fmt.Errorf("while deleting ExternalVolume %s: %w", volRef, err)
	}
	return deleted, nil
}
