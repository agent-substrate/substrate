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

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/volume"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	storagev1listers "k8s.io/client-go/listers/storage/v1"
)

// externalVolumesStatus wraps vols for ActorStatus, leaving the field unset
// when the actor has no external volumes.
func externalVolumesStatus(vols []*ateapi.ActorExternalVolumeStatus) *ateapi.ExternalVolumes {
	if len(vols) == 0 {
		return nil
	}
	return &ateapi.ExternalVolumes{Volumes: vols}
}

// externalVolumeClassGetter reads ExternalVolumeClass and CsiDriver resources
// by name. Both ServiceImpl (which reports missing resources as NotFound API
// errors) and store.Interface (which returns store.ErrNotFound) implement it.
type externalVolumeClassGetter interface {
	GetExternalVolumeClass(ctx context.Context, name string) (*ateapi.ExternalVolumeClass, error)
	GetCSIDriver(ctx context.Context, name string) (*ateapi.CsiDriver, error)
}

// volumeClass is what an external volume template resolves to: the CSI driver,
// the parameters for its CreateVolume call, its mount options, and a label
// that names the class in errors.
type volumeClass struct {
	driver       string
	params       map[string]string
	mountOptions []string
	label        string
}

// resolveVolumeClass resolves the class of an external volume template from
// external_volume_class when it is set, otherwise from the Kubernetes
// StorageClass named by storage_class_name.
func resolveVolumeClass(ctx context.Context, classes externalVolumeClassGetter, scLister storagev1listers.StorageClassLister, tmpl *ateapi.ExternalVolumeTemplate) (volumeClass, error) {
	if ref := tmpl.GetExternalVolumeClass(); ref != nil {
		driver, params, mountOptions, err := resolveExternalVolumeClass(ctx, classes, ref)
		if err != nil {
			return volumeClass{}, err
		}
		return volumeClass{driver: driver, params: params, mountOptions: mountOptions, label: fmt.Sprintf("ExternalVolumeClass %q", ref.GetName())}, nil
	}

	scName := tmpl.GetStorageClassName()
	if scName == "" {
		return volumeClass{}, apierror.FailedPrecondition("external volume template sets neither external_volume_class nor storage_class_name")
	}
	sc, err := scLister.Get(scName)
	if err != nil {
		if k8serrors.IsNotFound(err) {
			return volumeClass{}, apierror.FailedPrecondition("StorageClass %q not found", scName).WithCause(err)
		}
		return volumeClass{}, apierror.Internal("failed to get StorageClass %q: %v", scName, err)
	}
	return volumeClass{driver: sc.Provisioner, params: sc.Parameters, mountOptions: sc.MountOptions, label: fmt.Sprintf("StorageClass %q", scName)}, nil
}

// resolveExternalVolumeClass returns the driver, CreateVolume parameters, and
// mount options of the ExternalVolumeClass that ref names. A missing class is a
// FailedPrecondition: the template is valid, but the class it names does not
// exist yet or was deleted.
func resolveExternalVolumeClass(ctx context.Context, classes externalVolumeClassGetter, ref *ateapi.ObjectRef) (driver string, params map[string]string, mountOptions []string, err error) {
	class, err := classes.GetExternalVolumeClass(ctx, ref.GetName())
	if err != nil {
		if errors.Is(err, store.ErrNotFound) || apierror.Code(err) == codes.NotFound {
			return "", nil, nil, apierror.FailedPrecondition("ExternalVolumeClass %q not found", ref.GetName()).WithCause(err)
		}
		return "", nil, nil, fmt.Errorf("failed to get ExternalVolumeClass %q: %w", ref.GetName(), err)
	}
	csiCfg := class.GetCsi()
	if csiCfg == nil {
		return "", nil, nil, apierror.FailedPrecondition("ExternalVolumeClass %q does not configure a CSI driver", ref.GetName())
	}
	driverRef := csiCfg.GetCsiDriver().GetName()
	if driverRef == "" {
		return "", nil, nil, apierror.FailedPrecondition("ExternalVolumeClass %q does not reference a CsiDriver", ref.GetName())
	}
	csiDriver, err := classes.GetCSIDriver(ctx, driverRef)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) || apierror.Code(err) == codes.NotFound {
			return "", nil, nil, apierror.FailedPrecondition("CsiDriver %q referenced by ExternalVolumeClass %q not found", driverRef, ref.GetName()).WithCause(err)
		}
		return "", nil, nil, fmt.Errorf("failed to get CsiDriver %q for ExternalVolumeClass %q: %w", driverRef, ref.GetName(), err)
	}
	return csiDriver.GetDriverName(), csiCfg.GetParameters(), csiCfg.GetMountOptions(), nil
}

// initialExternalVolumes constructs the actor's volume objects before volume
// creation. A volume has no storage volume ID until it is provisioned.
func initialExternalVolumes(ctx context.Context, classes externalVolumeClassGetter, scLister storagev1listers.StorageClassLister, template *ateapi.ActorTemplate) ([]*ateapi.ActorExternalVolumeStatus, error) {
	if template == nil {
		return nil, apierror.InvalidArgument("template is required")
	}
	var volumes []*ateapi.ActorExternalVolumeStatus
	for _, vol := range template.GetVolumes() {
		if ext := vol.GetExternal().GetTemplate(); ext != nil {
			class, err := resolveVolumeClass(ctx, classes, scLister, ext)
			if err != nil {
				return nil, err
			}

			volumes = append(volumes, &ateapi.ActorExternalVolumeStatus{
				Name:         vol.GetName(),
				VolumeType:   class.driver,
				MountOptions: class.mountOptions,
			})
		}
	}
	return volumes, nil
}

// createActorVolumes provisions the external volumes in volumesToCreate that have no storage volume ID, using the provided volume plugin.
// It returns the list of external volumes (with storage IDs), or an error if any creation fails.
// Any volumes processed before or during a failure are returned alongside the error so they can be persisted on the actor.
func createActorVolumes(ctx context.Context, registry VolumePluginRegistry, classes externalVolumeClassGetter, scLister storagev1listers.StorageClassLister, actorUID string, template *ateapi.ActorTemplate, volumesToCreate []*ateapi.ActorExternalVolumeStatus) (resultVolumes []*ateapi.ActorExternalVolumeStatus, err error) {
	resultVolumes = make([]*ateapi.ActorExternalVolumeStatus, 0, len(volumesToCreate))

	var currentIdx int
	defer func() {
		if err != nil {
			// If we encounter an error, append the rest of the volumes to the result with the last
			// known state. This allows the caller to persist the state of the volumes.
			resultVolumes = append(resultVolumes, volumesToCreate[currentIdx:]...)
		}
	}()

	for idx, vol := range volumesToCreate {
		currentIdx = idx

		var specVol *ateapi.Volume
		volName := vol.GetName()
		for _, tVol := range template.GetVolumes() {
			if tVol.GetName() == volName {
				specVol = tVol
				break
			}
		}
		if specVol == nil || specVol.GetExternal().GetTemplate() == nil {
			return resultVolumes, apierror.NotFound("volume %q not found in template", volName)
		}

		if vol.GetStorageVolumeId() != "" {
			resultVolumes = append(resultVolumes, vol)
			continue
		}

		actVolID := actorVolumeID(actorUID, volName)

		class, err := resolveVolumeClass(ctx, classes, scLister, specVol.GetExternal().GetTemplate())
		if err != nil {
			return resultVolumes, err
		}

		if class.driver != vol.GetVolumeType() {
			return resultVolumes, apierror.FailedPrecondition("volume %q has mismatched type %q (expected %q from %s)", volName, vol.GetVolumeType(), class.driver, class.label)
		}

		plugin, err := registry.GetPlugin(ctx, vol.GetVolumeType())
		if err != nil {
			return resultVolumes, apierror.FailedPrecondition("failed to get volume plugin for driver %q (%s): %v", class.driver, class.label, err)
		}

		resp, volErr := plugin.CreateVolume(ctx, volume.CreateVolumeRequest{
			Name:          actVolID,
			CapacityBytes: specVol.GetExternal().GetTemplate().GetCapacityBytes(),
			Parameters:    class.params,
			MountOptions:  class.mountOptions,
		})
		if volErr != nil {
			return resultVolumes, apierror.Internal("failed to create volume %q: %v", specVol.GetName(), volErr)
		}

		if resp.VolumeID == "" {
			// An empty ID would read as not yet provisioned and be created again.
			return resultVolumes, apierror.Internal("volume plugin returned no ID for volume %q", specVol.GetName())
		}

		resultVolumes = append(resultVolumes, &ateapi.ActorExternalVolumeStatus{
			Name:            volName,
			StorageVolumeId: resp.VolumeID,
			VolumeType:      class.driver,
			VolumeContext:   resp.VolumeContext,
			MountOptions:    class.mountOptions,
		})
	}
	return resultVolumes, nil
}

// deleteActorVolumes deletes all external volumes in the list.
func deleteActorVolumes(ctx context.Context, registry VolumePluginRegistry, actorUID string, volumes []*ateapi.ActorExternalVolumeStatus) error {
	if actorUID == "" {
		return errors.New("actorUID is required")
	}
	var errs []error
	for _, vol := range volumes {
		volID := vol.GetStorageVolumeId()
		if volID == "" {
			// If the volume hasn't been successfully created yet, it's possible
			// that it doesn't have a storage volume ID. In that case, fallback
			// to the original requested volID.
			volID = actorVolumeID(actorUID, vol.GetName())
		}
		// TODO: Standardize volume plugin lookup and error handling across control plane
		// and worker plane (e.g. via a shared helper).
		plugin, err := registry.GetPlugin(ctx, vol.GetVolumeType())
		if err != nil {
			errs = append(errs, fmt.Errorf("failed to get volume plugin for %q: %w", vol.GetVolumeType(), err))
			continue
		}
		if err := plugin.DeleteVolume(ctx, volID); err != nil {
			if status.Code(err) == codes.NotFound {
				slog.WarnContext(ctx, "Volume not found during delete, assuming already deleted", slog.String("volume_id", volID))
				continue
			}
			errs = append(errs, fmt.Errorf("failed to delete volume %q: %w", volID, err))
		}
	}
	return errors.Join(errs...)
}

// getMountedActorVolumes filters the actor's volumes and returns only those that are declared and mounted in the ActorTemplate.
func getMountedActorVolumes(ctx context.Context, ref *ateapi.ObjectRef, volumes []*ateapi.ActorExternalVolumeStatus, template *ateapi.ActorTemplate) []*ateapi.ActorExternalVolumeStatus {
	var mounted []*ateapi.ActorExternalVolumeStatus
	for _, vol := range volumes {
		// Find the corresponding volume in the ActorTemplate to check if it's mounted
		var matchedTemplateVol *ateapi.Volume
		for _, tVol := range template.GetVolumes() {
			if vol.GetName() == tVol.GetName() {
				matchedTemplateVol = tVol
				break
			}
		}

		if matchedTemplateVol == nil {
			slog.WarnContext(ctx, "Volume not found in template, skipping", slog.String("volume_id", vol.GetStorageVolumeId()))
			continue
		}

		if !isVolumeMounted(matchedTemplateVol.GetName(), template) {
			slog.InfoContext(ctx, "Volume not mounted in template, skipping", slog.String("volume_id", vol.GetStorageVolumeId()))
			continue
		}
		mounted = append(mounted, vol)
	}
	return mounted
}

func actorVolumeID(actorUID string, volumeName string) string {
	return fmt.Sprintf("substrate-%s-%s", actorUID, volumeName)
}

// detachActorVolumes detaches all mounted external volumes for an actor from its assigned node.
func detachActorVolumes(ctx context.Context, registry VolumePluginRegistry, actor *ateapi.Actor, template *ateapi.ActorTemplate, action string) error {
	node := actor.GetStatus().GetAssignedNode()
	if node == "" {
		slog.WarnContext(ctx, fmt.Sprintf("Actor has no assigned node during %s, skipping detach volumes", action), slog.String("actor_id", actor.GetMetadata().GetName()))
		return nil
	}

	ref := &ateapi.ObjectRef{Atespace: actor.GetMetadata().GetAtespace(), Name: actor.GetMetadata().GetName()}
	// If the template is available, only detach volumes that are actively mounted
	// in the template's containers. If the template is missing/deleted, fall back to
	// attempting detachment for all external volumes recorded on the actor so we do
	// not orphan attached disks on the worker node.
	volumesToDetach := actor.GetStatus().GetExternalVolumes().GetVolumes()
	if template != nil {
		volumesToDetach = getMountedActorVolumes(ctx, ref, actor.GetStatus().GetExternalVolumes().GetVolumes(), template)
	}
	// Collect errors for all volumes to detach, but continue processing so we attempt to detach all volumes.
	var errs []error
	for _, vol := range volumesToDetach {
		// StorageVolumeId is only populated once the volume is provisioned.
		// Skip volumes that were never created (e.g. creation failed).
		if vol.GetStorageVolumeId() == "" {
			slog.WarnContext(ctx, "Volume has no storage volume ID, skipping detach", slog.String("volume_name", vol.GetName()), slog.String("actor_id", actor.GetMetadata().GetName()))
			continue
		}
		slog.InfoContext(ctx, "Detaching volume from node", slog.String("volume_id", vol.GetStorageVolumeId()), slog.String("node", node))
		plugin, err := registry.GetPlugin(ctx, vol.GetVolumeType())
		if err != nil {
			errs = append(errs, fmt.Errorf("failed to get volume plugin for %q: %w", vol.GetVolumeType(), err))
			continue
		}
		if err := plugin.DetachVolume(ctx, vol.GetStorageVolumeId(), node); err != nil {
			if status.Code(err) == codes.NotFound {
				slog.WarnContext(ctx, "Volume not found during detach, assuming already detached", slog.String("volume_id", vol.GetStorageVolumeId()), slog.String("node", node))
				continue
			}
			errs = append(errs, fmt.Errorf("failed to detach volume %q from node %q: %w", vol.GetStorageVolumeId(), node, err))
		}
	}
	return errors.Join(errs...)
}
