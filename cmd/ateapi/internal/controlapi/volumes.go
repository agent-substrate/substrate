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
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/apivalidation"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/resources"
	"go.ate.dev/substrate/internal/volume"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/util/validation/field"
	storagev1listers "k8s.io/client-go/listers/storage/v1"
)

// externalVolumeStore keeps the ExternalVolume that records each volume
// provisioned for an actor.
type externalVolumeStore interface {
	CreateExternalVolume(ctx context.Context, volume *ateapi.ExternalVolume) (*ateapi.ExternalVolume, error)
	GetExternalVolume(ctx context.Context, volumeRef resources.ExternalVolumeRef) (*ateapi.ExternalVolume, error)
	DeleteExternalVolume(ctx context.Context, volumeRef resources.ExternalVolumeRef, precondition store.Precondition) (*ateapi.ExternalVolume, error)
}

// externalVolumesStatus wraps vols for ActorStatus, leaving the field unset
// when the actor has no external volumes.
func externalVolumesStatus(vols []*ateapi.ActorExternalVolumeStatus) *ateapi.ExternalVolumes {
	if len(vols) == 0 {
		return nil
	}
	return &ateapi.ExternalVolumes{Volumes: vols}
}

// initialExternalVolumes constructs the actor's volume objects before volume
// creation. A volume has no storage volume ID until it is provisioned.
func initialExternalVolumes(ctx context.Context, scLister storagev1listers.StorageClassLister, template *ateapi.ActorTemplate) ([]*ateapi.ActorExternalVolumeStatus, error) {
	if template == nil {
		return nil, apierror.InvalidArgument("template is required")
	}
	var volumes []*ateapi.ActorExternalVolumeStatus
	for _, vol := range template.GetVolumes() {
		if vol.GetExternal().GetTemplate() != nil {
			scName := vol.GetExternal().GetTemplate().GetStorageClassName()
			sc, err := scLister.Get(scName)
			if err != nil {
				if k8serrors.IsNotFound(err) {
					return nil, apierror.FailedPrecondition("StorageClass %q not found", scName).WithCause(err)
				}
				return nil, apierror.Internal("failed to get StorageClass %q: %v", scName, err)
			}

			volumes = append(volumes, &ateapi.ActorExternalVolumeStatus{
				Name:       vol.GetName(),
				VolumeType: sc.Provisioner,
			})
		}
	}
	return volumes, nil
}

// createActorVolumes provisions the external volumes in volumesToCreate that
// have no storage volume ID, using the provided volume plugin. It returns the
// list of external volumes (with storage IDs), or an error if any creation
// fails. Any volumes processed before or during a failure are returned
// alongside the error so they can be persisted on the actor.
func createActorVolumes(ctx context.Context, registry VolumePluginRegistry, scLister storagev1listers.StorageClassLister, actorUID string, template *ateapi.ActorTemplate, volumesToCreate []*ateapi.ActorExternalVolumeStatus) (resultVolumes []*ateapi.ActorExternalVolumeStatus, err error) {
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

		scName := specVol.GetExternal().GetTemplate().GetStorageClassName()
		sc, err := scLister.Get(scName)
		if err != nil {
			if k8serrors.IsNotFound(err) {
				return resultVolumes, apierror.FailedPrecondition("StorageClass %q not found", scName).WithCause(err)
			}
			return resultVolumes, apierror.Internal("failed to get StorageClass %q: %v", scName, err)
		}

		if sc.Provisioner != vol.GetVolumeType() {
			return resultVolumes, apierror.FailedPrecondition("volume %q has mismatched type %q (expected %q from StorageClass %q)", volName, vol.GetVolumeType(), sc.Provisioner, scName)
		}

		plugin, release, err := registry.GetPlugin(ctx, vol.GetVolumeType())
		if err != nil {
			return resultVolumes, apierror.FailedPrecondition("failed to get volume plugin for driver %q (StorageClass %q): %v", sc.Provisioner, scName, err)
		}

		resp, volErr := callCreateVolume(ctx, plugin, release, volume.CreateVolumeRequest{
			Name:          actVolID,
			CapacityBytes: specVol.GetExternal().GetTemplate().GetCapacityBytes(),
			Parameters:    sc.Parameters,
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
			VolumeType:      sc.Provisioner,
			VolumeContext:   resp.VolumeContext,
		})
	}
	return resultVolumes, nil
}

// needsExternalVolumeRecord reports whether vol is provisioned but names no
// ExternalVolume yet.
func needsExternalVolumeRecord(vol *ateapi.ActorExternalVolumeStatus) bool {
	return vol.GetStorageVolumeId() != "" && vol.GetExternalVolume() == nil
}

// recordActorVolumes records each provisioned volume that names no
// ExternalVolume yet as one in the actor's atespace. The caller stores the
// volume's ID on the actor first, so a volume without an ID has no record. It
// returns the volumes with the records named, including those recorded before
// a failure, so they can be persisted on the actor.
func recordActorVolumes(ctx context.Context, volumeStore externalVolumeStore, actor *ateapi.Actor, volumes []*ateapi.ActorExternalVolumeStatus) ([]*ateapi.ActorExternalVolumeStatus, error) {
	resultVolumes := slices.Clone(volumes)
	for i, vol := range volumes {
		if !needsExternalVolumeRecord(vol) {
			continue
		}
		record := &ateapi.ExternalVolume{
			Metadata: &ateapi.ResourceMetadata{
				Atespace: actor.GetMetadata().GetAtespace(),
				Name:     provisionedExternalVolumeName(actor.GetMetadata().GetUid(), vol.GetName()),
			},
			Status: &ateapi.ExternalVolumeStatus{Csi: &ateapi.CSIVolume{
				VolumeId:      vol.GetStorageVolumeId(),
				DriverName:    vol.GetVolumeType(),
				VolumeContext: vol.GetVolumeContext(),
			}},
		}
		if err := recordExternalVolume(ctx, volumeStore, record); err != nil {
			return resultVolumes, err
		}
		recorded := proto.CloneOf(vol)
		recorded.ExternalVolume = &ateapi.ObjectRef{Atespace: record.GetMetadata().GetAtespace(), Name: record.GetMetadata().GetName()}
		resultVolumes[i] = recorded
	}
	return resultVolumes, nil
}

// provisionedExternalVolumeName is the name of the ExternalVolume that records
// the template volume volumeName provisioned for the actor with actorUID. The
// UID keeps it unique across actors, including a namesake created after the
// actor is deleted, and the hash keeps the name within a DNS label whatever
// the volume name's length.
func provisionedExternalVolumeName(actorUID, volumeName string) string {
	sum := sha256.Sum256([]byte(actorUID + "/" + volumeName))
	suffix := hex.EncodeToString(sum[:8])
	const maxLen = 63 // k8s-short-name
	prefix := volumeName
	if maxPrefix := maxLen - 1 - len(suffix); len(prefix) > maxPrefix {
		prefix = strings.TrimRight(prefix[:maxPrefix], "-")
	}
	return prefix + "-" + suffix
}

// recordExternalVolume stores record. A record an earlier attempt left behind
// is reused when it holds the same handle, so a resume retried after a crash
// between the record's write and the actor's converges.
func recordExternalVolume(ctx context.Context, volumeStore externalVolumeStore, record *ateapi.ExternalVolume) error {
	volumeRef := resources.ExternalVolumeRef{Atespace: record.GetMetadata().GetAtespace(), Name: record.GetMetadata().GetName()}
	csi := record.GetStatus().GetCsi()
	// The StorageClass and the CSI driver fill the record in, so a record that
	// fails validation is a server-side fault.
	if errs := apivalidation.ValidateCSIVolume(ctx, field.NewPath("external_volume", "status", "csi"), csi); len(errs) > 0 {
		return resources.ToInternalError(errs)
	}
	_, err := volumeStore.CreateExternalVolume(ctx, record)
	if err == nil {
		return nil
	}
	if errors.Is(err, store.ErrVolumeRegistered) {
		return apierror.FailedPrecondition("%s volume %q provisioned for the actor is already recorded as another ExternalVolume", csi.GetDriverName(), csi.GetVolumeId())
	}
	if !errors.Is(err, store.ErrAlreadyExists) {
		return apierror.Internal("while recording ExternalVolume %s: %v", volumeRef, err)
	}
	stored, err := volumeStore.GetExternalVolume(ctx, volumeRef)
	if err != nil {
		return apierror.Internal("while reading ExternalVolume %s: %v", volumeRef, err)
	}
	storedCSI := stored.GetStatus().GetCsi()
	if storedCSI.GetVolumeId() != csi.GetVolumeId() || storedCSI.GetDriverName() != csi.GetDriverName() {
		return apierror.FailedPrecondition("ExternalVolume %s records volume %q of %q, not the volume %q of %q provisioned for the actor",
			volumeRef, storedCSI.GetVolumeId(), storedCSI.GetDriverName(), csi.GetVolumeId(), csi.GetDriverName())
	}
	if !maps.Equal(storedCSI.GetVolumeContext(), csi.GetVolumeContext()) {
		return apierror.FailedPrecondition("ExternalVolume %s records volume %q of %q with other mount metadata than the driver returned for the actor",
			volumeRef, storedCSI.GetVolumeId(), storedCSI.GetDriverName())
	}
	return nil
}

// deleteActorVolumes deletes all external volumes in the list, each followed
// by the ExternalVolume that records it. A volume whose record is already
// gone, or was never written, is deleted all the same.
//
// A volume without a storage volume ID has no record, so an ExternalVolume
// under its derived name is someone else's and is left alone.
func deleteActorVolumes(ctx context.Context, registry VolumePluginRegistry, volumeStore externalVolumeStore, actor *ateapi.Actor, volumes []*ateapi.ActorExternalVolumeStatus) error {
	actorUID := actor.GetMetadata().GetUid()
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
		plugin, release, err := registry.GetPlugin(ctx, vol.GetVolumeType())
		if err != nil {
			errs = append(errs, fmt.Errorf("failed to get volume plugin for %q: %w", vol.GetVolumeType(), err))
			continue
		}
		if err := callDeleteVolume(ctx, plugin, release, volID); err != nil {
			if status.Code(err) != codes.NotFound {
				errs = append(errs, fmt.Errorf("failed to delete volume %q: %w", volID, err))
				continue
			}
			slog.WarnContext(ctx, "Volume not found during delete, assuming already deleted", slog.String("volume_id", volID))
		}
		if vol.GetStorageVolumeId() == "" {
			continue
		}
		if err := deleteExternalVolumeRecord(ctx, volumeStore, actor, vol); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// deleteExternalVolumeRecord deletes the ExternalVolume that records the
// actor's provisioned volume vol. An ExternalVolume of that name that records
// another volume is not the actor's and is left alone.
func deleteExternalVolumeRecord(ctx context.Context, volumeStore externalVolumeStore, actor *ateapi.Actor, vol *ateapi.ActorExternalVolumeStatus) error {
	// The record outlives a failed actor write, so it is looked up by its
	// derived name when the status does not name it.
	volumeRef := resources.ExternalVolumeRef{Atespace: actor.GetMetadata().GetAtespace(), Name: provisionedExternalVolumeName(actor.GetMetadata().GetUid(), vol.GetName())}
	if vol.GetExternalVolume() != nil {
		volumeRef = resources.ExternalVolumeRefFromObjectRef(vol.GetExternalVolume())
	}
	stored, err := volumeStore.GetExternalVolume(ctx, volumeRef)
	if errors.Is(err, store.ErrNotFound) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("failed to read ExternalVolume %s: %w", volumeRef, err)
	}
	if csi := stored.GetStatus().GetCsi(); csi.GetDriverName() != vol.GetVolumeType() || csi.GetVolumeId() != vol.GetStorageVolumeId() {
		slog.WarnContext(ctx, "ExternalVolume records another volume than the actor's, leaving it",
			slog.String("external_volume", volumeRef.String()), slog.String("volume_id", vol.GetStorageVolumeId()))
		return nil
	}
	// The UID keeps a namesake created since the read from being deleted.
	if _, err := volumeStore.DeleteExternalVolume(ctx, volumeRef, store.Precondition{UID: stored.GetMetadata().GetUid()}); err != nil && !errors.Is(err, store.ErrNotFound) {
		return fmt.Errorf("failed to delete ExternalVolume %s: %w", volumeRef, err)
	}
	return nil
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
		plugin, release, err := registry.GetPlugin(ctx, vol.GetVolumeType())
		if err != nil {
			errs = append(errs, fmt.Errorf("failed to get volume plugin for %q: %w", vol.GetVolumeType(), err))
			continue
		}
		detachErr := callDetachVolume(ctx, plugin, release, vol.GetStorageVolumeId(), node)
		if detachErr != nil {
			if status.Code(detachErr) == codes.NotFound {
				slog.WarnContext(ctx, "Volume not found during detach, assuming already detached", slog.String("volume_id", vol.GetStorageVolumeId()), slog.String("node", node))
				continue
			}
			errs = append(errs, fmt.Errorf("failed to detach volume %q from node %q: %w", vol.GetStorageVolumeId(), node, detachErr))
		}
	}
	return errors.Join(errs...)
}

func callCreateVolume(ctx context.Context, plugin volume.VolumePluginControlPlane, release func(), req volume.CreateVolumeRequest) (volume.CreateVolumeResponse, error) {
	defer release()
	return plugin.CreateVolume(ctx, req)
}

func callDeleteVolume(ctx context.Context, plugin volume.VolumePluginControlPlane, release func(), volID string) error {
	defer release()
	return plugin.DeleteVolume(ctx, volID)
}

func callDetachVolume(ctx context.Context, plugin volume.VolumePluginControlPlane, release func(), volID, node string) error {
	defer release()
	return plugin.DetachVolume(ctx, volID, node)
}

func callAttachVolume(ctx context.Context, plugin volume.VolumePluginControlPlane, release func(), req volume.AttachVolumeRequest) (volume.AttachVolumeResponse, error) {
	defer release()
	return plugin.AttachVolume(ctx, req)
}
