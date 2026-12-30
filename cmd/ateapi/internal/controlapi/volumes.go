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
	"k8s.io/apimachinery/pkg/util/validation/field"
)

// externalVolumeStore keeps the ExternalVolume that records each volume
// provisioned for an actor.
type externalVolumeStore interface {
	CreateExternalVolume(ctx context.Context, volume *ateapi.ExternalVolume) (*ateapi.ExternalVolume, error)
	GetExternalVolume(ctx context.Context, volumeRef resources.ExternalVolumeRef) (*ateapi.ExternalVolume, error)
	UpdateExternalVolume(ctx context.Context, volumeRef resources.ExternalVolumeRef, precondition store.Precondition, mutate func(toUpdate *ateapi.ExternalVolume) error) (*ateapi.ExternalVolume, error)
	DeleteExternalVolume(ctx context.Context, volumeRef resources.ExternalVolumeRef, precondition store.Precondition) (*ateapi.ExternalVolume, error)
}

// externalVolumeGetter reads ExternalVolumes.
type externalVolumeGetter interface {
	GetExternalVolume(ctx context.Context, volumeRef resources.ExternalVolumeRef) (*ateapi.ExternalVolume, error)
}

// actorVolume is one of an actor's external volumes with the CSI volume its
// ExternalVolume records. csi is nil until the volume is provisioned.
type actorVolume struct {
	name string
	csi  *ateapi.CsiVolumeStatus
}

// templateHasExternalVolumes reports whether template provisions any external
// volume.
func templateHasExternalVolumes(template *ateapi.ActorTemplate) bool {
	for _, vol := range template.GetVolumes() {
		if vol.GetExternal().GetTemplate() != nil {
			return true
		}
	}
	return false
}

// externalVolumeClassGetter reads ExternalVolumeClass and CsiDriver resources
// by name. Both ServiceImpl (which reports missing resources as NotFound API
// errors) and store.Interface (which returns store.ErrNotFound) implement it.
type externalVolumeClassGetter interface {
	GetExternalVolumeClass(ctx context.Context, name string) (*ateapi.ExternalVolumeClass, error)
	GetCSIDriver(ctx context.Context, name string) (*ateapi.CsiDriver, error)
}

// volumeClass holds the resolved ExternalVolumeClass fields for an external
// volume template.
type volumeClass struct {
	name         string
	driver       string
	params       map[string]string
	mountOptions []string
}

// errMissingExternalVolumeClass marks a FailedPrecondition from a stored
// template whose external volume template has no external_volume_class (such
// as a v1.0 preview template that used the removed storage_class_name field).
var errMissingExternalVolumeClass = errors.New("missing external_volume_class")

// resolveVolumeClass resolves the ExternalVolumeClass of an external volume
// template. A missing class is a FailedPrecondition (the template is valid,
// while the class does not exist yet or was deleted), as is a stored template
// without external_volume_class so the caller knows to recreate the template.
func resolveVolumeClass(ctx context.Context, classes externalVolumeClassGetter, tmpl *ateapi.ExternalVolumeTemplate) (volumeClass, error) {
	ref := tmpl.GetExternalVolumeClass()
	if ref == nil {
		return volumeClass{}, apierror.FailedPrecondition("external volume template is %w; recreate the template with external_volume_class", errMissingExternalVolumeClass)
	}
	name := ref.GetName()
	class, err := classes.GetExternalVolumeClass(ctx, name)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) || apierror.Code(err) == codes.NotFound {
			return volumeClass{}, apierror.FailedPrecondition("ExternalVolumeClass %q not found", name).WithCause(err)
		}
		return volumeClass{}, fmt.Errorf("failed to get ExternalVolumeClass %q: %w", name, err)
	}
	csiCfg := class.GetCsi()
	if csiCfg == nil {
		return volumeClass{}, apierror.FailedPrecondition("ExternalVolumeClass %q does not configure a CSI driver", name)
	}
	driverRef := csiCfg.GetCsiDriver().GetName()
	if driverRef == "" {
		return volumeClass{}, apierror.FailedPrecondition("ExternalVolumeClass %q does not reference a CsiDriver", name)
	}
	csiDriver, err := classes.GetCSIDriver(ctx, driverRef)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) || apierror.Code(err) == codes.NotFound {
			return volumeClass{}, apierror.FailedPrecondition("CsiDriver %q referenced by ExternalVolumeClass %q not found", driverRef, name).WithCause(err)
		}
		return volumeClass{}, fmt.Errorf("failed to get CsiDriver %q for ExternalVolumeClass %q: %w", driverRef, name, err)
	}
	return volumeClass{
		name:         name,
		driver:       csiDriver.GetDriverName(),
		params:       csiCfg.GetParameters(),
		mountOptions: csiCfg.GetMountOptions(),
	}, nil
}

// initialExternalVolumes constructs the actor's volume objects before volume
// creation. A volume references no ExternalVolume until the actor first
// resumes.
func initialExternalVolumes(ctx context.Context, classes externalVolumeClassGetter, template *ateapi.ActorTemplate) ([]*ateapi.ActorExternalVolume, error) {
	if template == nil {
		return nil, apierror.InvalidArgument("template is required")
	}
	var volumes []*ateapi.ActorExternalVolume
	for _, vol := range template.GetVolumes() {
		if ext := vol.GetExternal().GetTemplate(); ext != nil {
			if _, err := resolveVolumeClass(ctx, classes, ext); err != nil {
				return nil, err
			}
			volumes = append(volumes, &ateapi.ActorExternalVolume{Name: vol.GetName()})
		}
	}
	return volumes, nil
}

// resolveActorVolumes reads the ExternalVolume of each of the actor's external
// volumes. A volume whose ExternalVolume is not referenced yet, or is gone,
// resolves to no CSI volume.
func resolveActorVolumes(ctx context.Context, volumeStore externalVolumeGetter, actor *ateapi.Actor) ([]actorVolume, error) {
	vols := actor.GetStatus().GetExternalVolumes()
	if len(vols) == 0 {
		return nil, nil
	}
	resolved := make([]actorVolume, 0, len(vols))
	for _, vol := range vols {
		v := actorVolume{name: vol.GetName()}
		if ref := vol.GetExternalVolume(); ref != nil {
			record, err := volumeStore.GetExternalVolume(ctx, resources.ExternalVolumeRefFromObjectRef(ref))
			if err != nil && !errors.Is(err, store.ErrNotFound) {
				return nil, fmt.Errorf("while reading ExternalVolume %s/%s: %w", ref.GetAtespace(), ref.GetName(), err)
			}
			v.csi = record.GetStatus().GetCsi()
		}
		resolved = append(resolved, v)
	}
	return resolved, nil
}

// recordActorVolumes creates an ExternalVolume, with no CSI volume yet, for
// each of the actor's volumes that references none, and returns the volumes
// with the references set. A record an earlier attempt left behind is reused,
// so a resume retried after a crash between the record's write and the
// actor's converges.
func recordActorVolumes(ctx context.Context, volumeStore externalVolumeStore, actor *ateapi.Actor) ([]*ateapi.ActorExternalVolume, error) {
	volumes := slices.Clone(actor.GetStatus().GetExternalVolumes())
	for i, vol := range volumes {
		if vol.GetExternalVolume() != nil {
			continue
		}
		volumeRef := provisionedExternalVolumeRef(actor, vol.GetName())
		record := &ateapi.ExternalVolume{
			Metadata: &ateapi.ResourceMetadata{Atespace: volumeRef.Atespace, Name: volumeRef.Name},
			Status: &ateapi.ExternalVolumeStatus{
				ManagementMode: ateapi.ExternalVolumeManagementMode_EXTERNAL_VOLUME_MANAGEMENT_MODE_MANAGED,
				OwnerActor:     &ateapi.ObjectRef{Atespace: actor.GetMetadata().GetAtespace(), Name: actor.GetMetadata().GetName()},
				OwnerActorUid:  actor.GetMetadata().GetUid(),
			},
		}
		_, err := volumeStore.CreateExternalVolume(ctx, record)
		if errors.Is(err, store.ErrAlreadyExists) {
			// Only a record this actor left behind is reused. That one has no
			// CSI volume, because the actor references its record before the
			// volume is provisioned.
			var stored *ateapi.ExternalVolume
			if stored, err = volumeStore.GetExternalVolume(ctx, volumeRef); err == nil && stored.GetStatus().GetCsi() != nil {
				return nil, apierror.FailedPrecondition("ExternalVolume %s already records a volume", volumeRef)
			}
		}
		if err != nil {
			return nil, apierror.Internal("while recording ExternalVolume %s: %v", volumeRef, err)
		}
		recorded := proto.CloneOf(vol)
		recorded.ExternalVolume = volumeRef.ToObjectRef()
		volumes[i] = recorded
	}
	return volumes, nil
}

// deleteUnprovisionedRecords deletes, best effort, the ExternalVolumes that
// recordActorVolumes created or reused for actor: the ones under the derived
// names of the volumes actor does not reference yet. A record that holds a CSI
// volume is left alone.
func deleteUnprovisionedRecords(ctx context.Context, volumeStore externalVolumeStore, actor *ateapi.Actor) {
	for _, vol := range actor.GetStatus().GetExternalVolumes() {
		if vol.GetExternalVolume() != nil {
			continue
		}
		volumeRef := provisionedExternalVolumeRef(actor, vol.GetName())
		record, err := volumeStore.GetExternalVolume(ctx, volumeRef)
		if err == nil && record.GetStatus().GetCsi() == nil {
			_, err = volumeStore.DeleteExternalVolume(ctx, volumeRef, store.PreconditionFrom(record))
		}
		if err != nil && !errors.Is(err, store.ErrNotFound) {
			slog.WarnContext(ctx, "Could not delete the ExternalVolume recorded for a deleted actor", slog.String("external_volume", volumeRef.String()), slog.Any("error", err))
		}
	}
}

// provisionActorVolumes provisions each of the actor's external volumes whose
// ExternalVolume has no CSI volume yet, using the volume plugin of the
// template volume's ExternalVolumeClass, and records the result on the
// ExternalVolume. Every volume must reference its ExternalVolume. It returns
// the actor's volumes, or an error if any creation fails.
//
// CreateVolume is idempotent on the volume's name, so a retry after a failure
// to record the result gets the same volume back.
func provisionActorVolumes(ctx context.Context, registry VolumePluginRegistry, classes externalVolumeClassGetter, volumeStore externalVolumeStore, actor *ateapi.Actor, template *ateapi.ActorTemplate) ([]actorVolume, error) {
	vols := actor.GetStatus().GetExternalVolumes()
	resolved := make([]actorVolume, 0, len(vols))
	for _, vol := range vols {
		volName := vol.GetName()
		var specVol *ateapi.Volume
		for _, tVol := range template.GetVolumes() {
			if tVol.GetName() == volName {
				specVol = tVol
				break
			}
		}
		if specVol == nil || specVol.GetExternal().GetTemplate() == nil {
			return nil, apierror.NotFound("volume %q not found in template", volName)
		}

		volumeRef := resources.ExternalVolumeRefFromObjectRef(vol.GetExternalVolume())
		record, err := volumeStore.GetExternalVolume(ctx, volumeRef)
		if err != nil {
			return nil, apierror.Internal("while reading ExternalVolume %s: %v", volumeRef, err)
		}
		if csi := record.GetStatus().GetCsi(); csi != nil {
			resolved = append(resolved, actorVolume{name: volName, csi: csi})
			continue
		}

		class, err := resolveVolumeClass(ctx, classes, specVol.GetExternal().GetTemplate())
		if err != nil {
			return nil, err
		}
		var sourceSnap *ateapi.ExternalVolumeSnapshot
		if actor.GetSourceTag() != nil {
			tagStore, ok := volumeStore.(tagSnapshotRestoreStore)
			if !ok {
				return nil, apierror.Internal("volume store does not support restoring external volumes from tag snapshots")
			}
			sourceSnap, err = resolveTagVolumeSnapshotForResume(ctx, tagStore, actor, volName, class.driver)
			if err != nil {
				return nil, err
			}
		}
		sourceSnapshotID := sourceSnap.GetStatus().GetCsi().GetSnapshotId()
		plugin, release, err := registry.GetPlugin(ctx, class.driver)
		if err != nil {
			return nil, apierror.FailedPrecondition("failed to get volume plugin for driver %q (ExternalVolumeClass %q): %v", class.driver, class.name, err)
		}
		resp, cleanupErr, err := createVolumeAndVerifySource(ctx, plugin, release, volume.CreateVolumeRequest{
			Name:             actorVolumeID(actor.GetMetadata().GetUid(), volName),
			CapacityBytes:    specVol.GetExternal().GetTemplate().GetCapacityBytes(),
			Parameters:       class.params,
			MountOptions:     class.mountOptions,
			SourceSnapshotID: sourceSnapshotID,
		})
		if err != nil {
			if errors.Is(err, errSnapshotSourceIgnored) {
				if cleanupErr != nil {
					slog.WarnContext(ctx, "Failed to delete volume created when driver ignored snapshot source",
						slog.String("driver", class.driver), slog.String("volume_id", resp.VolumeID), slog.Any("error", cleanupErr))
				}
				return nil, apierror.FailedPrecondition("CSI driver %q ignored snapshot source %q when creating volume %q", class.driver, sourceSnapshotID, volName)
			}
			return nil, createVolumeError(volName, sourceSnapshotID != "", err)
		}

		csi := &ateapi.CsiVolumeStatus{
			VolumeId:      resp.VolumeID,
			DriverName:    class.driver,
			VolumeContext: resp.VolumeContext,
			MountOptions:  class.mountOptions,
		}
		// The volume class and the CSI driver fill the CSI volume in, so one
		// that fails validation is a server-side fault.
		if errs := apivalidation.ValidateCSIVolume(ctx, field.NewPath("external_volume", "status", "csi"), csi); len(errs) > 0 {
			return nil, resources.ToInternalError(errs)
		}
		_, err = volumeStore.UpdateExternalVolume(ctx, volumeRef, store.PreconditionFrom(record), func(toUpdate *ateapi.ExternalVolume) error {
			if toUpdate.Status == nil {
				toUpdate.Status = &ateapi.ExternalVolumeStatus{}
			}
			toUpdate.Status.Csi = csi
			if sourceSnap != nil {
				toUpdate.SourceExternalVolumeSnapshot = resources.ExternalVolumeSnapshotRefFromExternalVolumeSnapshot(sourceSnap).ToObjectRef()
				toUpdate.Status.SourceExternalVolumeSnapshotUid = sourceSnap.GetMetadata().GetUid()
			}
			return nil
		})
		if err != nil {
			return nil, apierror.Internal("while recording the volume on ExternalVolume %s: %v", volumeRef, err)
		}
		resolved = append(resolved, actorVolume{name: volName, csi: csi})
	}
	return resolved, nil
}

// provisionedExternalVolumeRef references the ExternalVolume that records the
// template volume volumeName provisioned for actor.
func provisionedExternalVolumeRef(actor *ateapi.Actor, volumeName string) resources.ExternalVolumeRef {
	return resources.ExternalVolumeRef{
		Atespace: actor.GetMetadata().GetAtespace(),
		Name:     provisionedExternalVolumeName(actor.GetMetadata().GetUid(), volumeName),
	}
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

// deleteActorVolumes deletes the actor's external volumes, each followed by
// the ExternalVolume that records it. A volume whose record is already gone,
// or was never written, has nothing left to delete.
//
// template is nil when the actor's template is gone.
func deleteActorVolumes(ctx context.Context, registry VolumePluginRegistry, classes externalVolumeClassGetter, volumeStore externalVolumeStore, actor *ateapi.Actor, template *ateapi.ActorTemplate) error {
	actorUID := actor.GetMetadata().GetUid()
	if actorUID == "" {
		return errors.New("actorUID is required")
	}
	var errs []error
	for _, vol := range actor.GetStatus().GetExternalVolumes() {
		// The record outlives a failed actor write, so it is looked up by its
		// derived name when the actor does not reference it.
		volumeRef := provisionedExternalVolumeRef(actor, vol.GetName())
		if vol.GetExternalVolume() != nil {
			volumeRef = resources.ExternalVolumeRefFromObjectRef(vol.GetExternalVolume())
		}
		record, err := volumeStore.GetExternalVolume(ctx, volumeRef)
		if errors.Is(err, store.ErrNotFound) {
			continue
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("failed to read ExternalVolume %s: %w", volumeRef, err))
			continue
		}

		driver, volID := record.GetStatus().GetCsi().GetDriverName(), record.GetStatus().GetCsi().GetVolumeId()
		if record.GetStatus().GetCsi() == nil && vol.GetExternalVolume() != nil {
			// CreateVolume may have run without its result being recorded.
			// The volume's ID is then unknown, so try the name it was
			// requested under, which some drivers use as the ID.
			driver, err = templateVolumeProvisioner(ctx, classes, template, vol.GetName())
			if err != nil {
				// Keep the record, so a retry can still try the storage.
				errs = append(errs, fmt.Errorf("failed to resolve the driver of unrecorded volume %q: %w", vol.GetName(), err))
				continue
			}
			volID = actorVolumeID(actorUID, vol.GetName())
		}
		if driver != "" {
			// TODO: Standardize volume plugin lookup and error handling across control plane
			// and worker plane (e.g. via a shared helper).
			plugin, release, err := registry.GetPlugin(ctx, driver)
			if err != nil {
				errs = append(errs, fmt.Errorf("failed to get volume plugin for %q: %w", driver, err))
				continue
			}
			if err := callDeleteVolume(ctx, plugin, release, volID); err != nil {
				if status.Code(err) != codes.NotFound {
					errs = append(errs, fmt.Errorf("failed to delete volume %q: %w", volID, err))
					continue
				}
				slog.WarnContext(ctx, "Volume not found during delete, assuming already deleted", slog.String("volume_id", volID))
			}
		}
		// The precondition keeps a record changed or recreated since the read
		// from being deleted.
		if _, err := volumeStore.DeleteExternalVolume(ctx, volumeRef, store.PreconditionFrom(record)); err != nil && !errors.Is(err, store.ErrNotFound) {
			errs = append(errs, fmt.Errorf("failed to delete ExternalVolume %s: %w", volumeRef, err))
		}
	}
	return errors.Join(errs...)
}

// templateVolumeProvisioner returns the CSI driver name of the volume class
// that the template's external volume volumeName names. It returns "" when the
// template is gone, does not have the volume, or names a class or CsiDriver
// that no longer exists, and an error when the class cannot be looked up.
func templateVolumeProvisioner(ctx context.Context, classes externalVolumeClassGetter, template *ateapi.ActorTemplate, volumeName string) (string, error) {
	for _, tVol := range template.GetVolumes() {
		if tVol.GetName() != volumeName || tVol.GetExternal().GetTemplate() == nil {
			continue
		}
		class, err := resolveVolumeClass(ctx, classes, tVol.GetExternal().GetTemplate())
		if apierror.Code(err) == codes.FailedPrecondition {
			return "", nil
		}
		if err != nil {
			return "", err
		}
		return class.driver, nil
	}
	return "", nil
}

// getMountedActorVolumes filters the actor's volumes and returns only those that are declared and mounted in the ActorTemplate.
func getMountedActorVolumes(ctx context.Context, volumes []actorVolume, template *ateapi.ActorTemplate) []actorVolume {
	var mounted []actorVolume
	for _, vol := range volumes {
		// Find the corresponding volume in the ActorTemplate to check if it's mounted
		var matchedTemplateVol *ateapi.Volume
		for _, tVol := range template.GetVolumes() {
			if vol.name == tVol.GetName() {
				matchedTemplateVol = tVol
				break
			}
		}

		if matchedTemplateVol == nil {
			slog.WarnContext(ctx, "Volume not found in template, skipping", slog.String("volume_name", vol.name))
			continue
		}

		if !isVolumeMounted(matchedTemplateVol.GetName(), template) {
			slog.InfoContext(ctx, "Volume not mounted in template, skipping", slog.String("volume_name", vol.name))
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
func detachActorVolumes(ctx context.Context, registry VolumePluginRegistry, actor *ateapi.Actor, volumes []actorVolume, template *ateapi.ActorTemplate, action string) error {
	node := actor.GetStatus().GetAssignedNode()
	if node == "" {
		slog.WarnContext(ctx, fmt.Sprintf("Actor has no assigned node during %s, skipping detach volumes", action), slog.String("actor_id", actor.GetMetadata().GetName()))
		return nil
	}

	// If the template is available, only detach volumes that are actively mounted
	// in the template's containers. If the template is missing/deleted, fall back to
	// attempting detachment for all external volumes recorded on the actor so we do
	// not orphan attached disks on the worker node.
	volumesToDetach := volumes
	if template != nil {
		volumesToDetach = getMountedActorVolumes(ctx, volumes, template)
	}
	// Collect errors for all volumes to detach, but continue processing so we attempt to detach all volumes.
	var errs []error
	for _, vol := range volumesToDetach {
		// A volume has a CSI volume only once it is provisioned. Skip volumes
		// that were never created (e.g. creation failed).
		if vol.csi == nil {
			slog.WarnContext(ctx, "Volume is not provisioned, skipping detach", slog.String("volume_name", vol.name), slog.String("actor_id", actor.GetMetadata().GetName()))
			continue
		}
		volID := vol.csi.GetVolumeId()
		slog.InfoContext(ctx, "Detaching volume from node", slog.String("volume_id", volID), slog.String("node", node))
		plugin, release, err := registry.GetPlugin(ctx, vol.csi.GetDriverName())
		if err != nil {
			errs = append(errs, fmt.Errorf("failed to get volume plugin for %q: %w", vol.csi.GetDriverName(), err))
			continue
		}
		if err := callDetachVolume(ctx, plugin, release, volID, node); err != nil {
			if status.Code(err) == codes.NotFound {
				slog.WarnContext(ctx, "Volume not found during detach, assuming already detached", slog.String("volume_id", volID), slog.String("node", node))
				continue
			}
			errs = append(errs, fmt.Errorf("failed to detach volume %q from node %q: %w", volID, node, err))
		}
	}
	return errors.Join(errs...)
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

func callCreateSnapshot(ctx context.Context, plugin volume.VolumePluginControlPlane, release func(), req volume.CreateSnapshotRequest) (volume.Snapshot, error) {
	defer release()
	return plugin.CreateSnapshot(ctx, req)
}

func callGetSnapshot(ctx context.Context, plugin volume.VolumePluginControlPlane, release func(), snapshotID string) (volume.Snapshot, bool, error) {
	defer release()
	return plugin.GetSnapshot(ctx, snapshotID)
}

func callControllerCapabilities(ctx context.Context, plugin volume.VolumePluginControlPlane, release func()) (volume.Capabilities, error) {
	defer release()
	return plugin.ControllerCapabilities(ctx)
}

var errSnapshotSourceIgnored = errors.New("CSI driver ignored snapshot source")

func createVolumeAndVerifySource(ctx context.Context, plugin volume.VolumePluginControlPlane, release func(), req volume.CreateVolumeRequest) (volume.CreateVolumeResponse, error, error) {
	defer release()
	resp, err := plugin.CreateVolume(ctx, req)
	if err != nil {
		return volume.CreateVolumeResponse{}, nil, err
	}
	if req.SourceSnapshotID != "" && resp.ContentSourceSnapshotID != req.SourceSnapshotID {
		cleanupErr := plugin.DeleteVolume(ctx, resp.VolumeID)
		return resp, cleanupErr, errSnapshotSourceIgnored
	}
	return resp, nil, nil
}

type tagSnapshotRestoreStore interface {
	GetTag(ctx context.Context, tagRef resources.TagRef) (*ateapi.Tag, error)
	GetExternalVolumeSnapshot(ctx context.Context, ref resources.ExternalVolumeSnapshotRef) (*ateapi.ExternalVolumeSnapshot, error)
	ListExternalVolumeSnapshotsByTag(ctx context.Context, tagRef resources.TagRef, tagUID string) ([]*ateapi.ExternalVolumeSnapshot, error)
}

// createVolumeError maps CSI CreateVolume errors per the snapshot restore design.
func createVolumeError(volName string, fromSnapshot bool, err error) error {
	if !fromSnapshot {
		return apierror.Internal("failed to create volume %q: %v", volName, err)
	}
	switch status.Code(err) {
	case codes.NotFound, codes.OutOfRange, codes.InvalidArgument:
		return apierror.FailedPrecondition("failed to restore volume %q from snapshot: %v", volName, err).WithCause(err)
	case codes.FailedPrecondition:
		return apierror.FailedPrecondition("failed to restore volume %q from snapshot: %v", volName, err).WithCause(err)
	case codes.Aborted:
		return apierror.Aborted("failed to restore volume %q from snapshot: %v", volName, err).WithCause(err)
	case codes.Unavailable:
		return apierror.Unavailable("failed to restore volume %q from snapshot: %v", volName, err).WithCause(err)
	case codes.DeadlineExceeded:
		return status.Errorf(codes.DeadlineExceeded, "failed to restore volume %q from snapshot: %v", volName, err)
	case codes.ResourceExhausted:
		return apierror.ResourceExhausted("failed to restore volume %q from snapshot: %v", volName, err).WithCause(err)
	default:
		return apierror.Internal("failed to restore volume %q from snapshot: %v", volName, err).WithCause(err)
	}
}

// resolveTagVolumeSnapshotForResume verifies Actor.source_tag against
// Actor.status.source_tag_uid and returns the tag's ExternalVolumeSnapshot for
// volName, or nil if the tag did not capture volName.
func resolveTagVolumeSnapshotForResume(ctx context.Context, snapStore tagSnapshotRestoreStore, actor *ateapi.Actor, volName, wantDriver string) (*ateapi.ExternalVolumeSnapshot, error) {
	tagRef := resources.TagRefFromObjectRef(actor.GetSourceTag())
	tag, err := snapStore.GetTag(ctx, tagRef)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, apierror.FailedPrecondition("source Tag %s no longer exists", tagRef).WithCause(err)
		}
		return nil, fmt.Errorf("while reading source Tag %s: %w", tagRef, err)
	}
	if wantUID := actor.GetStatus().GetSourceTagUid(); wantUID != "" && tag.GetMetadata().GetUid() != wantUID {
		return nil, apierror.FailedPrecondition("source Tag %s was recreated (uid mismatch)", tagRef)
	}
	if tag.GetMetadata().GetDeleteTime() != nil {
		return nil, apierror.FailedPrecondition("source Tag %s is being deleted", tagRef)
	}

	for _, ref := range tag.GetStatus().GetExternalVolumeSnapshots() {
		snapRef := resources.ExternalVolumeSnapshotRefFromObjectRef(ref.GetExternalVolumeSnapshot())
		snap, err := snapStore.GetExternalVolumeSnapshot(ctx, snapRef)
		if err != nil {
			if errors.Is(err, store.ErrNotFound) {
				return nil, apierror.FailedPrecondition("ExternalVolumeSnapshot %s of source Tag %s not found", snapRef, tagRef).WithCause(err)
			}
			return nil, fmt.Errorf("while reading ExternalVolumeSnapshot %s: %w", snapRef, err)
		}
		if ref.GetUid() != "" && snap.GetMetadata().GetUid() != ref.GetUid() {
			return nil, apierror.FailedPrecondition("ExternalVolumeSnapshot %s of source Tag %s was recreated (uid mismatch)", snapRef, tagRef)
		}
		if snap.GetStatus().GetOwner().GetSourceVolumeName() == volName {
			csi := snap.GetStatus().GetCsi()
			if csi.GetSnapshotId() == "" {
				return nil, apierror.Internal("ExternalVolumeSnapshot %s has no snapshot_id", snapRef)
			}
			if wantDriver != "" && csi.GetDriverName() != wantDriver {
				return nil, apierror.FailedPrecondition("ExternalVolumeSnapshot %s driver %q does not match volume %q driver %q", snapRef, csi.GetDriverName(), volName, wantDriver)
			}
			return snap, nil
		}
	}
	return nil, nil
}

// validateTagVolumeSnapshotsForCreateActor verifies that tag is not deleting
// and every ExternalVolumeSnapshot it owns has a handle, matches the template's
// CSI driver, and is ready_to_use (refreshing readiness from CSI if needed).
func validateTagVolumeSnapshotsForCreateActor(
	ctx context.Context,
	registry VolumePluginRegistry,
	classes externalVolumeClassGetter,
	snapStore tagSnapshotReadinessStore,
	tag *ateapi.Tag,
	template *ateapi.ActorTemplate,
) error {
	tagRef := resources.TagRefFromTag(tag)
	if tag.GetMetadata().GetDeleteTime() != nil {
		return apierror.FailedPrecondition("Tag %s is being deleted", tagRef)
	}
	snapshots, err := snapStore.ListExternalVolumeSnapshotsByTag(ctx, tagRef, tag.GetMetadata().GetUid())
	if err != nil {
		return fmt.Errorf("while listing external volume snapshots for Tag %s: %w", tagRef, err)
	}
	// Re-read the tag after listing so a concurrent DeleteTag that marked the
	// tag and deleted its snapshots before the list cannot slip through.
	latestTag, err := snapStore.GetTag(ctx, tagRef)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return apierror.FailedPrecondition("Tag %s was deleted", tagRef).WithCause(err)
		}
		return fmt.Errorf("while re-reading Tag %s: %w", tagRef, err)
	}
	if latestTag.GetMetadata().GetUid() != tag.GetMetadata().GetUid() || latestTag.GetMetadata().GetDeleteTime() != nil {
		return apierror.FailedPrecondition("Tag %s is being deleted", tagRef)
	}
	if len(snapshots) == 0 {
		return nil
	}

	templateDrivers := make(map[string]string, len(template.GetVolumes()))
	for _, vol := range template.GetVolumes() {
		if tmpl := vol.GetExternal().GetTemplate(); tmpl != nil {
			class, err := resolveVolumeClass(ctx, classes, tmpl)
			if err != nil {
				return err
			}
			templateDrivers[vol.GetName()] = class.driver
		}
	}

	for _, snap := range snapshots {
		snapRef := resources.ExternalVolumeSnapshotRefFromExternalVolumeSnapshot(snap)
		csi := snap.GetStatus().GetCsi()
		if csi.GetSnapshotId() == "" {
			return apierror.Internal("ExternalVolumeSnapshot %s has no snapshot_id", snapRef)
		}
		volName := snap.GetStatus().GetOwner().GetSourceVolumeName()
		if wantDriver, ok := templateDrivers[volName]; ok && wantDriver != csi.GetDriverName() {
			return apierror.FailedPrecondition("ExternalVolumeSnapshot %s driver %q does not match template volume %q driver %q", snapRef, csi.GetDriverName(), volName, wantDriver)
		}
		if !snap.GetStatus().GetReadyToUse() {
			refreshed, err := refreshVolumeSnapshotReadiness(ctx, registry, snapStore, snap)
			if err != nil {
				if errors.Is(err, store.ErrNotFound) {
					return apierror.FailedPrecondition("ExternalVolumeSnapshot %s no longer exists in storage", snapRef).WithCause(err)
				}
				return err
			}
			if refreshed != nil {
				snap = refreshed
			}
			if !snap.GetStatus().GetReadyToUse() {
				return apierror.FailedPrecondition("ExternalVolumeSnapshot %s for volume %q is not ready to use yet", snapRef, volName)
			}
		}
	}
	return nil
}

// externalVolumeSnapshotName derives the deterministic, <=62-char object and
// CSI snapshot name for a tag's volume snapshot.
func externalVolumeSnapshotName(tagUID, volName string) string {
	h := sha256.Sum256([]byte(volName))
	return fmt.Sprintf("substrate-snap-%s-%s", tagUID, hex.EncodeToString(h[:5]))
}

type selectedTagVolume struct {
	name              string
	externalVolumeRef resources.ExternalVolumeRef
	externalVolumeUID string
	driverName        string
	volumeID          string
	caps              volume.Capabilities
}

// resolveSelectedTagVolumes determines which external volumes CreateTag should
// snapshot (using externalVolumesOverride when non-empty, else template volumes
// with snapshot_on_tag=true) and validates that every selected volume is
// provisioned and backed by a snapshot-capable CSI driver.
func resolveSelectedTagVolumes(
	ctx context.Context,
	volumeStore externalVolumeGetter,
	registry VolumePluginRegistry,
	actor *ateapi.Actor,
	template *ateapi.ActorTemplate,
	externalVolumesOverride []string,
) ([]selectedTagVolume, error) {
	templateVols := make(map[string]*ateapi.Volume, len(template.GetVolumes()))
	for _, v := range template.GetVolumes() {
		templateVols[v.GetName()] = v
	}

	var targetNames []string
	if len(externalVolumesOverride) > 0 {
		for _, name := range externalVolumesOverride {
			tVol, ok := templateVols[name]
			if !ok {
				return nil, apierror.InvalidArgument("external volume %q is not declared on ActorTemplate %s", name, resources.ActorTemplateRefFromActorTemplate(template))
			}
			if tVol.GetExternal().GetTemplate() == nil {
				return nil, apierror.FailedPrecondition("volume %q is not a managed template external volume and cannot be snapshotted", name)
			}
			targetNames = append(targetNames, name)
		}
	} else {
		for _, v := range template.GetVolumes() {
			if v.GetExternal().GetSnapshotOnTag() {
				if v.GetExternal().GetTemplate() == nil {
					return nil, apierror.FailedPrecondition("volume %q is not a managed template external volume and cannot be snapshotted", v.GetName())
				}
				targetNames = append(targetNames, v.GetName())
			}
		}
	}
	if len(targetNames) == 0 {
		return nil, nil
	}
	if registry == nil {
		return nil, apierror.FailedPrecondition("external volume snapshots require a configured volume plugin registry")
	}

	actorVols := make(map[string]*ateapi.ActorExternalVolume, len(actor.GetStatus().GetExternalVolumes()))
	for _, av := range actor.GetStatus().GetExternalVolumes() {
		actorVols[av.GetName()] = av
	}

	selected := make([]selectedTagVolume, 0, len(targetNames))
	for _, name := range targetNames {
		av, ok := actorVols[name]
		if !ok || av.GetExternalVolume() == nil {
			return nil, apierror.FailedPrecondition("external volume %q on Actor %s is not provisioned", name, resources.ActorRefFromActor(actor))
		}
		evRef := resources.ExternalVolumeRefFromObjectRef(av.GetExternalVolume())
		ev, err := volumeStore.GetExternalVolume(ctx, evRef)
		if err != nil {
			if errors.Is(err, store.ErrNotFound) {
				return nil, apierror.FailedPrecondition("ExternalVolume %s for volume %q not found", evRef, name).WithCause(err)
			}
			return nil, fmt.Errorf("while reading ExternalVolume %s: %w", evRef, err)
		}
		csi := ev.GetStatus().GetCsi()
		if csi.GetVolumeId() == "" || csi.GetDriverName() == "" {
			return nil, apierror.FailedPrecondition("ExternalVolume %s for volume %q is not provisioned", evRef, name)
		}
		plugin, release, err := registry.GetPlugin(ctx, csi.GetDriverName())
		if err != nil {
			return nil, apierror.FailedPrecondition("cannot load CSI plugin for driver %q: %v", csi.GetDriverName(), err).WithCause(err)
		}
		caps, err := callControllerCapabilities(ctx, plugin, release)
		if err != nil {
			return nil, fmt.Errorf("while checking capabilities of CSI driver %q: %w", csi.GetDriverName(), err)
		}
		if !caps.CreateDeleteSnapshot {
			return nil, apierror.FailedPrecondition("CSI driver %q for volume %q does not support CREATE_DELETE_SNAPSHOT", csi.GetDriverName(), name)
		}
		selected = append(selected, selectedTagVolume{
			name:              name,
			externalVolumeRef: evRef,
			externalVolumeUID: ev.GetMetadata().GetUid(),
			driverName:        csi.GetDriverName(),
			volumeID:          csi.GetVolumeId(),
			caps:              caps,
		})
	}
	return selected, nil
}

type tagSnapshotReadinessStore interface {
	GetTag(ctx context.Context, tagRef resources.TagRef) (*ateapi.Tag, error)
	UpdateTag(ctx context.Context, tagRef resources.TagRef, precondition store.Precondition, mutate func(toUpdate *ateapi.Tag) error) (*ateapi.Tag, error)
	GetExternalVolumeSnapshot(ctx context.Context, ref resources.ExternalVolumeSnapshotRef) (*ateapi.ExternalVolumeSnapshot, error)
	ListExternalVolumeSnapshotsByTag(ctx context.Context, tagRef resources.TagRef, tagUID string) ([]*ateapi.ExternalVolumeSnapshot, error)
	UpdateExternalVolumeSnapshot(ctx context.Context, ref resources.ExternalVolumeSnapshotRef, precondition store.Precondition, mutate func(toUpdate *ateapi.ExternalVolumeSnapshot) error) (*ateapi.ExternalVolumeSnapshot, error)
}

// validateSnapshotCapableTemplateVolumes verifies that every template volume
// with snapshot_on_tag=true resolves to a CSI driver supporting
// CREATE_DELETE_SNAPSHOT.
func validateSnapshotCapableTemplateVolumes(ctx context.Context, registry VolumePluginRegistry, classes externalVolumeClassGetter, template *ateapi.ActorTemplate) error {
	for _, vol := range template.GetVolumes() {
		ext := vol.GetExternal()
		if ext == nil || !ext.GetSnapshotOnTag() || ext.GetTemplate() == nil {
			continue
		}
		class, err := resolveVolumeClass(ctx, classes, ext.GetTemplate())
		if err != nil {
			return err
		}
		if registry == nil {
			return apierror.FailedPrecondition("volume %q sets snapshot_on_tag but no volume plugin registry is configured", vol.GetName())
		}
		plugin, release, err := registry.GetPlugin(ctx, class.driver)
		if err != nil {
			return apierror.FailedPrecondition("cannot load CSI plugin for driver %q (volume %q): %v", class.driver, vol.GetName(), err).WithCause(err)
		}
		caps, err := callControllerCapabilities(ctx, plugin, release)
		if err != nil {
			return fmt.Errorf("while checking capabilities of CSI driver %q: %w", class.driver, err)
		}
		if !caps.CreateDeleteSnapshot {
			return apierror.FailedPrecondition("CSI driver %q for volume %q (snapshot_on_tag: true) does not support CREATE_DELETE_SNAPSHOT", class.driver, vol.GetName())
		}
	}
	return nil
}

// refreshVolumeSnapshotReadiness queries CSI for an unready snapshot and, if
// ready, records ready_to_use=true (and restore_size_bytes if 0) and updates
// Tag.status.ready_to_use when all owned snapshots of the tag are ready.
func refreshVolumeSnapshotReadiness(ctx context.Context, registry VolumePluginRegistry, snapStore tagSnapshotReadinessStore, snap *ateapi.ExternalVolumeSnapshot) (*ateapi.ExternalVolumeSnapshot, error) {
	if snap == nil || registry == nil || snap.GetStatus().GetReadyToUse() {
		return snap, nil
	}
	csi := snap.GetStatus().GetCsi()
	if csi.GetSnapshotId() == "" || csi.GetDriverName() == "" {
		return snap, nil
	}
	if owner := snap.GetStatus().GetOwner(); owner != nil && owner.GetTag() != nil {
		tag, err := snapStore.GetTag(ctx, resources.TagRefFromObjectRef(owner.GetTag()))
		if err != nil || tag.GetMetadata().GetDeleteTime() != nil {
			return snap, nil
		}
	}

	plugin, release, err := registry.GetPlugin(ctx, csi.GetDriverName())
	if err != nil {
		return snap, apierror.FailedPrecondition("cannot load CSI plugin for driver %q: %v", csi.GetDriverName(), err).WithCause(err)
	}
	csiSnap, found, err := callGetSnapshot(ctx, plugin, release, csi.GetSnapshotId())
	if err != nil {
		if errors.Is(err, errors.ErrUnsupported) {
			return snap, nil
		}
		return snap, err
	}
	if !found {
		return snap, store.ErrNotFound
	}
	if !csiSnap.ReadyToUse {
		return snap, nil
	}

	snapRef := resources.ExternalVolumeSnapshotRefFromExternalVolumeSnapshot(snap)
	updated, err := snapStore.UpdateExternalVolumeSnapshot(ctx, snapRef, store.PreconditionFrom(snap), func(toUpdate *ateapi.ExternalVolumeSnapshot) error {
		toUpdate.Status.ReadyToUse = true
		if toUpdate.Status.RestoreSizeBytes == 0 && csiSnap.SizeBytes > 0 {
			toUpdate.Status.RestoreSizeBytes = csiSnap.SizeBytes
		}
		return nil
	})
	if err != nil {
		if errors.Is(err, store.ErrVersionConflict) {
			// Another caller won the race; re-read so callers see the updated ready_to_use.
			if latest, readErr := snapStore.GetExternalVolumeSnapshot(ctx, snapRef); readErr == nil {
				return latest, nil
			}
			return snap, nil
		}
		if errors.Is(err, store.ErrNotFound) {
			return snap, nil
		}
		return snap, err
	}
	if owner := updated.GetStatus().GetOwner(); owner != nil && owner.GetTag() != nil {
		_, _ = maybeMarkTagReadyToUse(ctx, snapStore, resources.TagRefFromObjectRef(owner.GetTag()), owner.GetTagUid())
	}
	return updated, nil
}

// refreshTagVolumeSnapshots refreshes every unready ExternalVolumeSnapshot
// owned by tag and updates Tag.status.ready_to_use once all are ready.
func refreshTagVolumeSnapshots(ctx context.Context, registry VolumePluginRegistry, snapStore tagSnapshotReadinessStore, tag *ateapi.Tag) (*ateapi.Tag, error) {
	if tag == nil || registry == nil || tag.GetStatus().GetReadyToUse() || tag.GetMetadata().GetDeleteTime() != nil {
		return tag, nil
	}
	if tag.GetStatus().GetSnapshot().GetDurableSnapshot().GetState() != ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED {
		return tag, nil
	}
	tagRef := resources.TagRefFromTag(tag)
	snapshots, err := snapStore.ListExternalVolumeSnapshotsByTag(ctx, tagRef, tag.GetMetadata().GetUid())
	if err != nil {
		return tag, err
	}
	for _, snap := range snapshots {
		if !snap.GetStatus().GetReadyToUse() {
			_, _ = refreshVolumeSnapshotReadiness(ctx, registry, snapStore, snap)
		}
	}
	return maybeMarkTagReadyToUse(ctx, snapStore, tagRef, tag.GetMetadata().GetUid())
}

func maybeMarkTagReadyToUse(ctx context.Context, snapStore tagSnapshotReadinessStore, tagRef resources.TagRef, tagUID string) (*ateapi.Tag, error) {
	tag, err := snapStore.GetTag(ctx, tagRef)
	if err != nil || tag.GetMetadata().GetUid() != tagUID || tag.GetMetadata().GetDeleteTime() != nil || tag.GetStatus().GetReadyToUse() {
		return tag, err
	}
	if tag.GetStatus().GetSnapshot().GetDurableSnapshot().GetState() != ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED {
		return tag, nil
	}
	snapshots, err := snapStore.ListExternalVolumeSnapshotsByTag(ctx, tagRef, tagUID)
	if err != nil {
		return tag, err
	}
	for _, snap := range snapshots {
		if !snap.GetStatus().GetReadyToUse() {
			return tag, nil
		}
	}
	updated, err := snapStore.UpdateTag(ctx, tagRef, store.PreconditionFrom(tag), func(toUpdate *ateapi.Tag) error {
		if toUpdate.GetMetadata().GetDeleteTime() != nil {
			return errTagDeleting
		}
		if toUpdate.Status != nil {
			toUpdate.Status.ReadyToUse = true
		}
		return nil
	})
	if err != nil {
		if errors.Is(err, store.ErrVersionConflict) {
			if latest, readErr := snapStore.GetTag(ctx, tagRef); readErr == nil {
				return latest, nil
			}
			return tag, nil
		}
		if errors.Is(err, store.ErrNotFound) || errors.Is(err, errTagDeleting) {
			return tag, nil
		}
		return tag, err
	}
	return updated, nil
}
