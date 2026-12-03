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
	"go.ate.dev/substrate/internal/proto/ateletpb"
	"go.ate.dev/substrate/internal/resources"
	"go.ate.dev/substrate/internal/volume"
	"go.ate.dev/substrate/internal/volume/csi"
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

func driverVolumeParameters(params map[string]string) map[string]string {
	_, name := params[csi.NodePublishSecretName]
	_, namespace := params[csi.NodePublishSecretNamespace]
	if !name && !namespace {
		return params
	}
	out := maps.Clone(params)
	delete(out, csi.NodePublishSecretName)
	delete(out, csi.NodePublishSecretNamespace)
	return out
}

// Older drivers may have echoed the class parameters into volume_context.
// Resolve those references against the class before atelet reads a Secret.
func resolveLegacyPublishSecrets(ctx context.Context, classes externalVolumeClassGetter, template *ateapi.ActorTemplate, actorUID string, workload *ateletpb.WorkloadSpec) error {
	for _, vol := range workload.GetVolumes() {
		ext := vol.GetExternal()
		if ext == nil || ext.GetNodePublishSecretRef() != nil {
			continue
		}
		volumeName := actorVolumeID(actorUID, vol.GetName())
		old, err := apivalidation.ResolveNodePublishSecretRef(ext.GetVolumeContext(), volumeName)
		if err != nil {
			return fmt.Errorf("volume %q: %w", vol.GetName(), err)
		}
		if old == nil {
			continue
		}
		var tmpl *ateapi.ExternalVolumeTemplate
		for _, v := range template.GetVolumes() {
			if v.GetName() == vol.GetName() {
				tmpl = v.GetExternal().GetTemplate()
				break
			}
		}
		class, err := resolveVolumeClass(ctx, classes, tmpl)
		if err != nil {
			return err
		}
		ref, err := apivalidation.ResolveNodePublishSecretRef(class.params, volumeName)
		if err != nil {
			return fmt.Errorf("ExternalVolumeClass %q: %w", class.name, err)
		}
		if class.driver != ext.GetDriverName() || !proto.Equal(old, ref) {
			return apierror.FailedPrecondition("ExternalVolumeClass %q does not authorize the node publish Secret for volume %q", class.name, vol.GetName())
		}
		ext.NodePublishSecretRef = &ateletpb.NodePublishSecretRef{Name: ref.Name, Namespace: ref.Namespace}
		ext.VolumeContext = driverVolumeParameters(ext.VolumeContext)
	}
	return nil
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
		volumeName := actorVolumeID(actor.GetMetadata().GetUid(), volName)
		ref, err := apivalidation.ResolveNodePublishSecretRef(class.params, volumeName)
		if err != nil {
			return nil, apierror.FailedPrecondition("ExternalVolumeClass %q: %v", class.name, err)
		}
		plugin, release, err := registry.GetPlugin(ctx, class.driver)
		if err != nil {
			return nil, apierror.FailedPrecondition("failed to get volume plugin for driver %q (ExternalVolumeClass %q): %v", class.driver, class.name, err)
		}
		resp, err := callCreateVolume(ctx, plugin, release, volume.CreateVolumeRequest{
			Name:          volumeName,
			CapacityBytes: specVol.GetExternal().GetTemplate().GetCapacityBytes(),
			Parameters:    driverVolumeParameters(class.params),
			MountOptions:  class.mountOptions,
		})
		if err != nil {
			return nil, apierror.Internal("failed to create volume %q: %v", volName, err)
		}

		csi := &ateapi.CsiVolumeStatus{
			VolumeId:             resp.VolumeID,
			DriverName:           class.driver,
			VolumeContext:        driverVolumeParameters(resp.VolumeContext),
			NodePublishSecretRef: ref,
			MountOptions:         class.mountOptions,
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
