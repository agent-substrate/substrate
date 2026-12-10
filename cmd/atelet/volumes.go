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

package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"strings"
	"syscall"

	"go.ate.dev/substrate/cmd/atelet/internal/ateletpath"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/proto/ateletpb"
	"go.ate.dev/substrate/internal/proto/ateworkerpb"
	"go.ate.dev/substrate/internal/volume"
	"go.ate.dev/substrate/internal/volume/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

type externalVolumeMount struct {
	name    string
	source  *ateletpb.ExternalVolumeSource
	secrets map[string]string
}

// prepareExternalVolumeMounts reads the credentials for one Run or Restore
// before it changes actor state or publishes any volumes. Existing attachments
// still need their mount lifecycle when the ExternalVolumes preview gate is off.
func (s *Atelet) prepareExternalVolumeMounts(ctx context.Context, volumes []*ateletpb.Volume) ([]externalVolumeMount, error) {
	var mounts []externalVolumeMount
	for _, vol := range volumes {
		ext := vol.GetExternal()
		if ext == nil {
			continue
		}
		secrets, err := s.nodePublishSecrets(ctx, ext)
		if err != nil {
			return nil, err
		}
		mounts = append(mounts, externalVolumeMount{name: vol.GetName(), source: ext, secrets: secrets})
	}
	return mounts, nil
}

// mountExternalVolumes mounts each external volume. groups maps a volume to
// the primary group of the non-root containers that mount it, from
// externalVolumeGroups. A driver that supports VOLUME_MOUNT_GROUP gets that
// group at mount. Otherwise atelet sets it on the volume's top directory, and
// logs a warning if that fails.
func (s *Atelet) mountExternalVolumes(ctx context.Context, actorUID string, mounts []externalVolumeMount, groups map[string]uint32) error {
	for _, mount := range mounts {
		ext := mount.source
		hostPath := ateletpath.ExternalVolumeHostPath(actorUID, mount.name)
		if err := os.MkdirAll(hostPath, 0o750); err != nil {
			return fmt.Errorf("failed to create mount point %q: %w", hostPath, err)
		}
		slog.InfoContext(ctx, "Mounting volume", slog.String("volume_id", ext.GetStorageVolumeId()), slog.String("host_path", hostPath), slog.String("driver_name", ext.GetDriverName()))
		plugin, err := s.getPlugin(ctx, ext.GetDriverName())
		if err != nil {
			return fmt.Errorf("failed to get volume plugin for %q: %w", ext.GetDriverName(), err)
		}
		req := volume.MountVolumeRequest{
			NodePublishSecrets: mount.secrets,
			VolumeID:           ext.GetStorageVolumeId(),
			TargetPath:         hostPath,
			VolumeContext:      ext.GetVolumeContext(),
			PublishContext:     ext.GetPublishContext(),
			MountOptions:       ext.GetMountOptions(),
		}
		gid, setGroup := groups[mount.name]
		if setGroup && plugin.SupportsVolumeMountGroup() {
			req.VolumeMountGroup = strconv.FormatUint(uint64(gid), 10)
			setGroup = false
		}
		if err := plugin.MountVolume(ctx, req); err != nil {
			return fmt.Errorf("failed to mount volume %q to %q: %w", ext.GetStorageVolumeId(), hostPath, err)
		}
		if setGroup {
			// A failure doesn't fail the mount. Filesystems like root_squash NFS
			// or FUSE refuse chgrp, and atelet has no other way to grant access.
			if err := setVolumeGroup(ctx, hostPath, gid); err != nil {
				slog.WarnContext(ctx, "Could not set the group of an external volume, so non-root containers may not be able to write to it",
					slog.String("volume", mount.name), slog.Any("error", err))
			}
		}
	}
	return nil
}

func (s *Atelet) nodePublishSecrets(ctx context.Context, ext *ateletpb.ExternalVolumeSource) (map[string]string, error) {
	ref := ext.GetNodePublishSecretRef()
	if ref == nil {
		_, name := ext.GetVolumeContext()[csi.NodePublishSecretName]
		_, namespace := ext.GetVolumeContext()[csi.NodePublishSecretNamespace]
		if name || namespace {
			return nil, fmt.Errorf("control plane did not resolve the node publish Secret for volume %q", ext.GetStorageVolumeId())
		}
		return nil, nil
	}
	secret, err := s.volumeSecrets.Secrets(ref.Namespace).Get(ctx, ref.Name, metav1.GetOptions{})
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if retryableSecretReadError(err) {
			return nil, apierror.Unavailable("could not read node publish Secret %s/%s", ref.Namespace, ref.Name).WithCause(err)
		}
		return nil, fmt.Errorf("get node publish Secret %s/%s: %w", ref.Namespace, ref.Name, err)
	}
	if driver, scoped := secret.Annotations["ate.dev/csi-driver"]; scoped && driver != ext.GetDriverName() {
		return nil, fmt.Errorf("node publish Secret %s/%s does not authorize driver %q", ref.Namespace, ref.Name, ext.GetDriverName())
	}
	data := make(map[string]string, len(secret.Data))
	for k, v := range secret.Data {
		data[k] = string(v)
	}
	return data, nil
}

func retryableSecretReadError(err error) bool {
	var status apierrors.APIStatus
	if !errors.As(err, &status) {
		// Transport errors and client-side throttling can fail a read before
		// Kubernetes responds. A later resume can try the same reference.
		return true
	}
	code := status.Status().Code
	return code == http.StatusRequestTimeout || code == http.StatusTooManyRequests ||
		(code >= http.StatusInternalServerError && code < 600)
}

// externalVolumeModeBits are the mode bits atelet adds to an external volume's
// top directory when it sets its group, as Kubernetes fsGroup adds owner and
// group rwx and setgid. The others bits stay as the driver created them.
// Setgid makes new files and directories inherit the volume's group.
const externalVolumeModeBits = os.ModeSetgid | 0o770

// externalVolumeGroups maps each external volume that non-root containers
// mount to their primary group. Volumes that only root containers mount are
// left out. It fails if the non-root containers mounting a volume have
// different primary groups.
func externalVolumeGroups(spec *ateletpb.WorkloadSpec, containerSpecs []*ateworkerpb.ContainerSpec) (map[string]uint32, error) {
	external := make(map[string]bool)
	for _, vol := range spec.GetVolumes() {
		if vol.GetExternal() != nil {
			external[vol.GetName()] = true
		}
	}
	groups := make(map[string]uint32)
	mounters := make(map[string][]string)
	conflicts := make(map[string]bool)
	for i, ctr := range spec.GetContainers() {
		user := containerSpecs[i].GetUser()
		if user.GetUid() == 0 {
			continue
		}
		seen := make(map[string]bool)
		for _, vm := range ctr.GetVolumeMounts() {
			name := vm.GetName()
			if !external[name] || seen[name] {
				continue
			}
			seen[name] = true
			if gid, ok := groups[name]; ok && gid != user.GetGid() {
				conflicts[name] = true
			}
			groups[name] = user.GetGid()
			mounters[name] = append(mounters[name], fmt.Sprintf("%s (group %d)", ctr.GetName(), user.GetGid()))
		}
	}
	for _, vol := range spec.GetVolumes() {
		if name := vol.GetName(); conflicts[name] {
			return nil, apierror.InvalidArgument("non-root containers that mount volume %q must share a primary group: %s", name, strings.Join(mounters[name], ", "))
		}
	}
	return groups, nil
}

// setVolumeGroup sets the group of the directory at path to gid and adds
// externalVolumeModeBits to its mode. The owner stays as the driver created it.
func setVolumeGroup(ctx context.Context, path string, gid uint32) error {
	info, err := os.Stat(path)
	if err != nil {
		return err
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return fmt.Errorf("no owner information for %q", path)
	}
	mode := info.Mode() & (os.ModePerm | os.ModeSetuid | os.ModeSetgid | os.ModeSticky)
	if stat.Gid == gid && mode&externalVolumeModeBits == externalVolumeModeBits {
		return nil
	}
	if stat.Gid != 0 && stat.Gid != gid {
		slog.WarnContext(ctx, "Changing the group of an external volume from another non-root group, so containers in the old group may lose write access",
			slog.String("host_path", path), slog.Any("old_gid", stat.Gid), slog.Any("new_gid", gid))
	}
	if stat.Gid != gid {
		// Owner -1 keeps the owner, so this is chgrp.
		if err := os.Chown(path, -1, int(gid)); err != nil {
			return err
		}
	}
	// Chmod after Chown, which can clear the setgid bit.
	return os.Chmod(path, mode|externalVolumeModeBits)
}

func (s *Atelet) unmountExternalVolumes(ctx context.Context, actorUID string, volumes []*ateletpb.Volume) error {
	var errs []error
	for _, vol := range volumes {
		// Given that external volumes has been in the codebase for a while and
		// its preview-ness is solely around the API, and that the impact of
		// disabling the gate while in use would be an orphaned volume
		// attachment, we are NOT checking the ExternalVolumes gate in the
		// mount/unmount logic.
		ext := vol.GetExternal()
		if ext == nil {
			continue
		}
		hostPath := ateletpath.ExternalVolumeHostPath(actorUID, vol.GetName())
		slog.InfoContext(ctx, "Unmounting volume", slog.String("volume_id", ext.GetStorageVolumeId()), slog.String("host_path", hostPath), slog.String("driver_name", ext.GetDriverName()))
		// TODO: Standardize volume plugin lookup and error handling across control plane
		// and worker plane (e.g. via a shared helper).
		plugin, err := s.getPlugin(ctx, ext.GetDriverName())
		if err != nil {
			errs = append(errs, fmt.Errorf("failed to get volume plugin for %q (volume %q): %w", ext.GetDriverName(), ext.GetStorageVolumeId(), err))
			continue
		}
		if err := plugin.UnmountVolume(ctx, ext.GetStorageVolumeId(), hostPath); err != nil {
			if status.Code(err) == codes.NotFound || errors.Is(err, os.ErrNotExist) {
				slog.WarnContext(ctx, "Volume not found during unmount, assuming already unmounted", slog.String("volume_id", ext.GetStorageVolumeId()), slog.Any("error", err))
			} else {
				errs = append(errs, fmt.Errorf("failed to unmount volume %q from %q: %w", ext.GetStorageVolumeId(), hostPath, err))
			}
		}
	}
	return errors.Join(errs...)
}

func (s *Atelet) getPlugin(ctx context.Context, driverName string) (volume.VolumePluginWorkerPlane, error) {
	s.mu.RLock()
	plugin, ok := s.volumePlugins[driverName]
	s.mu.RUnlock()
	if ok {
		return plugin, nil
	}

	csiPlugin, err := csi.NewCSINodePlugin(ctx, driverName)
	if err != nil {
		return nil, err
	}

	s.mu.Lock()
	s.volumePlugins[driverName] = csiPlugin
	s.mu.Unlock()
	return csiPlugin, nil
}
