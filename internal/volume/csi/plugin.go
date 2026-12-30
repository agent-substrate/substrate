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

package csi

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/credbundle"
	"go.ate.dev/substrate/internal/nodepath"
	"go.ate.dev/substrate/internal/volume"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	// DefaultClientCertPath is the path to the pod identity credential bundle.
	DefaultClientCertPath = "/run/podidentity.podcert.ate.dev/credential-bundle.pem"
	// DefaultCACertPath is the path to the servicedns trust bundle.
	DefaultCACertPath = "/run/servicedns.podcert.ate.dev/trust-bundle.pem"
)

type tlsPaths struct {
	clientCert string
	caCert     string
}

var defaultTLSPaths = tlsPaths{
	clientCert: DefaultClientCertPath,
	caCert:     DefaultCACertPath,
}

// Plugin implements volume.VolumePluginControlPlane and volume.VolumePluginWorkerPlane using the CSI Client.
type Plugin struct {
	client           *Client
	driverName       string
	stagingDirPrefix string

	// capsMu guards controllerCaps and nodeCaps. The maps are built by
	// InitControllerCapabilities and InitNodeCapabilities, and an RPC is
	// disabled once the driver returns Unimplemented for it.
	capsMu         sync.RWMutex
	controllerCaps map[csi.ControllerServiceCapability_RPC_Type]bool
	nodeCaps       map[csi.NodeServiceCapability_RPC_Type]bool
}

// Ensure Plugin implements volume.VolumePluginControlPlane and VolumePluginWorkerPlane
var _ volume.VolumePluginControlPlane = (*Plugin)(nil)
var _ volume.VolumePluginWorkerPlane = (*Plugin)(nil)

// NewPlugin creates a new Plugin adapter. Call InitControllerCapabilities or
// InitNodeCapabilities before use; until then, no optional RPC is reported as supported.
func NewPlugin(client *Client, driverName string) *Plugin {
	return &Plugin{
		client:           client,
		driverName:       driverName,
		stagingDirPrefix: filepath.Join(nodepath.BasePath, "staging"),
	}
}

// Close closes the underlying CSI client connection.
func (p *Plugin) Close() error {
	if p == nil || p.client == nil {
		return nil
	}
	return p.client.Close()
}

// SupportsControllerCapability reports whether the driver supports the given controller RPC.
func (p *Plugin) SupportsControllerCapability(rpc csi.ControllerServiceCapability_RPC_Type) bool {
	p.capsMu.RLock()
	defer p.capsMu.RUnlock()
	return p.controllerCaps[rpc]
}

// SupportsNodeCapability reports whether the driver supports the given node RPC.
func (p *Plugin) SupportsNodeCapability(rpc csi.NodeServiceCapability_RPC_Type) bool {
	p.capsMu.RLock()
	defer p.capsMu.RUnlock()
	return p.nodeCaps[rpc]
}

// disableControllerCap records that the driver does not implement the given controller RPC.
func (p *Plugin) disableControllerCap(rpc csi.ControllerServiceCapability_RPC_Type) {
	p.capsMu.Lock()
	defer p.capsMu.Unlock()
	if p.controllerCaps == nil {
		p.controllerCaps = make(map[csi.ControllerServiceCapability_RPC_Type]bool)
	}
	p.controllerCaps[rpc] = false
}

// disableNodeCap records that the driver does not implement the given node RPC.
func (p *Plugin) disableNodeCap(rpc csi.NodeServiceCapability_RPC_Type) {
	p.capsMu.Lock()
	defer p.capsMu.Unlock()
	if p.nodeCaps == nil {
		p.nodeCaps = make(map[csi.NodeServiceCapability_RPC_Type]bool)
	}
	p.nodeCaps[rpc] = false
}

// InitControllerCapabilities queries and caches ControllerGetCapabilities from the driver.
// If the query fails or reports no capabilities, every controller RPC is assumed supported.
func (p *Plugin) InitControllerCapabilities(ctx context.Context) {
	caps := make(map[csi.ControllerServiceCapability_RPC_Type]bool)
	resp, err := p.client.ControllerGetCapabilities(ctx, &csi.ControllerGetCapabilitiesRequest{})
	for _, c := range resp.GetCapabilities() {
		if rpc := c.GetRpc(); rpc != nil {
			caps[rpc.GetType()] = true
		}
	}
	if err != nil || len(caps) == 0 {
		slog.WarnContext(ctx, "CSI ControllerGetCapabilities failed or reported no capabilities; assuming all controller RPCs are supported", slog.Any("error", err))
		for v := range csi.ControllerServiceCapability_RPC_Type_name {
			if rpc := csi.ControllerServiceCapability_RPC_Type(v); rpc != csi.ControllerServiceCapability_RPC_UNKNOWN {
				caps[rpc] = true
			}
		}
	}
	p.capsMu.Lock()
	defer p.capsMu.Unlock()
	p.controllerCaps = caps
}

// InitNodeCapabilities queries and caches NodeGetCapabilities from the driver.
// If the query fails or reports no capabilities, every node RPC is assumed
// supported, but VOLUME_MOUNT_GROUP is not. A driver without it ignores or
// rejects the group, and unlike an RPC it can't be turned off later.
func (p *Plugin) InitNodeCapabilities(ctx context.Context) {
	caps := make(map[csi.NodeServiceCapability_RPC_Type]bool)
	resp, err := p.client.NodeGetCapabilities(ctx, &csi.NodeGetCapabilitiesRequest{})
	for _, c := range resp.GetCapabilities() {
		if rpc := c.GetRpc(); rpc != nil {
			caps[rpc.GetType()] = true
		}
	}
	if err != nil || len(caps) == 0 {
		slog.WarnContext(ctx, "CSI NodeGetCapabilities failed or reported no capabilities; assuming all node RPCs except VOLUME_MOUNT_GROUP are supported", slog.Any("error", err))
		for v := range csi.NodeServiceCapability_RPC_Type_name {
			if rpc := csi.NodeServiceCapability_RPC_Type(v); rpc != csi.NodeServiceCapability_RPC_UNKNOWN && rpc != csi.NodeServiceCapability_RPC_VOLUME_MOUNT_GROUP {
				caps[rpc] = true
			}
		}
	}
	p.capsMu.Lock()
	defer p.capsMu.Unlock()
	p.nodeCaps = caps
}

// DriverName returns the driver name obtained from the CSI plugin.
func (p *Plugin) DriverName(ctx context.Context) (string, error) {
	resp, err := p.client.GetPluginInfo(ctx, &csi.GetPluginInfoRequest{})
	if err != nil {
		return "", err
	}
	return resp.GetName(), nil
}

// CreateVolume maps to CSI Controller CreateVolume.
func (p *Plugin) CreateVolume(ctx context.Context, req volume.CreateVolumeRequest) (volume.CreateVolumeResponse, error) {
	csiReq := &csi.CreateVolumeRequest{
		Name: req.Name,
		CapacityRange: &csi.CapacityRange{
			RequiredBytes: req.CapacityBytes,
		},
		VolumeCapabilities: getStandardCapabilities(req.MountOptions),
		Parameters:         req.Parameters,
	}
	if req.SourceSnapshotID != "" {
		// Like CreateSnapshot, refuse locally rather than ask a driver that
		// cannot handle snapshots to restore from one.
		if !p.SupportsControllerCapability(csi.ControllerServiceCapability_RPC_CREATE_DELETE_SNAPSHOT) {
			return volume.CreateVolumeResponse{}, fmt.Errorf("CSI driver does not support restoring from snapshot %q", req.SourceSnapshotID)
		}
		csiReq.VolumeContentSource = &csi.VolumeContentSource{
			Type: &csi.VolumeContentSource_Snapshot{
				Snapshot: &csi.VolumeContentSource_SnapshotSource{
					SnapshotId: req.SourceSnapshotID,
				},
			},
		}
	}

	resp, err := p.client.CreateVolume(ctx, csiReq)
	if err != nil {
		return volume.CreateVolumeResponse{}, fmt.Errorf("CSI CreateVolume failed: %w", err)
	}

	if resp.GetVolume() == nil {
		return volume.CreateVolumeResponse{}, fmt.Errorf("CSI CreateVolume response returned nil volume")
	}

	restoredFrom := resp.GetVolume().GetContentSource().GetSnapshot().GetSnapshotId()
	if req.SourceSnapshotID != "" && restoredFrom == "" {
		// A driver that ignores the requested source returns an empty volume
		// and reports success, which for a restore is silent data loss.
		//
		// Only the presence of a snapshot ID is checked, not that it
		// matches the request: drivers may report the source in their own
		// format. GCE PD, for example, reports the disk's numeric
		// sourceSnapshotId rather than the projects/.../snapshots/... handle
		// it was given. Kubernetes' external-provisioner checks the same way.
		//
		// The caller only knows the volume by its requested name, not the ID
		// the driver issued, so delete it here rather than leak it. NotFound
		// means the volume is already gone.
		volumeID := resp.GetVolume().GetVolumeId()
		if delErr := p.DeleteVolume(ctx, volumeID); delErr != nil && status.Code(delErr) != codes.NotFound {
			// %v keeps DeleteVolume's gRPC code out of the CreateVolume error.
			return volume.CreateVolumeResponse{}, fmt.Errorf("CSI CreateVolume did not report restoring from requested snapshot %q, and deleting volume %q failed: %v", req.SourceSnapshotID, volumeID, delErr)
		}
		return volume.CreateVolumeResponse{}, fmt.Errorf("CSI CreateVolume did not report restoring from requested snapshot %q", req.SourceSnapshotID)
	}

	return volume.CreateVolumeResponse{
		VolumeID:                resp.GetVolume().GetVolumeId(),
		VolumeContext:           resp.GetVolume().GetVolumeContext(),
		ContentSourceSnapshotID: restoredFrom,
	}, nil
}

// DeleteVolume maps to CSI Controller DeleteVolume.
func (p *Plugin) DeleteVolume(ctx context.Context, volumeID string) error {
	req := &csi.DeleteVolumeRequest{
		VolumeId: volumeID,
	}

	_, err := p.client.DeleteVolume(ctx, req)
	if err != nil {
		return fmt.Errorf("CSI DeleteVolume failed: %w", err)
	}
	return nil
}

// AttachVolume maps to CSI Controller ControllerPublishVolume.
func (p *Plugin) AttachVolume(ctx context.Context, req volume.AttachVolumeRequest) (volume.AttachVolumeResponse, error) {
	if !p.SupportsControllerCapability(csi.ControllerServiceCapability_RPC_PUBLISH_UNPUBLISH_VOLUME) {
		slog.DebugContext(ctx, "Driver does not support ControllerPublishVolume; skipping attach", slog.String("volume_id", req.VolumeID), slog.String("node", req.Node))
		return volume.AttachVolumeResponse{}, nil
	}

	csiReq := &csi.ControllerPublishVolumeRequest{
		VolumeId:         req.VolumeID,
		NodeId:           req.Node,
		VolumeCapability: getStandardCapabilities(req.MountOptions)[0], // Use primary capability
		Readonly:         false,
	}

	resp, err := p.client.ControllerPublishVolume(ctx, csiReq)
	if err != nil {
		if status.Code(err) == codes.Unimplemented {
			slog.WarnContext(ctx, "CSI ControllerPublishVolume is unimplemented by driver; skipping attach", slog.String("volume_id", req.VolumeID), slog.String("node", req.Node))
			p.disableControllerCap(csi.ControllerServiceCapability_RPC_PUBLISH_UNPUBLISH_VOLUME)
			return volume.AttachVolumeResponse{}, nil
		}
		return volume.AttachVolumeResponse{}, fmt.Errorf("CSI ControllerPublishVolume failed: %w", err)
	}

	return volume.AttachVolumeResponse{PublishContext: resp.GetPublishContext()}, nil
}

// DetachVolume maps to CSI Controller ControllerUnpublishVolume.
func (p *Plugin) DetachVolume(ctx context.Context, volumeID string, node string) error {
	if !p.SupportsControllerCapability(csi.ControllerServiceCapability_RPC_PUBLISH_UNPUBLISH_VOLUME) {
		slog.DebugContext(ctx, "Driver does not support ControllerPublishVolume; skipping detach", slog.String("volume_id", volumeID), slog.String("node", node))
		return nil
	}

	req := &csi.ControllerUnpublishVolumeRequest{
		VolumeId: volumeID,
		NodeId:   node,
	}

	_, err := p.client.ControllerUnpublishVolume(ctx, req)
	if err != nil {
		if status.Code(err) == codes.Unimplemented {
			slog.WarnContext(ctx, "CSI ControllerUnpublishVolume is unimplemented by driver; skipping detach", slog.String("volume_id", volumeID), slog.String("node", node))
			p.disableControllerCap(csi.ControllerServiceCapability_RPC_PUBLISH_UNPUBLISH_VOLUME)
			return nil
		}
		return fmt.Errorf("CSI ControllerUnpublishVolume failed: %w", err)
	}
	return nil
}

// CreateSnapshot maps to CSI Controller CreateSnapshot.
func (p *Plugin) CreateSnapshot(ctx context.Context, req volume.CreateSnapshotRequest) (volume.Snapshot, error) {
	if !p.SupportsControllerCapability(csi.ControllerServiceCapability_RPC_CREATE_DELETE_SNAPSHOT) {
		return volume.Snapshot{}, fmt.Errorf("CSI driver does not support CreateSnapshot")
	}
	resp, err := p.client.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{
		Name:           req.Name,
		SourceVolumeId: req.SourceVolumeID,
		Parameters:     req.Parameters,
	})
	if err != nil {
		if status.Code(err) == codes.Unimplemented {
			p.disableControllerCap(csi.ControllerServiceCapability_RPC_CREATE_DELETE_SNAPSHOT)
		}
		return volume.Snapshot{}, fmt.Errorf("CSI CreateSnapshot failed: %w", err)
	}
	if resp.GetSnapshot().GetSnapshotId() == "" {
		return volume.Snapshot{}, fmt.Errorf("CSI CreateSnapshot response returned no snapshot ID")
	}
	return snapshotFromCSI(resp.GetSnapshot()), nil
}

// GetSnapshot reads a snapshot by handle via CSI Controller GetSnapshot,
// falling back to ListSnapshots filtered by snapshot_id when GetSnapshot is
// unsupported or unimplemented. A driver supporting neither returns an error
// wrapping errors.ErrUnsupported.
func (p *Plugin) GetSnapshot(ctx context.Context, snapshotID string) (volume.Snapshot, bool, error) {
	if snapshotID == "" {
		// An empty filter would list every snapshot the driver holds.
		return volume.Snapshot{}, false, fmt.Errorf("snapshot ID is required")
	}
	if p.SupportsControllerCapability(csi.ControllerServiceCapability_RPC_GET_SNAPSHOT) {
		resp, err := p.client.GetSnapshot(ctx, &csi.GetSnapshotRequest{
			SnapshotId: snapshotID,
		})
		if err == nil {
			if snap := resp.GetSnapshot(); snap != nil && snap.GetSnapshotId() != "" {
				return snapshotFromCSI(snap), true, nil
			}
			return volume.Snapshot{}, false, nil
		}
		if status.Code(err) == codes.NotFound {
			return volume.Snapshot{}, false, nil
		}
		if status.Code(err) != codes.Unimplemented {
			return volume.Snapshot{}, false, fmt.Errorf("CSI GetSnapshot failed: %w", err)
		}
		p.disableControllerCap(csi.ControllerServiceCapability_RPC_GET_SNAPSHOT)
	}
	if !p.SupportsControllerCapability(csi.ControllerServiceCapability_RPC_LIST_SNAPSHOTS) {
		return volume.Snapshot{}, false, fmt.Errorf("CSI driver does not support GetSnapshot or ListSnapshots: %w", errors.ErrUnsupported)
	}
	resp, err := p.client.ListSnapshots(ctx, &csi.ListSnapshotsRequest{
		SnapshotId: snapshotID,
	})
	if err != nil {
		if status.Code(err) == codes.Unimplemented {
			p.disableControllerCap(csi.ControllerServiceCapability_RPC_LIST_SNAPSHOTS)
			return volume.Snapshot{}, false, fmt.Errorf("CSI ListSnapshots is unimplemented by driver: %w", errors.ErrUnsupported)
		}
		// Some drivers answer NotFound for an unknown snapshot_id filter
		// instead of an empty list.
		if status.Code(err) == codes.NotFound {
			return volume.Snapshot{}, false, nil
		}
		return volume.Snapshot{}, false, fmt.Errorf("CSI ListSnapshots failed: %w", err)
	}
	// Filtering by snapshot_id yields at most one entry, and an empty list for
	// a handle the driver no longer has.
	for _, entry := range resp.GetEntries() {
		if snap := entry.GetSnapshot(); snap.GetSnapshotId() == snapshotID {
			return snapshotFromCSI(snap), true, nil
		}
	}
	return volume.Snapshot{}, false, nil
}

// DeleteSnapshot maps to CSI Controller DeleteSnapshot.
//
// Unlike CreateSnapshot, it is not skipped when the cached capabilities say
// the driver cannot snapshot: the caller holds a handle the driver issued, and
// skipping the call would leak it.
func (p *Plugin) DeleteSnapshot(ctx context.Context, snapshotID string) error {
	if snapshotID == "" {
		return fmt.Errorf("snapshot ID is required")
	}
	// The CSI spec requires DeleteSnapshot to succeed for a snapshot that does
	// not exist, but not every driver honors that, and cleanup must stay
	// retryable either way.
	_, err := p.client.DeleteSnapshot(ctx, &csi.DeleteSnapshotRequest{
		SnapshotId: snapshotID,
	})
	if err != nil && status.Code(err) != codes.NotFound {
		return fmt.Errorf("CSI DeleteSnapshot failed: %w", err)
	}
	return nil
}

// ControllerCapabilities reports the snapshot capabilities cached by
// InitControllerCapabilities, narrowed by any RPC the driver has since
// returned Unimplemented for. It does not call the driver.
func (p *Plugin) ControllerCapabilities(context.Context) (volume.Capabilities, error) {
	return volume.Capabilities{
		CreateDeleteSnapshot: p.SupportsControllerCapability(csi.ControllerServiceCapability_RPC_CREATE_DELETE_SNAPSHOT),
		GetSnapshot:          p.SupportsControllerCapability(csi.ControllerServiceCapability_RPC_GET_SNAPSHOT),
		ListSnapshots:        p.SupportsControllerCapability(csi.ControllerServiceCapability_RPC_LIST_SNAPSHOTS),
	}, nil
}

func snapshotFromCSI(snap *csi.Snapshot) volume.Snapshot {
	return volume.Snapshot{
		SnapshotID:     snap.GetSnapshotId(),
		SourceVolumeID: snap.GetSourceVolumeId(),
		ReadyToUse:     snap.GetReadyToUse(),
		SizeBytes:      snap.GetSizeBytes(),
	}
}

// SupportsVolumeMountGroup reports whether the driver reports the
// VOLUME_MOUNT_GROUP node capability.
func (p *Plugin) SupportsVolumeMountGroup() bool {
	return p.SupportsNodeCapability(csi.NodeServiceCapability_RPC_VOLUME_MOUNT_GROUP)
}

// MountVolume maps to CSI Node NodePublishVolume.
// It also handles NodeStageVolume staging if required by the driver.
func (p *Plugin) MountVolume(ctx context.Context, req volume.MountVolumeRequest) error {
	stagingPath, err := p.stageVolume(ctx, req)
	if err != nil {
		return err
	}

	csiReq := &csi.NodePublishVolumeRequest{
		VolumeId:          req.VolumeID,
		StagingTargetPath: stagingPath,
		TargetPath:        req.TargetPath,
		VolumeCapability:  mountCapability(req.VolumeMountGroup, req.MountOptions),
		Readonly:          false,
		VolumeContext:     req.VolumeContext,
		PublishContext:    req.PublishContext,
	}

	if _, err := p.client.NodePublishVolume(ctx, csiReq); err != nil {
		return fmt.Errorf("CSI NodePublishVolume failed: %w", err)
	}
	return nil
}

// stageVolume calls NodeStageVolume if the driver supports it. It returns the staging
// path, or an empty string if the volume was not staged.
func (p *Plugin) stageVolume(ctx context.Context, req volume.MountVolumeRequest) (string, error) {
	if !p.SupportsNodeCapability(csi.NodeServiceCapability_RPC_STAGE_UNSTAGE_VOLUME) {
		return "", nil
	}

	stagingPath := p.stagingDir(req.VolumeID)
	if err := os.MkdirAll(stagingPath, 0750); err != nil {
		return "", fmt.Errorf("failed to create staging directory %q: %w", stagingPath, err)
	}

	// Staging dirs are named by a hash, so log which volume this one is for.
	slog.InfoContext(ctx, "Staging CSI volume", slog.String("volume_id", req.VolumeID), slog.String("staging_path", stagingPath))
	csiReq := &csi.NodeStageVolumeRequest{
		VolumeId:          req.VolumeID,
		StagingTargetPath: stagingPath,
		VolumeCapability:  mountCapability(req.VolumeMountGroup, req.MountOptions),
		VolumeContext:     req.VolumeContext,
		PublishContext:    req.PublishContext,
	}

	_, err := p.client.NodeStageVolume(ctx, csiReq)
	if status.Code(err) == codes.Unimplemented {
		slog.WarnContext(ctx, "CSI NodeStageVolume is unimplemented by driver; skipping staging", slog.String("volume_id", req.VolumeID))
		p.disableNodeCap(csi.NodeServiceCapability_RPC_STAGE_UNSTAGE_VOLUME)
		removeStagingDir(ctx, stagingPath)
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("CSI NodeStageVolume failed: %w", err)
	}
	return stagingPath, nil
}

// UnmountVolume maps to CSI Node NodeUnpublishVolume.
// It also handles NodeUnstageVolume if staging was used.
func (p *Plugin) UnmountVolume(ctx context.Context, volumeID string, targetPath string) error {
	req := &csi.NodeUnpublishVolumeRequest{
		VolumeId:   volumeID,
		TargetPath: targetPath,
	}

	if _, err := p.client.NodeUnpublishVolume(ctx, req); err != nil {
		return fmt.Errorf("CSI NodeUnpublishVolume failed: %w", err)
	}

	return p.unstageVolume(ctx, volumeID)
}

// unstageVolume calls NodeUnstageVolume and removes the staging directory if the
// driver supports staging.
func (p *Plugin) unstageVolume(ctx context.Context, volumeID string) error {
	if !p.SupportsNodeCapability(csi.NodeServiceCapability_RPC_STAGE_UNSTAGE_VOLUME) {
		return nil
	}

	stagingPath := p.stagingDir(volumeID)
	req := &csi.NodeUnstageVolumeRequest{
		VolumeId:          volumeID,
		StagingTargetPath: stagingPath,
	}

	_, err := p.client.NodeUnstageVolume(ctx, req)
	if status.Code(err) == codes.Unimplemented {
		slog.WarnContext(ctx, "CSI NodeUnstageVolume is unimplemented by driver; skipping unstaging", slog.String("volume_id", volumeID))
		p.disableNodeCap(csi.NodeServiceCapability_RPC_STAGE_UNSTAGE_VOLUME)
	} else if err != nil {
		return fmt.Errorf("CSI NodeUnstageVolume failed: %w", err)
	}

	removeStagingDir(ctx, stagingPath)
	return nil
}

// stagingDir returns the staging directory for volumeID. The directory is named
// by a hash of the ID, which is the driver's own string, and is scoped to the
// driver because IDs are only unique within one.
func (p *Plugin) stagingDir(volumeID string) string {
	sum := sha256.Sum256([]byte(volumeID))
	return filepath.Join(p.stagingDirPrefix, p.driverName, hex.EncodeToString(sum[:]), "mount")
}

// removeStagingDir removes an empty staging directory and its per-volume
// parent, logging any failure.
func removeStagingDir(ctx context.Context, stagingPath string) {
	for _, dir := range []string{stagingPath, filepath.Dir(stagingPath)} {
		if err := os.Remove(dir); err != nil && !os.IsNotExist(err) {
			slog.WarnContext(ctx, "failed to remove staging directory", slog.String("path", dir), slog.Any("error", err))
			return // The parent cannot be empty either.
		}
	}
}

// Helper to provide standard capabilities for general volume operations.
// TODO: Support and expose different volume access modes (e.g. ReadWriteMany, ReadOnlyMany)
// instead of hardcoding SingleNodeWriter.
func getStandardCapabilities(mountFlags []string) []*csi.VolumeCapability {
	return []*csi.VolumeCapability{
		{
			AccessMode: &csi.VolumeCapability_AccessMode{
				Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
			},
			AccessType: &csi.VolumeCapability_Mount{
				Mount: &csi.VolumeCapability_MountVolume{
					MountFlags: mountFlags,
				},
			},
		},
	}
}

// mountCapability is the primary standard capability with volumeMountGroup,
// which NodeStageVolume and NodePublishVolume both take.
func mountCapability(volumeMountGroup string, mountFlags []string) *csi.VolumeCapability {
	capability := getStandardCapabilities(mountFlags)[0]
	capability.GetMount().VolumeMountGroup = volumeMountGroup
	return capability
}

// NewCSINodePlugin establishes a CSI node client over the kubelet plugin
// unix socket for driverName and returns a verified Plugin instance.
func NewCSINodePlugin(ctx context.Context, driverName string) (*Plugin, error) {
	if driverName == "" || driverName == "." || driverName == ".." || strings.ContainsAny(driverName, `/\`) {
		return nil, fmt.Errorf("invalid CSI driver name %q", driverName)
	}
	return dialCSIPlugin(ctx, "unix://"+kubeletPluginSocketPath(driverName), nil, driverName, false)
}

// NewCSIControllerPlugin establishes a CSI controller client from cfg and returns a verified Plugin instance.
func NewCSIControllerPlugin(ctx context.Context, cfg *ateapi.CsiDriver, driverName string) (*Plugin, error) {
	return newCSIControllerPlugin(ctx, cfg, driverName, defaultTLSPaths)
}

func newCSIControllerPlugin(ctx context.Context, cfg *ateapi.CsiDriver, driverName string, paths tlsPaths) (*Plugin, error) {
	if cfg == nil {
		return nil, fmt.Errorf("missing CsiDriver for %q", driverName)
	}
	ep := cfg.GetControllerEndpoint()
	if ep.GetHost() == "" || ep.GetPort() <= 0 || ep.GetPort() > 65535 {
		return nil, fmt.Errorf("invalid controller endpoint for %q: host=%q port=%d", driverName, ep.GetHost(), ep.GetPort())
	}

	tlsCfg, err := resolveTLSConfig(cfg, paths)
	if err != nil {
		return nil, fmt.Errorf("failed to resolve TLS config for %q: %w", driverName, err)
	}

	endpoint := "tcp://" + net.JoinHostPort(ep.GetHost(), strconv.Itoa(int(ep.GetPort())))
	return dialCSIPlugin(ctx, endpoint, tlsCfg, driverName, true)
}

func dialCSIPlugin(ctx context.Context, endpoint string, tlsCfg *tls.Config, driverName string, isController bool) (*Plugin, error) {
	csiClient, err := NewCSIClient(endpoint, tlsCfg)
	if err != nil {
		return nil, fmt.Errorf("failed to initialize CSI client from endpoint %q: %w", endpoint, err)
	}
	csiPlugin := NewPlugin(csiClient, driverName)

	// Verify CSI plugin reported name matches requested name.
	reportedName, err := csiPlugin.DriverName(ctx)
	if err != nil {
		csiClient.Close()
		return nil, fmt.Errorf("failed to get driver name from plugin %q: %w", driverName, err)
	}
	if reportedName != driverName {
		csiClient.Close()
		return nil, fmt.Errorf("reported driver name %q does not match requested name %q", reportedName, driverName)
	}

	// Capability discovery is best-effort; if it fails or reports nothing, every RPC is assumed supported.
	if isController {
		csiPlugin.InitControllerCapabilities(ctx)
	} else {
		csiPlugin.InitNodeCapabilities(ctx)
	}

	return csiPlugin, nil
}

func resolveTLSConfig(cfg *ateapi.CsiDriver, paths tlsPaths) (*tls.Config, error) {
	tlsCfg := cfg.GetTls()
	if tlsCfg == nil {
		return nil, nil
	}

	serverName := tlsCfg.GetServerName()
	if serverName == "" {
		return nil, fmt.Errorf("tls.serverName is required when TLS is enabled")
	}

	caCache := newCAPoolCache(paths.caCert)

	// Verify CA pool exists, is readable, and populate the initial cache.
	if _, err := caCache.getCertPool(); err != nil {
		return nil, fmt.Errorf("failed to load CA cert pool from %q: %w", paths.caCert, err)
	}

	return &tls.Config{
		MinVersion: tls.VersionTLS13,
		ServerName: serverName,
		// NextProtos configures ALPN h2 for gRPC over TLS.
		NextProtos: []string{"h2"},
		// Load Client Certificate dynamically.
		// In Substrate's Pod Identity model, certificates are projected into the pod
		// as files by the kubelet (via Substrate's podcertcontroller).
		// Kubelet handles the rotation of these files on disk.
		// credbundle.ClientLoader monitors these files and automatically reloads
		// them when they change, ensuring rotation is picked up on subsequent handshakes.
		GetClientCertificate: credbundle.ClientLoader(paths.clientCert),
		// Dynamic CA Reloading:
		// Standard tls.Config.RootCAs is a static cert pool evaluated at construction time.
		// To automatically pick up CA trust bundle rotations on disk without restarting the process,
		// we set InsecureSkipVerify=true and verify the server certificate chain dynamically
		// against the CA bundle in VerifyConnection.
		// caCache avoids re-reading and re-parsing the CA bundle from disk on every handshake
		// unless the file has changed.
		InsecureSkipVerify: true,
		VerifyConnection: func(state tls.ConnectionState) error {
			if len(state.PeerCertificates) == 0 {
				return fmt.Errorf("server did not present certificates")
			}

			roots, err := caCache.getCertPool()
			if err != nil {
				return fmt.Errorf("failed to load CA cert pool from %q: %w", paths.caCert, err)
			}

			intermediates := x509.NewCertPool()
			for _, cert := range state.PeerCertificates[1:] {
				intermediates.AddCert(cert)
			}

			leaf := state.PeerCertificates[0]
			opts := x509.VerifyOptions{
				DNSName:       serverName,
				Roots:         roots,
				Intermediates: intermediates,
				KeyUsages:     []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
			}
			if _, err := leaf.Verify(opts); err != nil {
				return fmt.Errorf("failed to verify server certificate against CA in %q: %w", paths.caCert, err)
			}
			return nil
		},
	}, nil
}

// caPoolCache holds the parsed *x509.CertPool and file stat so unchanged CA trust bundles
// are not re-read from disk on every TLS handshake.
type caPoolCache struct {
	path string

	mu   sync.Mutex
	fi   os.FileInfo
	pool *x509.CertPool
}

func newCAPoolCache(path string) *caPoolCache {
	return &caPoolCache{path: path}
}

// isFileUnchanged reports whether newFi is the same file as the stat the cached
// pool was parsed from.
func (c *caPoolCache) isFileUnchanged(newFi os.FileInfo) bool {
	if c.fi == nil || newFi == nil {
		return false
	}
	return os.SameFile(c.fi, newFi) && c.fi.ModTime().Equal(newFi.ModTime()) && c.fi.Size() == newFi.Size()
}

// getCertPool returns the parsed CA cert pool, re-reading the file only when it has changed
// on disk (identity, modification time, or size).
func (c *caPoolCache) getCertPool() (*x509.CertPool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	fi, err := os.Stat(c.path)
	if err != nil {
		return nil, fmt.Errorf("failed to stat CA cert file %q: %w", c.path, err)
	}

	if c.pool != nil && c.isFileUnchanged(fi) {
		return c.pool, nil
	}

	pool, err := parseCertPool(c.path)
	if err != nil {
		return nil, err
	}

	c.fi, c.pool = fi, pool
	return c.pool, nil
}

func parseCertPool(path string) (*x509.CertPool, error) {
	certBytes, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("failed to read cert file %q: %w", path, err)
	}

	pool := x509.NewCertPool()
	if ok := pool.AppendCertsFromPEM(certBytes); !ok {
		return nil, fmt.Errorf("failed to parse any certificates from %q", path)
	}
	return pool, nil
}

// kubeletPluginSocketPath is the CSI driver socket in the kubelet plugins directory.
func kubeletPluginSocketPath(driverName string) string {
	return filepath.Join("/var/lib/kubelet/plugins", driverName, "csi.sock")
}
