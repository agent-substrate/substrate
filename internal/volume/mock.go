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

package volume

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"

	"go.ate.dev/substrate/internal/nodepath"
)

// Use a directory that is shared between atelet and worker but not cleaned up by atelet
var mockVolumeDirectories string = filepath.Join(nodepath.BasePath, "mockvolumes")

var (
	_ VolumePluginControlPlane = (*MockVolumePlugin)(nil)
	_ VolumePluginWorkerPlane  = (*MockVolumePlugin)(nil)
)

// MockVolumePlugin is a simple implementation of VolumePluginControlPlane and VolumePluginWorkerPlane for testing purposes.
//
// It creates a subdirectory on the host for each actor. This only persists data if the actor
// is scheduled to the same host.
//
// This plugin also does not cleanup the subdirectories, so that has to be done by the test infrastructure.
//
// The control-plane methods (Create/Delete/Attach/DetachVolume) are
// intentionally stateless no-ops: they log and succeed, with no bookkeeping
// of which volumes exist or which node they're attached to. Nothing reads
// that state - the e2e test that exercises this plugin verifies the volume
// actually worked by checking the real file MountVolume writes on the node,
// not by querying the plugin. A stateful mock used to track this in an
// in-process map, which broke once ate-api-server ran multiple replicas
// (whichever replica handled a given RPC had no idea what a different
// replica's map contained); going stateless removes the bug class instead
// of syncing the state, since nothing actually needs it.
type MockVolumePlugin struct{}

// NewMockVolumePlugin creates a new MockVolumePlugin.
func NewMockVolumePlugin() *MockVolumePlugin {
	return &MockVolumePlugin{}
}

// DriverName returns the driver name for mock plugin.
func (p *MockVolumePlugin) DriverName(ctx context.Context) (string, error) {
	return "mock.ate.dev", nil
}

// CreateVolume simulates volume provisioning.
func (p *MockVolumePlugin) CreateVolume(ctx context.Context, req CreateVolumeRequest) (CreateVolumeResponse, error) {
	volumeID := "mock-vol-" + req.Name
	slog.InfoContext(ctx, "MockVolumePlugin.CreateVolume", slog.String("name", req.Name), slog.Int64("capacity_bytes", req.CapacityBytes), slog.String("volumeID", volumeID))
	return CreateVolumeResponse{
		VolumeID:                volumeID,
		VolumeContext:           req.Parameters,
		CapacityBytes:           req.CapacityBytes,
		ContentSourceSnapshotID: req.SourceSnapshotID,
	}, nil
}

// DeleteVolume simulates volume deletion.
func (p *MockVolumePlugin) DeleteVolume(ctx context.Context, volumeID string) error {
	slog.InfoContext(ctx, "MockVolumePlugin.DeleteVolume", slog.String("volumeID", volumeID))
	return nil
}

// AttachVolume simulates volume attachment to a node. It returns simulated
// publish context metadata reflecting the target node and volume.
func (p *MockVolumePlugin) AttachVolume(ctx context.Context, req AttachVolumeRequest) (AttachVolumeResponse, error) {
	slog.InfoContext(ctx, "MockVolumePlugin.AttachVolume", slog.String("volumeID", req.VolumeID), slog.String("node", req.Node))
	return AttachVolumeResponse{
		PublishContext: map[string]string{
			"mock.ate.dev/attached-node": req.Node,
			"mock.ate.dev/device-path":   "/dev/mock-" + req.VolumeID,
		},
	}, nil
}

// DetachVolume simulates volume detachment from a node.
func (p *MockVolumePlugin) DetachVolume(ctx context.Context, volumeID string, node string) error {
	slog.InfoContext(ctx, "MockVolumePlugin.DetachVolume", slog.String("volumeID", volumeID), slog.String("node", node))
	return nil
}

// CreateSnapshot simulates snapshotting a volume. Like the other control-plane
// methods it keeps no state, so the handle is derived from the request and the
// snapshot is immediately ready.
func (p *MockVolumePlugin) CreateSnapshot(ctx context.Context, req CreateSnapshotRequest) (Snapshot, error) {
	snapshotID := "mock-snap-" + req.Name
	slog.InfoContext(ctx, "MockVolumePlugin.CreateSnapshot", slog.String("name", req.Name), slog.String("sourceVolumeID", req.SourceVolumeID), slog.String("snapshotID", snapshotID))
	return Snapshot{
		SnapshotID:     snapshotID,
		SourceVolumeID: req.SourceVolumeID,
		ReadyToUse:     true,
	}, nil
}

// GetSnapshot reports any handle as present and ready. Being stateless, the
// mock cannot tell a handle it issued from one it did not.
func (p *MockVolumePlugin) GetSnapshot(ctx context.Context, snapshotID string) (Snapshot, bool, error) {
	slog.InfoContext(ctx, "MockVolumePlugin.GetSnapshot", slog.String("snapshotID", snapshotID))
	return Snapshot{
		SnapshotID: snapshotID,
		ReadyToUse: true,
	}, true, nil
}

// DeleteSnapshot simulates releasing a snapshot.
func (p *MockVolumePlugin) DeleteSnapshot(ctx context.Context, snapshotID string) error {
	slog.InfoContext(ctx, "MockVolumePlugin.DeleteSnapshot", slog.String("snapshotID", snapshotID))
	return nil
}

// ControllerCapabilities reports snapshot support, so that the mock exercises
// the same paths a snapshot-capable driver does.
func (p *MockVolumePlugin) ControllerCapabilities(ctx context.Context) (Capabilities, error) {
	return Capabilities{CreateDeleteSnapshot: true, ListSnapshots: true}, nil
}

// MountVolume simulates mounting volume on the host.
func (p *MockVolumePlugin) MountVolume(ctx context.Context, req MountVolumeRequest) error {
	slog.InfoContext(ctx, "MockVolumePlugin.MountVolume", slog.String("volumeID", req.VolumeID), slog.String("targetPath", req.TargetPath))

	volumeDir := filepath.Join(mockVolumeDirectories, req.VolumeID)
	if err := os.MkdirAll(volumeDir, 0755); err != nil {
		slog.ErrorContext(ctx, "MockVolumePlugin.MountVolume failed: mkdir error", slog.String("volumeID", req.VolumeID), slog.Any("error", err))
		return fmt.Errorf("failed to create mock volume directory %q: %w", volumeDir, err)
	}

	testFilePath := filepath.Join(volumeDir, "test.txt")
	if err := os.WriteFile(testFilePath, []byte("test content\n"), 0644); err != nil {
		slog.ErrorContext(ctx, "MockVolumePlugin.MountVolume failed: create test file error", slog.String("volumeID", req.VolumeID), slog.Any("error", err))
		return fmt.Errorf("failed to create test file in %q: %w", volumeDir, err)
	}

	// Use symlink instead of bind mount to avoid atelet requiring bidirectional mount propagation.
	_ = os.Remove(req.TargetPath)
	if err := os.Symlink(volumeDir, req.TargetPath); err != nil {
		return fmt.Errorf("failed to symlink %q to %q: %w", volumeDir, req.TargetPath, err)
	}
	return nil
}

// SupportsVolumeMountGroup reports false, so atelet sets the group itself.
func (p *MockVolumePlugin) SupportsVolumeMountGroup() bool {
	return false
}

// UnmountVolume simulates unmounting volume from the host.
func (p *MockVolumePlugin) UnmountVolume(ctx context.Context, volumeID string, targetPath string) error {
	slog.InfoContext(ctx, "MockVolumePlugin.UnmountVolume", slog.String("volumeID", volumeID), slog.String("targetPath", targetPath))

	if err := os.Remove(targetPath); err != nil && !os.IsNotExist(err) {
		slog.ErrorContext(ctx, "MockVolumePlugin.UnmountVolume failed: remove error", slog.String("volumeID", volumeID), slog.String("targetPath", targetPath), slog.Any("error", err))
		return fmt.Errorf("failed to remove target path %q: %w", targetPath, err)
	}
	return nil
}
