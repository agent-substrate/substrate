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
	"encoding/hex"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/google/go-cmp/cmp"
	"go.ate.dev/substrate/internal/volume"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type mockCSIDriver struct {
	csi.UnimplementedIdentityServer
	csi.UnimplementedControllerServer
	csi.UnimplementedNodeServer

	createVolumeFunc              func(context.Context, *csi.CreateVolumeRequest) (*csi.CreateVolumeResponse, error)
	deleteVolumeFunc              func(context.Context, *csi.DeleteVolumeRequest) (*csi.DeleteVolumeResponse, error)
	controllerPublishVolumeFunc   func(context.Context, *csi.ControllerPublishVolumeRequest) (*csi.ControllerPublishVolumeResponse, error)
	controllerUnpublishVolumeFunc func(context.Context, *csi.ControllerUnpublishVolumeRequest) (*csi.ControllerUnpublishVolumeResponse, error)
	nodeStageVolumeFunc           func(context.Context, *csi.NodeStageVolumeRequest) (*csi.NodeStageVolumeResponse, error)
	nodeUnstageVolumeFunc         func(context.Context, *csi.NodeUnstageVolumeRequest) (*csi.NodeUnstageVolumeResponse, error)
	nodePublishVolumeFunc         func(context.Context, *csi.NodePublishVolumeRequest) (*csi.NodePublishVolumeResponse, error)
	nodeUnpublishVolumeFunc       func(context.Context, *csi.NodeUnpublishVolumeRequest) (*csi.NodeUnpublishVolumeResponse, error)
	createSnapshotFunc            func(context.Context, *csi.CreateSnapshotRequest) (*csi.CreateSnapshotResponse, error)
	listSnapshotsFunc             func(context.Context, *csi.ListSnapshotsRequest) (*csi.ListSnapshotsResponse, error)
	deleteSnapshotFunc            func(context.Context, *csi.DeleteSnapshotRequest) (*csi.DeleteSnapshotResponse, error)

	controllerGetCapabilitiesFunc func(context.Context, *csi.ControllerGetCapabilitiesRequest) (*csi.ControllerGetCapabilitiesResponse, error)
	nodeGetCapabilitiesFunc       func(context.Context, *csi.NodeGetCapabilitiesRequest) (*csi.NodeGetCapabilitiesResponse, error)
	getPluginCapabilitiesFunc     func(context.Context, *csi.GetPluginCapabilitiesRequest) (*csi.GetPluginCapabilitiesResponse, error)
	probeFunc                     func(context.Context, *csi.ProbeRequest) (*csi.ProbeResponse, error)
}

func (m *mockCSIDriver) GetPluginInfo(ctx context.Context, req *csi.GetPluginInfoRequest) (*csi.GetPluginInfoResponse, error) {
	return &csi.GetPluginInfoResponse{
		Name:          "mock-driver",
		VendorVersion: "v1.0.0",
	}, nil
}

func (m *mockCSIDriver) GetPluginCapabilities(ctx context.Context, req *csi.GetPluginCapabilitiesRequest) (*csi.GetPluginCapabilitiesResponse, error) {
	if m.getPluginCapabilitiesFunc != nil {
		return m.getPluginCapabilitiesFunc(ctx, req)
	}
	return &csi.GetPluginCapabilitiesResponse{
		Capabilities: []*csi.PluginCapability{
			{
				Type: &csi.PluginCapability_Service_{
					Service: &csi.PluginCapability_Service{
						Type: csi.PluginCapability_Service_CONTROLLER_SERVICE,
					},
				},
			},
		},
	}, nil
}

func (m *mockCSIDriver) Probe(ctx context.Context, req *csi.ProbeRequest) (*csi.ProbeResponse, error) {
	if m.probeFunc != nil {
		return m.probeFunc(ctx, req)
	}
	return &csi.ProbeResponse{}, nil
}

func (m *mockCSIDriver) CreateVolume(ctx context.Context, req *csi.CreateVolumeRequest) (*csi.CreateVolumeResponse, error) {
	if m.createVolumeFunc != nil {
		return m.createVolumeFunc(ctx, req)
	}
	return &csi.CreateVolumeResponse{
		Volume: &csi.Volume{
			VolumeId:      req.GetName(),
			CapacityBytes: req.GetCapacityRange().GetRequiredBytes(),
		},
	}, nil
}

func (m *mockCSIDriver) DeleteVolume(ctx context.Context, req *csi.DeleteVolumeRequest) (*csi.DeleteVolumeResponse, error) {
	if m.deleteVolumeFunc != nil {
		return m.deleteVolumeFunc(ctx, req)
	}
	return &csi.DeleteVolumeResponse{}, nil
}

func (m *mockCSIDriver) ControllerPublishVolume(ctx context.Context, req *csi.ControllerPublishVolumeRequest) (*csi.ControllerPublishVolumeResponse, error) {
	if m.controllerPublishVolumeFunc != nil {
		return m.controllerPublishVolumeFunc(ctx, req)
	}
	return &csi.ControllerPublishVolumeResponse{}, nil
}

func (m *mockCSIDriver) ControllerUnpublishVolume(ctx context.Context, req *csi.ControllerUnpublishVolumeRequest) (*csi.ControllerUnpublishVolumeResponse, error) {
	if m.controllerUnpublishVolumeFunc != nil {
		return m.controllerUnpublishVolumeFunc(ctx, req)
	}
	return &csi.ControllerUnpublishVolumeResponse{}, nil
}

func (m *mockCSIDriver) ControllerGetCapabilities(ctx context.Context, req *csi.ControllerGetCapabilitiesRequest) (*csi.ControllerGetCapabilitiesResponse, error) {
	if m.controllerGetCapabilitiesFunc != nil {
		return m.controllerGetCapabilitiesFunc(ctx, req)
	}
	return &csi.ControllerGetCapabilitiesResponse{
		Capabilities: []*csi.ControllerServiceCapability{
			{
				Type: &csi.ControllerServiceCapability_Rpc{
					Rpc: &csi.ControllerServiceCapability_RPC{
						Type: csi.ControllerServiceCapability_RPC_PUBLISH_UNPUBLISH_VOLUME,
					},
				},
			},
		},
	}, nil
}

func (m *mockCSIDriver) NodeGetCapabilities(ctx context.Context, req *csi.NodeGetCapabilitiesRequest) (*csi.NodeGetCapabilitiesResponse, error) {
	if m.nodeGetCapabilitiesFunc != nil {
		return m.nodeGetCapabilitiesFunc(ctx, req)
	}
	return &csi.NodeGetCapabilitiesResponse{
		Capabilities: []*csi.NodeServiceCapability{
			{
				Type: &csi.NodeServiceCapability_Rpc{
					Rpc: &csi.NodeServiceCapability_RPC{
						Type: csi.NodeServiceCapability_RPC_STAGE_UNSTAGE_VOLUME,
					},
				},
			},
		},
	}, nil
}

func (m *mockCSIDriver) NodeStageVolume(ctx context.Context, req *csi.NodeStageVolumeRequest) (*csi.NodeStageVolumeResponse, error) {
	if m.nodeStageVolumeFunc != nil {
		return m.nodeStageVolumeFunc(ctx, req)
	}
	return &csi.NodeStageVolumeResponse{}, nil
}

func (m *mockCSIDriver) NodeUnstageVolume(ctx context.Context, req *csi.NodeUnstageVolumeRequest) (*csi.NodeUnstageVolumeResponse, error) {
	if m.nodeUnstageVolumeFunc != nil {
		return m.nodeUnstageVolumeFunc(ctx, req)
	}
	return &csi.NodeUnstageVolumeResponse{}, nil
}

func (m *mockCSIDriver) NodePublishVolume(ctx context.Context, req *csi.NodePublishVolumeRequest) (*csi.NodePublishVolumeResponse, error) {
	if m.nodePublishVolumeFunc != nil {
		return m.nodePublishVolumeFunc(ctx, req)
	}
	return &csi.NodePublishVolumeResponse{}, nil
}

func (m *mockCSIDriver) NodeUnpublishVolume(ctx context.Context, req *csi.NodeUnpublishVolumeRequest) (*csi.NodeUnpublishVolumeResponse, error) {
	if m.nodeUnpublishVolumeFunc != nil {
		return m.nodeUnpublishVolumeFunc(ctx, req)
	}
	return &csi.NodeUnpublishVolumeResponse{}, nil
}

func (m *mockCSIDriver) CreateSnapshot(ctx context.Context, req *csi.CreateSnapshotRequest) (*csi.CreateSnapshotResponse, error) {
	if m.createSnapshotFunc != nil {
		return m.createSnapshotFunc(ctx, req)
	}
	return &csi.CreateSnapshotResponse{Snapshot: &csi.Snapshot{
		SnapshotId:     "snap-" + req.GetName(),
		SourceVolumeId: req.GetSourceVolumeId(),
		ReadyToUse:     true,
	}}, nil
}

func (m *mockCSIDriver) ListSnapshots(ctx context.Context, req *csi.ListSnapshotsRequest) (*csi.ListSnapshotsResponse, error) {
	if m.listSnapshotsFunc != nil {
		return m.listSnapshotsFunc(ctx, req)
	}
	return &csi.ListSnapshotsResponse{Entries: []*csi.ListSnapshotsResponse_Entry{
		{Snapshot: &csi.Snapshot{SnapshotId: req.GetSnapshotId(), ReadyToUse: true}},
	}}, nil
}

func (m *mockCSIDriver) DeleteSnapshot(ctx context.Context, req *csi.DeleteSnapshotRequest) (*csi.DeleteSnapshotResponse, error) {
	if m.deleteSnapshotFunc != nil {
		return m.deleteSnapshotFunc(ctx, req)
	}
	return &csi.DeleteSnapshotResponse{}, nil
}

func startMockCSIDriver(t *testing.T, driver *mockCSIDriver) (string, func()) {
	tmpDir, err := os.MkdirTemp("", "csi-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}

	socketPath := filepath.Join(tmpDir, "csi.sock")
	lis, err := net.Listen("unix", socketPath)
	if err != nil {
		os.RemoveAll(tmpDir)
		t.Fatalf("failed to listen on socket %q: %v", socketPath, err)
	}

	s := grpc.NewServer()
	csi.RegisterIdentityServer(s, driver)
	csi.RegisterControllerServer(s, driver)
	csi.RegisterNodeServer(s, driver)

	go func() {
		if err := s.Serve(lis); err != nil && err != grpc.ErrServerStopped {
			t.Errorf("grpc server failed: %v", err)
		}
	}()

	cleanup := func() {
		s.GracefulStop()
		lis.Close()
		os.RemoveAll(tmpDir)
	}

	return "unix://" + socketPath, cleanup
}

func TestPlugin_CreateVolume(t *testing.T) {
	wantMountOpts := []string{"nfsvers=4.1", "noatime"}
	var gotMountFlags []string
	driver := &mockCSIDriver{
		createVolumeFunc: func(ctx context.Context, req *csi.CreateVolumeRequest) (*csi.CreateVolumeResponse, error) {
			if len(req.GetVolumeCapabilities()) > 0 {
				gotMountFlags = req.GetVolumeCapabilities()[0].GetMount().GetMountFlags()
			}
			return &csi.CreateVolumeResponse{
				Volume: &csi.Volume{
					VolumeId:      req.GetName(),
					CapacityBytes: req.GetCapacityRange().GetRequiredBytes(),
				},
			}, nil
		},
	}
	endpoint, cleanup := startMockCSIDriver(t, driver)
	defer cleanup()

	client, err := NewCSIClient(endpoint, nil)
	if err != nil {
		t.Fatalf("failed to create CSI client: %v", err)
	}
	defer client.Close()

	plugin := NewPlugin(client, mockDriverName)

	ctx := context.Background()
	resp, err := plugin.CreateVolume(ctx, volume.CreateVolumeRequest{
		Name:          "test-vol",
		CapacityBytes: 1 << 30,
		MountOptions:  wantMountOpts,
	})
	if err != nil {
		t.Fatalf("CreateVolume failed: %v", err)
	}

	if resp.VolumeID != "test-vol" {
		t.Errorf("expected volume ID %q, got %q", "test-vol", resp.VolumeID)
	}
	if diff := cmp.Diff(wantMountOpts, gotMountFlags); diff != "" {
		t.Errorf("CreateVolume mount flags mismatch (-want +got):\n%s", diff)
	}
}

func TestPlugin_DeleteVolume(t *testing.T) {
	driver := &mockCSIDriver{}
	endpoint, cleanup := startMockCSIDriver(t, driver)
	defer cleanup()

	client, err := NewCSIClient(endpoint, nil)
	if err != nil {
		t.Fatalf("failed to create CSI client: %v", err)
	}
	defer client.Close()

	plugin := NewPlugin(client, mockDriverName)

	ctx := context.Background()
	err = plugin.DeleteVolume(ctx, "test-vol")
	if err != nil {
		t.Fatalf("DeleteVolume failed: %v", err)
	}
}

func TestPlugin_AttachVolume(t *testing.T) {
	driver := &mockCSIDriver{}
	endpoint, cleanup := startMockCSIDriver(t, driver)
	defer cleanup()

	client, err := NewCSIClient(endpoint, nil)
	if err != nil {
		t.Fatalf("failed to create CSI client: %v", err)
	}
	defer client.Close()

	plugin := NewPlugin(client, mockDriverName)

	ctx := context.Background()
	plugin.InitControllerCapabilities(ctx)
	resp, err := plugin.AttachVolume(ctx, volume.AttachVolumeRequest{VolumeID: "test-vol", Node: "node-1"})
	if err != nil {
		t.Fatalf("AttachVolume failed: %v", err)
	}
	if len(resp.PublishContext) != 0 {
		t.Errorf("expected no publish context from a driver that returns none, got %v", resp.PublishContext)
	}

	wantMountOpts := []string{"nfsvers=4.1", "noatime"}
	driver.controllerPublishVolumeFunc = func(ctx context.Context, req *csi.ControllerPublishVolumeRequest) (*csi.ControllerPublishVolumeResponse, error) {
		if req.GetNodeId() != "node-1" {
			t.Errorf("ControllerPublishVolume received NodeId %q, want %q", req.GetNodeId(), "node-1")
		}
		if req.GetVolumeId() != "test-vol" {
			t.Errorf("ControllerPublishVolume received VolumeId %q, want %q", req.GetVolumeId(), "test-vol")
		}
		if diff := cmp.Diff(wantMountOpts, req.GetVolumeCapability().GetMount().GetMountFlags()); diff != "" {
			t.Errorf("ControllerPublishVolume mount flags mismatch (-want +got):\n%s", diff)
		}
		return &csi.ControllerPublishVolumeResponse{
			PublishContext: map[string]string{"devicePath": "/dev/xvdba"},
		}, nil
	}
	resp, err = plugin.AttachVolume(ctx, volume.AttachVolumeRequest{VolumeID: "test-vol", Node: "node-1", MountOptions: wantMountOpts})
	if err != nil {
		t.Fatalf("AttachVolume failed: %v", err)
	}
	wantPublishCtx := map[string]string{"devicePath": "/dev/xvdba"}
	if diff := cmp.Diff(wantPublishCtx, resp.PublishContext); diff != "" {
		t.Errorf("publish context mismatch (-want +got):\n%s", diff)
	}

	// Test Unimplemented warning bypass
	driver.controllerPublishVolumeFunc = func(ctx context.Context, req *csi.ControllerPublishVolumeRequest) (*csi.ControllerPublishVolumeResponse, error) {
		if req.GetNodeId() != "node-1" {
			t.Errorf("ControllerPublishVolume received NodeId %q, want %q", req.GetNodeId(), "node-1")
		}
		return nil, status.Error(codes.Unimplemented, "unimplemented")
	}
	resp, err = plugin.AttachVolume(ctx, volume.AttachVolumeRequest{VolumeID: "test-vol", Node: "node-1"})
	if err != nil {
		t.Errorf("AttachVolume should have ignored Unimplemented error, got: %v", err)
	}
	if len(resp.PublishContext) != 0 {
		t.Errorf("expected no publish context from an unimplemented attach, got %v", resp.PublishContext)
	}
}

func TestPlugin_DetachVolume(t *testing.T) {
	driver := &mockCSIDriver{}
	endpoint, cleanup := startMockCSIDriver(t, driver)
	defer cleanup()

	client, err := NewCSIClient(endpoint, nil)
	if err != nil {
		t.Fatalf("failed to create CSI client: %v", err)
	}
	defer client.Close()

	plugin := NewPlugin(client, mockDriverName)

	ctx := context.Background()
	plugin.InitControllerCapabilities(ctx)
	var unpublishCalled int
	driver.controllerUnpublishVolumeFunc = func(ctx context.Context, req *csi.ControllerUnpublishVolumeRequest) (*csi.ControllerUnpublishVolumeResponse, error) {
		unpublishCalled++
		if req.GetNodeId() != "node-1" {
			t.Errorf("ControllerUnpublishVolume received NodeId %q, want %q", req.GetNodeId(), "node-1")
		}
		if req.GetVolumeId() != "test-vol" {
			t.Errorf("ControllerUnpublishVolume received VolumeId %q, want %q", req.GetVolumeId(), "test-vol")
		}
		return &csi.ControllerUnpublishVolumeResponse{}, nil
	}
	err = plugin.DetachVolume(ctx, "test-vol", "node-1")
	if err != nil {
		t.Fatalf("DetachVolume failed: %v", err)
	}
	if unpublishCalled != 1 {
		t.Errorf("expected 1 call to ControllerUnpublishVolume, got %d", unpublishCalled)
	}

	// Test Unimplemented warning bypass
	driver.controllerUnpublishVolumeFunc = func(ctx context.Context, req *csi.ControllerUnpublishVolumeRequest) (*csi.ControllerUnpublishVolumeResponse, error) {
		unpublishCalled++
		if req.GetNodeId() != "node-1" {
			t.Errorf("ControllerUnpublishVolume received NodeId %q, want %q", req.GetNodeId(), "node-1")
		}
		return nil, status.Error(codes.Unimplemented, "unimplemented")
	}
	err = plugin.DetachVolume(ctx, "test-vol", "node-1")
	if err != nil {
		t.Errorf("DetachVolume should have ignored Unimplemented error, got: %v", err)
	}
	if unpublishCalled != 2 {
		t.Errorf("expected 2 calls to ControllerUnpublishVolume, got %d", unpublishCalled)
	}
}

func TestPlugin_MountVolume(t *testing.T) {
	driver := &mockCSIDriver{}
	endpoint, cleanup := startMockCSIDriver(t, driver)
	defer cleanup()

	client, err := NewCSIClient(endpoint, nil)
	if err != nil {
		t.Fatalf("failed to create CSI client: %v", err)
	}
	defer client.Close()

	plugin := NewPlugin(client, mockDriverName)
	tmpDir, err := os.MkdirTemp("", "csi-mount-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	plugin.stagingDirPrefix = filepath.Join(tmpDir, "staging")
	targetPath := filepath.Join(tmpDir, "target")

	ctx := context.Background()
	plugin.InitNodeCapabilities(ctx)

	var gotStageFlags, gotPublishFlags []string
	driver.nodeStageVolumeFunc = func(ctx context.Context, req *csi.NodeStageVolumeRequest) (*csi.NodeStageVolumeResponse, error) {
		gotStageFlags = req.GetVolumeCapability().GetMount().GetMountFlags()
		return &csi.NodeStageVolumeResponse{}, nil
	}
	driver.nodePublishVolumeFunc = func(ctx context.Context, req *csi.NodePublishVolumeRequest) (*csi.NodePublishVolumeResponse, error) {
		gotPublishFlags = req.GetVolumeCapability().GetMount().GetMountFlags()
		return &csi.NodePublishVolumeResponse{}, nil
	}

	err = plugin.MountVolume(ctx, volume.MountVolumeRequest{
		VolumeID:       "test-vol",
		TargetPath:     targetPath,
		PublishContext: map[string]string{"devicePath": "/dev/xvdba"},
	})
	if err != nil {
		t.Fatalf("MountVolume failed: %v", err)
	}
	if len(gotStageFlags) != 0 {
		t.Errorf("NodeStageVolume MountFlags = %v, want empty", gotStageFlags)
	}
	if len(gotPublishFlags) != 0 {
		t.Errorf("NodePublishVolume MountFlags = %v, want empty", gotPublishFlags)
	}

	wantMountOptions := []string{"nfsvers=4.1", "noatime"}
	err = plugin.MountVolume(ctx, volume.MountVolumeRequest{
		VolumeID:     "test-vol",
		TargetPath:   targetPath,
		MountOptions: wantMountOptions,
	})
	if err != nil {
		t.Fatalf("MountVolume with MountOptions failed: %v", err)
	}
	if diff := cmp.Diff(wantMountOptions, gotStageFlags); diff != "" {
		t.Errorf("NodeStageVolume MountFlags mismatch (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff(wantMountOptions, gotPublishFlags); diff != "" {
		t.Errorf("NodePublishVolume MountFlags mismatch (-want +got):\n%s", diff)
	}

	// Verify staging directory was created
	stagingPath := plugin.stagingDir("test-vol")
	if _, err := os.Stat(stagingPath); os.IsNotExist(err) {
		t.Errorf("staging directory %q was not created", stagingPath)
	}

	// Test NodeStageVolume Unimplemented bypass
	driver.nodeStageVolumeFunc = func(ctx context.Context, req *csi.NodeStageVolumeRequest) (*csi.NodeStageVolumeResponse, error) {
		return nil, status.Error(codes.Unimplemented, "unimplemented")
	}
	// Reset dir
	os.RemoveAll(tmpDir)
	os.MkdirAll(plugin.stagingDirPrefix, 0750)

	err = plugin.MountVolume(ctx, volume.MountVolumeRequest{VolumeID: "test-vol-2", TargetPath: targetPath})
	if err != nil {
		t.Errorf("MountVolume should have succeeded when NodeStageVolume is unimplemented, got: %v", err)
	}
}

func TestPlugin_StagingDir(t *testing.T) {
	// The layout is on-disk state shared across atelet builds, so pin it.
	p := &Plugin{stagingDirPrefix: "/staging", driverName: "d.example.com"}
	want := "/staging/d.example.com/d2e8363faaac7ae76def3b14091d8eb5755f6b92e9531627aeec833a8731cc49/mount"
	if got := p.stagingDir("vol-1"); got != want {
		t.Errorf("stagingDir(%q) = %q, want %q", "vol-1", got, want)
	}

	tests := []struct {
		name     string
		volumeID string
	}{
		{name: "plain", volumeID: "vol-1"},
		{name: "slashes", volumeID: "projects/p/disks/d-1"},
		{name: "parent", volumeID: "../x"},
		{name: "dot-dot", volumeID: ".."},
		{name: "absolute", volumeID: "/x"},
		{name: "absolute root", volumeID: "/"},
		{name: "dot", volumeID: "."},
		{name: "longest", volumeID: strings.Repeat("a", 256)},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var stagedAt, publishedFrom, unstagedAt string
			driver := &mockCSIDriver{
				nodeStageVolumeFunc: func(_ context.Context, req *csi.NodeStageVolumeRequest) (*csi.NodeStageVolumeResponse, error) {
					stagedAt = req.GetStagingTargetPath()
					return &csi.NodeStageVolumeResponse{}, nil
				},
				nodePublishVolumeFunc: func(_ context.Context, req *csi.NodePublishVolumeRequest) (*csi.NodePublishVolumeResponse, error) {
					publishedFrom = req.GetStagingTargetPath()
					return &csi.NodePublishVolumeResponse{}, nil
				},
				nodeUnstageVolumeFunc: func(_ context.Context, req *csi.NodeUnstageVolumeRequest) (*csi.NodeUnstageVolumeResponse, error) {
					unstagedAt = req.GetStagingTargetPath()
					return &csi.NodeUnstageVolumeResponse{}, nil
				},
			}
			endpoint, cleanup := startMockCSIDriver(t, driver)
			defer cleanup()
			client, err := NewCSIClient(endpoint, nil)
			if err != nil {
				t.Fatalf("failed to create CSI client: %v", err)
			}
			defer client.Close()

			root := t.TempDir()
			plugin := NewPlugin(client, mockDriverName)
			plugin.stagingDirPrefix = filepath.Join(root, "staging")
			ctx := context.Background()
			plugin.InitNodeCapabilities(ctx)

			sum := sha256.Sum256([]byte(tc.volumeID))
			driverDir := filepath.Join(plugin.stagingDirPrefix, mockDriverName)
			wantPath := filepath.Join(driverDir, hex.EncodeToString(sum[:]), "mount")

			req := volume.MountVolumeRequest{VolumeID: tc.volumeID, TargetPath: filepath.Join(root, "target")}
			if err := plugin.MountVolume(ctx, req); err != nil {
				t.Fatalf("MountVolume() error = %v", err)
			}
			if stagedAt != wantPath || publishedFrom != wantPath {
				t.Errorf("staged at %q, published from %q, want both %q", stagedAt, publishedFrom, wantPath)
			}
			if !strings.HasPrefix(wantPath, plugin.stagingDirPrefix+string(os.PathSeparator)) {
				t.Errorf("staging path %q is not under prefix %q", wantPath, plugin.stagingDirPrefix)
			}
			if err := plugin.UnmountVolume(ctx, tc.volumeID, req.TargetPath); err != nil {
				t.Fatalf("UnmountVolume() error = %v", err)
			}
			if unstagedAt != wantPath {
				t.Errorf("unstaged at %q, want %q", unstagedAt, wantPath)
			}
			// Unmount removes the per-volume directory, keeps the driver directory,
			// and creates nothing outside the prefix.
			if _, err := os.Stat(filepath.Dir(wantPath)); !os.IsNotExist(err) {
				t.Errorf("per-volume directory %q was not removed, err: %v", filepath.Dir(wantPath), err)
			}
			if _, err := os.Stat(driverDir); err != nil {
				t.Errorf("driver directory %q was not kept: %v", driverDir, err)
			}
			entries, err := os.ReadDir(root)
			if err != nil {
				t.Fatal(err)
			}
			if len(entries) != 1 || entries[0].Name() != "staging" {
				t.Errorf("unexpected entries under %q: %v", root, entries)
			}
		})
	}

	t.Run("non-empty mount directory is kept", func(t *testing.T) {
		endpoint, cleanup := startMockCSIDriver(t, &mockCSIDriver{})
		defer cleanup()
		client, err := NewCSIClient(endpoint, nil)
		if err != nil {
			t.Fatalf("failed to create CSI client: %v", err)
		}
		defer client.Close()

		plugin := NewPlugin(client, mockDriverName)
		plugin.stagingDirPrefix = filepath.Join(t.TempDir(), "staging")
		ctx := context.Background()
		plugin.InitNodeCapabilities(ctx)

		mount := plugin.stagingDir("vol-1")
		if err := os.MkdirAll(mount, 0750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(mount, "data"), nil, 0600); err != nil {
			t.Fatal(err)
		}
		if err := plugin.unstageVolume(ctx, "vol-1"); err != nil {
			t.Fatalf("unstageVolume() error = %v", err)
		}
		if _, err := os.Stat(filepath.Join(mount, "data")); err != nil {
			t.Errorf("non-empty mount directory was removed: %v", err)
		}
	})

	t.Run("volume IDs map to distinct directories per driver", func(t *testing.T) {
		a := &Plugin{stagingDirPrefix: "/s", driverName: "d1"}
		b := &Plugin{stagingDirPrefix: "/s", driverName: "d2"}
		if a.stagingDir("a/b") == a.stagingDir("a//b") || a.stagingDir("a") == a.stagingDir("a/b") {
			t.Error("different volume IDs share a staging directory")
		}
		if a.stagingDir("v") == b.stagingDir("v") {
			t.Error("different drivers share a staging directory")
		}
	})
}

func TestPlugin_UnmountVolume(t *testing.T) {
	driver := &mockCSIDriver{}
	endpoint, cleanup := startMockCSIDriver(t, driver)
	defer cleanup()

	client, err := NewCSIClient(endpoint, nil)
	if err != nil {
		t.Fatalf("failed to create CSI client: %v", err)
	}
	defer client.Close()

	plugin := NewPlugin(client, mockDriverName)
	tmpDir, err := os.MkdirTemp("", "csi-unmount-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	plugin.stagingDirPrefix = filepath.Join(tmpDir, "staging")
	targetPath := filepath.Join(tmpDir, "target")

	// Pre-create staging directory to test cleanup
	stagingPath := plugin.stagingDir("test-vol")
	if err := os.MkdirAll(stagingPath, 0750); err != nil {
		t.Fatalf("failed to create staging path: %v", err)
	}

	ctx := context.Background()
	plugin.InitNodeCapabilities(ctx)
	err = plugin.UnmountVolume(ctx, "test-vol", targetPath)
	if err != nil {
		t.Fatalf("UnmountVolume failed: %v", err)
	}

	// Verify staging directory was deleted
	if _, err := os.Stat(stagingPath); !os.IsNotExist(err) {
		t.Errorf("staging directory %q was not deleted", stagingPath)
	}

	// Test NodeUnstageVolume Unimplemented bypass
	driver.nodeUnstageVolumeFunc = func(ctx context.Context, req *csi.NodeUnstageVolumeRequest) (*csi.NodeUnstageVolumeResponse, error) {
		return nil, status.Error(codes.Unimplemented, "unimplemented")
	}
	// Re-create staging dir
	if err := os.MkdirAll(stagingPath, 0750); err != nil {
		t.Fatalf("failed to create staging path: %v", err)
	}
	err = plugin.UnmountVolume(ctx, "test-vol", targetPath)
	if err != nil {
		t.Errorf("UnmountVolume should have succeeded when NodeUnstageVolume is unimplemented, got: %v", err)
	}
}

func TestClient_Identity(t *testing.T) {
	driver := &mockCSIDriver{}
	endpoint, cleanup := startMockCSIDriver(t, driver)
	defer cleanup()

	client, err := NewCSIClient(endpoint, nil)
	if err != nil {
		t.Fatalf("failed to create CSI client: %v", err)
	}
	defer client.Close()

	ctx := context.Background()

	// Test GetPluginInfo
	info, err := client.GetPluginInfo(ctx, &csi.GetPluginInfoRequest{})
	if err != nil {
		t.Fatalf("GetPluginInfo failed: %v", err)
	}
	if info.GetName() != "mock-driver" {
		t.Errorf("expected plugin name %q, got %q", "mock-driver", info.GetName())
	}

	// Test GetPluginCapabilities
	caps, err := client.GetPluginCapabilities(ctx, &csi.GetPluginCapabilitiesRequest{})
	if err != nil {
		t.Fatalf("GetPluginCapabilities failed: %v", err)
	}
	if len(caps.GetCapabilities()) == 0 {
		t.Errorf("expected capabilities, got none")
	}

	// Test Probe
	_, err = client.Probe(ctx, &csi.ProbeRequest{})
	if err != nil {
		t.Fatalf("Probe failed: %v", err)
	}
}

func TestPlugin_Capabilities_SkipAttachDetachWhenUnsupported(t *testing.T) {
	var publishCalled, unpublishCalled int
	driver := &mockCSIDriver{
		controllerGetCapabilitiesFunc: func(ctx context.Context, req *csi.ControllerGetCapabilitiesRequest) (*csi.ControllerGetCapabilitiesResponse, error) {
			// Return capabilities WITHOUT PUBLISH_UNPUBLISH_VOLUME (like hostpath driver)
			return &csi.ControllerGetCapabilitiesResponse{
				Capabilities: []*csi.ControllerServiceCapability{
					{
						Type: &csi.ControllerServiceCapability_Rpc{
							Rpc: &csi.ControllerServiceCapability_RPC{
								Type: csi.ControllerServiceCapability_RPC_CREATE_DELETE_VOLUME,
							},
						},
					},
				},
			}, nil
		},
		controllerPublishVolumeFunc: func(ctx context.Context, req *csi.ControllerPublishVolumeRequest) (*csi.ControllerPublishVolumeResponse, error) {
			publishCalled++
			return &csi.ControllerPublishVolumeResponse{}, nil
		},
		controllerUnpublishVolumeFunc: func(ctx context.Context, req *csi.ControllerUnpublishVolumeRequest) (*csi.ControllerUnpublishVolumeResponse, error) {
			unpublishCalled++
			return &csi.ControllerUnpublishVolumeResponse{}, nil
		},
	}
	endpoint, cleanup := startMockCSIDriver(t, driver)
	defer cleanup()

	client, err := NewCSIClient(endpoint, nil)
	if err != nil {
		t.Fatalf("failed to create CSI client: %v", err)
	}
	defer client.Close()

	plugin := NewPlugin(client, mockDriverName)
	ctx := context.Background()

	plugin.InitControllerCapabilities(ctx)

	if plugin.SupportsControllerCapability(csi.ControllerServiceCapability_RPC_PUBLISH_UNPUBLISH_VOLUME) {
		t.Errorf("expected PUBLISH_UNPUBLISH_VOLUME to be false")
	}

	// AttachVolume should skip calling ControllerPublishVolume entirely
	if _, err := plugin.AttachVolume(ctx, volume.AttachVolumeRequest{VolumeID: "test-vol", Node: "node-1"}); err != nil {
		t.Errorf("AttachVolume failed: %v", err)
	}
	if publishCalled != 0 {
		t.Errorf("expected 0 calls to ControllerPublishVolume, got %d", publishCalled)
	}

	// DetachVolume should skip calling ControllerUnpublishVolume entirely
	if err := plugin.DetachVolume(ctx, "test-vol", "node-1"); err != nil {
		t.Errorf("DetachVolume failed: %v", err)
	}
	if unpublishCalled != 0 {
		t.Errorf("expected 0 calls to ControllerUnpublishVolume, got %d", unpublishCalled)
	}
}

func TestPlugin_Capabilities_SkipStageUnstageWhenUnsupported(t *testing.T) {
	var stageCalled, unstageCalled int
	driver := &mockCSIDriver{
		nodeGetCapabilitiesFunc: func(ctx context.Context, req *csi.NodeGetCapabilitiesRequest) (*csi.NodeGetCapabilitiesResponse, error) {
			// Return capabilities WITHOUT STAGE_UNSTAGE_VOLUME
			return &csi.NodeGetCapabilitiesResponse{
				Capabilities: []*csi.NodeServiceCapability{
					{
						Type: &csi.NodeServiceCapability_Rpc{
							Rpc: &csi.NodeServiceCapability_RPC{
								Type: csi.NodeServiceCapability_RPC_GET_VOLUME_STATS,
							},
						},
					},
				},
			}, nil
		},
		nodeStageVolumeFunc: func(ctx context.Context, req *csi.NodeStageVolumeRequest) (*csi.NodeStageVolumeResponse, error) {
			stageCalled++
			return &csi.NodeStageVolumeResponse{}, nil
		},
		nodeUnstageVolumeFunc: func(ctx context.Context, req *csi.NodeUnstageVolumeRequest) (*csi.NodeUnstageVolumeResponse, error) {
			unstageCalled++
			return &csi.NodeUnstageVolumeResponse{}, nil
		},
	}
	endpoint, cleanup := startMockCSIDriver(t, driver)
	defer cleanup()

	client, err := NewCSIClient(endpoint, nil)
	if err != nil {
		t.Fatalf("failed to create CSI client: %v", err)
	}
	defer client.Close()

	plugin := NewPlugin(client, mockDriverName)
	ctx := context.Background()

	plugin.InitNodeCapabilities(ctx)

	if plugin.SupportsNodeCapability(csi.NodeServiceCapability_RPC_STAGE_UNSTAGE_VOLUME) {
		t.Errorf("expected STAGE_UNSTAGE_VOLUME to be false")
	}

	tmpDir := t.TempDir()
	targetPath := filepath.Join(tmpDir, "target")
	if err := os.MkdirAll(targetPath, 0750); err != nil {
		t.Fatalf("failed to create target path: %v", err)
	}

	// MountVolume should skip NodeStageVolume entirely
	if err := plugin.MountVolume(ctx, volume.MountVolumeRequest{VolumeID: "test-vol", TargetPath: targetPath}); err != nil {
		t.Errorf("MountVolume failed: %v", err)
	}
	if stageCalled != 0 {
		t.Errorf("expected 0 calls to NodeStageVolume, got %d", stageCalled)
	}

	// UnmountVolume should skip NodeUnstageVolume entirely
	if err := plugin.UnmountVolume(ctx, "test-vol", targetPath); err != nil {
		t.Errorf("UnmountVolume failed: %v", err)
	}
	if unstageCalled != 0 {
		t.Errorf("expected 0 calls to NodeUnstageVolume, got %d", unstageCalled)
	}
}

func TestPlugin_Capabilities_AllEnabledWhenQueryFailsOrEmpty(t *testing.T) {
	tests := []struct {
		name string
		err  error
	}{
		{name: "Unimplemented", err: status.Error(codes.Unimplemented, "failed")},
		{name: "Unavailable", err: status.Error(codes.Unavailable, "failed")},
		{name: "Empty"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			driver := &mockCSIDriver{
				controllerGetCapabilitiesFunc: func(ctx context.Context, req *csi.ControllerGetCapabilitiesRequest) (*csi.ControllerGetCapabilitiesResponse, error) {
					if tc.err != nil {
						return nil, tc.err
					}
					return &csi.ControllerGetCapabilitiesResponse{}, nil
				},
				nodeGetCapabilitiesFunc: func(ctx context.Context, req *csi.NodeGetCapabilitiesRequest) (*csi.NodeGetCapabilitiesResponse, error) {
					if tc.err != nil {
						return nil, tc.err
					}
					return &csi.NodeGetCapabilitiesResponse{}, nil
				},
			}
			endpoint, cleanup := startMockCSIDriver(t, driver)
			defer cleanup()

			client, err := NewCSIClient(endpoint, nil)
			if err != nil {
				t.Fatalf("failed to create CSI client: %v", err)
			}
			defer client.Close()

			plugin := NewPlugin(client, mockDriverName)
			ctx := context.Background()
			plugin.InitControllerCapabilities(ctx)
			plugin.InitNodeCapabilities(ctx)

			if !plugin.SupportsControllerCapability(csi.ControllerServiceCapability_RPC_PUBLISH_UNPUBLISH_VOLUME) {
				t.Errorf("expected PUBLISH_UNPUBLISH_VOLUME to be true")
			}
			if !plugin.SupportsNodeCapability(csi.NodeServiceCapability_RPC_STAGE_UNSTAGE_VOLUME) {
				t.Errorf("expected STAGE_UNSTAGE_VOLUME to be true")
			}
			if plugin.SupportsVolumeMountGroup() {
				t.Errorf("expected VOLUME_MOUNT_GROUP to be false")
			}
		})
	}
}

func TestPlugin_Capabilities_DisableAttachDetachAfterUnimplemented(t *testing.T) {
	var publishCalled, unpublishCalled int
	driver := &mockCSIDriver{
		controllerPublishVolumeFunc: func(ctx context.Context, req *csi.ControllerPublishVolumeRequest) (*csi.ControllerPublishVolumeResponse, error) {
			publishCalled++
			return nil, status.Error(codes.Unimplemented, "unimplemented")
		},
		controllerUnpublishVolumeFunc: func(ctx context.Context, req *csi.ControllerUnpublishVolumeRequest) (*csi.ControllerUnpublishVolumeResponse, error) {
			unpublishCalled++
			return &csi.ControllerUnpublishVolumeResponse{}, nil
		},
	}
	endpoint, cleanup := startMockCSIDriver(t, driver)
	defer cleanup()

	client, err := NewCSIClient(endpoint, nil)
	if err != nil {
		t.Fatalf("failed to create CSI client: %v", err)
	}
	defer client.Close()

	plugin := NewPlugin(client, mockDriverName)
	ctx := context.Background()
	plugin.InitControllerCapabilities(ctx)

	for range 2 {
		if _, err := plugin.AttachVolume(ctx, volume.AttachVolumeRequest{VolumeID: "test-vol", Node: "node-1"}); err != nil {
			t.Errorf("AttachVolume failed: %v", err)
		}
	}
	if publishCalled != 1 {
		t.Errorf("expected 1 call to ControllerPublishVolume, got %d", publishCalled)
	}
	if plugin.SupportsControllerCapability(csi.ControllerServiceCapability_RPC_PUBLISH_UNPUBLISH_VOLUME) {
		t.Errorf("expected PUBLISH_UNPUBLISH_VOLUME to be false after Unimplemented")
	}

	if err := plugin.DetachVolume(ctx, "test-vol", "node-1"); err != nil {
		t.Errorf("DetachVolume failed: %v", err)
	}
	if unpublishCalled != 0 {
		t.Errorf("expected 0 calls to ControllerUnpublishVolume, got %d", unpublishCalled)
	}
}

func TestPlugin_MountVolume_VolumeMountGroup(t *testing.T) {
	var stageGroup, publishGroup string
	driver := &mockCSIDriver{
		nodeGetCapabilitiesFunc: func(ctx context.Context, req *csi.NodeGetCapabilitiesRequest) (*csi.NodeGetCapabilitiesResponse, error) {
			var caps []*csi.NodeServiceCapability
			for _, rpc := range []csi.NodeServiceCapability_RPC_Type{csi.NodeServiceCapability_RPC_STAGE_UNSTAGE_VOLUME, csi.NodeServiceCapability_RPC_VOLUME_MOUNT_GROUP} {
				caps = append(caps, &csi.NodeServiceCapability{Type: &csi.NodeServiceCapability_Rpc{Rpc: &csi.NodeServiceCapability_RPC{Type: rpc}}})
			}
			return &csi.NodeGetCapabilitiesResponse{Capabilities: caps}, nil
		},
		nodeStageVolumeFunc: func(ctx context.Context, req *csi.NodeStageVolumeRequest) (*csi.NodeStageVolumeResponse, error) {
			stageGroup = req.GetVolumeCapability().GetMount().GetVolumeMountGroup()
			return &csi.NodeStageVolumeResponse{}, nil
		},
		nodePublishVolumeFunc: func(ctx context.Context, req *csi.NodePublishVolumeRequest) (*csi.NodePublishVolumeResponse, error) {
			publishGroup = req.GetVolumeCapability().GetMount().GetVolumeMountGroup()
			return &csi.NodePublishVolumeResponse{}, nil
		},
	}
	endpoint, cleanup := startMockCSIDriver(t, driver)
	defer cleanup()

	client, err := NewCSIClient(endpoint, nil)
	if err != nil {
		t.Fatalf("failed to create CSI client: %v", err)
	}
	defer client.Close()

	plugin := NewPlugin(client, mockDriverName)
	tmpDir := t.TempDir()
	plugin.stagingDirPrefix = filepath.Join(tmpDir, "staging")
	ctx := context.Background()
	plugin.InitNodeCapabilities(ctx)
	if !plugin.SupportsVolumeMountGroup() {
		t.Fatal("SupportsVolumeMountGroup() = false, want true")
	}

	if err := plugin.MountVolume(ctx, volume.MountVolumeRequest{VolumeID: "test-vol", TargetPath: filepath.Join(tmpDir, "target"), VolumeMountGroup: "500"}); err != nil {
		t.Fatalf("MountVolume failed: %v", err)
	}
	if stageGroup != "500" || publishGroup != "500" {
		t.Errorf("volume_mount_group: NodeStageVolume %q, NodePublishVolume %q, want \"500\" for both", stageGroup, publishGroup)
	}
}

func TestPlugin_Capabilities_DisableStageUnstageAfterUnimplemented(t *testing.T) {
	var stageCalled, unstageCalled int
	driver := &mockCSIDriver{
		nodeStageVolumeFunc: func(ctx context.Context, req *csi.NodeStageVolumeRequest) (*csi.NodeStageVolumeResponse, error) {
			stageCalled++
			return nil, status.Error(codes.Unimplemented, "unimplemented")
		},
		nodeUnstageVolumeFunc: func(ctx context.Context, req *csi.NodeUnstageVolumeRequest) (*csi.NodeUnstageVolumeResponse, error) {
			unstageCalled++
			return &csi.NodeUnstageVolumeResponse{}, nil
		},
		nodePublishVolumeFunc: func(ctx context.Context, req *csi.NodePublishVolumeRequest) (*csi.NodePublishVolumeResponse, error) {
			if req.GetStagingTargetPath() != "" {
				t.Errorf("expected empty StagingTargetPath, got %q", req.GetStagingTargetPath())
			}
			return &csi.NodePublishVolumeResponse{}, nil
		},
	}
	endpoint, cleanup := startMockCSIDriver(t, driver)
	defer cleanup()

	client, err := NewCSIClient(endpoint, nil)
	if err != nil {
		t.Fatalf("failed to create CSI client: %v", err)
	}
	defer client.Close()

	plugin := NewPlugin(client, mockDriverName)
	tmpDir := t.TempDir()
	plugin.stagingDirPrefix = filepath.Join(tmpDir, "staging")
	targetPath := filepath.Join(tmpDir, "target")
	ctx := context.Background()
	plugin.InitNodeCapabilities(ctx)

	for range 2 {
		if err := plugin.MountVolume(ctx, volume.MountVolumeRequest{VolumeID: "test-vol", TargetPath: targetPath}); err != nil {
			t.Errorf("MountVolume failed: %v", err)
		}
	}
	if stageCalled != 1 {
		t.Errorf("expected 1 call to NodeStageVolume, got %d", stageCalled)
	}
	if plugin.SupportsNodeCapability(csi.NodeServiceCapability_RPC_STAGE_UNSTAGE_VOLUME) {
		t.Errorf("expected STAGE_UNSTAGE_VOLUME to be false after Unimplemented")
	}
	stagingPath := plugin.stagingDir("test-vol")
	if _, err := os.Stat(stagingPath); !os.IsNotExist(err) {
		t.Errorf("expected staging directory %q to be removed, got err: %v", stagingPath, err)
	}
	if _, err := os.Stat(filepath.Dir(stagingPath)); !os.IsNotExist(err) {
		t.Errorf("expected per-volume hash directory %q to be removed, got err: %v", filepath.Dir(stagingPath), err)
	}

	if err := plugin.UnmountVolume(ctx, "test-vol", targetPath); err != nil {
		t.Errorf("UnmountVolume failed: %v", err)
	}
	if unstageCalled != 0 {
		t.Errorf("expected 0 calls to NodeUnstageVolume, got %d", unstageCalled)
	}
}

func TestNewCSINodePlugin_RejectsInvalidDriverName(t *testing.T) {
	for _, name := range []string{"", ".", "..", "../evil", "a/b", `a\b`} {
		if _, err := NewCSINodePlugin(t.Context(), name); err == nil || !strings.Contains(err.Error(), "invalid CSI driver name") {
			t.Errorf("NewCSINodePlugin(%q) error = %v, want invalid CSI driver name", name, err)
		}
	}
}

func TestNewCSIPlugin_CapabilityQueryFailureIsNotFatal(t *testing.T) {
	for _, isController := range []bool{true, false} {
		t.Run(fmt.Sprintf("isController=%t", isController), func(t *testing.T) {
			driver := &mockCSIDriver{
				controllerGetCapabilitiesFunc: func(ctx context.Context, req *csi.ControllerGetCapabilitiesRequest) (*csi.ControllerGetCapabilitiesResponse, error) {
					return nil, status.Error(codes.Unavailable, "unavailable")
				},
				nodeGetCapabilitiesFunc: func(ctx context.Context, req *csi.NodeGetCapabilitiesRequest) (*csi.NodeGetCapabilitiesResponse, error) {
					return nil, status.Error(codes.Unavailable, "unavailable")
				},
			}
			endpoint, cleanup := startMockCSIDriver(t, driver)
			defer cleanup()

			plugin, err := dialCSIPlugin(t.Context(), endpoint, nil, mockDriverName, isController)
			if err != nil {
				t.Fatalf("dialCSIPlugin failed: %v", err)
			}
			defer plugin.Close()

			if plugin.driverName != mockDriverName {
				t.Errorf("driverName = %q, want %q", plugin.driverName, mockDriverName)
			}

			if isController && !plugin.SupportsControllerCapability(csi.ControllerServiceCapability_RPC_PUBLISH_UNPUBLISH_VOLUME) {
				t.Errorf("expected PUBLISH_UNPUBLISH_VOLUME to be true")
			}
			if !isController && !plugin.SupportsNodeCapability(csi.NodeServiceCapability_RPC_STAGE_UNSTAGE_VOLUME) {
				t.Errorf("expected STAGE_UNSTAGE_VOLUME to be true")
			}
		})
	}
}

func TestPlugin_CloseAndNewCSIControllerPlugin(t *testing.T) {
	var nilPlugin *Plugin
	if err := nilPlugin.Close(); err != nil {
		t.Fatalf("nilPlugin.Close() = %v, want nil", err)
	}
	if err := (&Plugin{}).Close(); err != nil {
		t.Fatalf("emptyPlugin.Close() = %v, want nil", err)
	}

	ctx := t.Context()
	if _, err := NewCSIControllerPlugin(ctx, nil, mockDriverName); err == nil || !strings.Contains(err.Error(), "missing CsiDriver") {
		t.Fatalf("NewCSIControllerPlugin(nil) error = %v, want missing CsiDriver", err)
	}

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srv := grpc.NewServer()
	csi.RegisterIdentityServer(srv, &mockCSIDriver{})
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	cfg := driverConfig(lis.Addr().String(), nil)
	plugin, err := NewCSIControllerPlugin(ctx, cfg, mockDriverName)
	if err != nil {
		t.Fatalf("NewCSIControllerPlugin() error = %v", err)
	}
	if got, err := plugin.DriverName(ctx); err != nil || got != mockDriverName {
		t.Fatalf("DriverName() = (%q, %v), want %q", got, err, mockDriverName)
	}
	if err := plugin.Close(); err != nil {
		t.Fatalf("plugin.Close() error = %v", err)
	}
	if _, err := plugin.DriverName(ctx); err == nil {
		t.Fatal("DriverName() after Close() succeeded, want error")
	}
}

func TestPlugin_MountVolumePreservesNodeStatus(t *testing.T) {
	for _, method := range []string{"NodeStageVolume", "NodePublishVolume"} {
		for _, code := range []codes.Code{
			codes.Unavailable, codes.DeadlineExceeded, codes.Aborted, codes.InvalidArgument,
			codes.PermissionDenied, codes.FailedPrecondition, codes.Canceled, codes.NotFound,
			codes.Internal, codes.Unknown,
		} {
			t.Run(method+"/"+code.String(), func(t *testing.T) {
				injected, err := status.New(code, "injected CSI mount error").WithDetails(
					&errdetails.ErrorInfo{Domain: "driver.example", Reason: "DRIVER_DETAIL"},
				)
				if err != nil {
					t.Fatal(err)
				}
				driver := &mockCSIDriver{}
				if method == "NodeStageVolume" {
					driver.nodeStageVolumeFunc = func(context.Context, *csi.NodeStageVolumeRequest) (*csi.NodeStageVolumeResponse, error) {
						return nil, injected.Err()
					}
				} else {
					driver.nodePublishVolumeFunc = func(context.Context, *csi.NodePublishVolumeRequest) (*csi.NodePublishVolumeResponse, error) {
						return nil, injected.Err()
					}
				}
				endpoint, cleanup := startMockCSIDriver(t, driver)
				defer cleanup()
				client, err := NewCSIClient(endpoint, nil)
				if err != nil {
					t.Fatal(err)
				}
				defer client.Close()
				plugin := NewPlugin(client, mockDriverName)
				dir := t.TempDir()
				plugin.stagingDirPrefix = filepath.Join(dir, "staging")
				plugin.InitNodeCapabilities(t.Context())
				err = plugin.MountVolume(t.Context(), volume.MountVolumeRequest{
					VolumeID: "volume-1", TargetPath: filepath.Join(dir, "target"),
				})
				st, _ := status.FromError(err)
				if st.Code() != code || !strings.Contains(st.Message(), method) || !strings.Contains(st.Message(), "injected CSI mount error") {
					t.Errorf("mount status = %v, want %v with %s and the driver's message", st, code, method)
				}

			})
		}
	}
}
