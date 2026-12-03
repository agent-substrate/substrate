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
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	atev1 "go.ate.dev/substrate/api/infra/k8s/ate/v1"
	"go.ate.dev/substrate/cmd/atelet/internal/actordirs"
	"go.ate.dev/substrate/cmd/atelet/internal/ateletpath"
	"go.ate.dev/substrate/internal/proto/ateletpb"
	"go.ate.dev/substrate/internal/volume"
	"go.ate.dev/substrate/pkg/client/clientset/versioned/fake"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kubefake "k8s.io/client-go/kubernetes/fake"
)

type mountCall struct {
	volumeID   string
	targetPath string
	attributes map[string]string
	secrets    map[string]string
}

type fakeWorkerPlugin struct {
	mountErr    error
	mountErrs   map[string]error
	unmountErr  error
	unmountErrs map[string]error
	unmounted   []string
	mountCalls  []mountCall
}

func (f *fakeWorkerPlugin) MountVolume(ctx context.Context, req volume.MountVolumeRequest) error {
	f.mountCalls = append(f.mountCalls, mountCall{
		volumeID:   req.VolumeID,
		targetPath: req.TargetPath,
		attributes: req.VolumeContext,
		secrets:    req.NodePublishSecrets,
	})
	if f.mountErrs != nil {
		if err, ok := f.mountErrs[req.VolumeID]; ok {
			return err
		}
	}
	return f.mountErr
}

func (f *fakeWorkerPlugin) UnmountVolume(ctx context.Context, volumeID string, targetPath string) error {
	f.unmounted = append(f.unmounted, volumeID)
	if f.unmountErrs != nil {
		if err, ok := f.unmountErrs[volumeID]; ok {
			return err
		}
	}
	return f.unmountErr
}

var _ volume.VolumePluginWorkerPlane = (*fakeWorkerPlugin)(nil)

func TestUnmountExternalVolumes(t *testing.T) {
	ctx := context.Background()
	actorUID := "test-actor-123"

	extVol1 := &ateletpb.Volume{
		Name: "vol-1",
		External: &ateletpb.ExternalVolumeSource{
			StorageVolumeId: "mock-vol-1",
			VolumeType:      "mock-driver",
		},
	}
	extVol2 := &ateletpb.Volume{
		Name: "vol-2",
		External: &ateletpb.ExternalVolumeSource{
			StorageVolumeId: "mock-vol-2",
			VolumeType:      "mock-driver",
		},
	}
	durableVol := &ateletpb.Volume{
		Name:       "durable-1",
		DurableDir: &ateletpb.DurableDirVolumeSource{},
	}

	t.Run("success", func(t *testing.T) {
		fake := &fakeWorkerPlugin{}
		s := &Atelet{
			volumePlugins: map[string]volume.VolumePluginWorkerPlane{
				"mock-driver": fake,
			},
		}

		err := s.unmountExternalVolumes(ctx, actorUID, []*ateletpb.Volume{extVol1, durableVol, extVol2})
		if err != nil {
			t.Fatalf("unmountExternalVolumes failed unexpectedly: %v", err)
		}
		if len(fake.unmounted) != 2 || fake.unmounted[0] != "mock-vol-1" || fake.unmounted[1] != "mock-vol-2" {
			t.Errorf("unmounted volumes = %v, want [mock-vol-1, mock-vol-2]", fake.unmounted)
		}
	})

	t.Run("unmount failure is blocking", func(t *testing.T) {
		fake := &fakeWorkerPlugin{
			unmountErr: errors.New("device or resource busy"),
		}
		s := &Atelet{
			volumePlugins: map[string]volume.VolumePluginWorkerPlane{
				"mock-driver": fake,
			},
		}

		err := s.unmountExternalVolumes(ctx, actorUID, []*ateletpb.Volume{extVol1})
		if err == nil {
			t.Fatal("unmountExternalVolumes returned nil, want blocking error")
		}
		if !errors.Is(err, fake.unmountErr) {
			t.Errorf("error = %v, want to contain unmount error", err)
		}
	})

	t.Run("multiple unmount failures return joined error", func(t *testing.T) {
		fake := &fakeWorkerPlugin{
			unmountErr: fmt.Errorf("unmount failed"),
		}
		s := &Atelet{
			volumePlugins: map[string]volume.VolumePluginWorkerPlane{
				"mock-driver": fake,
			},
		}

		err := s.unmountExternalVolumes(ctx, actorUID, []*ateletpb.Volume{extVol1, extVol2})
		if err == nil {
			t.Fatal("unmountExternalVolumes returned nil, want blocking error")
		}
		// Both volumes should have attempt made
		if len(fake.unmounted) != 2 {
			t.Errorf("attempted unmount count = %d, want 2", len(fake.unmounted))
		}
	})
}

func TestMountExternalVolumes(t *testing.T) {
	ctx := context.Background()
	actorUID := "test-actor-456"

	extVol1 := &ateletpb.Volume{
		Name: "vol-1",
		External: &ateletpb.ExternalVolumeSource{
			StorageVolumeId: "mock-vol-1",
			VolumeType:      "mock-driver",
			VolumeContext:   map[string]string{"key": "val1"},
		},
	}
	extVol2 := &ateletpb.Volume{
		Name: "vol-2",
		External: &ateletpb.ExternalVolumeSource{
			StorageVolumeId: "mock-vol-2",
			VolumeType:      "mock-driver",
			VolumeContext:   map[string]string{"key": "val2"},
		},
	}
	durableVol := &ateletpb.Volume{
		Name:       "durable-1",
		DurableDir: &ateletpb.DurableDirVolumeSource{},
	}

	t.Run("publish secret is read on each mount", func(t *testing.T) {
		useTempNodeDirs(t)
		const ns, name = "storage", "workspace"
		ctx := t.Context()
		secret := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name},
			Data:       map[string][]byte{"configData": []byte("old")},
		}
		api := kubefake.NewSimpleClientset(secret.DeepCopy()).CoreV1()
		plugin := &fakeWorkerPlugin{}
		node := &Atelet{
			volumeSecrets: api,
			volumePlugins: map[string]volume.VolumePluginWorkerPlane{"mock-driver": plugin},
		}
		ext := &ateletpb.Volume{
			Name: "workspace",
			External: &ateletpb.ExternalVolumeSource{
				VolumeType: "mock-driver", StorageVolumeId: "remote-id",
				NodePublishSecretRef: &ateletpb.NodePublishSecretRef{Namespace: ns, Name: name},
			},
		}
		mount := func() error { return node.mountExternalVolumes(ctx, actorUID, []*ateletpb.Volume{ext}) }
		mountWith := func(value string) {
			t.Helper()
			if err := mount(); err != nil {
				t.Fatal(err)
			}
			if got := plugin.mountCalls[len(plugin.mountCalls)-1].secrets; !maps.Equal(got, map[string]string{"configData": value}) {
				t.Fatal("unexpected publish credentials")
			}
		}
		update := func() {
			t.Helper()
			if _, err := api.Secrets(ns).Update(ctx, secret, metav1.UpdateOptions{}); err != nil {
				t.Fatal(err)
			}
		}
		mountWith("old")
		secret.Data["configData"] = []byte("rotated")
		update()
		mountWith("rotated")
		secret.Annotations = map[string]string{"ate.dev/csi-driver": "other-driver"}
		update()
		if err := mount(); err == nil {
			t.Fatal("accepted a Secret scoped to a different driver")
		}
		ext.External.NodePublishSecretRef.Name = "missing"
		if err := mount(); err == nil {
			t.Fatal("mounted without the requested Secret")
		}
		ext.External.NodePublishSecretRef = nil
		ext.External.VolumeContext = map[string]string{"csi.storage.k8s.io/node-publish-secret-name": name}
		if err := mount(); err == nil {
			t.Fatal("mounted with an unresolved Secret reference")
		}
		if len(plugin.mountCalls) != 2 {
			t.Fatal("publish called after credential lookup failed")
		}
	})

	t.Run("success mounts external volumes and creates mount directory", func(t *testing.T) {
		useTempNodeDirs(t)

		fake := &fakeWorkerPlugin{}
		s := &Atelet{
			volumePlugins: map[string]volume.VolumePluginWorkerPlane{
				"mock-driver": fake,
			},
		}

		err := s.mountExternalVolumes(ctx, actorUID, []*ateletpb.Volume{extVol1, durableVol, extVol2})
		if err != nil {
			t.Fatalf("mountExternalVolumes failed unexpectedly: %v", err)
		}

		if len(fake.mountCalls) != 2 {
			t.Fatalf("mountCalls count = %d, want 2", len(fake.mountCalls))
		}

		expectedPath1 := ateletpath.ExternalVolumeHostPath(actorUID, "vol-1")
		expectedPath2 := ateletpath.ExternalVolumeHostPath(actorUID, "vol-2")

		for _, path := range []string{expectedPath1, expectedPath2} {
			info, err := os.Stat(path)
			if err != nil {
				t.Fatalf("stat mount path %q: %v", path, err)
			}
			if !info.IsDir() {
				t.Errorf("%q is not a directory", path)
			}
			if perm := info.Mode().Perm(); perm != 0o750 {
				t.Errorf("perm for %q = %o, want 750", path, perm)
			}
		}

		wantCalls := []mountCall{
			{volumeID: "mock-vol-1", targetPath: expectedPath1, attributes: map[string]string{"key": "val1"}},
			{volumeID: "mock-vol-2", targetPath: expectedPath2, attributes: map[string]string{"key": "val2"}},
		}
		if diff := cmp.Diff(wantCalls, fake.mountCalls, cmp.AllowUnexported(mountCall{})); diff != "" {
			t.Errorf("mountCalls mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("target directory already exists is handled cleanly", func(t *testing.T) {
		useTempNodeDirs(t)

		expectedPath := ateletpath.ExternalVolumeHostPath(actorUID, "vol-1")
		if err := os.MkdirAll(expectedPath, 0o750); err != nil {
			t.Fatalf("pre-creating mount point: %v", err)
		}

		fake := &fakeWorkerPlugin{}
		s := &Atelet{
			volumePlugins: map[string]volume.VolumePluginWorkerPlane{
				"mock-driver": fake,
			},
		}

		err := s.mountExternalVolumes(ctx, actorUID, []*ateletpb.Volume{extVol1})
		if err != nil {
			t.Fatalf("mountExternalVolumes with existing directory failed: %v", err)
		}
		if len(fake.mountCalls) != 1 || fake.mountCalls[0].targetPath != expectedPath {
			t.Errorf("mountCalls = %v, want 1 call for %q", fake.mountCalls, expectedPath)
		}
	})

	t.Run("plugin lookup failure returns error", func(t *testing.T) {
		useTempNodeDirs(t)

		unknownVol := &ateletpb.Volume{
			Name: "vol-unknown",
			External: &ateletpb.ExternalVolumeSource{
				StorageVolumeId: "mock-vol-unknown",
				VolumeType:      "unknown-driver",
			},
		}

		s := &Atelet{
			volumePlugins: map[string]volume.VolumePluginWorkerPlane{},
		}

		err := s.mountExternalVolumes(ctx, actorUID, []*ateletpb.Volume{unknownVol})
		if err == nil {
			t.Fatal("expected mountExternalVolumes to fail with unknown plugin, got nil")
		}
		if !strings.Contains(err.Error(), "unknown-driver") {
			t.Errorf("error = %v, want to contain driver name %q", err, "unknown-driver")
		}
	})

	t.Run("plugin mount failure returns error", func(t *testing.T) {
		useTempNodeDirs(t)

		fake := &fakeWorkerPlugin{
			mountErr: errors.New("mount operation failed: device or resource busy"),
		}
		s := &Atelet{
			volumePlugins: map[string]volume.VolumePluginWorkerPlane{
				"mock-driver": fake,
			},
		}

		err := s.mountExternalVolumes(ctx, actorUID, []*ateletpb.Volume{extVol1})
		if err == nil {
			t.Fatal("expected mountExternalVolumes to fail, got nil")
		}
		if !strings.Contains(err.Error(), "device or resource busy") {
			t.Errorf("error = %v, want to contain underlying mount error", err)
		}
	})

	t.Run("multi-volume partial failure aborts on first failure", func(t *testing.T) {
		useTempNodeDirs(t)

		fake := &fakeWorkerPlugin{
			mountErr: errors.New("cannot mount volume"),
		}
		s := &Atelet{
			volumePlugins: map[string]volume.VolumePluginWorkerPlane{
				"mock-driver": fake,
			},
		}

		err := s.mountExternalVolumes(ctx, actorUID, []*ateletpb.Volume{extVol1, extVol2})
		if err == nil {
			t.Fatal("expected mountExternalVolumes to fail, got nil")
		}
		if len(fake.mountCalls) != 1 {
			t.Errorf("mountCalls count = %d, want 1 (stopped after first failure)", len(fake.mountCalls))
		}
	})

	t.Run("multi-volume partial failure does not roll back already mounted volume", func(t *testing.T) {
		useTempNodeDirs(t)

		expectedPath1 := ateletpath.ExternalVolumeHostPath(actorUID, "vol-1")
		expectedPath2 := ateletpath.ExternalVolumeHostPath(actorUID, "vol-2")

		fake := &fakeWorkerPlugin{
			mountErrs: map[string]error{
				"mock-vol-2": errors.New("simulated mount error on vol-2"),
			},
		}
		s := &Atelet{
			volumePlugins: map[string]volume.VolumePluginWorkerPlane{
				"mock-driver": fake,
			},
		}

		err := s.mountExternalVolumes(ctx, actorUID, []*ateletpb.Volume{extVol1, extVol2})
		if err == nil {
			t.Fatal("expected mountExternalVolumes to fail when vol-2 fails, got nil")
		}
		if !strings.Contains(err.Error(), "simulated mount error on vol-2") {
			t.Errorf("error = %v, want error to contain %q", err, "simulated mount error on vol-2")
		}

		// Both volumes had MountVolume called: vol-1 succeeded, vol-2 failed.
		if len(fake.mountCalls) != 2 {
			t.Fatalf("mountCalls count = %d, want 2", len(fake.mountCalls))
		}
		if fake.mountCalls[0].volumeID != "mock-vol-1" || fake.mountCalls[1].volumeID != "mock-vol-2" {
			t.Errorf("mountCalls = %v, want calls for mock-vol-1 followed by mock-vol-2", fake.mountCalls)
		}

		// Verify vol-1 was not rolled back or unmounted when vol-2 failed.
		if len(fake.unmounted) != 0 {
			t.Errorf("unmounted count = %d, want 0 (vol-1 was not rolled back)", len(fake.unmounted))
		}

		// Verify host mount directory for vol-1 exists and remains on disk.
		if _, err := os.Stat(expectedPath1); err != nil {
			t.Errorf("stat vol-1 mount path %q: %v", expectedPath1, err)
		}

		// Verify host mount directory for vol-2 was also created prior to MountVolume call.
		if _, err := os.Stat(expectedPath2); err != nil {
			t.Errorf("stat vol-2 mount path %q: %v", expectedPath2, err)
		}
	})
}

func TestVolumeHostDirectoryCleanup(t *testing.T) {
	ctx := context.Background()
	actorUID := "test-actor-cleanup"

	extVol1 := &ateletpb.Volume{
		Name: "vol-1",
		External: &ateletpb.ExternalVolumeSource{
			StorageVolumeId: "mock-vol-1",
			VolumeType:      "mock-driver",
		},
	}
	extVol2 := &ateletpb.Volume{
		Name: "vol-2",
		External: &ateletpb.ExternalVolumeSource{
			StorageVolumeId: "mock-vol-2",
			VolumeType:      "mock-driver",
		},
	}

	t.Run("unmountExternalVolumes preserves host mount directories", func(t *testing.T) {
		useTempNodeDirs(t)

		fake := &fakeWorkerPlugin{}
		s := &Atelet{
			volumePlugins: map[string]volume.VolumePluginWorkerPlane{
				"mock-driver": fake,
			},
		}

		if err := s.mountExternalVolumes(ctx, actorUID, []*ateletpb.Volume{extVol1, extVol2}); err != nil {
			t.Fatalf("mountExternalVolumes failed: %v", err)
		}

		path1 := ateletpath.ExternalVolumeHostPath(actorUID, "vol-1")
		path2 := ateletpath.ExternalVolumeHostPath(actorUID, "vol-2")
		for _, p := range []string{path1, path2} {
			if _, err := os.Stat(p); err != nil {
				t.Fatalf("expected mount path %q to exist before unmount: %v", p, err)
			}
		}

		if err := s.unmountExternalVolumes(ctx, actorUID, []*ateletpb.Volume{extVol1, extVol2}); err != nil {
			t.Fatalf("unmountExternalVolumes failed: %v", err)
		}

		// unmountExternalVolumes unmounts the CSI volumes, but preserves the host directories.
		for _, p := range []string{path1, path2} {
			if _, err := os.Stat(p); err != nil {
				t.Errorf("mount path %q was unexpectedly deleted by unmountExternalVolumes: %v", p, err)
			}
		}
	})

	t.Run("ResetActorDirs removes empty unmounted volume host directories", func(t *testing.T) {
		useTempNodeDirs(t)

		fake := &fakeWorkerPlugin{}
		s := &Atelet{
			volumePlugins: map[string]volume.VolumePluginWorkerPlane{
				"mock-driver": fake,
			},
		}

		// Mount and then unmount external volumes.
		if err := s.mountExternalVolumes(ctx, actorUID, []*ateletpb.Volume{extVol1, extVol2}); err != nil {
			t.Fatalf("mountExternalVolumes failed: %v", err)
		}
		if err := s.unmountExternalVolumes(ctx, actorUID, []*ateletpb.Volume{extVol1, extVol2}); err != nil {
			t.Fatalf("unmountExternalVolumes failed: %v", err)
		}

		path1 := ateletpath.ExternalVolumeHostPath(actorUID, "vol-1")
		path2 := ateletpath.ExternalVolumeHostPath(actorUID, "vol-2")
		for _, p := range []string{path1, path2} {
			if _, err := os.Stat(p); err != nil {
				t.Fatalf("expected mount path %q to exist before reset: %v", p, err)
			}
		}

		// actordirs.ResetActorDirs cleans up empty volume directories left after unmount.
		if err := actordirs.ResetActorDirs(actorUID); err != nil {
			t.Fatalf("ResetActorDirs failed: %v", err)
		}

		for _, p := range []string{path1, path2} {
			if _, err := os.Stat(p); !os.IsNotExist(err) {
				t.Errorf("expected mount path %q to be deleted by ResetActorDirs, stat err = %v", p, err)
			}
		}

		// The parent volumes directory is preserved and empty.
		volumesDir := ateletpath.ExternalVolumeMountsDir(actorUID)
		entries, err := os.ReadDir(volumesDir)
		if err != nil {
			t.Fatalf("ReadDir(%q) failed: %v", volumesDir, err)
		}
		if len(entries) != 0 {
			t.Errorf("expected volumes dir to be empty, found %d entries", len(entries))
		}
	})

	t.Run("ResetActorDirs preserves non-empty volume directories and returns error", func(t *testing.T) {
		useTempNodeDirs(t)

		fake := &fakeWorkerPlugin{}
		s := &Atelet{
			volumePlugins: map[string]volume.VolumePluginWorkerPlane{
				"mock-driver": fake,
			},
		}

		if err := s.mountExternalVolumes(ctx, actorUID, []*ateletpb.Volume{extVol1}); err != nil {
			t.Fatalf("mountExternalVolumes failed: %v", err)
		}

		// Simulate lingering content in the volume mount point (e.g. unmount failed or data present).
		path1 := ateletpath.ExternalVolumeHostPath(actorUID, "vol-1")
		filePath := filepath.Join(path1, "lingering.txt")
		if err := os.WriteFile(filePath, []byte("volume data"), 0o600); err != nil {
			t.Fatalf("writing test file: %v", err)
		}

		err := actordirs.ResetActorDirs(actorUID)
		if err == nil {
			t.Fatal("expected ResetActorDirs to fail on non-empty volume dir, got nil")
		}
		if !strings.Contains(err.Error(), "while removing volume dir") {
			t.Errorf("error = %v, want error containing 'while removing volume dir'", err)
		}

		// Verify data is preserved and not deleted.
		if _, err := os.Stat(filePath); err != nil {
			t.Errorf("stat %q: %v (data was unexpectedly deleted)", filePath, err)
		}
	})

	t.Run("ResetActorDirs succeeds cleanly when volumes directory does not exist", func(t *testing.T) {
		useTempNodeDirs(t)

		if err := actordirs.ResetActorDirs(actorUID); err != nil {
			t.Fatalf("ResetActorDirs failed when volumes dir does not exist: %v", err)
		}

		volumesDir := ateletpath.ExternalVolumeMountsDir(actorUID)
		if info, err := os.Stat(volumesDir); err != nil || !info.IsDir() {
			t.Errorf("expected volumes dir %q to be created, stat err = %v", volumesDir, err)
		}
	})
}

func TestDirectCSIDriverConfigGetter(t *testing.T) {
	fakeClient := fake.NewSimpleClientset(&atev1.CSIDriverConfig{
		ObjectMeta: metav1.ObjectMeta{
			Name: "test.csi.k8s.io",
		},
		Spec: atev1.CSIDriverConfigSpec{
			DriverName:         "test.csi.k8s.io",
			ControllerEndpoint: "tcp://127.0.0.1:9000",
		},
	})

	getter := &directCSIDriverConfigGetter{client: fakeClient}

	// Existing config
	cfg, err := getter.Get("test.csi.k8s.io")
	if err != nil {
		t.Fatalf("getter.Get failed: %v", err)
	}
	if cfg.Spec.DriverName != "test.csi.k8s.io" {
		t.Errorf("expected driver name %q, got %q", "test.csi.k8s.io", cfg.Spec.DriverName)
	}

	// Missing config
	_, err = getter.Get("missing.csi.k8s.io")
	if err == nil {
		t.Fatalf("expected error for missing driver, got nil")
	}
}
