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
	"math"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/google/go-cmp/cmp"
	"go.ate.dev/substrate/cmd/atelet/internal/actordirs"
	"go.ate.dev/substrate/cmd/atelet/internal/ateletpath"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/proto/ateletpb"
	"go.ate.dev/substrate/internal/proto/ateworkerpb"
	"go.ate.dev/substrate/internal/volume"
	"google.golang.org/grpc/codes"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	kubefake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

type mountCall struct {
	volumeID         string
	targetPath       string
	attributes       map[string]string
	volumeMountGroup string
	secrets          map[string]string
	mountOptions     []string
}

type fakeWorkerPlugin struct {
	mountErr                 error
	mountErrs                map[string]error
	unmountErr               error
	unmountErrs              map[string]error
	unmounted                []string
	mountCalls               []mountCall
	supportsVolumeMountGroup bool
}

func (f *fakeWorkerPlugin) MountVolume(ctx context.Context, req volume.MountVolumeRequest) error {
	f.mountCalls = append(f.mountCalls, mountCall{
		volumeID:         req.VolumeID,
		targetPath:       req.TargetPath,
		attributes:       req.VolumeContext,
		volumeMountGroup: req.VolumeMountGroup,
		secrets:          req.NodePublishSecrets,
		mountOptions:     req.MountOptions,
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

func (f *fakeWorkerPlugin) SupportsVolumeMountGroup() bool {
	return f.supportsVolumeMountGroup
}

var _ volume.VolumePluginWorkerPlane = (*fakeWorkerPlugin)(nil)

func TestUnmountExternalVolumes(t *testing.T) {
	ctx := context.Background()
	actorUID := "test-actor-123"

	extVol1 := &ateletpb.Volume{
		Name: "vol-1",
		External: &ateletpb.ExternalVolumeSource{
			StorageVolumeId: "mock-vol-1",
			DriverName:      "mock-driver",
		},
	}
	extVol2 := &ateletpb.Volume{
		Name: "vol-2",
		External: &ateletpb.ExternalVolumeSource{
			StorageVolumeId: "mock-vol-2",
			DriverName:      "mock-driver",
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

func mountTestVolumes(ctx context.Context, s *Atelet, actorUID string, volumes []*ateletpb.Volume, groups map[string]uint32) error {
	mounts, err := s.prepareExternalVolumeMounts(ctx, volumes)
	if err != nil {
		return err
	}
	return s.mountExternalVolumes(ctx, actorUID, mounts, groups)
}

func TestRunAndRestoreRetryNodePublishSecretRead(t *testing.T) {
	actor := runPluginActor(t)
	snap := actor.checkpointed(t, "snap-1", 1)
	plugin := actor.withExternalVolumes("first", "second")
	ref := &ateletpb.NodePublishSecretRef{Namespace: "storage", Name: "workspace"}
	actor.spec.Volumes[1].External.NodePublishSecretRef = ref
	client := kubefake.NewSimpleClientset(&corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: ref.Namespace, Name: ref.Name},
		Data:       map[string][]byte{"config": []byte("current")},
	})
	actor.s.volumeSecrets = client.CoreV1()
	var readErr error
	client.PrependReactor("get", "secrets", func(k8stesting.Action) (bool, runtime.Object, error) {
		return readErr != nil, nil, readErr
	})

	restore := actor.restoreRequest(t, snap)
	run := &ateletpb.RunRequest{
		ActorName: restore.ActorName, ActorUid: restore.ActorUid, Atespace: restore.Atespace,
		WorkerPodUid: restore.WorkerPodUid, SandboxRuntime: restore.SandboxRuntime, Spec: actor.spec,
	}
	for _, tc := range []struct {
		name string
		err  error
		code codes.Code
	}{
		{"unavailable", apierrors.NewServiceUnavailable("unavailable"), codes.Unavailable},
		{"throttled", apierrors.NewTooManyRequests("retry later", 1), codes.Unavailable},
		{"connection reset", syscall.ECONNRESET, codes.Unavailable},
		{"network unreachable", &url.Error{Op: "Get", Err: syscall.ENETUNREACH}, codes.Unavailable},
		{"client-side throttling", errors.New("client rate limiter Wait would exceed context deadline"), codes.Unavailable},
		{"forbidden", apierrors.NewForbidden(corev1.Resource("secrets"), ref.Name, errors.New("denied")), codes.Internal},
		{"missing", apierrors.NewNotFound(corev1.Resource("secrets"), ref.Name), codes.Internal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			readErr = tc.err
			if _, err := actor.s.Run(t.Context(), run); apierror.Code(err) != tc.code {
				t.Errorf("Run error = %v, want %v", err, tc.code)
			}
			if _, err := actor.s.Restore(t.Context(), restore); apierror.Code(err) != tc.code {
				t.Errorf("Restore error = %v, want %v", err, tc.code)
			}
			if len(plugin.mountCalls) != 0 {
				t.Fatalf("published %d volumes before credentials were available", len(plugin.mountCalls))
			}
		})
	}
	readErr = nil
	if _, err := actor.s.Restore(t.Context(), restore); err != nil {
		t.Fatalf("retry Restore: %v", err)
	}
	if len(plugin.mountCalls) != 2 || plugin.mountCalls[1].secrets["config"] != "current" {
		t.Error("retry did not publish both volumes with the requested credentials")
	}
}

func TestMountExternalVolumes(t *testing.T) {
	ctx := context.Background()
	actorUID := "test-actor-456"

	extVol1 := &ateletpb.Volume{
		Name: "vol-1",
		External: &ateletpb.ExternalVolumeSource{
			StorageVolumeId: "mock-vol-1",
			DriverName:      "mock-driver",
			VolumeContext:   map[string]string{"key": "val1"},
		},
	}
	extVol2 := &ateletpb.Volume{
		Name: "vol-2",
		External: &ateletpb.ExternalVolumeSource{
			StorageVolumeId: "mock-vol-2",
			DriverName:      "mock-driver",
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
				DriverName: "mock-driver", StorageVolumeId: "remote-id",
				NodePublishSecretRef: &ateletpb.NodePublishSecretRef{Namespace: ns, Name: name},
			},
		}
		mount := func() error { return mountTestVolumes(ctx, node, actorUID, []*ateletpb.Volume{ext}, nil) }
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

		err := mountTestVolumes(ctx, s, actorUID, []*ateletpb.Volume{extVol1, durableVol, extVol2}, nil)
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

	t.Run("sets the group of volumes non-root containers mount", func(t *testing.T) {
		// The test's own group, which a non-root process may give its files.
		gid := uint32(os.Getgid())
		for _, supported := range []bool{false, true} {
			t.Run(fmt.Sprintf("VOLUME_MOUNT_GROUP=%t", supported), func(t *testing.T) {
				useTempNodeDirs(t)
				fake := &fakeWorkerPlugin{supportsVolumeMountGroup: supported}
				s := &Atelet{
					volumePlugins: map[string]volume.VolumePluginWorkerPlane{
						"mock-driver": fake,
					},
				}
				groups := map[string]uint32{"vol-1": gid}
				if err := mountTestVolumes(ctx, s, actorUID, []*ateletpb.Volume{extVol1, extVol2}, groups); err != nil {
					t.Fatalf("mountExternalVolumes failed unexpectedly: %v", err)
				}

				// A driver with VOLUME_MOUNT_GROUP gets the group and the
				// directory is left alone. Otherwise atelet sets the group.
				wantMountGroup, wantMode := "", os.ModeSetgid|0o770
				if supported {
					wantMountGroup, wantMode = fmt.Sprint(gid), 0o750
				}
				if got := fake.mountCalls[0].volumeMountGroup; got != wantMountGroup {
					t.Errorf("vol-1 volumeMountGroup = %q, want %q", got, wantMountGroup)
				}
				if got := fake.mountCalls[1].volumeMountGroup; got != "" {
					t.Errorf("vol-2 volumeMountGroup = %q, want empty", got)
				}
				for name, want := range map[string]os.FileMode{"vol-1": wantMode, "vol-2": 0o750} {
					info, err := os.Stat(ateletpath.ExternalVolumeHostPath(actorUID, name))
					if err != nil {
						t.Fatal(err)
					}
					if got := info.Mode() & (os.ModePerm | os.ModeSetgid | os.ModeSticky); got != want {
						t.Errorf("%s mode = %v, want %v", name, got, want)
					}
				}
			})
		}
	})

	t.Run("mounts the volume when setting the group fails", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("root may set any group, so chgrp can't be made to fail")
		}
		useTempNodeDirs(t)
		fake := &fakeWorkerPlugin{}
		s := &Atelet{
			volumePlugins: map[string]volume.VolumePluginWorkerPlane{
				"mock-driver": fake,
			},
		}
		// A group the test user isn't in, so chgrp fails with EPERM.
		groups := map[string]uint32{"vol-1": math.MaxInt32 - 1}
		if err := mountTestVolumes(ctx, s, actorUID, []*ateletpb.Volume{extVol1}, groups); err != nil {
			t.Fatalf("mountExternalVolumes failed unexpectedly: %v", err)
		}
		if len(fake.mountCalls) != 1 {
			t.Errorf("mountCalls = %d, want 1", len(fake.mountCalls))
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

		err := mountTestVolumes(ctx, s, actorUID, []*ateletpb.Volume{extVol1}, nil)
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
				DriverName:      "unknown-driver",
			},
		}

		s := &Atelet{
			volumePlugins: map[string]volume.VolumePluginWorkerPlane{},
		}

		err := mountTestVolumes(ctx, s, actorUID, []*ateletpb.Volume{unknownVol}, nil)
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

		err := mountTestVolumes(ctx, s, actorUID, []*ateletpb.Volume{extVol1}, nil)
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

		err := mountTestVolumes(ctx, s, actorUID, []*ateletpb.Volume{extVol1, extVol2}, nil)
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

		err := mountTestVolumes(ctx, s, actorUID, []*ateletpb.Volume{extVol1, extVol2}, nil)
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

	t.Run("forwards mount options to plugin", func(t *testing.T) {
		useTempNodeDirs(t)

		volWithOpts := &ateletpb.Volume{
			Name: "vol-opts",
			External: &ateletpb.ExternalVolumeSource{
				StorageVolumeId: "mock-vol-opts",
				DriverName:      "mock-driver",
				MountOptions:    []string{"nfsvers=4.1", "noatime"},
			},
		}

		fake := &fakeWorkerPlugin{}
		s := &Atelet{
			volumePlugins: map[string]volume.VolumePluginWorkerPlane{
				"mock-driver": fake,
			},
		}

		if err := mountTestVolumes(ctx, s, actorUID, []*ateletpb.Volume{volWithOpts}, nil); err != nil {
			t.Fatalf("mountExternalVolumes failed: %v", err)
		}

		wantCalls := []mountCall{
			{
				volumeID:     "mock-vol-opts",
				targetPath:   ateletpath.ExternalVolumeHostPath(actorUID, "vol-opts"),
				mountOptions: []string{"nfsvers=4.1", "noatime"},
			},
		}
		if diff := cmp.Diff(wantCalls, fake.mountCalls, cmp.AllowUnexported(mountCall{})); diff != "" {
			t.Errorf("mountCalls mismatch (-want +got):\n%s", diff)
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
			DriverName:      "mock-driver",
		},
	}
	extVol2 := &ateletpb.Volume{
		Name: "vol-2",
		External: &ateletpb.ExternalVolumeSource{
			StorageVolumeId: "mock-vol-2",
			DriverName:      "mock-driver",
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

		if err := mountTestVolumes(ctx, s, actorUID, []*ateletpb.Volume{extVol1, extVol2}, nil); err != nil {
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
		if err := mountTestVolumes(ctx, s, actorUID, []*ateletpb.Volume{extVol1, extVol2}, nil); err != nil {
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

		if err := mountTestVolumes(ctx, s, actorUID, []*ateletpb.Volume{extVol1}, nil); err != nil {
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
func TestExternalVolumeGroups(t *testing.T) {
	volumes := []*ateletpb.Volume{
		{Name: "data", External: &ateletpb.ExternalVolumeSource{StorageVolumeId: "vol-1"}},
		{Name: "scratch", DurableDir: &ateletpb.DurableDirVolumeSource{}},
	}
	type ctr struct {
		name   string
		user   *ateworkerpb.ProcessUser
		mounts []string
	}
	root := (*ateworkerpb.ProcessUser)(nil)
	user := func(uid, gid uint32) *ateworkerpb.ProcessUser {
		return &ateworkerpb.ProcessUser{Uid: uid, Gid: gid}
	}
	tests := []struct {
		name    string
		ctrs    []ctr
		want    map[string]uint32
		wantErr string
	}{
		{
			name: "root containers only",
			ctrs: []ctr{{"a", root, []string{"data"}}, {"b", user(0, 500), []string{"data"}}},
			want: map[string]uint32{},
		},
		{
			name: "one non-root container",
			ctrs: []ctr{{"a", user(1000, 500), []string{"data"}}},
			want: map[string]uint32{"data": 500},
		},
		{
			name: "non-root containers share a group, root ignored",
			ctrs: []ctr{{"a", user(1000, 500), []string{"data"}}, {"b", user(2001, 500), []string{"data"}}, {"c", root, []string{"data"}}},
			want: map[string]uint32{"data": 500},
		},
		{
			name: "non-root container with group 0",
			ctrs: []ctr{{"a", user(1000, 0), []string{"data"}}},
			want: map[string]uint32{"data": 0},
		},
		{
			name: "durable dir and unmounted volume left out",
			ctrs: []ctr{{"a", user(1000, 500), []string{"scratch"}}, {"b", user(2001, 600), nil}},
			want: map[string]uint32{},
		},
		{
			name:    "non-root containers with different groups",
			ctrs:    []ctr{{"a", user(1000, 500), []string{"data", "data"}}, {"b", user(2001, 600), []string{"data"}}},
			wantErr: `non-root containers that mount volume "data" must share a primary group: a (group 500), b (group 600)`,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			spec := &ateletpb.WorkloadSpec{Volumes: volumes}
			var containerSpecs []*ateworkerpb.ContainerSpec
			for _, c := range tc.ctrs {
				var mounts []*ateletpb.VolumeMount
				for _, m := range c.mounts {
					mounts = append(mounts, &ateletpb.VolumeMount{Name: m, MountPath: "/" + m})
				}
				spec.Containers = append(spec.Containers, &ateletpb.Container{Name: c.name, VolumeMounts: mounts})
				containerSpecs = append(containerSpecs, &ateworkerpb.ContainerSpec{User: c.user})
			}
			got, err := externalVolumeGroups(spec, containerSpecs)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("externalVolumeGroups() error = %v, want %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("externalVolumeGroups() failed: %v", err)
			}
			if diff := cmp.Diff(tc.want, got); diff != "" {
				t.Errorf("externalVolumeGroups() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestSetVolumeGroup(t *testing.T) {
	tests := []struct {
		mode os.FileMode
		want os.FileMode
	}{
		{0o755, os.ModeSetgid | 0o775},
		{0o750, os.ModeSetgid | 0o770},
		{0o700, os.ModeSetgid | 0o770},
		{0o777, os.ModeSetgid | 0o777},
		{os.ModeSticky | 0o777, os.ModeSetgid | os.ModeSticky | 0o777},
	}
	for _, tc := range tests {
		t.Run(tc.mode.String(), func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "vol")
			if err := os.Mkdir(dir, 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.Chmod(dir, tc.mode); err != nil {
				t.Fatal(err)
			}
			// The test's own group, which a non-root process may give its files.
			if err := setVolumeGroup(context.Background(), dir, uint32(os.Getgid())); err != nil {
				t.Fatalf("setVolumeGroup() failed: %v", err)
			}
			info, err := os.Stat(dir)
			if err != nil {
				t.Fatal(err)
			}
			if got := info.Mode() & (os.ModePerm | os.ModeSetgid | os.ModeSticky); got != tc.want {
				t.Errorf("mode = %v, want %v", got, tc.want)
			}
		})
	}
}
