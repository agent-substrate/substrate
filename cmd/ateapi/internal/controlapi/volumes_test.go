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

package controlapi

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/testing/protocmp"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/volume"
	storagev1 "k8s.io/api/storage/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8slabels "k8s.io/apimachinery/pkg/labels"
	storagev1listers "k8s.io/client-go/listers/storage/v1"
)

type fakeStorageClassLister struct {
	storageClasses map[string]*storagev1.StorageClass
	getErr         error
}

func (f *fakeStorageClassLister) List(selector k8slabels.Selector) (ret []*storagev1.StorageClass, err error) {
	return nil, nil
}

func (f *fakeStorageClassLister) Get(name string) (*storagev1.StorageClass, error) {
	if f.getErr != nil {
		return nil, f.getErr
	}
	sc, ok := f.storageClasses[name]
	if !ok {
		return nil, k8serrors.NewNotFound(storagev1.Resource("storageclass"), name)
	}
	return sc, nil
}

var _ storagev1listers.StorageClassLister = (*fakeStorageClassLister)(nil)

// fakeExternalVolumeClassGetter serves classes and CSI drivers from maps and
// reports missing names the way ServiceImpl does.
type fakeExternalVolumeClassGetter struct {
	classes      map[string]*ateapi.ExternalVolumeClass
	drivers      map[string]*ateapi.CsiDriver
	getErr       error
	getDriverErr error
}

func (f *fakeExternalVolumeClassGetter) GetExternalVolumeClass(_ context.Context, name string) (*ateapi.ExternalVolumeClass, error) {
	if f.getErr != nil {
		return nil, f.getErr
	}
	class, ok := f.classes[name]
	if !ok {
		return nil, apierror.NotFound("ExternalVolumeClass %s not found", name)
	}
	return class, nil
}

func (f *fakeExternalVolumeClassGetter) GetCSIDriver(_ context.Context, name string) (*ateapi.CsiDriver, error) {
	if f.getDriverErr != nil {
		return nil, f.getDriverErr
	}
	driver, ok := f.drivers[name]
	if !ok {
		return nil, apierror.NotFound("CsiDriver %s not found", name)
	}
	return driver, nil
}

func TestActorVolumesStorageClassErrors(t *testing.T) {
	ctx := context.Background()
	tmpl := &ateapi.ActorTemplate{
		Volumes: []*ateapi.Volume{{
			Name: "data-vol",
			External: &ateapi.ExternalVolumeSource{Template: &ateapi.ExternalVolumeTemplate{
				StorageClassName: "standard",
			}},
		}},
	}
	volumes := []*ateapi.ActorExternalVolumeStatus{{
		Name:       "data-vol",
		VolumeType: "mock-standard",
	}}

	for _, tt := range []struct {
		name     string
		getErr   error
		wantCode codes.Code
	}{
		{
			name:     "missing StorageClass",
			wantCode: codes.FailedPrecondition,
		},
		{
			name:     "StorageClass lookup fails",
			getErr:   errors.New("storage class cache unavailable"),
			wantCode: codes.Internal,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			lister := &fakeStorageClassLister{getErr: tt.getErr}
			t.Run("initial", func(t *testing.T) {
				_, err := initialExternalVolumes(ctx, nil, lister, tmpl)
				if got := apierror.Code(err); got != tt.wantCode {
					t.Fatalf("initialExternalVolumes() code = %v, want %v; error = %v", got, tt.wantCode, err)
				}
				if !strings.Contains(err.Error(), `StorageClass "standard"`) {
					t.Errorf("initialExternalVolumes() error does not name the StorageClass: %v", err)
				}
			})
			t.Run("create", func(t *testing.T) {
				res, err := createActorVolumes(ctx, &mockPluginRegistry{}, nil, lister, "actor-uid-123", tmpl, volumes)
				if got := apierror.Code(err); got != tt.wantCode {
					t.Fatalf("createActorVolumes() code = %v, want %v; error = %v", got, tt.wantCode, err)
				}
				if !strings.Contains(err.Error(), `StorageClass "standard"`) {
					t.Errorf("createActorVolumes() error does not name the StorageClass: %v", err)
				}
				if diff := cmp.Diff(volumes, res, protocmp.Transform()); diff != "" {
					t.Errorf("createActorVolumes() did not preserve pending volumes (-want +got):\n%s", diff)
				}
			})
		})
	}
}

func TestInitialActorVolumes(t *testing.T) {
	tmpl := &ateapi.ActorTemplate{
		Volumes: []*ateapi.Volume{
			{
				Name: "data-vol-1",
				External: &ateapi.ExternalVolumeSource{Template: &ateapi.ExternalVolumeTemplate{
					StorageClassName: "standard",
				}},
			},
			{
				Name: "scratch-vol",
			},
			{
				Name:       "durable-vol",
				DurableDir: &ateapi.DurableDirVolumeSource{},
			},
			{
				Name: "data-vol-2",
				External: &ateapi.ExternalVolumeSource{Template: &ateapi.ExternalVolumeTemplate{
					StorageClassName: "fast",
				}},
			},
		},
	}

	want := []*ateapi.ActorExternalVolumeStatus{
		{
			Name:       "data-vol-1",
			VolumeType: "mock-standard",
		},
		{
			Name:         "data-vol-2",
			VolumeType:   "mock-fast",
			MountOptions: []string{"noatime"},
		},
	}

	scLister := &fakeStorageClassLister{
		storageClasses: map[string]*storagev1.StorageClass{
			"standard": {
				ObjectMeta:  metav1.ObjectMeta{Name: "standard"},
				Provisioner: "mock-standard",
			},
			"fast": {
				ObjectMeta:   metav1.ObjectMeta{Name: "fast"},
				Provisioner:  "mock-fast",
				MountOptions: []string{"noatime"},
			},
		},
	}
	initVols, err := initialExternalVolumes(context.Background(), nil, scLister, tmpl)
	if err != nil {
		t.Fatalf("initialExternalVolumes failed: %v", err)
	}
	if diff := cmp.Diff(want, initVols, protocmp.Transform()); diff != "" {
		t.Errorf("initialExternalVolumes mismatch (-want +got):\n%s", diff)
	}
}

func TestCreateActorVolumes(t *testing.T) {
	ctx := context.Background()

	standardTmpl := &ateapi.ActorTemplate{
		Volumes: []*ateapi.Volume{
			{
				Name: "data-vol",
				External: &ateapi.ExternalVolumeSource{Template: &ateapi.ExternalVolumeTemplate{
					StorageClassName: "standard",
				}},
			},
		},
	}

	multiVolTmpl := &ateapi.ActorTemplate{
		Volumes: []*ateapi.Volume{
			{
				Name: "vol1",
				External: &ateapi.ExternalVolumeSource{Template: &ateapi.ExternalVolumeTemplate{
					StorageClassName: "standard",
				}},
			},
			{
				Name: "vol2",
				External: &ateapi.ExternalVolumeSource{Template: &ateapi.ExternalVolumeTemplate{
					StorageClassName: "standard",
				}},
			},
			{
				Name: "vol3",
				External: &ateapi.ExternalVolumeSource{Template: &ateapi.ExternalVolumeTemplate{
					StorageClassName: "standard",
				}},
			},
		},
	}

	tests := []struct {
		name           string
		tmpl           *ateapi.ActorTemplate
		inputVolumes   []*ateapi.ActorExternalVolumeStatus
		storageClasses map[string]*storagev1.StorageClass
		wantErr        bool
		wantRes        []*ateapi.ActorExternalVolumeStatus
	}{
		{
			name: "partial failure returns error and preserves succeeded, failed, and remaining volumes",
			tmpl: multiVolTmpl,
			inputVolumes: []*ateapi.ActorExternalVolumeStatus{
				{Name: "vol1", VolumeType: "mock-standard"},
				// Its type differs from its StorageClass's provisioner, so creating it fails.
				{Name: "vol2", VolumeType: "mock-fast"},
				{Name: "vol3", VolumeType: "mock-standard"},
			},
			wantErr: true,
			wantRes: []*ateapi.ActorExternalVolumeStatus{
				{
					Name:            "vol1",
					StorageVolumeId: "mock-vol-substrate-actor-uid-123-vol1",
					VolumeType:      "mock-standard",
				},
				{Name: "vol2", VolumeType: "mock-fast"},
				{Name: "vol3", VolumeType: "mock-standard"},
			},
		},
		{
			name: "volume with a storage volume id is not created again",
			tmpl: standardTmpl,
			inputVolumes: []*ateapi.ActorExternalVolumeStatus{
				{
					Name:            "data-vol",
					StorageVolumeId: "existing-vol-id",
				},
			},
			wantErr: false,
			wantRes: []*ateapi.ActorExternalVolumeStatus{
				{
					Name:            "data-vol",
					StorageVolumeId: "existing-vol-id",
				},
			},
		},
		{
			name: "volume not found in template returns error",
			tmpl: &ateapi.ActorTemplate{},
			inputVolumes: []*ateapi.ActorExternalVolumeStatus{
				{Name: "missing-vol"},
			},
			wantErr: true,
			wantRes: []*ateapi.ActorExternalVolumeStatus{
				{Name: "missing-vol"},
			},
		},
		{
			name: "storage class parameters and mount options are propagated",
			tmpl: standardTmpl,
			inputVolumes: []*ateapi.ActorExternalVolumeStatus{
				{
					Name:       "data-vol",
					VolumeType: "mock-standard",
				},
			},
			storageClasses: map[string]*storagev1.StorageClass{
				"standard": {
					ObjectMeta:  metav1.ObjectMeta{Name: "standard"},
					Provisioner: "mock-standard",
					Parameters: map[string]string{
						"type":                      "pd-ssd",
						"csi.storage.k8s.io/fstype": "ext4",
					},
					MountOptions: []string{"rw", "noatime"},
				},
			},
			wantErr: false,
			wantRes: []*ateapi.ActorExternalVolumeStatus{
				{
					Name:            "data-vol",
					StorageVolumeId: "mock-vol-substrate-actor-uid-123-data-vol",
					VolumeType:      "mock-standard",
					VolumeContext: map[string]string{
						"type":                      "pd-ssd",
						"csi.storage.k8s.io/fstype": "ext4",
					},
					MountOptions: []string{"rw", "noatime"},
				},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			plugin := volume.NewMockVolumePlugin()
			registry := &mockPluginRegistry{
				plugins: map[string]volume.VolumePluginControlPlane{
					"mock-standard": plugin,
					"mock-fast":     plugin,
				},
			}
			scs := tt.storageClasses
			if scs == nil {
				scs = map[string]*storagev1.StorageClass{
					"standard": {
						ObjectMeta:  metav1.ObjectMeta{Name: "standard"},
						Provisioner: "mock-standard",
					},
					"fast": {
						ObjectMeta:  metav1.ObjectMeta{Name: "fast"},
						Provisioner: "mock-fast",
					},
				}
			}
			scLister := &fakeStorageClassLister{storageClasses: scs}
			res, err := createActorVolumes(ctx, registry, nil, scLister, "actor-uid-123", tt.tmpl, tt.inputVolumes)
			if (err != nil) != tt.wantErr {
				t.Errorf("createActorVolumes() error = %v, wantErr %v", err, tt.wantErr)
			}
			if diff := cmp.Diff(tt.wantRes, res, protocmp.Transform()); diff != "" {
				t.Errorf("createActorVolumes() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestResolveExternalVolumeClass(t *testing.T) {
	ref := &ateapi.ObjectRef{Name: "gold"}
	for _, tt := range []struct {
		name             string
		getter           *fakeExternalVolumeClassGetter
		wantCode         codes.Code
		wantDriver       string
		wantParams       map[string]string
		wantMountOptions []string
	}{{
		name: "found",
		getter: &fakeExternalVolumeClassGetter{
			classes: map[string]*ateapi.ExternalVolumeClass{
				"gold": {
					Csi: &ateapi.CsiExternalVolumeClass{
						CsiDriver:    &ateapi.ObjectRef{Name: "csi-standard"},
						Parameters:   map[string]string{"tier": "gold"},
						MountOptions: []string{"nfsvers=4.1", "noatime"},
					},
				},
			},
			drivers: map[string]*ateapi.CsiDriver{
				"csi-standard": {DriverName: "mock-standard"},
			},
		},
		wantCode:         codes.OK,
		wantDriver:       "mock-standard",
		wantParams:       map[string]string{"tier": "gold"},
		wantMountOptions: []string{"nfsvers=4.1", "noatime"},
	}, {
		name: "missing driver",
		getter: &fakeExternalVolumeClassGetter{
			classes: map[string]*ateapi.ExternalVolumeClass{
				"gold": {
					Csi: &ateapi.CsiExternalVolumeClass{
						CsiDriver: &ateapi.ObjectRef{Name: "csi-standard"},
					},
				},
			},
		},
		wantCode: codes.FailedPrecondition,
	}, {
		name: "driver lookup fails",
		getter: &fakeExternalVolumeClassGetter{
			classes: map[string]*ateapi.ExternalVolumeClass{
				"gold": {
					Csi: &ateapi.CsiExternalVolumeClass{
						CsiDriver: &ateapi.ObjectRef{Name: "csi-standard"},
					},
				},
			},
			getDriverErr: errors.New("database unavailable"),
		},
		wantCode: codes.Internal,
	}, {
		name:     "missing",
		getter:   &fakeExternalVolumeClassGetter{},
		wantCode: codes.FailedPrecondition,
	}, {
		name:     "missing from store",
		getter:   &fakeExternalVolumeClassGetter{getErr: store.ErrNotFound},
		wantCode: codes.FailedPrecondition,
	}, {
		name:     "lookup fails",
		getter:   &fakeExternalVolumeClassGetter{getErr: errors.New("database unavailable")},
		wantCode: codes.Internal,
	}} {
		t.Run(tt.name, func(t *testing.T) {
			driver, params, mountOptions, err := resolveExternalVolumeClass(context.Background(), tt.getter, ref)
			if got := apierror.Code(err); got != tt.wantCode {
				t.Fatalf("resolveExternalVolumeClass() code = %v, want %v; error = %v", got, tt.wantCode, err)
			}
			if err != nil {
				if !strings.Contains(err.Error(), `ExternalVolumeClass "gold"`) {
					t.Errorf("resolveExternalVolumeClass() error does not name the class: %v", err)
				}
				return
			}
			if driver != tt.wantDriver {
				t.Errorf("resolveExternalVolumeClass() driver = %q, want %q", driver, tt.wantDriver)
			}
			if diff := cmp.Diff(tt.wantParams, params); diff != "" {
				t.Errorf("resolveExternalVolumeClass() params mismatch (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(tt.wantMountOptions, mountOptions); diff != "" {
				t.Errorf("resolveExternalVolumeClass() mountOptions mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestActorVolumesFromExternalVolumeClass(t *testing.T) {
	ctx := context.Background()
	tmpl := &ateapi.ActorTemplate{
		Volumes: []*ateapi.Volume{{
			Name: "data-vol",
			External: &ateapi.ExternalVolumeSource{Template: &ateapi.ExternalVolumeTemplate{
				ExternalVolumeClass: &ateapi.ObjectRef{Name: "gold"},
				CapacityBytes:       1 << 30,
			}},
		}},
	}
	classes := &fakeExternalVolumeClassGetter{
		classes: map[string]*ateapi.ExternalVolumeClass{
			"gold": {
				Csi: &ateapi.CsiExternalVolumeClass{
					CsiDriver:    &ateapi.ObjectRef{Name: "csi-standard"},
					Parameters:   map[string]string{"tier": "gold"},
					MountOptions: []string{"nfsvers=4.1"},
				},
			},
		},
		drivers: map[string]*ateapi.CsiDriver{
			"csi-standard": {DriverName: "mock-standard"},
		},
	}
	plugin := &trackingVolumePlugin{VolumePluginControlPlane: volume.NewMockVolumePlugin()}
	registry := &mockPluginRegistry{plugins: map[string]volume.VolumePluginControlPlane{
		"mock-standard": plugin,
	}}

	t.Run("initial volume takes the class driver and mount options", func(t *testing.T) {
		got, err := initialExternalVolumes(ctx, classes, nil, tmpl)
		if err != nil {
			t.Fatalf("initialExternalVolumes() failed: %v", err)
		}
		want := []*ateapi.ActorExternalVolumeStatus{{
			Name:         "data-vol",
			VolumeType:   "mock-standard",
			MountOptions: []string{"nfsvers=4.1"},
		}}
		if diff := cmp.Diff(want, got, protocmp.Transform()); diff != "" {
			t.Errorf("initialExternalVolumes() mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("create passes the class parameters and mount options", func(t *testing.T) {
		input := []*ateapi.ActorExternalVolumeStatus{{Name: "data-vol", VolumeType: "mock-standard"}}
		got, err := createActorVolumes(ctx, registry, classes, nil, "actor-uid-123", tmpl, input)
		if err != nil {
			t.Fatalf("createActorVolumes() failed: %v", err)
		}
		want := []*ateapi.ActorExternalVolumeStatus{{
			Name:            "data-vol",
			StorageVolumeId: "mock-vol-substrate-actor-uid-123-data-vol",
			VolumeType:      "mock-standard",
			VolumeContext:   map[string]string{"tier": "gold"},
			MountOptions:    []string{"nfsvers=4.1"},
		}}
		if diff := cmp.Diff(want, got, protocmp.Transform()); diff != "" {
			t.Errorf("createActorVolumes() mismatch (-want +got):\n%s", diff)
		}
		if len(plugin.createdReqs) != 1 {
			t.Fatalf("CreateVolume called %d times, want 1", len(plugin.createdReqs))
		}
		if diff := cmp.Diff([]string{"nfsvers=4.1"}, plugin.createdReqs[0].MountOptions); diff != "" {
			t.Errorf("CreateVolume MountOptions mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("create rejects a volume whose type differs from the class driver", func(t *testing.T) {
		input := []*ateapi.ActorExternalVolumeStatus{{Name: "data-vol", VolumeType: "mock-fast"}}
		got, err := createActorVolumes(ctx, registry, classes, nil, "actor-uid-123", tmpl, input)
		if code := apierror.Code(err); code != codes.FailedPrecondition {
			t.Fatalf("createActorVolumes() code = %v, want %v; error = %v", code, codes.FailedPrecondition, err)
		}
		if !strings.Contains(err.Error(), `from ExternalVolumeClass "gold"`) {
			t.Errorf("createActorVolumes() error does not name the class: %v", err)
		}
		if diff := cmp.Diff(input, got, protocmp.Transform()); diff != "" {
			t.Errorf("createActorVolumes() did not preserve pending volumes (-want +got):\n%s", diff)
		}
	})

	t.Run("missing class is a failed precondition", func(t *testing.T) {
		missing := &fakeExternalVolumeClassGetter{}
		if _, err := initialExternalVolumes(ctx, missing, nil, tmpl); apierror.Code(err) != codes.FailedPrecondition {
			t.Errorf("initialExternalVolumes() error = %v, want FailedPrecondition", err)
		}
		input := []*ateapi.ActorExternalVolumeStatus{{Name: "data-vol", VolumeType: "mock-standard"}}
		got, err := createActorVolumes(ctx, registry, missing, nil, "actor-uid-123", tmpl, input)
		if code := apierror.Code(err); code != codes.FailedPrecondition {
			t.Fatalf("createActorVolumes() code = %v, want %v; error = %v", code, codes.FailedPrecondition, err)
		}
		if diff := cmp.Diff(input, got, protocmp.Transform()); diff != "" {
			t.Errorf("createActorVolumes() did not preserve pending volumes (-want +got):\n%s", diff)
		}
	})

	t.Run("template with no class is a failed precondition", func(t *testing.T) {
		noClass := &ateapi.ActorTemplate{Volumes: []*ateapi.Volume{{
			Name:     "data-vol",
			External: &ateapi.ExternalVolumeSource{Template: &ateapi.ExternalVolumeTemplate{CapacityBytes: 1 << 30}},
		}}}
		if _, err := initialExternalVolumes(ctx, classes, nil, noClass); apierror.Code(err) != codes.FailedPrecondition {
			t.Errorf("initialExternalVolumes() error = %v, want FailedPrecondition", err)
		}
	})
}

// emptyIDVolumePlugin provisions volumes without returning an ID.
type emptyIDVolumePlugin struct {
	volume.VolumePluginControlPlane
}

func (emptyIDVolumePlugin) CreateVolume(context.Context, volume.CreateVolumeRequest) (volume.CreateVolumeResponse, error) {
	return volume.CreateVolumeResponse{}, nil
}

func TestCreateActorVolumesRejectsEmptyPluginID(t *testing.T) {
	tmpl := &ateapi.ActorTemplate{
		Volumes: []*ateapi.Volume{{
			Name:     "data-vol",
			External: &ateapi.ExternalVolumeSource{Template: &ateapi.ExternalVolumeTemplate{StorageClassName: "standard"}},
		}},
	}
	registry := &mockPluginRegistry{
		plugins: map[string]volume.VolumePluginControlPlane{"mock-standard": emptyIDVolumePlugin{}},
	}
	scLister := &fakeStorageClassLister{storageClasses: map[string]*storagev1.StorageClass{
		"standard": {ObjectMeta: metav1.ObjectMeta{Name: "standard"}, Provisioner: "mock-standard"},
	}}
	input := []*ateapi.ActorExternalVolumeStatus{{Name: "data-vol", VolumeType: "mock-standard"}}

	res, err := createActorVolumes(context.Background(), registry, nil, scLister, "actor-uid-123", tmpl, input)
	if got := apierror.Code(err); got != codes.Internal {
		t.Fatalf("createActorVolumes() code = %v, want %v; error = %v", got, codes.Internal, err)
	}
	// The volume stays unprovisioned, so a retry creates it again.
	if diff := cmp.Diff(input, res, protocmp.Transform()); diff != "" {
		t.Errorf("createActorVolumes() mismatch (-want +got):\n%s", diff)
	}
}

type trackingVolumePlugin struct {
	volume.VolumePluginControlPlane
	createdReqs []volume.CreateVolumeRequest
	deletedIDs  []string
}

func (t *trackingVolumePlugin) CreateVolume(ctx context.Context, req volume.CreateVolumeRequest) (volume.CreateVolumeResponse, error) {
	t.createdReqs = append(t.createdReqs, req)
	return t.VolumePluginControlPlane.CreateVolume(ctx, req)
}

func (t *trackingVolumePlugin) DeleteVolume(ctx context.Context, volumeID string) error {
	t.deletedIDs = append(t.deletedIDs, volumeID)
	return nil
}

func TestDeleteActorVolumes(t *testing.T) {
	ctx := context.Background()

	tests := []struct {
		name        string
		actorUID    string
		volumes     []*ateapi.ActorExternalVolumeStatus
		wantDeleted []string
		wantErr     bool
	}{
		{
			name:     "uses storage volume ID when present",
			actorUID: "uid-abc",
			volumes: []*ateapi.ActorExternalVolumeStatus{
				{Name: "vol1", StorageVolumeId: "storage-vol-123", VolumeType: "mock"},
			},
			wantDeleted: []string{"storage-vol-123"},
			wantErr:     false,
		},
		{
			name:     "falls back to actorVolumeID when storage volume ID is empty",
			actorUID: "uid-abc",
			volumes: []*ateapi.ActorExternalVolumeStatus{
				{Name: "vol1", StorageVolumeId: "", VolumeType: "mock"},
			},
			wantDeleted: []string{"substrate-uid-abc-vol1"},
			wantErr:     false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			plugin := &trackingVolumePlugin{}
			registry := &mockPluginRegistry{
				plugins: map[string]volume.VolumePluginControlPlane{
					"mock": plugin,
				},
			}
			err := deleteActorVolumes(ctx, registry, tt.actorUID, tt.volumes)
			if (err != nil) != tt.wantErr {
				t.Fatalf("deleteActorVolumes() error = %v, wantErr %v", err, tt.wantErr)
			}

			if diff := cmp.Diff(tt.wantDeleted, plugin.deletedIDs); diff != "" {
				t.Errorf("deletedIDs mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

type mockPluginRegistry struct {
	plugins map[string]volume.VolumePluginControlPlane
}

func (m *mockPluginRegistry) GetPlugin(ctx context.Context, name string) (volume.VolumePluginControlPlane, error) {
	p, ok := m.plugins[name]
	if !ok {
		return nil, fmt.Errorf("plugin %q not found in mock registry", name)
	}
	return p, nil
}

type detachCall struct {
	VolumeID string
	Node     string
}

type mockDetachVolumePlugin struct {
	volume.VolumePluginControlPlane
	detachCalls []detachCall
	detachErrs  map[string]error
}

func (m *mockDetachVolumePlugin) DetachVolume(ctx context.Context, volumeID, node string) error {
	m.detachCalls = append(m.detachCalls, detachCall{VolumeID: volumeID, Node: node})
	if m.detachErrs != nil {
		if err, ok := m.detachErrs[volumeID]; ok {
			return err
		}
	}
	return nil
}

func TestDetachActorVolumes(t *testing.T) {
	ctx := context.Background()

	tests := []struct {
		name            string
		actor           *ateapi.Actor
		template        *ateapi.ActorTemplate
		plugin          *mockDetachVolumePlugin
		pluginRegistry  *mockPluginRegistry
		wantDetachCalls []detachCall
		wantErr         bool
		wantErrContains string
	}{
		{
			name: "success with multiple mounted volumes",
			actor: &ateapi.Actor{
				Metadata: &ateapi.ResourceMetadata{Name: "actor-1", Atespace: "default"},
				Status: &ateapi.ActorStatus{
					AssignedNode: "node-1",
					ExternalVolumes: &ateapi.ExternalVolumes{Volumes: []*ateapi.ActorExternalVolumeStatus{
						{Name: "vol1", StorageVolumeId: "storage-vol-1", VolumeType: "mock"},
						{Name: "vol2", StorageVolumeId: "storage-vol-2", VolumeType: "mock"},
					}},
				},
			},
			template: &ateapi.ActorTemplate{
				Volumes: []*ateapi.Volume{
					{Name: "vol1"},
					{Name: "vol2"},
				},
				Containers: []*ateapi.Container{
					{
						VolumeMounts: []*ateapi.VolumeMount{
							{Name: "vol1"},
							{Name: "vol2"},
						},
					},
				},
			},
			wantDetachCalls: []detachCall{
				{VolumeID: "storage-vol-1", Node: "node-1"},
				{VolumeID: "storage-vol-2", Node: "node-1"},
			},
		},
		{
			name: "skips unmounted volume in template",
			actor: &ateapi.Actor{
				Metadata: &ateapi.ResourceMetadata{Name: "actor-1", Atespace: "default"},
				Status: &ateapi.ActorStatus{
					AssignedNode: "node-1",
					ExternalVolumes: &ateapi.ExternalVolumes{Volumes: []*ateapi.ActorExternalVolumeStatus{
						{Name: "mounted-vol", StorageVolumeId: "storage-vol-mounted", VolumeType: "mock"},
						{Name: "unmounted-vol", StorageVolumeId: "storage-vol-unmounted", VolumeType: "mock"},
					}},
				},
			},
			template: &ateapi.ActorTemplate{
				Volumes: []*ateapi.Volume{
					{Name: "mounted-vol"},
					{Name: "unmounted-vol"},
				},
				Containers: []*ateapi.Container{
					{
						VolumeMounts: []*ateapi.VolumeMount{
							{Name: "mounted-vol"},
						},
					},
				},
			},
			wantDetachCalls: []detachCall{
				{VolumeID: "storage-vol-mounted", Node: "node-1"},
			},
		},
		{
			name: "skips volume with empty StorageVolumeId",
			actor: &ateapi.Actor{
				Metadata: &ateapi.ResourceMetadata{Name: "actor-1", Atespace: "default"},
				Status: &ateapi.ActorStatus{
					AssignedNode: "node-1",
					ExternalVolumes: &ateapi.ExternalVolumes{Volumes: []*ateapi.ActorExternalVolumeStatus{
						{Name: "vol1", StorageVolumeId: "", VolumeType: "mock"},
						{Name: "vol2", StorageVolumeId: "storage-vol-2", VolumeType: "mock"},
					}},
				},
			},
			template: &ateapi.ActorTemplate{
				Volumes: []*ateapi.Volume{
					{Name: "vol1"},
					{Name: "vol2"},
				},
				Containers: []*ateapi.Container{
					{
						VolumeMounts: []*ateapi.VolumeMount{
							{Name: "vol1"},
							{Name: "vol2"},
						},
					},
				},
			},
			wantDetachCalls: []detachCall{
				{VolumeID: "storage-vol-2", Node: "node-1"},
			},
		},
		{
			name: "nil template falls back to detaching all actor volumes",
			actor: &ateapi.Actor{
				Metadata: &ateapi.ResourceMetadata{Name: "actor-1", Atespace: "default"},
				Status: &ateapi.ActorStatus{
					AssignedNode: "node-1",
					ExternalVolumes: &ateapi.ExternalVolumes{Volumes: []*ateapi.ActorExternalVolumeStatus{
						{Name: "vol1", StorageVolumeId: "storage-vol-1", VolumeType: "mock"},
						{Name: "vol2", StorageVolumeId: "storage-vol-2", VolumeType: "mock"},
					}},
				},
			},
			template: nil,
			wantDetachCalls: []detachCall{
				{VolumeID: "storage-vol-1", Node: "node-1"},
				{VolumeID: "storage-vol-2", Node: "node-1"},
			},
		},
		{
			name: "codes.NotFound from plugin is treated as already detached",
			actor: &ateapi.Actor{
				Metadata: &ateapi.ResourceMetadata{Name: "actor-1", Atespace: "default"},
				Status: &ateapi.ActorStatus{
					AssignedNode: "node-1",
					ExternalVolumes: &ateapi.ExternalVolumes{Volumes: []*ateapi.ActorExternalVolumeStatus{
						{Name: "vol1", StorageVolumeId: "storage-vol-1", VolumeType: "mock"},
					}},
				},
			},
			plugin: &mockDetachVolumePlugin{
				detachErrs: map[string]error{
					"storage-vol-1": status.Error(codes.NotFound, "volume not found"),
				},
			},
			wantDetachCalls: []detachCall{
				{VolumeID: "storage-vol-1", Node: "node-1"},
			},
			wantErr: false,
		},
		{
			name: "partial failure attempts all volumes and joins errors",
			actor: &ateapi.Actor{
				Metadata: &ateapi.ResourceMetadata{Name: "actor-1", Atespace: "default"},
				Status: &ateapi.ActorStatus{
					AssignedNode: "node-1",
					ExternalVolumes: &ateapi.ExternalVolumes{Volumes: []*ateapi.ActorExternalVolumeStatus{
						{Name: "vol1", StorageVolumeId: "storage-vol-1", VolumeType: "mock"},
						{Name: "vol2", StorageVolumeId: "storage-vol-2", VolumeType: "mock"},
					}},
				},
			},
			plugin: &mockDetachVolumePlugin{
				detachErrs: map[string]error{
					"storage-vol-1": status.Error(codes.Internal, "disk detach failed"),
				},
			},
			wantDetachCalls: []detachCall{
				{VolumeID: "storage-vol-1", Node: "node-1"},
				{VolumeID: "storage-vol-2", Node: "node-1"},
			},
			wantErr:         true,
			wantErrContains: "failed to detach volume \"storage-vol-1\"",
		},
		{
			name: "unknown plugin returns error",
			actor: &ateapi.Actor{
				Metadata: &ateapi.ResourceMetadata{Name: "actor-1", Atespace: "default"},
				Status: &ateapi.ActorStatus{
					AssignedNode: "node-1",
					ExternalVolumes: &ateapi.ExternalVolumes{Volumes: []*ateapi.ActorExternalVolumeStatus{
						{Name: "vol1", StorageVolumeId: "storage-vol-1", VolumeType: "unknown-plugin"},
					}},
				},
			},
			wantErr:         true,
			wantErrContains: "failed to get volume plugin for \"unknown-plugin\"",
		},
		{
			name: "no assigned node skips detach",
			actor: &ateapi.Actor{
				Metadata: &ateapi.ResourceMetadata{Name: "actor-1", Atespace: "default"},
				Status: &ateapi.ActorStatus{
					AssignedNode: "",
					ExternalVolumes: &ateapi.ExternalVolumes{Volumes: []*ateapi.ActorExternalVolumeStatus{
						{Name: "vol1", StorageVolumeId: "storage-vol-1", VolumeType: "mock"},
					}},
				},
			},
			wantDetachCalls: nil,
			wantErr:         false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			plugin := tt.plugin
			if plugin == nil {
				plugin = &mockDetachVolumePlugin{}
			}
			registry := tt.pluginRegistry
			if registry == nil {
				registry = &mockPluginRegistry{
					plugins: map[string]volume.VolumePluginControlPlane{
						"mock": plugin,
					},
				}
			}

			err := detachActorVolumes(ctx, registry, tt.actor, tt.template, "test")
			if (err != nil) != tt.wantErr {
				t.Fatalf("detachActorVolumes() error = %v, wantErr %v", err, tt.wantErr)
			}
			if tt.wantErrContains != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErrContains) {
					t.Fatalf("detachActorVolumes() error = %v, want error containing %q", err, tt.wantErrContains)
				}
			}
			if diff := cmp.Diff(tt.wantDetachCalls, plugin.detachCalls); diff != "" {
				t.Errorf("detachCalls mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
