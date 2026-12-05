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
	"github.com/google/go-cmp/cmp/cmpopts"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/testing/protocmp"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/resources"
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

// volumeTestActor is the actor the volume tests provision for, in the
// atespace newTestPersistence creates.
func volumeTestActor() *ateapi.Actor {
	return &ateapi.Actor{Metadata: &ateapi.ResourceMetadata{Atespace: "team-a", Name: "actor-1", Uid: "actor-uid-123"}}
}

// externalVolumeRecord is the ExternalVolume in team-a that records a CSI volume.
func externalVolumeRecord(name, driver, volumeID string, volumeContext map[string]string) *ateapi.ExternalVolume {
	return &ateapi.ExternalVolume{
		Metadata: &ateapi.ResourceMetadata{Atespace: "team-a", Name: name},
		Status:   &ateapi.ExternalVolumeStatus{Csi: &ateapi.CsiVolumeStatus{VolumeId: volumeID, DriverName: driver, VolumeContext: volumeContext}},
	}
}

// provisionedVolume is an actor volume whose ExternalVolume records a CSI
// volume.
func provisionedVolume(name, driver, volumeID string) actorVolume {
	return actorVolume{name: name, csi: &ateapi.CsiVolumeStatus{VolumeId: volumeID, DriverName: driver}}
}

// bareRecord is an ExternalVolume in team-a that records no CSI volume yet.
func bareRecord(name string) *ateapi.ExternalVolume {
	return &ateapi.ExternalVolume{Metadata: &ateapi.ResourceMetadata{Atespace: "team-a", Name: name}}
}

// managedRecord is the ExternalVolume that recordActorVolumes creates for
// actor: managed, owned by the actor, with csi as its CSI volume. csi is nil
// until the volume is provisioned.
func managedRecord(actor *ateapi.Actor, name string, csi *ateapi.CsiVolumeStatus) *ateapi.ExternalVolume {
	return &ateapi.ExternalVolume{
		Metadata: &ateapi.ResourceMetadata{Atespace: "team-a", Name: name},
		Status: &ateapi.ExternalVolumeStatus{
			Csi:            csi,
			ManagementMode: ateapi.ExternalVolumeManagementMode_EXTERNAL_VOLUME_MANAGEMENT_MODE_MANAGED,
			OwnerActor:     &ateapi.ObjectRef{Atespace: actor.GetMetadata().GetAtespace(), Name: actor.GetMetadata().GetName()},
			OwnerActorUid:  actor.GetMetadata().GetUid(),
		},
	}
}

// recordedVolume is the actor's status entry for the template volume name,
// referencing the ExternalVolume the server derives for it.
func recordedVolume(actor *ateapi.Actor, name string) *ateapi.ActorExternalVolume {
	return &ateapi.ActorExternalVolume{Name: name, ExternalVolume: provisionedExternalVolumeRef(actor, name).ToObjectRef()}
}

// volumeTestActorWith is volumeTestActor with the given external volumes.
func volumeTestActorWith(volumes ...*ateapi.ActorExternalVolume) *ateapi.Actor {
	actor := volumeTestActor()
	actor.Status = &ateapi.ActorStatus{ExternalVolumes: volumes}
	return actor
}

var (
	cmpActorVolumes    = cmp.AllowUnexported(actorVolume{})
	ignoreStoredFields = protocmp.IgnoreFields(&ateapi.ResourceMetadata{}, "uid", "version", "create_time", "update_time")
	sortRecordsByName  = cmpopts.SortSlices(func(a, b *ateapi.ExternalVolume) bool {
		return a.GetMetadata().GetName() < b.GetMetadata().GetName()
	})
)

// storedRecords lists the ExternalVolumes in team-a.
func storedRecords(t *testing.T, ctx context.Context, persistence store.Interface) []*ateapi.ExternalVolume {
	t.Helper()
	records, err := persistence.ListExternalVolumes(ctx, "team-a", store.ListOptions{})
	if err != nil {
		t.Fatalf("ListExternalVolumes failed: %v", err)
	}
	return records.Items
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
	actor := volumeTestActorWith(recordedVolume(volumeTestActor(), "data-vol"))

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
			t.Run("provision", func(t *testing.T) {
				persistence := newTestPersistence(t)
				if _, err := persistence.CreateExternalVolume(ctx, bareRecord(actor.GetStatus().GetExternalVolumes()[0].GetExternalVolume().GetName())); err != nil {
					t.Fatalf("CreateExternalVolume failed: %v", err)
				}
				_, err := provisionActorVolumes(ctx, &mockPluginRegistry{}, nil, lister, persistence, actor, tmpl)
				if got := apierror.Code(err); got != tt.wantCode {
					t.Fatalf("provisionActorVolumes() code = %v, want %v; error = %v", got, tt.wantCode, err)
				}
				if !strings.Contains(err.Error(), `StorageClass "standard"`) {
					t.Errorf("provisionActorVolumes() error does not name the StorageClass: %v", err)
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

	want := []*ateapi.ActorExternalVolume{{Name: "data-vol-1"}, {Name: "data-vol-2"}}

	scLister := &fakeStorageClassLister{
		storageClasses: map[string]*storagev1.StorageClass{
			"standard": {
				ObjectMeta:  metav1.ObjectMeta{Name: "standard"},
				Provisioner: "mock-standard",
			},
			"fast": {
				ObjectMeta:  metav1.ObjectMeta{Name: "fast"},
				Provisioner: "mock-fast",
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

func TestRecordActorVolumes(t *testing.T) {
	ctx := context.Background()
	base := volumeTestActor()
	dataRecord := provisionedExternalVolumeName(base.GetMetadata().GetUid(), "data-vol")
	kept := &ateapi.ActorExternalVolume{Name: "logs-vol", ExternalVolume: &ateapi.ObjectRef{Atespace: "team-a", Name: "kept"}}

	tests := []struct {
		name    string
		volumes []*ateapi.ActorExternalVolume
		// existing is a record in the store beforehand.
		existing *ateapi.ExternalVolume
		// store fails the calls whose error is set.
		store    failingExternalVolumeStore
		wantCode codes.Code
		wantRes  []*ateapi.ActorExternalVolume
		// wantRecords are the ExternalVolumes expected in the store afterwards.
		wantRecords []*ateapi.ExternalVolume
	}{
		{
			name:        "volume without a record gets one and references it",
			volumes:     []*ateapi.ActorExternalVolume{{Name: "data-vol"}},
			wantRes:     []*ateapi.ActorExternalVolume{recordedVolume(base, "data-vol")},
			wantRecords: []*ateapi.ExternalVolume{managedRecord(base, dataRecord, nil)},
		},
		{
			name:        "volume that references a record is left alone",
			volumes:     []*ateapi.ActorExternalVolume{kept, {Name: "data-vol"}},
			wantRes:     []*ateapi.ActorExternalVolume{kept, recordedVolume(base, "data-vol")},
			wantRecords: []*ateapi.ExternalVolume{managedRecord(base, dataRecord, nil)},
		},
		{
			// A crash between the record's write and the actor's leaves the
			// record behind; the retry reuses it.
			name:        "record left by an earlier attempt is reused",
			volumes:     []*ateapi.ActorExternalVolume{{Name: "data-vol"}},
			existing:    bareRecord(dataRecord),
			wantRes:     []*ateapi.ActorExternalVolume{recordedVolume(base, "data-vol")},
			wantRecords: []*ateapi.ExternalVolume{bareRecord(dataRecord)},
		},
		{
			// The actor references its record before the volume is
			// provisioned, so a record with a CSI volume is not one it left.
			name:        "record that already holds a volume is not reused",
			volumes:     []*ateapi.ActorExternalVolume{{Name: "data-vol"}},
			existing:    externalVolumeRecord(dataRecord, "mock-standard", "disk-data", nil),
			wantCode:    codes.FailedPrecondition,
			wantRecords: []*ateapi.ExternalVolume{externalVolumeRecord(dataRecord, "mock-standard", "disk-data", nil)},
		},
		{
			name:        "read of the existing record fails",
			volumes:     []*ateapi.ActorExternalVolume{{Name: "data-vol"}},
			existing:    bareRecord(dataRecord),
			store:       failingExternalVolumeStore{getErr: errors.New("connection reset")},
			wantCode:    codes.Internal,
			wantRecords: []*ateapi.ExternalVolume{bareRecord(dataRecord)},
		},
		{
			name:     "create fails",
			volumes:  []*ateapi.ActorExternalVolume{{Name: "data-vol"}},
			store:    failingExternalVolumeStore{createErr: errors.New("connection reset")},
			wantCode: codes.Internal,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			persistence := newTestPersistence(t)
			if tt.existing != nil {
				if _, err := persistence.CreateExternalVolume(ctx, tt.existing); err != nil {
					t.Fatalf("CreateExternalVolume failed: %v", err)
				}
			}
			tt.store.externalVolumeStore = persistence
			res, err := recordActorVolumes(ctx, &tt.store, volumeTestActorWith(tt.volumes...))
			if got := apierror.Code(err); got != tt.wantCode {
				t.Errorf("recordActorVolumes() code = %v, want %v; error = %v", got, tt.wantCode, err)
			}
			if diff := cmp.Diff(tt.wantRes, res, protocmp.Transform()); diff != "" {
				t.Errorf("recordActorVolumes() mismatch (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(tt.wantRecords, storedRecords(t, ctx, persistence), protocmp.Transform(), ignoreStoredFields); diff != "" {
				t.Errorf("ExternalVolumes after recordActorVolumes() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

// createCountingMockPlugin provisions like the mock plugin and counts the
// calls.
type createCountingMockPlugin struct {
	volume.VolumePluginControlPlane
	creates int
}

func (p *createCountingMockPlugin) CreateVolume(ctx context.Context, req volume.CreateVolumeRequest) (volume.CreateVolumeResponse, error) {
	p.creates++
	return p.VolumePluginControlPlane.CreateVolume(ctx, req)
}

func TestProvisionActorVolumes(t *testing.T) {
	ctx := context.Background()
	base := volumeTestActor()
	tmpl := &ateapi.ActorTemplate{
		Volumes: []*ateapi.Volume{
			{Name: "data-vol", External: &ateapi.ExternalVolumeSource{Template: &ateapi.ExternalVolumeTemplate{StorageClassName: "standard"}}},
			{Name: "logs-vol", External: &ateapi.ExternalVolumeSource{Template: &ateapi.ExternalVolumeTemplate{StorageClassName: "fast"}}},
		},
	}
	dataRecord := provisionedExternalVolumeName(base.GetMetadata().GetUid(), "data-vol")
	logsRecord := provisionedExternalVolumeName(base.GetMetadata().GetUid(), "logs-vol")
	longProvisioner := strings.Repeat("x", 64) + ".csi.example.com"
	const dataVolumeID = "mock-vol-substrate-actor-uid-123-data-vol"
	parameters := map[string]string{"type": "pd-ssd", "csi.storage.k8s.io/fstype": "ext4"}

	tests := []struct {
		name string
		// volumes are the template volumes the actor has, each referencing
		// its record.
		volumes []string
		// records are the ExternalVolumes in the store beforehand.
		records []*ateapi.ExternalVolume
		// provisioner is the provisioner of the "standard" StorageClass.
		provisioner string
		parameters  map[string]string
		plugin      volume.VolumePluginControlPlane
		// store fails the calls whose error is set.
		store       failingExternalVolumeStore
		wantCode    codes.Code
		wantRes     []actorVolume
		wantCreates int
		// wantRecords are the ExternalVolumes expected in the store afterwards.
		wantRecords []*ateapi.ExternalVolume
	}{
		{
			name:        "volume is provisioned and recorded with the driver's volume context",
			volumes:     []string{"data-vol"},
			records:     []*ateapi.ExternalVolume{managedRecord(base, dataRecord, nil)},
			parameters:  parameters,
			wantRes:     []actorVolume{{name: "data-vol", csi: &ateapi.CsiVolumeStatus{VolumeId: dataVolumeID, DriverName: "mock-standard", VolumeContext: parameters}}},
			wantCreates: 1,
			wantRecords: []*ateapi.ExternalVolume{managedRecord(base, dataRecord, &ateapi.CsiVolumeStatus{VolumeId: dataVolumeID, DriverName: "mock-standard", VolumeContext: parameters})},
		},
		{
			name:        "recorded volume is not created again",
			volumes:     []string{"data-vol"},
			records:     []*ateapi.ExternalVolume{externalVolumeRecord(dataRecord, "mock-standard", "existing-vol-id", nil)},
			wantRes:     []actorVolume{provisionedVolume("data-vol", "mock-standard", "existing-vol-id")},
			wantRecords: []*ateapi.ExternalVolume{externalVolumeRecord(dataRecord, "mock-standard", "existing-vol-id", nil)},
		},
		{
			name:        "volume not found in template returns error",
			volumes:     []string{"missing-vol"},
			records:     []*ateapi.ExternalVolume{bareRecord(provisionedExternalVolumeName(base.GetMetadata().GetUid(), "missing-vol"))},
			wantCode:    codes.NotFound,
			wantRecords: []*ateapi.ExternalVolume{bareRecord(provisionedExternalVolumeName(base.GetMetadata().GetUid(), "missing-vol"))},
		},
		{
			// The "fast" StorageClass does not exist, so the second volume fails.
			name:        "a failure keeps the volumes provisioned before it",
			volumes:     []string{"data-vol", "logs-vol"},
			records:     []*ateapi.ExternalVolume{bareRecord(dataRecord), bareRecord(logsRecord)},
			wantCode:    codes.FailedPrecondition,
			wantCreates: 1,
			wantRecords: []*ateapi.ExternalVolume{externalVolumeRecord(dataRecord, "mock-standard", dataVolumeID, nil), bareRecord(logsRecord)},
		},
		{
			// A StorageClass provisioner may be longer than a CSIVolume's
			// driver_name.
			name:        "CSI volume that is not valid fails the volume",
			volumes:     []string{"data-vol"},
			records:     []*ateapi.ExternalVolume{bareRecord(dataRecord)},
			provisioner: longProvisioner,
			wantCode:    codes.Internal,
			wantCreates: 1,
			wantRecords: []*ateapi.ExternalVolume{bareRecord(dataRecord)},
		},
		{
			name:        "plugin that returns no ID fails the volume",
			volumes:     []string{"data-vol"},
			records:     []*ateapi.ExternalVolume{bareRecord(dataRecord)},
			plugin:      emptyIDVolumePlugin{},
			wantCode:    codes.Internal,
			wantRecords: []*ateapi.ExternalVolume{bareRecord(dataRecord)},
		},
		{
			name:        "read of the record fails",
			volumes:     []string{"data-vol"},
			records:     []*ateapi.ExternalVolume{bareRecord(dataRecord)},
			store:       failingExternalVolumeStore{getErr: errors.New("connection reset")},
			wantCode:    codes.Internal,
			wantRecords: []*ateapi.ExternalVolume{bareRecord(dataRecord)},
		},
		{
			name:        "update of the record fails",
			volumes:     []string{"data-vol"},
			records:     []*ateapi.ExternalVolume{bareRecord(dataRecord)},
			store:       failingExternalVolumeStore{updateErr: errors.New("connection reset")},
			wantCode:    codes.Internal,
			wantCreates: 1,
			wantRecords: []*ateapi.ExternalVolume{bareRecord(dataRecord)},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			persistence := newTestPersistence(t)
			for _, r := range tt.records {
				if _, err := persistence.CreateExternalVolume(ctx, r); err != nil {
					t.Fatalf("CreateExternalVolume failed: %v", err)
				}
			}
			var statuses []*ateapi.ActorExternalVolume
			for _, name := range tt.volumes {
				statuses = append(statuses, recordedVolume(base, name))
			}
			provisioner := tt.provisioner
			if provisioner == "" {
				provisioner = "mock-standard"
			}
			counting := &createCountingMockPlugin{VolumePluginControlPlane: volume.NewMockVolumePlugin()}
			var plugin volume.VolumePluginControlPlane = counting
			if tt.plugin != nil {
				plugin = tt.plugin
			}
			registry := &mockPluginRegistry{plugins: map[string]volume.VolumePluginControlPlane{provisioner: plugin}}
			scLister := &fakeStorageClassLister{storageClasses: map[string]*storagev1.StorageClass{
				"standard": {ObjectMeta: metav1.ObjectMeta{Name: "standard"}, Provisioner: provisioner, Parameters: tt.parameters},
			}}
			tt.store.externalVolumeStore = persistence

			res, err := provisionActorVolumes(ctx, registry, nil, scLister, &tt.store, volumeTestActorWith(statuses...), tmpl)
			if got := apierror.Code(err); got != tt.wantCode {
				t.Errorf("provisionActorVolumes() code = %v, want %v; error = %v", got, tt.wantCode, err)
			}
			if diff := cmp.Diff(tt.wantRes, res, cmpActorVolumes, protocmp.Transform()); diff != "" {
				t.Errorf("provisionActorVolumes() mismatch (-want +got):\n%s", diff)
			}
			if counting.creates != tt.wantCreates {
				t.Errorf("CreateVolume calls = %d, want %d", counting.creates, tt.wantCreates)
			}
			if diff := cmp.Diff(tt.wantRecords, storedRecords(t, ctx, persistence), protocmp.Transform(), ignoreStoredFields, sortRecordsByName); diff != "" {
				t.Errorf("ExternalVolumes after provisionActorVolumes() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestProvisionedExternalVolumeName(t *testing.T) {
	const uid = "8ba9b6ee-2e1a-4c0f-9f4e-2f0a0f1c3d55"
	short := provisionedExternalVolumeName(uid, "data")
	if !strings.HasPrefix(short, "data-") || len(short) != len("data-")+16 {
		t.Errorf("provisionedExternalVolumeName(uid, data) = %q, want the volume name and a 16 character hash", short)
	}
	if again := provisionedExternalVolumeName(uid, "data"); again != short {
		t.Errorf("provisionedExternalVolumeName is not deterministic: %q then %q", short, again)
	}
	if other := provisionedExternalVolumeName("0f1c3d55-2f0a-4c0f-9f4e-8ba9b6ee2e1a", "data"); other == short {
		t.Errorf("provisionedExternalVolumeName gives two actors the same name %q", short)
	}
	if other := provisionedExternalVolumeName(uid, "data-2"); other == short {
		t.Errorf("provisionedExternalVolumeName gives two volumes the same name %q", short)
	}
	// Both the volume name and the result are DNS labels, so a long volume
	// name is cut to fit, without leaving a dash before the hash.
	for _, volumeName := range []string{"data", strings.Repeat("v", 63), strings.Repeat("v", 45) + "-vol"} {
		got := provisionedExternalVolumeName(uid, volumeName)
		if errs := resources.ValidateResourceName(got, nil); len(errs) > 0 {
			t.Errorf("provisionedExternalVolumeName(uid, %q) = %q, want a resource name: %v", volumeName, got, errs)
		}
		if strings.Contains(got, "--") {
			t.Errorf("provisionedExternalVolumeName(uid, %q) = %q, want no double dash", volumeName, got)
		}
	}
}

// emptyIDVolumePlugin provisions volumes without returning an ID.
type emptyIDVolumePlugin struct {
	volume.VolumePluginControlPlane
}

func (emptyIDVolumePlugin) CreateVolume(context.Context, volume.CreateVolumeRequest) (volume.CreateVolumeResponse, error) {
	return volume.CreateVolumeResponse{}, nil
}

// failingExternalVolumeStore wraps a store, failing the calls whose error is
// set.
type failingExternalVolumeStore struct {
	externalVolumeStore
	createErr, getErr, updateErr, deleteErr error
}

func (f *failingExternalVolumeStore) CreateExternalVolume(ctx context.Context, volume *ateapi.ExternalVolume) (*ateapi.ExternalVolume, error) {
	if f.createErr != nil {
		return nil, f.createErr
	}
	return f.externalVolumeStore.CreateExternalVolume(ctx, volume)
}

func (f *failingExternalVolumeStore) GetExternalVolume(ctx context.Context, volumeRef resources.ExternalVolumeRef) (*ateapi.ExternalVolume, error) {
	if f.getErr != nil {
		return nil, f.getErr
	}
	return f.externalVolumeStore.GetExternalVolume(ctx, volumeRef)
}

func (f *failingExternalVolumeStore) UpdateExternalVolume(ctx context.Context, volumeRef resources.ExternalVolumeRef, precondition store.Precondition, mutate func(*ateapi.ExternalVolume) error) (*ateapi.ExternalVolume, error) {
	if f.updateErr != nil {
		return nil, f.updateErr
	}
	return f.externalVolumeStore.UpdateExternalVolume(ctx, volumeRef, precondition, mutate)
}

func (f *failingExternalVolumeStore) DeleteExternalVolume(ctx context.Context, volumeRef resources.ExternalVolumeRef, precondition store.Precondition) (*ateapi.ExternalVolume, error) {
	if f.deleteErr != nil {
		return nil, f.deleteErr
	}
	return f.externalVolumeStore.DeleteExternalVolume(ctx, volumeRef, precondition)
}

type trackingVolumePlugin struct {
	volume.VolumePluginControlPlane
	createdReqs []volume.CreateVolumeRequest
	deletedIDs  []string
	// deleteErr is returned by every DeleteVolume call.
	deleteErr error
}

func (t *trackingVolumePlugin) CreateVolume(ctx context.Context, req volume.CreateVolumeRequest) (volume.CreateVolumeResponse, error) {
	t.createdReqs = append(t.createdReqs, req)
	return t.VolumePluginControlPlane.CreateVolume(ctx, req)
}

func (t *trackingVolumePlugin) DeleteVolume(ctx context.Context, volumeID string) error {
	t.deletedIDs = append(t.deletedIDs, volumeID)
	return t.deleteErr
}

func TestDeleteActorVolumes(t *testing.T) {
	ctx := context.Background()
	base := volumeTestActor()
	derived := provisionedExternalVolumeName(base.GetMetadata().GetUid(), "vol1")
	tmpl := &ateapi.ActorTemplate{
		Volumes: []*ateapi.Volume{{
			Name:     "vol1",
			External: &ateapi.ExternalVolumeSource{Template: &ateapi.ExternalVolumeTemplate{StorageClassName: "standard"}},
		}},
	}
	evcTmpl := &ateapi.ActorTemplate{
		Volumes: []*ateapi.Volume{{
			Name:     "vol1",
			External: &ateapi.ExternalVolumeSource{Template: &ateapi.ExternalVolumeTemplate{ExternalVolumeClass: &ateapi.ObjectRef{Name: "gold"}}},
		}},
	}
	referenced := []*ateapi.ActorExternalVolume{recordedVolume(base, "vol1")}

	tests := []struct {
		name     string
		volumes  []*ateapi.ActorExternalVolume
		template *ateapi.ActorTemplate
		classes  externalVolumeClassGetter
		// noTemplate deletes as when the actor's template is gone.
		noTemplate bool
		// noStorageClass deletes as when the template's StorageClass is gone.
		noStorageClass bool
		// storageClassErr is what looking up the StorageClass returns.
		storageClassErr error
		// records are the ExternalVolumes in the store beforehand.
		records []*ateapi.ExternalVolume
		// storageErr is what the plugin's DeleteVolume returns.
		storageErr error
		// store fails the calls whose error is set.
		store       failingExternalVolumeStore
		wantErr     bool
		wantDeleted []string
		// wantRecords are the ExternalVolumes left afterwards.
		wantRecords []string
	}{
		{
			name:        "deletes the recorded volume and its record",
			volumes:     referenced,
			records:     []*ateapi.ExternalVolume{externalVolumeRecord(derived, "mock", "storage-vol-123", nil), externalVolumeRecord("other", "mock", "storage-vol-456", nil)},
			wantDeleted: []string{"storage-vol-123"},
			wantRecords: []string{"other"},
		},
		{
			// The actor write after the record's failed, so the actor does not
			// reference the record and no volume was created.
			name:    "deletes a record the actor does not reference yet",
			volumes: []*ateapi.ActorExternalVolume{{Name: "vol1"}},
			records: []*ateapi.ExternalVolume{bareRecord(derived)},
		},
		{
			// CreateVolume may have run without its result being recorded.
			name:        "tries the requested name for a volume that was not recorded",
			volumes:     referenced,
			records:     []*ateapi.ExternalVolume{bareRecord(derived)},
			wantDeleted: []string{"substrate-actor-uid-123-vol1"},
		},
		{
			name:       "leaves the storage of an unrecorded volume when the template is gone",
			volumes:    referenced,
			noTemplate: true,
			records:    []*ateapi.ExternalVolume{bareRecord(derived)},
		},
		{
			name:           "leaves the storage of an unrecorded volume when the StorageClass is gone",
			volumes:        referenced,
			noStorageClass: true,
			records:        []*ateapi.ExternalVolume{bareRecord(derived)},
		},
		{
			// The lookup may work on a retry, so the record stays to try again.
			name:            "keeps the record of an unrecorded volume when the StorageClass lookup fails",
			volumes:         referenced,
			storageClassErr: errors.New("storage class cache unavailable"),
			records:         []*ateapi.ExternalVolume{bareRecord(derived)},
			wantErr:         true,
			wantRecords:     []string{derived},
		},
		{
			name:    "a missing record is not an error",
			volumes: referenced,
		},
		{
			// A re-entered workflow whose earlier run deleted the storage but
			// not the record still removes the record.
			name:        "a volume already gone from storage still loses its record",
			volumes:     referenced,
			records:     []*ateapi.ExternalVolume{externalVolumeRecord(derived, "mock", "storage-vol-123", nil)},
			storageErr:  status.Error(codes.NotFound, "no such volume"),
			wantDeleted: []string{"storage-vol-123"},
		},
		{
			name:        "a failed storage delete keeps the record",
			volumes:     referenced,
			records:     []*ateapi.ExternalVolume{externalVolumeRecord(derived, "mock", "storage-vol-123", nil)},
			storageErr:  status.Error(codes.Unavailable, "storage down"),
			wantErr:     true,
			wantDeleted: []string{"storage-vol-123"},
			wantRecords: []string{derived},
		},
		{
			name:        "a failed record delete is reported",
			volumes:     referenced,
			records:     []*ateapi.ExternalVolume{externalVolumeRecord(derived, "mock", "storage-vol-123", nil)},
			store:       failingExternalVolumeStore{deleteErr: errors.New("connection reset")},
			wantErr:     true,
			wantDeleted: []string{"storage-vol-123"},
			wantRecords: []string{derived},
		},
		{
			name:        "a failed record read is reported and keeps the storage",
			volumes:     referenced,
			records:     []*ateapi.ExternalVolume{externalVolumeRecord(derived, "mock", "storage-vol-123", nil)},
			store:       failingExternalVolumeStore{getErr: errors.New("connection reset")},
			wantErr:     true,
			wantRecords: []string{derived},
		},
		{
			name:     "unrecorded volume with ExternalVolumeClass deletes storage volume and record",
			volumes:  referenced,
			template: evcTmpl,
			classes: &fakeExternalVolumeClassGetter{
				classes: map[string]*ateapi.ExternalVolumeClass{
					"gold": {Csi: &ateapi.CsiExternalVolumeClass{CsiDriver: &ateapi.ObjectRef{Name: "csi-mock"}}},
				},
				drivers: map[string]*ateapi.CsiDriver{
					"csi-mock": {DriverName: "mock"},
				},
			},
			records:     []*ateapi.ExternalVolume{bareRecord(derived)},
			wantDeleted: []string{"substrate-actor-uid-123-vol1"},
		},
		{
			name:     "unrecorded volume with deleted ExternalVolumeClass still deletes record",
			volumes:  referenced,
			template: evcTmpl,
			classes:  &fakeExternalVolumeClassGetter{},
			records:  []*ateapi.ExternalVolume{bareRecord(derived)},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			plugin := &trackingVolumePlugin{deleteErr: tt.storageErr}
			registry := &mockPluginRegistry{
				plugins: map[string]volume.VolumePluginControlPlane{
					"mock": plugin,
				},
			}
			persistence := newTestPersistence(t)
			for _, r := range tt.records {
				if _, err := persistence.CreateExternalVolume(ctx, r); err != nil {
					t.Fatalf("CreateExternalVolume failed: %v", err)
				}
			}
			tt.store.externalVolumeStore = persistence
			scLister := &fakeStorageClassLister{getErr: tt.storageClassErr}
			if !tt.noStorageClass {
				scLister.storageClasses = map[string]*storagev1.StorageClass{
					"standard": {ObjectMeta: metav1.ObjectMeta{Name: "standard"}, Provisioner: "mock"},
				}
			}
			template := tmpl
			if tt.template != nil {
				template = tt.template
			}
			if tt.noTemplate {
				template = nil
			}
			if err := deleteActorVolumes(ctx, registry, tt.classes, scLister, &tt.store, volumeTestActorWith(tt.volumes...), template); (err != nil) != tt.wantErr {
				t.Fatalf("deleteActorVolumes() error = %v, wantErr %v", err, tt.wantErr)
			}
			if diff := cmp.Diff(tt.wantDeleted, plugin.deletedIDs); diff != "" {
				t.Errorf("deletedIDs mismatch (-want +got):\n%s", diff)
			}
			var names []string
			for _, r := range storedRecords(t, ctx, persistence) {
				names = append(names, r.GetMetadata().GetName())
			}
			if diff := cmp.Diff(tt.wantRecords, names); diff != "" {
				t.Errorf("ExternalVolumes left after deleteActorVolumes() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

type mockPluginRegistry struct {
	plugins map[string]volume.VolumePluginControlPlane
}

func (m *mockPluginRegistry) GetPlugin(ctx context.Context, name string) (volume.VolumePluginControlPlane, func(), error) {
	p, ok := m.plugins[name]
	if !ok {
		return nil, nil, fmt.Errorf("plugin %q not found in mock registry", name)
	}
	return p, func() {}, nil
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
		volumes         []actorVolume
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
				},
			},
			volumes: []actorVolume{
				provisionedVolume("vol1", "mock", "storage-vol-1"),
				provisionedVolume("vol2", "mock", "storage-vol-2"),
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
				},
			},
			volumes: []actorVolume{
				provisionedVolume("mounted-vol", "mock", "storage-vol-mounted"),
				provisionedVolume("unmounted-vol", "mock", "storage-vol-unmounted"),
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
			name: "skips a volume that is not provisioned",
			actor: &ateapi.Actor{
				Metadata: &ateapi.ResourceMetadata{Name: "actor-1", Atespace: "default"},
				Status: &ateapi.ActorStatus{
					AssignedNode: "node-1",
				},
			},
			volumes: []actorVolume{
				{name: "vol1"},
				provisionedVolume("vol2", "mock", "storage-vol-2"),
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
				},
			},
			volumes: []actorVolume{
				provisionedVolume("vol1", "mock", "storage-vol-1"),
				provisionedVolume("vol2", "mock", "storage-vol-2"),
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
				},
			},
			volumes: []actorVolume{
				provisionedVolume("vol1", "mock", "storage-vol-1"),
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
				},
			},
			volumes: []actorVolume{
				provisionedVolume("vol1", "mock", "storage-vol-1"),
				provisionedVolume("vol2", "mock", "storage-vol-2"),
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
				},
			},
			volumes: []actorVolume{
				provisionedVolume("vol1", "unknown-plugin", "storage-vol-1"),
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
				},
			},
			volumes: []actorVolume{
				provisionedVolume("vol1", "mock", "storage-vol-1"),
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

			err := detachActorVolumes(ctx, registry, tt.actor, tt.volumes, tt.template, "test")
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

func TestResolveExternalVolumeClass(t *testing.T) {
	ctx := context.Background()
	evcTmpl := &ateapi.ExternalVolumeTemplate{
		ExternalVolumeClass: &ateapi.ObjectRef{Name: "gold"},
	}

	for _, tt := range []struct {
		name             string
		tmpl             *ateapi.ExternalVolumeTemplate
		classes          *fakeExternalVolumeClassGetter
		scLister         storagev1listers.StorageClassLister
		wantCode         codes.Code
		wantErr          error
		wantDriver       string
		wantParams       map[string]string
		wantMountOptions []string
	}{
		{
			name: "ExternalVolumeClass resolves CsiDriver, parameters, and mount options",
			tmpl: evcTmpl,
			classes: &fakeExternalVolumeClassGetter{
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
		},
		{
			name:     "missing ExternalVolumeClass returns FailedPrecondition",
			tmpl:     evcTmpl,
			classes:  &fakeExternalVolumeClassGetter{},
			wantCode: codes.FailedPrecondition,
		},
		{
			name:    "unexpected GetExternalVolumeClass error is wrapped",
			tmpl:    evcTmpl,
			classes: &fakeExternalVolumeClassGetter{getErr: context.DeadlineExceeded},
			wantErr: context.DeadlineExceeded,
		},
		{
			name: "ExternalVolumeClass without csi config returns FailedPrecondition",
			tmpl: evcTmpl,
			classes: &fakeExternalVolumeClassGetter{
				classes: map[string]*ateapi.ExternalVolumeClass{"gold": {}},
			},
			wantCode: codes.FailedPrecondition,
		},
		{
			name: "ExternalVolumeClass without csi_driver ref returns FailedPrecondition",
			tmpl: evcTmpl,
			classes: &fakeExternalVolumeClassGetter{
				classes: map[string]*ateapi.ExternalVolumeClass{"gold": {Csi: &ateapi.CsiExternalVolumeClass{}}},
			},
			wantCode: codes.FailedPrecondition,
		},
		{
			name: "missing CsiDriver returns FailedPrecondition",
			tmpl: evcTmpl,
			classes: &fakeExternalVolumeClassGetter{
				classes: map[string]*ateapi.ExternalVolumeClass{
					"gold": {Csi: &ateapi.CsiExternalVolumeClass{CsiDriver: &ateapi.ObjectRef{Name: "csi-missing"}}},
				},
			},
			wantCode: codes.FailedPrecondition,
		},
		{
			name: "unexpected GetCSIDriver error is wrapped",
			tmpl: evcTmpl,
			classes: &fakeExternalVolumeClassGetter{
				classes: map[string]*ateapi.ExternalVolumeClass{
					"gold": {Csi: &ateapi.CsiExternalVolumeClass{CsiDriver: &ateapi.ObjectRef{Name: "csi-standard"}}},
				},
				getDriverErr: context.Canceled,
			},
			wantErr: context.Canceled,
		},
		{
			name: "StorageClass fallback forwards mount options",
			tmpl: &ateapi.ExternalVolumeTemplate{StorageClassName: "legacy-sc"},
			scLister: &fakeStorageClassLister{
				storageClasses: map[string]*storagev1.StorageClass{
					"legacy-sc": {
						ObjectMeta:   metav1.ObjectMeta{Name: "legacy-sc"},
						Provisioner:  "mock-legacy",
						Parameters:   map[string]string{"server": "nfs.local"},
						MountOptions: []string{"nfsvers=4.1"},
					},
				},
			},
			wantCode:         codes.OK,
			wantDriver:       "mock-legacy",
			wantParams:       map[string]string{"server": "nfs.local"},
			wantMountOptions: []string{"nfsvers=4.1"},
		},
		{
			name:     "template with neither class set returns FailedPrecondition",
			tmpl:     &ateapi.ExternalVolumeTemplate{},
			wantCode: codes.FailedPrecondition,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, err := resolveVolumeClass(ctx, tt.classes, tt.scLister, tt.tmpl)
			if tt.wantErr != nil {
				if !errors.Is(err, tt.wantErr) {
					t.Fatalf("resolveVolumeClass() error = %v, want %v", err, tt.wantErr)
				}
				return
			}
			if code := apierror.Code(err); code != tt.wantCode {
				t.Fatalf("resolveVolumeClass() code = %v, want %v; err = %v", code, tt.wantCode, err)
			}
			if tt.wantCode != codes.OK {
				return
			}
			if got.driver != tt.wantDriver {
				t.Errorf("driver = %q, want %q", got.driver, tt.wantDriver)
			}
			if diff := cmp.Diff(tt.wantParams, got.params); diff != "" {
				t.Errorf("params mismatch (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(tt.wantMountOptions, got.mountOptions); diff != "" {
				t.Errorf("mountOptions mismatch (-want +got):\n%s", diff)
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
				CapacityBytes:       1024 * 1024 * 1024,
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

	t.Run("initialExternalVolumes succeeds with ExternalVolumeClass", func(t *testing.T) {
		got, err := initialExternalVolumes(ctx, classes, nil, tmpl)
		if err != nil {
			t.Fatalf("initialExternalVolumes() failed: %v", err)
		}
		want := []*ateapi.ActorExternalVolume{{Name: "data-vol"}}
		if diff := cmp.Diff(want, got, protocmp.Transform()); diff != "" {
			t.Errorf("initialExternalVolumes() mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("provisionActorVolumes forwards parameters and mount options and records CsiVolumeStatus", func(t *testing.T) {
		persistence := newTestPersistence(t)
		actor := volumeTestActorWith(recordedVolume(volumeTestActor(), "data-vol"))
		evName := actor.GetStatus().GetExternalVolumes()[0].GetExternalVolume().GetName()
		if _, err := persistence.CreateExternalVolume(ctx, bareRecord(evName)); err != nil {
			t.Fatalf("CreateExternalVolume failed: %v", err)
		}
		plugin := &trackingVolumePlugin{VolumePluginControlPlane: volume.NewMockVolumePlugin()}
		registry := &mockPluginRegistry{plugins: map[string]volume.VolumePluginControlPlane{"mock-standard": plugin}}

		got, err := provisionActorVolumes(ctx, registry, classes, nil, persistence, actor, tmpl)
		if err != nil {
			t.Fatalf("provisionActorVolumes() failed: %v", err)
		}
		want := []actorVolume{{
			name: "data-vol",
			csi: &ateapi.CsiVolumeStatus{
				VolumeId:      "mock-vol-substrate-actor-uid-123-data-vol",
				DriverName:    "mock-standard",
				VolumeContext: map[string]string{"tier": "gold"},
				MountOptions:  []string{"nfsvers=4.1"},
			},
		}}
		if diff := cmp.Diff(want, got, cmpActorVolumes, protocmp.Transform()); diff != "" {
			t.Errorf("provisionActorVolumes() mismatch (-want +got):\n%s", diff)
		}
		if len(plugin.createdReqs) != 1 {
			t.Fatalf("CreateVolume called %d times, want 1", len(plugin.createdReqs))
		}
		if diff := cmp.Diff([]string{"nfsvers=4.1"}, plugin.createdReqs[0].MountOptions); diff != "" {
			t.Errorf("CreateVolume MountOptions mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("provisionActorVolumes forwards StorageClass mount options", func(t *testing.T) {
		persistence := newTestPersistence(t)
		actor := volumeTestActorWith(recordedVolume(volumeTestActor(), "data-vol"))
		evName := actor.GetStatus().GetExternalVolumes()[0].GetExternalVolume().GetName()
		if _, err := persistence.CreateExternalVolume(ctx, bareRecord(evName)); err != nil {
			t.Fatalf("CreateExternalVolume failed: %v", err)
		}
		scTmpl := &ateapi.ActorTemplate{
			Volumes: []*ateapi.Volume{{
				Name: "data-vol",
				External: &ateapi.ExternalVolumeSource{Template: &ateapi.ExternalVolumeTemplate{
					StorageClassName: "legacy-sc",
					CapacityBytes:    1024 * 1024 * 1024,
				}},
			}},
		}
		scLister := &fakeStorageClassLister{storageClasses: map[string]*storagev1.StorageClass{
			"legacy-sc": {
				ObjectMeta:   metav1.ObjectMeta{Name: "legacy-sc"},
				Provisioner:  "mock-standard",
				MountOptions: []string{"noatime"},
			},
		}}
		plugin := &trackingVolumePlugin{VolumePluginControlPlane: volume.NewMockVolumePlugin()}
		registry := &mockPluginRegistry{plugins: map[string]volume.VolumePluginControlPlane{"mock-standard": plugin}}

		got, err := provisionActorVolumes(ctx, registry, nil, scLister, persistence, actor, scTmpl)
		if err != nil {
			t.Fatalf("provisionActorVolumes() failed: %v", err)
		}
		if diff := cmp.Diff([]string{"noatime"}, got[0].csi.GetMountOptions()); diff != "" {
			t.Errorf("CsiVolumeStatus MountOptions mismatch (-want +got):\n%s", diff)
		}
		if len(plugin.createdReqs) != 1 {
			t.Fatalf("CreateVolume called %d times, want 1", len(plugin.createdReqs))
		}
		if diff := cmp.Diff([]string{"noatime"}, plugin.createdReqs[0].MountOptions); diff != "" {
			t.Errorf("CreateVolume MountOptions mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("missing class is a failed precondition", func(t *testing.T) {
		missing := &fakeExternalVolumeClassGetter{}
		if _, err := initialExternalVolumes(ctx, missing, nil, tmpl); apierror.Code(err) != codes.FailedPrecondition {
			t.Errorf("initialExternalVolumes() error = %v, want FailedPrecondition", err)
		}
		persistence := newTestPersistence(t)
		actor := volumeTestActorWith(recordedVolume(volumeTestActor(), "data-vol"))
		evName := actor.GetStatus().GetExternalVolumes()[0].GetExternalVolume().GetName()
		if _, err := persistence.CreateExternalVolume(ctx, bareRecord(evName)); err != nil {
			t.Fatalf("CreateExternalVolume failed: %v", err)
		}
		if _, err := provisionActorVolumes(ctx, &mockPluginRegistry{}, missing, nil, persistence, actor, tmpl); apierror.Code(err) != codes.FailedPrecondition {
			t.Errorf("provisionActorVolumes() error = %v, want FailedPrecondition", err)
		}
	})
}
