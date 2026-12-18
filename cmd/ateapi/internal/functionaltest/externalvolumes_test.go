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

package functionaltest

import (
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/testing/protocmp"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/functionaltest/harness"
	"go.ate.dev/substrate/internal/preview"
)

// The ExternalVolume RPCs are not behind the ExternalVolumes preview gate. A
// harness here enables the gate, and its client opts in, only to create a
// template with an external volume.

// provisionedExternalVolume returns the reference to the ExternalVolume that
// records the one external volume of a running actor.
func provisionedExternalVolume(t *testing.T, actor *ateapi.Actor) *ateapi.ObjectRef {
	t.Helper()
	volumes := actor.GetStatus().GetExternalVolumes()
	if len(volumes) != 1 || volumes[0].GetExternalVolume() == nil {
		t.Fatalf("actor volumes = %v, want exactly one that names an ExternalVolume", volumes)
	}
	return volumes[0].GetExternalVolume()
}

// Gets the external volume that ate-api recorded for a running actor whose
// template has an external volume. It returns the volume, in the actor's
// atespace, with the CSI driver and the ID of the provisioned volume, marked
// managed and owned by the actor.
func TestGetExternalVolume(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewClient(), harness.WithPreviewServer(preview.GateExternalVolumes))
	atespace := h.CreateAtespace("team-a")
	pool := h.CreateWorkerPool("pool1", nil)
	h.AddWorker(pool, h.Node("a"))
	actor := h.RunningActor(atespace, h.NewTemplate(atespace, pool, h.WithExternalVolume("data", "/data")))
	ref := provisionedExternalVolume(t, actor)

	got, err := h.Control.GetExternalVolume(t.Context(), &ateapi.GetExternalVolumeRequest{ExternalVolume: ref})
	if err != nil {
		t.Fatalf("GetExternalVolume: %v", err)
	}
	want := &ateapi.ExternalVolume{
		Metadata: &ateapi.ResourceMetadata{Atespace: atespace, Name: ref.GetName()},
		Status: &ateapi.ExternalVolumeStatus{
			Csi: &ateapi.CsiVolumeStatus{
				VolumeId:      "vol-substrate-" + actor.GetMetadata().GetUid() + "-data",
				DriverName:    h.Volumes.Driver(),
				CapacityBytes: 1 << 30,
			},
			ManagementMode: ateapi.ExternalVolumeManagementMode_EXTERNAL_VOLUME_MANAGEMENT_MODE_MANAGED,
			OwnerActor:     harness.ActorRef(actor),
			OwnerActorUid:  actor.GetMetadata().GetUid(),
		},
	}
	if diff := cmp.Diff(want, got, protocmp.Transform(), ignoreCreatedMetadata); diff != "" {
		t.Errorf("GetExternalVolume (-want +got):\n%s", diff)
	}
}

// Getting an external volume that doesn't exist fails with NOT_FOUND.
func TestGetExternalVolume_NotFound(t *testing.T) {
	t.Parallel()
	h := harness.New(t)
	atespace := h.CreateAtespace("team-a")

	_, err := h.Control.GetExternalVolume(t.Context(), &ateapi.GetExternalVolumeRequest{ExternalVolume: &ateapi.ObjectRef{Atespace: atespace, Name: "vol-missing"}})
	if status.Code(err) != codes.NotFound {
		t.Errorf("GetExternalVolume of a missing volume = %v, want NotFound", err)
	}
}

// Getting an external volume with an invalid name fails with
// INVALID_ARGUMENT, and the error names the invalid field.
func TestGetExternalVolume_ValidationError(t *testing.T) {
	t.Parallel()
	h := harness.New(t)
	atespace := h.CreateAtespace("team-a")

	_, err := h.Control.GetExternalVolume(t.Context(), &ateapi.GetExternalVolumeRequest{ExternalVolume: &ateapi.ObjectRef{Atespace: atespace, Name: "Not_A_Valid_Name"}})
	if status.Code(err) != codes.InvalidArgument {
		t.Errorf("GetExternalVolume with an invalid name = %v, want InvalidArgument", err)
	}
	if msg := status.Convert(err).Message(); !strings.HasPrefix(msg, "external_volume.name: Invalid value") {
		t.Errorf("GetExternalVolume error %q does not start with %q", msg, "external_volume.name: Invalid value")
	}
}

// Getting a missing external volume as a principal no access policy names
// fails with PERMISSION_DENIED. Granted the viewer role by the atespace's
// access policy, the principal eventually fails with NOT_FOUND instead.
func TestGetExternalVolume_Authorization(t *testing.T) {
	t.Parallel()
	h := harness.New(t)
	atespace := &ateapi.ObjectRef{Name: h.CreateAtespace("team-a")}
	alice := h.ClientAs("alice")
	get := func() error {
		_, err := alice.GetExternalVolume(t.Context(), &ateapi.GetExternalVolumeRequest{ExternalVolume: &ateapi.ObjectRef{Atespace: atespace.GetName(), Name: "vol-missing"}})
		return err
	}

	if err := get(); status.Code(err) != codes.PermissionDenied {
		t.Errorf("GetExternalVolume holding no role = %v, want PermissionDenied", err)
	}
	setAtespaceBinding(t, h, atespace, "viewer", harness.Member("alice"))
	eventuallyAllowed(t, h, "GetExternalVolume holding viewer", codes.NotFound, get)
}

// Lists external volumes after an actor in each of two atespaces has had a
// volume provisioned. Listing one atespace returns that atespace's volume.
// Listing every atespace returns both.
func TestListExternalVolumes(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewClient(), harness.WithPreviewServer(preview.GateExternalVolumes))
	pool := h.CreateWorkerPool("pool1", nil)
	h.AddWorker(pool, h.Node("a"))
	h.AddWorker(pool, h.Node("b"))
	var records []*ateapi.ExternalVolume
	for _, name := range []string{"team-a", "team-b"} {
		atespace := h.CreateAtespace(name)
		actor := h.RunningActor(atespace, h.NewTemplate(atespace, pool, h.WithExternalVolume("data", "/data")))
		record, err := h.Control.GetExternalVolume(t.Context(), &ateapi.GetExternalVolumeRequest{ExternalVolume: provisionedExternalVolume(t, actor)})
		if err != nil {
			t.Fatalf("GetExternalVolume in %s: %v", atespace, err)
		}
		records = append(records, record)
	}
	byAtespace := protocmp.SortRepeated(func(a, b *ateapi.ExternalVolume) bool {
		return a.GetMetadata().GetAtespace() < b.GetMetadata().GetAtespace()
	})

	atespace := records[0].GetMetadata().GetAtespace()
	listed, err := h.Control.ListExternalVolumes(t.Context(), &ateapi.ListExternalVolumesRequest{Atespace: atespace})
	if err != nil {
		t.Fatalf("ListExternalVolumes(%s): %v", atespace, err)
	}
	if diff := cmp.Diff(&ateapi.ListExternalVolumesResponse{ExternalVolumes: records[:1]}, listed, protocmp.Transform()); diff != "" {
		t.Errorf("ListExternalVolumes(%s) (-want +got):\n%s", atespace, diff)
	}

	listed, err = h.Control.ListExternalVolumes(t.Context(), &ateapi.ListExternalVolumesRequest{})
	if err != nil {
		t.Fatalf("ListExternalVolumes of every atespace: %v", err)
	}
	if diff := cmp.Diff(&ateapi.ListExternalVolumesResponse{ExternalVolumes: records}, listed, protocmp.Transform(), byAtespace); diff != "" {
		t.Errorf("ListExternalVolumes of every atespace (-want +got):\n%s", diff)
	}
}

// Listing the external volumes of an atespace that has none, and of every
// atespace, returns an empty list.
func TestListExternalVolumes_Empty(t *testing.T) {
	t.Parallel()
	h := harness.New(t)
	atespace := h.CreateAtespace("team-a")

	listed, err := h.Control.ListExternalVolumes(t.Context(), &ateapi.ListExternalVolumesRequest{Atespace: atespace})
	if err != nil {
		t.Fatalf("ListExternalVolumes(%s): %v", atespace, err)
	}
	if diff := cmp.Diff(&ateapi.ListExternalVolumesResponse{}, listed, protocmp.Transform()); diff != "" {
		t.Errorf("ListExternalVolumes(%s) (-want +got):\n%s", atespace, diff)
	}

	listed, err = h.Control.ListExternalVolumes(t.Context(), &ateapi.ListExternalVolumesRequest{})
	if err != nil {
		t.Fatalf("ListExternalVolumes of every atespace: %v", err)
	}
	if diff := cmp.Diff(&ateapi.ListExternalVolumesResponse{}, listed, protocmp.Transform()); diff != "" {
		t.Errorf("ListExternalVolumes of every atespace (-want +got):\n%s", diff)
	}
}

// Listing external volumes with a negative page size fails with
// INVALID_ARGUMENT, and the error names the invalid field.
func TestListExternalVolumes_ValidationError(t *testing.T) {
	t.Parallel()
	h := harness.New(t)

	_, err := h.Control.ListExternalVolumes(t.Context(), &ateapi.ListExternalVolumesRequest{Options: &ateapi.ListOptions{PageSize: -1}})
	if status.Code(err) != codes.InvalidArgument {
		t.Errorf("ListExternalVolumes with a negative page size = %v, want InvalidArgument", err)
	}
	if msg := status.Convert(err).Message(); !strings.HasPrefix(msg, "options.page_size: Invalid value") {
		t.Errorf("ListExternalVolumes error %q does not start with %q", msg, "options.page_size: Invalid value")
	}
}

// Listing external volumes with a malformed page token fails with
// INVALID_ARGUMENT.
func TestListExternalVolumes_InvalidPageToken(t *testing.T) {
	t.Parallel()
	h := harness.New(t)

	_, err := h.Control.ListExternalVolumes(t.Context(), &ateapi.ListExternalVolumesRequest{Options: &ateapi.ListOptions{PageToken: "not-a-real-token"}})
	if status.Code(err) != codes.InvalidArgument {
		t.Errorf("ListExternalVolumes with a malformed page token = %v, want InvalidArgument", err)
	}
}

// Listing the external volumes of an atespace as a principal no access
// policy names fails with PERMISSION_DENIED. Granted the viewer role by the
// atespace's access policy, the principal eventually lists them (OK).
func TestListExternalVolumes_Authorization(t *testing.T) {
	t.Parallel()
	h := harness.New(t)
	atespace := &ateapi.ObjectRef{Name: h.CreateAtespace("team-a")}
	alice := h.ClientAs("alice")
	list := func() error {
		_, err := alice.ListExternalVolumes(t.Context(), &ateapi.ListExternalVolumesRequest{Atespace: atespace.GetName()})
		return err
	}

	if err := list(); status.Code(err) != codes.PermissionDenied {
		t.Errorf("ListExternalVolumes holding no role = %v, want PermissionDenied", err)
	}
	setAtespaceBinding(t, h, atespace, "viewer", harness.Member("alice"))
	eventuallyAllowed(t, h, "ListExternalVolumes holding viewer", codes.OK, list)
}
