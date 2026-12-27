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

// Listing usable external volumes for an atespace returns the volumes it owns,
// the volumes whose reference policy lists it, and the volumes shared with all
// atespaces, deduplicated and ordered by (atespace, name) across pages.
func TestListUsableExternalVolumes(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewClient(), harness.WithPreviewServer(preview.GateExternalVolumes))
	teamA := h.CreateAtespace("team-a")
	teamB := h.CreateAtespace("team-b")
	teamC := h.CreateAtespace("team-c")
	pool := h.CreateWorkerPool("pool1", nil)
	for _, id := range []string{"a", "b", "c", "d"} {
		h.AddWorker(pool, h.Node(id))
	}

	// Create templates before running actors so golden snapshots have free workers.
	tmplA := h.NewTemplate(teamA, pool, h.WithExternalVolume("data", "/data"))
	tmplB := h.NewTemplate(teamB, pool, h.WithExternalVolume("data", "/data"))
	tmplC := h.NewTemplate(teamC, pool, h.WithExternalVolume("data", "/data"))

	volShared := provisionedExternalVolume(t, h.RunningActor(teamA, tmplA))
	_ = provisionedExternalVolume(t, h.RunningActor(teamA, tmplA)) // unshared, must not appear for team-b
	volOwned := provisionedExternalVolume(t, h.RunningActor(teamB, tmplB))
	volPublic := provisionedExternalVolume(t, h.RunningActor(teamC, tmplC))

	sharedPolicy, err := h.Control.CreateExternalVolumeReferencePolicy(t.Context(), &ateapi.CreateExternalVolumeReferencePolicyRequest{
		ExternalVolume:  volShared,
		ReferencePolicy: referencePolicySpec(teamA, teamB),
	})
	if err != nil {
		t.Fatalf("CreateExternalVolumeReferencePolicy(shared): %v", err)
	}
	for _, ref := range []*ateapi.ObjectRef{volOwned, volPublic} {
		if _, err := h.Control.CreateExternalVolumeReferencePolicy(t.Context(), &ateapi.CreateExternalVolumeReferencePolicyRequest{
			ExternalVolume: ref,
			ReferencePolicy: &ateapi.ReferencePolicy{
				Metadata:     &ateapi.ResourceMetadata{Atespace: ref.GetAtespace(), Name: "default"},
				AllAtespaces: true,
			},
		}); err != nil {
			t.Fatalf("CreateExternalVolumeReferencePolicy(%v): %v", ref, err)
		}
	}

	listAll := func() []*ateapi.ObjectRef {
		t.Helper()
		var got []*ateapi.ObjectRef
		for token := ""; ; {
			resp, err := h.Control.ListUsableExternalVolumes(t.Context(), &ateapi.ListUsableExternalVolumesRequest{
				Atespace: &ateapi.ObjectRef{Name: teamB},
				Options:  &ateapi.ListOptions{PageSize: 1, PageToken: token},
			})
			if err != nil {
				t.Fatalf("ListUsableExternalVolumes: %v", err)
			}
			for _, item := range resp.GetExternalVolumes() {
				got = append(got, item.GetExternalVolume())
			}
			if token = resp.GetNextPageToken(); token == "" {
				return got
			}
		}
	}

	check := func(label string, want []*ateapi.ObjectRef) {
		t.Helper()
		if diff := cmp.Diff(want, listAll(), protocmp.Transform()); diff != "" {
			t.Errorf("ListUsableExternalVolumes(%s) paginated (-want +got):\n%s", label, diff)
		}
		resp, err := h.Control.ListUsableExternalVolumes(t.Context(), &ateapi.ListUsableExternalVolumesRequest{
			Atespace: &ateapi.ObjectRef{Name: teamB},
		})
		if err != nil {
			t.Fatalf("ListUsableExternalVolumes(%s, default): %v", label, err)
		}
		if resp.GetNextPageToken() != "" {
			t.Errorf("ListUsableExternalVolumes(%s, default) NextPageToken = %q, want empty", label, resp.GetNextPageToken())
		}
		var got []*ateapi.ObjectRef
		for _, item := range resp.GetExternalVolumes() {
			got = append(got, item.GetExternalVolume())
		}
		if diff := cmp.Diff(want, got, protocmp.Transform()); diff != "" {
			t.Errorf("ListUsableExternalVolumes(%s) single page (-want +got):\n%s", label, diff)
		}
	}

	check("team-b", []*ateapi.ObjectRef{volShared, volOwned, volPublic})

	// Revoking team-b drops volShared from the list.
	if _, err := h.Control.UpdateExternalVolumeReferencePolicy(t.Context(), &ateapi.UpdateExternalVolumeReferencePolicyRequest{
		ExternalVolume: volShared,
		ReferencePolicy: mutated(sharedPolicy, func(p *ateapi.ReferencePolicy) {
			p.Atespaces = nil
		}),
	}); err != nil {
		t.Fatalf("UpdateExternalVolumeReferencePolicy: %v", err)
	}
	check("team-b after revoke", []*ateapi.ObjectRef{volOwned, volPublic})

	// Deleting volPublic's policy drops volPublic from the list as well.
	if _, err := h.Control.DeleteExternalVolumeReferencePolicy(t.Context(), &ateapi.DeleteExternalVolumeReferencePolicyRequest{
		ExternalVolume: volPublic,
		Name:           "default",
	}); err != nil {
		t.Fatalf("DeleteExternalVolumeReferencePolicy(public): %v", err)
	}
	check("team-b after policy delete", []*ateapi.ObjectRef{volOwned})
}

// Listing usable external volumes for an atespace with no owned or shared
// volumes returns an empty response and no next page token.
func TestListUsableExternalVolumes_Empty(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewClient(), harness.WithPreviewServer(preview.GateExternalVolumes))
	atespace := h.CreateAtespace("team-empty")

	resp, err := h.Control.ListUsableExternalVolumes(t.Context(), &ateapi.ListUsableExternalVolumesRequest{
		Atespace: &ateapi.ObjectRef{Name: atespace},
	})
	if err != nil {
		t.Fatalf("ListUsableExternalVolumes: %v", err)
	}
	if len(resp.GetExternalVolumes()) != 0 || resp.GetNextPageToken() != "" {
		t.Errorf("ListUsableExternalVolumes = %v, want empty response", resp)
	}
}

// Listing usable external volumes with invalid fields fails with
// INVALID_ARGUMENT and names the invalid field.
func TestListUsableExternalVolumes_ValidationError(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewClient(), harness.WithPreviewServer(preview.GateExternalVolumes))
	atespace := h.CreateAtespace("team-a")

	tests := []struct {
		name       string
		req        *ateapi.ListUsableExternalVolumesRequest
		wantPrefix string
	}{
		{
			name: "negative page_size",
			req: &ateapi.ListUsableExternalVolumesRequest{
				Atespace: &ateapi.ObjectRef{Name: atespace},
				Options:  &ateapi.ListOptions{PageSize: -1},
			},
			wantPrefix: "options.page_size: Invalid value",
		},
		{
			name: "invalid atespace name",
			req: &ateapi.ListUsableExternalVolumesRequest{
				Atespace: &ateapi.ObjectRef{Name: "Not_Valid"},
			},
			wantPrefix: "atespace.name: Invalid value",
		},
		{
			name: "atespace subfield set",
			req: &ateapi.ListUsableExternalVolumesRequest{
				Atespace: &ateapi.ObjectRef{Atespace: "bad", Name: atespace},
			},
			wantPrefix: "atespace.atespace: Forbidden",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := h.Control.ListUsableExternalVolumes(t.Context(), tc.req)
			if status.Code(err) != codes.InvalidArgument {
				t.Errorf("ListUsableExternalVolumes = %v, want InvalidArgument", err)
			}
			if msg := status.Convert(err).Message(); !strings.HasPrefix(msg, tc.wantPrefix) {
				t.Errorf("error %q does not start with %q", msg, tc.wantPrefix)
			}
		})
	}
}

// Listing usable external volumes with a malformed page token or with a page
// token issued for another atespace fails with INVALID_ARGUMENT.
func TestListUsableExternalVolumes_InvalidPageToken(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewClient(), harness.WithPreviewServer(preview.GateExternalVolumes))
	teamA := h.CreateAtespace("team-a")
	teamB := h.CreateAtespace("team-b")
	teamC := h.CreateAtespace("team-c")
	pool := h.CreateWorkerPool("pool1", nil)
	h.AddWorker(pool, h.Node("a"))
	h.AddWorker(pool, h.Node("b"))
	tmplA := h.NewTemplate(teamA, pool, h.WithExternalVolume("data", "/data"))
	for range 2 {
		vol := provisionedExternalVolume(t, h.RunningActor(teamA, tmplA))
		if _, err := h.Control.CreateExternalVolumeReferencePolicy(t.Context(), &ateapi.CreateExternalVolumeReferencePolicyRequest{
			ExternalVolume:  vol,
			ReferencePolicy: referencePolicySpec(teamA, teamB),
		}); err != nil {
			t.Fatalf("CreateExternalVolumeReferencePolicy: %v", err)
		}
	}

	if _, err := h.Control.ListUsableExternalVolumes(t.Context(), &ateapi.ListUsableExternalVolumesRequest{
		Atespace: &ateapi.ObjectRef{Name: teamB},
		Options:  &ateapi.ListOptions{PageToken: "not-a-real-token"},
	}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("ListUsableExternalVolumes with malformed token = %v, want InvalidArgument", err)
	}

	page, err := h.Control.ListUsableExternalVolumes(t.Context(), &ateapi.ListUsableExternalVolumesRequest{
		Atespace: &ateapi.ObjectRef{Name: teamB},
		Options:  &ateapi.ListOptions{PageSize: 1},
	})
	if err != nil || page.GetNextPageToken() == "" {
		t.Fatalf("ListUsableExternalVolumes(team-b) = token %q, %v; want next page token", page.GetNextPageToken(), err)
	}
	if _, err := h.Control.ListUsableExternalVolumes(t.Context(), &ateapi.ListUsableExternalVolumesRequest{
		Atespace: &ateapi.ObjectRef{Name: teamC},
		Options:  &ateapi.ListOptions{PageSize: 1, PageToken: page.GetNextPageToken()},
	}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("ListUsableExternalVolumes with cross-atespace token = %v, want InvalidArgument", err)
	}
}

// Listing usable external volumes without opting in to preview features fails
// with FAILED_PRECONDITION.
func TestListUsableExternalVolumes_PreviewGate(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewClient(), harness.WithPreviewServer(preview.GateExternalVolumes))
	teamB := h.CreateAtespace("team-b")

	_, err := h.ControlWithoutPreview().ListUsableExternalVolumes(t.Context(), &ateapi.ListUsableExternalVolumesRequest{
		Atespace: &ateapi.ObjectRef{Name: teamB},
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Errorf("ListUsableExternalVolumes without preview = %v, want FailedPrecondition", err)
	}
}

// Listing usable external volumes for an atespace as a principal no access
// policy names fails with PERMISSION_DENIED. Granted the viewer role on that
// atespace, the principal lists volumes shared with it even with no role on
// the producer atespace.
func TestListUsableExternalVolumes_Authorization(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewClient(), harness.WithPreviewServer(preview.GateExternalVolumes))
	teamA := h.CreateAtespace("team-a")
	teamB := &ateapi.ObjectRef{Name: h.CreateAtespace("team-b")}
	pool := h.CreateWorkerPool("pool1", nil)
	h.AddWorker(pool, h.Node("a"))
	vol := newProvisionedVolume(t, h, teamA, pool)
	if _, err := h.Control.CreateExternalVolumeReferencePolicy(t.Context(), &ateapi.CreateExternalVolumeReferencePolicyRequest{
		ExternalVolume:  vol,
		ReferencePolicy: referencePolicySpec(teamA, teamB.GetName()),
	}); err != nil {
		t.Fatalf("CreateExternalVolumeReferencePolicy: %v", err)
	}

	alice := h.ClientAs("alice")
	var resp *ateapi.ListUsableExternalVolumesResponse
	list := func() error {
		var err error
		resp, err = alice.ListUsableExternalVolumes(t.Context(), &ateapi.ListUsableExternalVolumesRequest{
			Atespace: teamB,
		})
		return err
	}

	if err := list(); status.Code(err) != codes.PermissionDenied {
		t.Errorf("ListUsableExternalVolumes holding no role = %v, want PermissionDenied", err)
	}
	setAtespaceBinding(t, h, teamB, "viewer", harness.Member("alice"))
	eventuallyAllowed(t, h, "ListUsableExternalVolumes holding viewer", codes.OK, list)
	if len(resp.GetExternalVolumes()) != 1 || cmp.Diff(vol, resp.GetExternalVolumes()[0].GetExternalVolume(), protocmp.Transform()) != "" {
		t.Errorf("ListUsableExternalVolumes = %v, want [%v]", resp.GetExternalVolumes(), vol)
	}
}
