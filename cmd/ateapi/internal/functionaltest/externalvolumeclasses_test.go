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

func newExternalVolumeClass(name string) *ateapi.ExternalVolumeClass {
	return &ateapi.ExternalVolumeClass{
		Metadata: &ateapi.ResourceMetadata{Name: name},
		Csi: &ateapi.CsiExternalVolumeClass{
			CsiDriver:  &ateapi.ObjectRef{Name: "csi-nfs"},
			Parameters: map[string]string{"server": "nfs.example.com"},
		},
	}
}

func createExternalVolumeClass(t *testing.T, h *harness.Harness, name string) *ateapi.ExternalVolumeClass {
	t.Helper()
	created, err := h.Control.CreateExternalVolumeClass(t.Context(), &ateapi.CreateExternalVolumeClassRequest{
		ExternalVolumeClass: newExternalVolumeClass(name),
	})
	if err != nil {
		t.Fatalf("CreateExternalVolumeClass(%s): %v", name, err)
	}
	return created
}

// Creates an ExternalVolumeClass, sending output-only metadata, and verifies
// that ate-api assigns its own metadata, GetExternalVolumeClass returns the
// same resource, a duplicate create fails with ALREADY_EXISTS, and callers
// without preview opt-in fail with FAILED_PRECONDITION on Create while Get,
// List, and Delete continue to work so existing resources are not stranded.
func TestCreateExternalVolumeClass(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewClient(), harness.WithPreviewServer(preview.GateExternalVolumes))

	in := newExternalVolumeClass("nfs")
	setOutputOnlyMetadata(in.Metadata)
	created, err := h.Control.CreateExternalVolumeClass(t.Context(), &ateapi.CreateExternalVolumeClassRequest{
		ExternalVolumeClass: in,
	})
	if err != nil {
		t.Fatalf("CreateExternalVolumeClass: %v", err)
	}
	if diff := cmp.Diff(newExternalVolumeClass("nfs"), created, protocmp.Transform(), ignoreCreatedMetadata); diff != "" {
		t.Errorf("CreateExternalVolumeClass mismatch (-want +got):\n%s", diff)
	}
	assertAssignedMetadata(t, created.GetMetadata())

	got, err := h.Control.GetExternalVolumeClass(t.Context(), &ateapi.GetExternalVolumeClassRequest{
		ExternalVolumeClass: &ateapi.ObjectRef{Name: "nfs"},
	})
	if err != nil {
		t.Fatalf("GetExternalVolumeClass: %v", err)
	}
	if diff := cmp.Diff(created, got, protocmp.Transform()); diff != "" {
		t.Errorf("GetExternalVolumeClass mismatch (-created +got):\n%s", diff)
	}

	_, err = h.Control.CreateExternalVolumeClass(t.Context(), &ateapi.CreateExternalVolumeClassRequest{
		ExternalVolumeClass: newExternalVolumeClass("nfs"),
	})
	if status.Code(err) != codes.AlreadyExists {
		t.Errorf("duplicate CreateExternalVolumeClass = %v, want AlreadyExists", err)
	}

	// Without preview opt-in, Create is rejected while Get, List, and Delete
	// still work so existing classes can be inspected and removed.
	noPreview := h.ControlWithoutPreview()
	_, err = noPreview.CreateExternalVolumeClass(t.Context(), &ateapi.CreateExternalVolumeClassRequest{
		ExternalVolumeClass: newExternalVolumeClass("other"),
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Errorf("CreateExternalVolumeClass without preview = %v, want FailedPrecondition", err)
	}
	if msg := status.Convert(err).Message(); !strings.Contains(msg, string(preview.GateExternalVolumes)) || !strings.Contains(msg, preview.Header) {
		t.Errorf("CreateExternalVolumeClass without preview error %q does not name gate and header", msg)
	}
	if _, err := noPreview.GetExternalVolumeClass(t.Context(), &ateapi.GetExternalVolumeClassRequest{
		ExternalVolumeClass: &ateapi.ObjectRef{Name: "nfs"},
	}); err != nil {
		t.Errorf("GetExternalVolumeClass without preview: %v", err)
	}
	if _, err := noPreview.ListExternalVolumeClasses(t.Context(), &ateapi.ListExternalVolumeClassesRequest{}); err != nil {
		t.Errorf("ListExternalVolumeClasses without preview: %v", err)
	}
	if _, err := noPreview.DeleteExternalVolumeClass(t.Context(), &ateapi.DeleteExternalVolumeClassRequest{
		ExternalVolumeClass: &ateapi.ObjectRef{Name: "nfs"},
	}); err != nil {
		t.Errorf("DeleteExternalVolumeClass without preview: %v", err)
	}
}

// Verifies that opting in on the client cannot enable ExternalVolumeClass
// creation when the server gate is off.
func TestCreateExternalVolumeClass_ServerPreviewDisabled(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewClient(), harness.WithPreviewServer())

	_, err := h.Control.CreateExternalVolumeClass(t.Context(), &ateapi.CreateExternalVolumeClassRequest{
		ExternalVolumeClass: newExternalVolumeClass("nfs"),
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Errorf("CreateExternalVolumeClass with server preview disabled = %v, want FailedPrecondition", err)
	}
}

// Lists ExternalVolumeClasses across pages and verifies all created classes are
// returned in order.
func TestListExternalVolumeClasses(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewClient())

	want := []string{"class-a", "class-b", "class-c"}
	for _, n := range want {
		createExternalVolumeClass(t, h, n)
	}
	var got []string
	token := ""
	for {
		resp, err := h.Control.ListExternalVolumeClasses(t.Context(), &ateapi.ListExternalVolumeClassesRequest{
			Options: &ateapi.ListOptions{PageSize: 2, PageToken: token},
		})
		if err != nil {
			t.Fatalf("ListExternalVolumeClasses: %v", err)
		}
		for _, c := range resp.GetExternalVolumeClasses() {
			got = append(got, c.GetMetadata().GetName())
		}
		if token = resp.GetNextPageToken(); token == "" {
			break
		}
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("listed classes mismatch (-want +got):\n%s", diff)
	}
}

// Deleting an ExternalVolumeClass rejects mismatched version or UID
// preconditions with ABORTED, succeeds with matching preconditions and stamps
// delete_time, and makes subsequent Get and Delete calls return NOT_FOUND.
func TestDeleteExternalVolumeClass(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewClient())

	ref := &ateapi.ObjectRef{Name: "nfs"}
	del := func(opts *ateapi.DeleteOptions) (*ateapi.ExternalVolumeClass, error) {
		return h.Control.DeleteExternalVolumeClass(t.Context(), &ateapi.DeleteExternalVolumeClassRequest{
			ExternalVolumeClass: ref,
			Options:             opts,
		})
	}

	created := createExternalVolumeClass(t, h, "nfs")
	uid, version := created.GetMetadata().GetUid(), created.GetMetadata().GetVersion()

	if _, err := del(&ateapi.DeleteOptions{Uid: uid, Version: version + 1}); status.Code(err) != codes.Aborted {
		t.Errorf("DeleteExternalVolumeClass with stale version = %v, want Aborted", err)
	}
	if _, err := del(&ateapi.DeleteOptions{Uid: foreignUID}); status.Code(err) != codes.Aborted {
		t.Errorf("DeleteExternalVolumeClass with wrong uid = %v, want Aborted", err)
	}

	deleted, err := del(&ateapi.DeleteOptions{Uid: uid, Version: version})
	if err != nil {
		t.Fatalf("DeleteExternalVolumeClass: %v", err)
	}
	if deleted.GetMetadata().GetName() != "nfs" || deleted.GetMetadata().GetDeleteTime() == nil {
		t.Errorf("deleted class = %v, want nfs with delete_time", deleted.GetMetadata())
	}
	if _, err := h.Control.GetExternalVolumeClass(t.Context(), &ateapi.GetExternalVolumeClassRequest{
		ExternalVolumeClass: ref,
	}); status.Code(err) != codes.NotFound {
		t.Errorf("GetExternalVolumeClass after delete = %v, want NotFound", err)
	}
	if _, err := del(nil); status.Code(err) != codes.NotFound {
		t.Errorf("second DeleteExternalVolumeClass = %v, want NotFound", err)
	}
}

// Invalid ExternalVolumeClass CRUD requests fail with INVALID_ARGUMENT and name
// the invalid field.
func TestExternalVolumeClass_ValidationError(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewClient())

	cases := []struct {
		name       string
		call       func() error
		wantPrefix string
	}{
		{
			name: "invalid csi_driver name on create",
			call: func() error {
				bad := newExternalVolumeClass("nfs")
				bad.Csi.CsiDriver.Name = "Bad_Driver"
				_, err := h.Control.CreateExternalVolumeClass(t.Context(), &ateapi.CreateExternalVolumeClassRequest{
					ExternalVolumeClass: bad,
				})
				return err
			},
			wantPrefix: "external_volume_class.csi.csi_driver.name: Invalid value",
		},
		{
			name: "missing ref on get",
			call: func() error {
				_, err := h.Control.GetExternalVolumeClass(t.Context(), &ateapi.GetExternalVolumeClassRequest{})
				return err
			},
			wantPrefix: "external_volume_class.name: Required value",
		},
		{
			name: "negative page size on list",
			call: func() error {
				_, err := h.Control.ListExternalVolumeClasses(t.Context(), &ateapi.ListExternalVolumeClassesRequest{
					Options: &ateapi.ListOptions{PageSize: -1},
				})
				return err
			},
			wantPrefix: "options.page_size: Invalid value",
		},
		{
			name: "missing ref on delete",
			call: func() error {
				_, err := h.Control.DeleteExternalVolumeClass(t.Context(), &ateapi.DeleteExternalVolumeClassRequest{})
				return err
			},
			wantPrefix: "external_volume_class.name: Required value",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.call()
			if status.Code(err) != codes.InvalidArgument {
				t.Errorf("err = %v, want InvalidArgument", err)
			}
			if msg := status.Convert(err).Message(); !strings.HasPrefix(msg, tc.wantPrefix) {
				t.Errorf("error message = %q, want prefix %q", msg, tc.wantPrefix)
			}
		})
	}
}
