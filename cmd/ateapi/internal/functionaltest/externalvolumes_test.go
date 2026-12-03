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
)

// The ExternalVolume RPCs are not behind the ExternalVolumes preview gate, and
// the harness clients here do not opt in to preview features.
//
// TODO(#1637): Nothing creates an ExternalVolume yet, so these tests cover
// only the missing and empty cases. Add tests that get and list existing
// volumes once the server creates them.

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

// Listing the external volumes of an atespace, and of every atespace,
// returns an empty list.
func TestListExternalVolumes(t *testing.T) {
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
