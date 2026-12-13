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
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/testing/protocmp"
	"google.golang.org/protobuf/types/known/timestamppb"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/functionaltest/harness"
	"go.ate.dev/substrate/internal/preview"
)

func newCSIDriver(name, driverName string) *ateapi.CsiDriver {
	return &ateapi.CsiDriver{
		Metadata:           &ateapi.ResourceMetadata{Name: name},
		DriverName:         driverName,
		ControllerEndpoint: &ateapi.CsiDriverEndpoint{Host: "csi-nfs-controller.csi-nfs.svc", Port: 12345},
		Tls:                &ateapi.CsiDriverTlsConfig{ServerName: "csi-nfs-controller.csi-nfs.svc"},
	}
}

func createCSIDriver(t *testing.T, h *harness.Harness, name, driverName string) *ateapi.CsiDriver {
	t.Helper()
	created, err := h.Control.CreateCsiDriver(t.Context(), &ateapi.CreateCsiDriverRequest{
		CsiDriver: newCSIDriver(name, driverName),
	})
	if err != nil {
		t.Fatalf("CreateCsiDriver(%s): %v", name, err)
	}
	return created
}

// Creates a CsiDriver, sending output-only metadata, and verifies that ate-api
// assigns its own metadata, GetCsiDriver returns the same resource, duplicate
// name fails with ALREADY_EXISTS, duplicate driver_name fails with
// FAILED_PRECONDITION, and a client without preview opt-in fails with
// FAILED_PRECONDITION on Create and Update while Get, List, and Delete continue
// to work so existing drivers are not stranded.
func TestCreateCSIDriver(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewClient(), harness.WithPreviewServer(preview.GateExternalVolumes))

	in := newCSIDriver("csi-nfs", "nfs.csi.k8s.io")
	setOutputOnlyMetadata(in.Metadata)
	created, err := h.Control.CreateCsiDriver(t.Context(), &ateapi.CreateCsiDriverRequest{
		CsiDriver: in,
	})
	if err != nil {
		t.Fatalf("CreateCsiDriver: %v", err)
	}
	if diff := cmp.Diff(newCSIDriver("csi-nfs", "nfs.csi.k8s.io"), created, protocmp.Transform(), ignoreCreatedMetadata); diff != "" {
		t.Errorf("CreateCsiDriver mismatch (-want +got):\n%s", diff)
	}
	assertAssignedMetadata(t, created.GetMetadata())

	got, err := h.Control.GetCsiDriver(t.Context(), &ateapi.GetCsiDriverRequest{
		CsiDriver: &ateapi.ObjectRef{Name: "csi-nfs"},
	})
	if err != nil {
		t.Fatalf("GetCsiDriver: %v", err)
	}
	if diff := cmp.Diff(created, got, protocmp.Transform()); diff != "" {
		t.Errorf("GetCsiDriver mismatch (-created +got):\n%s", diff)
	}

	_, err = h.Control.CreateCsiDriver(t.Context(), &ateapi.CreateCsiDriverRequest{
		CsiDriver: newCSIDriver("csi-nfs", "other.csi.k8s.io"),
	})
	if status.Code(err) != codes.AlreadyExists {
		t.Errorf("duplicate name CreateCsiDriver = %v, want AlreadyExists", err)
	}

	_, err = h.Control.CreateCsiDriver(t.Context(), &ateapi.CreateCsiDriverRequest{
		CsiDriver: newCSIDriver("csi-nfs-2", "nfs.csi.k8s.io"),
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Errorf("duplicate driver_name CreateCsiDriver = %v, want FailedPrecondition", err)
	}

	// Without preview opt-in, Create and Update are rejected while Get, List,
	// and Delete still work so existing drivers can be inspected and removed.
	noPreview := h.ControlWithoutPreview()
	for name, call := range map[string]func() error{
		"Create": func() error {
			_, err := noPreview.CreateCsiDriver(t.Context(), &ateapi.CreateCsiDriverRequest{
				CsiDriver: newCSIDriver("csi-other", "other.csi.k8s.io"),
			})
			return err
		},
		"Update": func() error {
			_, err := noPreview.UpdateCsiDriver(t.Context(), &ateapi.UpdateCsiDriverRequest{
				CsiDriver: proto.CloneOf(created),
			})
			return err
		},
	} {
		err := call()
		if status.Code(err) != codes.FailedPrecondition {
			t.Errorf("%sCsiDriver without preview = %v, want FailedPrecondition", name, err)
		}
		if msg := status.Convert(err).Message(); !strings.Contains(msg, string(preview.GateExternalVolumes)) || !strings.Contains(msg, preview.Header) {
			t.Errorf("%sCsiDriver without preview error %q does not name gate and header", name, msg)
		}
	}
	if _, err := noPreview.GetCsiDriver(t.Context(), &ateapi.GetCsiDriverRequest{
		CsiDriver: &ateapi.ObjectRef{Name: "csi-nfs"},
	}); err != nil {
		t.Errorf("GetCsiDriver without preview: %v", err)
	}
	if _, err := noPreview.ListCsiDrivers(t.Context(), &ateapi.ListCsiDriversRequest{}); err != nil {
		t.Errorf("ListCsiDrivers without preview: %v", err)
	}
	if _, err := noPreview.DeleteCsiDriver(t.Context(), &ateapi.DeleteCsiDriverRequest{
		CsiDriver: &ateapi.ObjectRef{Name: "csi-nfs"},
	}); err != nil {
		t.Errorf("DeleteCsiDriver without preview: %v", err)
	}
}

// Creating a CsiDriver requires the global owner role. No role and global
// viewer are denied without creating the driver.
func TestCreateCSIDriver_Authorization(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewClient(), harness.WithPreviewServer(preview.GateExternalVolumes))
	ref := &ateapi.ObjectRef{Name: "csi-nfs"}
	alice := h.ClientAs("alice")
	create := func() error {
		_, err := alice.CreateCsiDriver(t.Context(), &ateapi.CreateCsiDriverRequest{
			CsiDriver: newCSIDriver(ref.GetName(), "nfs.csi.k8s.io"),
		})
		return err
	}
	refusedCreate := func(holding string) {
		t.Helper()
		if err := create(); status.Code(err) != codes.PermissionDenied {
			t.Errorf("CreateCsiDriver holding %s = %v, want PermissionDenied", holding, err)
		}
		if _, err := h.Control.GetCsiDriver(t.Context(), &ateapi.GetCsiDriverRequest{CsiDriver: ref}); status.Code(err) != codes.NotFound {
			t.Errorf("GetCsiDriver after refused create holding %s = %v, want NotFound", holding, err)
		}
	}

	refusedCreate("no role")
	setGlobalBinding(t, h, "viewer", harness.Member("alice"))
	refusedCreate("viewer")
	setGlobalBinding(t, h, "owner", harness.Member("alice"))
	eventuallyAllowed(t, h, "CreateCsiDriver holding owner", codes.OK, create)
}

// Getting a missing CsiDriver fails with NOT_FOUND; listing paginates in name
// order; an invalid page token fails with INVALID_ARGUMENT.
func TestGetAndListCSIDrivers(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewClient(), harness.WithPreviewServer(preview.GateExternalVolumes))

	_, err := h.Control.GetCsiDriver(t.Context(), &ateapi.GetCsiDriverRequest{
		CsiDriver: &ateapi.ObjectRef{Name: "missing"},
	})
	if status.Code(err) != codes.NotFound {
		t.Errorf("GetCsiDriver(missing) = %v, want NotFound", err)
	}

	for _, item := range []struct{ name, driver string }{
		{"drv-c", "c.csi.k8s.io"},
		{"drv-a", "a.csi.k8s.io"},
		{"drv-b", "b.csi.k8s.io"},
	} {
		createCSIDriver(t, h, item.name, item.driver)
	}

	var got []string
	for token := ""; ; {
		resp, err := h.Control.ListCsiDrivers(t.Context(), &ateapi.ListCsiDriversRequest{
			Options: &ateapi.ListOptions{PageSize: 2, PageToken: token},
		})
		if err != nil {
			t.Fatalf("ListCsiDrivers: %v", err)
		}
		for _, driver := range resp.GetCsiDrivers() {
			got = append(got, driver.GetMetadata().GetName())
		}
		if token = resp.GetNextPageToken(); token == "" {
			break
		}
	}
	if diff := cmp.Diff([]string{"drv-a", "drv-b", "drv-c", h.Volumes.VolumeClass()}, got); diff != "" {
		t.Errorf("listed drivers mismatch (-want +got):\n%s", diff)
	}

	_, err = h.Control.ListCsiDrivers(t.Context(), &ateapi.ListCsiDriversRequest{
		Options: &ateapi.ListOptions{PageToken: "%%%"},
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Errorf("ListCsiDrivers(invalid token) = %v, want InvalidArgument", err)
	}
}

// Getting a CsiDriver requires the global viewer role, both for an existing
// driver and for a missing one.
func TestGetCSIDriver_Authorization(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewClient(), harness.WithPreviewServer(preview.GateExternalVolumes))
	createCSIDriver(t, h, "csi-nfs", "nfs.csi.k8s.io")
	ref := &ateapi.ObjectRef{Name: "csi-nfs"}
	alice := h.ClientAs("alice")
	get := func() error {
		_, err := alice.GetCsiDriver(t.Context(), &ateapi.GetCsiDriverRequest{CsiDriver: ref})
		return err
	}

	if err := get(); status.Code(err) != codes.PermissionDenied {
		t.Errorf("GetCsiDriver holding no role = %v, want PermissionDenied", err)
	}
	if _, err := alice.GetCsiDriver(t.Context(), &ateapi.GetCsiDriverRequest{CsiDriver: &ateapi.ObjectRef{Name: "missing"}}); status.Code(err) != codes.PermissionDenied {
		t.Errorf("GetCsiDriver(missing) holding no role = %v, want PermissionDenied", err)
	}
	for _, role := range []string{"viewer", "owner"} {
		setGlobalBinding(t, h, role, harness.Member("alice"))
		eventuallyAllowed(t, h, fmt.Sprintf("GetCsiDriver holding %s", role), codes.OK, get)
	}
}

// Listing CsiDrivers requires the global viewer role.
func TestListCSIDrivers_Authorization(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewClient(), harness.WithPreviewServer(preview.GateExternalVolumes))
	createCSIDriver(t, h, "csi-nfs", "nfs.csi.k8s.io")
	alice := h.ClientAs("alice")
	list := func() error {
		_, err := alice.ListCsiDrivers(t.Context(), &ateapi.ListCsiDriversRequest{})
		return err
	}

	if err := list(); status.Code(err) != codes.PermissionDenied {
		t.Errorf("ListCsiDrivers holding no role = %v, want PermissionDenied", err)
	}
	for _, role := range []string{"viewer", "owner"} {
		setGlobalBinding(t, h, role, harness.Member("alice"))
		eventuallyAllowed(t, h, fmt.Sprintf("ListCsiDrivers holding %s", role), codes.OK, list)
	}
}

// Updating a CsiDriver replaces mutable fields while preserving server-managed
// metadata, clears omitted optional fields, enforces optimistic-concurrency
// preconditions, and rejects immutable or invalid updates and callers without
// preview opt-in.
func TestUpdateCSIDriver(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewClient(), harness.WithPreviewServer(preview.GateExternalVolumes))

	created := createCSIDriver(t, h, "csi-nfs", "nfs.csi.k8s.io")
	uid := created.GetMetadata().GetUid()

	reqDriver := proto.CloneOf(created)
	reqDriver.ControllerEndpoint = &ateapi.CsiDriverEndpoint{Host: "10.0.0.2", Port: 9000}
	reqDriver.Tls = &ateapi.CsiDriverTlsConfig{ServerName: "alt-nfs.csi-nfs.svc"}
	reqDriver.Metadata.CreateTime = timestamppb.New(time.Unix(1, 0))
	reqDriver.Metadata.UpdateTime = timestamppb.New(time.Unix(2, 0))
	reqDriver.Metadata.DeleteTime = timestamppb.New(time.Unix(3, 0))

	updated, err := h.Control.UpdateCsiDriver(t.Context(), &ateapi.UpdateCsiDriverRequest{CsiDriver: reqDriver})
	if err != nil {
		t.Fatalf("UpdateCsiDriver: %v", err)
	}
	md := updated.GetMetadata()
	if md.GetVersion() != 2 || md.GetUid() != uid ||
		!md.GetCreateTime().AsTime().Equal(created.GetMetadata().GetCreateTime().AsTime()) ||
		md.GetUpdateTime().AsTime().Before(created.GetMetadata().GetUpdateTime().AsTime()) ||
		md.GetDeleteTime() != nil {
		t.Errorf("updated metadata = %v, created = %v", md, created.GetMetadata())
	}

	clearedReq := proto.CloneOf(updated)
	clearedReq.Tls = nil
	cleared, err := h.Control.UpdateCsiDriver(t.Context(), &ateapi.UpdateCsiDriverRequest{CsiDriver: clearedReq})
	if err != nil {
		t.Fatalf("UpdateCsiDriver(clear optional): %v", err)
	}
	if cleared.GetMetadata().GetVersion() != 3 || cleared.GetTls() != nil {
		t.Errorf("cleared driver = %v, want version 3 with nil tls", cleared)
	}

	noUID := proto.CloneOf(cleared)
	noUID.Metadata.Uid = ""
	if _, err := h.Control.UpdateCsiDriver(t.Context(), &ateapi.UpdateCsiDriverRequest{CsiDriver: noUID}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("UpdateCsiDriver without uid = %v, want InvalidArgument", err)
	}

	noVer := proto.CloneOf(cleared)
	noVer.Metadata.Version = 0
	if _, err := h.Control.UpdateCsiDriver(t.Context(), &ateapi.UpdateCsiDriverRequest{CsiDriver: noVer}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("UpdateCsiDriver without version = %v, want InvalidArgument", err)
	}

	stale := proto.CloneOf(cleared)
	stale.Metadata.Version = 1
	if _, err := h.Control.UpdateCsiDriver(t.Context(), &ateapi.UpdateCsiDriverRequest{CsiDriver: stale}); status.Code(err) != codes.Aborted {
		t.Errorf("UpdateCsiDriver stale version = %v, want Aborted", err)
	}

	wrongUID := proto.CloneOf(cleared)
	wrongUID.Metadata.Uid = foreignUID
	if _, err := h.Control.UpdateCsiDriver(t.Context(), &ateapi.UpdateCsiDriverRequest{CsiDriver: wrongUID}); status.Code(err) != codes.Aborted {
		t.Errorf("UpdateCsiDriver wrong uid = %v, want Aborted", err)
	}

	missing := newCSIDriver("does-not-exist", "other.csi.k8s.io")
	missing.Metadata.Uid = foreignUID
	missing.Metadata.Version = 1
	if _, err := h.Control.UpdateCsiDriver(t.Context(), &ateapi.UpdateCsiDriverRequest{CsiDriver: missing}); status.Code(err) != codes.NotFound {
		t.Errorf("UpdateCsiDriver missing = %v, want NotFound", err)
	}

	changedDriver := proto.CloneOf(cleared)
	changedDriver.DriverName = "other.csi.k8s.io"
	if _, err := h.Control.UpdateCsiDriver(t.Context(), &ateapi.UpdateCsiDriverRequest{CsiDriver: changedDriver}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("UpdateCsiDriver changed driver_name = %v, want InvalidArgument", err)
	}

	badEndpoint := proto.CloneOf(cleared)
	badEndpoint.ControllerEndpoint = &ateapi.CsiDriverEndpoint{Host: "http://10.0.0.2", Port: 9000}
	if _, err := h.Control.UpdateCsiDriver(t.Context(), &ateapi.UpdateCsiDriverRequest{CsiDriver: badEndpoint}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("UpdateCsiDriver bad endpoint = %v, want InvalidArgument", err)
	}

	badTLS := proto.CloneOf(cleared)
	badTLS.Tls = &ateapi.CsiDriverTlsConfig{}
	if _, err := h.Control.UpdateCsiDriver(t.Context(), &ateapi.UpdateCsiDriverRequest{CsiDriver: badTLS}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("UpdateCsiDriver bad tls = %v, want InvalidArgument", err)
	}

	if _, err := h.ControlWithoutPreview().UpdateCsiDriver(t.Context(), &ateapi.UpdateCsiDriverRequest{CsiDriver: proto.CloneOf(cleared)}); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("UpdateCsiDriver without preview = %v, want FailedPrecondition", err)
	}
}

// Updating a CsiDriver requires the global owner role. No role and global
// viewer are denied without mutating the driver.
func TestUpdateCSIDriver_Authorization(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewClient(), harness.WithPreviewServer(preview.GateExternalVolumes))
	created := createCSIDriver(t, h, "csi-nfs", "nfs.csi.k8s.io")
	alice := h.ClientAs("alice")
	update := func() error {
		reqDriver := proto.CloneOf(created)
		reqDriver.ControllerEndpoint = &ateapi.CsiDriverEndpoint{Host: "10.0.0.2", Port: 9000}
		_, err := alice.UpdateCsiDriver(t.Context(), &ateapi.UpdateCsiDriverRequest{CsiDriver: reqDriver})
		return err
	}
	refusedUpdate := func(holding string) {
		t.Helper()
		if err := update(); status.Code(err) != codes.PermissionDenied {
			t.Errorf("UpdateCsiDriver holding %s = %v, want PermissionDenied", holding, err)
		}
		got, err := h.Control.GetCsiDriver(t.Context(), &ateapi.GetCsiDriverRequest{CsiDriver: &ateapi.ObjectRef{Name: "csi-nfs"}})
		if err != nil || got.GetMetadata().GetVersion() != created.GetMetadata().GetVersion() {
			t.Errorf("GetCsiDriver after refused update holding %s = (%v, %v), want unchanged version %d", holding, got, err, created.GetMetadata().GetVersion())
		}
	}

	refusedUpdate("no role")
	setGlobalBinding(t, h, "viewer", harness.Member("alice"))
	refusedUpdate("viewer")
	setGlobalBinding(t, h, "owner", harness.Member("alice"))
	eventuallyAllowed(t, h, "UpdateCsiDriver holding owner", codes.OK, update)
}

// Deleting a CsiDriver rejects mismatched preconditions with ABORTED and
// succeeds with matching preconditions.
func TestDeleteCSIDriver(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewClient(), harness.WithPreviewServer(preview.GateExternalVolumes))

	ref := &ateapi.ObjectRef{Name: "csi-nfs"}
	del := func(opts *ateapi.DeleteOptions) (*ateapi.CsiDriver, error) {
		return h.Control.DeleteCsiDriver(t.Context(), &ateapi.DeleteCsiDriverRequest{
			CsiDriver: ref,
			Options:   opts,
		})
	}

	created := createCSIDriver(t, h, "csi-nfs", "nfs.csi.k8s.io")
	uid, version := created.GetMetadata().GetUid(), created.GetMetadata().GetVersion()

	if _, err := del(&ateapi.DeleteOptions{Uid: uid, Version: version + 1}); status.Code(err) != codes.Aborted {
		t.Errorf("DeleteCsiDriver stale version = %v, want Aborted", err)
	}
	if _, err := del(&ateapi.DeleteOptions{Uid: foreignUID}); status.Code(err) != codes.Aborted {
		t.Errorf("DeleteCsiDriver wrong uid = %v, want Aborted", err)
	}

	deleted, err := del(&ateapi.DeleteOptions{Uid: uid, Version: version})
	if err != nil {
		t.Fatalf("DeleteCsiDriver: %v", err)
	}
	if deleted.GetMetadata().GetDeleteTime() == nil {
		t.Errorf("deleted driver = %v, want delete_time populated", deleted.GetMetadata())
	}
	if diff := cmp.Diff(created, deleted, protocmp.Transform(), ignoreDeleteTime); diff != "" {
		t.Errorf("DeleteCsiDriver mismatch (-created +deleted):\n%s", diff)
	}
	if _, err := h.Control.GetCsiDriver(t.Context(), &ateapi.GetCsiDriverRequest{CsiDriver: ref}); status.Code(err) != codes.NotFound {
		t.Errorf("GetCsiDriver after delete = %v, want NotFound", err)
	}
	if _, err := del(nil); status.Code(err) != codes.NotFound {
		t.Errorf("second DeleteCsiDriver = %v, want NotFound", err)
	}
}

// Deleting a CsiDriver requires the global owner role. No role and global
// viewer are denied without deleting the driver.
func TestDeleteCSIDriver_Authorization(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewClient(), harness.WithPreviewServer(preview.GateExternalVolumes))
	createCSIDriver(t, h, "csi-nfs", "nfs.csi.k8s.io")
	ref := &ateapi.ObjectRef{Name: "csi-nfs"}
	alice := h.ClientAs("alice")
	del := func() error {
		_, err := alice.DeleteCsiDriver(t.Context(), &ateapi.DeleteCsiDriverRequest{CsiDriver: ref})
		return err
	}
	refusedDelete := func(holding string) {
		t.Helper()
		if err := del(); status.Code(err) != codes.PermissionDenied {
			t.Errorf("DeleteCsiDriver holding %s = %v, want PermissionDenied", holding, err)
		}
		if _, err := h.Control.GetCsiDriver(t.Context(), &ateapi.GetCsiDriverRequest{CsiDriver: ref}); err != nil {
			t.Errorf("GetCsiDriver after refused delete holding %s = %v, want OK", holding, err)
		}
	}

	refusedDelete("no role")
	setGlobalBinding(t, h, "viewer", harness.Member("alice"))
	refusedDelete("viewer")
	setGlobalBinding(t, h, "owner", harness.Member("alice"))
	eventuallyAllowed(t, h, "DeleteCsiDriver holding owner", codes.OK, del)
}

// Invalid CsiDriver CRUD requests fail with INVALID_ARGUMENT and name the
// invalid field.
func TestCSIDriver_ValidationError(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewClient(), harness.WithPreviewServer(preview.GateExternalVolumes))

	cases := []struct {
		name         string
		call         func() error
		wantContains string
	}{
		{
			name: "atespace forbidden on create",
			call: func() error {
				bad := newCSIDriver("csi-nfs", "nfs.csi.k8s.io")
				bad.Metadata.Atespace = "team-a"
				_, err := h.Control.CreateCsiDriver(t.Context(), &ateapi.CreateCsiDriverRequest{CsiDriver: bad})
				return err
			},
			wantContains: "atespace: Forbidden",
		},
		{
			name: "invalid driver_name on create",
			call: func() error {
				bad := newCSIDriver("csi-nfs", "Bad_Driver")
				_, err := h.Control.CreateCsiDriver(t.Context(), &ateapi.CreateCsiDriverRequest{CsiDriver: bad})
				return err
			},
			wantContains: "driver_name: Invalid value",
		},
		{
			name: "invalid controller_endpoint on create",
			call: func() error {
				bad := newCSIDriver("csi-nfs", "nfs.csi.k8s.io")
				bad.ControllerEndpoint = &ateapi.CsiDriverEndpoint{Host: "tcp://no-port", Port: 9000}
				_, err := h.Control.CreateCsiDriver(t.Context(), &ateapi.CreateCsiDriverRequest{CsiDriver: bad})
				return err
			},
			wantContains: "controller_endpoint.host: Invalid value",
		},
		{
			name: "invalid tls on create",
			call: func() error {
				bad := newCSIDriver("csi-nfs", "nfs.csi.k8s.io")
				bad.Tls = &ateapi.CsiDriverTlsConfig{}
				_, err := h.Control.CreateCsiDriver(t.Context(), &ateapi.CreateCsiDriverRequest{CsiDriver: bad})
				return err
			},
			wantContains: "server_name: Required value",
		},
		{
			name: "missing ref on get",
			call: func() error {
				_, err := h.Control.GetCsiDriver(t.Context(), &ateapi.GetCsiDriverRequest{})
				return err
			},
			wantContains: "csi_driver.name: Required value",
		},
		{
			name: "atespace forbidden on get",
			call: func() error {
				_, err := h.Control.GetCsiDriver(t.Context(), &ateapi.GetCsiDriverRequest{
					CsiDriver: &ateapi.ObjectRef{Atespace: "team-a", Name: "csi-nfs"},
				})
				return err
			},
			wantContains: "atespace: Forbidden",
		},
		{
			name: "negative page size on list",
			call: func() error {
				_, err := h.Control.ListCsiDrivers(t.Context(), &ateapi.ListCsiDriversRequest{
					Options: &ateapi.ListOptions{PageSize: -1},
				})
				return err
			},
			wantContains: "page_size: Invalid value",
		},
		{
			name: "missing driver on update",
			call: func() error {
				_, err := h.Control.UpdateCsiDriver(t.Context(), &ateapi.UpdateCsiDriverRequest{})
				return err
			},
			wantContains: "csi_driver",
		},
		{
			name: "missing ref on delete",
			call: func() error {
				_, err := h.Control.DeleteCsiDriver(t.Context(), &ateapi.DeleteCsiDriverRequest{})
				return err
			},
			wantContains: "csi_driver.name: Required value",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.call()
			if status.Code(err) != codes.InvalidArgument {
				t.Errorf("err = %v, want InvalidArgument", err)
			}
			if msg := status.Convert(err).Message(); !strings.Contains(msg, tc.wantContains) {
				t.Errorf("error message = %q, want substring %q", msg, tc.wantContains)
			}
		})
	}
}
