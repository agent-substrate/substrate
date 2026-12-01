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

func newCsiDriverConfig(name, driverName string) *ateapi.CsiDriverConfig {
	return &ateapi.CsiDriverConfig{
		Metadata:           &ateapi.ResourceMetadata{Name: name},
		DriverName:         driverName,
		ControllerEndpoint: &ateapi.CsiDriverEndpoint{Host: "csi-nfs-controller.csi-nfs.svc", Port: 12345},
		Tls:                &ateapi.CsiDriverTlsConfig{Enabled: true, UsePodIdentity: true, ServerName: "csi-nfs-controller.csi-nfs.svc"},
	}
}

func createCsiDriverConfig(t *testing.T, h *harness.Harness, name, driverName string) *ateapi.CsiDriverConfig {
	t.Helper()
	created, err := h.Control.CreateCsiDriverConfig(t.Context(), &ateapi.CreateCsiDriverConfigRequest{
		CsiDriverConfig: newCsiDriverConfig(name, driverName),
	})
	if err != nil {
		t.Fatalf("CreateCsiDriverConfig(%s): %v", name, err)
	}
	return created
}

// Creates a CsiDriverConfig, sending output-only metadata, and verifies that
// ate-api assigns its own metadata, GetCsiDriverConfig returns the same
// resource, duplicate name or driver_name fails with ALREADY_EXISTS, and a
// client without preview opt-in fails with FAILED_PRECONDITION on Create and
// Update while Get, List, and Delete continue to work so existing configs are
// not stranded.
func TestCreateCsiDriverConfig(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewClient())

	in := newCsiDriverConfig("csi-nfs", "nfs.csi.k8s.io")
	setOutputOnlyMetadata(in.Metadata)
	created, err := h.Control.CreateCsiDriverConfig(t.Context(), &ateapi.CreateCsiDriverConfigRequest{
		CsiDriverConfig: in,
	})
	if err != nil {
		t.Fatalf("CreateCsiDriverConfig: %v", err)
	}
	if diff := cmp.Diff(newCsiDriverConfig("csi-nfs", "nfs.csi.k8s.io"), created, protocmp.Transform(), ignoreCreatedMetadata); diff != "" {
		t.Errorf("CreateCsiDriverConfig mismatch (-want +got):\n%s", diff)
	}
	assertAssignedMetadata(t, created.GetMetadata())

	got, err := h.Control.GetCsiDriverConfig(t.Context(), &ateapi.GetCsiDriverConfigRequest{
		CsiDriverConfig: &ateapi.ObjectRef{Name: "csi-nfs"},
	})
	if err != nil {
		t.Fatalf("GetCsiDriverConfig: %v", err)
	}
	if diff := cmp.Diff(created, got, protocmp.Transform()); diff != "" {
		t.Errorf("GetCsiDriverConfig mismatch (-created +got):\n%s", diff)
	}

	_, err = h.Control.CreateCsiDriverConfig(t.Context(), &ateapi.CreateCsiDriverConfigRequest{
		CsiDriverConfig: newCsiDriverConfig("csi-nfs", "other.csi.k8s.io"),
	})
	if status.Code(err) != codes.AlreadyExists {
		t.Errorf("duplicate name CreateCsiDriverConfig = %v, want AlreadyExists", err)
	}

	_, err = h.Control.CreateCsiDriverConfig(t.Context(), &ateapi.CreateCsiDriverConfigRequest{
		CsiDriverConfig: newCsiDriverConfig("csi-nfs-2", "nfs.csi.k8s.io"),
	})
	if status.Code(err) != codes.AlreadyExists {
		t.Errorf("duplicate driver_name CreateCsiDriverConfig = %v, want AlreadyExists", err)
	}

	// Without preview opt-in, Create and Update are rejected while Get, List,
	// and Delete still work so existing configs can be inspected and removed.
	noPreview := h.ControlWithoutPreview()
	for name, call := range map[string]func() error{
		"Create": func() error {
			_, err := noPreview.CreateCsiDriverConfig(t.Context(), &ateapi.CreateCsiDriverConfigRequest{
				CsiDriverConfig: newCsiDriverConfig("csi-other", "other.csi.k8s.io"),
			})
			return err
		},
		"Update": func() error {
			_, err := noPreview.UpdateCsiDriverConfig(t.Context(), &ateapi.UpdateCsiDriverConfigRequest{
				CsiDriverConfig: proto.CloneOf(created),
			})
			return err
		},
	} {
		err := call()
		if status.Code(err) != codes.FailedPrecondition {
			t.Errorf("%sCsiDriverConfig without preview = %v, want FailedPrecondition", name, err)
		}
		if msg := status.Convert(err).Message(); !strings.Contains(msg, string(preview.GateExternalVolumes)) || !strings.Contains(msg, preview.Header) {
			t.Errorf("%sCsiDriverConfig without preview error %q does not name gate and header", name, msg)
		}
	}
	if _, err := noPreview.GetCsiDriverConfig(t.Context(), &ateapi.GetCsiDriverConfigRequest{
		CsiDriverConfig: &ateapi.ObjectRef{Name: "csi-nfs"},
	}); err != nil {
		t.Errorf("GetCsiDriverConfig without preview: %v", err)
	}
	if _, err := noPreview.ListCsiDriverConfigs(t.Context(), &ateapi.ListCsiDriverConfigsRequest{}); err != nil {
		t.Errorf("ListCsiDriverConfigs without preview: %v", err)
	}
	if _, err := noPreview.DeleteCsiDriverConfig(t.Context(), &ateapi.DeleteCsiDriverConfigRequest{
		CsiDriverConfig: &ateapi.ObjectRef{Name: "csi-nfs"},
	}); err != nil {
		t.Errorf("DeleteCsiDriverConfig without preview: %v", err)
	}
}

// Getting a missing CsiDriverConfig fails with NOT_FOUND; listing paginates in
// name order; an invalid page token fails with INVALID_ARGUMENT.
func TestGetAndListCsiDriverConfigs(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewClient())

	_, err := h.Control.GetCsiDriverConfig(t.Context(), &ateapi.GetCsiDriverConfigRequest{
		CsiDriverConfig: &ateapi.ObjectRef{Name: "missing"},
	})
	if status.Code(err) != codes.NotFound {
		t.Errorf("GetCsiDriverConfig(missing) = %v, want NotFound", err)
	}

	for _, item := range []struct{ name, driver string }{
		{"cfg-c", "c.csi.k8s.io"},
		{"cfg-a", "a.csi.k8s.io"},
		{"cfg-b", "b.csi.k8s.io"},
	} {
		createCsiDriverConfig(t, h, item.name, item.driver)
	}

	var got []string
	for token := ""; ; {
		resp, err := h.Control.ListCsiDriverConfigs(t.Context(), &ateapi.ListCsiDriverConfigsRequest{
			Options: &ateapi.ListOptions{PageSize: 2, PageToken: token},
		})
		if err != nil {
			t.Fatalf("ListCsiDriverConfigs: %v", err)
		}
		for _, cfg := range resp.GetCsiDriverConfigs() {
			got = append(got, cfg.GetMetadata().GetName())
		}
		if token = resp.GetNextPageToken(); token == "" {
			break
		}
	}
	if diff := cmp.Diff([]string{"cfg-a", "cfg-b", "cfg-c"}, got); diff != "" {
		t.Errorf("listed configs mismatch (-want +got):\n%s", diff)
	}

	_, err = h.Control.ListCsiDriverConfigs(t.Context(), &ateapi.ListCsiDriverConfigsRequest{
		Options: &ateapi.ListOptions{PageToken: "%%%"},
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Errorf("ListCsiDriverConfigs(invalid token) = %v, want InvalidArgument", err)
	}
}

// Updating a CsiDriverConfig replaces mutable fields while preserving
// server-managed metadata, clears omitted optional fields, enforces
// optimistic-concurrency preconditions, and rejects immutable or invalid
// updates and callers without preview opt-in.
func TestUpdateCsiDriverConfig(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewClient())

	created := createCsiDriverConfig(t, h, "csi-nfs", "nfs.csi.k8s.io")
	uid := created.GetMetadata().GetUid()

	reqCfg := proto.CloneOf(created)
	reqCfg.ControllerEndpoint = &ateapi.CsiDriverEndpoint{Host: "10.0.0.2", Port: 9000}
	reqCfg.Tls = &ateapi.CsiDriverTlsConfig{Enabled: true, UsePodIdentity: true, ServerName: "alt-nfs.csi-nfs.svc"}
	reqCfg.Metadata.CreateTime = timestamppb.New(time.Unix(1, 0))
	reqCfg.Metadata.UpdateTime = timestamppb.New(time.Unix(2, 0))
	reqCfg.Metadata.DeleteTime = timestamppb.New(time.Unix(3, 0))

	updated, err := h.Control.UpdateCsiDriverConfig(t.Context(), &ateapi.UpdateCsiDriverConfigRequest{CsiDriverConfig: reqCfg})
	if err != nil {
		t.Fatalf("UpdateCsiDriverConfig: %v", err)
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
	cleared, err := h.Control.UpdateCsiDriverConfig(t.Context(), &ateapi.UpdateCsiDriverConfigRequest{CsiDriverConfig: clearedReq})
	if err != nil {
		t.Fatalf("UpdateCsiDriverConfig(clear optional): %v", err)
	}
	if cleared.GetMetadata().GetVersion() != 3 || cleared.GetTls() != nil {
		t.Errorf("cleared config = %v, want version 3 with nil tls", cleared)
	}

	noUID := proto.CloneOf(cleared)
	noUID.Metadata.Uid = ""
	if _, err := h.Control.UpdateCsiDriverConfig(t.Context(), &ateapi.UpdateCsiDriverConfigRequest{CsiDriverConfig: noUID}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("UpdateCsiDriverConfig without uid = %v, want InvalidArgument", err)
	}

	noVer := proto.CloneOf(cleared)
	noVer.Metadata.Version = 0
	if _, err := h.Control.UpdateCsiDriverConfig(t.Context(), &ateapi.UpdateCsiDriverConfigRequest{CsiDriverConfig: noVer}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("UpdateCsiDriverConfig without version = %v, want InvalidArgument", err)
	}

	stale := proto.CloneOf(cleared)
	stale.Metadata.Version = 1
	if _, err := h.Control.UpdateCsiDriverConfig(t.Context(), &ateapi.UpdateCsiDriverConfigRequest{CsiDriverConfig: stale}); status.Code(err) != codes.Aborted {
		t.Errorf("UpdateCsiDriverConfig stale version = %v, want Aborted", err)
	}

	wrongUID := proto.CloneOf(cleared)
	wrongUID.Metadata.Uid = foreignUID
	if _, err := h.Control.UpdateCsiDriverConfig(t.Context(), &ateapi.UpdateCsiDriverConfigRequest{CsiDriverConfig: wrongUID}); status.Code(err) != codes.Aborted {
		t.Errorf("UpdateCsiDriverConfig wrong uid = %v, want Aborted", err)
	}

	missing := newCsiDriverConfig("does-not-exist", "other.csi.k8s.io")
	missing.Metadata.Uid = foreignUID
	missing.Metadata.Version = 1
	if _, err := h.Control.UpdateCsiDriverConfig(t.Context(), &ateapi.UpdateCsiDriverConfigRequest{CsiDriverConfig: missing}); status.Code(err) != codes.NotFound {
		t.Errorf("UpdateCsiDriverConfig missing = %v, want NotFound", err)
	}

	changedDriver := proto.CloneOf(cleared)
	changedDriver.DriverName = "other.csi.k8s.io"
	if _, err := h.Control.UpdateCsiDriverConfig(t.Context(), &ateapi.UpdateCsiDriverConfigRequest{CsiDriverConfig: changedDriver}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("UpdateCsiDriverConfig changed driver_name = %v, want InvalidArgument", err)
	}

	badEndpoint := proto.CloneOf(cleared)
	badEndpoint.ControllerEndpoint = &ateapi.CsiDriverEndpoint{Host: "http://10.0.0.2", Port: 9000}
	if _, err := h.Control.UpdateCsiDriverConfig(t.Context(), &ateapi.UpdateCsiDriverConfigRequest{CsiDriverConfig: badEndpoint}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("UpdateCsiDriverConfig bad endpoint = %v, want InvalidArgument", err)
	}

	badTLS := proto.CloneOf(cleared)
	badTLS.Tls = &ateapi.CsiDriverTlsConfig{Enabled: true, UsePodIdentity: false, ServerName: "x.svc"}
	if _, err := h.Control.UpdateCsiDriverConfig(t.Context(), &ateapi.UpdateCsiDriverConfigRequest{CsiDriverConfig: badTLS}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("UpdateCsiDriverConfig bad tls = %v, want InvalidArgument", err)
	}

	if _, err := h.ControlWithoutPreview().UpdateCsiDriverConfig(t.Context(), &ateapi.UpdateCsiDriverConfigRequest{CsiDriverConfig: proto.CloneOf(cleared)}); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("UpdateCsiDriverConfig without preview = %v, want FailedPrecondition", err)
	}
}

// Deleting a CsiDriverConfig rejects mismatched preconditions with ABORTED
// and succeeds with matching preconditions.
func TestDeleteCsiDriverConfig(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewClient())

	ref := &ateapi.ObjectRef{Name: "csi-nfs"}
	del := func(opts *ateapi.DeleteOptions) (*ateapi.CsiDriverConfig, error) {
		return h.Control.DeleteCsiDriverConfig(t.Context(), &ateapi.DeleteCsiDriverConfigRequest{
			CsiDriverConfig: ref,
			Options:         opts,
		})
	}

	created := createCsiDriverConfig(t, h, "csi-nfs", "nfs.csi.k8s.io")
	uid, version := created.GetMetadata().GetUid(), created.GetMetadata().GetVersion()

	if _, err := del(&ateapi.DeleteOptions{Uid: uid, Version: version + 1}); status.Code(err) != codes.Aborted {
		t.Errorf("DeleteCsiDriverConfig stale version = %v, want Aborted", err)
	}
	if _, err := del(&ateapi.DeleteOptions{Uid: foreignUID}); status.Code(err) != codes.Aborted {
		t.Errorf("DeleteCsiDriverConfig wrong uid = %v, want Aborted", err)
	}

	deleted, err := del(&ateapi.DeleteOptions{Uid: uid, Version: version})
	if err != nil {
		t.Fatalf("DeleteCsiDriverConfig: %v", err)
	}
	if deleted.GetMetadata().GetDeleteTime() == nil {
		t.Errorf("deleted config = %v, want delete_time populated", deleted.GetMetadata())
	}
	if diff := cmp.Diff(created, deleted, protocmp.Transform(), ignoreDeleteTime); diff != "" {
		t.Errorf("DeleteCsiDriverConfig mismatch (-created +deleted):\n%s", diff)
	}
	if _, err := h.Control.GetCsiDriverConfig(t.Context(), &ateapi.GetCsiDriverConfigRequest{CsiDriverConfig: ref}); status.Code(err) != codes.NotFound {
		t.Errorf("GetCsiDriverConfig after delete = %v, want NotFound", err)
	}
	if _, err := del(nil); status.Code(err) != codes.NotFound {
		t.Errorf("second DeleteCsiDriverConfig = %v, want NotFound", err)
	}
}

// Invalid CsiDriverConfig CRUD requests fail with INVALID_ARGUMENT and name the
// invalid field.
func TestCsiDriverConfig_ValidationError(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewClient())

	cases := []struct {
		name         string
		call         func() error
		wantContains string
	}{
		{
			name: "atespace forbidden on create",
			call: func() error {
				bad := newCsiDriverConfig("csi-nfs", "nfs.csi.k8s.io")
				bad.Metadata.Atespace = "team-a"
				_, err := h.Control.CreateCsiDriverConfig(t.Context(), &ateapi.CreateCsiDriverConfigRequest{CsiDriverConfig: bad})
				return err
			},
			wantContains: "atespace: Forbidden",
		},
		{
			name: "invalid driver_name on create",
			call: func() error {
				bad := newCsiDriverConfig("csi-nfs", "Bad_Driver")
				_, err := h.Control.CreateCsiDriverConfig(t.Context(), &ateapi.CreateCsiDriverConfigRequest{CsiDriverConfig: bad})
				return err
			},
			wantContains: "driver_name: Invalid value",
		},
		{
			name: "invalid controller_endpoint on create",
			call: func() error {
				bad := newCsiDriverConfig("csi-nfs", "nfs.csi.k8s.io")
				bad.ControllerEndpoint = &ateapi.CsiDriverEndpoint{Host: "tcp://no-port", Port: 9000}
				_, err := h.Control.CreateCsiDriverConfig(t.Context(), &ateapi.CreateCsiDriverConfigRequest{CsiDriverConfig: bad})
				return err
			},
			wantContains: "controller_endpoint.host: Invalid value",
		},
		{
			name: "invalid tls on create",
			call: func() error {
				bad := newCsiDriverConfig("csi-nfs", "nfs.csi.k8s.io")
				bad.Tls = &ateapi.CsiDriverTlsConfig{Enabled: false, ServerName: "csi.svc"}
				_, err := h.Control.CreateCsiDriverConfig(t.Context(), &ateapi.CreateCsiDriverConfigRequest{CsiDriverConfig: bad})
				return err
			},
			wantContains: "server_name: Forbidden",
		},
		{
			name: "missing ref on get",
			call: func() error {
				_, err := h.Control.GetCsiDriverConfig(t.Context(), &ateapi.GetCsiDriverConfigRequest{})
				return err
			},
			wantContains: "csi_driver_config.name: Required value",
		},
		{
			name: "atespace forbidden on get",
			call: func() error {
				_, err := h.Control.GetCsiDriverConfig(t.Context(), &ateapi.GetCsiDriverConfigRequest{
					CsiDriverConfig: &ateapi.ObjectRef{Atespace: "team-a", Name: "csi-nfs"},
				})
				return err
			},
			wantContains: "atespace: Forbidden",
		},
		{
			name: "negative page size on list",
			call: func() error {
				_, err := h.Control.ListCsiDriverConfigs(t.Context(), &ateapi.ListCsiDriverConfigsRequest{
					Options: &ateapi.ListOptions{PageSize: -1},
				})
				return err
			},
			wantContains: "page_size: Invalid value",
		},
		{
			name: "missing config on update",
			call: func() error {
				_, err := h.Control.UpdateCsiDriverConfig(t.Context(), &ateapi.UpdateCsiDriverConfigRequest{})
				return err
			},
			wantContains: "csi_driver_config",
		},
		{
			name: "missing ref on delete",
			call: func() error {
				_, err := h.Control.DeleteCsiDriverConfig(t.Context(), &ateapi.DeleteCsiDriverConfigRequest{})
				return err
			},
			wantContains: "csi_driver_config.name: Required value",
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
