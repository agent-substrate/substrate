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

	"github.com/google/go-cmp/cmp"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/testing/protocmp"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/functionaltest/harness"
	"go.ate.dev/substrate/internal/resources"
)

// accessPolicySpec is a valid access policy for an atespace or the global
// scope: both accept the viewer role.
func accessPolicySpec() *ateapi.AccessPolicy {
	return &ateapi.AccessPolicy{
		Metadata: &ateapi.ResourceMetadata{Name: "default"},
		Bindings: []*ateapi.Binding{{Role: "viewer", Members: []string{harness.Member("alice")}}},
	}
}

// setAtespaceBinding makes the atespace's access policy, as the admin, bind
// exactly member to role, creating the policy if the atespace has none.
func setAtespaceBinding(t *testing.T, h *harness.Harness, atespace *ateapi.ObjectRef, role, member string) *ateapi.AccessPolicy {
	t.Helper()
	bindings := []*ateapi.Binding{{Role: role, Members: []string{member}}}
	current, err := h.Control.GetAtespaceAccessPolicy(t.Context(), &ateapi.GetAtespaceAccessPolicyRequest{Name: "default", Atespace: atespace})
	if status.Code(err) == codes.NotFound {
		created, err := h.Control.CreateAtespaceAccessPolicy(t.Context(), &ateapi.CreateAtespaceAccessPolicyRequest{Atespace: atespace, AccessPolicy: &ateapi.AccessPolicy{
			Metadata: &ateapi.ResourceMetadata{Name: "default"},
			Bindings: bindings,
		}})
		if err != nil {
			t.Fatalf("binding %s to %s: %v", member, role, err)
		}
		return created
	}
	if err != nil {
		t.Fatalf("GetAtespaceAccessPolicy: %v", err)
	}
	toUpdate := mutated(current, func(p *ateapi.AccessPolicy) {
		p.Bindings = bindings
	})
	updated, err := h.Control.UpdateAtespaceAccessPolicy(t.Context(), &ateapi.UpdateAtespaceAccessPolicyRequest{Atespace: atespace, AccessPolicy: toUpdate})
	if err != nil {
		t.Fatalf("binding %s to %s: %v", member, role, err)
	}
	return updated
}

// eventuallyAllowed calls call until it no longer fails with
// PermissionDenied, as a grant may take a while to apply, and fails the test
// unless that first allowed call's result has the code want. It stops at the
// first allowed call, so call may change state.
func eventuallyAllowed(t *testing.T, h *harness.Harness, what string, want codes.Code, call func() error) {
	t.Helper()
	var err error
	h.Eventually(what+" to be allowed", func() bool {
		err = call()
		return status.Code(err) != codes.PermissionDenied
	})
	if status.Code(err) != want {
		t.Errorf("%s = %v, want %v", what, err, want)
	}
}

// setGlobalBinding makes the global access policy, as the admin, bind exactly
// member to role, creating the policy if it does not exist.
func setGlobalBinding(t *testing.T, h *harness.Harness, role, member string) *ateapi.AccessPolicy {
	t.Helper()
	bindings := []*ateapi.Binding{{Role: role, Members: []string{member}}}
	current, err := h.Control.GetGlobalAccessPolicy(t.Context(), &ateapi.GetGlobalAccessPolicyRequest{Name: "default"})
	if status.Code(err) == codes.NotFound {
		created, err := h.Control.CreateGlobalAccessPolicy(t.Context(), &ateapi.CreateGlobalAccessPolicyRequest{AccessPolicy: &ateapi.AccessPolicy{
			Metadata: &ateapi.ResourceMetadata{Name: "default"},
			Bindings: bindings,
		}})
		if err != nil {
			t.Fatalf("binding %s to %s: %v", member, role, err)
		}
		return created
	}
	if err != nil {
		t.Fatalf("GetGlobalAccessPolicy: %v", err)
	}
	toUpdate := mutated(current, func(p *ateapi.AccessPolicy) {
		p.Bindings = bindings
	})
	updated, err := h.Control.UpdateGlobalAccessPolicy(t.Context(), &ateapi.UpdateGlobalAccessPolicyRequest{AccessPolicy: toUpdate})
	if err != nil {
		t.Fatalf("binding %s to %s: %v", member, role, err)
	}
	return updated
}

// Creates an access policy for an existing atespace, sending output-only
// metadata, and verifies that the whole resource has the expected shape:
// ate-api ignores what was sent and assigns its own.
func TestCreateAtespaceAccessPolicy(t *testing.T) {
	t.Parallel()
	h := harness.New(t)
	as := &ateapi.ObjectRef{Name: h.CreateAtespace("team-a")}

	in := accessPolicySpec()
	// The caller sends output-only fields, which ate-api ignores.
	setOutputOnlyMetadata(in.Metadata)
	created, err := h.Control.CreateAtespaceAccessPolicy(t.Context(), &ateapi.CreateAtespaceAccessPolicyRequest{Atespace: as, AccessPolicy: in})
	if err != nil {
		t.Fatalf("CreateAtespaceAccessPolicy: %v", err)
	}
	want := &ateapi.AccessPolicy{
		Metadata: &ateapi.ResourceMetadata{Name: "default"},
		Bindings: []*ateapi.Binding{{Role: "viewer", Members: []string{harness.Member("alice")}}},
	}
	if diff := cmp.Diff(want, created, protocmp.Transform(), ignoreCreatedMetadata); diff != "" {
		t.Errorf("created access policy (-want +got):\n%s", diff)
	}
	assertAssignedMetadata(t, created.GetMetadata())
}

// Creating an access policy for an atespace that has one fails with
// ALREADY_EXISTS and leaves the existing one unchanged.
func TestCreateAtespaceAccessPolicy_AlreadyExists(t *testing.T) {
	t.Parallel()
	h := harness.New(t)
	as := &ateapi.ObjectRef{Name: h.CreateAtespace("team-a")}
	created, err := h.Control.CreateAtespaceAccessPolicy(t.Context(), &ateapi.CreateAtespaceAccessPolicyRequest{Atespace: as, AccessPolicy: accessPolicySpec()})
	if err != nil {
		t.Fatalf("CreateAtespaceAccessPolicy: %v", err)
	}

	_, err = h.Control.CreateAtespaceAccessPolicy(t.Context(), &ateapi.CreateAtespaceAccessPolicyRequest{Atespace: as, AccessPolicy: accessPolicySpec()})
	if status.Code(err) != codes.AlreadyExists {
		t.Errorf("CreateAtespaceAccessPolicy for an atespace that has one = %v, want AlreadyExists", err)
	}
	got, err := h.Control.GetAtespaceAccessPolicy(t.Context(), &ateapi.GetAtespaceAccessPolicyRequest{Name: "default", Atespace: as})
	if err != nil {
		t.Fatalf("GetAtespaceAccessPolicy: %v", err)
	}
	if diff := cmp.Diff(created, got, protocmp.Transform()); diff != "" {
		t.Errorf("access policy after a refused create (-want +got):\n%s", diff)
	}
}

// Creating an access policy with an invalid atespace name fails with
// INVALID_ARGUMENT and the error names the invalid field.
func TestCreateAtespaceAccessPolicy_ValidationError(t *testing.T) {
	t.Parallel()
	h := harness.New(t)

	_, err := h.Control.CreateAtespaceAccessPolicy(t.Context(), &ateapi.CreateAtespaceAccessPolicyRequest{
		Atespace:     &ateapi.ObjectRef{Name: "Not_A_Valid_Name"},
		AccessPolicy: accessPolicySpec(),
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Errorf("CreateAtespaceAccessPolicy with an invalid atespace name = %v, want InvalidArgument", err)
	}
	if msg := status.Convert(err).Message(); !strings.HasPrefix(msg, "atespace.name: Invalid value") {
		t.Errorf("CreateAtespaceAccessPolicy error %q does not start with %q", msg, "atespace.name: Invalid value")
	}
}

// Creating an access policy for an atespace that doesn't exist fails with
// FAILED_PRECONDITION.
func TestCreateAtespaceAccessPolicy_AtespaceNotFound(t *testing.T) {
	t.Parallel()
	h := harness.New(t)

	_, err := h.Control.CreateAtespaceAccessPolicy(t.Context(), &ateapi.CreateAtespaceAccessPolicyRequest{
		Atespace:     &ateapi.ObjectRef{Name: "atespace-missing"},
		AccessPolicy: accessPolicySpec(),
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Errorf("CreateAtespaceAccessPolicy for a missing atespace = %v, want FailedPrecondition", err)
	}
}

// Creating an atespace's access policy as a principal no access policy names
// fails with PERMISSION_DENIED, both for an atespace that exists and for one
// that does not, and no policy is created: getting it fails with NOT_FOUND.
// Once the admin creates the atespace's policy, granting the principal the
// viewer role, then the editor role, the principal still fails with
// PERMISSION_DENIED. Granted the owner role, the principal is eventually
// allowed, and fails with ALREADY_EXISTS because the policy exists.
func TestCreateAtespaceAccessPolicy_Authorization(t *testing.T) {
	t.Parallel()
	h := harness.New(t)
	as := &ateapi.ObjectRef{Name: h.CreateAtespace("team-a")}
	alice := h.ClientAs("alice")
	create := func() error {
		_, err := alice.CreateAtespaceAccessPolicy(t.Context(), &ateapi.CreateAtespaceAccessPolicyRequest{Atespace: as, AccessPolicy: accessPolicySpec()})
		return err
	}

	if err := create(); status.Code(err) != codes.PermissionDenied {
		t.Errorf("CreateAtespaceAccessPolicy holding no role = %v, want PermissionDenied", err)
	}
	if _, err := alice.CreateAtespaceAccessPolicy(t.Context(), &ateapi.CreateAtespaceAccessPolicyRequest{Atespace: &ateapi.ObjectRef{Name: "team-missing"}, AccessPolicy: accessPolicySpec()}); status.Code(err) != codes.PermissionDenied {
		t.Errorf("CreateAtespaceAccessPolicy for a missing atespace holding no role = %v, want PermissionDenied", err)
	}
	if _, err := h.Control.GetAtespaceAccessPolicy(t.Context(), &ateapi.GetAtespaceAccessPolicyRequest{Name: "default", Atespace: as}); status.Code(err) != codes.NotFound {
		t.Errorf("GetAtespaceAccessPolicy after a refused create = %v, want NotFound", err)
	}
	for _, role := range []string{"viewer", "editor"} {
		setAtespaceBinding(t, h, as, role, harness.Member("alice"))
		if err := create(); status.Code(err) != codes.PermissionDenied {
			t.Errorf("CreateAtespaceAccessPolicy holding %s = %v, want PermissionDenied", role, err)
		}
	}
	setAtespaceBinding(t, h, as, "owner", harness.Member("alice"))
	eventuallyAllowed(t, h, "CreateAtespaceAccessPolicy holding owner", codes.AlreadyExists, create)
}

// Getting an existing access policy returns exactly the resource
// CreateAtespaceAccessPolicy returned.
func TestGetAtespaceAccessPolicy(t *testing.T) {
	t.Parallel()
	h := harness.New(t)
	as := &ateapi.ObjectRef{Name: h.CreateAtespace("team-a")}
	created, err := h.Control.CreateAtespaceAccessPolicy(t.Context(), &ateapi.CreateAtespaceAccessPolicyRequest{Atespace: as, AccessPolicy: accessPolicySpec()})
	if err != nil {
		t.Fatalf("CreateAtespaceAccessPolicy: %v", err)
	}

	got, err := h.Control.GetAtespaceAccessPolicy(t.Context(), &ateapi.GetAtespaceAccessPolicyRequest{Name: "default", Atespace: as})
	if err != nil {
		t.Fatalf("GetAtespaceAccessPolicy: %v", err)
	}
	if diff := cmp.Diff(created, got, protocmp.Transform()); diff != "" {
		t.Errorf("GetAtespaceAccessPolicy (-created +got):\n%s", diff)
	}
}

// Getting the access policy of an atespace that has none fails with
// NOT_FOUND.
func TestGetAtespaceAccessPolicy_NotFound(t *testing.T) {
	t.Parallel()
	h := harness.New(t)
	as := &ateapi.ObjectRef{Name: h.CreateAtespace("team-a")}

	_, err := h.Control.GetAtespaceAccessPolicy(t.Context(), &ateapi.GetAtespaceAccessPolicyRequest{Name: "default", Atespace: as})
	if status.Code(err) != codes.NotFound {
		t.Errorf("GetAtespaceAccessPolicy for an atespace with none = %v, want NotFound", err)
	}
}

// Getting an access policy with an invalid atespace name fails with
// INVALID_ARGUMENT and the error names the invalid field.
func TestGetAtespaceAccessPolicy_ValidationError(t *testing.T) {
	t.Parallel()
	h := harness.New(t)

	_, err := h.Control.GetAtespaceAccessPolicy(t.Context(), &ateapi.GetAtespaceAccessPolicyRequest{Name: "default", Atespace: &ateapi.ObjectRef{Name: "Not_A_Valid_Name"}})
	if status.Code(err) != codes.InvalidArgument {
		t.Errorf("GetAtespaceAccessPolicy with an invalid atespace name = %v, want InvalidArgument", err)
	}
	if msg := status.Convert(err).Message(); !strings.HasPrefix(msg, "atespace.name: Invalid value") {
		t.Errorf("GetAtespaceAccessPolicy error %q does not start with %q", msg, "atespace.name: Invalid value")
	}
}

// After an atespace with an access policy is deleted, getting its access
// policy fails with NOT_FOUND. An atespace created again under the same name
// has no access policy either: getting it fails with NOT_FOUND.
func TestGetAtespaceAccessPolicy_AtespaceDeleted(t *testing.T) {
	t.Parallel()
	h := harness.New(t)
	as := &ateapi.ObjectRef{Name: h.CreateAtespace("team-a")}
	if _, err := h.Control.CreateAtespaceAccessPolicy(t.Context(), &ateapi.CreateAtespaceAccessPolicyRequest{Atespace: as, AccessPolicy: accessPolicySpec()}); err != nil {
		t.Fatalf("CreateAtespaceAccessPolicy: %v", err)
	}

	if _, err := h.Control.DeleteAtespace(t.Context(), &ateapi.DeleteAtespaceRequest{Atespace: as}); err != nil {
		t.Fatalf("DeleteAtespace: %v", err)
	}
	_, err := h.Control.GetAtespaceAccessPolicy(t.Context(), &ateapi.GetAtespaceAccessPolicyRequest{Name: "default", Atespace: as})
	if status.Code(err) != codes.NotFound {
		t.Errorf("GetAtespaceAccessPolicy of a deleted atespace = %v, want NotFound", err)
	}

	h.CreateAtespace(as.GetName())
	_, err = h.Control.GetAtespaceAccessPolicy(t.Context(), &ateapi.GetAtespaceAccessPolicyRequest{Name: "default", Atespace: as})
	if status.Code(err) != codes.NotFound {
		t.Errorf("GetAtespaceAccessPolicy of an atespace recreated under the same name = %v, want NotFound", err)
	}
}

// Getting an atespace's access policy as a principal it does not name fails
// with PERMISSION_DENIED, as does getting the access policy of an atespace
// that does not exist. Granted the viewer role, then the editor role, then
// the owner role, by that policy, the principal eventually gets it (OK) each
// time.
func TestGetAtespaceAccessPolicy_Authorization(t *testing.T) {
	t.Parallel()
	h := harness.New(t)
	as := &ateapi.ObjectRef{Name: h.CreateAtespace("team-a")}
	alice := h.ClientAs("alice")
	get := func() error {
		_, err := alice.GetAtespaceAccessPolicy(t.Context(), &ateapi.GetAtespaceAccessPolicyRequest{Name: "default", Atespace: as})
		return err
	}

	setAtespaceBinding(t, h, as, "viewer", harness.Member("bob"))
	if err := get(); status.Code(err) != codes.PermissionDenied {
		t.Errorf("GetAtespaceAccessPolicy holding no role = %v, want PermissionDenied", err)
	}
	if _, err := alice.GetAtespaceAccessPolicy(t.Context(), &ateapi.GetAtespaceAccessPolicyRequest{Name: "default", Atespace: &ateapi.ObjectRef{Name: "team-missing"}}); status.Code(err) != codes.PermissionDenied {
		t.Errorf("GetAtespaceAccessPolicy of a missing atespace holding no role = %v, want PermissionDenied", err)
	}
	for _, role := range []string{"viewer", "editor", "owner"} {
		setAtespaceBinding(t, h, as, role, harness.Member("alice"))
		eventuallyAllowed(t, h, fmt.Sprintf("GetAtespaceAccessPolicy holding %s", role), codes.OK, get)
	}
}

// Updates the bindings of an existing access policy, sending it as read. The
// result, and a later Get, is the resource as read with that field changed
// and a higher version.
func TestUpdateAtespaceAccessPolicy(t *testing.T) {
	t.Parallel()
	h := harness.New(t)
	as := &ateapi.ObjectRef{Name: h.CreateAtespace("team-a")}
	before, err := h.Control.CreateAtespaceAccessPolicy(t.Context(), &ateapi.CreateAtespaceAccessPolicyRequest{Atespace: as, AccessPolicy: accessPolicySpec()})
	if err != nil {
		t.Fatalf("CreateAtespaceAccessPolicy: %v", err)
	}
	bindings := []*ateapi.Binding{{Role: "editor", Members: []string{harness.Member("bob")}}}

	toUpdate := mutated(before, func(p *ateapi.AccessPolicy) {
		p.Bindings = bindings
	})
	updated, err := h.Control.UpdateAtespaceAccessPolicy(t.Context(), &ateapi.UpdateAtespaceAccessPolicyRequest{Atespace: as, AccessPolicy: toUpdate})
	if err != nil {
		t.Fatalf("UpdateAtespaceAccessPolicy: %v", err)
	}
	want := mutated(before, func(p *ateapi.AccessPolicy) {
		p.Bindings = bindings
	})
	if diff := cmp.Diff(want, updated, protocmp.Transform(), ignoreVersion, ignoreUpdateTime); diff != "" {
		t.Errorf("updated access policy (-want +got):\n%s", diff)
	}
	if got, was := updated.GetMetadata().GetVersion(), before.GetMetadata().GetVersion(); got <= was {
		t.Errorf("updated access policy has version %d, want higher than %d", got, was)
	}
	got, err := h.Control.GetAtespaceAccessPolicy(t.Context(), &ateapi.GetAtespaceAccessPolicyRequest{Name: "default", Atespace: as})
	if err != nil {
		t.Fatalf("GetAtespaceAccessPolicy: %v", err)
	}
	if diff := cmp.Diff(updated, got, protocmp.Transform()); diff != "" {
		t.Errorf("GetAtespaceAccessPolicy after update (-updated +got):\n%s", diff)
	}
}

// Updating the access policy of an atespace that has none fails with
// NOT_FOUND.
func TestUpdateAtespaceAccessPolicy_NotFound(t *testing.T) {
	t.Parallel()
	h := harness.New(t)
	as := &ateapi.ObjectRef{Name: h.CreateAtespace("team-a")}
	policy := accessPolicySpec()
	policy.Metadata.Uid, policy.Metadata.Version = foreignUID, 1

	_, err := h.Control.UpdateAtespaceAccessPolicy(t.Context(), &ateapi.UpdateAtespaceAccessPolicyRequest{Atespace: as, AccessPolicy: policy})
	if status.Code(err) != codes.NotFound {
		t.Errorf("UpdateAtespaceAccessPolicy for an atespace with none = %v, want NotFound", err)
	}
}

// Updating an access policy with the wrong UID fails with ABORTED, and with
// the right UID but the wrong version fails with ABORTED; both leave it
// unchanged. Updating it without a UID or a version fails with
// INVALID_ARGUMENT.
func TestUpdateAtespaceAccessPolicy_WithPreconditions(t *testing.T) {
	t.Parallel()
	h := harness.New(t)
	as := &ateapi.ObjectRef{Name: h.CreateAtespace("team-a")}
	before, err := h.Control.CreateAtespaceAccessPolicy(t.Context(), &ateapi.CreateAtespaceAccessPolicyRequest{Atespace: as, AccessPolicy: accessPolicySpec()})
	if err != nil {
		t.Fatalf("CreateAtespaceAccessPolicy: %v", err)
	}
	update := func(uid string, version int64) error {
		toUpdate := mutated(before, func(p *ateapi.AccessPolicy) {
			p.Metadata.Uid, p.Metadata.Version = uid, version
			p.Bindings = []*ateapi.Binding{{Role: "editor", Members: []string{harness.Member("bob")}}}
		})
		_, err := h.Control.UpdateAtespaceAccessPolicy(t.Context(), &ateapi.UpdateAtespaceAccessPolicyRequest{Atespace: as, AccessPolicy: toUpdate})
		return err
	}

	if err := update(foreignUID, before.GetMetadata().GetVersion()); status.Code(err) != codes.Aborted {
		t.Errorf("UpdateAtespaceAccessPolicy with the wrong uid = %v, want Aborted", err)
	}
	if err := update(before.GetMetadata().GetUid(), before.GetMetadata().GetVersion()+1); status.Code(err) != codes.Aborted {
		t.Errorf("UpdateAtespaceAccessPolicy with the right uid and the wrong version = %v, want Aborted", err)
	}
	got, err := h.Control.GetAtespaceAccessPolicy(t.Context(), &ateapi.GetAtespaceAccessPolicyRequest{Name: "default", Atespace: as})
	if err != nil {
		t.Fatalf("GetAtespaceAccessPolicy: %v", err)
	}
	if diff := cmp.Diff(before, got, protocmp.Transform()); diff != "" {
		t.Errorf("access policy after refused updates (-want +got):\n%s", diff)
	}
	if err := update("", 0); status.Code(err) != codes.InvalidArgument {
		t.Errorf("UpdateAtespaceAccessPolicy without a uid or version = %v, want InvalidArgument", err)
	}
}

// Updating an access policy with an invalid atespace name fails with
// INVALID_ARGUMENT and the error names the invalid field.
func TestUpdateAtespaceAccessPolicy_ValidationError(t *testing.T) {
	t.Parallel()
	h := harness.New(t)
	policy := accessPolicySpec()
	policy.Metadata.Uid, policy.Metadata.Version = foreignUID, 1

	_, err := h.Control.UpdateAtespaceAccessPolicy(t.Context(), &ateapi.UpdateAtespaceAccessPolicyRequest{
		Atespace:     &ateapi.ObjectRef{Name: "Not_A_Valid_Name"},
		AccessPolicy: policy,
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Errorf("UpdateAtespaceAccessPolicy with an invalid atespace name = %v, want InvalidArgument", err)
	}
	if msg := status.Convert(err).Message(); !strings.HasPrefix(msg, "atespace.name: Invalid value") {
		t.Errorf("UpdateAtespaceAccessPolicy error %q does not start with %q", msg, "atespace.name: Invalid value")
	}
}

// Updating an atespace's access policy as a principal it does not name fails
// with PERMISSION_DENIED, as does updating the access policy of an atespace
// that does not exist. Granted the viewer role, then the editor role, by
// that policy, the principal still fails with PERMISSION_DENIED. Each
// refused update leaves the policy unchanged. Granted the owner role, the
// principal eventually updates it (OK).
func TestUpdateAtespaceAccessPolicy_Authorization(t *testing.T) {
	t.Parallel()
	h := harness.New(t)
	as := &ateapi.ObjectRef{Name: h.CreateAtespace("team-a")}
	alice := h.ClientAs("alice")
	update := func(policy *ateapi.AccessPolicy) error {
		toUpdate := mutated(policy, func(p *ateapi.AccessPolicy) {
			p.Bindings = append(p.Bindings, &ateapi.Binding{Role: "editor", Members: []string{harness.Member("carol")}})
		})
		_, err := alice.UpdateAtespaceAccessPolicy(t.Context(), &ateapi.UpdateAtespaceAccessPolicyRequest{Atespace: as, AccessPolicy: toUpdate})
		return err
	}
	refusedUpdate := func(holding string, before *ateapi.AccessPolicy) {
		t.Helper()
		if err := update(before); status.Code(err) != codes.PermissionDenied {
			t.Errorf("UpdateAtespaceAccessPolicy holding %s = %v, want PermissionDenied", holding, err)
		}
		after, err := h.Control.GetAtespaceAccessPolicy(t.Context(), &ateapi.GetAtespaceAccessPolicyRequest{Name: "default", Atespace: as})
		if err != nil {
			t.Fatalf("GetAtespaceAccessPolicy: %v", err)
		}
		if diff := cmp.Diff(before, after, protocmp.Transform()); diff != "" {
			t.Errorf("access policy after a refused update holding %s (-want +got):\n%s", holding, diff)
		}
	}

	refusedUpdate("no role", setAtespaceBinding(t, h, as, "viewer", harness.Member("bob")))
	missingPolicy := accessPolicySpec()
	missingPolicy.Metadata.Uid, missingPolicy.Metadata.Version = foreignUID, 1
	if _, err := alice.UpdateAtespaceAccessPolicy(t.Context(), &ateapi.UpdateAtespaceAccessPolicyRequest{Atespace: &ateapi.ObjectRef{Name: "team-missing"}, AccessPolicy: missingPolicy}); status.Code(err) != codes.PermissionDenied {
		t.Errorf("UpdateAtespaceAccessPolicy of a missing atespace holding no role = %v, want PermissionDenied", err)
	}
	refusedUpdate("viewer", setAtespaceBinding(t, h, as, "viewer", harness.Member("alice")))
	refusedUpdate("editor", setAtespaceBinding(t, h, as, "editor", harness.Member("alice")))
	policy := setAtespaceBinding(t, h, as, "owner", harness.Member("alice"))
	eventuallyAllowed(t, h, "UpdateAtespaceAccessPolicy holding owner", codes.OK, func() error { return update(policy) })
}

// A principal granted the viewer role by an atespace's access policy
// eventually gets the atespace (OK). After the admin updates the policy to
// no longer name the principal, getting the atespace eventually fails with
// PERMISSION_DENIED.
func TestUpdateAtespaceAccessPolicy_RevokesAccess(t *testing.T) {
	t.Parallel()
	h := harness.New(t)
	as := &ateapi.ObjectRef{Name: h.CreateAtespace("team-a")}
	alice := h.ClientAs("alice")
	get := func() error {
		_, err := alice.GetAtespace(t.Context(), &ateapi.GetAtespaceRequest{Atespace: as})
		return err
	}
	setAtespaceBinding(t, h, as, "viewer", harness.Member("alice"))
	eventuallyAllowed(t, h, "GetAtespace holding viewer", codes.OK, get)

	setAtespaceBinding(t, h, as, "viewer", harness.Member("bob"))
	h.Eventually("GetAtespace to be denied once the policy no longer names the principal", func() bool {
		return status.Code(get()) == codes.PermissionDenied
	})
}

// A principal granted the owner role by an atespace's access policy
// eventually updates that policy (OK). After the admin changes the
// principal's binding to the viewer role, deleting the atespace with a UID
// that can't match, so an allowed delete changes nothing, eventually fails
// with PERMISSION_DENIED and leaves it unchanged, while getting it still
// succeeds (OK).
func TestUpdateAtespaceAccessPolicy_DowngradesAccess(t *testing.T) {
	t.Parallel()
	h := harness.New(t)
	as := &ateapi.ObjectRef{Name: h.CreateAtespace("team-a")}
	alice := h.ClientAs("alice")
	policy := setAtespaceBinding(t, h, as, "owner", harness.Member("alice"))
	eventuallyAllowed(t, h, "UpdateAtespaceAccessPolicy holding owner", codes.OK, func() error {
		toUpdate := mutated(policy, func(p *ateapi.AccessPolicy) {
			p.Bindings = append(p.Bindings, &ateapi.Binding{Role: "viewer", Members: []string{harness.Member("carol")}})
		})
		_, err := alice.UpdateAtespaceAccessPolicy(t.Context(), &ateapi.UpdateAtespaceAccessPolicyRequest{Atespace: as, AccessPolicy: toUpdate})
		return err
	})

	setAtespaceBinding(t, h, as, "viewer", harness.Member("alice"))
	before, err := h.Control.GetAtespace(t.Context(), &ateapi.GetAtespaceRequest{Atespace: as})
	if err != nil {
		t.Fatalf("GetAtespace: %v", err)
	}
	h.Eventually("DeleteAtespace to be denied once the principal is downgraded to viewer", func() bool {
		_, err := alice.DeleteAtespace(t.Context(), &ateapi.DeleteAtespaceRequest{Atespace: as, Options: &ateapi.DeleteOptions{Uid: foreignUID}})
		return status.Code(err) == codes.PermissionDenied
	})
	after, err := h.Control.GetAtespace(t.Context(), &ateapi.GetAtespaceRequest{Atespace: as})
	if err != nil {
		t.Fatalf("GetAtespace after a refused delete: %v", err)
	}
	if diff := cmp.Diff(before, after, protocmp.Transform()); diff != "" {
		t.Errorf("atespace after a refused delete (-want +got):\n%s", diff)
	}
	if _, err := alice.GetAtespace(t.Context(), &ateapi.GetAtespaceRequest{Atespace: as}); status.Code(err) != codes.OK {
		t.Errorf("GetAtespace holding viewer = %v, want OK", err)
	}
}

// An atespace's access policy grants the viewer role to 250 principals, and
// each of them eventually gets the atespace (OK). After the admin updates
// the policy to name only the first of them, the first still gets the
// atespace (OK), and each of the other 249 eventually fails with
// PERMISSION_DENIED. 250 exceeds the 100 tuples ate-api writes to OpenFGA per
// request, so both updates span several writes.
func TestUpdateAtespaceAccessPolicy_ManyMembers(t *testing.T) {
	t.Parallel()
	h := harness.New(t)
	as := &ateapi.ObjectRef{Name: h.CreateAtespace("team-a")}
	var members []string
	var clients []ateapi.ControlClient
	for i := range 250 {
		subject := fmt.Sprintf("member-%03d", i)
		members = append(members, harness.Member(subject))
		clients = append(clients, h.ClientAs(subject))
	}
	get := func(c ateapi.ControlClient) error {
		_, err := c.GetAtespace(t.Context(), &ateapi.GetAtespaceRequest{Atespace: as})
		return err
	}
	policy, err := h.Control.CreateAtespaceAccessPolicy(t.Context(), &ateapi.CreateAtespaceAccessPolicyRequest{Atespace: as, AccessPolicy: &ateapi.AccessPolicy{
		Metadata: &ateapi.ResourceMetadata{Name: "default"},
		Bindings: []*ateapi.Binding{{Role: "viewer", Members: members}},
	}})
	if err != nil {
		t.Fatalf("CreateAtespaceAccessPolicy: %v", err)
	}
	for i, c := range clients {
		eventuallyAllowed(t, h, fmt.Sprintf("GetAtespace as %s", members[i]), codes.OK, func() error { return get(c) })
	}

	toUpdate := mutated(policy, func(p *ateapi.AccessPolicy) {
		p.Bindings = []*ateapi.Binding{{Role: "viewer", Members: members[:1]}}
	})
	if _, err := h.Control.UpdateAtespaceAccessPolicy(t.Context(), &ateapi.UpdateAtespaceAccessPolicyRequest{Atespace: as, AccessPolicy: toUpdate}); err != nil {
		t.Fatalf("UpdateAtespaceAccessPolicy: %v", err)
	}
	if err := get(clients[0]); status.Code(err) != codes.OK {
		t.Errorf("GetAtespace as %s, still named = %v, want OK", members[0], err)
	}
	for i, c := range clients[1:] {
		h.Eventually(fmt.Sprintf("GetAtespace as %s to be denied once removed", members[i+1]), func() bool {
			return status.Code(get(c)) == codes.PermissionDenied
		})
	}
}

// Deletes an existing access policy. The response is the deleted resource,
// and a later Get fails with NOT_FOUND.
func TestDeleteAtespaceAccessPolicy(t *testing.T) {
	t.Parallel()
	h := harness.New(t)
	as := &ateapi.ObjectRef{Name: h.CreateAtespace("team-a")}
	created, err := h.Control.CreateAtespaceAccessPolicy(t.Context(), &ateapi.CreateAtespaceAccessPolicyRequest{Atespace: as, AccessPolicy: accessPolicySpec()})
	if err != nil {
		t.Fatalf("CreateAtespaceAccessPolicy: %v", err)
	}

	deleted, err := h.Control.DeleteAtespaceAccessPolicy(t.Context(), &ateapi.DeleteAtespaceAccessPolicyRequest{Name: "default", Atespace: as})
	if err != nil {
		t.Fatalf("DeleteAtespaceAccessPolicy: %v", err)
	}
	if diff := cmp.Diff(created, deleted, protocmp.Transform(), ignoreDeleteTime); diff != "" {
		t.Errorf("DeleteAtespaceAccessPolicy response (-created +deleted):\n%s", diff)
	}
	if deleted.GetMetadata().GetDeleteTime() == nil {
		t.Error("DeleteAtespaceAccessPolicy response has no delete_time")
	}
	if _, err := h.Control.GetAtespaceAccessPolicy(t.Context(), &ateapi.GetAtespaceAccessPolicyRequest{Name: "default", Atespace: as}); status.Code(err) != codes.NotFound {
		t.Errorf("GetAtespaceAccessPolicy after delete = %v, want NotFound", err)
	}
}

// Deleting the access policy of an atespace that has none fails with
// NOT_FOUND.
func TestDeleteAtespaceAccessPolicy_NotFound(t *testing.T) {
	t.Parallel()
	h := harness.New(t)
	as := &ateapi.ObjectRef{Name: h.CreateAtespace("team-a")}

	_, err := h.Control.DeleteAtespaceAccessPolicy(t.Context(), &ateapi.DeleteAtespaceAccessPolicyRequest{Name: "default", Atespace: as})
	if status.Code(err) != codes.NotFound {
		t.Errorf("DeleteAtespaceAccessPolicy for an atespace with none = %v, want NotFound", err)
	}
}

// Deleting an access policy with the wrong UID, with only the wrong version, or
// with the right UID but the wrong version fails with ABORTED and leaves it
// unchanged. With the right UID and version the delete succeeds.
func TestDeleteAtespaceAccessPolicy_WithPreconditions(t *testing.T) {
	t.Parallel()
	h := harness.New(t)
	as := &ateapi.ObjectRef{Name: h.CreateAtespace("team-a")}
	created, err := h.Control.CreateAtespaceAccessPolicy(t.Context(), &ateapi.CreateAtespaceAccessPolicyRequest{Atespace: as, AccessPolicy: accessPolicySpec()})
	if err != nil {
		t.Fatalf("CreateAtespaceAccessPolicy: %v", err)
	}
	uid, version := created.GetMetadata().GetUid(), created.GetMetadata().GetVersion()

	_, err = h.Control.DeleteAtespaceAccessPolicy(t.Context(), &ateapi.DeleteAtespaceAccessPolicyRequest{Name: "default", Atespace: as, Options: &ateapi.DeleteOptions{Uid: foreignUID}})
	if status.Code(err) != codes.Aborted {
		t.Errorf("DeleteAtespaceAccessPolicy with the wrong uid = %v, want Aborted", err)
	}
	_, err = h.Control.DeleteAtespaceAccessPolicy(t.Context(), &ateapi.DeleteAtespaceAccessPolicyRequest{Name: "default", Atespace: as, Options: &ateapi.DeleteOptions{Version: version + 1}})
	if status.Code(err) != codes.Aborted {
		t.Errorf("DeleteAtespaceAccessPolicy with only the wrong version = %v, want Aborted", err)
	}
	_, err = h.Control.DeleteAtespaceAccessPolicy(t.Context(), &ateapi.DeleteAtespaceAccessPolicyRequest{Name: "default", Atespace: as, Options: &ateapi.DeleteOptions{Uid: uid, Version: version + 1}})
	if status.Code(err) != codes.Aborted {
		t.Errorf("DeleteAtespaceAccessPolicy with the right uid and the wrong version = %v, want Aborted", err)
	}
	got, err := h.Control.GetAtespaceAccessPolicy(t.Context(), &ateapi.GetAtespaceAccessPolicyRequest{Name: "default", Atespace: as})
	if err != nil {
		t.Fatalf("GetAtespaceAccessPolicy after refused deletes: %v", err)
	}
	if diff := cmp.Diff(created, got, protocmp.Transform()); diff != "" {
		t.Errorf("access policy after refused deletes (-want +got):\n%s", diff)
	}

	if _, err := h.Control.DeleteAtespaceAccessPolicy(t.Context(), &ateapi.DeleteAtespaceAccessPolicyRequest{Name: "default", Atespace: as, Options: &ateapi.DeleteOptions{Uid: uid, Version: version}}); err != nil {
		t.Errorf("DeleteAtespaceAccessPolicy with the right uid and version: %v", err)
	}
}

// Deleting an access policy with an invalid atespace name fails with
// INVALID_ARGUMENT and the error names the invalid field.
func TestDeleteAtespaceAccessPolicy_ValidationError(t *testing.T) {
	t.Parallel()
	h := harness.New(t)

	_, err := h.Control.DeleteAtespaceAccessPolicy(t.Context(), &ateapi.DeleteAtespaceAccessPolicyRequest{Name: "default", Atespace: &ateapi.ObjectRef{Name: "Not_A_Valid_Name"}})
	if status.Code(err) != codes.InvalidArgument {
		t.Errorf("DeleteAtespaceAccessPolicy with an invalid atespace name = %v, want InvalidArgument", err)
	}
	if msg := status.Convert(err).Message(); !strings.HasPrefix(msg, "atespace.name: Invalid value") {
		t.Errorf("DeleteAtespaceAccessPolicy error %q does not start with %q", msg, "atespace.name: Invalid value")
	}
}

// Deleting an atespace's access policy as a principal it does not name fails
// with PERMISSION_DENIED, as does deleting the access policy of an atespace
// that does not exist. Granted the viewer role, then the editor role, by
// that policy, the principal still fails with PERMISSION_DENIED. Each
// refused delete leaves the policy unchanged. Granted the owner role, the
// principal eventually deletes it (OK).
func TestDeleteAtespaceAccessPolicy_Authorization(t *testing.T) {
	t.Parallel()
	h := harness.New(t)
	as := &ateapi.ObjectRef{Name: h.CreateAtespace("team-a")}
	alice := h.ClientAs("alice")
	remove := func() error {
		_, err := alice.DeleteAtespaceAccessPolicy(t.Context(), &ateapi.DeleteAtespaceAccessPolicyRequest{Name: "default", Atespace: as})
		return err
	}
	refusedDelete := func(holding string, before *ateapi.AccessPolicy) {
		t.Helper()
		if err := remove(); status.Code(err) != codes.PermissionDenied {
			t.Errorf("DeleteAtespaceAccessPolicy holding %s = %v, want PermissionDenied", holding, err)
		}
		after, err := h.Control.GetAtespaceAccessPolicy(t.Context(), &ateapi.GetAtespaceAccessPolicyRequest{Name: "default", Atespace: as})
		if err != nil {
			t.Fatalf("GetAtespaceAccessPolicy after a refused delete holding %s: %v", holding, err)
		}
		if diff := cmp.Diff(before, after, protocmp.Transform()); diff != "" {
			t.Errorf("access policy after a refused delete holding %s (-want +got):\n%s", holding, diff)
		}
	}

	refusedDelete("no role", setAtespaceBinding(t, h, as, "viewer", harness.Member("bob")))
	if _, err := alice.DeleteAtespaceAccessPolicy(t.Context(), &ateapi.DeleteAtespaceAccessPolicyRequest{Name: "default", Atespace: &ateapi.ObjectRef{Name: "team-missing"}}); status.Code(err) != codes.PermissionDenied {
		t.Errorf("DeleteAtespaceAccessPolicy of a missing atespace holding no role = %v, want PermissionDenied", err)
	}
	refusedDelete("viewer", setAtespaceBinding(t, h, as, "viewer", harness.Member("alice")))
	refusedDelete("editor", setAtespaceBinding(t, h, as, "editor", harness.Member("alice")))
	setAtespaceBinding(t, h, as, "owner", harness.Member("alice"))
	eventuallyAllowed(t, h, "DeleteAtespaceAccessPolicy holding owner", codes.OK, remove)
}

// A principal granted the viewer role by an atespace's access policy
// eventually gets the atespace (OK). After the admin deletes the policy,
// getting the atespace eventually fails with PERMISSION_DENIED.
func TestDeleteAtespaceAccessPolicy_RevokesAccess(t *testing.T) {
	t.Parallel()
	h := harness.New(t)
	as := &ateapi.ObjectRef{Name: h.CreateAtespace("team-a")}
	alice := h.ClientAs("alice")
	get := func() error {
		_, err := alice.GetAtespace(t.Context(), &ateapi.GetAtespaceRequest{Atespace: as})
		return err
	}
	setAtespaceBinding(t, h, as, "viewer", harness.Member("alice"))
	eventuallyAllowed(t, h, "GetAtespace holding viewer", codes.OK, get)

	if _, err := h.Control.DeleteAtespaceAccessPolicy(t.Context(), &ateapi.DeleteAtespaceAccessPolicyRequest{Name: "default", Atespace: as}); err != nil {
		t.Fatalf("DeleteAtespaceAccessPolicy: %v", err)
	}
	h.Eventually("GetAtespace to be denied once the policy is deleted", func() bool {
		return status.Code(get()) == codes.PermissionDenied
	})
}

// Creates the global access policy, sending output-only metadata, and verifies
// that the whole resource has the expected shape: ate-api ignores what was
// sent and assigns its own.
func TestCreateGlobalAccessPolicy(t *testing.T) {
	t.Parallel()
	h := harness.New(t)

	in := accessPolicySpec()
	// The caller sends output-only fields, which ate-api ignores.
	setOutputOnlyMetadata(in.Metadata)
	created, err := h.Control.CreateGlobalAccessPolicy(t.Context(), &ateapi.CreateGlobalAccessPolicyRequest{AccessPolicy: in})
	if err != nil {
		t.Fatalf("CreateGlobalAccessPolicy: %v", err)
	}
	want := &ateapi.AccessPolicy{
		Metadata: &ateapi.ResourceMetadata{Name: "default"},
		Bindings: []*ateapi.Binding{{Role: "viewer", Members: []string{harness.Member("alice")}}},
	}
	if diff := cmp.Diff(want, created, protocmp.Transform(), ignoreCreatedMetadata); diff != "" {
		t.Errorf("created global access policy (-want +got):\n%s", diff)
	}
	assertAssignedMetadata(t, created.GetMetadata())
}

// Creating the global access policy when it exists fails with ALREADY_EXISTS
// and leaves the existing one unchanged.
func TestCreateGlobalAccessPolicy_AlreadyExists(t *testing.T) {
	t.Parallel()
	h := harness.New(t)
	created, err := h.Control.CreateGlobalAccessPolicy(t.Context(), &ateapi.CreateGlobalAccessPolicyRequest{AccessPolicy: accessPolicySpec()})
	if err != nil {
		t.Fatalf("CreateGlobalAccessPolicy: %v", err)
	}

	_, err = h.Control.CreateGlobalAccessPolicy(t.Context(), &ateapi.CreateGlobalAccessPolicyRequest{AccessPolicy: accessPolicySpec()})
	if status.Code(err) != codes.AlreadyExists {
		t.Errorf("CreateGlobalAccessPolicy when it exists = %v, want AlreadyExists", err)
	}
	got, err := h.Control.GetGlobalAccessPolicy(t.Context(), &ateapi.GetGlobalAccessPolicyRequest{Name: "default"})
	if err != nil {
		t.Fatalf("GetGlobalAccessPolicy: %v", err)
	}
	if diff := cmp.Diff(created, got, protocmp.Transform()); diff != "" {
		t.Errorf("global access policy after a refused create (-want +got):\n%s", diff)
	}
}

// Creating the global access policy with a name other than "default" fails
// with INVALID_ARGUMENT and the error names the invalid field.
func TestCreateGlobalAccessPolicy_ValidationError(t *testing.T) {
	t.Parallel()
	h := harness.New(t)
	policy := accessPolicySpec()
	policy.Metadata.Name = "other"

	_, err := h.Control.CreateGlobalAccessPolicy(t.Context(), &ateapi.CreateGlobalAccessPolicyRequest{AccessPolicy: policy})
	if status.Code(err) != codes.InvalidArgument {
		t.Errorf("CreateGlobalAccessPolicy named %q = %v, want InvalidArgument", policy.GetMetadata().GetName(), err)
	}
	if msg := status.Convert(err).Message(); !strings.HasPrefix(msg, "access_policy.metadata.name: Invalid value") {
		t.Errorf("CreateGlobalAccessPolicy error %q does not start with %q", msg, "access_policy.metadata.name: Invalid value")
	}
}

// Creating the global access policy as a principal no access policy names
// fails with PERMISSION_DENIED, and no policy is created: getting it fails
// with NOT_FOUND. Once the admin creates the global policy, granting the
// principal the viewer role, the principal still fails with
// PERMISSION_DENIED. Granted the owner role, the principal is eventually
// allowed, and fails with ALREADY_EXISTS because the policy exists.
func TestCreateGlobalAccessPolicy_Authorization(t *testing.T) {
	t.Parallel()
	h := harness.New(t)
	alice := h.ClientAs("alice")
	create := func() error {
		_, err := alice.CreateGlobalAccessPolicy(t.Context(), &ateapi.CreateGlobalAccessPolicyRequest{AccessPolicy: accessPolicySpec()})
		return err
	}

	if err := create(); status.Code(err) != codes.PermissionDenied {
		t.Errorf("CreateGlobalAccessPolicy holding no role = %v, want PermissionDenied", err)
	}
	if _, err := h.Control.GetGlobalAccessPolicy(t.Context(), &ateapi.GetGlobalAccessPolicyRequest{Name: "default"}); status.Code(err) != codes.NotFound {
		t.Errorf("GetGlobalAccessPolicy after a refused create = %v, want NotFound", err)
	}
	setGlobalBinding(t, h, "viewer", harness.Member("alice"))
	if err := create(); status.Code(err) != codes.PermissionDenied {
		t.Errorf("CreateGlobalAccessPolicy holding viewer = %v, want PermissionDenied", err)
	}
	setGlobalBinding(t, h, "owner", harness.Member("alice"))
	eventuallyAllowed(t, h, "CreateGlobalAccessPolicy holding owner", codes.AlreadyExists, create)
}

// Getting the global access policy returns exactly the resource
// CreateGlobalAccessPolicy returned.
func TestGetGlobalAccessPolicy(t *testing.T) {
	t.Parallel()
	h := harness.New(t)
	created, err := h.Control.CreateGlobalAccessPolicy(t.Context(), &ateapi.CreateGlobalAccessPolicyRequest{AccessPolicy: accessPolicySpec()})
	if err != nil {
		t.Fatalf("CreateGlobalAccessPolicy: %v", err)
	}

	got, err := h.Control.GetGlobalAccessPolicy(t.Context(), &ateapi.GetGlobalAccessPolicyRequest{Name: "default"})
	if err != nil {
		t.Fatalf("GetGlobalAccessPolicy: %v", err)
	}
	if diff := cmp.Diff(created, got, protocmp.Transform()); diff != "" {
		t.Errorf("GetGlobalAccessPolicy (-created +got):\n%s", diff)
	}
}

// Getting the global access policy before it is created fails with
// NOT_FOUND.
func TestGetGlobalAccessPolicy_NotFound(t *testing.T) {
	t.Parallel()
	h := harness.New(t)

	_, err := h.Control.GetGlobalAccessPolicy(t.Context(), &ateapi.GetGlobalAccessPolicyRequest{Name: "default"})
	if status.Code(err) != codes.NotFound {
		t.Errorf("GetGlobalAccessPolicy before it is created = %v, want NotFound", err)
	}
}

// Getting the global access policy as a principal no access policy names
// fails with PERMISSION_DENIED, both before the policy exists and after the
// admin creates it without naming the principal. Granted the viewer role,
// then the owner role, by that policy, the principal eventually gets it (OK)
// each time.
func TestGetGlobalAccessPolicy_Authorization(t *testing.T) {
	t.Parallel()
	h := harness.New(t)
	alice := h.ClientAs("alice")
	get := func() error {
		_, err := alice.GetGlobalAccessPolicy(t.Context(), &ateapi.GetGlobalAccessPolicyRequest{Name: "default"})
		return err
	}

	if err := get(); status.Code(err) != codes.PermissionDenied {
		t.Errorf("GetGlobalAccessPolicy holding no role, before the policy exists = %v, want PermissionDenied", err)
	}
	setGlobalBinding(t, h, "viewer", harness.Member("bob"))
	if err := get(); status.Code(err) != codes.PermissionDenied {
		t.Errorf("GetGlobalAccessPolicy holding no role = %v, want PermissionDenied", err)
	}
	for _, role := range []string{"viewer", "owner"} {
		setGlobalBinding(t, h, role, harness.Member("alice"))
		eventuallyAllowed(t, h, fmt.Sprintf("GetGlobalAccessPolicy holding %s", role), codes.OK, get)
	}
}

// Updates the bindings of the global access policy, sending it as read. The
// result, and a later Get, is the resource as read with that field changed
// and a higher version.
func TestUpdateGlobalAccessPolicy(t *testing.T) {
	t.Parallel()
	h := harness.New(t)
	before, err := h.Control.CreateGlobalAccessPolicy(t.Context(), &ateapi.CreateGlobalAccessPolicyRequest{AccessPolicy: accessPolicySpec()})
	if err != nil {
		t.Fatalf("CreateGlobalAccessPolicy: %v", err)
	}
	bindings := []*ateapi.Binding{{Role: "owner", Members: []string{harness.Member("bob")}}}

	toUpdate := mutated(before, func(p *ateapi.AccessPolicy) {
		p.Bindings = bindings
	})
	updated, err := h.Control.UpdateGlobalAccessPolicy(t.Context(), &ateapi.UpdateGlobalAccessPolicyRequest{AccessPolicy: toUpdate})
	if err != nil {
		t.Fatalf("UpdateGlobalAccessPolicy: %v", err)
	}
	want := mutated(before, func(p *ateapi.AccessPolicy) {
		p.Bindings = bindings
	})
	if diff := cmp.Diff(want, updated, protocmp.Transform(), ignoreVersion, ignoreUpdateTime); diff != "" {
		t.Errorf("updated global access policy (-want +got):\n%s", diff)
	}
	if got, was := updated.GetMetadata().GetVersion(), before.GetMetadata().GetVersion(); got <= was {
		t.Errorf("updated global access policy has version %d, want higher than %d", got, was)
	}
	got, err := h.Control.GetGlobalAccessPolicy(t.Context(), &ateapi.GetGlobalAccessPolicyRequest{Name: "default"})
	if err != nil {
		t.Fatalf("GetGlobalAccessPolicy: %v", err)
	}
	if diff := cmp.Diff(updated, got, protocmp.Transform()); diff != "" {
		t.Errorf("GetGlobalAccessPolicy after update (-updated +got):\n%s", diff)
	}
}

// Updating the global access policy before it is created fails with
// NOT_FOUND.
func TestUpdateGlobalAccessPolicy_NotFound(t *testing.T) {
	t.Parallel()
	h := harness.New(t)
	policy := accessPolicySpec()
	policy.Metadata.Uid, policy.Metadata.Version = foreignUID, 1

	_, err := h.Control.UpdateGlobalAccessPolicy(t.Context(), &ateapi.UpdateGlobalAccessPolicyRequest{AccessPolicy: policy})
	if status.Code(err) != codes.NotFound {
		t.Errorf("UpdateGlobalAccessPolicy before it is created = %v, want NotFound", err)
	}
}

// Updating the global access policy with the wrong UID fails with ABORTED,
// and with the right UID but the wrong version fails with ABORTED; both
// leave it unchanged. Updating it without a UID or a version fails with
// INVALID_ARGUMENT.
func TestUpdateGlobalAccessPolicy_WithPreconditions(t *testing.T) {
	t.Parallel()
	h := harness.New(t)
	before, err := h.Control.CreateGlobalAccessPolicy(t.Context(), &ateapi.CreateGlobalAccessPolicyRequest{AccessPolicy: accessPolicySpec()})
	if err != nil {
		t.Fatalf("CreateGlobalAccessPolicy: %v", err)
	}
	update := func(uid string, version int64) error {
		toUpdate := mutated(before, func(p *ateapi.AccessPolicy) {
			p.Metadata.Uid, p.Metadata.Version = uid, version
			p.Bindings = []*ateapi.Binding{{Role: "owner", Members: []string{harness.Member("bob")}}}
		})
		_, err := h.Control.UpdateGlobalAccessPolicy(t.Context(), &ateapi.UpdateGlobalAccessPolicyRequest{AccessPolicy: toUpdate})
		return err
	}

	if err := update(foreignUID, before.GetMetadata().GetVersion()); status.Code(err) != codes.Aborted {
		t.Errorf("UpdateGlobalAccessPolicy with the wrong uid = %v, want Aborted", err)
	}
	if err := update(before.GetMetadata().GetUid(), before.GetMetadata().GetVersion()+1); status.Code(err) != codes.Aborted {
		t.Errorf("UpdateGlobalAccessPolicy with the right uid and the wrong version = %v, want Aborted", err)
	}
	got, err := h.Control.GetGlobalAccessPolicy(t.Context(), &ateapi.GetGlobalAccessPolicyRequest{Name: "default"})
	if err != nil {
		t.Fatalf("GetGlobalAccessPolicy: %v", err)
	}
	if diff := cmp.Diff(before, got, protocmp.Transform()); diff != "" {
		t.Errorf("global access policy after refused updates (-want +got):\n%s", diff)
	}
	if err := update("", 0); status.Code(err) != codes.InvalidArgument {
		t.Errorf("UpdateGlobalAccessPolicy without a uid or version = %v, want InvalidArgument", err)
	}
}

// Updating the global access policy with a name other than "default" fails
// with INVALID_ARGUMENT and the error names the invalid field.
func TestUpdateGlobalAccessPolicy_ValidationError(t *testing.T) {
	t.Parallel()
	h := harness.New(t)
	before, err := h.Control.CreateGlobalAccessPolicy(t.Context(), &ateapi.CreateGlobalAccessPolicyRequest{AccessPolicy: accessPolicySpec()})
	if err != nil {
		t.Fatalf("CreateGlobalAccessPolicy: %v", err)
	}
	toUpdate := mutated(before, func(p *ateapi.AccessPolicy) {
		p.Metadata.Name = "other"
	})

	_, err = h.Control.UpdateGlobalAccessPolicy(t.Context(), &ateapi.UpdateGlobalAccessPolicyRequest{AccessPolicy: toUpdate})
	if status.Code(err) != codes.InvalidArgument {
		t.Errorf("UpdateGlobalAccessPolicy named %q = %v, want InvalidArgument", toUpdate.GetMetadata().GetName(), err)
	}
	if msg := status.Convert(err).Message(); !strings.HasPrefix(msg, "access_policy.metadata.name: Invalid value") {
		t.Errorf("UpdateGlobalAccessPolicy error %q does not start with %q", msg, "access_policy.metadata.name: Invalid value")
	}
}

// Updating the global access policy as a principal no access policy names
// fails with PERMISSION_DENIED, both before the policy exists and after the
// admin creates it without naming the principal. Granted the viewer role by
// that policy, the principal still fails with PERMISSION_DENIED. Each
// refused update leaves the policy unchanged. Granted the owner role, the
// principal eventually updates it (OK).
func TestUpdateGlobalAccessPolicy_Authorization(t *testing.T) {
	t.Parallel()
	h := harness.New(t)
	alice := h.ClientAs("alice")
	update := func(policy *ateapi.AccessPolicy) error {
		toUpdate := mutated(policy, func(p *ateapi.AccessPolicy) {
			p.Bindings = append(p.Bindings, &ateapi.Binding{Role: "viewer", Members: []string{harness.Member("carol")}})
		})
		_, err := alice.UpdateGlobalAccessPolicy(t.Context(), &ateapi.UpdateGlobalAccessPolicyRequest{AccessPolicy: toUpdate})
		return err
	}
	refusedUpdate := func(holding string, before *ateapi.AccessPolicy) {
		t.Helper()
		if err := update(before); status.Code(err) != codes.PermissionDenied {
			t.Errorf("UpdateGlobalAccessPolicy holding %s = %v, want PermissionDenied", holding, err)
		}
		after, err := h.Control.GetGlobalAccessPolicy(t.Context(), &ateapi.GetGlobalAccessPolicyRequest{Name: "default"})
		if err != nil {
			t.Fatalf("GetGlobalAccessPolicy: %v", err)
		}
		if diff := cmp.Diff(before, after, protocmp.Transform()); diff != "" {
			t.Errorf("global access policy after a refused update holding %s (-want +got):\n%s", holding, diff)
		}
	}

	missingPolicy := accessPolicySpec()
	missingPolicy.Metadata.Uid, missingPolicy.Metadata.Version = foreignUID, 1
	if _, err := alice.UpdateGlobalAccessPolicy(t.Context(), &ateapi.UpdateGlobalAccessPolicyRequest{AccessPolicy: missingPolicy}); status.Code(err) != codes.PermissionDenied {
		t.Errorf("UpdateGlobalAccessPolicy before the policy exists holding no role = %v, want PermissionDenied", err)
	}
	refusedUpdate("no role", setGlobalBinding(t, h, "viewer", harness.Member("bob")))
	refusedUpdate("viewer", setGlobalBinding(t, h, "viewer", harness.Member("alice")))
	policy := setGlobalBinding(t, h, "owner", harness.Member("alice"))
	eventuallyAllowed(t, h, "UpdateGlobalAccessPolicy holding owner", codes.OK, func() error { return update(policy) })
}

// A principal granted the viewer role by the global access policy eventually
// gets an atespace that has no access policy of its own (OK). After the
// admin updates the global policy to no longer name the principal, getting
// the atespace eventually fails with PERMISSION_DENIED.
func TestUpdateGlobalAccessPolicy_RevokesInheritedAccess(t *testing.T) {
	t.Parallel()
	h := harness.New(t)
	as := &ateapi.ObjectRef{Name: h.CreateAtespace("team-a")}
	alice := h.ClientAs("alice")
	get := func() error {
		_, err := alice.GetAtespace(t.Context(), &ateapi.GetAtespaceRequest{Atespace: as})
		return err
	}
	setGlobalBinding(t, h, "viewer", harness.Member("alice"))
	eventuallyAllowed(t, h, "GetAtespace holding the global viewer role", codes.OK, get)

	setGlobalBinding(t, h, "viewer", harness.Member("bob"))
	h.Eventually("GetAtespace to be denied once the global policy no longer names the principal", func() bool {
		return status.Code(get()) == codes.PermissionDenied
	})
}

// Creating, getting, updating, and deleting an ExternalVolumeClassAccessPolicy
// enforces the ExternalVolumes preview gate on Create and Update (leaving Get
// and Delete ungated), rejects missing parent classes or member atespaces,
// scrubs deleted atespaces, enforces optimistic concurrency, and cascades when
// the ExternalVolumeClass is deleted.
func TestExternalVolumeClassAccessPolicy_CRUD(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewClient())
	asA := h.CreateAtespace("team-a")
	asB := h.CreateAtespace("team-b")
	asC := h.CreateAtespace("team-c")

	ref := &ateapi.ObjectRef{Name: "nfs-gold"}
	if _, err := h.Control.CreateExternalVolumeClass(t.Context(), &ateapi.CreateExternalVolumeClassRequest{
		ExternalVolumeClass: &ateapi.ExternalVolumeClass{
			Metadata: &ateapi.ResourceMetadata{Name: ref.Name},
			Csi:      &ateapi.CsiExternalVolumeClass{CsiDriver: &ateapi.ObjectRef{Name: h.Volumes.VolumeClass()}},
		},
	}); err != nil {
		t.Fatalf("CreateExternalVolumeClass: %v", err)
	}

	policy := &ateapi.AccessPolicy{
		Metadata: &ateapi.ResourceMetadata{
			Name:    resources.SingletonName,
			Uid:     "caller-supplied-uid",
			Version: 99,
		},
		Bindings: []*ateapi.Binding{{
			Role:    "allowed_atespace",
			Members: []string{"atespace:" + asA, "atespace:" + asB},
		}},
	}

	if _, err := h.Control.CreateExternalVolumeClassAccessPolicy(t.Context(), &ateapi.CreateExternalVolumeClassAccessPolicyRequest{
		ExternalVolumeClass: &ateapi.ObjectRef{Name: "missing"},
		AccessPolicy:        policy,
	}); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("Create on missing ExternalVolumeClass = %v, want FailedPrecondition", err)
	}
	if _, err := h.Control.CreateExternalVolumeClassAccessPolicy(t.Context(), &ateapi.CreateExternalVolumeClassAccessPolicyRequest{
		ExternalVolumeClass: ref,
		AccessPolicy: &ateapi.AccessPolicy{
			Metadata: &ateapi.ResourceMetadata{Name: resources.SingletonName},
			Bindings: []*ateapi.Binding{{Role: "allowed_atespace", Members: []string{"atespace:ghost"}}},
		},
	}); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("Create with missing member atespace = %v, want FailedPrecondition", err)
	}

	noPreview := h.ControlWithoutPreview()
	if _, err := noPreview.CreateExternalVolumeClassAccessPolicy(t.Context(), &ateapi.CreateExternalVolumeClassAccessPolicyRequest{
		ExternalVolumeClass: ref,
		AccessPolicy:        policy,
	}); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("Create without preview opt-in = %v, want FailedPrecondition", err)
	}
	if _, err := noPreview.GetExternalVolumeClassAccessPolicy(t.Context(), &ateapi.GetExternalVolumeClassAccessPolicyRequest{
		ExternalVolumeClass: ref,
		Name:                resources.SingletonName,
	}); status.Code(err) != codes.NotFound {
		t.Errorf("Get before create without preview opt-in = %v, want NotFound", err)
	}

	created, err := h.Control.CreateExternalVolumeClassAccessPolicy(t.Context(), &ateapi.CreateExternalVolumeClassAccessPolicyRequest{
		ExternalVolumeClass: ref,
		AccessPolicy:        policy,
	})
	if err != nil {
		t.Fatalf("CreateExternalVolumeClassAccessPolicy: %v", err)
	}
	if md := created.GetMetadata(); md.GetName() != resources.SingletonName || md.GetUid() == "" || md.GetUid() == "caller-supplied-uid" || md.GetVersion() != 1 || md.GetCreateTime() == nil {
		t.Fatalf("created metadata = %v, want server-assigned uid, version 1, and create_time", md)
	}
	if _, err := h.Control.CreateExternalVolumeClassAccessPolicy(t.Context(), &ateapi.CreateExternalVolumeClassAccessPolicyRequest{
		ExternalVolumeClass: ref,
		AccessPolicy:        policy,
	}); status.Code(err) != codes.AlreadyExists {
		t.Errorf("second Create = %v, want AlreadyExists", err)
	}

	got, err := noPreview.GetExternalVolumeClassAccessPolicy(t.Context(), &ateapi.GetExternalVolumeClassAccessPolicyRequest{
		ExternalVolumeClass: ref,
		Name:                resources.SingletonName,
	})
	if err != nil {
		t.Fatalf("Get without preview opt-in: %v", err)
	}
	if diff := cmp.Diff(created, got, protocmp.Transform()); diff != "" {
		t.Errorf("Get mismatch (-created +got):\n%s", diff)
	}

	if _, err := noPreview.UpdateExternalVolumeClassAccessPolicy(t.Context(), &ateapi.UpdateExternalVolumeClassAccessPolicyRequest{
		ExternalVolumeClass: ref,
		AccessPolicy:        created,
	}); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("Update without preview opt-in = %v, want FailedPrecondition", err)
	}

	// Deleting member team-a scrubs it from the stored policy and bumps version.
	if _, err := h.Control.DeleteAtespace(t.Context(), &ateapi.DeleteAtespaceRequest{Atespace: &ateapi.ObjectRef{Name: asA}}); err != nil {
		t.Fatalf("DeleteAtespace(%s): %v", asA, err)
	}
	afterScrub, err := h.Control.GetExternalVolumeClassAccessPolicy(t.Context(), &ateapi.GetExternalVolumeClassAccessPolicyRequest{
		ExternalVolumeClass: ref,
		Name:                resources.SingletonName,
	})
	if err != nil {
		t.Fatalf("Get after DeleteAtespace: %v", err)
	}
	if afterScrub.GetMetadata().GetVersion() != created.GetMetadata().GetVersion()+1 {
		t.Errorf("version after scrub = %d, want %d", afterScrub.GetMetadata().GetVersion(), created.GetMetadata().GetVersion()+1)
	}
	wantScrubbed := []*ateapi.Binding{{Role: "allowed_atespace", Members: []string{"atespace:" + asB}}}
	if diff := cmp.Diff(wantScrubbed, afterScrub.GetBindings(), protocmp.Transform()); diff != "" {
		t.Fatalf("bindings after DeleteAtespace (-want +got):\n%s", diff)
	}

	update := mutated(afterScrub, func(p *ateapi.AccessPolicy) {
		p.Bindings[0].Members = append(p.Bindings[0].Members, "atespace:"+asC)
	})
	updated, err := h.Control.UpdateExternalVolumeClassAccessPolicy(t.Context(), &ateapi.UpdateExternalVolumeClassAccessPolicyRequest{
		ExternalVolumeClass: ref,
		AccessPolicy:        update,
	})
	if err != nil {
		t.Fatalf("UpdateExternalVolumeClassAccessPolicy: %v", err)
	}
	if updated.GetMetadata().GetVersion() != afterScrub.GetMetadata().GetVersion()+1 {
		t.Errorf("updated version = %d, want %d", updated.GetMetadata().GetVersion(), afterScrub.GetMetadata().GetVersion()+1)
	}
	if _, err := h.Control.UpdateExternalVolumeClassAccessPolicy(t.Context(), &ateapi.UpdateExternalVolumeClassAccessPolicyRequest{
		ExternalVolumeClass: ref,
		AccessPolicy:        update,
	}); status.Code(err) != codes.Aborted {
		t.Errorf("stale Update = %v, want Aborted", err)
	}

	if _, err := h.Control.DeleteExternalVolumeClassAccessPolicy(t.Context(), &ateapi.DeleteExternalVolumeClassAccessPolicyRequest{
		ExternalVolumeClass: ref,
		Name:                resources.SingletonName,
		Options:             &ateapi.DeleteOptions{Version: created.GetMetadata().GetVersion()},
	}); status.Code(err) != codes.Aborted {
		t.Errorf("Delete with stale version = %v, want Aborted", err)
	}
	deleted, err := noPreview.DeleteExternalVolumeClassAccessPolicy(t.Context(), &ateapi.DeleteExternalVolumeClassAccessPolicyRequest{
		ExternalVolumeClass: ref,
		Name:                resources.SingletonName,
	})
	if err != nil {
		t.Fatalf("Delete without preview opt-in: %v", err)
	}
	if deleted.GetMetadata().GetDeleteTime() == nil {
		t.Error("deleted policy carries no delete_time")
	}
	if _, err := h.Control.GetExternalVolumeClassAccessPolicy(t.Context(), &ateapi.GetExternalVolumeClassAccessPolicyRequest{
		ExternalVolumeClass: ref,
		Name:                resources.SingletonName,
	}); status.Code(err) != codes.NotFound {
		t.Errorf("Get after delete = %v, want NotFound", err)
	}

	// Deleting the ExternalVolumeClass removes its policy with it.
	if _, err := h.Control.CreateExternalVolumeClassAccessPolicy(t.Context(), &ateapi.CreateExternalVolumeClassAccessPolicyRequest{
		ExternalVolumeClass: ref,
		AccessPolicy: &ateapi.AccessPolicy{
			Metadata: &ateapi.ResourceMetadata{Name: resources.SingletonName},
			Bindings: []*ateapi.Binding{{Role: "allowed_atespace", Members: []string{"atespace:" + asB}}},
		},
	}); err != nil {
		t.Fatalf("re-CreateExternalVolumeClassAccessPolicy: %v", err)
	}
	if _, err := h.Control.DeleteExternalVolumeClass(t.Context(), &ateapi.DeleteExternalVolumeClassRequest{ExternalVolumeClass: ref}); err != nil {
		t.Fatalf("DeleteExternalVolumeClass: %v", err)
	}
	if _, err := h.Control.GetExternalVolumeClassAccessPolicy(t.Context(), &ateapi.GetExternalVolumeClassAccessPolicyRequest{
		ExternalVolumeClass: ref,
		Name:                resources.SingletonName,
	}); status.Code(err) != codes.NotFound {
		t.Errorf("Get after DeleteExternalVolumeClass = %v, want NotFound", err)
	}
}
