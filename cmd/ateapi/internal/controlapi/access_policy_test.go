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
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/authz"
	"go.ate.dev/substrate/cmd/ateapi/internal/store/storetest"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/preview"
	"go.ate.dev/substrate/internal/principal"
	"go.ate.dev/substrate/internal/resources"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/testing/protocmp"
)

func TestAccessPolicy_GlobalAndAtespaceGovernance(t *testing.T) {
	persistence := storetest.SetupPostgresPersistence(t)
	ctx := context.Background()

	pool := persistence.Pool()
	fgaServer, err := authz.NewOpenFGAServer(pool)
	if err != nil {
		t.Fatalf("NewOpenFGAServer failed: %v", err)
	}
	t.Cleanup(fgaServer.Close)

	// alice@example.com is a bootstrap owner: a global owner through server
	// configuration, never through a stored AccessPolicy.
	authorizer, policyManager, err := authz.New(ctx, pool, fgaServer, []string{"alice@example.com"}, storetest.DefaultSystemPrincipals())
	if err != nil {
		t.Fatalf("authz.New failed: %v", err)
	}
	persistence.SetPolicyManager(policyManager)

	svc, _ := NewRPCService(persistence, nil, nil, nil, "", nil, nil, "", nil, nil, "", testGates, authorizer)
	interceptor := authz.UnaryServerInterceptor(authorizer, testGates)

	userCtx := func(id string) context.Context {
		return principal.InjectContext(ctx, principal.PrincipalInfo{
			ID:   id,
			Kind: principal.KindJWT,
		})
	}
	aliceCtx := userCtx("alice@example.com")
	bobCtx := userCtx("bob@example.com")
	charlieCtx := userCtx("charlie@example.com")
	daveCtx := userCtx("dave@example.com")

	invoke := func(c context.Context, method string, req any, handler func(context.Context, any) (any, error)) (any, error) {
		return interceptor(c, req, &grpc.UnaryServerInfo{FullMethod: method}, handler)
	}
	getGlobal := func(c context.Context) (*ateapi.AccessPolicy, error) {
		got, err := invoke(c, ateapi.Control_GetGlobalAccessPolicy_FullMethodName, &ateapi.GetGlobalAccessPolicyRequest{Name: resources.SingletonName}, func(c context.Context, r any) (any, error) {
			return svc.GetGlobalAccessPolicy(c, r.(*ateapi.GetGlobalAccessPolicyRequest))
		})
		if err != nil {
			return nil, err
		}
		return got.(*ateapi.AccessPolicy), nil
	}
	createGlobal := func(c context.Context, req *ateapi.CreateGlobalAccessPolicyRequest) (*ateapi.AccessPolicy, error) {
		got, err := invoke(c, ateapi.Control_CreateGlobalAccessPolicy_FullMethodName, req, func(c context.Context, r any) (any, error) {
			return svc.CreateGlobalAccessPolicy(c, r.(*ateapi.CreateGlobalAccessPolicyRequest))
		})
		if err != nil {
			return nil, err
		}
		return got.(*ateapi.AccessPolicy), nil
	}
	updateGlobal := func(c context.Context, req *ateapi.UpdateGlobalAccessPolicyRequest) (*ateapi.AccessPolicy, error) {
		got, err := invoke(c, ateapi.Control_UpdateGlobalAccessPolicy_FullMethodName, req, func(c context.Context, r any) (any, error) {
			return svc.UpdateGlobalAccessPolicy(c, r.(*ateapi.UpdateGlobalAccessPolicyRequest))
		})
		if err != nil {
			return nil, err
		}
		return got.(*ateapi.AccessPolicy), nil
	}

	// 1. No global policy exists at startup. Alice (bootstrap owner) is
	// authorized and sees NotFound; Bob (unprivileged) is denied.
	if _, err := getGlobal(bobCtx); apierror.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied for Bob on GetGlobalAccessPolicy, got %v", err)
	}
	if _, err := getGlobal(aliceCtx); apierror.Code(err) != codes.NotFound {
		t.Fatalf("expected NotFound for Alice before CreateGlobalAccessPolicy, got %v", err)
	}

	// 2. CreateGlobalAccessPolicy: Bob is denied; Alice creates a policy that
	// does not list her, granting Dave owner and Bob viewer.
	createGlobalReq := &ateapi.CreateGlobalAccessPolicyRequest{
		AccessPolicy: &ateapi.AccessPolicy{
			Metadata: &ateapi.ResourceMetadata{Name: "default"},
			Bindings: []*ateapi.Binding{
				{Role: authz.RoleOwner, Members: []string{"user:dave@example.com"}},
				{Role: authz.RoleViewer, Members: []string{"user:bob@example.com"}},
			},
		},
	}
	if _, err := createGlobal(bobCtx, createGlobalReq); apierror.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied for Bob on CreateGlobalAccessPolicy, got %v", err)
	}
	globalPol, err := createGlobal(aliceCtx, createGlobalReq)
	if err != nil {
		t.Fatalf("CreateGlobalAccessPolicy as Alice failed: %v", err)
	}
	if globalPol.GetMetadata().GetName() != "default" || globalPol.GetMetadata().GetVersion() != 1 {
		t.Fatalf("unexpected created global policy metadata: %+v", globalPol.GetMetadata())
	}
	if _, err := createGlobal(aliceCtx, createGlobalReq); apierror.Code(err) != codes.AlreadyExists {
		t.Fatalf("expected AlreadyExists for second CreateGlobalAccessPolicy, got %v", err)
	}

	// 3. Bob (stored global viewer) can read but not update the policy.
	if _, err := getGlobal(bobCtx); err != nil {
		t.Fatalf("expected Bob (global viewer) to be allowed GetGlobalAccessPolicy, got %v", err)
	}
	updateGlobalReq := &ateapi.UpdateGlobalAccessPolicyRequest{
		AccessPolicy: &ateapi.AccessPolicy{
			Metadata: globalPol.GetMetadata(),
			Bindings: []*ateapi.Binding{
				{Role: authz.RoleOwner, Members: []string{"user:dave@example.com"}},
				{Role: authz.RoleViewer, Members: []string{"user:bob@example.com", "user:charlie@example.com"}},
			},
		},
	}
	if _, err := updateGlobal(bobCtx, updateGlobalReq); apierror.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected Bob (global viewer) to be denied UpdateGlobalAccessPolicy, got %v", err)
	}

	// 4. Dave (stored global owner) updates the policy; a stale write is Aborted.
	updatedGlobal, err := updateGlobal(daveCtx, updateGlobalReq)
	if err != nil {
		t.Fatalf("UpdateGlobalAccessPolicy as Dave failed: %v", err)
	}
	if updatedGlobal.GetMetadata().GetVersion() != 2 {
		t.Fatalf("expected global policy version 2, got %d", updatedGlobal.GetMetadata().GetVersion())
	}
	if _, err := updateGlobal(daveCtx, updateGlobalReq); apierror.Code(err) != codes.Aborted {
		t.Fatalf("expected Aborted for stale version on UpdateGlobalAccessPolicy, got %v", err)
	}

	// 5. Empty bindings are allowed and revoke every stored grant. Alice keeps
	// access as a bootstrap owner, so nobody is locked out.
	emptied, err := updateGlobal(aliceCtx, &ateapi.UpdateGlobalAccessPolicyRequest{
		AccessPolicy: &ateapi.AccessPolicy{Metadata: updatedGlobal.GetMetadata()},
	})
	if err != nil {
		t.Fatalf("UpdateGlobalAccessPolicy with empty bindings failed: %v", err)
	}
	if len(emptied.GetBindings()) != 0 || emptied.GetMetadata().GetVersion() != 3 {
		t.Fatalf("unexpected emptied global policy: %+v", emptied)
	}
	if _, err := getGlobal(bobCtx); apierror.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected Bob denied after empty update, got %v", err)
	}
	if _, err := getGlobal(daveCtx); apierror.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected Dave denied after empty update, got %v", err)
	}
	if _, err := getGlobal(aliceCtx); err != nil {
		t.Fatalf("expected Alice (bootstrap owner) allowed after empty update, got %v", err)
	}

	// A bootstrap owner may also be listed in the stored policy; the
	// contextual grant then duplicates a stored tuple, which must not break
	// the check.
	withAlice, err := updateGlobal(aliceCtx, &ateapi.UpdateGlobalAccessPolicyRequest{
		AccessPolicy: &ateapi.AccessPolicy{
			Metadata: emptied.GetMetadata(),
			Bindings: []*ateapi.Binding{{Role: authz.RoleOwner, Members: []string{"user:alice@example.com"}}},
		},
	})
	if err != nil {
		t.Fatalf("UpdateGlobalAccessPolicy listing Alice failed: %v", err)
	}
	if _, err := getGlobal(aliceCtx); err != nil {
		t.Fatalf("expected Alice (bootstrap and stored owner) allowed, got %v", err)
	}

	// 6. Removing Alice from the bootstrap owners (a restart with a different
	// configuration) leaves only her stored grant; once that is gone too she
	// is denied, while the new bootstrap owner is allowed.
	restarted, _, err := authz.New(ctx, pool, fgaServer, []string{"charlie@example.com"}, storetest.DefaultSystemPrincipals())
	if err != nil {
		t.Fatalf("authz.New after restart failed: %v", err)
	}
	restartedInterceptor := authz.UnaryServerInterceptor(restarted, testGates)
	getGlobalAfterRestart := func(c context.Context) error {
		_, err := restartedInterceptor(c, &ateapi.GetGlobalAccessPolicyRequest{Name: resources.SingletonName}, &grpc.UnaryServerInfo{FullMethod: ateapi.Control_GetGlobalAccessPolicy_FullMethodName}, func(c context.Context, r any) (any, error) {
			return svc.GetGlobalAccessPolicy(c, r.(*ateapi.GetGlobalAccessPolicyRequest))
		})
		return err
	}
	if err := getGlobalAfterRestart(aliceCtx); err != nil {
		t.Fatalf("expected Alice allowed through her stored grant after removal from bootstrap owners, got %v", err)
	}
	if _, err := updateGlobal(aliceCtx, &ateapi.UpdateGlobalAccessPolicyRequest{
		AccessPolicy: &ateapi.AccessPolicy{Metadata: withAlice.GetMetadata()},
	}); err != nil {
		t.Fatalf("UpdateGlobalAccessPolicy removing Alice failed: %v", err)
	}
	if err := getGlobalAfterRestart(aliceCtx); apierror.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected Alice denied after removal from bootstrap owners and the policy, got %v", err)
	}
	if err := getGlobalAfterRestart(charlieCtx); err != nil {
		t.Fatalf("expected Charlie (new bootstrap owner) allowed, got %v", err)
	}

	// 7. With the original configuration, Alice inherits owner on every
	// atespace from her bootstrap global owner grant. CreateAtespace does not
	// create an AccessPolicy row; GetAtespaceAccessPolicy returns NotFound
	// until CreateAtespaceAccessPolicy is called.
	createSpaceReq := &ateapi.CreateAtespaceRequest{
		Atespace: &ateapi.Atespace{
			Metadata: &ateapi.ResourceMetadata{Name: "team-alpha"},
		},
	}
	if _, err := invoke(aliceCtx, ateapi.Control_CreateAtespace_FullMethodName, createSpaceReq, func(c context.Context, r any) (any, error) {
		return svc.CreateAtespace(c, r.(*ateapi.CreateAtespaceRequest))
	}); err != nil {
		t.Fatalf("CreateAtespace(team-alpha) failed: %v", err)
	}

	getSpacePolReq := &ateapi.GetAtespaceAccessPolicyRequest{
		Atespace: &ateapi.ObjectRef{Name: "team-alpha"},
		Name:     resources.SingletonName,
	}
	if _, err := invoke(aliceCtx, ateapi.Control_GetAtespaceAccessPolicy_FullMethodName, getSpacePolReq, func(c context.Context, r any) (any, error) {
		return svc.GetAtespaceAccessPolicy(c, r.(*ateapi.GetAtespaceAccessPolicyRequest))
	}); apierror.Code(err) != codes.NotFound {
		t.Fatalf("expected NotFound before CreateAtespaceAccessPolicy, got %v", err)
	}

	// 8. CreateAtespaceAccessPolicy: Alice creates team-alpha's policy granting Charlie editor.
	createSpacePolReq := &ateapi.CreateAtespaceAccessPolicyRequest{
		Atespace: &ateapi.ObjectRef{Name: "team-alpha"},
		AccessPolicy: &ateapi.AccessPolicy{
			Metadata: &ateapi.ResourceMetadata{Name: "default"},
			Bindings: []*ateapi.Binding{
				{Role: authz.RoleOwner, Members: []string{"user:alice@example.com"}},
				{Role: authz.RoleEditor, Members: []string{"user:charlie@example.com"}},
			},
		},
	}
	createdSpacePolAny, err := invoke(aliceCtx, ateapi.Control_CreateAtespaceAccessPolicy_FullMethodName, createSpacePolReq, func(c context.Context, r any) (any, error) {
		return svc.CreateAtespaceAccessPolicy(c, r.(*ateapi.CreateAtespaceAccessPolicyRequest))
	})
	if err != nil {
		t.Fatalf("CreateAtespaceAccessPolicy(team-alpha) failed: %v", err)
	}
	createdSpacePol := createdSpacePolAny.(*ateapi.AccessPolicy)
	if createdSpacePol.GetMetadata().GetVersion() != 1 {
		t.Fatalf("expected Atespace policy version 1, got %d", createdSpacePol.GetMetadata().GetVersion())
	}

	// Charlie (editor on team-alpha) can GetAtespaceAccessPolicy (`can_get_access_policy`),
	// but is denied UpdateAtespaceAccessPolicy (`can_update_access_policy` requires owner)
	// and DeleteAtespaceAccessPolicy (`can_delete_access_policy` requires owner).
	if _, err := invoke(charlieCtx, ateapi.Control_GetAtespaceAccessPolicy_FullMethodName, getSpacePolReq, func(c context.Context, r any) (any, error) {
		return svc.GetAtespaceAccessPolicy(c, r.(*ateapi.GetAtespaceAccessPolicyRequest))
	}); err != nil {
		t.Fatalf("expected Charlie (atespace editor) allowed GetAtespaceAccessPolicy, got %v", err)
	}
	updateSpacePolReq := &ateapi.UpdateAtespaceAccessPolicyRequest{
		Atespace: &ateapi.ObjectRef{Name: "team-alpha"},
		AccessPolicy: &ateapi.AccessPolicy{
			Metadata: createdSpacePol.GetMetadata(),
			Bindings: []*ateapi.Binding{
				{Role: authz.RoleOwner, Members: []string{"user:alice@example.com"}},
				{Role: authz.RoleViewer, Members: []string{"user:charlie@example.com"}},
			},
		},
	}
	if _, err := invoke(charlieCtx, ateapi.Control_UpdateAtespaceAccessPolicy_FullMethodName, updateSpacePolReq, func(c context.Context, r any) (any, error) {
		return svc.UpdateAtespaceAccessPolicy(c, r.(*ateapi.UpdateAtespaceAccessPolicyRequest))
	}); apierror.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected Charlie (atespace editor) denied UpdateAtespaceAccessPolicy, got %v", err)
	}
	deleteSpacePolReq := &ateapi.DeleteAtespaceAccessPolicyRequest{
		Atespace: &ateapi.ObjectRef{Name: "team-alpha"},
		Name:     resources.SingletonName,
	}
	if _, err := invoke(charlieCtx, ateapi.Control_DeleteAtespaceAccessPolicy_FullMethodName, deleteSpacePolReq, func(c context.Context, r any) (any, error) {
		return svc.DeleteAtespaceAccessPolicy(c, r.(*ateapi.DeleteAtespaceAccessPolicyRequest))
	}); apierror.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected Charlie (atespace editor) denied DeleteAtespaceAccessPolicy, got %v", err)
	}

	// 9. UpdateAtespaceAccessPolicy as Alice succeeds and bumps version to 2.
	updatedSpacePolAny, err := invoke(aliceCtx, ateapi.Control_UpdateAtespaceAccessPolicy_FullMethodName, updateSpacePolReq, func(c context.Context, r any) (any, error) {
		return svc.UpdateAtespaceAccessPolicy(c, r.(*ateapi.UpdateAtespaceAccessPolicyRequest))
	})
	if err != nil {
		t.Fatalf("UpdateAtespaceAccessPolicy(team-alpha) failed: %v", err)
	}
	updatedSpacePol := updatedSpacePolAny.(*ateapi.AccessPolicy)
	if updatedSpacePol.GetMetadata().GetVersion() != 2 {
		t.Fatalf("expected Atespace policy version 2, got %d", updatedSpacePol.GetMetadata().GetVersion())
	}

	// 10. DeleteAtespaceAccessPolicy removes both the policy row and OpenFGA tuples.
	if _, err := invoke(aliceCtx, ateapi.Control_DeleteAtespaceAccessPolicy_FullMethodName, deleteSpacePolReq, func(c context.Context, r any) (any, error) {
		return svc.DeleteAtespaceAccessPolicy(c, r.(*ateapi.DeleteAtespaceAccessPolicyRequest))
	}); err != nil {
		t.Fatalf("DeleteAtespaceAccessPolicy(team-alpha) failed: %v", err)
	}
	// Charlie's tuple on team-alpha was removed, so Charlie can no longer GetAtespaceAccessPolicy.
	if _, err := invoke(charlieCtx, ateapi.Control_GetAtespaceAccessPolicy_FullMethodName, getSpacePolReq, func(c context.Context, r any) (any, error) {
		return svc.GetAtespaceAccessPolicy(c, r.(*ateapi.GetAtespaceAccessPolicyRequest))
	}); apierror.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected Charlie denied after DeleteAtespaceAccessPolicy, got %v", err)
	}

	// 11. Recreate team-alpha's AccessPolicy; it gets a new UID, so an Update carrying
	// the old UID fails with Aborted (UID conflict).
	recreatedPolAny, err := invoke(aliceCtx, ateapi.Control_CreateAtespaceAccessPolicy_FullMethodName, createSpacePolReq, func(c context.Context, r any) (any, error) {
		return svc.CreateAtespaceAccessPolicy(c, r.(*ateapi.CreateAtespaceAccessPolicyRequest))
	})
	if err != nil {
		t.Fatalf("re-creating team-alpha access policy failed: %v", err)
	}
	recreatedPol := recreatedPolAny.(*ateapi.AccessPolicy)
	if recreatedPol.GetMetadata().GetUid() == createdSpacePol.GetMetadata().GetUid() {
		t.Fatalf("expected new UID on recreated access policy, got same UID %s", recreatedPol.GetMetadata().GetUid())
	}
	if _, err := invoke(aliceCtx, ateapi.Control_UpdateAtespaceAccessPolicy_FullMethodName, updateSpacePolReq, func(c context.Context, r any) (any, error) {
		return svc.UpdateAtespaceAccessPolicy(c, r.(*ateapi.UpdateAtespaceAccessPolicyRequest))
	}); apierror.Code(err) != codes.Aborted || !strings.Contains(err.Error(), "UID conflict") {
		t.Fatalf("expected Aborted UID conflict for UpdateAtespaceAccessPolicy with old UID, got %v", err)
	}
}

func TestAccessPolicy_ExternalVolumeClassGovernance(t *testing.T) {
	gates := preview.NewForTest(t, string(preview.GateExternalVolumes))
	persistence := storetest.SetupPostgresPersistence(t)
	ctx := context.Background()

	pool := persistence.Pool()
	fgaServer, err := authz.NewOpenFGAServer(pool)
	if err != nil {
		t.Fatalf("NewOpenFGAServer failed: %v", err)
	}
	t.Cleanup(fgaServer.Close)

	authorizer, policyManager, err := authz.New(ctx, pool, fgaServer, []string{"alice@example.com"}, storetest.DefaultSystemPrincipals())
	if err != nil {
		t.Fatalf("authz.New failed: %v", err)
	}
	persistence.SetPolicyManager(policyManager)

	svc, _ := NewRPCService(persistence, nil, nil, nil, "", nil, nil, "", nil, nil, "", gates, authorizer)
	interceptor := authz.UnaryServerInterceptor(authorizer, gates)

	userCtx := func(id string) context.Context {
		return principal.InjectContext(ctx, principal.PrincipalInfo{ID: id, Kind: principal.KindJWT})
	}
	aliceCtx := userCtx("alice@example.com")
	bobCtx := userCtx("bob@example.com")
	charlieCtx := userCtx("charlie@example.com")
	daveCtx := userCtx("dave@example.com")

	invoke := func(c context.Context, method string, req any, handler func(context.Context, any) (any, error)) (any, error) {
		return interceptor(c, req, &grpc.UnaryServerInfo{FullMethod: method}, handler)
	}
	getClass := func(c context.Context, name string) error {
		_, err := invoke(c, ateapi.Control_GetExternalVolumeClass_FullMethodName, &ateapi.GetExternalVolumeClassRequest{
			ExternalVolumeClass: &ateapi.ObjectRef{Name: name},
		}, func(c context.Context, r any) (any, error) {
			return svc.GetExternalVolumeClass(c, r.(*ateapi.GetExternalVolumeClassRequest))
		})
		return err
	}
	getClassPol := func(c context.Context, name string) (*ateapi.AccessPolicy, error) {
		got, err := invoke(c, ateapi.Control_GetExternalVolumeClassAccessPolicy_FullMethodName, &ateapi.GetExternalVolumeClassAccessPolicyRequest{
			ExternalVolumeClass: &ateapi.ObjectRef{Name: name},
			Name:                resources.SingletonName,
		}, func(c context.Context, r any) (any, error) {
			return svc.GetExternalVolumeClassAccessPolicy(c, r.(*ateapi.GetExternalVolumeClassAccessPolicyRequest))
		})
		if err != nil {
			return nil, err
		}
		return got.(*ateapi.AccessPolicy), nil
	}
	createClassPol := func(c context.Context, req *ateapi.CreateExternalVolumeClassAccessPolicyRequest) (*ateapi.AccessPolicy, error) {
		got, err := invoke(c, ateapi.Control_CreateExternalVolumeClassAccessPolicy_FullMethodName, req, func(c context.Context, r any) (any, error) {
			return svc.CreateExternalVolumeClassAccessPolicy(c, r.(*ateapi.CreateExternalVolumeClassAccessPolicyRequest))
		})
		if err != nil {
			return nil, err
		}
		return got.(*ateapi.AccessPolicy), nil
	}
	updateClassPol := func(c context.Context, req *ateapi.UpdateExternalVolumeClassAccessPolicyRequest) (*ateapi.AccessPolicy, error) {
		got, err := invoke(c, ateapi.Control_UpdateExternalVolumeClassAccessPolicy_FullMethodName, req, func(c context.Context, r any) (any, error) {
			return svc.UpdateExternalVolumeClassAccessPolicy(c, r.(*ateapi.UpdateExternalVolumeClassAccessPolicyRequest))
		})
		if err != nil {
			return nil, err
		}
		return got.(*ateapi.AccessPolicy), nil
	}
	deleteClassPol := func(c context.Context, req *ateapi.DeleteExternalVolumeClassAccessPolicyRequest) (*ateapi.AccessPolicy, error) {
		got, err := invoke(c, ateapi.Control_DeleteExternalVolumeClassAccessPolicy_FullMethodName, req, func(c context.Context, r any) (any, error) {
			return svc.DeleteExternalVolumeClassAccessPolicy(c, r.(*ateapi.DeleteExternalVolumeClassAccessPolicyRequest))
		})
		if err != nil {
			return nil, err
		}
		return got.(*ateapi.AccessPolicy), nil
	}

	// Seed global viewer Dave, class nfs-gold, atespace team-alpha, and
	// team-alpha's policy granting Charlie editor and Bob viewer.
	if _, err := svc.CreateGlobalAccessPolicy(aliceCtx, &ateapi.CreateGlobalAccessPolicyRequest{
		AccessPolicy: &ateapi.AccessPolicy{
			Metadata: &ateapi.ResourceMetadata{Name: "default"},
			Bindings: []*ateapi.Binding{
				{Role: authz.RoleViewer, Members: []string{"user:dave@example.com"}},
			},
		},
	}); err != nil {
		t.Fatalf("CreateGlobalAccessPolicy failed: %v", err)
	}
	if _, err := svc.CreateExternalVolumeClass(aliceCtx, &ateapi.CreateExternalVolumeClassRequest{
		ExternalVolumeClass: &ateapi.ExternalVolumeClass{
			Metadata: &ateapi.ResourceMetadata{Name: "nfs-gold"},
			Csi:      &ateapi.CsiExternalVolumeClass{CsiDriver: &ateapi.ObjectRef{Name: "csi-nfs"}},
		},
	}); err != nil {
		t.Fatalf("CreateExternalVolumeClass(nfs-gold) failed: %v", err)
	}
	if _, err := svc.CreateAtespace(aliceCtx, &ateapi.CreateAtespaceRequest{
		Atespace: &ateapi.Atespace{Metadata: &ateapi.ResourceMetadata{Name: "team-alpha"}},
	}); err != nil {
		t.Fatalf("CreateAtespace(team-alpha) failed: %v", err)
	}
	if _, err := svc.CreateAtespaceAccessPolicy(aliceCtx, &ateapi.CreateAtespaceAccessPolicyRequest{
		Atespace: &ateapi.ObjectRef{Name: "team-alpha"},
		AccessPolicy: &ateapi.AccessPolicy{
			Metadata: &ateapi.ResourceMetadata{Name: "default"},
			Bindings: []*ateapi.Binding{
				{Role: authz.RoleEditor, Members: []string{"user:charlie@example.com"}},
				{Role: authz.RoleViewer, Members: []string{"user:bob@example.com"}},
			},
		},
	}); err != nil {
		t.Fatalf("CreateAtespaceAccessPolicy(team-alpha) failed: %v", err)
	}

	// 1. Before grant: Charlie (team-alpha editor) cannot Get nfs-gold or manage its policy.
	if err := getClass(charlieCtx, "nfs-gold"); apierror.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected Charlie denied GetExternalVolumeClass before grant, got %v", err)
	}
	if _, err := getClassPol(aliceCtx, "nfs-gold"); apierror.Code(err) != codes.NotFound {
		t.Fatalf("expected NotFound before CreateExternalVolumeClassAccessPolicy, got %v", err)
	}

	ref := &ateapi.ObjectRef{Name: "nfs-gold"}
	grantReq := &ateapi.CreateExternalVolumeClassAccessPolicyRequest{
		ExternalVolumeClass: ref,
		AccessPolicy: &ateapi.AccessPolicy{
			Metadata: &ateapi.ResourceMetadata{Name: "default"},
			Bindings: []*ateapi.Binding{
				{Role: authz.RoleAllowedAtespace, Members: []string{"atespace:team-alpha"}},
			},
		},
	}
	if _, err := createClassPol(charlieCtx, grantReq); apierror.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected Charlie denied CreateExternalVolumeClassAccessPolicy, got %v", err)
	}
	if _, err := createClassPol(daveCtx, grantReq); apierror.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected Dave (global viewer) denied CreateExternalVolumeClassAccessPolicy, got %v", err)
	}

	// 2. Grant team-alpha access to nfs-gold: global viewer Dave can read the
	// class policy (but not mutate it), Charlie (editor) gains can_get on
	// nfs-gold, while Bob (viewer) stays denied and Charlie still cannot read or
	// mutate nfs-gold's access policy.
	created, err := createClassPol(aliceCtx, grantReq)
	if err != nil {
		t.Fatalf("CreateExternalVolumeClassAccessPolicy failed: %v", err)
	}
	gotByViewer, err := getClassPol(daveCtx, "nfs-gold")
	if err != nil {
		t.Fatalf("expected Dave (global viewer) allowed GetExternalVolumeClassAccessPolicy, got %v", err)
	}
	if diff := cmp.Diff(created, gotByViewer, protocmp.Transform()); diff != "" {
		t.Fatalf("GetExternalVolumeClassAccessPolicy mismatch (-created +got):\n%s", diff)
	}
	if _, err := updateClassPol(daveCtx, &ateapi.UpdateExternalVolumeClassAccessPolicyRequest{
		ExternalVolumeClass: ref,
		AccessPolicy:        created,
	}); apierror.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected Dave (global viewer) denied UpdateExternalVolumeClassAccessPolicy, got %v", err)
	}
	if _, err := deleteClassPol(daveCtx, &ateapi.DeleteExternalVolumeClassAccessPolicyRequest{
		ExternalVolumeClass: ref,
		Name:                resources.SingletonName,
	}); apierror.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected Dave (global viewer) denied DeleteExternalVolumeClassAccessPolicy, got %v", err)
	}
	if err := getClass(charlieCtx, "nfs-gold"); err != nil {
		t.Fatalf("expected Charlie (allowed-atespace editor) allowed GetExternalVolumeClass, got %v", err)
	}
	if err := getClass(bobCtx, "nfs-gold"); apierror.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected Bob (allowed-atespace viewer) denied GetExternalVolumeClass, got %v", err)
	}
	if _, err := getClassPol(charlieCtx, "nfs-gold"); apierror.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected Charlie denied GetExternalVolumeClassAccessPolicy, got %v", err)
	}
	if _, err := updateClassPol(charlieCtx, &ateapi.UpdateExternalVolumeClassAccessPolicyRequest{
		ExternalVolumeClass: ref,
		AccessPolicy:        created,
	}); apierror.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected Charlie denied UpdateExternalVolumeClassAccessPolicy, got %v", err)
	}
	if _, err := deleteClassPol(charlieCtx, &ateapi.DeleteExternalVolumeClassAccessPolicyRequest{
		ExternalVolumeClass: ref,
		Name:                resources.SingletonName,
	}); apierror.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected Charlie denied DeleteExternalVolumeClassAccessPolicy, got %v", err)
	}

	// 3. Revoke via Update (empty bindings) -> Charlie loses GetExternalVolumeClass.
	revoked, err := updateClassPol(aliceCtx, &ateapi.UpdateExternalVolumeClassAccessPolicyRequest{
		ExternalVolumeClass: ref,
		AccessPolicy:        &ateapi.AccessPolicy{Metadata: created.GetMetadata()},
	})
	if err != nil || revoked.GetMetadata().GetVersion() != 2 {
		t.Fatalf("UpdateExternalVolumeClassAccessPolicy revoke = %v, %v; want version 2", revoked, err)
	}
	if err := getClass(charlieCtx, "nfs-gold"); apierror.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected Charlie denied GetExternalVolumeClass after revoke, got %v", err)
	}

	// 4. Re-grant via Update, then revoke via DeleteExternalVolumeClassAccessPolicy.
	if _, err := updateClassPol(aliceCtx, &ateapi.UpdateExternalVolumeClassAccessPolicyRequest{
		ExternalVolumeClass: ref,
		AccessPolicy: &ateapi.AccessPolicy{
			Metadata: revoked.GetMetadata(),
			Bindings: grantReq.GetAccessPolicy().GetBindings(),
		},
	}); err != nil {
		t.Fatalf("UpdateExternalVolumeClassAccessPolicy re-grant failed: %v", err)
	}
	if err := getClass(charlieCtx, "nfs-gold"); err != nil {
		t.Fatalf("expected Charlie allowed GetExternalVolumeClass after re-grant, got %v", err)
	}
	if _, err := deleteClassPol(aliceCtx, &ateapi.DeleteExternalVolumeClassAccessPolicyRequest{
		ExternalVolumeClass: ref,
		Name:                resources.SingletonName,
	}); err != nil {
		t.Fatalf("DeleteExternalVolumeClassAccessPolicy failed: %v", err)
	}
	if err := getClass(charlieCtx, "nfs-gold"); apierror.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected Charlie denied GetExternalVolumeClass after policy delete, got %v", err)
	}

	// 5. CreateActorTemplate enforces can_reference for every ExternalVolumeClass
	// referenced by the template. Even global owner Alice cannot bypass it
	// because can_reference is checked with subject atespace:<name>.
	if _, err := invoke(aliceCtx, ateapi.Control_CreateExternalVolumeClass_FullMethodName, &ateapi.CreateExternalVolumeClassRequest{
		ExternalVolumeClass: &ateapi.ExternalVolumeClass{
			Metadata: &ateapi.ResourceMetadata{Name: "ssd-fast"},
			Csi:      &ateapi.CsiExternalVolumeClass{CsiDriver: &ateapi.ObjectRef{Name: "csi-pd"}},
		},
	}, func(c context.Context, r any) (any, error) {
		return svc.CreateExternalVolumeClass(c, r.(*ateapi.CreateExternalVolumeClassRequest))
	}); err != nil {
		t.Fatalf("CreateExternalVolumeClass(ssd-fast) failed: %v", err)
	}
	checkCreateTemplate := func(ctx context.Context, classes ...string) error {
		vols := make([]*ateapi.Volume, 0, len(classes))
		for _, c := range classes {
			vols = append(vols, &ateapi.Volume{
				Name: "vol-" + c,
				External: &ateapi.ExternalVolumeSource{Template: &ateapi.ExternalVolumeTemplate{
					CapacityBytes:       1 << 30,
					ExternalVolumeClass: &ateapi.ObjectRef{Name: c},
				}},
			})
		}
		req := &ateapi.CreateActorTemplateRequest{
			ActorTemplate: &ateapi.ActorTemplate{
				Metadata: &ateapi.ResourceMetadata{Atespace: "team-alpha", Name: "tmpl"},
				Volumes:  vols,
			},
		}
		_, err := invoke(ctx, ateapi.Control_CreateActorTemplate_FullMethodName, req, func(context.Context, any) (any, error) {
			return &ateapi.ActorTemplate{}, nil
		})
		return err
	}

	// Zero external volume classes: allowed for editor Charlie and owner Alice.
	if err := checkCreateTemplate(charlieCtx); err != nil {
		t.Fatalf("expected Charlie allowed CreateActorTemplate without external volume classes, got %v", err)
	}
	// Ungranted class: denied for both editor Charlie and bootstrap global owner Alice.
	if err := checkCreateTemplate(charlieCtx, "nfs-gold"); apierror.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected Charlie denied CreateActorTemplate on ungranted class, got %v", err)
	}
	if err := checkCreateTemplate(aliceCtx, "nfs-gold"); apierror.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected bootstrap owner Alice denied CreateActorTemplate on ungranted class, got %v", err)
	}
	// Grant team-alpha on nfs-gold: 1-class template succeeds, 2-class template still denied.
	if _, err := createClassPol(aliceCtx, grantReq); err != nil {
		t.Fatalf("CreateExternalVolumeClassAccessPolicy(nfs-gold) failed: %v", err)
	}
	if err := checkCreateTemplate(charlieCtx, "nfs-gold"); err != nil {
		t.Fatalf("expected Charlie allowed CreateActorTemplate on granted class, got %v", err)
	}
	if err := checkCreateTemplate(aliceCtx, "nfs-gold"); err != nil {
		t.Fatalf("expected Alice allowed CreateActorTemplate on granted class, got %v", err)
	}
	if err := checkCreateTemplate(charlieCtx, "nfs-gold", "ssd-fast"); apierror.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected Charlie denied CreateActorTemplate when second class is ungranted, got %v", err)
	}
	// Grant team-alpha on ssd-fast too: 2-class template succeeds.
	if _, err := createClassPol(aliceCtx, &ateapi.CreateExternalVolumeClassAccessPolicyRequest{
		ExternalVolumeClass: &ateapi.ObjectRef{Name: "ssd-fast"},
		AccessPolicy: &ateapi.AccessPolicy{
			Metadata: &ateapi.ResourceMetadata{Name: resources.SingletonName},
			Bindings: []*ateapi.Binding{{
				Role:    authz.RoleAllowedAtespace,
				Members: []string{"atespace:team-alpha"},
			}},
		},
	}); err != nil {
		t.Fatalf("CreateExternalVolumeClassAccessPolicy(ssd-fast) failed: %v", err)
	}
	if err := checkCreateTemplate(charlieCtx, "nfs-gold", "ssd-fast"); err != nil {
		t.Fatalf("expected Charlie allowed CreateActorTemplate when both classes are granted, got %v", err)
	}
	// Delete nfs-gold policy: 1-class template is denied again.
	if _, err := deleteClassPol(aliceCtx, &ateapi.DeleteExternalVolumeClassAccessPolicyRequest{
		ExternalVolumeClass: ref,
		Name:                resources.SingletonName,
	}); err != nil {
		t.Fatalf("DeleteExternalVolumeClassAccessPolicy(nfs-gold) failed: %v", err)
	}
	if err := checkCreateTemplate(charlieCtx, "nfs-gold"); apierror.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected Charlie denied CreateActorTemplate after policy delete, got %v", err)
	}
}
