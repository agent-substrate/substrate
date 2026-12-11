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

package authz

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
	authv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/ateclient"
	"go.ate.dev/substrate/internal/e2e"
	"go.ate.dev/substrate/internal/installdefaults"
	"go.ate.dev/substrate/internal/podidentity"
	"go.ate.dev/substrate/internal/resources"
)

// testSecurityRegression checks one case per threat, each in a subtest
// named for it. Every negative check has a positive control showing the
// request could have succeeded, because a denial that stops exercising its
// boundary keeps passing.
func testSecurityRegression(t *testing.T, ctx context.Context, f *fixture) {
	t.Run("authorization is enforced by default", func(t *testing.T) { testEnforcedByDefault(t, ctx, f) })
	t.Run("invalid credentials are rejected", func(t *testing.T) { testInvalidCredentials(t, ctx, f) })
	t.Run("no access across atespaces", func(t *testing.T) { testTenantCrossing(t, ctx, f) })
	t.Run("editor cannot grant itself owner", func(t *testing.T) { testPrivilegeEscalation(t, ctx, f) })
	t.Run("revocation takes effect", func(t *testing.T) { testRevocation(t, ctx, f) })
	t.Run("recreated atespace drops old grants", func(t *testing.T) { testAtespaceRecreated(t, ctx, f) })
	t.Run("recreated AccessPolicy rejects stale updates", func(t *testing.T) { testAccessPolicyRecreated(t, ctx, f) })
	t.Run("deleted ServiceAccount's token is rejected", func(t *testing.T) { testServiceAccountDeleted(t, ctx, f) })
	t.Run("token bound to a deleted pod is rejected", func(t *testing.T) { testBoundPodDeleted(t, ctx, f) })
	t.Run("WorkerService accepts only atelet", func(t *testing.T) { testWorkerServiceRequiresAtelet(t, ctx, f) })
	t.Run("atelet reads egress policies only for actors on its node", func(t *testing.T) { testAteletEgressPolicyOnItsNode(t, ctx, f) })
}

// testEnforcedByDefault checks that a default install enforces
// authorization: a ServiceAccount no policy names gets nothing. An install
// that left it off would pass every unit test.
func testEnforcedByDefault(t *testing.T, ctx context.Context, f *fixture) {
	nobody := newPrincipal(t, ctx, f.clients, f.atespace, "boundary-nobody")
	expectAll(t, ctx, []call{
		{"GetActor", f.bootstrap, getActor(f.actor), allowed},
		{"GetActor", nobody, getActor(f.actor), denied},
		{"CreateActor", nobody, createActorUnnamed(f.atespace, f.template), denied},
	})
}

// testInvalidCredentials checks that a bearer token ateapi can't verify is
// refused rather than treated as some caller.
func testInvalidCredentials(t *testing.T, ctx context.Context, f *fixture) {
	forged := &principal{name: "invalid-token", api: clientWithToken(t, ctx, "not-a-token")}
	expectAll(t, ctx, []call{
		{"GetActor", f.bootstrap, getActor(f.actor), allowed},
		{"GetActor", forged, getActor(f.actor), rejected},
	})
}

// testTenantCrossing checks that an editor of one atespace can't reach into
// another.
func testTenantCrossing(t *testing.T, ctx context.Context, f *fixture) {
	other := f.atespace + "-other"
	createAtespace(t, ctx, f.clients, other)
	grace := newPrincipal(t, ctx, f.clients, f.atespace, "boundary-grace")
	setAtespacePolicy(t, ctx, f.clients, other, binding("editor", grace))

	expectAll(t, ctx, []call{
		// Control: grace's grant on her own atespace works.
		{"ListActors in her atespace", grace, listActors(other), allowed},
		{"GetActor in another atespace", grace, getActor(f.actor), denied},
		{"CreateActor in another atespace", grace, createActorUnnamed(f.atespace, f.template), denied},
	})
}

// testPrivilegeEscalation checks that an editor can't rewrite the
// AccessPolicy to make itself owner, while an owner can update it.
func testPrivilegeEscalation(t *testing.T, ctx context.Context, f *fixture) {
	owner := newPrincipal(t, ctx, f.clients, f.atespace, "escalate-owner")
	editor := newPrincipal(t, ctx, f.clients, f.atespace, "escalate-editor")
	current := []*ateapi.Binding{binding("owner", owner), binding("editor", editor)}
	setAtespacePolicy(t, ctx, f.clients, f.atespace, current...)
	cleanupAtespacePolicy(t, f.clients, f.atespace)

	// updatePolicy rewrites the policy's bindings, guarded by the uid and
	// version the bootstrap owner reads just before, so the update is
	// otherwise valid.
	ref := &ateapi.ObjectRef{Name: f.atespace}
	updatePolicy := func(bindings ...*ateapi.Binding) rpc {
		return func(ctx context.Context, api *ateclient.Client) error {
			cur, err := f.clients.SubstrateAPI.GetAtespaceAccessPolicy(ctx, &ateapi.GetAtespaceAccessPolicyRequest{Atespace: ref, Name: resources.SingletonName})
			if err != nil {
				return err
			}
			_, err = api.UpdateAtespaceAccessPolicy(ctx, &ateapi.UpdateAtespaceAccessPolicyRequest{
				Atespace:     ref,
				AccessPolicy: &ateapi.AccessPolicy{Metadata: cur.GetMetadata(), Bindings: bindings},
			})
			return err
		}
	}

	// Wait for both grants to take effect, so the editor's denial below is
	// for its role and not for having none yet.
	expectAll(t, ctx, []call{
		{"GetActor", owner, getActor(f.actor), allowed},
		{"GetActor", editor, getActor(f.actor), allowed},
	})
	if t.Failed() {
		return
	}
	expectAll(t, ctx, []call{
		{"UpdateAtespaceAccessPolicy to make itself owner", editor, updatePolicy(binding("owner", owner, editor)), denied},
		// Control: the same request with the bindings unchanged, as owner.
		{"UpdateAtespaceAccessPolicy unchanged", owner, updatePolicy(current...), allowed},
	})
}

// testRevocation checks that removing a binding, downgrading a role and
// deleting the AccessPolicy each take effect on every ateapi replica, with
// no cached grant outliving the change. Steps run in order.
func testRevocation(t *testing.T, ctx context.Context, f *fixture) {
	carol := newPrincipal(t, ctx, f.clients, f.atespace, "revoke-carol")
	dan := newPrincipal(t, ctx, f.clients, f.atespace, "revoke-dan")
	erin := newPrincipal(t, ctx, f.clients, f.atespace, "revoke-erin")
	cleanupAtespacePolicy(t, f.clients, f.atespace)
	createActor := createActorUnnamed(f.atespace, f.template)

	for _, step := range []struct {
		name   string
		change func(t *testing.T)
		expect []call
	}{
		{
			name: "granted",
			change: func(t *testing.T) {
				setAtespacePolicy(t, ctx, f.clients, f.atespace, binding("editor", carol, dan), binding("viewer", erin))
			},
			expect: []call{
				{"CreateActor", carol, createActor, passedCheck},
				{"CreateActor", dan, createActor, passedCheck},
				{"CreateActor", erin, createActor, denied},
			},
		},
		{
			name: "binding removed",
			change: func(t *testing.T) {
				setAtespacePolicy(t, ctx, f.clients, f.atespace, binding("editor", dan), binding("viewer", erin))
			},
			expect: []call{
				{"CreateActor", carol, createActor, denied},
				{"GetActor", carol, getActor(f.actor), denied},
				{"CreateActor", dan, createActor, passedCheck},
			},
		},
		{
			name: "editor downgraded to viewer",
			change: func(t *testing.T) {
				setAtespacePolicy(t, ctx, f.clients, f.atespace, binding("viewer", dan, erin))
			},
			expect: []call{
				{"CreateActor", dan, createActor, denied},
				{"GetActor", dan, getActor(f.actor), allowed},
			},
		},
		{
			name: "AccessPolicy deleted",
			change: func(t *testing.T) {
				if err := deleteAtespacePolicy(ctx, f.clients, f.atespace); err != nil {
					t.Fatalf("DeleteAtespaceAccessPolicy: %v", err)
				}
			},
			expect: []call{
				{"GetActor", dan, getActor(f.actor), denied},
				{"GetActor", erin, getActor(f.actor), denied},
				{"GetActor", f.bootstrap, getActor(f.actor), allowed},
			},
		},
	} {
		if !t.Run(step.name, func(t *testing.T) {
			step.change(t)
			expectAll(t, ctx, step.expect)
		}) {
			// Later steps assume this one's change took effect.
			t.FailNow()
		}
	}
}

// testAtespaceRecreated checks that grants on an atespace go with it:
// deleting an atespace and creating another with the same name doesn't
// hand the new one's access to the old one's members.
func testAtespaceRecreated(t *testing.T, ctx context.Context, f *fixture) {
	name := f.atespace + "-aba"
	frank := newPrincipal(t, ctx, f.clients, f.atespace, "aba-frank")
	createAtespace(t, ctx, f.clients, name)
	setAtespacePolicy(t, ctx, f.clients, name, binding("owner", frank))
	expectAll(t, ctx, []call{{"GetAtespace", frank, getAtespace(name), allowed}})
	if t.Failed() {
		return
	}

	if err := deleteAtespace(ctx, f.clients, name); err != nil {
		t.Fatalf("DeleteAtespace %q: %v", name, err)
	}
	createAtespace(t, ctx, f.clients, name)
	expectAll(t, ctx, []call{
		{"GetAtespace", frank, getAtespace(name), denied},
		{"GetAtespace", f.bootstrap, getAtespace(name), allowed},
	})
}

// testAccessPolicyRecreated checks that a deleted and recreated AccessPolicy
// is a new object: it carries none of the old one's bindings, and an update
// guarded by the old one's uid is rejected rather than applied to it.
func testAccessPolicyRecreated(t *testing.T, ctx context.Context, f *fixture) {
	gina := newPrincipal(t, ctx, f.clients, f.atespace, "aba-gina")
	setAtespacePolicy(t, ctx, f.clients, f.atespace, binding("viewer", gina))
	cleanupAtespacePolicy(t, f.clients, f.atespace)
	expectAll(t, ctx, []call{{"GetActor", gina, getActor(f.actor), allowed}})
	if t.Failed() {
		return
	}

	ref := &ateapi.ObjectRef{Name: f.atespace}
	old, err := f.clients.SubstrateAPI.GetAtespaceAccessPolicy(ctx, &ateapi.GetAtespaceAccessPolicyRequest{Atespace: ref, Name: resources.SingletonName})
	if err != nil {
		t.Fatalf("GetAtespaceAccessPolicy: %v", err)
	}
	if err := deleteAtespacePolicy(ctx, f.clients, f.atespace); err != nil {
		t.Fatalf("DeleteAtespaceAccessPolicy: %v", err)
	}
	if _, err := f.clients.SubstrateAPI.CreateAtespaceAccessPolicy(ctx, &ateapi.CreateAtespaceAccessPolicyRequest{
		Atespace:     ref,
		AccessPolicy: &ateapi.AccessPolicy{Metadata: &ateapi.ResourceMetadata{Name: resources.SingletonName}},
	}); err != nil {
		t.Fatalf("CreateAtespaceAccessPolicy: %v", err)
	}

	// The new policy has none of the old one's bindings.
	expectAll(t, ctx, []call{{"GetActor", gina, getActor(f.actor), denied}})

	// An update guarded by the old policy's uid and version must not apply
	// to the new one.
	_, err = f.clients.SubstrateAPI.UpdateAtespaceAccessPolicy(ctx, &ateapi.UpdateAtespaceAccessPolicyRequest{
		Atespace:     ref,
		AccessPolicy: &ateapi.AccessPolicy{Metadata: old.GetMetadata(), Bindings: []*ateapi.Binding{binding("owner", gina)}},
	})
	if status.Code(err) != codes.Aborted {
		t.Errorf("UpdateAtespaceAccessPolicy with the deleted policy's uid: got %v, want %v", err, codes.Aborted)
	}
	cur, err := f.clients.SubstrateAPI.GetAtespaceAccessPolicy(ctx, &ateapi.GetAtespaceAccessPolicyRequest{Atespace: ref, Name: resources.SingletonName})
	if err != nil {
		t.Fatalf("GetAtespaceAccessPolicy: %v", err)
	}
	if len(cur.GetBindings()) != 0 {
		t.Errorf("recreated AccessPolicy bindings = %v, want none", cur.GetBindings())
	}
}

// testServiceAccountDeleted checks that a ServiceAccount token stops working
// once its ServiceAccount is deleted, also after another ServiceAccount with
// the same name replaces it. The policy names the ServiceAccount, so the new
// one's token keeps the grant.
func testServiceAccountDeleted(t *testing.T, ctx context.Context, f *fixture) {
	const name = "deleted-zed"
	old := newPrincipal(t, ctx, f.clients, f.atespace, name)
	setAtespacePolicy(t, ctx, f.clients, f.atespace, binding("viewer", old))
	cleanupAtespacePolicy(t, f.clients, f.atespace)
	expectAll(t, ctx, []call{{"GetActor", old, getActor(f.actor), allowed}})
	if t.Failed() {
		return
	}

	if err := f.clients.K8s.CoreV1().ServiceAccounts(f.atespace).Delete(ctx, name, metav1.DeleteOptions{}); err != nil {
		t.Fatalf("deleting ServiceAccount %s/%s: %v", f.atespace, name, err)
	}
	expectAll(t, ctx, []call{{"GetActor", old, getActor(f.actor), unauthenticated}})

	recreated := newPrincipal(t, ctx, f.clients, f.atespace, name)
	expectAll(t, ctx, []call{
		{"GetActor", old, getActor(f.actor), unauthenticated},
		{"GetActor", recreated, getActor(f.actor), allowed},
	})
}

// neverPulledImage is the base image in .ko.yaml. The pod using it never
// runs, so it is never pulled.
const neverPulledImage = "gcr.io/distroless/static-debian13:nonroot@sha256:18f4cc26c9ffa7f20a359298be7deadac5c607c8e03a02b8119f1a5fc2f82c99"

// testBoundPodDeleted checks that a token bound to a pod stops working once
// the pod is deleted, while a token for the same ServiceAccount without a
// bound object keeps working. The pod has a scheduling gate, so it never
// runs.
func testBoundPodDeleted(t *testing.T, ctx context.Context, f *fixture) {
	const name = "bound-yan"
	unbound := newPrincipal(t, ctx, f.clients, f.atespace, name)
	pods := f.clients.K8s.CoreV1().Pods(f.atespace)
	pod, err := pods.Create(ctx, &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: corev1.PodSpec{
			ServiceAccountName:           name,
			AutomountServiceAccountToken: ptr.To(false),
			SchedulingGates:              []corev1.PodSchedulingGate{{Name: "ate.dev/authz-e2e"}},
			SecurityContext: &corev1.PodSecurityContext{
				RunAsNonRoot:   ptr.To(true),
				SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
			},
			Containers: []corev1.Container{{
				Name:  "never-runs",
				Image: neverPulledImage,
				SecurityContext: &corev1.SecurityContext{
					AllowPrivilegeEscalation: ptr.To(false),
					Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
				},
			}},
		},
	}, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("creating pod %s/%s: %v", f.atespace, name, err)
	}
	bound := principalFor(t, ctx, f.clients, f.atespace, name, &authv1.BoundObjectReference{
		Kind: "Pod", APIVersion: "v1", Name: pod.Name, UID: pod.UID,
	})
	setAtespacePolicy(t, ctx, f.clients, f.atespace, binding("viewer", unbound))
	cleanupAtespacePolicy(t, f.clients, f.atespace)
	expectAll(t, ctx, []call{
		{"GetActor with the pod-bound token", bound, getActor(f.actor), allowed},
		{"GetActor with an unbound token", unbound, getActor(f.actor), allowed},
	})
	if t.Failed() {
		return
	}

	if err := pods.Delete(ctx, name, metav1.DeleteOptions{}); err != nil {
		t.Fatalf("deleting pod %s/%s: %v", f.atespace, name, err)
	}
	expectAll(t, ctx, []call{
		{"GetActor with the pod-bound token", bound, getActor(f.actor), unauthenticated},
		{"GetActor with an unbound token", unbound, getActor(f.actor), allowed},
	})
}

// testWorkerServiceRequiresAtelet checks that WorkerService rejects every
// caller but atelet. Its RPCs skip the permission checks; each handler
// authenticates atelet by its mTLS certificate, so that is all that guards
// them. A bearer token is rejected even when it is atelet's own
// ServiceAccount's or the bootstrap owner's.
func testWorkerServiceRequiresAtelet(t *testing.T, ctx context.Context, f *fixture) {
	ns := e2e.SystemNamespace()
	sa := installdefaults.AteletServiceAccount
	// Every install creates atelet's ServiceAccount, so a missing one fails
	// the test rather than skipping these checks.
	if !serviceAccountExists(t, ctx, f.clients, ns, sa) {
		t.Fatalf("ServiceAccount %s/%s not found", ns, sa)
	}
	ateletToken := principalFor(t, ctx, f.clients, ns, sa, nil)

	// The worker named is never created: a handler that let the caller
	// through would answer NotFound, not reject it.
	worker := &ateapi.ObjectRef{Name: "authz-missing"}
	registerWorker := func(ctx context.Context, api *ateclient.Client) error {
		_, err := api.WorkerService().RegisterWorker(ctx, &ateapi.RegisterWorkerRequest{Worker: worker})
		return err
	}
	requestSuspend := func(ctx context.Context, api *ateclient.Client) error {
		_, err := api.WorkerService().RequestActorSuspend(ctx, &ateapi.RequestActorSuspendRequest{Worker: worker, Actor: f.actor})
		return err
	}
	// This handler validates the request before authenticating the caller,
	// so the request must be valid. The CSR is parsed only after
	// authentication, so it needn't be a real one.
	mintWorkerCert := func(ctx context.Context, api *ateclient.Client) error {
		_, err := api.WorkerService().MintWorkerActorCertificate(ctx, &ateapi.MintWorkerActorCertificateRequest{
			Worker:                    worker,
			Actor:                     f.actor,
			ActorUid:                  "00000000-0000-4000-8000-000000000000",
			CertificateSigningRequest: []byte("not a CSR"),
		})
		return err
	}
	// This handler also validates the request before authenticating the
	// caller, so the request must be valid.
	mintWorkerJWT := func(ctx context.Context, api *ateclient.Client) error {
		_, err := api.WorkerService().MintWorkerActorJwt(ctx, &ateapi.MintWorkerActorJwtRequest{
			Actor:     f.actor,
			ActorUid:  "00000000-0000-4000-8000-000000000000",
			Audiences: []string{"authz-e2e"},
		})
		return err
	}
	reportSnapshotState := func(ctx context.Context, api *ateclient.Client) error {
		_, err := api.WorkerService().ReportActorSnapshotState(ctx, &ateapi.ReportActorSnapshotStateRequest{
			Actor:    f.actor,
			ActorUid: "00000000-0000-4000-8000-000000000000",
			State:    &ateapi.ActorSnapshotState{},
		})
		return err
	}

	expectAll(t, ctx, []call{
		{"RegisterWorker", f.bootstrap, registerWorker, rejected},
		{"RegisterWorker", ateletToken, registerWorker, rejected},
		{"RequestActorSuspend", f.bootstrap, requestSuspend, rejected},
		{"RequestActorSuspend", ateletToken, requestSuspend, rejected},
		{"MintWorkerActorCertificate", f.bootstrap, mintWorkerCert, rejected},
		{"MintWorkerActorCertificate", ateletToken, mintWorkerCert, rejected},
		{"MintWorkerActorJwt", f.bootstrap, mintWorkerJWT, rejected},
		{"MintWorkerActorJwt", ateletToken, mintWorkerJWT, rejected},
		{"ReportActorSnapshotState", f.bootstrap, reportSnapshotState, rejected},
		{"ReportActorSnapshotState", ateletToken, reportSnapshotState, rejected},
	})
}

// testAteletEgressPolicyOnItsNode checks that atelet, authenticated over mTLS
// with its pod certificate, cannot read the egress policy of an Actor its node
// does not host.
func testAteletEgressPolicyOnItsNode(t *testing.T, ctx context.Context, f *fixture) {
	e2e.EnsureEgressPolicy(t, ctx, f.clients, f.actor)
	// No node has this name, so it hosts no Actor.
	elsewhere := ateletOnNode(t, ctx, f, "authz-no-such-node")
	getEgressPolicy := func(ctx context.Context, api *ateclient.Client) error {
		_, err := api.GetActorEgressPolicy(ctx, &ateapi.GetActorEgressPolicyRequest{Actor: f.actor, Name: resources.SingletonName})
		return err
	}
	expectAll(t, ctx, []call{
		{"GetActorEgressPolicy", f.bootstrap, getEgressPolicy, allowed},
		{"GetActorEgressPolicy", elsewhere, getEgressPolicy, exactly(codes.NotFound)},
	})
}

// ateletOnNode returns a principal that calls ateapi over mTLS as atelet on
// node. The podidentity signer takes the identity, node included, from the
// PodCertificateRequest, so the certificate is the one atelet on node would
// hold.
func ateletOnNode(t *testing.T, ctx context.Context, f *fixture, node string) *principal {
	t.Helper()
	cert, err := podidentity.RequestCertificate(ctx, f.clients.K8s, node, e2e.SystemNamespace(), installdefaults.AteletServiceAccount, 2*time.Minute)
	if err != nil {
		t.Fatalf("requesting atelet's podidentity certificate for node %s: %v", node, err)
	}
	// RouterTLSConfig trusts the servicedns signer, which also issues
	// ateapi's serving certificate.
	tlsCfg, err := e2e.RouterTLSConfig(ctx, &cert)
	if err != nil {
		t.Fatalf("building TLS config: %v", err)
	}
	apiService := installdefaults.APIServiceName
	if n := os.Getenv(ateclient.APIServiceEnv); n != "" {
		apiService = n
	}
	tlsCfg.ServerName = fmt.Sprintf("%s.%s.svc", apiService, e2e.SystemNamespace())
	connectCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	// The client still sends a bearer token, but ateapi takes the identity
	// from the client certificate first.
	api, err := ateclient.NewClient(connectCtx, e2e.KubeConfig, e2e.KubeContext, "", "", false,
		grpc.WithTransportCredentials(credentials.NewTLS(tlsCfg)))
	if err != nil {
		t.Fatalf("ateclient.NewClient: %v", err)
	}
	t.Cleanup(api.Close)
	return &principal{name: "atelet on " + node, api: api}
}
