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

package rbacauthz

import (
	"context"
	"os"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"

	"go.ate.dev/substrate/internal/testenv"
)

// These tests run the Authorizer against a real kube-apiserver, because the
// fake clientset does not enforce RBAC. They check that the Roles and
// RoleBindings from the guide allow and deny reviews as the guide says.

var adminConfig *rest.Config

func TestMain(m *testing.M) {
	cfg, stopEnv := testenv.Start()
	adminConfig = cfg
	code := m.Run()
	stopEnv()
	os.Exit(code)
}

// providerUser is the user name of the provider's ServiceAccount.
const providerUser = "system:serviceaccount:ate-system:k8s-credential-provider"

// fixture creates RBAC objects as the cluster admin.
type fixture struct {
	t     *testing.T
	admin kubernetes.Interface
}

func newFixture(t *testing.T) fixture {
	t.Helper()
	return fixture{t: t, admin: kubernetes.NewForConfigOrDie(adminConfig)}
}

// namespace creates a namespace with a generated name, so the test can run
// more than once against one API server.
func (f fixture) namespace() string {
	f.t.Helper()
	ns, err := f.admin.CoreV1().Namespaces().Create(f.t.Context(), &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{GenerateName: "rbacauthz-"},
	}, metav1.CreateOptions{})
	if err != nil {
		f.t.Fatalf("creating namespace: %v", err)
	}
	return ns.Name
}

// grant creates the Role and RoleBinding a tenant would write. They let group
// use the named Secrets in namespace, or every Secret when no name is given.
func (f fixture) grant(namespace, group string, secrets ...string) {
	f.t.Helper()
	role, err := f.admin.RbacV1().Roles(namespace).Create(f.t.Context(), &rbacv1.Role{
		ObjectMeta: metav1.ObjectMeta{GenerateName: "use-credentials-"},
		Rules: []rbacv1.PolicyRule{{
			APIGroups:     []string{Group},
			Resources:     []string{Resource},
			Verbs:         []string{Verb},
			ResourceNames: secrets,
		}},
	}, metav1.CreateOptions{})
	if err != nil {
		f.t.Fatalf("creating Role: %v", err)
	}
	f.bind(namespace, rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: role.Name},
		rbacv1.Subject{APIGroup: rbacv1.GroupName, Kind: rbacv1.GroupKind, Name: group})
}

func (f fixture) bind(namespace string, role rbacv1.RoleRef, subject rbacv1.Subject) {
	f.t.Helper()
	if _, err := f.admin.RbacV1().RoleBindings(namespace).Create(f.t.Context(), &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{GenerateName: "bind-"},
		RoleRef:    role,
		Subjects:   []rbacv1.Subject{subject},
	}, metav1.CreateOptions{}); err != nil {
		f.t.Fatalf("creating RoleBinding: %v", err)
	}
}

// providerClusterRole creates the ClusterRole the provider needs in each
// namespace it serves, and returns its name.
func (f fixture) providerClusterRole() string {
	f.t.Helper()
	role, err := f.admin.RbacV1().ClusterRoles().Create(f.t.Context(), &rbacv1.ClusterRole{
		ObjectMeta: metav1.ObjectMeta{GenerateName: "credential-provider-"},
		Rules: []rbacv1.PolicyRule{
			{APIGroups: []string{""}, Resources: []string{"secrets"}, Verbs: []string{"get"}},
			{APIGroups: []string{"authorization.k8s.io"}, Resources: []string{"localsubjectaccessreviews"}, Verbs: []string{"create"}},
		},
	}, metav1.CreateOptions{})
	if err != nil {
		f.t.Fatalf("creating ClusterRole: %v", err)
	}
	return role.Name
}

// authorizerAs returns an Authorizer with no cache that acts as user, or as
// the cluster admin when user is empty.
func authorizerAs(user string) *Authorizer {
	cfg := rest.CopyConfig(adminConfig)
	cfg.Impersonate = rest.ImpersonationConfig{UserName: user}
	return New(kubernetes.NewForConfigOrDie(cfg).AuthorizationV1(), 0)
}

func allowed(t *testing.T, a *Authorizer, atespace, namespace, secret string) bool {
	t.Helper()
	ok, err := a.Allowed(t.Context(), atespace, namespace, secret)
	if err != nil {
		t.Fatalf("Allowed(%q, %q, %q): %v", atespace, namespace, secret, err)
	}
	return ok
}

// waitAllowed waits for a grant to take effect. The API server reads Roles and
// RoleBindings from a cache, which lags a little behind a write.
func waitAllowed(t *testing.T, a *Authorizer, atespace, namespace, secret string) {
	t.Helper()
	err := wait.PollUntilContextTimeout(t.Context(), 20*time.Millisecond, 15*time.Second, true, func(ctx context.Context) (bool, error) {
		return a.Allowed(ctx, atespace, namespace, secret)
	})
	if err != nil {
		t.Fatalf("Allowed(%q, %q, %q) never became true: %v", atespace, namespace, secret, err)
	}
}

func TestAuthorizerAgainstRBAC(t *testing.T) {
	admin := authorizerAs("")

	t.Run("no grant denies", func(t *testing.T) {
		ns := newFixture(t).namespace()
		if allowed(t, admin, "team-a", ns, "api-key") {
			t.Error("a namespace with no grant allowed team-a")
		}
	})

	t.Run("grant to an atespace", func(t *testing.T) {
		f := newFixture(t)
		ns, other := f.namespace(), f.namespace()
		f.grant(ns, ActorsGroup+":team-a")
		waitAllowed(t, admin, "team-a", ns, "api-key")
		if allowed(t, admin, "team-b", ns, "api-key") {
			t.Error("a grant to team-a allowed team-b")
		}
		if allowed(t, admin, "team-a", other, "api-key") {
			t.Error("a grant in one namespace allowed team-a in another")
		}
	})

	t.Run("grant narrowed to a secret", func(t *testing.T) {
		f := newFixture(t)
		ns := f.namespace()
		f.grant(ns, ActorsGroup+":team-a", "api-key")
		waitAllowed(t, admin, "team-a", ns, "api-key")
		if allowed(t, admin, "team-a", ns, "other-key") {
			t.Error("a grant of api-key allowed other-key")
		}
	})

	t.Run("grant to every actor", func(t *testing.T) {
		f := newFixture(t)
		ns := f.namespace()
		f.grant(ns, ActorsGroup)
		waitAllowed(t, admin, "team-a", ns, "api-key")
		if !allowed(t, admin, "team-b", ns, "api-key") {
			t.Error("a grant to every actor denied team-b")
		}
	})

	// The provider has a RoleBinding only in namespaces that opt in. In any
	// other namespace it is refused, even if a tenant grant exists there.
	t.Run("provider not bound in the namespace", func(t *testing.T) {
		f := newFixture(t)
		bound, unbound := f.namespace(), f.namespace()
		f.bind(bound, rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: f.providerClusterRole()},
			rbacv1.Subject{Kind: rbacv1.ServiceAccountKind, Name: "k8s-credential-provider", Namespace: "ate-system"})
		f.grant(bound, ActorsGroup+":team-a")
		f.grant(unbound, ActorsGroup+":team-a")

		provider := authorizerAs(providerUser)
		waitAllowed(t, provider, "team-a", bound, "api-key")
		// The tenant grant in the unbound namespace works, so a refusal
		// there can only come from the provider's missing RoleBinding.
		waitAllowed(t, admin, "team-a", unbound, "api-key")
		if allowed(t, provider, "team-a", unbound, "api-key") {
			t.Error("the provider reviewed access in a namespace it is not bound in")
		}
		// The provider has no RoleBinding in a namespace that does not exist.
		if allowed(t, provider, "team-a", "no-such-namespace", "api-key") {
			t.Error("the provider reviewed access in a namespace that does not exist")
		}
	})

	// The provider does not check that the names in a credential URI are valid
	// Kubernetes names, so the API server sees whatever a tenant wrote. Each
	// case must come back as a denial. An error would not be cached, and
	// callers would retry it.
	t.Run("names the cluster cannot hold", func(t *testing.T) {
		ns := newFixture(t).namespace()
		for _, tc := range []struct{ name, namespace, secret string }{
			{name: "namespace that does not exist", namespace: "no-such-namespace", secret: "api-key"},
			{name: "namespace with invalid syntax", namespace: "Not_A_Namespace", secret: "api-key"},
			{name: "secret with invalid syntax", namespace: ns, secret: "*:Not A Secret"},
		} {
			if allowed(t, admin, "team-a", tc.namespace, tc.secret) {
				t.Errorf("%s: allowed", tc.name)
			}
		}
	})
}
