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

package main

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/client-go/kubernetes"

	"go.ate.dev/substrate/cmd/credential-provider/kubernetes-secrets/internal/rbacauthz"
)

// rbacAuthorizer is the authorizer for kubernetes-rbac mode. It asks
// Kubernetes RBAC whether an atespace may use a Secret.
type rbacAuthorizer struct {
	rbac *rbacauthz.Authorizer
}

// newRBACAuthorizer returns the authorizer for kubernetes-rbac mode. It reuses
// each decision for ttl. With a ttl of 0 it asks the API server on every
// fetch.
func newRBACAuthorizer(client kubernetes.Interface, ttl time.Duration) rbacAuthorizer {
	return rbacAuthorizer{rbac: rbacauthz.New(client.AuthorizationV1(), ttl)}
}

func (rbacAuthorizer) mode() string { return authzModeKubernetesRBAC }

// authorize refuses the fetch when RBAC does not let the atespace use the
// Secret. If the review fails, it refuses with Unavailable.
func (a rbacAuthorizer) authorize(ctx context.Context, atespace string, ref SecretRef) error {
	allowed, err := a.rbac.Allowed(ctx, atespace, ref.Namespace, ref.Name)
	if err != nil {
		return status.Errorf(codes.Unavailable, "authorizing secret %s/%s: %v", ref.Namespace, ref.Name, err)
	}
	if !allowed {
		slog.WarnContext(ctx, "credential request denied: access review denied",
			slog.String("atespace", atespace), slog.String("namespace", ref.Namespace), slog.String("secret", ref.Name))
		return notPermitted(atespace, ref)
	}
	return nil
}

// authorizeSecret always allows. The review already covered this Secret, and
// RBAC grants do not look at labels.
func (rbacAuthorizer) authorizeSecret(context.Context, string, SecretRef, map[string]string) error {
	return nil
}

// accessReview describes the review for the /statusz page.
var accessReview = fmt.Sprintf("%s %s.%s/<secret> in the Secret's namespace, as group %s:<atespace> or %s",
	rbacauthz.Verb, rbacauthz.Resource, rbacauthz.Group, rbacauthz.ActorsGroup, rbacauthz.ActorsGroup)

func (rbacAuthorizer) describe(page *statusContext) { page.AccessReview = accessReview }
