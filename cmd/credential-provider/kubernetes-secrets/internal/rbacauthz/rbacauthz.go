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

// Package rbacauthz checks with Kubernetes RBAC whether an atespace may use a
// Secret. A Role and RoleBinding in the Secret's namespace grant the access.
// The provider asks the API server with a LocalSubjectAccessReview.
package rbacauthz

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"golang.org/x/sync/singleflight"
	authorizationv1 "k8s.io/api/authorization/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/cache"
	authorizationv1client "k8s.io/client-go/kubernetes/typed/authorization/v1"
)

// A grant is an RBAC rule that allows Verb on Resource in Group. The resource
// name is the Secret's name. No API serves this resource, so the rule gives no
// access to the Kubernetes API.
const (
	Group    = "credprovider.ate.dev"
	Resource = "credentials"
	Verb     = "use"
)

// ActorsGroup is the group every actor belongs to in a review. An actor also
// belongs to ActorsGroup + ":" + its atespace.
const ActorsGroup = "ate.dev:actors"

// maxDecisions is the most decisions the cache holds. The cache needs a limit
// because it also keeps denials, and tenants choose the namespace and Secret
// names in the key.
const maxDecisions = 8192

// ReviewTimeout is how long one review may take. A review keeps running after
// its caller gives up, so it needs its own deadline. The value matches
// injectionTimeout in atenet-egress, which limits the whole fetch.
const ReviewTimeout = 4 * time.Second

// Authorizer reports whether Kubernetes RBAC lets an atespace use a Secret.
type Authorizer struct {
	client authorizationv1client.LocalSubjectAccessReviewsGetter

	// ttl is how long a decision, allow or deny, is reused. 0 disables caching.
	ttl time.Duration
	// decisions maps "atespace/namespace/secret" to a bool until ttl passes.
	decisions *cache.LRUExpireCache
	// flight lets concurrent reviews of one key share one API call.
	flight singleflight.Group
}

// New returns an Authorizer that reuses each decision for ttl. With a ttl of 0
// it asks the API server on every call.
func New(client authorizationv1client.LocalSubjectAccessReviewsGetter, ttl time.Duration) *Authorizer {
	return &Authorizer{client: client, ttl: ttl, decisions: cache.NewLRUExpireCache(maxDecisions)}
}

// Allowed reports whether atespace may use the Secret in namespace. An error
// means the API server reached no decision. Errors are not cached.
func (a *Authorizer) Allowed(ctx context.Context, atespace, namespace, secret string) (bool, error) {
	// None of the three parts can contain "/", so two different requests
	// never share a key. An atespace is a DNS label. The namespace and secret
	// each come from a single URI path segment.
	key := atespace + "/" + namespace + "/" + secret
	if allowed, ok := a.cached(key); ok {
		return allowed, nil
	}

	// The review keeps running if the first caller gives up, so the other
	// callers waiting on it still get an answer.
	ch := a.flight.DoChan(key, func() (any, error) {
		// Another review may have finished since the cache miss above. If so,
		// use its decision.
		if allowed, ok := a.cached(key); ok {
			return allowed, nil
		}
		reviewCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), ReviewTimeout)
		defer cancel()
		allowed, err := a.secretAccessReview(reviewCtx, atespace, namespace, secret)
		if err != nil {
			return nil, err
		}
		if a.ttl > 0 {
			a.decisions.Add(key, allowed, a.ttl)
		}
		return allowed, nil
	})
	select {
	case <-ctx.Done():
		return false, ctx.Err()
	case res := <-ch:
		if res.Err != nil {
			return false, res.Err
		}
		return res.Val.(bool), nil
	}
}

func (a *Authorizer) cached(key string) (bool, bool) {
	v, ok := a.decisions.Get(key)
	allowed, _ := v.(bool)
	return allowed, ok
}

// secretAccessReview sends one review to the API server. If the API server
// forbids the review itself, the result is a denial. That happens when the
// provider has no RoleBinding in the namespace, or the namespace does not
// exist.
func (a *Authorizer) secretAccessReview(ctx context.Context, atespace, namespace, secret string) (bool, error) {
	review, err := a.client.LocalSubjectAccessReviews(namespace).Create(ctx, &authorizationv1.LocalSubjectAccessReview{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace},
		Spec: authorizationv1.SubjectAccessReviewSpec{
			// The review names no user. Decisions are cached per atespace,
			// so they must not depend on which actor asked.
			Groups: []string{ActorsGroup + ":" + atespace, ActorsGroup},
			ResourceAttributes: &authorizationv1.ResourceAttributes{
				Namespace: namespace,
				Verb:      Verb,
				Group:     Group,
				Resource:  Resource,
				Name:      secret,
			},
		},
	}, metav1.CreateOptions{})
	if k8serrors.IsForbidden(err) {
		slog.WarnContext(ctx, "access review forbidden: the provider may not review access in this namespace",
			slog.String("namespace", namespace), slog.Any("err", err))
		return false, nil
	}
	if err != nil {
		slog.ErrorContext(ctx, "access review failed",
			slog.String("atespace", atespace), slog.String("namespace", namespace), slog.String("secret", secret), slog.Any("err", err))
		return false, err
	}
	if evalErr := review.Status.EvaluationError; evalErr != "" {
		if !review.Status.Allowed && !review.Status.Denied {
			// No authorizer allowed or denied the review, for example
			// because the API server could not reach a webhook authorizer.
			// Returning an error keeps this from being cached as a denial.
			err := fmt.Errorf("no decision: %s", evalErr)
			slog.ErrorContext(ctx, "access review failed",
				slog.String("atespace", atespace), slog.String("namespace", namespace), slog.String("secret", secret), slog.Any("err", err))
			return false, err
		}
		// One authorizer failed, and another allowed or denied the review.
		slog.WarnContext(ctx, "access review returned an evaluation error",
			slog.String("atespace", atespace), slog.String("namespace", namespace), slog.String("secret", secret),
			slog.String("evaluation_error", evalErr))
	}
	return review.Status.Allowed, nil
}
