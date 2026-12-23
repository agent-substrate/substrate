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
	"errors"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	authorizationv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	typedauthorizationv1 "k8s.io/client-go/kubernetes/typed/authorization/v1"
	k8stesting "k8s.io/client-go/testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.ate.dev/substrate/api/credprovider/v1"
	"go.ate.dev/substrate/cmd/credential-provider/kubernetes-secrets/internal/rbacauthz"
)

// reviewAnswer is how the fake API server answers one access review.
type reviewAnswer struct {
	allowed bool
	// denied is an explicit denial by an authorizer. RBAC never sets it: a
	// request that no rule allows has neither allowed nor denied.
	denied bool
	// evalErr is the review's status.evaluationError.
	evalErr string
	// err makes the create call itself fail.
	err error
}

var (
	reviewAllow = reviewAnswer{allowed: true}
	reviewDeny  = reviewAnswer{}
)

// reviewedClient returns a fake clientset that holds objects and answers each
// access review with what answer returns. The reactor is required. Without
// it, the fake stores each review under an empty name, and the second review
// in a namespace fails with AlreadyExists.
func reviewedClient(answer func(*authorizationv1.LocalSubjectAccessReview) reviewAnswer, objects ...runtime.Object) *fake.Clientset {
	client := fake.NewSimpleClientset(objects...)
	client.PrependReactor("create", "localsubjectaccessreviews", func(action k8stesting.Action) (bool, runtime.Object, error) {
		review := action.(k8stesting.CreateAction).GetObject().(*authorizationv1.LocalSubjectAccessReview)
		a := answer(review)
		if a.err != nil {
			return true, nil, a.err
		}
		answered := review.DeepCopy()
		answered.Status = authorizationv1.SubjectAccessReviewStatus{Allowed: a.allowed, Denied: a.denied, EvaluationError: a.evalErr}
		return true, answered, nil
	})
	return client
}

func alwaysAllow(*authorizationv1.LocalSubjectAccessReview) reviewAnswer { return reviewAllow }

// rbacServer returns a provider in kubernetes-rbac mode that uses client.
func rbacServer(client kubernetes.Interface, secretTTL, reviewTTL time.Duration) *Server {
	return NewServer(client, newRBACAuthorizer(client, reviewTTL), secretTTL)
}

func countActions(client *fake.Clientset, verb, resource string) int {
	n := 0
	for _, a := range client.Actions() {
		if a.Matches(verb, resource) {
			n++
		}
	}
	return n
}

// In kubernetes-rbac mode a fetch succeeds only if an access review allows
// it. Each decision, allow or deny, is reused for the TTL. Decisions are kept
// per atespace, namespace and Secret. A failed review is not reused.
func TestFetchSecretAccessReview(t *testing.T) {
	const teamA = "spiffe://substrate-actor.local/actor/team-a/my-actor"
	const teamB = "spiffe://substrate-actor.local/actor/team-b/my-actor"
	forbidden := k8serrors.NewForbidden(
		authorizationv1.Resource("localsubjectaccessreviews"), "", errors.New("not bound in this namespace"))
	unavailable := k8serrors.NewServiceUnavailable("apiserver is shutting down")

	type fetch struct {
		// wait is how long to sleep before this fetch, on synctest's clock.
		wait time.Duration
		// actor defaults to teamA.
		actor string
		// ref is <namespace>/<secret>/<key>, and defaults to
		// ns1/example-api/token.
		ref      string
		wantCode codes.Code
	}
	tests := []struct {
		name      string
		reviewTTL time.Duration
		secretTTL time.Duration
		// answers are returned to reviews in the order the reviews arrive.
		answers     []reviewAnswer
		fetches     []fetch
		wantReviews int
		wantGets    int
	}{
		{
			name:        "allowed",
			answers:     []reviewAnswer{reviewAllow},
			fetches:     []fetch{{}},
			wantReviews: 1,
			wantGets:    1,
		},
		{
			name:        "denied reads no secret",
			answers:     []reviewAnswer{reviewDeny},
			fetches:     []fetch{{wantCode: codes.PermissionDenied}},
			wantReviews: 1,
		},
		{
			name:        "allow reused for another key",
			reviewTTL:   time.Hour,
			answers:     []reviewAnswer{reviewAllow},
			fetches:     []fetch{{}, {ref: "ns1/example-api/user"}},
			wantReviews: 1,
			wantGets:    2,
		},
		{
			name:        "denial reused",
			reviewTTL:   time.Hour,
			answers:     []reviewAnswer{reviewDeny},
			fetches:     []fetch{{wantCode: codes.PermissionDenied}, {wantCode: codes.PermissionDenied}},
			wantReviews: 1,
		},
		{
			name:        "forbidden review is a reused denial",
			reviewTTL:   time.Hour,
			answers:     []reviewAnswer{{err: forbidden}},
			fetches:     []fetch{{wantCode: codes.PermissionDenied}, {wantCode: codes.PermissionDenied}},
			wantReviews: 1,
		},
		{
			name:        "evaluation error with no decision is not cached",
			reviewTTL:   time.Hour,
			answers:     []reviewAnswer{{evalErr: "calling webhook authorizer: connection refused"}, reviewAllow},
			fetches:     []fetch{{wantCode: codes.Unavailable}, {}},
			wantReviews: 2,
			wantGets:    1,
		},
		{
			name:        "evaluation error keeps an explicit denial",
			reviewTTL:   time.Hour,
			answers:     []reviewAnswer{{denied: true, evalErr: "calling webhook authorizer: connection refused"}},
			fetches:     []fetch{{wantCode: codes.PermissionDenied}, {wantCode: codes.PermissionDenied}},
			wantReviews: 1,
		},
		{
			name:        "evaluation error keeps the allow",
			answers:     []reviewAnswer{{allowed: true, evalErr: "calling webhook authorizer: connection refused"}},
			fetches:     []fetch{{}},
			wantReviews: 1,
			wantGets:    1,
		},
		{
			name:        "failed review not cached",
			reviewTTL:   time.Hour,
			answers:     []reviewAnswer{{err: unavailable}, reviewAllow},
			fetches:     []fetch{{wantCode: codes.Unavailable}, {}},
			wantReviews: 2,
			wantGets:    1,
		},
		{
			name:        "expired decision reviewed again",
			reviewTTL:   10 * time.Second,
			answers:     []reviewAnswer{reviewAllow, reviewDeny},
			fetches:     []fetch{{}, {wait: 11 * time.Second, wantCode: codes.PermissionDenied}},
			wantReviews: 2,
			wantGets:    1,
		},
		{
			name:        "zero ttl reviews every time",
			answers:     []reviewAnswer{reviewAllow, reviewAllow},
			fetches:     []fetch{{}, {}},
			wantReviews: 2,
			wantGets:    2,
		},
		{
			name:        "each atespace reviewed",
			reviewTTL:   time.Hour,
			answers:     []reviewAnswer{reviewAllow, reviewDeny},
			fetches:     []fetch{{}, {actor: teamB, wantCode: codes.PermissionDenied}},
			wantReviews: 2,
			wantGets:    1,
		},
		{
			name:        "each secret reviewed",
			reviewTTL:   time.Hour,
			answers:     []reviewAnswer{reviewAllow, reviewDeny},
			fetches:     []fetch{{}, {ref: "ns1/other/token", wantCode: codes.PermissionDenied}},
			wantReviews: 2,
			wantGets:    1,
		},
		{
			name:        "each namespace reviewed",
			reviewTTL:   time.Hour,
			answers:     []reviewAnswer{reviewAllow, reviewDeny},
			fetches:     []fetch{{}, {ref: "ns2/example-api/token", wantCode: codes.PermissionDenied}},
			wantReviews: 2,
			wantGets:    1,
		},
		{
			name:        "atespaces share a secret read",
			reviewTTL:   time.Hour,
			secretTTL:   time.Hour,
			answers:     []reviewAnswer{reviewAllow, reviewAllow},
			fetches:     []fetch{{}, {actor: teamB}},
			wantReviews: 2,
			wantGets:    1,
		},
		{
			name:    "unusable identity denied without a review",
			fetches: []fetch{{actor: "not-a-spiffe-uri", wantCode: codes.PermissionDenied}},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				answers := tc.answers
				client := reviewedClient(func(*authorizationv1.LocalSubjectAccessReview) reviewAnswer {
					if len(answers) == 0 {
						return reviewAnswer{err: errors.New("review not expected by the test")}
					}
					a := answers[0]
					answers = answers[1:]
					return a
				}, &corev1.Secret{
					ObjectMeta: metav1.ObjectMeta{Name: "example-api", Namespace: "ns1"},
					Data:       map[string][]byte{"token": []byte("s3cr3t"), "user": []byte("bob")},
				})
				srv := rbacServer(client, tc.secretTTL, tc.reviewTTL)
				for i, f := range tc.fetches {
					actor, ref := f.actor, f.ref
					if actor == "" {
						actor = teamA
					}
					if ref == "" {
						ref = "ns1/example-api/token"
					}
					time.Sleep(f.wait)
					_, err := srv.FetchSecret(context.Background(), &credprovider.FetchSecretRequest{
						Uri:           "ate-secret://k8s.io/default/" + ref,
						ActorSpiffeId: actor,
					})
					if status.Code(err) != f.wantCode {
						t.Fatalf("fetch %d: code = %v, want %v (err=%v)", i, status.Code(err), f.wantCode, err)
					}
				}
				if got := countActions(client, "create", "localsubjectaccessreviews"); got != tc.wantReviews {
					t.Errorf("access reviews = %d, want %d", got, tc.wantReviews)
				}
				if got := countActions(client, "get", "secrets"); got != tc.wantGets {
					t.Errorf("Secret Gets = %d, want %d", got, tc.wantGets)
				}
			})
		})
	}
}

// Tenants write their Role and RoleBinding to match the fields of this
// review, so the fields must not change: the groups, and the verb, API
// group, resource and name.
func TestAccessReviewRequest(t *testing.T) {
	var got *authorizationv1.LocalSubjectAccessReview
	client := reviewedClient(func(review *authorizationv1.LocalSubjectAccessReview) reviewAnswer {
		got = review
		return reviewAllow
	}, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "example-api", Namespace: "ns1"},
		Data:       map[string][]byte{"token": []byte("s3cr3t")},
	})
	srv := rbacServer(client, 0, 0)
	if _, err := srv.FetchSecret(context.Background(), &credprovider.FetchSecretRequest{
		Uri:           "ate-secret://k8s.io/default/ns1/example-api/token",
		ActorSpiffeId: "spiffe://substrate-actor.local/actor/team-a/my-actor",
	}); err != nil {
		t.Fatalf("FetchSecret: %v", err)
	}

	want := &authorizationv1.LocalSubjectAccessReview{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns1"},
		Spec: authorizationv1.SubjectAccessReviewSpec{
			Groups: []string{"ate.dev:actors:team-a", "ate.dev:actors"},
			ResourceAttributes: &authorizationv1.ResourceAttributes{
				Namespace: "ns1",
				Verb:      "use",
				Group:     "credprovider.ate.dev",
				Resource:  "credentials",
				Name:      "example-api",
			},
		},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("access review = %+v, want %+v", got, want)
	}
}

// gatedReviews counts access reviews. It blocks each one until gate closes or
// the review's context ends, like a call to a real API server. It wraps the
// client for the same reason gatedSecrets does.
type gatedReviews struct {
	kubernetes.Interface
	gate    chan struct{}
	creates atomic.Int32
}

func (g *gatedReviews) AuthorizationV1() typedauthorizationv1.AuthorizationV1Interface {
	return gatedAuthorizationV1{g.Interface.AuthorizationV1(), g}
}

type gatedAuthorizationV1 struct {
	typedauthorizationv1.AuthorizationV1Interface
	g *gatedReviews
}

func (c gatedAuthorizationV1) LocalSubjectAccessReviews(namespace string) typedauthorizationv1.LocalSubjectAccessReviewInterface {
	return gatedReviewClient{c.AuthorizationV1Interface.LocalSubjectAccessReviews(namespace), c.g}
}

type gatedReviewClient struct {
	typedauthorizationv1.LocalSubjectAccessReviewInterface
	g *gatedReviews
}

func (r gatedReviewClient) Create(ctx context.Context, review *authorizationv1.LocalSubjectAccessReview, opts metav1.CreateOptions) (*authorizationv1.LocalSubjectAccessReview, error) {
	r.g.creates.Add(1)
	select {
	case <-r.g.gate:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return r.LocalSubjectAccessReviewInterface.Create(ctx, review, opts)
}

func newGatedReviews() *gatedReviews {
	return &gatedReviews{
		Interface: reviewedClient(alwaysAllow, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "example-api", Namespace: "ns1"},
			Data:       map[string][]byte{"token": []byte("s3cr3t")},
		}),
		gate: make(chan struct{}),
	}
}

// Concurrent fetches of one Secret by one atespace share a single review,
// even with the cache off.
func TestFetchSecretCollapsesConcurrentReviews(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := newGatedReviews()
		srv := rbacServer(client, 0, 0)

		const callers = 8
		var wg sync.WaitGroup
		errs := make(chan error, callers)
		for range callers {
			wg.Go(func() {
				_, err := srv.FetchSecret(context.Background(), &credprovider.FetchSecretRequest{
					Uri:           "ate-secret://k8s.io/default/ns1/example-api/token",
					ActorSpiffeId: "spiffe://substrate-actor.local/actor/team-a/my-actor",
				})
				errs <- err
			})
		}
		// Every caller is now waiting on the same review. None can arrive
		// later and start a second one.
		synctest.Wait()
		close(client.gate)
		wg.Wait()
		close(errs)
		for err := range errs {
			if err != nil {
				t.Errorf("FetchSecret: %v", err)
			}
		}
		if creates := client.creates.Load(); creates != 1 {
			t.Errorf("access reviews = %d, want 1 for %d concurrent callers", creates, callers)
		}
	})
}

// When a caller gives up, its fetch fails. The review it started still
// finishes, and the next caller uses the result.
func TestFetchSecretAccessReviewOutlivesCaller(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := newGatedReviews()
		srv := rbacServer(client, 0, time.Hour)
		req := &credprovider.FetchSecretRequest{
			Uri:           "ate-secret://k8s.io/default/ns1/example-api/token",
			ActorSpiffeId: "spiffe://substrate-actor.local/actor/team-a/my-actor",
		}

		ctx, cancel := context.WithCancel(context.Background())
		errc := make(chan error, 1)
		go func() {
			_, err := srv.FetchSecret(ctx, req)
			errc <- err
		}()
		synctest.Wait()
		cancel()
		// Use Errorf so the test goes on to close the gate. Otherwise the
		// review is still blocked when the synctest bubble ends.
		if err := <-errc; status.Code(err) != codes.Unavailable {
			t.Errorf("code = %v, want Unavailable for a caller that gave up (err=%v)", status.Code(err), err)
		}

		close(client.gate)
		synctest.Wait()
		if _, err := srv.FetchSecret(context.Background(), req); err != nil {
			t.Fatalf("FetchSecret after the review finished: %v", err)
		}
		if creates := client.creates.Load(); creates != 1 {
			t.Errorf("access reviews = %d, want 1", creates)
		}
	})
}

// A review that the API server never answers ends after
// rbacauthz.ReviewTimeout and is not cached. Without that deadline, the review
// would block every later fetch of the same Secret forever.
func TestFetchSecretAccessReviewTimesOut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := newGatedReviews()
		srv := rbacServer(client, 0, time.Hour)
		req := &credprovider.FetchSecretRequest{
			Uri:           "ate-secret://k8s.io/default/ns1/example-api/token",
			ActorSpiffeId: "spiffe://substrate-actor.local/actor/team-a/my-actor",
		}

		start := time.Now()
		_, err := srv.FetchSecret(context.Background(), req)
		if status.Code(err) != codes.Unavailable {
			t.Errorf("code = %v, want Unavailable for a review that is never answered (err=%v)", status.Code(err), err)
		}
		if waited := time.Since(start); waited > rbacauthz.ReviewTimeout {
			t.Errorf("gave up after %s, want within %s", waited, rbacauthz.ReviewTimeout)
		}

		close(client.gate)
		if _, err := srv.FetchSecret(context.Background(), req); err != nil {
			t.Fatalf("FetchSecret once the API server answers: %v", err)
		}
		if creates := client.creates.Load(); creates != 2 {
			t.Errorf("access reviews = %d, want 2: a review that timed out must not be reused", creates)
		}
	})
}
