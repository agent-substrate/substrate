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

package kube

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"syscall"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery/cached/memory"
	"k8s.io/client-go/dynamic"
	kubefake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/restmapper"
	k8stesting "k8s.io/client-go/testing"
)

// shortPollInterval makes the retry path observable without a real sleep.
func shortPollInterval(t *testing.T) {
	t.Helper()
	original := pollInterval
	pollInterval = time.Millisecond
	t.Cleanup(func() { pollInterval = original })
}

var deploymentsResource = schema.GroupResource{Group: "apps", Resource: "deployments"}

func TestRetryableWaitError(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		// The install runs a burst of applies and waits against a control
		// plane that is often still starting, which is exactly when these
		// show up.
		{"throttled", apierrors.NewTooManyRequests("slow down", 1), true},
		{"apiserver unavailable", apierrors.NewServiceUnavailable("apiserver is starting"), true},
		{"webhook not serving", apierrors.NewInternalError(errors.New("failed calling webhook")), true},
		{"server timeout", apierrors.NewServerTimeout(deploymentsResource, "get", 1), true},
		{"connection reset", fmt.Errorf("Get \"https://k8s/api\": %w", syscall.ECONNRESET), true},
		{"connection refused", fmt.Errorf("Get \"https://k8s/api\": %w", syscall.ECONNREFUSED), true},

		// These describe the cluster, not the connection to it. Retrying only
		// delays the report.
		{"not found", apierrors.NewNotFound(deploymentsResource, "api"), false},
		{"forbidden", apierrors.NewForbidden(deploymentsResource, "api", errors.New("nope")), false},
		{"invalid", apierrors.NewBadRequest("malformed"), false},
		{"plain error", errors.New("deployment exceeded its progress deadline"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := retryableWaitError(tc.err); got != tc.want {
				t.Errorf("retryableWaitError(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

// One 429 during a two-minute rollout wait used to fail the install.
func TestPollRecoversFromRetryableErrors(t *testing.T) {
	shortPollInterval(t)

	calls := 0
	err := poll(t.Context(), time.Minute, func(context.Context) (bool, error) {
		calls++
		switch calls {
		case 1:
			return false, apierrors.NewTooManyRequests("slow down", 1)
		case 2:
			return false, apierrors.NewServiceUnavailable("apiserver is starting")
		default:
			return true, nil
		}
	})
	if err != nil {
		t.Fatalf("poll() error = %v, want it to keep polling through transient errors", err)
	}
	if calls != 3 {
		t.Errorf("check called %d times, want 3", calls)
	}
}

// A wait that only ever sees transient errors has to name one. Otherwise the
// operator gets a bare "context deadline exceeded" for a cluster that was
// refusing every request.
func TestPollReportsTheLastRetryableError(t *testing.T) {
	shortPollInterval(t)

	err := poll(t.Context(), 10*time.Millisecond, func(context.Context) (bool, error) {
		return false, apierrors.NewTooManyRequests("slow down", 1)
	})
	if err == nil {
		t.Fatal("poll() succeeded, want a timeout")
	}
	if !strings.Contains(err.Error(), "slow down") {
		t.Errorf("poll() error = %v, want it to carry the last retryable error", err)
	}
}

// Retrying a permanent error just spends the timeout before reporting it.
func TestPollAbortsOnPermanentErrors(t *testing.T) {
	shortPollInterval(t)

	calls := 0
	want := apierrors.NewForbidden(deploymentsResource, "api", errors.New("nope"))
	err := poll(t.Context(), time.Minute, func(context.Context) (bool, error) {
		calls++
		return false, want
	})
	if !apierrors.IsForbidden(err) {
		t.Fatalf("poll() error = %v, want it to return the Forbidden unchanged", err)
	}
	if calls != 1 {
		t.Errorf("check called %d times, want 1", calls)
	}
}

// RolloutStatus classifies before poll sees the error: a workload that is
// missing right after its manifest was applied is worth a few more probes, but
// one that never appears is a real failure rather than a bare timeout.
func TestRolloutStatusGivesUpOnAPersistentlyMissingWorkload(t *testing.T) {
	shortPollInterval(t)

	c := &Client{Typed: kubefake.NewSimpleClientset()}
	err := c.RolloutStatus(t.Context(), KindDeployment, "ate-system", "api", time.Minute)
	if err == nil {
		t.Fatal("RolloutStatus() succeeded, want an error")
	}
	if !strings.Contains(err.Error(), "not found") {
		t.Errorf("RolloutStatus() error = %v, want it to say the deployment was not found", err)
	}
}

func TestWaitClusterTrustBundlesVersions(t *testing.T) {
	for _, version := range []string{"v1", "v1beta1"} {
		t.Run(version, func(t *testing.T) {
			gv := schema.GroupVersion{Group: "certificates.k8s.io", Version: version}
			kc := kubefake.NewSimpleClientset()
			kc.Resources = []*metav1.APIResourceList{{GroupVersion: gv.String(), APIResources: []metav1.APIResource{{Name: "clustertrustbundles", Kind: "ClusterTrustBundle"}}}}
			cached := memory.NewMemCacheClient(kc.Discovery())
			calls := 0
			dyn, err := dynamic.NewForConfig(&rest.Config{Host: "https://cluster.test", Transport: bundleRoundTripper(func(req *http.Request) (*http.Response, error) {
				calls++
				if req.Method != http.MethodGet || req.URL.Path != "/apis/"+gv.String()+"/clustertrustbundles/bundle" {
					t.Errorf("wrong request: %s %s", req.Method, req.URL.Path)
				}
				body := fmt.Sprintf(`{"apiVersion":%q,"kind":"ClusterTrustBundle","metadata":{"name":"bundle"}}`, gv.String())
				return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(body))}, nil
			})})
			if err != nil {
				t.Fatal(err)
			}
			c := &Client{Typed: kc, Dynamic: dyn, discovery: cached, mapper: restmapper.NewDeferredDiscoveryRESTMapper(cached)}
			if err := c.WaitClusterTrustBundles(t.Context(), []string{"bundle"}, time.Second); err != nil {
				t.Fatal(err)
			}
			if calls != 1 {
				t.Fatalf("got %d GETs, want 1", calls)
			}
		})
	}
}

type bundleRoundTripper func(*http.Request) (*http.Response, error)

func (f bundleRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestWaitJobsComplete(t *testing.T) {
	const selector = "app=rustfs-bucket-init"
	jobsResource := schema.GroupResource{Group: "batch", Resource: "jobs"}
	job := func(name string, conds ...batchv1.JobCondition) *batchv1.Job {
		return &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{Namespace: "ate-system", Name: name, Labels: map[string]string{"app": "rustfs-bucket-init"}},
			Status:     batchv1.JobStatus{Conditions: conds},
		}
	}
	complete := batchv1.JobCondition{Type: batchv1.JobComplete, Status: corev1.ConditionTrue}

	t.Run("retries transient error until JobComplete", func(t *testing.T) {
		kc := kubefake.NewSimpleClientset()
		calls := 0
		kc.PrependReactor("list", "jobs", func(k8stesting.Action) (bool, runtime.Object, error) {
			calls++
			if calls == 1 {
				return true, nil, apierrors.NewServiceUnavailable("apiserver is starting")
			}
			return true, &batchv1.JobList{Items: []batchv1.Job{*job("rustfs-bucket-init-1a2b3c4d", complete)}}, nil
		})
		c := &Client{Typed: kc}
		if err := c.WaitJobsComplete(t.Context(), "ate-system", selector, time.Minute); err != nil {
			t.Fatalf("WaitJobsComplete() = %v, want nil", err)
		}
		if calls != 2 {
			t.Errorf("List called %d times, want 2", calls)
		}
	})

	t.Run("finds the Job by label whatever its name", func(t *testing.T) {
		kc := kubefake.NewSimpleClientset(job("rustfs-bucket-init-1a2b3c4d", complete))
		c := &Client{Typed: kc}
		if err := c.WaitJobsComplete(t.Context(), "ate-system", selector, time.Minute); err != nil {
			t.Fatalf("WaitJobsComplete() = %v, want nil", err)
		}
	})

	t.Run("skips a Job that is being deleted", func(t *testing.T) {
		old := job("rustfs-bucket-init-old")
		old.DeletionTimestamp = &metav1.Time{Time: time.Now()}
		kc := kubefake.NewSimpleClientset()
		kc.PrependReactor("list", "jobs", func(k8stesting.Action) (bool, runtime.Object, error) {
			return true, &batchv1.JobList{Items: []batchv1.Job{*old, *job("rustfs-bucket-init-new", complete)}}, nil
		})
		c := &Client{Typed: kc}
		if err := c.WaitJobsComplete(t.Context(), "ate-system", selector, time.Minute); err != nil {
			t.Fatalf("WaitJobsComplete() = %v, want nil", err)
		}
	})

	t.Run("aborts immediately when no Job matches", func(t *testing.T) {
		kc := kubefake.NewSimpleClientset(&batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{Namespace: "ate-system", Name: "other"},
		})
		c := &Client{Typed: kc}
		err := c.WaitJobsComplete(t.Context(), "ate-system", selector, time.Minute)
		if !apierrors.IsNotFound(err) {
			t.Fatalf("WaitJobsComplete() = %v, want wrapped NotFound error", err)
		}
		if got := len(kc.Actions()); got != 1 {
			t.Errorf("got %d API actions, want 1", got)
		}
	})

	t.Run("aborts immediately when JobFailed is True", func(t *testing.T) {
		kc := kubefake.NewSimpleClientset(job("rustfs-bucket-init-1a2b3c4d",
			batchv1.JobCondition{Type: batchv1.JobFailed, Status: corev1.ConditionTrue, Message: "BackoffLimitExceeded"}))
		c := &Client{Typed: kc}
		err := c.WaitJobsComplete(t.Context(), "ate-system", selector, time.Minute)
		if err == nil || !strings.Contains(err.Error(), "BackoffLimitExceeded") {
			t.Fatalf("WaitJobsComplete() = %v, want BackoffLimitExceeded error", err)
		}
		if got := len(kc.Actions()); got != 1 {
			t.Errorf("got %d API actions, want 1", got)
		}
	})

	t.Run("aborts immediately on permanent API error", func(t *testing.T) {
		kc := kubefake.NewSimpleClientset()
		calls := 0
		kc.PrependReactor("list", "jobs", func(k8stesting.Action) (bool, runtime.Object, error) {
			calls++
			return true, nil, apierrors.NewForbidden(jobsResource, "", errors.New("nope"))
		})
		c := &Client{Typed: kc}
		err := c.WaitJobsComplete(t.Context(), "ate-system", selector, time.Minute)
		if !apierrors.IsForbidden(err) {
			t.Fatalf("WaitJobsComplete() = %v, want wrapped Forbidden error", err)
		}
		if calls != 1 {
			t.Errorf("List called %d times, want 1", calls)
		}
	})
}

func TestWaitJobComplete(t *testing.T) {
	complete := batchv1.JobCondition{Type: batchv1.JobComplete, Status: corev1.ConditionTrue}

	t.Run("succeeds when JobComplete is True", func(t *testing.T) {
		clientset := kubefake.NewSimpleClientset(&batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{Namespace: "ate-system", Name: "rustfs-bucket-init"},
			Status:     batchv1.JobStatus{Conditions: []batchv1.JobCondition{complete}},
		})
		client := &Client{Typed: clientset}
		if err := client.WaitJobComplete(t.Context(), "ate-system", "rustfs-bucket-init", time.Minute); err != nil {
			t.Fatalf("WaitJobComplete() = %v, want nil", err)
		}
	})

	t.Run("aborts immediately when Job is missing", func(t *testing.T) {
		clientset := kubefake.NewSimpleClientset()
		client := &Client{Typed: clientset}
		err := client.WaitJobComplete(t.Context(), "ate-system", "rustfs-bucket-init", time.Minute)
		if !apierrors.IsNotFound(err) {
			t.Fatalf("WaitJobComplete() = %v, want wrapped NotFound error", err)
		}
		if got := len(clientset.Actions()); got != 1 {
			t.Errorf("got %d API actions, want 1", got)
		}
	})

	t.Run("aborts immediately when JobFailed is True", func(t *testing.T) {
		clientset := kubefake.NewSimpleClientset(&batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{Namespace: "ate-system", Name: "rustfs-bucket-init"},
			Status: batchv1.JobStatus{
				Conditions: []batchv1.JobCondition{
					{Type: batchv1.JobFailed, Status: corev1.ConditionTrue, Message: "BackoffLimitExceeded"},
				},
			},
		})
		client := &Client{Typed: clientset}
		err := client.WaitJobComplete(t.Context(), "ate-system", "rustfs-bucket-init", time.Minute)
		if err == nil || !strings.Contains(err.Error(), "BackoffLimitExceeded") {
			t.Fatalf("WaitJobComplete() = %v, want BackoffLimitExceeded error", err)
		}
		if got := len(clientset.Actions()); got != 1 {
			t.Errorf("got %d API actions, want 1", got)
		}
	})
}
