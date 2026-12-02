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
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	coreclient "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/rest"
	k8stesting "k8s.io/client-go/testing"
)

func TestLabelNode(t *testing.T) {
	for _, tc := range []struct {
		name      string
		labels    map[string]string
		wantPatch bool
	}{
		{
			name:      "no labels",
			wantPatch: true,
		},
		{
			name: "missing label",
			labels: map[string]string{
				"pool": "substrate",
			},
			wantPatch: true,
		},
		{
			name: "false label",
			labels: map[string]string{
				substrateEnabledNodeLabel: "false",
			},
			wantPatch: true,
		},
		{
			name: "already labeled",
			labels: map[string]string{
				substrateEnabledNodeLabel: "true",
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				node := &corev1.Node{
					ObjectMeta: metav1.ObjectMeta{
						Name:        "node-1",
						Labels:      tc.labels,
						Annotations: map[string]string{"owner": "test"},
					},
					Spec: corev1.NodeSpec{
						Taints: []corev1.Taint{
							{
								Key:    "pool",
								Value:  "substrate",
								Effect: corev1.TaintEffectNoSchedule,
							},
						},
					},
				}
				other := &corev1.Node{
					ObjectMeta: metav1.ObjectMeta{
						Name: "node-2",
					},
				}
				client := fake.NewClientset(node, other)
				requested := make(chan struct{}, 1)
				client.PrependReactor("get", "nodes", func(k8stesting.Action) (bool, runtime.Object, error) {
					select {
					case requested <- struct{}{}:
					default:
					}
					return false, nil, nil
				})
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				done := make(chan struct{})
				start := time.Now()

				go func() {
					defer close(done)
					labelNode(ctx, client.CoreV1().Nodes(), node.Name)
				}()
				<-requested
				synctest.Wait()

				if elapsed := time.Since(start); elapsed <= 0 || elapsed > 30*time.Second {
					t.Errorf("startup delay = %v, want (0, 30s]", elapsed)
				}
				actions := client.Actions()
				wantActions := 1
				if tc.wantPatch {
					wantActions++
				}
				if len(actions) != wantActions {
					t.Fatalf("actions = %v, want %d requests", actions, wantActions)
				}
				for _, action := range actions {
					if action.GetResource().Resource != "nodes" {
						t.Fatalf("unexpected resource: %v", action)
					}
					switch action := action.(type) {
					case k8stesting.PatchAction:
						if action.GetName() != node.Name || action.GetPatchType() != types.MergePatchType {
							t.Errorf("unexpected PATCH: %v", action)
						}
					case k8stesting.GetAction:
						if action.GetName() != node.Name {
							t.Errorf("GET node = %q, want %q", action.GetName(), node.Name)
						}
					default:
						t.Fatalf("unexpected request: %v", action)
					}
				}

				got, err := client.CoreV1().Nodes().Get(t.Context(), node.Name, metav1.GetOptions{})
				if err != nil {
					t.Fatal(err)
				}
				want := node.DeepCopy()
				if want.Labels == nil {
					want.Labels = make(map[string]string)
				}
				want.Labels[substrateEnabledNodeLabel] = "true"
				if diff := cmp.Diff(
					want,
					got,
					cmpopts.IgnoreFields(metav1.ObjectMeta{}, "ManagedFields"),
				); diff != "" {
					t.Errorf("node changed unexpectedly (-want +got):\n%s", diff)
				}
				got, err = client.CoreV1().Nodes().Get(t.Context(), other.Name, metav1.GetOptions{})
				if err != nil {
					t.Fatal(err)
				}
				if diff := cmp.Diff(other, got); diff != "" {
					t.Errorf("other node changed (-want +got):\n%s", diff)
				}

				cancel()
				<-done

				got, err = client.CoreV1().Nodes().Get(t.Context(), node.Name, metav1.GetOptions{})
				if err != nil {
					t.Fatal(err)
				}
				delete(want.Labels, substrateEnabledNodeLabel)
				if diff := cmp.Diff(
					want,
					got,
					cmpopts.IgnoreFields(metav1.ObjectMeta{}, "ManagedFields"),
					cmpopts.EquateEmpty(),
				); diff != "" {
					t.Errorf("node changed on shutdown (-want +got):\n%s", diff)
				}
			})
		})
	}
}

func TestLabelNodeRetries(t *testing.T) {
	for _, verb := range []string{"get", "patch"} {
		t.Run(verb, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				node := &corev1.Node{
					ObjectMeta: metav1.ObjectMeta{
						Name: "node-1",
					},
				}
				client := fake.NewClientset(node)
				var attempts int
				labeled := make(chan struct{})
				client.PrependReactor(verb, "nodes", func(k8stesting.Action) (bool, runtime.Object, error) {
					attempts++
					if attempts <= 8 {
						return true, nil, apierrors.NewTooManyRequests("try again", 0)
					}
					if attempts == 9 {
						close(labeled)
					}
					return false, nil, nil
				})
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				done := make(chan struct{})

				go func() {
					defer close(done)
					labelNode(ctx, client.CoreV1().Nodes(), node.Name)
				}()
				<-labeled
				synctest.Wait()

				if attempts != 9 {
					t.Fatalf("attempts = %d, want 9", attempts)
				}

				got, err := client.CoreV1().Nodes().Get(t.Context(), node.Name, metav1.GetOptions{})
				if err != nil {
					t.Fatal(err)
				}
				if got.Labels[substrateEnabledNodeLabel] != "true" {
					t.Errorf("labels = %v, want Substrate enabled", got.Labels)
				}

				cancel()
				<-done
			})
		})
	}
}

func TestLabelNodeCancellation(t *testing.T) {
	for _, tc := range []struct {
		name            string
		duringBackoff   bool
		wantActionCount int
	}{
		{
			name:            "before startup",
			wantActionCount: 1,
		},
		{
			name:            "during backoff",
			duringBackoff:   true,
			wantActionCount: 3,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				node := &corev1.Node{
					ObjectMeta: metav1.ObjectMeta{
						Name: "node-1",
					},
				}
				client := fake.NewClientset(node)
				if tc.duringBackoff {
					var attempts int
					client.PrependReactor("patch", "nodes", func(k8stesting.Action) (bool, runtime.Object, error) {
						attempts++
						if attempts > 1 {
							return false, nil, nil
						}
						go func() {
							synctest.Wait()
							cancel()
						}()
						return true, nil, apierrors.NewTooManyRequests("try again", 0)
					})
				} else {
					cancel()
				}

				labelNode(ctx, client.CoreV1().Nodes(), node.Name)

				if actions := client.Actions(); len(actions) != tc.wantActionCount {
					t.Errorf("actions = %v, want %d requests", actions, tc.wantActionCount)
				}
			})
		})
	}
}

func TestLabelNodeCleanup(t *testing.T) {
	for _, tc := range []struct {
		name       string
		nodeAbsent bool
		retry      bool
		fail       bool
	}{
		{
			name: "remove existing label before startup",
		},
		{
			name:       "node already deleted",
			nodeAbsent: true,
		},
		{
			name:  "retry temporary error",
			retry: true,
		},
		{
			name: "stop after cleanup deadline",
			fail: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				node := &corev1.Node{
					ObjectMeta: metav1.ObjectMeta{
						Name: "node-1",
						Labels: map[string]string{
							substrateEnabledNodeLabel: "true",
							"pool":                    "substrate",
						},
					},
				}
				client := fake.NewClientset()
				if !tc.nodeAbsent {
					client = fake.NewClientset(node)
				}
				var attempts int
				client.PrependReactor("patch", "nodes", func(action k8stesting.Action) (bool, runtime.Object, error) {
					attempts++
					patchAction := action.(k8stesting.PatchAction)
					if patchAction.GetPatchType() != types.MergePatchType {
						t.Errorf("patch type = %v, want merge patch", patchAction.GetPatchType())
					}
					var patch struct {
						Metadata struct {
							Labels map[string]any
						}
					}
					if err := json.Unmarshal(patchAction.GetPatch(), &patch); err != nil {
						t.Fatal(err)
					}
					if diff := cmp.Diff(
						map[string]any{substrateEnabledNodeLabel: nil},
						patch.Metadata.Labels,
					); diff != "" {
						t.Errorf("cleanup patch mismatch (-want +got):\n%s", diff)
					}
					if tc.fail || (tc.retry && attempts == 1) {
						return true, nil, apierrors.NewServiceUnavailable("try again")
					}
					return false, nil, nil
				})
				ctx, cancel := context.WithCancel(t.Context())
				cancel()
				start := time.Now()

				labelNode(ctx, client.CoreV1().Nodes(), node.Name)

				if elapsed := time.Since(start); elapsed > 10*time.Second {
					t.Errorf("cleanup took %v, want at most 10s", elapsed)
				}
				if tc.retry || tc.fail {
					if attempts < 2 {
						t.Errorf("cleanup attempts = %d, want retries", attempts)
					}
				} else if attempts != 1 {
					t.Errorf("cleanup attempts = %d, want 1", attempts)
				}
				for _, action := range client.Actions() {
					if action.GetVerb() != "patch" {
						t.Errorf("unexpected request after cancellation: %v", action)
					}
				}
				got, err := client.CoreV1().Nodes().Get(t.Context(), node.Name, metav1.GetOptions{})
				if tc.nodeAbsent {
					if !apierrors.IsNotFound(err) {
						t.Errorf("GET deleted node error = %v, want NotFound", err)
					}
					return
				}
				if err != nil {
					t.Fatal(err)
				}
				want := node.DeepCopy()
				if !tc.fail {
					delete(want.Labels, substrateEnabledNodeLabel)
				}
				if diff := cmp.Diff(
					want,
					got,
					cmpopts.IgnoreFields(metav1.ObjectMeta{}, "ManagedFields"),
				); diff != "" {
					t.Errorf("node after cleanup mismatch (-want +got):\n%s", diff)
				}
			})
		})
	}
}

func TestLabelNodeCleanupWithCanceledContext(t *testing.T) {
	requests := make(chan string, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests <- r.Method
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(&corev1.Node{
			TypeMeta: metav1.TypeMeta{
				APIVersion: "v1",
				Kind:       "Node",
			},
			ObjectMeta: metav1.ObjectMeta{
				Name: "node-1",
			},
		}); err != nil {
			t.Error(err)
		}
	}))
	defer server.Close()

	client, err := coreclient.NewForConfig(&rest.Config{Host: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	labelNode(ctx, client.Nodes(), "node-1")

	select {
	case method := <-requests:
		if method != http.MethodPatch {
			t.Errorf("request method = %q, want PATCH", method)
		}
	default:
		t.Error("cleanup did not reach API server after cancellation")
	}
}
