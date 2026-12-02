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
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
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

func assertNodeLabelPatch(t *testing.T, action k8stesting.Action, nodeName string, wantLabels map[string]any) {
	t.Helper()
	patchAction, ok := action.(k8stesting.PatchActionImpl)
	if !ok {
		t.Fatalf("action = %T, want PatchActionImpl", action)
	}
	if patchAction.GetName() != nodeName {
		t.Errorf("PATCH node = %q, want %q", patchAction.GetName(), nodeName)
	}
	if patchAction.GetPatchType() != types.MergePatchType {
		t.Errorf("patch type = %v, want %v", patchAction.GetPatchType(), types.MergePatchType)
	}
	if got := patchAction.GetPatchOptions().FieldManager; got != nodeLabelFieldManager {
		t.Errorf("fieldManager = %q, want %q", got, nodeLabelFieldManager)
	}
	assertLabelPatchBody(t, patchAction.GetPatch(), wantLabels)
}

func assertLabelPatchBody(t *testing.T, raw []byte, wantLabels map[string]any) {
	t.Helper()
	var patch struct {
		Metadata struct {
			Labels map[string]any
		}
	}
	if err := json.Unmarshal(raw, &patch); err != nil {
		t.Fatalf("unmarshal patch %q: %v", raw, err)
	}
	if diff := cmp.Diff(wantLabels, patch.Metadata.Labels); diff != "" {
		t.Errorf("patch labels mismatch (-want +got):\n%s", diff)
	}
}

func TestNodeLabeler(t *testing.T) {
	tests := []struct {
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
				substrateEnabledNodeLabel: substrateEnabledNodeLabelValue,
			},
		},
	}

	for _, tc := range tests {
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
				start := time.Now()

				done := startNodeLabeler(ctx, client.CoreV1().Nodes(), node.Name)
				<-requested
				synctest.Wait()

				if elapsed := time.Since(start); elapsed <= 0 || elapsed > nodeLabelMaxStartupJitter {
					t.Errorf("startup delay = %v, want (0, %v]", elapsed, nodeLabelMaxStartupJitter)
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
						assertNodeLabelPatch(t, action, node.Name, map[string]any{
							substrateEnabledNodeLabel: substrateEnabledNodeLabelValue,
						})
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
				want.Labels[substrateEnabledNodeLabel] = substrateEnabledNodeLabelValue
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

func TestNodeLabelerRetries(t *testing.T) {
	for _, verb := range []string{"get", "patch"} {
		t.Run(verb, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				node := &corev1.Node{
					ObjectMeta: metav1.ObjectMeta{
						Name: "node-1",
					},
				}
				client := fake.NewClientset(node)
				var attempts atomic.Int32
				labeled := make(chan struct{})
				client.PrependReactor(verb, "nodes", func(k8stesting.Action) (bool, runtime.Object, error) {
					n := attempts.Add(1)
					if n <= 8 {
						return true, nil, apierrors.NewTooManyRequests("try again", 0)
					}
					if n == 9 {
						close(labeled)
					}
					return false, nil, nil
				})
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()

				done := startNodeLabeler(ctx, client.CoreV1().Nodes(), node.Name)
				<-labeled
				synctest.Wait()

				if got := attempts.Load(); got != 9 {
					t.Fatalf("attempts = %d, want 9", got)
				}

				got, err := client.CoreV1().Nodes().Get(t.Context(), node.Name, metav1.GetOptions{})
				if err != nil {
					t.Fatal(err)
				}
				if got.Labels[substrateEnabledNodeLabel] != substrateEnabledNodeLabelValue {
					t.Errorf("labels = %v, want Substrate enabled", got.Labels)
				}

				cancel()
				<-done
			})
		})
	}
}

func TestNodeLabelerCancellation(t *testing.T) {
	tests := []struct {
		name            string
		duringJitter    bool
		duringBackoff   bool
		wantActionCount int
	}{
		{
			name:            "before startup",
			wantActionCount: 1,
		},
		{
			name:            "during startup jitter",
			duringJitter:    true,
			wantActionCount: 1,
		},
		{
			name:            "during backoff",
			duringBackoff:   true,
			wantActionCount: 3,
		},
	}

	for _, tc := range tests {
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
				switch {
				case tc.duringBackoff:
					var attempts atomic.Int32
					client.PrependReactor("patch", "nodes", func(k8stesting.Action) (bool, runtime.Object, error) {
						if attempts.Add(1) > 1 {
							return false, nil, nil
						}
						go func() {
							synctest.Wait()
							cancel()
						}()
						return true, nil, apierrors.NewTooManyRequests("try again", 0)
					})
					newNodeLabeler(client.CoreV1().Nodes(), node.Name).run(ctx)
				case tc.duringJitter:
					done := startNodeLabeler(ctx, client.CoreV1().Nodes(), node.Name)
					synctest.Wait()
					cancel()
					<-done
				default:
					cancel()
					newNodeLabeler(client.CoreV1().Nodes(), node.Name).run(ctx)
				}

				actions := client.Actions()
				if len(actions) != tc.wantActionCount {
					t.Fatalf("actions = %v, want %d requests", actions, tc.wantActionCount)
				}
				assertNodeLabelPatch(t, actions[len(actions)-1], node.Name, map[string]any{
					substrateEnabledNodeLabel: nil,
				})
			})
		})
	}
}

func TestNodeLabelerCleanup(t *testing.T) {
	tests := []struct {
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
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				node := &corev1.Node{
					ObjectMeta: metav1.ObjectMeta{
						Name: "node-1",
						Labels: map[string]string{
							substrateEnabledNodeLabel: substrateEnabledNodeLabelValue,
							"pool":                    "substrate",
						},
					},
				}
				client := fake.NewClientset()
				if !tc.nodeAbsent {
					client = fake.NewClientset(node)
				}
				var attempts atomic.Int32
				client.PrependReactor("patch", "nodes", func(action k8stesting.Action) (bool, runtime.Object, error) {
					n := attempts.Add(1)
					assertNodeLabelPatch(t, action, node.Name, map[string]any{
						substrateEnabledNodeLabel: nil,
					})
					if tc.fail || (tc.retry && n == 1) {
						return true, nil, apierrors.NewServiceUnavailable("try again")
					}
					return false, nil, nil
				})
				ctx, cancel := context.WithCancel(t.Context())
				cancel()
				start := time.Now()

				newNodeLabeler(client.CoreV1().Nodes(), node.Name).run(ctx)

				elapsed := time.Since(start)
				if tc.fail {
					if elapsed != nodeLabelCleanupTimeout {
						t.Errorf("cleanup took %v, want %v", elapsed, nodeLabelCleanupTimeout)
					}
				} else if elapsed > nodeLabelCleanupTimeout {
					t.Errorf("cleanup took %v, want at most %v", elapsed, nodeLabelCleanupTimeout)
				}
				gotAttempts := attempts.Load()
				if tc.retry || tc.fail {
					if gotAttempts < 2 {
						t.Errorf("cleanup attempts = %d, want retries", gotAttempts)
					}
				} else if gotAttempts != 1 {
					t.Errorf("cleanup attempts = %d, want 1", gotAttempts)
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

func TestNodeLabelerCleanupWithCanceledContext(t *testing.T) {
	type capturedRequest struct {
		method       string
		path         string
		contentType  string
		fieldManager string
		body         []byte
	}
	var (
		mu       sync.Mutex
		requests []capturedRequest
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read request body: %v", err)
		}
		mu.Lock()
		requests = append(requests, capturedRequest{
			method:       r.Method,
			path:         r.URL.Path,
			contentType:  r.Header.Get("Content-Type"),
			fieldManager: r.URL.Query().Get("fieldManager"),
			body:         body,
		})
		mu.Unlock()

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

	newNodeLabeler(client.Nodes(), "node-1").run(ctx)

	mu.Lock()
	got := append([]capturedRequest(nil), requests...)
	mu.Unlock()
	if len(got) != 1 {
		t.Fatalf("requests = %d, want 1", len(got))
	}
	req := got[0]
	if req.method != http.MethodPatch {
		t.Errorf("request method = %q, want %q", req.method, http.MethodPatch)
	}
	if req.path != "/api/v1/nodes/node-1" {
		t.Errorf("request path = %q, want /api/v1/nodes/node-1", req.path)
	}
	if req.contentType != string(types.MergePatchType) {
		t.Errorf("Content-Type = %q, want %q", req.contentType, types.MergePatchType)
	}
	if req.fieldManager != nodeLabelFieldManager {
		t.Errorf("fieldManager = %q, want %q", req.fieldManager, nodeLabelFieldManager)
	}
	assertLabelPatchBody(t, req.body, map[string]any{
		substrateEnabledNodeLabel: nil,
	})
}
