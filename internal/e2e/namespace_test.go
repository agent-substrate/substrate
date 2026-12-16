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

package e2e

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	kubefake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

func TestCreateNamespaceWaitsForDefaultServiceAccount(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cs := kubefake.NewSimpleClientset()
		var saGets atomic.Int32

		// Model the API server setting NamespaceActive immediately while
		// serviceaccount-controller creates the default ServiceAccount later.
		cs.PrependReactor("create", "namespaces", func(action k8stesting.Action) (bool, runtime.Object, error) {
			createAction, ok := action.(k8stesting.CreateAction)
			if !ok {
				return false, nil, nil
			}
			ns, ok := createAction.GetObject().(*corev1.Namespace)
			if !ok {
				return false, nil, nil
			}
			ns.Status.Phase = corev1.NamespaceActive
			return false, nil, nil
		})
		cs.PrependReactor("get", "serviceaccounts", func(action k8stesting.Action) (bool, runtime.Object, error) {
			getAction, ok := action.(k8stesting.GetAction)
			if !ok || getAction.GetName() != "default" {
				return false, nil, nil
			}
			if saGets.Add(1) == 2 {
				err := cs.Tracker().Add(&corev1.ServiceAccount{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "default",
						Namespace: getAction.GetNamespace(),
					},
				})
				if err != nil {
					return true, nil, err
				}
			}
			return false, nil, nil
		})

		ns := createNamespace(t, cs)

		if got := saGets.Load(); got != 2 {
			t.Fatalf("default ServiceAccount Get count = %d, want 2", got)
		}
		if _, err := cs.Tracker().Get(corev1.SchemeGroupVersion.WithResource("serviceaccounts"), ns.Name, "default"); err != nil {
			t.Fatalf("createNamespace returned before default ServiceAccount existed: %v", err)
		}
	})
}

func TestWaitForNamespaceReady(t *testing.T) {
	const nsName = "test-ns"

	tests := []struct {
		name          string
		objects       []runtime.Object
		cancelOnPoll2 bool
		wantErrTarget error
		wantErrSubstr string
	}{
		{
			name: "active with default service account",
			objects: []runtime.Object{
				&corev1.Namespace{
					ObjectMeta: metav1.ObjectMeta{Name: nsName},
					Status:     corev1.NamespaceStatus{Phase: corev1.NamespaceActive},
				},
				&corev1.ServiceAccount{
					ObjectMeta: metav1.ObjectMeta{Name: "default", Namespace: nsName},
				},
			},
		},
		{
			name: "missing default service account times out",
			objects: []runtime.Object{
				&corev1.Namespace{
					ObjectMeta: metav1.ObjectMeta{Name: nsName},
					Status:     corev1.NamespaceStatus{Phase: corev1.NamespaceActive},
				},
			},
			wantErrTarget: context.DeadlineExceeded,
			wantErrSubstr: `serviceaccounts "default" not found`,
		},
		{
			name: "inactive namespace times out",
			objects: []runtime.Object{
				&corev1.Namespace{
					ObjectMeta: metav1.ObjectMeta{Name: nsName},
				},
				&corev1.ServiceAccount{
					ObjectMeta: metav1.ObjectMeta{Name: "default", Namespace: nsName},
				},
			},
			wantErrTarget: context.DeadlineExceeded,
			wantErrSubstr: `namespace phase is ""`,
		},
		{
			name:          "missing namespace times out",
			wantErrTarget: context.DeadlineExceeded,
			wantErrSubstr: `namespaces "test-ns" not found`,
		},
		{
			name: "canceled poll preserves prior error",
			objects: []runtime.Object{
				&corev1.Namespace{
					ObjectMeta: metav1.ObjectMeta{Name: nsName},
					Status:     corev1.NamespaceStatus{Phase: corev1.NamespaceActive},
				},
			},
			cancelOnPoll2: true,
			wantErrTarget: context.Canceled,
			wantErrSubstr: `serviceaccounts "default" not found`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				cs := kubefake.NewSimpleClientset(tt.objects...)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()

				if tt.cancelOnPoll2 {
					// Cancel on the second poll and return context.Canceled,
					// modeling a real client aborting on cancellation. Poll 1
					// records lastErr with an active context, and poll 2 checks
					// that cancellation does not overwrite it.
					var nsGets atomic.Int32
					cs.PrependReactor("get", "namespaces", func(k8stesting.Action) (bool, runtime.Object, error) {
						if nsGets.Add(1) >= 2 {
							cancel()
							return true, nil, context.Canceled
						}
						return false, nil, nil
					})
				}

				err := waitForNamespaceReady(ctx, cs, nsName)
				if tt.wantErrTarget == nil {
					if err != nil {
						t.Fatalf("waitForNamespaceReady() error = %v, want nil", err)
					}
					return
				}
				if err == nil {
					t.Fatalf("waitForNamespaceReady() = nil, want %v containing %q", tt.wantErrTarget, tt.wantErrSubstr)
				}
				if !errors.Is(err, tt.wantErrTarget) {
					t.Errorf("waitForNamespaceReady() error = %v, want %v", err, tt.wantErrTarget)
				}
				if !strings.Contains(err.Error(), tt.wantErrSubstr) {
					t.Errorf("waitForNamespaceReady() error = %q, want substring %q", err.Error(), tt.wantErrSubstr)
				}
			})
		})
	}
}
