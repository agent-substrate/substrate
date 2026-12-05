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
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/fake"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ktesting "k8s.io/client-go/testing"
)

// Teardown walks a fixed list of manifests covering every install shape, so a
// path the running configuration never referenced is expected to be absent.
//
// The zero-value Client has no cluster connection: reaching the delete calls
// would panic, which is the point. A missing path must short-circuit before
// any request rather than fail the surrounding teardown loop.
func TestDeletePathIgnoresMissingPath(t *testing.T) {
	c := &Client{}

	for _, name := range []string{"absent.yaml", "absent-dir"} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), name)
			if err := c.DeletePath(context.Background(), path); err != nil {
				t.Errorf("DeletePath(%q) = %v, want nil", path, err)
			}
		})
	}
}

// A path that exists but cannot be parsed is a real problem and must still
// surface, so the ErrNotExist check above does not become a blanket catch.
func TestDeletePathReportsUnparseableManifest(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "broken.yaml")
	if err := os.WriteFile(path, []byte("kind: [unterminated\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	if err := (&Client{}).DeletePath(context.Background(), path); err == nil {
		t.Error("DeletePath() = nil, want an error for an unparseable manifest")
	}
}

// stubResource is a dynamicResource whose Apply returns queued results.
type stubResource struct {
	results  []error
	attempts int
}

func (s *stubResource) Apply(context.Context, string, *unstructured.Unstructured, metav1.ApplyOptions, ...string) (*unstructured.Unstructured, error) {
	s.attempts++
	if s.attempts <= len(s.results) {
		return nil, s.results[s.attempts-1]
	}
	return nil, nil
}

func (s *stubResource) Delete(context.Context, string, metav1.DeleteOptions, ...string) error {
	return nil
}

func (s *stubResource) Get(context.Context, string, metav1.GetOptions, ...string) (*unstructured.Unstructured, error) {
	return nil, nil
}

func testConfigMap() *unstructured.Unstructured {
	obj := &unstructured.Unstructured{}
	obj.SetAPIVersion("v1")
	obj.SetKind("ConfigMap")
	obj.SetNamespace("ate-system")
	obj.SetName("ate-api-server-envvars")
	return obj
}

// shortApplyBackoff keeps the retry tests from sleeping through the real one.
func shortApplyBackoff(t *testing.T) {
	t.Helper()
	original := applyBackoff
	applyBackoff = wait.Backoff{Steps: original.Steps, Duration: time.Millisecond, Factor: 1.0}
	t.Cleanup(func() { applyBackoff = original })
}

// The two failures that routinely hit an apply -- a webhook whose pod is still
// starting, and an object racing the propagation of the CRD or namespace that
// admits it -- used to end the install on the first response.
func TestApplyWithRetryRetriesTransientFailures(t *testing.T) {
	shortApplyBackoff(t)

	ri := &stubResource{results: []error{
		apierrors.NewInternalError(errors.New("failed calling webhook: connection refused")),
		apierrors.NewServiceUnavailable("apiserver is starting"),
		apierrors.NewConflict(schema.GroupResource{Resource: "configmaps"}, "ate-api-server-envvars", errors.New("the object has been modified")),
	}}

	if err := applyWithRetry(t.Context(), ri, testConfigMap()); err != nil {
		t.Fatalf("applyWithRetry() error = %v, want the retries to succeed", err)
	}
	if want := len(ri.results) + 1; ri.attempts != want {
		t.Errorf("apply attempted %d times, want %d", ri.attempts, want)
	}
}

// Retrying a rejection only delays the report, and the message the operator
// needs has to survive the retry wrapper.
func TestApplyWithRetryReportsRejections(t *testing.T) {
	shortApplyBackoff(t)

	ri := &stubResource{results: []error{
		apierrors.NewInvalid(schema.GroupKind{Kind: "ConfigMap"}, "ate-api-server-envvars", nil),
	}}

	err := applyWithRetry(t.Context(), ri, testConfigMap())
	if !apierrors.IsInvalid(err) {
		t.Fatalf("applyWithRetry() error = %v, want the Invalid reported unchanged", err)
	}
	if ri.attempts != 1 {
		t.Errorf("apply attempted %d times, want 1", ri.attempts)
	}
}

// Retrying past a cancelled context turns ^C into an eight-second wait.
func TestApplyWithRetryStopsOnCancellation(t *testing.T) {
	shortApplyBackoff(t)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	ri := &stubResource{results: []error{
		apierrors.NewServiceUnavailable("apiserver is starting"),
		apierrors.NewServiceUnavailable("apiserver is starting"),
	}}

	if err := applyWithRetry(ctx, ri, testConfigMap()); err == nil {
		t.Fatal("applyWithRetry() succeeded, want the first error returned")
	}
	if ri.attempts != 1 {
		t.Errorf("apply attempted %d times, want 1", ri.attempts)
	}
}

// DeleteApplied deletes the objects that this tool applied, each by the UID
// that it read. An object with no manager goes first, and only beside an
// object that this tool applied.
func TestDeleteApplied(t *testing.T) {
	var (
		applied    = metav1.ManagedFieldsEntry{Manager: FieldManager, Operation: metav1.ManagedFieldsOperationApply}
		patched    = metav1.ManagedFieldsEntry{Manager: FieldManager, Operation: metav1.ManagedFieldsOperationUpdate}
		otherTool  = metav1.ManagedFieldsEntry{Manager: "kubectl", Operation: metav1.ManagedFieldsOperationApply}
		controller = metav1.ManagedFieldsEntry{Manager: "kube-controller-manager", Operation: metav1.ManagedFieldsOperationUpdate}
	)
	type managers = []metav1.ManagedFieldsEntry
	// DeleteApplied gets ConfigMaps a, b and c, in that order.
	for _, tc := range []struct {
		name string
		// cluster holds the managedFields of each ConfigMap that exists.
		cluster    map[string]managers
		failDelete bool
		// want lists the deleted ConfigMaps, in the order of the deletes.
		want    []string
		wantErr bool
	}{
		{name: "applied", cluster: map[string]managers{"a": {applied}}, want: []string{"a"}},
		{
			name:    "applied, with other managers",
			cluster: map[string]managers{"a": {otherTool, applied, controller}},
			want:    []string{"a"},
		},
		{name: "applied by another tool", cluster: map[string]managers{"a": {otherTool, controller}}},
		{name: "only patched by this tool", cluster: map[string]managers{"a": {patched}}},
		{
			name:    "kept, missing and applied",
			cluster: map[string]managers{"a": {otherTool}, "c": {applied}},
			want:    []string{"c"},
		},
		{
			name:    "no manager, with an applied object",
			cluster: map[string]managers{"a": {applied}, "b": nil},
			want:    []string{"b", "a"},
		},
		{name: "no manager, with an object of another tool", cluster: map[string]managers{"a": {otherTool}, "b": nil}},
		{name: "no manager, alone", cluster: map[string]managers{"b": nil}},
		{name: "nothing exists"},
		{name: "a delete fails", cluster: map[string]managers{"a": {applied}}, failDelete: true, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var objs []*unstructured.Unstructured
			var existing []runtime.Object
			for _, name := range []string{"a", "b", "c"} {
				obj := &unstructured.Unstructured{}
				obj.SetAPIVersion("v1")
				obj.SetKind("ConfigMap")
				obj.SetNamespace("ns")
				obj.SetName(name)
				objs = append(objs, obj)
				if managed, ok := tc.cluster[name]; ok {
					live := obj.DeepCopy()
					live.SetUID(types.UID("uid-" + name))
					live.SetManagedFields(managed)
					existing = append(existing, live)
				}
			}
			cs := fake.NewClientset()
			cs.Fake.Resources = []*metav1.APIResourceList{
				{GroupVersion: "v1", APIResources: []metav1.APIResource{{Name: "configmaps", Kind: "ConfigMap", Namespaced: true}}},
			}
			dc := dynamicfake.NewSimpleDynamicClient(clientgoscheme.Scheme, existing...)
			if tc.failDelete {
				dc.PrependReactor("delete", "configmaps", func(ktesting.Action) (bool, runtime.Object, error) {
					return true, nil, errors.New("delete refused")
				})
			}
			c := NewFromClients(nil, cs, dc, cs.Discovery())

			err := c.DeleteApplied(context.Background(), objs)
			if (err != nil) != tc.wantErr {
				t.Fatalf("DeleteApplied() error = %v, want error %v", err, tc.wantErr)
			}
			if tc.wantErr {
				return
			}
			var deleted []string
			for _, action := range dc.Actions() {
				del, ok := action.(ktesting.DeleteActionImpl)
				if !ok {
					continue
				}
				pre := del.DeleteOptions.Preconditions
				if pre == nil || pre.UID == nil || *pre.UID != types.UID("uid-"+del.Name) {
					t.Errorf("delete of %s has preconditions %+v, want UID uid-%s", del.Name, pre, del.Name)
				}
				deleted = append(deleted, del.Name)
			}
			if diff := cmp.Diff(tc.want, deleted); diff != "" {
				t.Errorf("deleted ConfigMaps (-want +got):\n%s", diff)
			}
		})
	}
}
