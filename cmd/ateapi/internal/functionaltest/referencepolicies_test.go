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

package functionaltest

import (
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/testing/protocmp"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/functionaltest/harness"
	"go.ate.dev/substrate/internal/preview"
)

// newProvisionedVolume creates a running actor with one external volume in
// atespace and returns the reference to that ExternalVolume.
func newProvisionedVolume(t *testing.T, h *harness.Harness, atespace string, pool *harness.WorkerPool) *ateapi.ObjectRef {
	t.Helper()
	actor := h.RunningActor(atespace, h.NewTemplate(atespace, pool, h.WithExternalVolume("data", "/data")))
	return provisionedExternalVolume(t, actor)
}

func referencePolicySpec(atespace string, consumers ...string) *ateapi.ReferencePolicy {
	policy := &ateapi.ReferencePolicy{
		Metadata: &ateapi.ResourceMetadata{Atespace: atespace, Name: "default"},
	}
	for _, c := range consumers {
		policy.Atespaces = append(policy.Atespaces, &ateapi.ObjectRef{Name: c})
	}
	return policy
}

// Creating a reference policy on an external volume returns the policy with
// server-assigned metadata (ignoring any output-only metadata the caller sent),
// and GetExternalVolumeReferencePolicy returns the same policy even without
// the preview opt-in.
func TestCreateExternalVolumeReferencePolicy(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewClient(), harness.WithPreviewServer(preview.GateExternalVolumes))
	atespace := h.CreateAtespace("team-a")
	pool := h.CreateWorkerPool("pool1", nil)
	h.AddWorker(pool, h.Node("a"))
	vol := newProvisionedVolume(t, h, atespace, pool)

	input := referencePolicySpec(atespace, "team-b")
	setOutputOnlyMetadata(input.Metadata)
	created, err := h.Control.CreateExternalVolumeReferencePolicy(t.Context(), &ateapi.CreateExternalVolumeReferencePolicyRequest{
		ExternalVolume:  vol,
		ReferencePolicy: input,
	})
	if err != nil {
		t.Fatalf("CreateExternalVolumeReferencePolicy: %v", err)
	}
	assertAssignedMetadata(t, created.GetMetadata())
	want := referencePolicySpec(atespace, "team-b")
	if diff := cmp.Diff(want, created, protocmp.Transform(), ignoreCreatedMetadata); diff != "" {
		t.Errorf("CreateExternalVolumeReferencePolicy (-want +got):\n%s", diff)
	}

	got, err := h.ControlWithoutPreview().GetExternalVolumeReferencePolicy(t.Context(), &ateapi.GetExternalVolumeReferencePolicyRequest{
		ExternalVolume: vol,
		Name:           "default",
	})
	if err != nil {
		t.Fatalf("GetExternalVolumeReferencePolicy without preview: %v", err)
	}
	if diff := cmp.Diff(created, got, protocmp.Transform()); diff != "" {
		t.Errorf("GetExternalVolumeReferencePolicy (-want +got):\n%s", diff)
	}
}

// Creating a second reference policy on an external volume that already has
// one fails with ALREADY_EXISTS and leaves the stored policy unchanged.
func TestCreateExternalVolumeReferencePolicy_AlreadyExists(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewClient(), harness.WithPreviewServer(preview.GateExternalVolumes))
	atespace := h.CreateAtespace("team-a")
	pool := h.CreateWorkerPool("pool1", nil)
	h.AddWorker(pool, h.Node("a"))
	vol := newProvisionedVolume(t, h, atespace, pool)

	created, err := h.Control.CreateExternalVolumeReferencePolicy(t.Context(), &ateapi.CreateExternalVolumeReferencePolicyRequest{
		ExternalVolume:  vol,
		ReferencePolicy: referencePolicySpec(atespace, "team-b"),
	})
	if err != nil {
		t.Fatalf("CreateExternalVolumeReferencePolicy: %v", err)
	}
	if _, err := h.Control.CreateExternalVolumeReferencePolicy(t.Context(), &ateapi.CreateExternalVolumeReferencePolicyRequest{
		ExternalVolume:  vol,
		ReferencePolicy: referencePolicySpec(atespace, "team-c"),
	}); status.Code(err) != codes.AlreadyExists {
		t.Errorf("second CreateExternalVolumeReferencePolicy = %v, want AlreadyExists", err)
	}
	got, err := h.Control.GetExternalVolumeReferencePolicy(t.Context(), &ateapi.GetExternalVolumeReferencePolicyRequest{
		ExternalVolume: vol,
		Name:           "default",
	})
	if err != nil {
		t.Fatalf("GetExternalVolumeReferencePolicy: %v", err)
	}
	if diff := cmp.Diff(created, got, protocmp.Transform()); diff != "" {
		t.Errorf("stored policy changed after rejected create (-want +got):\n%s", diff)
	}
}

// Creating a reference policy on an external volume that does not exist fails
// with FAILED_PRECONDITION and names the missing volume.
func TestCreateExternalVolumeReferencePolicy_MissingVolume(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewClient(), harness.WithPreviewServer(preview.GateExternalVolumes))
	atespace := h.CreateAtespace("team-a")

	_, err := h.Control.CreateExternalVolumeReferencePolicy(t.Context(), &ateapi.CreateExternalVolumeReferencePolicyRequest{
		ExternalVolume:  &ateapi.ObjectRef{Atespace: atespace, Name: "vol-missing"},
		ReferencePolicy: referencePolicySpec(atespace, "team-b"),
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Errorf("CreateExternalVolumeReferencePolicy for missing volume = %v, want FailedPrecondition", err)
	}
	if msg := status.Convert(err).Message(); !strings.Contains(msg, "vol-missing") {
		t.Errorf("CreateExternalVolumeReferencePolicy error %q does not name missing volume %q", msg, "vol-missing")
	}
}

// Creating a reference policy without opting in to preview features fails with
// FAILED_PRECONDITION.
func TestCreateExternalVolumeReferencePolicy_PreviewGate(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewClient(), harness.WithPreviewServer(preview.GateExternalVolumes))
	atespace := h.CreateAtespace("team-a")
	pool := h.CreateWorkerPool("pool1", nil)
	h.AddWorker(pool, h.Node("a"))
	vol := newProvisionedVolume(t, h, atespace, pool)

	_, err := h.ControlWithoutPreview().CreateExternalVolumeReferencePolicy(t.Context(), &ateapi.CreateExternalVolumeReferencePolicyRequest{
		ExternalVolume:  vol,
		ReferencePolicy: referencePolicySpec(atespace, "team-b"),
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Errorf("CreateExternalVolumeReferencePolicy without preview = %v, want FailedPrecondition", err)
	}
}

// Creating a reference policy with invalid fields fails with INVALID_ARGUMENT
// and names the invalid field.
func TestCreateExternalVolumeReferencePolicy_ValidationError(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewClient(), harness.WithPreviewServer(preview.GateExternalVolumes))
	atespace := h.CreateAtespace("team-a")
	vol := &ateapi.ObjectRef{Atespace: atespace, Name: "vol-a"}

	tests := []struct {
		name       string
		policy     *ateapi.ReferencePolicy
		wantPrefix string
	}{
		{
			name:       "lists own atespace",
			policy:     referencePolicySpec(atespace, atespace),
			wantPrefix: "reference_policy.atespaces[0].name: Invalid value",
		},
		{
			name: "both atespaces and all_atespaces set",
			policy: mutated(referencePolicySpec(atespace, "team-b"), func(p *ateapi.ReferencePolicy) {
				p.AllAtespaces = true
			}),
			wantPrefix: "reference_policy.atespaces: Forbidden",
		},
		{
			name: "consumer ref sets atespace",
			policy: &ateapi.ReferencePolicy{
				Metadata:  &ateapi.ResourceMetadata{Atespace: atespace, Name: "default"},
				Atespaces: []*ateapi.ObjectRef{{Atespace: "bad", Name: "team-b"}},
			},
			wantPrefix: "reference_policy.atespaces[0].atespace: Forbidden",
		},
		{
			name: "wrong singleton name",
			policy: &ateapi.ReferencePolicy{
				Metadata: &ateapi.ResourceMetadata{Atespace: atespace, Name: "other"},
			},
			wantPrefix: "reference_policy.metadata.name: Invalid value",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := h.Control.CreateExternalVolumeReferencePolicy(t.Context(), &ateapi.CreateExternalVolumeReferencePolicyRequest{
				ExternalVolume:  vol,
				ReferencePolicy: tc.policy,
			})
			if status.Code(err) != codes.InvalidArgument {
				t.Errorf("CreateExternalVolumeReferencePolicy = %v, want InvalidArgument", err)
			}
			if msg := status.Convert(err).Message(); !strings.HasPrefix(msg, tc.wantPrefix) {
				t.Errorf("error %q does not start with %q", msg, tc.wantPrefix)
			}
		})
	}
}

// Getting a reference policy on an external volume that has none fails with
// NOT_FOUND.
func TestGetExternalVolumeReferencePolicy_NotFound(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewClient(), harness.WithPreviewServer(preview.GateExternalVolumes))
	atespace := h.CreateAtespace("team-a")
	pool := h.CreateWorkerPool("pool1", nil)
	h.AddWorker(pool, h.Node("a"))
	vol := newProvisionedVolume(t, h, atespace, pool)

	_, err := h.Control.GetExternalVolumeReferencePolicy(t.Context(), &ateapi.GetExternalVolumeReferencePolicyRequest{
		ExternalVolume: vol,
		Name:           "default",
	})
	if status.Code(err) != codes.NotFound {
		t.Errorf("GetExternalVolumeReferencePolicy before create = %v, want NotFound", err)
	}
}

// Getting a reference policy with invalid fields fails with INVALID_ARGUMENT
// and names the invalid field.
func TestGetExternalVolumeReferencePolicy_ValidationError(t *testing.T) {
	t.Parallel()
	h := harness.New(t)
	atespace := h.CreateAtespace("team-a")

	tests := []struct {
		name       string
		req        *ateapi.GetExternalVolumeReferencePolicyRequest
		wantPrefix string
	}{
		{
			name: "invalid volume name",
			req: &ateapi.GetExternalVolumeReferencePolicyRequest{
				ExternalVolume: &ateapi.ObjectRef{Atespace: atespace, Name: "Not_Valid"},
				Name:           "default",
			},
			wantPrefix: "external_volume.name: Invalid value",
		},
		{
			name: "wrong singleton name",
			req: &ateapi.GetExternalVolumeReferencePolicyRequest{
				ExternalVolume: &ateapi.ObjectRef{Atespace: atespace, Name: "vol-a"},
				Name:           "other",
			},
			wantPrefix: "name: Invalid value",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := h.Control.GetExternalVolumeReferencePolicy(t.Context(), tc.req)
			if status.Code(err) != codes.InvalidArgument {
				t.Errorf("GetExternalVolumeReferencePolicy = %v, want InvalidArgument", err)
			}
			if msg := status.Convert(err).Message(); !strings.HasPrefix(msg, tc.wantPrefix) {
				t.Errorf("error %q does not start with %q", msg, tc.wantPrefix)
			}
		})
	}
}

// Deleting an actor deletes its managed ExternalVolume and cascades to delete
// that volume's reference policy, so a later GetExternalVolumeReferencePolicy
// fails with NOT_FOUND.
func TestGetExternalVolumeReferencePolicy_ActorDeleted(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewClient(), harness.WithPreviewServer(preview.GateExternalVolumes))
	atespace := h.CreateAtespace("team-a")
	pool := h.CreateWorkerPool("pool1", nil)
	h.AddWorker(pool, h.Node("a"))
	actor := h.RunningActor(atespace, h.NewTemplate(atespace, pool, h.WithExternalVolume("data", "/data")))
	vol := provisionedExternalVolume(t, actor)

	if _, err := h.Control.CreateExternalVolumeReferencePolicy(t.Context(), &ateapi.CreateExternalVolumeReferencePolicyRequest{
		ExternalVolume:  vol,
		ReferencePolicy: referencePolicySpec(atespace, "team-b"),
	}); err != nil {
		t.Fatalf("CreateExternalVolumeReferencePolicy: %v", err)
	}
	if _, err := h.Control.DeleteActor(t.Context(), &ateapi.DeleteActorRequest{
		Actor: harness.ActorRef(actor),
	}); err != nil {
		t.Fatalf("DeleteActor: %v", err)
	}
	if _, err := h.Control.GetExternalVolumeReferencePolicy(t.Context(), &ateapi.GetExternalVolumeReferencePolicyRequest{
		ExternalVolume: vol,
		Name:           "default",
	}); status.Code(err) != codes.NotFound {
		t.Errorf("GetExternalVolumeReferencePolicy after DeleteActor = %v, want NotFound", err)
	}
}

// Updating a reference policy replaces its fields and increments its version.
// A second update using the stale version fails with ABORTED and leaves the
// stored policy unchanged, and updating without the preview opt-in fails with
// FAILED_PRECONDITION.
func TestUpdateExternalVolumeReferencePolicy(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewClient(), harness.WithPreviewServer(preview.GateExternalVolumes))
	atespace := h.CreateAtespace("team-a")
	pool := h.CreateWorkerPool("pool1", nil)
	h.AddWorker(pool, h.Node("a"))
	vol := newProvisionedVolume(t, h, atespace, pool)

	created, err := h.Control.CreateExternalVolumeReferencePolicy(t.Context(), &ateapi.CreateExternalVolumeReferencePolicyRequest{
		ExternalVolume:  vol,
		ReferencePolicy: referencePolicySpec(atespace, "team-b"),
	})
	if err != nil {
		t.Fatalf("CreateExternalVolumeReferencePolicy: %v", err)
	}

	replacement := mutated(created, func(p *ateapi.ReferencePolicy) {
		p.Atespaces = nil
		p.AllAtespaces = true
	})
	if _, err := h.ControlWithoutPreview().UpdateExternalVolumeReferencePolicy(t.Context(), &ateapi.UpdateExternalVolumeReferencePolicyRequest{
		ExternalVolume:  vol,
		ReferencePolicy: replacement,
	}); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("UpdateExternalVolumeReferencePolicy without preview = %v, want FailedPrecondition", err)
	}

	updated, err := h.Control.UpdateExternalVolumeReferencePolicy(t.Context(), &ateapi.UpdateExternalVolumeReferencePolicyRequest{
		ExternalVolume:  vol,
		ReferencePolicy: replacement,
	})
	if err != nil {
		t.Fatalf("UpdateExternalVolumeReferencePolicy: %v", err)
	}
	if updated.GetMetadata().GetVersion() != created.GetMetadata().GetVersion()+1 {
		t.Errorf("updated version = %d, want %d", updated.GetMetadata().GetVersion(), created.GetMetadata().GetVersion()+1)
	}
	if diff := cmp.Diff(replacement, updated, protocmp.Transform(), ignoreVersion, ignoreUpdateTime); diff != "" {
		t.Errorf("UpdateExternalVolumeReferencePolicy (-want +got):\n%s", diff)
	}

	if _, err := h.Control.UpdateExternalVolumeReferencePolicy(t.Context(), &ateapi.UpdateExternalVolumeReferencePolicyRequest{
		ExternalVolume:  vol,
		ReferencePolicy: replacement,
	}); status.Code(err) != codes.Aborted {
		t.Errorf("stale UpdateExternalVolumeReferencePolicy = %v, want Aborted", err)
	}
	got, err := h.Control.GetExternalVolumeReferencePolicy(t.Context(), &ateapi.GetExternalVolumeReferencePolicyRequest{
		ExternalVolume: vol,
		Name:           "default",
	})
	if err != nil {
		t.Fatalf("GetExternalVolumeReferencePolicy: %v", err)
	}
	if diff := cmp.Diff(updated, got, protocmp.Transform()); diff != "" {
		t.Errorf("stored policy changed after stale update (-want +got):\n%s", diff)
	}
}

// Updating a reference policy on an external volume that has none fails with
// NOT_FOUND.
func TestUpdateExternalVolumeReferencePolicy_NotFound(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewClient(), harness.WithPreviewServer(preview.GateExternalVolumes))
	atespace := h.CreateAtespace("team-a")
	pool := h.CreateWorkerPool("pool1", nil)
	h.AddWorker(pool, h.Node("a"))
	vol := newProvisionedVolume(t, h, atespace, pool)

	policy := referencePolicySpec(atespace, "team-b")
	policy.Metadata.Uid = foreignUID
	policy.Metadata.Version = 1
	_, err := h.Control.UpdateExternalVolumeReferencePolicy(t.Context(), &ateapi.UpdateExternalVolumeReferencePolicyRequest{
		ExternalVolume:  vol,
		ReferencePolicy: policy,
	})
	if status.Code(err) != codes.NotFound {
		t.Errorf("UpdateExternalVolumeReferencePolicy on missing policy = %v, want NotFound", err)
	}
}

// Updating a reference policy without uid and version fails with
// INVALID_ARGUMENT, and updating with a mismatched uid fails with ABORTED,
// leaving the stored policy unchanged.
func TestUpdateExternalVolumeReferencePolicy_WithPreconditions(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewClient(), harness.WithPreviewServer(preview.GateExternalVolumes))
	atespace := h.CreateAtespace("team-a")
	pool := h.CreateWorkerPool("pool1", nil)
	h.AddWorker(pool, h.Node("a"))
	vol := newProvisionedVolume(t, h, atespace, pool)

	created, err := h.Control.CreateExternalVolumeReferencePolicy(t.Context(), &ateapi.CreateExternalVolumeReferencePolicyRequest{
		ExternalVolume:  vol,
		ReferencePolicy: referencePolicySpec(atespace, "team-b"),
	})
	if err != nil {
		t.Fatalf("CreateExternalVolumeReferencePolicy: %v", err)
	}

	noPreconditions := mutated(created, func(p *ateapi.ReferencePolicy) {
		p.Metadata.Uid = ""
		p.Metadata.Version = 0
		p.Atespaces = []*ateapi.ObjectRef{{Name: "team-c"}}
	})
	if _, err := h.Control.UpdateExternalVolumeReferencePolicy(t.Context(), &ateapi.UpdateExternalVolumeReferencePolicyRequest{
		ExternalVolume:  vol,
		ReferencePolicy: noPreconditions,
	}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("UpdateExternalVolumeReferencePolicy without preconditions = %v, want InvalidArgument", err)
	}

	wrongUID := mutated(created, func(p *ateapi.ReferencePolicy) {
		p.Metadata.Uid = foreignUID
		p.Atespaces = []*ateapi.ObjectRef{{Name: "team-c"}}
	})
	if _, err := h.Control.UpdateExternalVolumeReferencePolicy(t.Context(), &ateapi.UpdateExternalVolumeReferencePolicyRequest{
		ExternalVolume:  vol,
		ReferencePolicy: wrongUID,
	}); status.Code(err) != codes.Aborted {
		t.Errorf("UpdateExternalVolumeReferencePolicy with wrong UID = %v, want Aborted", err)
	}

	got, err := h.Control.GetExternalVolumeReferencePolicy(t.Context(), &ateapi.GetExternalVolumeReferencePolicyRequest{
		ExternalVolume: vol,
		Name:           "default",
	})
	if err != nil {
		t.Fatalf("GetExternalVolumeReferencePolicy: %v", err)
	}
	if diff := cmp.Diff(created, got, protocmp.Transform()); diff != "" {
		t.Errorf("stored policy changed after rejected updates (-want +got):\n%s", diff)
	}
}

// Updating a reference policy with invalid fields fails with INVALID_ARGUMENT
// and names the invalid field.
func TestUpdateExternalVolumeReferencePolicy_ValidationError(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewClient(), harness.WithPreviewServer(preview.GateExternalVolumes))
	atespace := h.CreateAtespace("team-a")
	vol := &ateapi.ObjectRef{Atespace: atespace, Name: "vol-a"}

	validBase := func() *ateapi.ReferencePolicy {
		p := referencePolicySpec(atespace, "team-b")
		p.Metadata.Uid = foreignUID
		p.Metadata.Version = 1
		return p
	}

	tests := []struct {
		name       string
		policy     *ateapi.ReferencePolicy
		wantPrefix string
	}{
		{
			name: "lists own atespace",
			policy: mutated(validBase(), func(p *ateapi.ReferencePolicy) {
				p.Atespaces = []*ateapi.ObjectRef{{Name: atespace}}
			}),
			wantPrefix: "reference_policy.atespaces[0].name: Invalid value",
		},
		{
			name: "both atespaces and all_atespaces set",
			policy: mutated(validBase(), func(p *ateapi.ReferencePolicy) {
				p.AllAtespaces = true
			}),
			wantPrefix: "reference_policy.atespaces: Forbidden",
		},
		{
			name: "metadata atespace does not match volume",
			policy: mutated(validBase(), func(p *ateapi.ReferencePolicy) {
				p.Metadata.Atespace = "other"
			}),
			wantPrefix: "reference_policy.metadata.atespace: Invalid value",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := h.Control.UpdateExternalVolumeReferencePolicy(t.Context(), &ateapi.UpdateExternalVolumeReferencePolicyRequest{
				ExternalVolume:  vol,
				ReferencePolicy: tc.policy,
			})
			if status.Code(err) != codes.InvalidArgument {
				t.Errorf("UpdateExternalVolumeReferencePolicy = %v, want InvalidArgument", err)
			}
			if msg := status.Convert(err).Message(); !strings.HasPrefix(msg, tc.wantPrefix) {
				t.Errorf("error %q does not start with %q", msg, tc.wantPrefix)
			}
		})
	}
}

// Deleting a reference policy with a mismatched UID or version precondition
// fails with ABORTED and leaves the policy intact. Deleting without the
// preview opt-in succeeds, sets delete_time on the returned policy, and a
// later Get fails with NOT_FOUND.
func TestDeleteExternalVolumeReferencePolicy(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewClient(), harness.WithPreviewServer(preview.GateExternalVolumes))
	atespace := h.CreateAtespace("team-a")
	pool := h.CreateWorkerPool("pool1", nil)
	h.AddWorker(pool, h.Node("a"))
	vol := newProvisionedVolume(t, h, atespace, pool)

	created, err := h.Control.CreateExternalVolumeReferencePolicy(t.Context(), &ateapi.CreateExternalVolumeReferencePolicyRequest{
		ExternalVolume:  vol,
		ReferencePolicy: referencePolicySpec(atespace, "team-b"),
	})
	if err != nil {
		t.Fatalf("CreateExternalVolumeReferencePolicy: %v", err)
	}

	if _, err := h.Control.DeleteExternalVolumeReferencePolicy(t.Context(), &ateapi.DeleteExternalVolumeReferencePolicyRequest{
		ExternalVolume: vol,
		Name:           "default",
		Options:        &ateapi.DeleteOptions{Uid: foreignUID},
	}); status.Code(err) != codes.Aborted {
		t.Errorf("DeleteExternalVolumeReferencePolicy with wrong UID = %v, want Aborted", err)
	}
	if _, err := h.Control.DeleteExternalVolumeReferencePolicy(t.Context(), &ateapi.DeleteExternalVolumeReferencePolicyRequest{
		ExternalVolume: vol,
		Name:           "default",
		Options:        &ateapi.DeleteOptions{Version: created.GetMetadata().GetVersion() + 1},
	}); status.Code(err) != codes.Aborted {
		t.Errorf("DeleteExternalVolumeReferencePolicy with wrong version = %v, want Aborted", err)
	}

	deleted, err := h.ControlWithoutPreview().DeleteExternalVolumeReferencePolicy(t.Context(), &ateapi.DeleteExternalVolumeReferencePolicyRequest{
		ExternalVolume: vol,
		Name:           "default",
	})
	if err != nil {
		t.Fatalf("DeleteExternalVolumeReferencePolicy without preview: %v", err)
	}
	if deleted.GetMetadata().GetDeleteTime() == nil {
		t.Errorf("DeleteExternalVolumeReferencePolicy did not populate delete_time")
	}
	if diff := cmp.Diff(created, deleted, protocmp.Transform(), ignoreDeleteTime); diff != "" {
		t.Errorf("DeleteExternalVolumeReferencePolicy (-want +got):\n%s", diff)
	}
	if _, err := h.Control.GetExternalVolumeReferencePolicy(t.Context(), &ateapi.GetExternalVolumeReferencePolicyRequest{
		ExternalVolume: vol,
		Name:           "default",
	}); status.Code(err) != codes.NotFound {
		t.Errorf("GetExternalVolumeReferencePolicy after delete = %v, want NotFound", err)
	}
}

// Deleting a reference policy on an external volume that has none fails with
// NOT_FOUND.
func TestDeleteExternalVolumeReferencePolicy_NotFound(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewClient(), harness.WithPreviewServer(preview.GateExternalVolumes))
	atespace := h.CreateAtespace("team-a")
	pool := h.CreateWorkerPool("pool1", nil)
	h.AddWorker(pool, h.Node("a"))
	vol := newProvisionedVolume(t, h, atespace, pool)

	_, err := h.Control.DeleteExternalVolumeReferencePolicy(t.Context(), &ateapi.DeleteExternalVolumeReferencePolicyRequest{
		ExternalVolume: vol,
		Name:           "default",
	})
	if status.Code(err) != codes.NotFound {
		t.Errorf("DeleteExternalVolumeReferencePolicy on missing policy = %v, want NotFound", err)
	}
}

// Deleting a reference policy with invalid fields fails with INVALID_ARGUMENT
// and names the invalid field.
func TestDeleteExternalVolumeReferencePolicy_ValidationError(t *testing.T) {
	t.Parallel()
	h := harness.New(t)
	atespace := h.CreateAtespace("team-a")

	tests := []struct {
		name       string
		req        *ateapi.DeleteExternalVolumeReferencePolicyRequest
		wantPrefix string
	}{
		{
			name: "invalid volume name",
			req: &ateapi.DeleteExternalVolumeReferencePolicyRequest{
				ExternalVolume: &ateapi.ObjectRef{Atespace: atespace, Name: "Not_Valid"},
				Name:           "default",
			},
			wantPrefix: "external_volume.name: Invalid value",
		},
		{
			name: "wrong singleton name",
			req: &ateapi.DeleteExternalVolumeReferencePolicyRequest{
				ExternalVolume: &ateapi.ObjectRef{Atespace: atespace, Name: "vol-a"},
				Name:           "other",
			},
			wantPrefix: "name: Invalid value",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := h.Control.DeleteExternalVolumeReferencePolicy(t.Context(), tc.req)
			if status.Code(err) != codes.InvalidArgument {
				t.Errorf("DeleteExternalVolumeReferencePolicy = %v, want InvalidArgument", err)
			}
			if msg := status.Convert(err).Message(); !strings.HasPrefix(msg, tc.wantPrefix) {
				t.Errorf("error %q does not start with %q", msg, tc.wantPrefix)
			}
		})
	}
}

// ReferencePolicy reads require viewer on the volume's atespace, and writes
// (create, update, delete) require owner. A principal with no role is denied
// on every RPC; viewer allows Get but denies Create, Update, and Delete;
// editor denies Create, Update, and Delete; owner allows Create, Update, and
// Delete.
func TestExternalVolumeReferencePolicy_Authorization(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewClient(), harness.WithPreviewServer(preview.GateExternalVolumes))
	atespace := &ateapi.ObjectRef{Name: h.CreateAtespace("team-a")}
	pool := h.CreateWorkerPool("pool1", nil)
	h.AddWorker(pool, h.Node("a"))
	vol := newProvisionedVolume(t, h, atespace.GetName(), pool)
	alice := h.ClientAs("alice")

	get := func() error {
		_, err := alice.GetExternalVolumeReferencePolicy(t.Context(), &ateapi.GetExternalVolumeReferencePolicyRequest{
			ExternalVolume: vol,
			Name:           "default",
		})
		return err
	}
	create := func() (*ateapi.ReferencePolicy, error) {
		return alice.CreateExternalVolumeReferencePolicy(t.Context(), &ateapi.CreateExternalVolumeReferencePolicyRequest{
			ExternalVolume:  vol,
			ReferencePolicy: referencePolicySpec(atespace.GetName(), "team-b"),
		})
	}
	updateDenied := func() error {
		p := referencePolicySpec(atespace.GetName(), "team-c")
		p.Metadata.Uid = foreignUID
		p.Metadata.Version = 1
		_, err := alice.UpdateExternalVolumeReferencePolicy(t.Context(), &ateapi.UpdateExternalVolumeReferencePolicyRequest{
			ExternalVolume:  vol,
			ReferencePolicy: p,
		})
		return err
	}
	deleteDenied := func() error {
		_, err := alice.DeleteExternalVolumeReferencePolicy(t.Context(), &ateapi.DeleteExternalVolumeReferencePolicyRequest{
			ExternalVolume: vol,
			Name:           "default",
		})
		return err
	}
	assertWritesDenied := func(role string) {
		t.Helper()
		if _, err := create(); status.Code(err) != codes.PermissionDenied {
			t.Errorf("Create holding %s = %v, want PermissionDenied", role, err)
		}
		if err := updateDenied(); status.Code(err) != codes.PermissionDenied {
			t.Errorf("Update holding %s = %v, want PermissionDenied", role, err)
		}
		if err := deleteDenied(); status.Code(err) != codes.PermissionDenied {
			t.Errorf("Delete holding %s = %v, want PermissionDenied", role, err)
		}
	}

	if err := get(); status.Code(err) != codes.PermissionDenied {
		t.Errorf("Get holding no role = %v, want PermissionDenied", err)
	}
	assertWritesDenied("no role")

	setAtespaceBinding(t, h, atespace, "viewer", harness.Member("alice"))
	eventuallyAllowed(t, h, "Get holding viewer", codes.NotFound, get)
	assertWritesDenied("viewer")

	setAtespaceBinding(t, h, atespace, "editor", harness.Member("alice"))
	assertWritesDenied("editor")

	setAtespaceBinding(t, h, atespace, "owner", harness.Member("alice"))
	var created *ateapi.ReferencePolicy
	eventuallyAllowed(t, h, "Create holding owner", codes.OK, func() error {
		var err error
		created, err = create()
		return err
	})
	updated, err := alice.UpdateExternalVolumeReferencePolicy(t.Context(), &ateapi.UpdateExternalVolumeReferencePolicyRequest{
		ExternalVolume: vol,
		ReferencePolicy: mutated(created, func(p *ateapi.ReferencePolicy) {
			p.Atespaces = []*ateapi.ObjectRef{{Name: "team-c"}}
		}),
	})
	if err != nil {
		t.Fatalf("Update holding owner: %v", err)
	}
	if _, err := alice.DeleteExternalVolumeReferencePolicy(t.Context(), &ateapi.DeleteExternalVolumeReferencePolicyRequest{
		ExternalVolume: vol,
		Name:           "default",
		Options:        &ateapi.DeleteOptions{Uid: updated.GetMetadata().GetUid(), Version: updated.GetMetadata().GetVersion()},
	}); err != nil {
		t.Fatalf("Delete holding owner: %v", err)
	}
}
