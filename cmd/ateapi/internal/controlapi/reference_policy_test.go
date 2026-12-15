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

package controlapi

import (
	"strings"
	"testing"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/cmd/ateapi/internal/store/storetest"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/resources"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
)

// setupReferencePolicyService returns a service over a fresh store holding
// the atespaces and external volumes given.
func setupReferencePolicyService(t *testing.T, atespaces []string, volumes ...*ateapi.ObjectRef) (*RPCService, store.Interface) {
	t.Helper()
	persistence, cleanup := storetest.SetupTestStore(t)
	t.Cleanup(cleanup)
	for _, name := range atespaces {
		if _, err := persistence.CreateAtespace(t.Context(), &ateapi.Atespace{Metadata: &ateapi.ResourceMetadata{Name: name}}); err != nil {
			t.Fatal(err)
		}
	}
	for _, ref := range volumes {
		if _, err := persistence.CreateExternalVolume(t.Context(), &ateapi.ExternalVolume{
			Metadata: &ateapi.ResourceMetadata{Atespace: ref.GetAtespace(), Name: ref.GetName()},
		}); err != nil {
			t.Fatal(err)
		}
	}
	return &RPCService{gates: testGates, impl: &ServiceImpl{gates: testGates, store: persistence}}, persistence
}

func TestExternalVolumeReferencePolicy(t *testing.T) {
	volumeRef := &ateapi.ObjectRef{Atespace: testAtespace, Name: "vol"}
	service, _ := setupReferencePolicyService(t, []string{testAtespace, "team-b", "team-c"}, volumeRef)
	ctx := t.Context()
	get := func() (*ateapi.ReferencePolicy, error) {
		return service.GetExternalVolumeReferencePolicy(ctx, &ateapi.GetExternalVolumeReferencePolicyRequest{ExternalVolume: volumeRef, Name: resources.SingletonName})
	}
	newPolicy := func(consumers ...string) *ateapi.ReferencePolicy {
		policy := &ateapi.ReferencePolicy{Metadata: &ateapi.ResourceMetadata{Atespace: testAtespace, Name: resources.SingletonName}}
		for _, consumer := range consumers {
			policy.Atespaces = append(policy.Atespaces, &ateapi.ObjectRef{Name: consumer})
		}
		return policy
	}

	if _, err := get(); apierror.Code(err) != codes.NotFound {
		t.Fatalf("policy before create status = %v, want NotFound", apierror.Code(err))
	}
	_, err := service.CreateExternalVolumeReferencePolicy(ctx, &ateapi.CreateExternalVolumeReferencePolicyRequest{
		ExternalVolume:  &ateapi.ObjectRef{Atespace: testAtespace, Name: "missing"},
		ReferencePolicy: newPolicy("team-b"),
	})
	if apierror.Code(err) != codes.FailedPrecondition {
		t.Fatalf("create for a missing volume status = %v, want FailedPrecondition", apierror.Code(err))
	}
	if st, _ := apierror.FromError(err); st.Message() != "ExternalVolume "+testAtespace+"/missing does not exist" {
		t.Errorf("create for a missing volume message = %q, want %q", st.Message(), "ExternalVolume "+testAtespace+"/missing does not exist")
	}

	input := newPolicy("team-b")
	input.Metadata.Uid = "ignored"
	input.Metadata.Version = 99
	created, err := service.CreateExternalVolumeReferencePolicy(ctx, &ateapi.CreateExternalVolumeReferencePolicyRequest{ExternalVolume: volumeRef, ReferencePolicy: input})
	if err != nil {
		t.Fatalf("CreateExternalVolumeReferencePolicy: %v", err)
	}
	if md := created.GetMetadata(); md.GetUid() == "ignored" || md.GetUid() == "" || md.GetVersion() != 1 {
		t.Fatalf("created metadata = %v, want a server uid at version 1", md)
	}
	if _, err := service.CreateExternalVolumeReferencePolicy(ctx, &ateapi.CreateExternalVolumeReferencePolicyRequest{
		ExternalVolume: volumeRef, ReferencePolicy: newPolicy("team-b"),
	}); apierror.Code(err) != codes.AlreadyExists {
		t.Fatalf("second create status = %v, want AlreadyExists", apierror.Code(err))
	}
	if got, err := get(); err != nil || !proto.Equal(got, created) {
		t.Fatalf("policy after create = %v, %v; want %v", got, err, created)
	}

	update := func(policy *ateapi.ReferencePolicy) (*ateapi.ReferencePolicy, error) {
		return service.UpdateExternalVolumeReferencePolicy(ctx, &ateapi.UpdateExternalVolumeReferencePolicyRequest{ExternalVolume: volumeRef, ReferencePolicy: policy})
	}
	replacement := proto.CloneOf(created)
	replacement.Atespaces = []*ateapi.ObjectRef{{Name: "team-c"}}

	missingPreconditions := proto.CloneOf(replacement)
	missingPreconditions.Metadata.Uid = ""
	missingPreconditions.Metadata.Version = 0
	if _, err := update(missingPreconditions); apierror.Code(err) != codes.InvalidArgument {
		t.Fatalf("update without preconditions status = %v, want InvalidArgument", apierror.Code(err))
	}
	changedIdentity := proto.CloneOf(replacement)
	changedIdentity.Metadata.Atespace = "other"
	if _, err := update(changedIdentity); apierror.Code(err) != codes.InvalidArgument {
		t.Fatalf("update changing metadata.atespace status = %v, want InvalidArgument", apierror.Code(err))
	}

	updated, err := update(replacement)
	if err != nil || updated.GetMetadata().GetVersion() != 2 || len(updated.GetAtespaces()) != 1 || updated.GetAtespaces()[0].GetName() != "team-c" {
		t.Fatalf("replacement = %v, %v; want team-c at version 2", updated, err)
	}
	if _, err := update(replacement); apierror.Code(err) != codes.Aborted {
		t.Fatalf("stale replacement status = %v, want Aborted", apierror.Code(err))
	}
	wrongUID := proto.CloneOf(updated)
	wrongUID.Metadata.Uid = "00000000-0000-0000-0000-000000000000"
	if _, err := update(wrongUID); apierror.Code(err) != codes.Aborted {
		t.Fatalf("update with wrong UID status = %v, want Aborted", apierror.Code(err))
	}

	// An invalid ServiceImpl mutation returns InvalidArgument, not Internal.
	if _, err := service.impl.UpdateExternalVolumeReferencePolicy(ctx, resources.ExternalVolumeRefFromObjectRef(volumeRef), store.PreconditionFrom(updated), func(p *ateapi.ReferencePolicy) error {
		p.AllAtespaces = true
		p.Atespaces = []*ateapi.ObjectRef{{Name: "team-b"}}
		return nil
	}); apierror.Code(err) != codes.InvalidArgument {
		t.Fatalf("invalid ServiceImpl mutation status = %v, want InvalidArgument", apierror.Code(err))
	}

	deleted, err := service.DeleteExternalVolumeReferencePolicy(ctx, &ateapi.DeleteExternalVolumeReferencePolicyRequest{ExternalVolume: volumeRef, Name: resources.SingletonName})
	if err != nil {
		t.Fatalf("DeleteExternalVolumeReferencePolicy: %v", err)
	}
	if deleted.GetMetadata().GetDeleteTime() == nil {
		t.Error("the deleted policy carries no delete_time")
	}
	if _, err := get(); apierror.Code(err) != codes.NotFound {
		t.Fatalf("policy after delete status = %v, want NotFound", apierror.Code(err))
	}
}

func TestListUsableExternalVolumes(t *testing.T) {
	shared := &ateapi.ObjectRef{Atespace: testAtespace, Name: "shared"}
	private := &ateapi.ObjectRef{Atespace: testAtespace, Name: "private"}
	public := &ateapi.ObjectRef{Atespace: "team-c", Name: "public"}
	owned := &ateapi.ObjectRef{Atespace: "team-b", Name: "owned"}
	service, persistence := setupReferencePolicyService(t, []string{testAtespace, "team-b", "team-c"}, shared, private, public, owned)
	ctx := t.Context()
	for ref, policy := range map[*ateapi.ObjectRef]*ateapi.ReferencePolicy{
		shared: {Atespaces: []*ateapi.ObjectRef{{Name: "team-b"}}},
		public: {AllAtespaces: true},
	} {
		policy.Metadata = &ateapi.ResourceMetadata{Atespace: ref.GetAtespace(), Name: resources.SingletonName}
		if _, err := persistence.CreateExternalVolumeReferencePolicy(ctx, resources.ExternalVolumeRefFromObjectRef(ref), policy); err != nil {
			t.Fatal(err)
		}
	}

	var got []*ateapi.ObjectRef
	for token := ""; ; {
		resp, err := service.ListUsableExternalVolumes(ctx, &ateapi.ListUsableExternalVolumesRequest{
			Atespace: &ateapi.ObjectRef{Name: "team-b"},
			Options:  &ateapi.ListOptions{PageSize: 2, PageToken: token},
		})
		if err != nil {
			t.Fatalf("ListUsableExternalVolumes: %v", err)
		}
		for _, entry := range resp.GetExternalVolumes() {
			got = append(got, entry.GetExternalVolume())
		}
		if token = resp.GetNextPageToken(); token == "" {
			break
		}
	}
	want := []*ateapi.ObjectRef{owned, public, shared}
	if len(got) != len(want) {
		t.Fatalf("ListUsableExternalVolumes(team-b) = %v, want %v", got, want)
	}
	for i := range want {
		if !proto.Equal(got[i], want[i]) {
			t.Errorf("ListUsableExternalVolumes(team-b)[%d] = %v, want %v", i, got[i], want[i])
		}
	}

	if _, err := service.ListUsableExternalVolumes(ctx, &ateapi.ListUsableExternalVolumesRequest{}); apierror.Code(err) != codes.InvalidArgument {
		t.Errorf("ListUsableExternalVolumes without an atespace status = %v, want InvalidArgument", apierror.Code(err))
	}
	if _, err := service.ListUsableExternalVolumes(ctx, &ateapi.ListUsableExternalVolumesRequest{
		Atespace: &ateapi.ObjectRef{Name: "team-b"},
		Options:  &ateapi.ListOptions{PageToken: "%%%"},
	}); apierror.Code(err) != codes.InvalidArgument {
		t.Errorf("ListUsableExternalVolumes with malformed page token status = %v, want InvalidArgument", apierror.Code(err))
	}
}

func TestListUsableExternalVolumes_MaxLengthPageToken(t *testing.T) {
	ctx := t.Context()
	longA := strings.Repeat("a", 63)
	longB := strings.Repeat("b", 63)
	longVol1 := strings.Repeat("v", 62) + "1"
	longVol2 := strings.Repeat("v", 62) + "2"

	service, persistence := setupReferencePolicyService(t,
		[]string{longA, longB},
		&ateapi.ObjectRef{Atespace: longA, Name: longVol1},
		&ateapi.ObjectRef{Atespace: longA, Name: longVol2},
	)
	for _, volName := range []string{longVol1, longVol2} {
		if _, err := persistence.CreateExternalVolumeReferencePolicy(ctx, resources.ExternalVolumeRef{Atespace: longA, Name: volName}, &ateapi.ReferencePolicy{
			Metadata:  &ateapi.ResourceMetadata{Atespace: longA, Name: resources.SingletonName},
			Atespaces: []*ateapi.ObjectRef{{Name: longB}},
		}); err != nil {
			t.Fatalf("CreateExternalVolumeReferencePolicy(%s): %v", volName, err)
		}
	}

	var got []string
	for token := ""; ; {
		resp, err := service.ListUsableExternalVolumes(ctx, &ateapi.ListUsableExternalVolumesRequest{
			Atespace: &ateapi.ObjectRef{Name: longB},
			Options:  &ateapi.ListOptions{PageSize: 1, PageToken: token},
		})
		if err != nil {
			t.Fatalf("ListUsableExternalVolumes(token len=%d): %v", len(token), err)
		}
		for _, item := range resp.GetExternalVolumes() {
			got = append(got, item.GetExternalVolume().GetName())
		}
		if token = resp.GetNextPageToken(); token == "" {
			break
		}
	}
	if len(got) != 2 || got[0] != longVol1 || got[1] != longVol2 {
		t.Errorf("ListUsableExternalVolumes with 63-char names = %v, want [%s %s]", got, longVol1, longVol2)
	}
}
