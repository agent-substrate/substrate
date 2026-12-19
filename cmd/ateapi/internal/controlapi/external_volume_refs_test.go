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
	"context"
	"testing"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/resources"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
)

type fakeExternalVolumeStore struct {
	volumes  map[resources.ExternalVolumeRef]*ateapi.ExternalVolume
	policies map[resources.ExternalVolumeRef]*ateapi.ReferencePolicy
}

func (f *fakeExternalVolumeStore) CreateExternalVolume(_ context.Context, vol *ateapi.ExternalVolume) (*ateapi.ExternalVolume, error) {
	ref := resources.ExternalVolumeRef{Atespace: vol.GetMetadata().GetAtespace(), Name: vol.GetMetadata().GetName()}
	cp := proto.CloneOf(vol)
	if cp.Metadata.Version == 0 {
		cp.Metadata.Version = 1
	}
	f.volumes[ref] = cp
	return proto.CloneOf(cp), nil
}

func (f *fakeExternalVolumeStore) GetExternalVolume(_ context.Context, ref resources.ExternalVolumeRef) (*ateapi.ExternalVolume, error) {
	ev, ok := f.volumes[ref]
	if !ok {
		return nil, store.ErrNotFound
	}
	return proto.CloneOf(ev), nil
}

func (f *fakeExternalVolumeStore) GetExternalVolumeReferencePolicy(_ context.Context, ref resources.ExternalVolumeRef) (*ateapi.ReferencePolicy, error) {
	p, ok := f.policies[ref]
	if !ok {
		return nil, store.ErrNotFound
	}
	return proto.CloneOf(p), nil
}

func (f *fakeExternalVolumeStore) UpdateExternalVolume(_ context.Context, ref resources.ExternalVolumeRef, precond store.Precondition, mutate func(*ateapi.ExternalVolume) error) (*ateapi.ExternalVolume, error) {
	ev, ok := f.volumes[ref]
	if !ok {
		return nil, store.ErrNotFound
	}
	if err := precond.Check(ev.GetMetadata()); err != nil {
		return nil, err
	}
	cp := proto.CloneOf(ev)
	if err := mutate(cp); err != nil {
		return nil, err
	}
	cp.Metadata.Version++
	f.volumes[ref] = cp
	return proto.CloneOf(cp), nil
}

func (f *fakeExternalVolumeStore) DeleteExternalVolume(_ context.Context, ref resources.ExternalVolumeRef, precond store.Precondition) (*ateapi.ExternalVolume, error) {
	ev, ok := f.volumes[ref]
	if !ok {
		return nil, store.ErrNotFound
	}
	if err := precond.Check(ev.GetMetadata()); err != nil {
		return nil, err
	}
	delete(f.volumes, ref)
	return proto.CloneOf(ev), nil
}

func TestResolveSharedExternalVolumeRefs(t *testing.T) {
	ctx := context.Background()
	refA := resources.ExternalVolumeRef{Atespace: "ns-a", Name: "vol-a"}
	refOther := resources.ExternalVolumeRef{Atespace: "ns-b", Name: "vol-b"}
	readyVol := func(ref resources.ExternalVolumeRef) *ateapi.ExternalVolume {
		return &ateapi.ExternalVolume{
			Metadata: &ateapi.ResourceMetadata{Atespace: ref.Atespace, Name: ref.Name, Uid: "uid-" + ref.Name, Version: 1},
			Status: &ateapi.ExternalVolumeStatus{
				ManagementMode: ateapi.ExternalVolumeManagementMode_EXTERNAL_VOLUME_MANAGEMENT_MODE_MANAGED,
				State:          ateapi.ExternalVolumeState_EXTERNAL_VOLUME_STATE_READY,
				Csi:            &ateapi.CsiVolumeStatus{VolumeId: "csi-" + ref.Name, DriverName: "nfs.csi.k8s.io"},
			},
		}
	}

	fs := &fakeExternalVolumeStore{
		volumes: map[resources.ExternalVolumeRef]*ateapi.ExternalVolume{
			refA:     readyVol(refA),
			refOther: readyVol(refOther),
		},
		policies: map[resources.ExternalVolumeRef]*ateapi.ReferencePolicy{},
	}
	tmpl := &ateapi.ActorTemplate{
		Metadata: &ateapi.ResourceMetadata{Atespace: "ns-a", Name: "tmpl", Uid: "tmpl-uid"},
		Volumes: []*ateapi.Volume{{
			Name:     "data",
			External: &ateapi.ExternalVolumeSource{Volume: &ateapi.ExternalVolumeReference{}},
		}},
	}

	// Golden actor skips shared volume binding.
	golden := &ateapi.Actor{Metadata: &ateapi.ResourceMetadata{Atespace: "ns-a", Name: "tmpl-uid"}}
	vols, err := resolveSharedExternalVolumeRefs(ctx, fs, golden, tmpl)
	if err != nil || len(vols) != 0 {
		t.Fatalf("golden resolve = (%v, %v), want (nil, nil)", vols, err)
	}

	// Missing binding is InvalidArgument.
	actor := &ateapi.Actor{Metadata: &ateapi.ResourceMetadata{Atespace: "ns-a", Name: "a1"}}
	if _, err := resolveSharedExternalVolumeRefs(ctx, fs, actor, tmpl); apierror.Code(err) != codes.InvalidArgument {
		t.Fatalf("missing binding code = %v, want InvalidArgument", apierror.Code(err))
	}

	// Valid same-atespace binding succeeds.
	actor.ExternalVolumeBindings = []*ateapi.ActorExternalVolumeBinding{{
		Name:           "data",
		ExternalVolume: refA.ToObjectRef(),
	}}
	vols, err = resolveSharedExternalVolumeRefs(ctx, fs, actor, tmpl)
	if err != nil {
		t.Fatalf("same-atespace binding error = %v", err)
	}
	if len(vols) != 1 || !vols[0].GetShared() || vols[0].GetExternalVolume().GetName() != "vol-a" {
		t.Fatalf("got %v, want shared vol-a", vols)
	}

	// Cross-atespace binding without ReferencePolicy is rejected.
	actor.ExternalVolumeBindings = []*ateapi.ActorExternalVolumeBinding{{
		Name:           "data",
		ExternalVolume: refOther.ToObjectRef(),
	}}
	if _, err := resolveSharedExternalVolumeRefs(ctx, fs, actor, tmpl); apierror.Code(err) != codes.FailedPrecondition {
		t.Fatalf("cross-atespace without policy code = %v, want FailedPrecondition", apierror.Code(err))
	}

	// Adding ReferencePolicy allows cross-atespace binding.
	fs.policies[refOther] = &ateapi.ReferencePolicy{
		Atespaces: []*ateapi.ObjectRef{{Name: "ns-a"}},
	}
	vols, err = resolveSharedExternalVolumeRefs(ctx, fs, actor, tmpl)
	if err != nil || len(vols) != 1 || vols[0].GetExternalVolume().GetAtespace() != "ns-b" {
		t.Fatalf("cross-atespace with policy = (%v, %v), want ns-b/vol-b", vols, err)
	}
}

func TestClaimDeactivateReleaseSharedExternalVolumes(t *testing.T) {
	ctx := context.Background()
	ref := resources.ExternalVolumeRef{Atespace: "ns", Name: "vol-1"}
	actor1 := &ateapi.Actor{
		Metadata: &ateapi.ResourceMetadata{Atespace: "ns", Name: "a1", Uid: "uid-1"},
		Status: &ateapi.ActorStatus{
			ExternalVolumes: []*ateapi.ActorExternalVolume{{Name: "data", ExternalVolume: ref.ToObjectRef(), Shared: true}},
		},
	}
	actor2 := &ateapi.Actor{
		Metadata: &ateapi.ResourceMetadata{Atespace: "ns", Name: "a2", Uid: "uid-2"},
		Status: &ateapi.ActorStatus{
			ExternalVolumes: []*ateapi.ActorExternalVolume{{Name: "data", ExternalVolume: ref.ToObjectRef(), Shared: true}},
		},
	}

	fs := &fakeExternalVolumeStore{
		volumes: map[resources.ExternalVolumeRef]*ateapi.ExternalVolume{
			ref: {
				Metadata:   &ateapi.ResourceMetadata{Atespace: "ns", Name: "vol-1", Uid: "ev-uid", Version: 1},
				AccessMode: ateapi.ExternalVolumeAccessMode_EXTERNAL_VOLUME_ACCESS_MODE_READ_WRITE_ONCE,
				Status: &ateapi.ExternalVolumeStatus{
					ManagementMode: ateapi.ExternalVolumeManagementMode_EXTERNAL_VOLUME_MANAGEMENT_MODE_MANAGED,
					State:          ateapi.ExternalVolumeState_EXTERNAL_VOLUME_STATE_READY,
					Csi:            &ateapi.CsiVolumeStatus{VolumeId: "csi-1", DriverName: "nfs.csi.k8s.io"},
					Refs: []*ateapi.ExternalVolumeActorRef{
						{ActorUid: "uid-1", Actor: &ateapi.ObjectRef{Atespace: "ns", Name: "a1"}},
						{ActorUid: "uid-2", Actor: &ateapi.ObjectRef{Atespace: "ns", Name: "a2"}},
					},
				},
			},
		},
	}

	if err := claimSharedExternalVolumes(ctx, fs, actor1); err != nil {
		t.Fatalf("claim actor1: %v", err)
	}
	vAfterClaim := fs.volumes[ref].GetMetadata().GetVersion()
	if err := claimSharedExternalVolumes(ctx, fs, actor1); err != nil {
		t.Fatalf("idempotent claim actor1: %v", err)
	}
	if got := fs.volumes[ref].GetMetadata().GetVersion(); got != vAfterClaim {
		t.Fatalf("idempotent claim bumped version from %d to %d", vAfterClaim, got)
	}
	if err := claimSharedExternalVolumes(ctx, fs, actor2); apierror.Code(err) != codes.FailedPrecondition {
		t.Fatalf("claim actor2 while actor1 active = %v, want FailedPrecondition", err)
	}
	if err := deactivateSharedExternalVolumes(ctx, fs, actor1); err != nil {
		t.Fatalf("deactivate actor1: %v", err)
	}
	if err := claimSharedExternalVolumes(ctx, fs, actor2); err != nil {
		t.Fatalf("claim actor2 after actor1 deactivated: %v", err)
	}
	if err := releaseSharedExternalVolumes(ctx, fs, actor1); err != nil {
		t.Fatalf("release actor1: %v", err)
	}
	ev, _ := fs.GetExternalVolume(ctx, ref)
	if len(ev.GetStatus().GetRefs()) != 1 || ev.GetStatus().GetRefs()[0].GetActorUid() != "uid-2" {
		t.Fatalf("refs after releasing actor1 = %v, want only uid-2", ev.GetStatus().GetRefs())
	}
}
