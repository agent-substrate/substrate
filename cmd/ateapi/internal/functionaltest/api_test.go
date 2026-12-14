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
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/testing/protocmp"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/functionaltest/harness"
)

// A request carrying a field the server does not know fails with
// INVALID_ARGUMENT.
func TestRejectUnknownFields(t *testing.T) {
	t.Parallel()
	h := harness.New(t)
	req := &ateapi.CreateAtespaceRequest{Atespace: &ateapi.Atespace{
		Metadata: &ateapi.ResourceMetadata{Name: "team-a"},
	}}
	unknown := protowire.AppendTag(nil, 9999, protowire.VarintType)
	req.ProtoReflect().SetUnknown(protowire.AppendVarint(unknown, 42))

	_, err := h.Control.CreateAtespace(t.Context(), req)
	if status.Code(err) != codes.InvalidArgument {
		t.Errorf("CreateAtespace with an unknown field = %v, want InvalidArgument", err)
	}
	listed, err := h.Control.ListAtespaces(t.Context(), &ateapi.ListAtespacesRequest{})
	if err != nil {
		t.Fatalf("ListAtespaces: %v", err)
	}
	if diff := cmp.Diff(&ateapi.ListAtespacesResponse{}, listed, protocmp.Transform()); diff != "" {
		t.Errorf("atespaces after a refused create (-want +got):\n%s", diff)
	}
}

// Updating a running actor whose status.worker_assignment carries an unknown
// protobuf field (as returned by a newer ate-api replica during a rolling
// upgrade) succeeds, updates the worker selector, bumps the version, and keeps
// the server's status without storing unknown fields.
func TestRejectUnknownFields_UpdateActorStatus(t *testing.T) {
	t.Parallel()
	h := harness.New(t)
	as := h.CreateAtespace("team-a")
	pool := h.CreateWorkerPool("pool1", nil)
	h.AddWorker(pool, h.Node("a"))
	actor := h.RunningActor(as, h.NewTemplate(as, pool))
	ref := harness.ActorRef(actor)

	before := h.GetActor(ref)
	toUpdate := mutated(before, func(a *ateapi.Actor) {
		a.WorkerSelector = &ateapi.Selector{MatchLabels: map[string]string{"tier": "1"}}
		unknownStatus := protowire.AppendTag(nil, 9999, protowire.BytesType)
		unknownStatus = protowire.AppendString(unknownStatus, "activation-from-newer-server")
		a.Status.WorkerAssignment.ProtoReflect().SetUnknown(unknownStatus)
	})

	updated, err := h.Control.UpdateActor(t.Context(), &ateapi.UpdateActorRequest{Actor: toUpdate})
	if err != nil {
		t.Fatalf("UpdateActor with unknown status field: %v", err)
	}
	want := mutated(before, func(a *ateapi.Actor) {
		a.WorkerSelector = &ateapi.Selector{MatchLabels: map[string]string{"tier": "1"}}
	})
	if diff := cmp.Diff(want, updated, protocmp.Transform(), ignoreVersion, ignoreUpdateTime); diff != "" {
		t.Errorf("updated actor (-want +got):\n%s", diff)
	}
	if got, was := updated.GetMetadata().GetVersion(), before.GetMetadata().GetVersion(); got <= was {
		t.Errorf("updated actor has version %d, want higher than %d", got, was)
	}
	if diff := cmp.Diff(updated, h.GetActor(ref), protocmp.Transform()); diff != "" {
		t.Errorf("GetActor after update (-updated +got):\n%s", diff)
	}
}

// Updating a running actor with an unknown field on a user-controlled field
// (actor.worker_selector) still fails with INVALID_ARGUMENT naming
// actor.worker_selector even when actor.status also carries an unknown field,
// and leaves the actor unchanged.
func TestRejectUnknownFields_UpdateActorUserField(t *testing.T) {
	t.Parallel()
	h := harness.New(t)
	as := h.CreateAtespace("team-a")
	pool := h.CreateWorkerPool("pool1", nil)
	h.AddWorker(pool, h.Node("a"))
	actor := h.RunningActor(as, h.NewTemplate(as, pool))
	ref := harness.ActorRef(actor)

	before := h.GetActor(ref)
	toUpdate := mutated(before, func(a *ateapi.Actor) {
		sel := &ateapi.Selector{MatchLabels: map[string]string{"tier": "1"}}
		unknownSel := protowire.AppendTag(nil, 9999, protowire.VarintType)
		sel.ProtoReflect().SetUnknown(protowire.AppendVarint(unknownSel, 42))
		a.WorkerSelector = sel
		unknownStatus := protowire.AppendTag(nil, 9998, protowire.BytesType)
		a.Status.WorkerAssignment.ProtoReflect().SetUnknown(protowire.AppendString(unknownStatus, "activation-from-newer-server"))
	})

	_, err := h.Control.UpdateActor(t.Context(), &ateapi.UpdateActorRequest{Actor: toUpdate})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("UpdateActor with unknown worker_selector field = %v, want InvalidArgument", err)
	}
	const wantPrefix = "actor.worker_selector: Invalid value"
	if msg := status.Convert(err).Message(); !strings.HasPrefix(msg, wantPrefix) {
		t.Errorf("UpdateActor error = %q, want prefix %q", msg, wantPrefix)
	}
	if diff := cmp.Diff(before, h.GetActor(ref), protocmp.Transform()); diff != "" {
		t.Errorf("actor after refused update (-before +got):\n%s", diff)
	}
}
