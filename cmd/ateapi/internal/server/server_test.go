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

package server

import (
	"context"
	"errors"
	"strings"
	"testing"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/actorhook"
	"go.ate.dev/substrate/cmd/ateapi/internal/apiauthn"
	"go.ate.dev/substrate/internal/preview"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
)

func TestNew_RequiresPreviewGates(t *testing.T) {
	cfg := Config{
		Authn: apiauthn.ServerConfig{JWTProviders: []apiauthn.JWTProvider{{
			Name:   "test",
			Issuer: "https://issuer.test",
			Verify: func(context.Context, string) (string, error) {
				return "", errors.New("unused")
			},
		}}},
	}
	_, err := New(t.Context(), t.Context(), cfg)
	if err == nil || !strings.Contains(err.Error(), "PreviewGates") {
		t.Fatalf("New() error = %v, want error naming PreviewGates", err)
	}
}

func TestNewRequiresActorHooksPreviewGate(t *testing.T) {
	cfg := Config{
		Authn: apiauthn.ServerConfig{JWTProviders: []apiauthn.JWTProvider{{
			Name:   "test",
			Issuer: "https://issuer.test",
			Verify: func(context.Context, string) (string, error) {
				return "", errors.New("unused")
			},
		}}},
		PreviewGates: preview.NewForTest(t),
		ActorHooks:   &actorhook.Client{},
	}
	_, err := New(t.Context(), t.Context(), cfg)
	if err == nil || !strings.Contains(err.Error(), string(preview.GateAPIActorHooks)) {
		t.Fatalf("New() error = %v, want error naming %s", err, preview.GateAPIActorHooks)
	}
}

func TestSkipUnknownStatusField(t *testing.T) {
	fieldDesc := func(msg protoreflect.MessageDescriptor, name protoreflect.Name) protoreflect.FieldDescriptor {
		t.Helper()
		fd := msg.Fields().ByName(name)
		if fd == nil {
			t.Fatalf("%s has no field %q", msg.FullName(), name)
		}
		return fd
	}

	nonResourceFile, err := protodesc.NewFile(&descriptorpb.FileDescriptorProto{
		Name:    proto.String("non_resource.proto"),
		Package: proto.String("test"),
		Syntax:  proto.String("proto3"),
		MessageType: []*descriptorpb.DescriptorProto{{
			Name: proto.String("NonResource"),
			Field: []*descriptorpb.FieldDescriptorProto{{
				Name:     proto.String("status"),
				Number:   proto.Int32(1),
				Label:    descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
				Type:     descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum(),
				JsonName: proto.String("status"),
			}},
		}},
	}, nil)
	if err != nil {
		t.Fatalf("protodesc.NewFile: %v", err)
	}

	actorDesc := (&ateapi.Actor{}).ProtoReflect().Descriptor()
	updateReqDesc := (&ateapi.UpdateActorRequest{}).ProtoReflect().Descriptor()
	tagDesc := (&ateapi.Tag{}).ProtoReflect().Descriptor()
	workerDesc := (&ateapi.Worker{}).ProtoReflect().Descriptor()
	nonResourceDesc := nonResourceFile.Messages().ByName("NonResource")

	tests := []struct {
		name   string
		method string
		fd     protoreflect.FieldDescriptor
		want   bool
	}{
		{
			name:   "UpdateActor skips actor.status",
			method: ateapi.Control_UpdateActor_FullMethodName,
			fd:     fieldDesc(actorDesc, "status"),
			want:   true,
		},
		{
			name:   "UpdateActor does not skip actor.metadata",
			method: ateapi.Control_UpdateActor_FullMethodName,
			fd:     fieldDesc(actorDesc, "metadata"),
			want:   false,
		},
		{
			name:   "UpdateActor does not skip user-controlled actor.worker_selector",
			method: ateapi.Control_UpdateActor_FullMethodName,
			fd:     fieldDesc(actorDesc, "worker_selector"),
			want:   false,
		},
		{
			name:   "UpdateActor does not skip request.actor",
			method: ateapi.Control_UpdateActor_FullMethodName,
			fd:     fieldDesc(updateReqDesc, "actor"),
			want:   false,
		},
		{
			name:   "UpdateActor does not skip status on a non-resource message",
			method: ateapi.Control_UpdateActor_FullMethodName,
			fd:     fieldDesc(nonResourceDesc, "status"),
			want:   false,
		},
		{
			name:   "UpdateTag skips tag.status",
			method: ateapi.Control_UpdateTag_FullMethodName,
			fd:     fieldDesc(tagDesc, "status"),
			want:   true,
		},
		{
			name:   "UpdateWorker skips worker.status",
			method: ateapi.Control_UpdateWorker_FullMethodName,
			fd:     fieldDesc(workerDesc, "status"),
			want:   true,
		},
		{
			name:   "CreateActor does not skip actor.status",
			method: ateapi.Control_CreateActor_FullMethodName,
			fd:     fieldDesc(actorDesc, "status"),
			want:   false,
		},
		{
			name:   "WorkerService Update method does not skip worker.status",
			method: "/" + ateapi.WorkerService_ServiceDesc.ServiceName + "/UpdateWorker",
			fd:     fieldDesc(workerDesc, "status"),
			want:   false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := skipUnknownStatusField(tt.method, tt.fd); got != tt.want {
				t.Errorf("skipUnknownStatusField(%q, %s) = %v, want %v", tt.method, tt.fd.FullName(), got, tt.want)
			}
		})
	}
}
