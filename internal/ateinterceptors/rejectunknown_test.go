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

package ateinterceptors

import (
	"context"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/structpb"
	"k8s.io/apimachinery/pkg/util/validation/field"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/apierror"
)

// unknownField encodes a varint field that no descriptor in this binary
// declares, standing in for a field added by a newer client.
func unknownField(num protowire.Number) []byte {
	b := protowire.AppendTag(nil, num, protowire.VarintType)
	return protowire.AppendVarint(b, 42)
}

// withUnknown attaches an unknown field to m and returns m, so cases below read
// as a single expression.
func withUnknown[M proto.Message](m M, num protowire.Number) M {
	m.ProtoReflect().SetUnknown(unknownField(num))
	return m
}

func TestFindUnknownFields(t *testing.T) {
	skipStatus := func(fd protoreflect.FieldDescriptor) bool {
		return fd.Name() == "status"
	}

	tests := []struct {
		name string
		in   func() proto.Message
		skip func(protoreflect.FieldDescriptor) bool
		want field.ErrorList
	}{
		{
			name: "no unknown fields",
			in: func() proto.Message {
				return &ateapi.CreateActorRequest{
					Actor: &ateapi.Actor{
						Metadata:       &ateapi.ResourceMetadata{Atespace: "team-a", Name: "actor-1"},
						ActorTemplate:  &ateapi.ObjectRef{Atespace: "team-a", Name: "tmpl1"},
						WorkerSelector: &ateapi.Selector{MatchLabels: map[string]string{"tier": "paid"}},
					},
				}
			},
			want: nil,
		},
		{
			name: "nil message",
			in: func() proto.Message {
				return (*ateapi.CreateActorRequest)(nil)
			},
			want: nil,
		},
		{
			name: "unknown field on the request itself",
			in: func() proto.Message {
				return withUnknown(&ateapi.CreateActorRequest{}, 9999)
			},
			want: field.ErrorList{field.Invalid(field.NewPath("request"), field.OmitValueType{}, "")},
		},
		{
			name: "unknown field on a nested message",
			in: func() proto.Message {
				return &ateapi.CreateActorRequest{
					Actor: &ateapi.Actor{
						Metadata: withUnknown(&ateapi.ResourceMetadata{Name: "actor-1"}, 9999),
					},
				}
			},
			want: field.ErrorList{field.Invalid(field.NewPath("actor", "metadata"), field.OmitValueType{}, "")},
		},
		{
			name: "unknown fields on several messages",
			in: func() proto.Message {
				return withUnknown(&ateapi.CreateActorRequest{
					Actor: &ateapi.Actor{
						Metadata:       withUnknown(&ateapi.ResourceMetadata{Name: "actor-1"}, 9998),
						WorkerSelector: withUnknown(&ateapi.Selector{MatchLabels: map[string]string{"tier": "paid"}}, 9997),
					},
				}, 9999)
			},
			want: field.ErrorList{
				field.Invalid(field.NewPath("request"), field.OmitValueType{}, ""),
				field.Invalid(field.NewPath("actor", "metadata"), field.OmitValueType{}, ""),
				field.Invalid(field.NewPath("actor", "worker_selector"), field.OmitValueType{}, ""),
			},
		},
		{
			name: "several unknown fields on one message collapse to a single error",
			in: func() proto.Message {
				m := &ateapi.Actor{ActorTemplate: &ateapi.ObjectRef{Name: "tmpl1"}}
				m.ProtoReflect().SetUnknown(append(unknownField(9998), unknownField(9999)...))
				return m
			},
			want: field.ErrorList{field.Invalid(field.NewPath("request"), field.OmitValueType{}, "")},
		},
		{
			name: "unknown field inside a repeated message element",
			in: func() proto.Message {
				return &ateapi.ListActorsResponse{
					Actors: []*ateapi.Actor{
						{ActorTemplate: &ateapi.ObjectRef{Name: "tmpl1"}},
						withUnknown(&ateapi.Actor{ActorTemplate: &ateapi.ObjectRef{Name: "tmpl2"}}, 9999),
					},
				}
			},
			want: field.ErrorList{field.Invalid(field.NewPath("actors").Index(1), field.OmitValueType{}, "")},
		},
		{
			name: "unknown field inside a map value message",
			in: func() proto.Message {
				return &structpb.Struct{
					Fields: map[string]*structpb.Value{
						"amd64": withUnknown(&structpb.Value{}, 9999),
					},
				}
			},
			want: field.ErrorList{field.Invalid(field.NewPath("fields").Key("amd64"), field.OmitValueType{}, "")},
		},
		{
			name: "scalar map values cannot carry unknown fields",
			in: func() proto.Message {
				return &ateapi.Selector{MatchLabels: map[string]string{"tier": "paid", "region": "us"}}
			},
			want: nil,
		},
		{
			name: "skipped field and its nested messages are ignored",
			in: func() proto.Message {
				return &ateapi.UpdateActorRequest{
					Actor: &ateapi.Actor{
						Status: withUnknown(&ateapi.ActorStatus{
							WorkerAssignment: withUnknown(&ateapi.WorkerAssignment{}, 9998),
							Snapshots:        []*ateapi.Snapshot{withUnknown(&ateapi.Snapshot{}, 9997)},
						}, 9999),
					},
				}
			},
			skip: skipStatus,
			want: nil,
		},
		{
			name: "skipping one field still reports unknown fields on parent and siblings",
			in: func() proto.Message {
				return &ateapi.UpdateActorRequest{
					Actor: withUnknown(&ateapi.Actor{
						WorkerSelector: withUnknown(&ateapi.Selector{MatchLabels: map[string]string{"tier": "paid"}}, 9997),
						Status: &ateapi.ActorStatus{
							WorkerAssignment: withUnknown(&ateapi.WorkerAssignment{}, 9998),
						},
					}, 9999),
				}
			},
			skip: skipStatus,
			want: field.ErrorList{
				field.Invalid(field.NewPath("actor"), field.OmitValueType{}, ""),
				field.Invalid(field.NewPath("actor", "worker_selector"), field.OmitValueType{}, ""),
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := findUnknownFields(tt.in(), tt.skip)
			field.ErrorMatcher{}.ByType().ByField().ByOrigin().Test(t, tt.want, got)
		})
	}
}

func TestNewRejectUnknownFieldsUnaryInterceptor(t *testing.T) {
	info := &grpc.UnaryServerInfo{FullMethod: "/test/Method"}
	handler := func(ctx context.Context, req any) (any, error) {
		return "handled", nil
	}
	strict := NewRejectUnknownFieldsUnaryInterceptor(nil)

	t.Run("clean request reaches the handler", func(t *testing.T) {
		resp, err := strict(context.Background(),
			&ateapi.CreateActorRequest{Actor: &ateapi.Actor{ActorTemplate: &ateapi.ObjectRef{Name: "tmpl1"}}}, info, handler)
		if err != nil {
			t.Fatalf("interceptor error = %v, want nil", err)
		}
		if resp != "handled" {
			t.Errorf("resp = %v, want %q", resp, "handled")
		}
	})

	t.Run("unknown field is rejected before the handler", func(t *testing.T) {
		called := false
		_, err := strict(context.Background(),
			withUnknown(&ateapi.CreateActorRequest{}, 9999), info,
			func(ctx context.Context, req any) (any, error) {
				called = true
				return nil, nil
			})
		if got, want := apierror.Code(err), codes.InvalidArgument; got != want {
			t.Fatalf("status code = %v, want %v (error: %v)", got, want, err)
		}
		if got, want := err.Error(), "request: Invalid value: unknown field with protobuf tag 9999"; got != want {
			t.Errorf("error message = %q, want %q", got, want)
		}
		if called {
			t.Error("handler was called despite the rejection")
		}
	})

	t.Run("skipped field reaches the handler", func(t *testing.T) {
		skipping := NewRejectUnknownFieldsUnaryInterceptor(func(fullMethod string, fd protoreflect.FieldDescriptor) bool {
			return fullMethod == "/test/Update" && fd.Name() == "status"
		})
		req := &ateapi.UpdateActorRequest{
			Actor: &ateapi.Actor{
				Status: &ateapi.ActorStatus{
					WorkerAssignment: withUnknown(&ateapi.WorkerAssignment{}, 9999),
				},
			},
		}
		resp, err := skipping(context.Background(), req, &grpc.UnaryServerInfo{FullMethod: "/test/Update"}, handler)
		if err != nil {
			t.Fatalf("interceptor error = %v, want nil", err)
		}
		if resp != "handled" {
			t.Errorf("resp = %v, want %q", resp, "handled")
		}
		if _, err := skipping(context.Background(), req, info, handler); apierror.Code(err) != codes.InvalidArgument {
			t.Errorf("non-matching method error = %v, want InvalidArgument", err)
		}
	})

	t.Run("non-proto request passes through", func(t *testing.T) {
		resp, err := strict(context.Background(), "not a proto", info, handler)
		if err != nil {
			t.Fatalf("interceptor error = %v, want nil", err)
		}
		if resp != "handled" {
			t.Errorf("resp = %v, want %q", resp, "handled")
		}
	})
}
