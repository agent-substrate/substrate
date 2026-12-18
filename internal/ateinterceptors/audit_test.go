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
	"encoding/json"
	"strings"
	"testing"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/principal"
	"google.golang.org/grpc"
)

// resolveResourceOf returns the OpenFGA object ID of the resource the request
// names, using a single lookup that stands in for the authorization registry.
func resolveResourceOf(fullMethod string, req any) string {
	switch r := req.(type) {
	case *ateapi.GetActorRequest:
		return "actor:" + r.GetActor().GetAtespace() + "/" + r.GetActor().GetName()
	case *ateapi.ListActorsRequest:
		if r.GetAtespace() == "" {
			return "global:root"
		}
		return "atespace:" + r.GetAtespace()
	}
	return ""
}

// auditLog decodes the JSON audit line written for the call.
func auditLog(t *testing.T, log string) map[string]any {
	t.Helper()
	var line map[string]any
	if err := json.Unmarshal([]byte(firstLine(t, log)), &line); err != nil {
		t.Fatalf("decoding audit line %q: %v", log, err)
	}
	return line
}

// firstLine returns the first non-empty line of log, the audit record.
func firstLine(t *testing.T, log string) string {
	t.Helper()
	for _, l := range strings.Split(log, "\n") {
		if l = strings.TrimSpace(l); l != "" {
			return l
		}
	}
	t.Fatalf("no log line: %q", log)
	return ""
}

func TestRPCAuditLogsDeniedCall(t *testing.T) {
	log := captureDefaultLog(t)

	// The inner handler rejects the call before any auth, as apiauthn would;
	// RPCAudit runs outside it and must still log the denial.
	_, err := RPCAudit(resolveResourceOf)(context.Background(), &ateapi.GetActorRequest{Actor: &ateapi.ObjectRef{Atespace: "team-a", Name: "runner"}}, &grpc.UnaryServerInfo{FullMethod: "/substrate.ateapi.v1.Control/GetActor"}, func(ctx context.Context, req interface{}) (interface{}, error) {
		return nil, apierror.Unauthenticated("no token")
	})
	if err == nil {
		t.Fatal("expected the call to be rejected")
	}

	line := auditLog(t, log.String())
	if got := line["decision"]; got != "denied" {
		t.Errorf("decision = %v, want denied", got)
	}
	if got := line["err"]; !strings.Contains(got.(string), "no token") {
		t.Errorf("err = %v, want the rejection to be recorded", got)
	}
	if got := line["resource"]; got != "actor:team-a/runner" {
		t.Errorf("resource = %v, want actor:team-a/runner", got)
	}
	if got := line["principal_id"]; got != "" {
		t.Errorf("principal_id = %v, want empty for a rejected call", got)
	}
}

func TestRPCAuditLogsAllowedCall(t *testing.T) {
	log := captureDefaultLog(t)
	ctx := principal.InjectContext(context.Background(), principal.PrincipalInfo{
		ID:     "system:serviceaccount:ate-system:ate-client",
		Kind:   principal.KindJWT,
		Issuer: "https://issuer.example",
	})

	_, err := RPCAudit(resolveResourceOf)(ctx, &ateapi.ListActorsRequest{Atespace: "team-a"}, &grpc.UnaryServerInfo{FullMethod: "/substrate.ateapi.v1.Control/ListActors"}, func(ctx context.Context, req interface{}) (interface{}, error) {
		return &ateapi.ListActorsResponse{}, nil
	})
	if err != nil {
		t.Fatalf("RPCAudit: %v", err)
	}

	line := auditLog(t, log.String())
	if got := line["decision"]; got != "allowed" {
		t.Errorf("decision = %v, want allowed", got)
	}
	if got := line["resource"]; got != "atespace:team-a" {
		t.Errorf("resource = %v, want atespace:team-a", got)
	}
	if got := line["principal_id"]; got != "system:serviceaccount:ate-system:ate-client" {
		t.Errorf("principal_id = %v", got)
	}
	if got := line["principal_kind"]; got != "jwt" {
		t.Errorf("principal_kind = %v, want jwt", got)
	}
	if got := line["principal_issuer"]; got != "https://issuer.example" {
		t.Errorf("principal_issuer = %v", got)
	}
}

// auditStream stands in for grpc.ServerStream, carrying the context the outer
// authentication interceptor replaced with the one holding the principal.
type auditStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s auditStream) Context() context.Context { return s.ctx }

func TestRPCAuditStreamLogsAllowedAndDenied(t *testing.T) {
	tests := []struct {
		name       string
		handlerErr error
		ctx        context.Context
		want       string
	}{
		{
			name: "allowed",
			ctx:  principal.InjectContext(context.Background(), principal.PrincipalInfo{ID: "spiffe://ate.dev/ns/default/sa/router", Kind: principal.KindMTLS}),
			want: "allowed",
		},
		{
			// When authentication fails the stream's context is still a valid
			// one, it just carries no principal.
			name:       "denied",
			ctx:        context.Background(),
			handlerErr: apierror.Unauthenticated("no token"),
			want:       "denied",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			log := captureDefaultLog(t)
			err := RPCAuditStream(resolveResourceOf)(nil, auditStream{ctx: tt.ctx}, &grpc.StreamServerInfo{FullMethod: "/grpc.reflection.v1.ServerReflection/ServerReflectionInfo"}, func(any, grpc.ServerStream) error {
				return tt.handlerErr
			})
			if tt.handlerErr != nil && err == nil {
				t.Fatal("expected the stream to be rejected")
			}
			line := auditLog(t, log.String())
			if got := line["decision"]; got != tt.want {
				t.Errorf("decision = %v, want %v", got, tt.want)
			}
		})
	}
}
