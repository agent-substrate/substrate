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

package cmd

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/spf13/cobra"
	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/kubectl-ate/internal/printer"
	"go.ate.dev/substrate/internal/resources"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/testing/protocmp"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestEgressPolicyFromManifest(t *testing.T) {
	t.Parallel()

	fullMetadata := &ateapi.ResourceMetadata{Atespace: "team-a", Name: "default"}
	httpRules := []*ateapi.EgressRule{{Http: &ateapi.HttpRule{Hostnames: []string{"api.example.com"}}}}
	tlsRules := []*ateapi.EgressRule{{TlsPassthrough: &ateapi.TlsPassthroughRule{Hostnames: []string{"*.example.com"}, Ports: &ateapi.Ports{Numbers: []int32{443}}}}}
	anyRules := []*ateapi.EgressRule{{Http: &ateapi.HttpRule{Hostnames: []string{"*"}}}}

	tests := []struct {
		name     string
		manifest string
		want     *ateapi.EgressPolicy
		wantErr  bool
		// wantErrContains is checked only for errors this package produces.
		wantErrContains string
	}{
		{
			name: "camel case http",
			manifest: `metadata:
  atespace: team-a
  name: default
rules:
- http:
    hostnames:
    - api.example.com
`,
			want: &ateapi.EgressPolicy{Metadata: fullMetadata, Rules: httpRules},
		},
		{
			name: "snake case tls_passthrough",
			manifest: `metadata: {atespace: team-a, name: default}
rules:
- tls_passthrough: {hostnames: ["*.example.com"], ports: {numbers: [443]}}
`,
			want: &ateapi.EgressPolicy{Metadata: fullMetadata, Rules: tlsRules},
		},
		{
			name: "star pattern",
			manifest: `metadata: {atespace: team-a, name: default}
rules:
- http: {hostnames: ["*"]}
`,
			want: &ateapi.EgressPolicy{Metadata: fullMetadata, Rules: anyRules},
		},
		{
			name: "metadata omitted is left nil",
			manifest: `rules:
- http: {hostnames: [api.example.com]}
`,
			want: &ateapi.EgressPolicy{Rules: httpRules},
		},
		{
			name: "uid version and timestamps preserved",
			manifest: `metadata:
  atespace: team-a
  name: default
  uid: 3f2b1c0e-8d5a-4b6e-9c1d-2a7e4f6b8c0d
  version: "2"
  createTime: "2026-01-01T11:55:00Z"
rules:
- http: {hostnames: [api.example.com]}
`,
			want: &ateapi.EgressPolicy{
				Metadata: &ateapi.ResourceMetadata{
					Atespace:   "team-a",
					Name:       "default",
					Uid:        "3f2b1c0e-8d5a-4b6e-9c1d-2a7e4f6b8c0d",
					Version:    2,
					CreateTime: timestamppb.New(time.Date(2026, 1, 1, 11, 55, 0, 0, time.UTC)),
				},
				Rules: httpRules,
			},
		},
		{
			name:     "json input",
			manifest: `{"metadata": {"atespace": "team-a", "name": "default"}, "rules": [{"tls_passthrough": {"hostnames": ["*.example.com"], "ports": {"numbers": [443]}}}]}`,
			want:     &ateapi.EgressPolicy{Metadata: fullMetadata, Rules: tlsRules},
		},
		{name: "empty", manifest: "", wantErr: true, wantErrContains: "manifest is empty"},
		{name: "unknown field", manifest: "rulez: []", wantErr: true, wantErrContains: "invalid EgressPolicy"},
		{name: "rules not a list", manifest: "rules: {http: {}}", wantErr: true},
		{
			name: "crd shape",
			manifest: `apiVersion: ate.dev/v1
kind: EgressPolicy
metadata: {name: default}
`,
			wantErr: true,
		},
		{name: "not yaml", manifest: "\t{", wantErr: true, wantErrContains: "invalid YAML"},
		{
			name: "leading document separator",
			manifest: `---
rules:
- http: {hostnames: ["*"]}
`,
			want: &ateapi.EgressPolicy{Rules: anyRules},
		},
		{
			name: "document end marker",
			manifest: `rules:
- http: {hostnames: ["*"]}
...
`,
			want: &ateapi.EgressPolicy{Rules: anyRules},
		},
		{
			name: "trailing document separator",
			manifest: `rules:
- http: {hostnames: ["*"]}
---
`,
			wantErr:         true,
			wantErrContains: "manifest holds more than one document",
		},
		{
			name: "empty second document",
			manifest: `rules:
- http: {hostnames: ["*"]}
---
# nothing here
`,
			wantErr:         true,
			wantErrContains: "manifest holds more than one document",
		},
		{
			name: "empty first document",
			manifest: `---
# nothing
---
rules:
- http: {hostnames: ["*"]}
`,
			wantErr:         true,
			wantErrContains: "manifest holds more than one document",
		},
		{
			name: "two leading separators",
			manifest: `---
---
rules:
- http: {hostnames: ["*"]}
`,
			wantErr:         true,
			wantErrContains: "manifest holds more than one document",
		},
		{
			name: "document end marker then separator",
			manifest: `rules:
- http: {hostnames: ["*"]}
...
---
`,
			wantErr:         true,
			wantErrContains: "manifest holds more than one document",
		},
		{
			name: "two egress policies separated by ---",
			manifest: `metadata:
  atespace: team-a
  name: default
rules:
- http:
    hostnames:
    - api.example.com
---
metadata:
  atespace: team-b
  name: default
rules:
- tls_passthrough:
    hostnames:
    - "*.example.com"
    ports:
      numbers:
      - 443
`,
			wantErr:         true,
			wantErrContains: "manifest holds more than one document",
		},
		{
			name: "three egress policies separated by ---",
			manifest: `metadata: {atespace: team-a, name: default}
rules:
- http: {hostnames: [api.example.com]}
---
metadata: {atespace: team-b, name: default}
rules:
- tls_passthrough: {hostnames: ["*.example.com"], ports: {numbers: [443]}}
---
metadata: {atespace: team-c, name: default}
rules:
- http: {hostnames: ["*"]}
`,
			wantErr:         true,
			wantErrContains: "manifest holds more than one document",
		},
		{
			name: "two policies with an empty document between",
			manifest: `metadata: {atespace: team-a, name: default}
rules:
- http: {hostnames: [api.example.com]}
---
# just a comment
---
metadata: {atespace: team-b, name: default}
rules:
- tls_passthrough: {hostnames: ["*.example.com"], ports: {numbers: [443]}}
`,
			wantErr:         true,
			wantErrContains: "manifest holds more than one document",
		},
		{
			name: `two json documents separated by ---`,
			manifest: `{"metadata": {"atespace": "team-a", "name": "default"}, "rules": [{"http": {"hostnames": ["*"]}}]}
---
{"metadata": {"atespace": "team-b", "name": "default"}, "rules": [{"http": {"hostnames": ["*"]}}]}
`,
			wantErr:         true,
			wantErrContains: "manifest holds more than one document",
		},
		{name: "only a separator", manifest: "---\n", wantErr: true, wantErrContains: "manifest is empty"},
		{name: "comment only", manifest: "# nothing\n", wantErr: true, wantErrContains: "manifest is empty"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			got, err := egressPolicyFromManifest([]byte(test.manifest))
			if (err != nil) != test.wantErr {
				t.Fatalf("egressPolicyFromManifest() error = %v, wantErr %t", err, test.wantErr)
			}
			if test.wantErr {
				if test.wantErrContains != "" && !strings.Contains(err.Error(), test.wantErrContains) {
					t.Fatalf("egressPolicyFromManifest() error = %v, want it to contain %q", err, test.wantErrContains)
				}
				return
			}
			if diff := cmp.Diff(test.want, got, protocmp.Transform()); diff != "" {
				t.Errorf("policy mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestOverrideEgressPolicyMetadata(t *testing.T) {
	t.Parallel()

	rules := []*ateapi.EgressRule{{Http: &ateapi.HttpRule{Hostnames: []string{"*"}}}}
	filled := &ateapi.EgressPolicy{Metadata: &ateapi.ResourceMetadata{Atespace: "team-a", Name: "default"}, Rules: rules}
	pinned := &ateapi.ResourceMetadata{Atespace: "team-a", Name: "default", Uid: "3f2b1c0e-8d5a-4b6e-9c1d-2a7e4f6b8c0d", Version: 2}

	tests := []struct {
		name            string
		policy          *ateapi.EgressPolicy
		want            *ateapi.EgressPolicy
		wantErrContains string
	}{
		{
			name:   "metadata omitted is filled",
			policy: &ateapi.EgressPolicy{Rules: rules},
			want:   filled,
		},
		{
			name:   "empty metadata object is filled",
			policy: &ateapi.EgressPolicy{Metadata: &ateapi.ResourceMetadata{}, Rules: rules},
			want:   filled,
		},
		{
			name:   "name omitted is filled",
			policy: &ateapi.EgressPolicy{Metadata: &ateapi.ResourceMetadata{Atespace: "team-a"}, Rules: rules},
			want:   filled,
		},
		{
			name:   "atespace omitted is filled",
			policy: &ateapi.EgressPolicy{Metadata: &ateapi.ResourceMetadata{Name: "default"}, Rules: rules},
			want:   filled,
		},
		{
			name:   "matching metadata is kept",
			policy: &ateapi.EgressPolicy{Metadata: proto.Clone(pinned).(*ateapi.ResourceMetadata), Rules: rules},
			want:   &ateapi.EgressPolicy{Metadata: pinned, Rules: rules},
		},
		{
			name:            "atespace mismatch",
			policy:          &ateapi.EgressPolicy{Metadata: &ateapi.ResourceMetadata{Atespace: "dev"}, Rules: rules},
			wantErrContains: `metadata.atespace "dev" does not match --atespace "team-a"`,
		},
		{
			name:            "name mismatch",
			policy:          &ateapi.EgressPolicy{Metadata: &ateapi.ResourceMetadata{Name: "other"}, Rules: rules},
			wantErrContains: `metadata.name "other" must be "default"`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			err := overrideEgressPolicyMetadata(test.policy, "team-a")
			if test.wantErrContains != "" {
				if err == nil || !strings.Contains(err.Error(), test.wantErrContains) {
					t.Fatalf("overrideEgressPolicyMetadata() error = %v, want it to contain %q", err, test.wantErrContains)
				}
				return
			}
			if err != nil {
				t.Fatalf("overrideEgressPolicyMetadata() error = %v, want nil", err)
			}
			if diff := cmp.Diff(test.want, test.policy, protocmp.Transform()); diff != "" {
				t.Errorf("policy mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

// A printed policy must decode back unchanged, so `get -o yaml` output can be
// fed to `create -f` as is.
func TestEgressPolicyManifest_RoundTrip(t *testing.T) {
	t.Parallel()

	policy := &ateapi.EgressPolicy{
		Metadata: &ateapi.ResourceMetadata{
			Atespace:   "team-a",
			Name:       "default",
			Uid:        "3f2b1c0e-8d5a-4b6e-9c1d-2a7e4f6b8c0d",
			Version:    2,
			CreateTime: timestamppb.New(time.Date(2026, 1, 1, 11, 55, 0, 0, time.UTC)),
			UpdateTime: timestamppb.New(time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)),
		},
		Rules: []*ateapi.EgressRule{
			{Http: &ateapi.HttpRule{Hostnames: []string{"*.example.com"}, Ports: &ateapi.Ports{Numbers: []int32{80, 8080}}}},
			{Https: &ateapi.HttpsRule{Hostnames: []string{"api.example.com"}, Effects: &ateapi.HttpRuleEffects{
				ReplaceHeaders: []*ateapi.CredentialHeader{{Header: "authorization", Prefix: "Bearer ", CredentialUri: "ate-secret://k8s/default/token"}},
			}}},
			{TlsPassthrough: &ateapi.TlsPassthroughRule{Hostnames: []string{"*"}, Ports: &ateapi.Ports{All: &ateapi.AllPorts{}}}},
		},
	}

	for _, format := range []string{"yaml", "json"} {
		t.Run(format, func(t *testing.T) {
			t.Parallel()
			var buf bytes.Buffer
			if err := printer.PrintEgressPolicyTo(&buf, "c1", policy, format); err != nil {
				t.Fatalf("PrintEgressPolicyTo(%s) error = %v", format, err)
			}
			got, err := egressPolicyFromManifest(buf.Bytes())
			if err != nil {
				t.Fatalf("egressPolicyFromManifest(%q) error = %v", buf.String(), err)
			}
			if diff := cmp.Diff(policy, got, protocmp.Transform()); diff != "" {
				t.Errorf("round trip mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestEgressPolicyCommandArgs(t *testing.T) {
	resetFlagsRecursive(rootCmd)
	t.Cleanup(func() { resetFlagsRecursive(rootCmd) })
	for _, c := range []*cobra.Command{getEgressPolicyCmd, createEgressPolicyCmd, updateEgressPolicyCmd, applyEgressPolicyCmd, deleteEgressPolicyCmd} {
		_ = c.Flags().Set("atespace", "team-a")
		if c.Flags().Lookup("filename") != nil {
			_ = c.Flags().Set("filename", "policy.yaml")
		}
	}

	runCommandArgsTests(t, []commandArgsTest{
		{name: "get", command: getEgressPolicyCmd, args: []string{"c1"}},
		{name: "get requires actor", command: getEgressPolicyCmd, wantErr: true},
		{name: "get rejects multiple", command: getEgressPolicyCmd, args: []string{"c1", "c2"}, wantErr: true},
		{name: "create", command: createEgressPolicyCmd, args: []string{"c1"}},
		{name: "create requires actor", command: createEgressPolicyCmd, wantErr: true},
		{name: "create rejects multiple", command: createEgressPolicyCmd, args: []string{"c1", "c2"}, wantErr: true},
		{name: "update", command: updateEgressPolicyCmd, args: []string{"c1"}},
		{name: "update requires actor", command: updateEgressPolicyCmd, wantErr: true},
		{name: "update rejects multiple", command: updateEgressPolicyCmd, args: []string{"c1", "c2"}, wantErr: true},
		{name: "apply", command: applyEgressPolicyCmd, args: []string{"c1"}},
		{name: "apply requires actor", command: applyEgressPolicyCmd, wantErr: true},
		{name: "apply rejects multiple", command: applyEgressPolicyCmd, args: []string{"c1", "c2"}, wantErr: true},
		{name: "delete", command: deleteEgressPolicyCmd, args: []string{"c1"}},
		{name: "delete requires actor", command: deleteEgressPolicyCmd, wantErr: true},
		{name: "delete rejects multiple", command: deleteEgressPolicyCmd, args: []string{"c1", "c2"}, wantErr: true},
	})
}

// fakeActorReader records the actor read an egress policy runner makes after a
// NotFound, and answers with a configured error. actorReq stays nil unless the
// runner reads the actor.
type fakeActorReader struct {
	actorReq *ateapi.GetActorRequest
	actorErr error
}

func (f *fakeActorReader) GetActor(ctx context.Context, req *ateapi.GetActorRequest, opts ...grpc.CallOption) (*ateapi.Actor, error) {
	f.actorReq = req
	if f.actorErr != nil {
		return nil, f.actorErr
	}
	return &ateapi.Actor{}, nil
}

func TestRequireActor(t *testing.T) {
	t.Parallel()

	actor := &ateapi.ObjectRef{Atespace: "team-a", Name: "c1"}
	tests := []struct {
		name     string
		actorErr error
		wantErr  string
	}{
		{name: "actor exists"},
		{
			name:     "missing actor",
			actorErr: status.Error(codes.NotFound, "Actor team-a/c1 not found"),
			wantErr:  `actor "c1" in atespace "team-a" not found`,
		},
		{
			name:     "lookup error wraps",
			actorErr: status.Error(codes.PermissionDenied, "denied"),
			wantErr:  `failed to get actor "c1" in atespace "team-a": rpc error: code = PermissionDenied desc = denied`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			getter := &fakeActorReader{actorErr: test.actorErr}
			err := requireActor(context.Background(), getter, actor)
			gotErr := ""
			if err != nil {
				gotErr = err.Error()
			}
			if gotErr != test.wantErr {
				t.Errorf("requireActor() error = %q, want %q", gotErr, test.wantErr)
			}
			if diff := cmp.Diff(&ateapi.GetActorRequest{Actor: actor}, getter.actorReq, protocmp.Transform()); diff != "" {
				t.Errorf("actor request mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

// fakeEgressPolicyGetter records the requests it received and answers with a
// configured policy or error.
type fakeEgressPolicyGetter struct {
	fakeActorReader
	req    *ateapi.GetActorEgressPolicyRequest
	policy *ateapi.EgressPolicy
	err    error
}

func (f *fakeEgressPolicyGetter) GetActorEgressPolicy(ctx context.Context, req *ateapi.GetActorEgressPolicyRequest, opts ...grpc.CallOption) (*ateapi.EgressPolicy, error) {
	f.req = req
	if f.err != nil {
		return nil, f.err
	}
	return f.policy, nil
}

func TestGetEgressPolicyRunner_Run(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	pinTime(t, now)

	actor := &ateapi.ObjectRef{Atespace: "team-a", Name: "c1"}
	policy := &ateapi.EgressPolicy{
		Metadata: &ateapi.ResourceMetadata{
			Atespace:   "team-a",
			Name:       "default",
			Uid:        "3f2b1c0e-8d5a-4b6e-9c1d-2a7e4f6b8c0d",
			Version:    1,
			CreateTime: timestamppb.New(now.Add(-5 * time.Minute)), // table row prints AGE 5m
		},
		Rules: []*ateapi.EgressRule{{Http: &ateapi.HttpRule{Hostnames: []string{"api.example.com"}}}},
	}

	tests := []struct {
		name         string
		outputFmt    string
		getter       *fakeEgressPolicyGetter
		wantReq      *ateapi.GetActorEgressPolicyRequest
		wantActorReq *ateapi.GetActorRequest
		wantOut      string
		wantErrOut   string
		wantErr      string
	}{
		{
			name:      "table by default",
			outputFmt: "table",
			getter:    &fakeEgressPolicyGetter{policy: policy},
			wantReq:   &ateapi.GetActorEgressPolicyRequest{Actor: actor, Name: resources.SingletonName},
			wantOut: `ATESPACE   ACTOR   RULES   VERSION   AGE
team-a     c1      1       1         5m
`,
		},
		{
			name:      "yaml",
			outputFmt: "yaml",
			getter:    &fakeEgressPolicyGetter{policy: policy},
			wantReq:   &ateapi.GetActorEgressPolicyRequest{Actor: actor, Name: resources.SingletonName},
			wantOut: `metadata:
  atespace: team-a
  createTime: "2026-01-01T11:55:00Z"
  name: default
  uid: 3f2b1c0e-8d5a-4b6e-9c1d-2a7e4f6b8c0d
  version: "1"
rules:
- http:
    hostnames:
    - api.example.com
`,
		},
		{
			name:         "no policy on an existing actor writes a note and succeeds",
			outputFmt:    "yaml",
			getter:       &fakeEgressPolicyGetter{err: status.Error(codes.NotFound, "EgressPolicy not found")},
			wantReq:      &ateapi.GetActorEgressPolicyRequest{Actor: actor, Name: resources.SingletonName},
			wantActorReq: &ateapi.GetActorRequest{Actor: actor},
			wantErrOut:   "actor \"c1\" in atespace \"team-a\" has no egress policy\n",
		},
		{
			name:         "missing actor fails",
			outputFmt:    "yaml",
			getter:       &fakeEgressPolicyGetter{err: status.Error(codes.NotFound, "EgressPolicy not found"), fakeActorReader: fakeActorReader{actorErr: status.Error(codes.NotFound, "Actor team-a/c1 not found")}},
			wantReq:      &ateapi.GetActorEgressPolicyRequest{Actor: actor, Name: resources.SingletonName},
			wantActorReq: &ateapi.GetActorRequest{Actor: actor},
			wantErr:      `actor "c1" in atespace "team-a" not found`,
		},
		{
			name:         "actor lookup error wraps",
			outputFmt:    "yaml",
			getter:       &fakeEgressPolicyGetter{err: status.Error(codes.NotFound, "EgressPolicy not found"), fakeActorReader: fakeActorReader{actorErr: status.Error(codes.PermissionDenied, "denied")}},
			wantReq:      &ateapi.GetActorEgressPolicyRequest{Actor: actor, Name: resources.SingletonName},
			wantActorReq: &ateapi.GetActorRequest{Actor: actor},
			wantErr:      `failed to get actor "c1" in atespace "team-a": rpc error: code = PermissionDenied desc = denied`,
		},
		{
			name:      "other error wraps",
			outputFmt: "table",
			getter:    &fakeEgressPolicyGetter{err: status.Error(codes.Unavailable, "api-server down")},
			wantReq:   &ateapi.GetActorEgressPolicyRequest{Actor: actor, Name: resources.SingletonName},
			wantErr:   `failed to get egress policy for actor "c1" in atespace "team-a": rpc error: code = Unavailable desc = api-server down`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			runner := &getEgressPolicyRunner{
				getter:    test.getter,
				actor:     actor,
				outputFmt: test.outputFmt,
				stdout:    &stdout,
				stderr:    &stderr,
			}
			err := runner.Run(context.Background())
			gotErr := ""
			if err != nil {
				gotErr = err.Error()
			}
			if gotErr != test.wantErr {
				t.Fatalf("Run() error = %q, want %q", gotErr, test.wantErr)
			}
			if diff := cmp.Diff(test.wantReq, test.getter.req, protocmp.Transform()); diff != "" {
				t.Errorf("request mismatch (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(test.wantActorReq, test.getter.actorReq, protocmp.Transform()); diff != "" {
				t.Errorf("actor request mismatch (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(test.wantOut, stdout.String()); diff != "" {
				t.Errorf("stdout mismatch (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(test.wantErrOut, stderr.String()); diff != "" {
				t.Errorf("stderr mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

// fakeEgressPolicyCreator records the request it received and answers with a
// configured policy or error.
type fakeEgressPolicyCreator struct {
	req    *ateapi.CreateActorEgressPolicyRequest
	policy *ateapi.EgressPolicy
	err    error
}

func (f *fakeEgressPolicyCreator) CreateActorEgressPolicy(ctx context.Context, req *ateapi.CreateActorEgressPolicyRequest, opts ...grpc.CallOption) (*ateapi.EgressPolicy, error) {
	f.req = req
	if f.err != nil {
		return nil, f.err
	}
	return f.policy, nil
}

func TestCreateEgressPolicyRunner_Run(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	pinTime(t, now)

	actor := &ateapi.ObjectRef{Atespace: "team-a", Name: "c1"}
	rules := []*ateapi.EgressRule{{Http: &ateapi.HttpRule{Hostnames: []string{"api.example.com"}}}}
	// A manifest cloned from another actor still carries that actor's
	// server-managed fields; the CLI sends them as is and the server scrubs them.
	manifest := &ateapi.EgressPolicy{
		Metadata: &ateapi.ResourceMetadata{Atespace: "team-a", Name: "default", Uid: "old-uid", Version: 7},
		Rules:    rules,
	}
	created := &ateapi.EgressPolicy{
		Metadata: &ateapi.ResourceMetadata{
			Atespace:   "team-a",
			Name:       "default",
			Uid:        "3f2b1c0e-8d5a-4b6e-9c1d-2a7e4f6b8c0d",
			Version:    1,
			CreateTime: timestamppb.New(now),
		},
		Rules: rules,
	}
	wantReq := &ateapi.CreateActorEgressPolicyRequest{Actor: actor, EgressPolicy: manifest}

	tests := []struct {
		name      string
		outputFmt string
		creator   *fakeEgressPolicyCreator
		wantOut   string
		wantErr   string
	}{
		{
			name:      "table by default",
			outputFmt: "table",
			creator:   &fakeEgressPolicyCreator{policy: created},
			wantOut: `ATESPACE   ACTOR   RULES   VERSION   AGE
team-a     c1      1       1         0s
`,
		},
		{
			name:      "yaml prints the created policy",
			outputFmt: "yaml",
			creator:   &fakeEgressPolicyCreator{policy: created},
			wantOut: `metadata:
  atespace: team-a
  createTime: "2026-01-01T12:00:00Z"
  name: default
  uid: 3f2b1c0e-8d5a-4b6e-9c1d-2a7e4f6b8c0d
  version: "1"
rules:
- http:
    hostnames:
    - api.example.com
`,
		},
		{
			name:      "already exists wraps",
			outputFmt: "table",
			creator:   &fakeEgressPolicyCreator{err: status.Error(codes.AlreadyExists, "EgressPolicy already exists")},
			wantErr:   `failed to create egress policy for actor "c1" in atespace "team-a": rpc error: code = AlreadyExists desc = EgressPolicy already exists`,
		},
		{
			name:      "missing actor wraps",
			outputFmt: "table",
			creator:   &fakeEgressPolicyCreator{err: status.Error(codes.FailedPrecondition, "parent Actor does not exist")},
			wantErr:   `failed to create egress policy for actor "c1" in atespace "team-a": rpc error: code = FailedPrecondition desc = parent Actor does not exist`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var stdout bytes.Buffer
			runner := &createEgressPolicyRunner{
				creator:   test.creator,
				actor:     actor,
				policy:    manifest,
				outputFmt: test.outputFmt,
				stdout:    &stdout,
			}
			err := runner.Run(context.Background())
			gotErr := ""
			if err != nil {
				gotErr = err.Error()
			}
			if gotErr != test.wantErr {
				t.Fatalf("Run() error = %q, want %q", gotErr, test.wantErr)
			}
			if diff := cmp.Diff(wantReq, test.creator.req, protocmp.Transform()); diff != "" {
				t.Errorf("request mismatch (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(test.wantOut, stdout.String()); diff != "" {
				t.Errorf("stdout mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

// fakeEgressPolicyUpdater records the requests it received and answers with a
// configured policy or error.
type fakeEgressPolicyUpdater struct {
	fakeActorReader
	req    *ateapi.UpdateActorEgressPolicyRequest
	policy *ateapi.EgressPolicy
	err    error
}

func (f *fakeEgressPolicyUpdater) UpdateActorEgressPolicy(ctx context.Context, req *ateapi.UpdateActorEgressPolicyRequest, opts ...grpc.CallOption) (*ateapi.EgressPolicy, error) {
	f.req = req
	if f.err != nil {
		return nil, f.err
	}
	return f.policy, nil
}

func TestUpdateEgressPolicyRunner_Run(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	pinTime(t, now)

	actor := &ateapi.ObjectRef{Atespace: "team-a", Name: "c1"}
	const uid = "3f2b1c0e-8d5a-4b6e-9c1d-2a7e4f6b8c0d"
	rules := []*ateapi.EgressRule{
		{Http: &ateapi.HttpRule{Hostnames: []string{"api.example.com"}}},
		{Https: &ateapi.HttpsRule{Hostnames: []string{"www.example.com"}}},
	}
	// The manifest is what `get -o yaml` printed, edited: it still carries the
	// uid, version, and timestamps of the policy being replaced.
	manifest := &ateapi.EgressPolicy{
		Metadata: &ateapi.ResourceMetadata{
			Atespace:   "team-a",
			Name:       "default",
			Uid:        uid,
			Version:    1,
			CreateTime: timestamppb.New(now.Add(-time.Minute)),
		},
		Rules: rules,
	}
	updated := &ateapi.EgressPolicy{
		Metadata: &ateapi.ResourceMetadata{
			Atespace:   "team-a",
			Name:       "default",
			Uid:        uid,
			Version:    2,
			CreateTime: timestamppb.New(now.Add(-time.Minute)),
			UpdateTime: timestamppb.New(now),
		},
		Rules: rules,
	}
	wantReq := &ateapi.UpdateActorEgressPolicyRequest{Actor: actor, EgressPolicy: manifest}

	tests := []struct {
		name         string
		outputFmt    string
		updater      *fakeEgressPolicyUpdater
		wantActorReq *ateapi.GetActorRequest
		wantOut      string
		wantErr      string
	}{
		{
			name:      "table by default",
			outputFmt: "table",
			updater:   &fakeEgressPolicyUpdater{policy: updated},
			wantOut: `ATESPACE   ACTOR   RULES   VERSION   AGE
team-a     c1      2       2         60s
`,
		},
		{
			name:      "yaml prints the updated policy",
			outputFmt: "yaml",
			updater:   &fakeEgressPolicyUpdater{policy: updated},
			wantOut: `metadata:
  atespace: team-a
  createTime: "2026-01-01T11:59:00Z"
  name: default
  uid: 3f2b1c0e-8d5a-4b6e-9c1d-2a7e4f6b8c0d
  updateTime: "2026-01-01T12:00:00Z"
  version: "2"
rules:
- http:
    hostnames:
    - api.example.com
- https:
    hostnames:
    - www.example.com
`,
		},
		{
			name:      "stale version tells the user to re-read",
			outputFmt: "table",
			updater:   &fakeEgressPolicyUpdater{err: status.Error(codes.Aborted, "EgressPolicy version conflict")},
			wantErr:   `manifest's uid and version preconditions do not match those of the stored egress policy for actor "c1" in atespace "team-a" (changed since it was read, or read from another actor's policy); re-run "get egress-policy -o yaml" and reapply the edit: rpc error: code = Aborted desc = EgressPolicy version conflict`,
		},
		{
			name:      "uid conflict tells the user to re-read",
			outputFmt: "table",
			updater:   &fakeEgressPolicyUpdater{err: status.Error(codes.Aborted, "EgressPolicy UID conflict")},
			wantErr:   `manifest's uid and version preconditions do not match those of the stored egress policy for actor "c1" in atespace "team-a" (changed since it was read, or read from another actor's policy); re-run "get egress-policy -o yaml" and reapply the edit: rpc error: code = Aborted desc = EgressPolicy UID conflict`,
		},
		{
			name:         "missing actor names the actor",
			outputFmt:    "table",
			updater:      &fakeEgressPolicyUpdater{err: status.Error(codes.NotFound, "EgressPolicy not found"), fakeActorReader: fakeActorReader{actorErr: status.Error(codes.NotFound, "Actor team-a/c1 not found")}},
			wantActorReq: &ateapi.GetActorRequest{Actor: actor},
			wantErr:      `actor "c1" in atespace "team-a" not found`,
		},
		{
			name:         "existing actor with no policy points at create",
			outputFmt:    "table",
			updater:      &fakeEgressPolicyUpdater{err: status.Error(codes.NotFound, "EgressPolicy not found")},
			wantActorReq: &ateapi.GetActorRequest{Actor: actor},
			wantErr:      `actor "c1" in atespace "team-a" has no egress policy to update; create it with "kubectl ate create egress-policy"`,
		},
		{
			name:         "actor lookup error wraps",
			outputFmt:    "table",
			updater:      &fakeEgressPolicyUpdater{err: status.Error(codes.NotFound, "EgressPolicy not found"), fakeActorReader: fakeActorReader{actorErr: status.Error(codes.PermissionDenied, "denied")}},
			wantActorReq: &ateapi.GetActorRequest{Actor: actor},
			wantErr:      `failed to get actor "c1" in atespace "team-a": rpc error: code = PermissionDenied desc = denied`,
		},
		{
			name:      "other error wraps",
			outputFmt: "table",
			updater:   &fakeEgressPolicyUpdater{err: status.Error(codes.Unavailable, "api-server down")},
			wantErr:   `failed to update egress policy for actor "c1" in atespace "team-a": rpc error: code = Unavailable desc = api-server down`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var stdout bytes.Buffer
			runner := &updateEgressPolicyRunner{
				updater:   test.updater,
				actor:     actor,
				policy:    manifest,
				outputFmt: test.outputFmt,
				stdout:    &stdout,
			}
			err := runner.Run(context.Background())
			gotErr := ""
			if err != nil {
				gotErr = err.Error()
			}
			if gotErr != test.wantErr {
				t.Fatalf("Run() error = %q, want %q", gotErr, test.wantErr)
			}
			if diff := cmp.Diff(wantReq, test.updater.req, protocmp.Transform()); diff != "" {
				t.Errorf("request mismatch (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(test.wantActorReq, test.updater.actorReq, protocmp.Transform()); diff != "" {
				t.Errorf("actor request mismatch (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(test.wantOut, stdout.String()); diff != "" {
				t.Errorf("stdout mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestRequireEgressPolicyPreconditions(t *testing.T) {
	t.Parallel()

	actor := &ateapi.ObjectRef{Atespace: "team-a", Name: "c1"}
	const wantErr = `manifest for actor "c1" in atespace "team-a" lacks the metadata.uid and metadata.version preconditions that "get egress-policy -o yaml" prints`

	tests := []struct {
		name     string
		metadata *ateapi.ResourceMetadata
		wantErr  string
	}{
		{name: "uid and version present", metadata: &ateapi.ResourceMetadata{Atespace: "team-a", Name: "default", Uid: "u", Version: 1}},
		{name: "uid missing", metadata: &ateapi.ResourceMetadata{Atespace: "team-a", Name: "default", Version: 1}, wantErr: wantErr},
		{name: "version missing", metadata: &ateapi.ResourceMetadata{Atespace: "team-a", Name: "default", Uid: "u"}, wantErr: wantErr},
		{name: "both missing", metadata: &ateapi.ResourceMetadata{Atespace: "team-a", Name: "default"}, wantErr: wantErr},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			err := requireEgressPolicyPreconditions(&ateapi.EgressPolicy{Metadata: test.metadata}, actor)
			gotErr := ""
			if err != nil {
				gotErr = err.Error()
			}
			if gotErr != test.wantErr {
				t.Errorf("requireEgressPolicyPreconditions() error = %q, want %q", gotErr, test.wantErr)
			}
		})
	}
}

func TestDeleteOptionsFromFlags(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		flags       deleteGuardFlags
		wantOptions *ateapi.DeleteOptions
		wantErr     string
	}{
		{name: "neither set leaves options nil"},
		{name: "uid alone", flags: deleteGuardFlags{uidSet: true, uid: "u"}, wantOptions: &ateapi.DeleteOptions{Uid: "u"}},
		{name: "version alone", flags: deleteGuardFlags{versionSet: true, version: 3}, wantOptions: &ateapi.DeleteOptions{Version: 3}},
		{name: "uid and version", flags: deleteGuardFlags{uidSet: true, uid: "u", versionSet: true, version: 3}, wantOptions: &ateapi.DeleteOptions{Uid: "u", Version: 3}},
		{name: "empty uid rejected", flags: deleteGuardFlags{uidSet: true}, wantErr: "--uid must not be empty"},
		{name: "zero version rejected", flags: deleteGuardFlags{versionSet: true}, wantErr: "--version must be at least 1, got 0"},
		{name: "negative version rejected", flags: deleteGuardFlags{versionSet: true, version: -1}, wantErr: "--version must be at least 1, got -1"},
		{name: "empty uid with valid version rejected", flags: deleteGuardFlags{uidSet: true, versionSet: true, version: 3}, wantErr: "--uid must not be empty"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			got, err := deleteOptionsFromFlags(test.flags)
			gotErr := ""
			if err != nil {
				gotErr = err.Error()
			}
			if gotErr != test.wantErr {
				t.Errorf("deleteOptionsFromFlags() error = %q, want %q", gotErr, test.wantErr)
			}
			if !proto.Equal(got, test.wantOptions) {
				t.Errorf("deleteOptionsFromFlags() = %v, want %v", got, test.wantOptions)
			}
		})
	}
}

// fakeEgressPolicyDeleter records the requests it received and answers with a
// configured policy or error.
type fakeEgressPolicyDeleter struct {
	fakeActorReader
	req    *ateapi.DeleteActorEgressPolicyRequest
	policy *ateapi.EgressPolicy
	err    error
}

func (f *fakeEgressPolicyDeleter) DeleteActorEgressPolicy(ctx context.Context, req *ateapi.DeleteActorEgressPolicyRequest, opts ...grpc.CallOption) (*ateapi.EgressPolicy, error) {
	f.req = req
	if f.err != nil {
		return nil, f.err
	}
	return f.policy, nil
}

func TestDeleteEgressPolicyRunner_Run(t *testing.T) {
	t.Parallel()

	actor := &ateapi.ObjectRef{Atespace: "team-a", Name: "c1"}
	deleted := &ateapi.EgressPolicy{
		Metadata: &ateapi.ResourceMetadata{Atespace: "team-a", Name: "default", Version: 1},
		Rules:    []*ateapi.EgressRule{{Http: &ateapi.HttpRule{Hostnames: []string{"api.example.com"}}}},
	}
	unguarded := &ateapi.DeleteActorEgressPolicyRequest{Actor: actor, Name: resources.SingletonName}
	wantActorReq := &ateapi.GetActorRequest{Actor: actor}
	policyNotFound := status.Error(codes.NotFound, "EgressPolicy not found")
	const uid = "9a2b1c3d-4e5f-6a7b-8c9d-0e1f2a3b4c5d"
	confirmed := "egress policy for actor \"c1\" in atespace \"team-a\" deleted\n"

	tests := []struct {
		name         string
		deleter      *fakeEgressPolicyDeleter
		options      *ateapi.DeleteOptions
		wantReq      *ateapi.DeleteActorEgressPolicyRequest
		wantActorReq *ateapi.GetActorRequest
		wantOut      string
		wantErr      string
	}{
		{
			name:    "no flags leave options nil",
			deleter: &fakeEgressPolicyDeleter{policy: deleted},
			wantReq: unguarded,
			wantOut: confirmed,
		},
		{
			name:    "uid and version populate options",
			deleter: &fakeEgressPolicyDeleter{policy: deleted},
			options: &ateapi.DeleteOptions{Uid: uid, Version: 3},
			wantReq: &ateapi.DeleteActorEgressPolicyRequest{Actor: actor, Name: resources.SingletonName, Options: &ateapi.DeleteOptions{Uid: uid, Version: 3}},
			wantOut: confirmed,
		},
		{
			name:    "uid alone",
			deleter: &fakeEgressPolicyDeleter{policy: deleted},
			options: &ateapi.DeleteOptions{Uid: uid},
			wantReq: &ateapi.DeleteActorEgressPolicyRequest{Actor: actor, Name: resources.SingletonName, Options: &ateapi.DeleteOptions{Uid: uid}},
			wantOut: confirmed,
		},
		{
			name:    "version alone",
			deleter: &fakeEgressPolicyDeleter{policy: deleted},
			options: &ateapi.DeleteOptions{Version: 3},
			wantReq: &ateapi.DeleteActorEgressPolicyRequest{Actor: actor, Name: resources.SingletonName, Options: &ateapi.DeleteOptions{Version: 3}},
			wantOut: confirmed,
		},
		{
			name:         "missing policy on an existing actor fails",
			deleter:      &fakeEgressPolicyDeleter{err: policyNotFound},
			wantReq:      unguarded,
			wantActorReq: wantActorReq,
			wantErr:      `actor "c1" in atespace "team-a" has no egress policy`,
		},
		{
			name:         "guarded delete not found still reads actor",
			deleter:      &fakeEgressPolicyDeleter{err: policyNotFound},
			options:      &ateapi.DeleteOptions{Uid: uid, Version: 3},
			wantReq:      &ateapi.DeleteActorEgressPolicyRequest{Actor: actor, Name: resources.SingletonName, Options: &ateapi.DeleteOptions{Uid: uid, Version: 3}},
			wantActorReq: wantActorReq,
			wantErr:      `actor "c1" in atespace "team-a" has no egress policy`,
		},
		{
			name:         "missing actor fails",
			deleter:      &fakeEgressPolicyDeleter{err: policyNotFound, fakeActorReader: fakeActorReader{actorErr: status.Error(codes.NotFound, "Actor team-a/c1 not found")}},
			wantReq:      unguarded,
			wantActorReq: wantActorReq,
			wantErr:      `actor "c1" in atespace "team-a" not found`,
		},
		{
			name:         "actor lookup error wraps",
			deleter:      &fakeEgressPolicyDeleter{err: policyNotFound, fakeActorReader: fakeActorReader{actorErr: status.Error(codes.PermissionDenied, "denied")}},
			wantReq:      unguarded,
			wantActorReq: wantActorReq,
			wantErr:      `failed to get actor "c1" in atespace "team-a": rpc error: code = PermissionDenied desc = denied`,
		},
		{
			name:    "aborted conflict wraps",
			deleter: &fakeEgressPolicyDeleter{err: status.Error(codes.Aborted, "EgressPolicy version conflict")},
			options: &ateapi.DeleteOptions{Version: 3},
			wantReq: &ateapi.DeleteActorEgressPolicyRequest{Actor: actor, Name: resources.SingletonName, Options: &ateapi.DeleteOptions{Version: 3}},
			wantErr: `failed to delete egress policy for actor "c1" in atespace "team-a": rpc error: code = Aborted desc = EgressPolicy version conflict`,
		},
		{
			name:    "unavailable wraps",
			deleter: &fakeEgressPolicyDeleter{err: status.Error(codes.Unavailable, "api-server down")},
			wantReq: unguarded,
			wantErr: `failed to delete egress policy for actor "c1" in atespace "team-a": rpc error: code = Unavailable desc = api-server down`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			var stdout bytes.Buffer
			runner := &deleteEgressPolicyRunner{
				deleter: test.deleter,
				actor:   actor,
				options: test.options,
				stdout:  &stdout,
			}
			err := runner.Run(context.Background())
			gotErr := ""
			if err != nil {
				gotErr = err.Error()
			}
			if gotErr != test.wantErr {
				t.Fatalf("Run() error = %q, want %q", gotErr, test.wantErr)
			}
			if diff := cmp.Diff(test.wantReq, test.deleter.req, protocmp.Transform()); diff != "" {
				t.Errorf("request mismatch (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(test.wantActorReq, test.deleter.actorReq, protocmp.Transform()); diff != "" {
				t.Errorf("actor request mismatch (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(test.wantOut, stdout.String()); diff != "" {
				t.Errorf("stdout mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestEgressPolicyFromManifest_NighthawkEgress(t *testing.T) {
	t.Parallel()
	data, err := os.ReadFile(filepath.Join("../../../..", "benchmarking", "nighthawk-egress", "egress-policy.yaml"))
	if err != nil {
		t.Fatalf("reading nighthawk-egress policy manifest: %v", err)
	}
	got, err := egressPolicyFromManifest(data)
	if err != nil {
		t.Fatalf("egressPolicyFromManifest: %v", err)
	}
	want := &ateapi.EgressPolicy{
		Metadata: &ateapi.ResourceMetadata{
			Atespace: "nighthawk",
			Name:     "default",
		},
		Rules: []*ateapi.EgressRule{
			{
				Http: &ateapi.HttpRule{
					Hostnames: []string{"*"},
					Ports:     &ateapi.Ports{Numbers: []int32{80}},
				},
			},
			{
				Https: &ateapi.HttpsRule{
					Hostnames: []string{"*"},
					Ports:     &ateapi.Ports{Numbers: []int32{443}},
				},
			},
			{
				TlsPassthrough: &ateapi.TlsPassthroughRule{
					Hostnames: []string{"*"},
					Ports:     &ateapi.Ports{Numbers: []int32{8443}},
				},
			},
		},
	}
	if diff := cmp.Diff(want, got, protocmp.Transform()); diff != "" {
		t.Errorf("egressPolicyFromManifest mismatch (-want +got):\n%s", diff)
	}
}

// fakeEgressPolicyApplier records every RPC made by applyEgressPolicyRunner and
// answers each verb independently.
type fakeEgressPolicyApplier struct {
	fakeActorReader
	getPolicy    *ateapi.EgressPolicy
	getErr       error
	createPolicy *ateapi.EgressPolicy
	createErr    error
	updatePolicy *ateapi.EgressPolicy
	updateErr    error

	calls     []string
	getReq    *ateapi.GetActorEgressPolicyRequest
	createReq *ateapi.CreateActorEgressPolicyRequest
	updateReq *ateapi.UpdateActorEgressPolicyRequest
}

func (f *fakeEgressPolicyApplier) GetActorEgressPolicy(_ context.Context, req *ateapi.GetActorEgressPolicyRequest, _ ...grpc.CallOption) (*ateapi.EgressPolicy, error) {
	f.calls = append(f.calls, "GetActorEgressPolicy")
	f.getReq = req
	return f.getPolicy, f.getErr
}

func (f *fakeEgressPolicyApplier) CreateActorEgressPolicy(_ context.Context, req *ateapi.CreateActorEgressPolicyRequest, _ ...grpc.CallOption) (*ateapi.EgressPolicy, error) {
	f.calls = append(f.calls, "CreateActorEgressPolicy")
	f.createReq = req
	return f.createPolicy, f.createErr
}

func (f *fakeEgressPolicyApplier) UpdateActorEgressPolicy(_ context.Context, req *ateapi.UpdateActorEgressPolicyRequest, _ ...grpc.CallOption) (*ateapi.EgressPolicy, error) {
	f.calls = append(f.calls, "UpdateActorEgressPolicy")
	f.updateReq = req
	return f.updatePolicy, f.updateErr
}

func (f *fakeEgressPolicyApplier) GetActor(ctx context.Context, req *ateapi.GetActorRequest, opts ...grpc.CallOption) (*ateapi.Actor, error) {
	f.calls = append(f.calls, "GetActor")
	return f.fakeActorReader.GetActor(ctx, req, opts...)
}

func testEgressPolicy(mods ...func(*ateapi.EgressPolicy)) *ateapi.EgressPolicy {
	p := &ateapi.EgressPolicy{
		Metadata: &ateapi.ResourceMetadata{Atespace: "team-a", Name: "default"},
		Rules: []*ateapi.EgressRule{
			{Http: &ateapi.HttpRule{Hostnames: []string{"api.example.com"}}},
			{Https: &ateapi.HttpsRule{Hostnames: []string{"www.example.com"}}},
		},
	}
	for _, mod := range mods {
		mod(p)
	}
	return p
}

func TestApplyEgressPolicyRunner_Run(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	pinTime(t, now)

	actor := &ateapi.ObjectRef{Atespace: "team-a", Name: "c1"}
	const uid = "3f2b1c0e-8d5a-4b6e-9c1d-2a7e4f6b8c0d"
	wantGetReq := &ateapi.GetActorEgressPolicyRequest{Actor: actor, Name: resources.SingletonName}
	wantActorReq := &ateapi.GetActorRequest{Actor: actor}
	policyNotFound := status.Error(codes.NotFound, "EgressPolicy not found")

	withDefaultedRules := func(p *ateapi.EgressPolicy) {
		p.Rules = []*ateapi.EgressRule{
			{Http: &ateapi.HttpRule{Hostnames: []string{"api.example.com"}, Ports: &ateapi.Ports{Numbers: []int32{80}}}},
			{Https: &ateapi.HttpsRule{Hostnames: []string{"www.example.com"}, Ports: &ateapi.Ports{Numbers: []int32{443}}}},
		}
	}
	withNewRules := func(p *ateapi.EgressPolicy) {
		p.Rules = []*ateapi.EgressRule{
			{Https: &ateapi.HttpsRule{Hostnames: []string{"api.openai.com"}, Ports: &ateapi.Ports{Numbers: []int32{443}}}},
		}
	}
	withStoredMeta := func(version int64, createdAt time.Time) func(*ateapi.EgressPolicy) {
		return func(p *ateapi.EgressPolicy) {
			p.Metadata.Uid = uid
			p.Metadata.Version = version
			p.Metadata.CreateTime = timestamppb.New(createdAt)
		}
	}

	tests := []struct {
		name          string
		outputFmt     string
		policy        *ateapi.EgressPolicy
		applier       *fakeEgressPolicyApplier
		wantCalls     []string
		wantGetReq    *ateapi.GetActorEgressPolicyRequest
		wantActorReq  *ateapi.GetActorRequest
		wantCreateReq *ateapi.CreateActorEgressPolicyRequest
		wantUpdateReq *ateapi.UpdateActorEgressPolicyRequest
		wantOut       string
		wantErrOut    string
		wantErr       string
		wantErrCode   codes.Code
	}{
		{
			name:          "create when missing (table)",
			outputFmt:     "table",
			policy:        testEgressPolicy(),
			applier:       &fakeEgressPolicyApplier{getErr: policyNotFound, createPolicy: testEgressPolicy(withStoredMeta(1, now), withDefaultedRules)},
			wantCalls:     []string{"GetActorEgressPolicy", "GetActor", "CreateActorEgressPolicy"},
			wantGetReq:    wantGetReq,
			wantActorReq:  wantActorReq,
			wantCreateReq: &ateapi.CreateActorEgressPolicyRequest{Actor: actor, EgressPolicy: testEgressPolicy()},
			wantOut: `ATESPACE   ACTOR   RULES   VERSION   AGE
team-a     c1      2       1         0s
`,
			wantErrOut: "egress policy for actor \"c1\" in atespace \"team-a\" created\n",
		},
		{
			name:          "create when missing (yaml keeps stderr empty)",
			outputFmt:     "yaml",
			policy:        testEgressPolicy(),
			applier:       &fakeEgressPolicyApplier{getErr: policyNotFound, createPolicy: testEgressPolicy(withStoredMeta(1, now), withDefaultedRules)},
			wantCalls:     []string{"GetActorEgressPolicy", "GetActor", "CreateActorEgressPolicy"},
			wantGetReq:    wantGetReq,
			wantActorReq:  wantActorReq,
			wantCreateReq: &ateapi.CreateActorEgressPolicyRequest{Actor: actor, EgressPolicy: testEgressPolicy()},
			wantOut: `metadata:
  atespace: team-a
  createTime: "2026-01-01T12:00:00Z"
  name: default
  uid: 3f2b1c0e-8d5a-4b6e-9c1d-2a7e4f6b8c0d
  version: "1"
rules:
- http:
    hostnames:
    - api.example.com
    ports:
      numbers:
      - 80
- https:
    hostnames:
    - www.example.com
    ports:
      numbers:
      - 443
`,
		},
		{
			name:       "unchanged after normalizing omitted HTTP/HTTPS default ports (table)",
			outputFmt:  "table",
			policy:     testEgressPolicy(),
			applier:    &fakeEgressPolicyApplier{getPolicy: testEgressPolicy(withStoredMeta(1, now.Add(-5*time.Minute)), withDefaultedRules)},
			wantCalls:  []string{"GetActorEgressPolicy"},
			wantGetReq: wantGetReq,
			wantOut: `ATESPACE   ACTOR   RULES   VERSION   AGE
team-a     c1      2       1         5m
`,
			wantErrOut: "egress policy for actor \"c1\" in atespace \"team-a\" unchanged\n",
		},
		{
			name:      "unchanged empty rules (empty slice vs nil) skips update",
			outputFmt: "table",
			policy:    testEgressPolicy(func(p *ateapi.EgressPolicy) { p.Rules = []*ateapi.EgressRule{} }),
			applier: &fakeEgressPolicyApplier{
				getPolicy: testEgressPolicy(withStoredMeta(1, now.Add(-5*time.Minute)), func(p *ateapi.EgressPolicy) { p.Rules = nil }),
			},
			wantCalls:  []string{"GetActorEgressPolicy"},
			wantGetReq: wantGetReq,
			wantOut: `ATESPACE   ACTOR   RULES   VERSION   AGE
team-a     c1      0       1         5m
`,
			wantErrOut: "egress policy for actor \"c1\" in atespace \"team-a\" unchanged\n",
		},
		{
			name:      "update copies stored uid and version (table)",
			outputFmt: "table",
			policy:    testEgressPolicy(withNewRules),
			applier: &fakeEgressPolicyApplier{
				getPolicy: testEgressPolicy(withStoredMeta(1, now.Add(-5*time.Minute)), withDefaultedRules),
				updatePolicy: testEgressPolicy(withStoredMeta(2, now.Add(-5*time.Minute)), withNewRules, func(p *ateapi.EgressPolicy) {
					p.Metadata.UpdateTime = timestamppb.New(now)
				}),
			},
			wantCalls:  []string{"GetActorEgressPolicy", "UpdateActorEgressPolicy"},
			wantGetReq: wantGetReq,
			wantUpdateReq: &ateapi.UpdateActorEgressPolicyRequest{
				Actor: actor,
				EgressPolicy: testEgressPolicy(withNewRules, func(p *ateapi.EgressPolicy) {
					p.Metadata.Uid = uid
					p.Metadata.Version = 1
				}),
			},
			wantOut: `ATESPACE   ACTOR   RULES   VERSION   AGE
team-a     c1      1       2         5m
`,
			wantErrOut: "egress policy for actor \"c1\" in atespace \"team-a\" updated\n",
		},
		{
			name:         "missing actor fails before create",
			outputFmt:    "table",
			policy:       testEgressPolicy(),
			applier:      &fakeEgressPolicyApplier{getErr: policyNotFound, fakeActorReader: fakeActorReader{actorErr: status.Error(codes.NotFound, "Actor team-a/c1 not found")}},
			wantCalls:    []string{"GetActorEgressPolicy", "GetActor"},
			wantGetReq:   wantGetReq,
			wantActorReq: wantActorReq,
			wantErr:      `actor "c1" in atespace "team-a" not found`,
		},
		{
			name:      "unknown nested HTTP rule field fails loudly",
			outputFmt: "table",
			policy:    testEgressPolicy(),
			applier: &fakeEgressPolicyApplier{
				getPolicy: testEgressPolicy(withStoredMeta(1, now.Add(-5*time.Minute)), withDefaultedRules, func(p *ateapi.EgressPolicy) {
					p.Rules[0].Http.ProtoReflect().SetUnknown(unknownFieldBytes())
				}),
			},
			wantCalls:  []string{"GetActorEgressPolicy"},
			wantGetReq: wantGetReq,
			wantErr:    "unknown to this kubectl-ate version",
		},
		{
			name:       "stale pinned preconditions include runnable get hint",
			outputFmt:  "table",
			policy:     testEgressPolicy(func(p *ateapi.EgressPolicy) { p.Metadata.Uid = uid; p.Metadata.Version = 99 }),
			applier:    &fakeEgressPolicyApplier{getPolicy: testEgressPolicy(withStoredMeta(1, now.Add(-5*time.Minute)), withDefaultedRules)},
			wantCalls:  []string{"GetActorEgressPolicy"},
			wantGetReq: wantGetReq,
			wantErr:    `run "kubectl ate get egress-policy c1 -a team-a -o yaml" and reapply`,
		},
		{
			name:        "get error wraps gRPC status",
			outputFmt:   "table",
			policy:      testEgressPolicy(),
			applier:     &fakeEgressPolicyApplier{getErr: status.Error(codes.Unavailable, "api-server down")},
			wantCalls:   []string{"GetActorEgressPolicy"},
			wantGetReq:  wantGetReq,
			wantErr:     "failed to get",
			wantErrCode: codes.Unavailable,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			origPolicy := proto.CloneOf(tc.policy)
			var stdout, stderr bytes.Buffer
			runner := &applyEgressPolicyRunner{
				applier:   tc.applier,
				actor:     actor,
				policy:    tc.policy,
				outputFmt: tc.outputFmt,
				stdout:    &stdout,
				stderr:    &stderr,
			}
			err := runner.Run(t.Context())
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("Run() error = %v, want substring %q", err, tc.wantErr)
				}
				if tc.wantErrCode != codes.OK && status.Code(err) != tc.wantErrCode {
					t.Errorf("status.Code(err) = %v, want %v", status.Code(err), tc.wantErrCode)
				}
			} else if err != nil {
				t.Fatalf("Run() unexpected error = %v", err)
			}
			if diff := cmp.Diff(origPolicy, tc.policy, protocmp.Transform()); diff != "" {
				t.Errorf("input policy was mutated (-before +after):\n%s", diff)
			}
			if diff := cmp.Diff(tc.wantCalls, tc.applier.calls); diff != "" {
				t.Errorf("calls (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(tc.wantGetReq, tc.applier.getReq, protocmp.Transform()); diff != "" {
				t.Errorf("get request (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(tc.wantActorReq, tc.applier.actorReq, protocmp.Transform()); diff != "" {
				t.Errorf("actor request (-want +got):\n%s", diff)
			}
			if tc.wantCreateReq != nil {
				if diff := cmp.Diff(tc.wantCreateReq, tc.applier.createReq, protocmp.Transform()); diff != "" {
					t.Errorf("create request (-want +got):\n%s", diff)
				}
			}
			if tc.wantUpdateReq != nil {
				if diff := cmp.Diff(tc.wantUpdateReq, tc.applier.updateReq, protocmp.Transform()); diff != "" {
					t.Errorf("update request (-want +got):\n%s", diff)
				}
			}
			if diff := cmp.Diff(tc.wantOut, stdout.String()); diff != "" {
				t.Errorf("stdout (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(tc.wantErrOut, stderr.String()); diff != "" {
				t.Errorf("stderr (-want +got):\n%s", diff)
			}
		})
	}
}
