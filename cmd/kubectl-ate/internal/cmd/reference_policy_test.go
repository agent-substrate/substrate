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
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/testing/protocmp"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/resources"
)

func TestLoadReferencePolicyManifest(t *testing.T) {
	t.Parallel()
	teamB := []*ateapi.ObjectRef{{Name: "team-b"}}
	tests := []struct {
		name     string
		atespace string
		manifest string
		want     *ateapi.ReferencePolicy
		wantErr  string
	}{
		{
			name:     "metadata omitted is filled in",
			atespace: "team-a",
			manifest: "atespaces:\n- name: team-b\n",
			want: &ateapi.ReferencePolicy{
				Metadata:  &ateapi.ResourceMetadata{Atespace: "team-a", Name: "default"},
				Atespaces: teamB,
			},
		},
		{
			name:     "allAtespaces",
			atespace: "team-a",
			manifest: "allAtespaces: true\n",
			want: &ateapi.ReferencePolicy{
				Metadata:     &ateapi.ResourceMetadata{Atespace: "team-a", Name: "default"},
				AllAtespaces: true,
			},
		},
		{
			name:     "preconditions preserved",
			atespace: "team-a",
			manifest: "metadata: {atespace: team-a, name: default, uid: u-1, version: \"3\"}\natespaces: [{name: team-b}]\n",
			want: &ateapi.ReferencePolicy{
				Metadata:  &ateapi.ResourceMetadata{Atespace: "team-a", Name: "default", Uid: "u-1", Version: 3},
				Atespaces: teamB,
			},
		},
		{name: "wrong name", atespace: "team-a", manifest: "metadata: {name: other}\n", wantErr: `must be "default"`},
		{name: "mismatched atespace", atespace: "team-a", manifest: "metadata: {atespace: team-b}\n", wantErr: "does not match --atespace"},
		{name: "unknown field", atespace: "team-a", manifest: "atespacez: []\n", wantErr: "invalid ReferencePolicy"},
		{name: "empty", atespace: "team-a", manifest: "", wantErr: "manifest is empty"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := loadReferencePolicyManifest(strings.NewReader(tc.manifest), "-", tc.atespace)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("loadReferencePolicyManifest() error = %v, want %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("loadReferencePolicyManifest() error = %v", err)
			}
			if diff := cmp.Diff(tc.want, got, protocmp.Transform()); diff != "" {
				t.Errorf("loadReferencePolicyManifest() (-want +got):\n%s", diff)
			}
		})
	}
}

type fakeReferencePolicyClient struct {
	policy    *ateapi.ReferencePolicy
	err       error
	volumeErr error

	lastMethod string
	lastVol    *ateapi.ObjectRef
	lastName   string
	lastPolicy *ateapi.ReferencePolicy
	lastOpts   *ateapi.DeleteOptions
}

func (f *fakeReferencePolicyClient) GetExternalVolume(_ context.Context, req *ateapi.GetExternalVolumeRequest, _ ...grpc.CallOption) (*ateapi.ExternalVolume, error) {
	if f.volumeErr != nil {
		return nil, f.volumeErr
	}
	return &ateapi.ExternalVolume{Metadata: &ateapi.ResourceMetadata{
		Atespace: req.GetExternalVolume().GetAtespace(),
		Name:     req.GetExternalVolume().GetName(),
	}}, nil
}

func (f *fakeReferencePolicyClient) GetExternalVolumeReferencePolicy(_ context.Context, req *ateapi.GetExternalVolumeReferencePolicyRequest, _ ...grpc.CallOption) (*ateapi.ReferencePolicy, error) {
	f.lastMethod, f.lastVol, f.lastName = "get", req.GetExternalVolume(), req.GetName()
	return f.policy, f.err
}

func (f *fakeReferencePolicyClient) CreateExternalVolumeReferencePolicy(_ context.Context, req *ateapi.CreateExternalVolumeReferencePolicyRequest, _ ...grpc.CallOption) (*ateapi.ReferencePolicy, error) {
	f.lastMethod, f.lastVol, f.lastPolicy = "create", req.GetExternalVolume(), req.GetReferencePolicy()
	return f.policy, f.err
}

func (f *fakeReferencePolicyClient) UpdateExternalVolumeReferencePolicy(_ context.Context, req *ateapi.UpdateExternalVolumeReferencePolicyRequest, _ ...grpc.CallOption) (*ateapi.ReferencePolicy, error) {
	f.lastMethod, f.lastVol, f.lastPolicy = "update", req.GetExternalVolume(), req.GetReferencePolicy()
	return f.policy, f.err
}

func (f *fakeReferencePolicyClient) DeleteExternalVolumeReferencePolicy(_ context.Context, req *ateapi.DeleteExternalVolumeReferencePolicyRequest, _ ...grpc.CallOption) (*ateapi.ReferencePolicy, error) {
	f.lastMethod, f.lastVol, f.lastName, f.lastOpts = "delete", req.GetExternalVolume(), req.GetName(), req.GetOptions()
	return f.policy, f.err
}

func TestReferencePolicyRunner(t *testing.T) {
	t.Parallel()
	volRef := resources.ExternalVolumeRef{Atespace: "team-a", Name: "shared"}
	sample := &ateapi.ReferencePolicy{
		Metadata:  &ateapi.ResourceMetadata{Atespace: "team-a", Name: "default", Uid: "u-1", Version: 2},
		Atespaces: []*ateapi.ObjectRef{{Name: "team-b"}},
	}

	t.Run("get", func(t *testing.T) {
		t.Parallel()
		client := &fakeReferencePolicyClient{policy: sample}
		var out, errOut bytes.Buffer
		r := &referencePolicyRunner{client: client, volumeRef: volRef, outputFmt: "table", stdout: &out, stderr: &errOut}
		if err := r.get(t.Context()); err != nil {
			t.Fatalf("get() error = %v", err)
		}
		if client.lastMethod != "get" || client.lastVol.GetAtespace() != "team-a" || client.lastVol.GetName() != "shared" || client.lastName != resources.SingletonName {
			t.Errorf("unexpected call: %s %v name=%q", client.lastMethod, client.lastVol, client.lastName)
		}
		if !strings.Contains(out.String(), "team-b") {
			t.Errorf("stdout missing team-b:\n%s", out.String())
		}
	})

	t.Run("get missing policy prints note on stderr", func(t *testing.T) {
		t.Parallel()
		client := &fakeReferencePolicyClient{err: status.Error(codes.NotFound, "missing")}
		var out, errOut bytes.Buffer
		r := &referencePolicyRunner{client: client, volumeRef: volRef, outputFmt: "table", stdout: &out, stderr: &errOut}
		if err := r.get(t.Context()); err != nil {
			t.Fatalf("get() error = %v, want nil", err)
		}
		if out.Len() != 0 || !strings.Contains(errOut.String(), "has no reference policy") {
			t.Errorf("stdout=%q stderr=%q", out.String(), errOut.String())
		}
	})

	t.Run("get missing volume returns error", func(t *testing.T) {
		t.Parallel()
		client := &fakeReferencePolicyClient{
			err:       status.Error(codes.NotFound, "missing"),
			volumeErr: status.Error(codes.NotFound, "no volume"),
		}
		var out, errOut bytes.Buffer
		r := &referencePolicyRunner{client: client, volumeRef: volRef, outputFmt: "table", stdout: &out, stderr: &errOut}
		if err := r.get(t.Context()); err == nil || !strings.Contains(err.Error(), "not found") {
			t.Fatalf("get() error = %v, want volume not found", err)
		}
	})

	t.Run("create", func(t *testing.T) {
		t.Parallel()
		client := &fakeReferencePolicyClient{policy: sample}
		var out, errOut bytes.Buffer
		r := &referencePolicyRunner{client: client, volumeRef: volRef, outputFmt: "table", stdout: &out, stderr: &errOut}
		if err := r.create(t.Context(), sample); err != nil {
			t.Fatalf("create() error = %v", err)
		}
		if client.lastMethod != "create" || client.lastVol.GetAtespace() != "team-a" || client.lastVol.GetName() != "shared" {
			t.Errorf("unexpected call: %s %v", client.lastMethod, client.lastVol)
		}
		if diff := cmp.Diff(sample, client.lastPolicy, protocmp.Transform()); diff != "" {
			t.Errorf("sent policy (-want +got):\n%s", diff)
		}
		if !strings.Contains(out.String(), "team-b") {
			t.Errorf("stdout missing team-b:\n%s", out.String())
		}
	})

	t.Run("create already exists hints update", func(t *testing.T) {
		t.Parallel()
		client := &fakeReferencePolicyClient{err: status.Error(codes.AlreadyExists, "exists")}
		var out, errOut bytes.Buffer
		r := &referencePolicyRunner{client: client, volumeRef: volRef, outputFmt: "table", stdout: &out, stderr: &errOut}
		if err := r.create(t.Context(), sample); err == nil || !strings.Contains(err.Error(), "kubectl ate update reference-policy") {
			t.Fatalf("create() error = %v, want update hint", err)
		}
	})

	t.Run("update", func(t *testing.T) {
		t.Parallel()
		client := &fakeReferencePolicyClient{policy: sample}
		var out, errOut bytes.Buffer
		r := &referencePolicyRunner{client: client, volumeRef: volRef, outputFmt: "table", stdout: &out, stderr: &errOut}
		if err := r.update(t.Context(), sample); err != nil {
			t.Fatalf("update() error = %v", err)
		}
		if client.lastMethod != "update" || client.lastVol.GetAtespace() != "team-a" || client.lastVol.GetName() != "shared" {
			t.Errorf("unexpected call: %s %v", client.lastMethod, client.lastVol)
		}
		if diff := cmp.Diff(sample, client.lastPolicy, protocmp.Transform()); diff != "" {
			t.Errorf("sent policy (-want +got):\n%s", diff)
		}
		if !strings.Contains(out.String(), "team-b") {
			t.Errorf("stdout missing team-b:\n%s", out.String())
		}
	})

	t.Run("update missing policy hints create", func(t *testing.T) {
		t.Parallel()
		client := &fakeReferencePolicyClient{err: status.Error(codes.NotFound, "missing")}
		var out, errOut bytes.Buffer
		r := &referencePolicyRunner{client: client, volumeRef: volRef, outputFmt: "table", stdout: &out, stderr: &errOut}
		if err := r.update(t.Context(), sample); err == nil || !strings.Contains(err.Error(), "kubectl ate create reference-policy") {
			t.Fatalf("update() error = %v, want create hint", err)
		}
	})

	t.Run("update aborted hints re-read", func(t *testing.T) {
		t.Parallel()
		client := &fakeReferencePolicyClient{err: status.Error(codes.Aborted, "conflict")}
		var out, errOut bytes.Buffer
		r := &referencePolicyRunner{client: client, volumeRef: volRef, outputFmt: "table", stdout: &out, stderr: &errOut}
		if err := r.update(t.Context(), sample); err == nil || !strings.Contains(err.Error(), "get reference-policy -o yaml") {
			t.Fatalf("update() error = %v, want re-read hint", err)
		}
	})

	t.Run("delete passes preconditions", func(t *testing.T) {
		t.Parallel()
		client := &fakeReferencePolicyClient{policy: sample}
		var out, errOut bytes.Buffer
		r := &referencePolicyRunner{client: client, volumeRef: volRef, outputFmt: "table", stdout: &out, stderr: &errOut}
		opts := &ateapi.DeleteOptions{Uid: "u-1", Version: 2}
		if err := r.delete(t.Context(), opts); err != nil {
			t.Fatalf("delete() error = %v", err)
		}
		if client.lastName != resources.SingletonName {
			t.Errorf("delete name = %q, want %q", client.lastName, resources.SingletonName)
		}
		if diff := cmp.Diff(opts, client.lastOpts, protocmp.Transform()); diff != "" {
			t.Errorf("delete options (-want +got):\n%s", diff)
		}
		if !strings.Contains(out.String(), "deleted") {
			t.Errorf("stdout = %q, want deleted", out.String())
		}
	})

	t.Run("delete missing policy returns error", func(t *testing.T) {
		t.Parallel()
		client := &fakeReferencePolicyClient{err: status.Error(codes.NotFound, "missing")}
		var out, errOut bytes.Buffer
		r := &referencePolicyRunner{client: client, volumeRef: volRef, outputFmt: "table", stdout: &out, stderr: &errOut}
		if err := r.delete(t.Context(), nil); err == nil || !strings.Contains(err.Error(), "has no reference policy") {
			t.Fatalf("delete() error = %v, want no reference policy", err)
		}
	})

	t.Run("delete missing volume returns error", func(t *testing.T) {
		t.Parallel()
		client := &fakeReferencePolicyClient{
			err:       status.Error(codes.NotFound, "missing"),
			volumeErr: status.Error(codes.NotFound, "no volume"),
		}
		var out, errOut bytes.Buffer
		r := &referencePolicyRunner{client: client, volumeRef: volRef, outputFmt: "table", stdout: &out, stderr: &errOut}
		if err := r.delete(t.Context(), nil); err == nil || !strings.Contains(err.Error(), "not found") {
			t.Fatalf("delete() error = %v, want volume not found", err)
		}
	})
}

func TestReferencePolicyCLIValidation(t *testing.T) {
	dir := t.TempDir()
	noPreconditions := filepath.Join(dir, "no-preconditions.yaml")
	if err := os.WriteFile(noPreconditions, []byte("atespaces:\n- name: team-b\n"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	negVersion := filepath.Join(dir, "neg-version.yaml")
	if err := os.WriteFile(negVersion, []byte("metadata:\n  uid: u-1\n  version: \"-1\"\natespaces:\n- name: team-b\n"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	tests := []struct {
		name      string
		args      []string
		wantErr   string
		wantUsage bool
	}{
		{
			name:      "get missing required flags",
			args:      []string{"get", "reference-policy"},
			wantErr:   "missing",
			wantUsage: true,
		},
		{
			name:      "get swallowed flag",
			args:      []string{"get", "reference-policy", "-a", "--external-volume", "shared"},
			wantErr:   "requires a value",
			wantUsage: true,
		},
		{
			name:      "get unexpected positional arg",
			args:      []string{"get", "reference-policy", "extra", "-a", "team-a", "--external-volume", "shared"},
			wantErr:   "takes no positional arguments",
			wantUsage: true,
		},
		{
			name:      "create missing filename",
			args:      []string{"create", "reference-policy", "-a", "team-a", "--external-volume", "shared"},
			wantErr:   "missing required flag -f/--filename",
			wantUsage: true,
		},
		{
			name:      "get external-volume usable-by empty",
			args:      []string{"get", "external-volume", "--usable-by", ""},
			wantErr:   "--usable-by must not be empty",
			wantUsage: true,
		},
		{
			name:      "get external-volume usable-by empty with atespace",
			args:      []string{"get", "external-volume", "--usable-by", "", "-a", "team-a"},
			wantErr:   "--usable-by must not be empty",
			wantUsage: true,
		},
		{
			name:      "get external-volume usable-by with atespace",
			args:      []string{"get", "external-volume", "--usable-by", "team-b", "-a", "team-a"},
			wantErr:   "mutually exclusive",
			wantUsage: true,
		},
		{
			name:      "get external-volume usable-by with all-atespaces",
			args:      []string{"get", "external-volume", "--usable-by", "team-b", "-A"},
			wantErr:   "mutually exclusive",
			wantUsage: true,
		},
		{
			name:      "get external-volume usable-by with volume name",
			args:      []string{"get", "external-volume", "vol-1", "--usable-by", "team-b"},
			wantErr:   "cannot be used when getting external volumes by name",
			wantUsage: true,
		},
		{
			name:      "delete invalid version",
			args:      []string{"delete", "reference-policy", "-a", "team-a", "--external-volume", "shared", "--version", "0"},
			wantErr:   "--version must be at least 1",
			wantUsage: true,
		},
		{
			name:      "delete empty uid",
			args:      []string{"delete", "reference-policy", "-a", "team-a", "--external-volume", "shared", "--uid", ""},
			wantErr:   "--uid must not be empty",
			wantUsage: true,
		},
		{
			name:    "update missing preconditions",
			args:    []string{"update", "reference-policy", "-a", "team-a", "--external-volume", "shared", "-f", noPreconditions},
			wantErr: "lacks the metadata.uid and metadata.version preconditions",
		},
		{
			name:    "update negative version",
			args:    []string{"update", "reference-policy", "-a", "team-a", "--external-volume", "shared", "-f", negVersion},
			wantErr: "lacks the metadata.uid and metadata.version preconditions",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, stderr, err := runRootCLI(t, tc.args...)
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("runRootCLI(%v) error = %v (stderr = %q), want %q", tc.args, err, stderr, tc.wantErr)
			}
			var ue *usageError
			if gotUsage := errors.As(err, &ue); gotUsage != tc.wantUsage {
				t.Errorf("runRootCLI(%v) usageError = %t, want %t (err = %v)", tc.args, gotUsage, tc.wantUsage, err)
			}
		})
	}
}

func TestValidateGetExternalVolumeFlags(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name         string
		args         []string
		atespace     string
		allAtespaces bool
		usableBySet  bool
		usableBy     string
		wantErr      string
	}{
		{name: "usable-by only", usableBySet: true, usableBy: "team-b"},
		{name: "atespace only", atespace: "team-a"},
		{name: "all-atespaces", allAtespaces: true},
		{name: "usable-by empty", usableBySet: true, wantErr: "--usable-by must not be empty"},
		{name: "usable-by empty with atespace", atespace: "team-a", usableBySet: true, wantErr: "--usable-by must not be empty"},
		{name: "usable-by with atespace", atespace: "team-a", usableBySet: true, usableBy: "team-b", wantErr: "mutually exclusive"},
		{name: "usable-by with all-atespaces", allAtespaces: true, usableBySet: true, usableBy: "team-b", wantErr: "mutually exclusive"},
		{name: "usable-by with positional name", args: []string{"vol-1"}, usableBySet: true, usableBy: "team-b", wantErr: "cannot be used when getting external volumes by name"},
		{name: "none set", wantErr: "is required"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := validateGetExternalVolumeFlags(tc.args, tc.atespace, tc.allAtespaces, tc.usableBySet, tc.usableBy)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("validateGetExternalVolumeFlags() error = %v, want %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("validateGetExternalVolumeFlags() error = %v", err)
			}
		})
	}
}

type fakeExternalVolumeClient struct {
	usablePages []*ateapi.ListUsableExternalVolumesResponse
	usableReqs  []*ateapi.ListUsableExternalVolumesRequest
	usableErr   error
}

func (f *fakeExternalVolumeClient) GetExternalVolume(context.Context, *ateapi.GetExternalVolumeRequest, ...grpc.CallOption) (*ateapi.ExternalVolume, error) {
	return nil, status.Error(codes.Unimplemented, "unused")
}

func (f *fakeExternalVolumeClient) ListExternalVolumes(context.Context, *ateapi.ListExternalVolumesRequest, ...grpc.CallOption) (*ateapi.ListExternalVolumesResponse, error) {
	return nil, status.Error(codes.Unimplemented, "unused")
}

func (f *fakeExternalVolumeClient) ListUsableExternalVolumes(_ context.Context, req *ateapi.ListUsableExternalVolumesRequest, _ ...grpc.CallOption) (*ateapi.ListUsableExternalVolumesResponse, error) {
	f.usableReqs = append(f.usableReqs, req)
	if f.usableErr != nil {
		return nil, f.usableErr
	}
	idx := len(f.usableReqs) - 1
	return f.usablePages[idx], nil
}

func TestRunGetExternalVolumes_UsableBy(t *testing.T) {
	t.Parallel()
	t.Run("paginated", func(t *testing.T) {
		t.Parallel()
		client := &fakeExternalVolumeClient{
			usablePages: []*ateapi.ListUsableExternalVolumesResponse{
				{
					ExternalVolumes: []*ateapi.ListUsableExternalVolumesResponse_ExternalVolume{
						{ExternalVolume: &ateapi.ObjectRef{Atespace: "team-a", Name: "shared"}},
					},
					NextPageToken: "page-2",
				},
				{
					ExternalVolumes: []*ateapi.ListUsableExternalVolumesResponse_ExternalVolume{
						{ExternalVolume: &ateapi.ObjectRef{Atespace: "team-b", Name: "owned"}},
					},
				},
			},
		}

		var out bytes.Buffer
		if err := runGetExternalVolumes(t.Context(), client, &out, "table", "", "team-b", nil); err != nil {
			t.Fatalf("runGetExternalVolumes() error = %v", err)
		}
		if len(client.usableReqs) != 2 {
			t.Fatalf("ListUsableExternalVolumes calls = %d, want 2", len(client.usableReqs))
		}
		if client.usableReqs[0].GetAtespace().GetName() != "team-b" || client.usableReqs[1].GetOptions().GetPageToken() != "page-2" {
			t.Errorf("unexpected requests: %v", client.usableReqs)
		}
		for _, want := range []string{"ATESPACE", "NAME", "team-a", "shared", "team-b", "owned"} {
			if !strings.Contains(out.String(), want) {
				t.Errorf("output missing %q:\n%s", want, out.String())
			}
		}
	})

	t.Run("empty", func(t *testing.T) {
		t.Parallel()
		client := &fakeExternalVolumeClient{
			usablePages: []*ateapi.ListUsableExternalVolumesResponse{{}},
		}
		var out bytes.Buffer
		if err := runGetExternalVolumes(t.Context(), client, &out, "table", "", "team-b", nil); err != nil {
			t.Fatalf("runGetExternalVolumes() error = %v", err)
		}
		if !strings.Contains(out.String(), "ATESPACE") {
			t.Errorf("output missing header:\n%s", out.String())
		}
	})

	t.Run("rpc error", func(t *testing.T) {
		t.Parallel()
		client := &fakeExternalVolumeClient{
			usableErr: status.Error(codes.PermissionDenied, "denied"),
		}
		var out bytes.Buffer
		if err := runGetExternalVolumes(t.Context(), client, &out, "table", "", "team-b", nil); err == nil || !strings.Contains(err.Error(), "denied") {
			t.Fatalf("runGetExternalVolumes() error = %v, want permission denied", err)
		}
	})
}
