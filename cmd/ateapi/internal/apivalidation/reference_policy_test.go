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

package apivalidation

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/preview"
	"go.ate.dev/substrate/internal/resources"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

func validReferencePolicy() *ateapi.ReferencePolicy {
	return &ateapi.ReferencePolicy{
		Metadata:  &ateapi.ResourceMetadata{Atespace: testAtespace, Name: resources.SingletonName},
		Atespaces: []*ateapi.ObjectRef{{Name: "team-a"}, {Name: "team-b"}},
	}
}

func TestValidateCreateExternalVolumeReferencePolicyRequest(t *testing.T) {
	validReq := func() *ateapi.CreateExternalVolumeReferencePolicyRequest {
		return &ateapi.CreateExternalVolumeReferencePolicyRequest{
			ExternalVolume:  &ateapi.ObjectRef{Atespace: testAtespace, Name: "vol"},
			ReferencePolicy: validReferencePolicy(),
		}
	}
	atespacesPath := field.NewPath("reference_policy", "atespaces")
	tooMany := make([]*ateapi.ObjectRef, 1001)
	for i := range tooMany {
		tooMany[i] = &ateapi.ObjectRef{Name: fmt.Sprintf("as-%d", i)}
	}

	tests := []struct {
		name   string
		mutate func(*ateapi.CreateExternalVolumeReferencePolicyRequest)
		want   field.ErrorList
	}{{
		name:   "valid",
		mutate: func(*ateapi.CreateExternalVolumeReferencePolicyRequest) {},
	}, {
		name:   "missing external_volume",
		mutate: func(r *ateapi.CreateExternalVolumeReferencePolicyRequest) { r.ExternalVolume = nil },
		want:   field.ErrorList{field.Required(field.NewPath("external_volume"), "")},
	}, {
		name:   "missing external_volume atespace",
		mutate: func(r *ateapi.CreateExternalVolumeReferencePolicyRequest) { r.ExternalVolume.Atespace = "" },
		want:   field.ErrorList{field.Required(field.NewPath("external_volume", "atespace"), "")},
	}, {
		name:   "missing reference_policy",
		mutate: func(r *ateapi.CreateExternalVolumeReferencePolicyRequest) { r.ReferencePolicy = nil },
		want:   field.ErrorList{field.Required(field.NewPath("reference_policy"), "")},
	}, {
		name:   "wrong policy name",
		mutate: func(r *ateapi.CreateExternalVolumeReferencePolicyRequest) { r.ReferencePolicy.Metadata.Name = "other" },
		want: field.ErrorList{
			field.Invalid(field.NewPath("reference_policy", "metadata", "name"), "other", "").WithOrigin("format=ate-singleton-name"),
		},
	}, {
		name: "mismatched policy atespace",
		mutate: func(r *ateapi.CreateExternalVolumeReferencePolicyRequest) {
			r.ReferencePolicy.Metadata.Atespace = "other"
		},
		want: field.ErrorList{
			field.Invalid(field.NewPath("reference_policy", "metadata", "atespace"), "other", ""),
		},
	}, {
		name:   "nil atespaces",
		mutate: func(r *ateapi.CreateExternalVolumeReferencePolicyRequest) { r.ReferencePolicy.Atespaces = nil },
	}, {
		name: "empty atespaces",
		mutate: func(r *ateapi.CreateExternalVolumeReferencePolicyRequest) {
			r.ReferencePolicy.Atespaces = []*ateapi.ObjectRef{}
		},
	}, {
		name: "all_atespaces",
		mutate: func(r *ateapi.CreateExternalVolumeReferencePolicyRequest) {
			r.ReferencePolicy.Atespaces = nil
			r.ReferencePolicy.AllAtespaces = true
		},
	}, {
		name:   "all_atespaces with atespaces",
		mutate: func(r *ateapi.CreateExternalVolumeReferencePolicyRequest) { r.ReferencePolicy.AllAtespaces = true },
		want:   field.ErrorList{field.Forbidden(atespacesPath, "")},
	}, {
		name: "own atespace listed",
		mutate: func(r *ateapi.CreateExternalVolumeReferencePolicyRequest) {
			r.ReferencePolicy.Atespaces = append(r.ReferencePolicy.Atespaces, &ateapi.ObjectRef{Name: testAtespace})
		},
		want: field.ErrorList{field.Invalid(atespacesPath.Index(2).Child("name"), testAtespace, "")},
	}, {
		name:   "too many atespaces",
		mutate: func(r *ateapi.CreateExternalVolumeReferencePolicyRequest) { r.ReferencePolicy.Atespaces = tooMany },
		want:   field.ErrorList{field.TooMany(atespacesPath, 1001, 1000).WithOrigin("maxItems")},
	}, {
		name: "duplicate atespace",
		mutate: func(r *ateapi.CreateExternalVolumeReferencePolicyRequest) {
			r.ReferencePolicy.Atespaces = []*ateapi.ObjectRef{{Name: "team-a"}, {Name: "team-a"}}
		},
		want: field.ErrorList{field.Duplicate(atespacesPath.Index(1), nil)},
	}, {
		name: "atespace entry sets atespace",
		mutate: func(r *ateapi.CreateExternalVolumeReferencePolicyRequest) {
			r.ReferencePolicy.Atespaces[1].Atespace = "team-a"
		},
		want: field.ErrorList{field.Forbidden(atespacesPath.Index(1).Child("atespace"), "")},
	}, {
		name: "atespace entry missing name",
		mutate: func(r *ateapi.CreateExternalVolumeReferencePolicyRequest) {
			r.ReferencePolicy.Atespaces[0].Name = ""
		},
		want: field.ErrorList{field.Required(atespacesPath.Index(0).Child("name"), "")},
	}, {
		name: "invalid atespace entry name",
		mutate: func(r *ateapi.CreateExternalVolumeReferencePolicyRequest) {
			r.ReferencePolicy.Atespaces[0].Name = "Team A"
		},
		want: field.ErrorList{
			field.Invalid(atespacesPath.Index(0).Child("name"), nil, "").WithOrigin("format=k8s-short-name"),
		},
	}}
	gates := preview.NewForTest(t)
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := validReq()
			tc.mutate(req)
			assertValidateErr(t, ValidateCreateExternalVolumeReferencePolicyRequest(context.Background(), gates, req), tc.want)
		})
	}
}

func TestValidateUpdateExternalVolumeReferencePolicyRequest(t *testing.T) {
	validReq := func() *ateapi.UpdateExternalVolumeReferencePolicyRequest {
		return &ateapi.UpdateExternalVolumeReferencePolicyRequest{
			ExternalVolume:  &ateapi.ObjectRef{Atespace: testAtespace, Name: "vol"},
			ReferencePolicy: validReferencePolicy(),
		}
	}

	tests := []struct {
		name   string
		mutate func(*ateapi.UpdateExternalVolumeReferencePolicyRequest)
		want   field.ErrorList
	}{{
		name:   "valid",
		mutate: func(*ateapi.UpdateExternalVolumeReferencePolicyRequest) {},
	}, {
		name:   "missing external_volume",
		mutate: func(r *ateapi.UpdateExternalVolumeReferencePolicyRequest) { r.ExternalVolume = nil },
		want:   field.ErrorList{field.Required(field.NewPath("external_volume"), "")},
	}, {
		name: "mismatched policy atespace",
		mutate: func(r *ateapi.UpdateExternalVolumeReferencePolicyRequest) {
			r.ReferencePolicy.Metadata.Atespace = "other"
		},
		want: field.ErrorList{
			field.Invalid(field.NewPath("reference_policy", "metadata", "atespace"), "other", ""),
		},
	}, {
		name:   "empty atespaces",
		mutate: func(r *ateapi.UpdateExternalVolumeReferencePolicyRequest) { r.ReferencePolicy.Atespaces = nil },
	}, {
		name:   "all_atespaces with atespaces",
		mutate: func(r *ateapi.UpdateExternalVolumeReferencePolicyRequest) { r.ReferencePolicy.AllAtespaces = true },
		want:   field.ErrorList{field.Forbidden(field.NewPath("reference_policy", "atespaces"), "")},
	}}
	gates := preview.NewForTest(t)
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := validReq()
			tc.mutate(req)
			assertValidateErr(t, ValidateUpdateExternalVolumeReferencePolicyRequest(context.Background(), gates, req), tc.want)
		})
	}
}

func TestValidateGetExternalVolumeReferencePolicyRequest(t *testing.T) {
	tests := []struct {
		name string
		req  *ateapi.GetExternalVolumeReferencePolicyRequest
		want field.ErrorList
	}{{
		name: "valid",
		req: &ateapi.GetExternalVolumeReferencePolicyRequest{
			ExternalVolume: &ateapi.ObjectRef{Atespace: testAtespace, Name: "vol"},
			Name:           resources.SingletonName,
		},
	}, {
		name: "missing external_volume atespace",
		req: &ateapi.GetExternalVolumeReferencePolicyRequest{
			ExternalVolume: &ateapi.ObjectRef{Name: "vol"},
			Name:           resources.SingletonName,
		},
		want: field.ErrorList{field.Required(field.NewPath("external_volume", "atespace"), "")},
	}, {
		name: "wrong name",
		req: &ateapi.GetExternalVolumeReferencePolicyRequest{
			ExternalVolume: &ateapi.ObjectRef{Atespace: testAtespace, Name: "vol"},
			Name:           "other",
		},
		want: field.ErrorList{field.Invalid(field.NewPath("name"), "other", "").WithOrigin("format=ate-singleton-name")},
	}}
	gates := preview.NewForTest(t)
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assertValidateErr(t, ValidateGetExternalVolumeReferencePolicyRequest(context.Background(), gates, tc.req), tc.want)
		})
	}
}

func TestValidateDeleteExternalVolumeReferencePolicyRequest(t *testing.T) {
	tests := []struct {
		name string
		req  *ateapi.DeleteExternalVolumeReferencePolicyRequest
		want field.ErrorList
	}{{
		name: "valid",
		req: &ateapi.DeleteExternalVolumeReferencePolicyRequest{
			ExternalVolume: &ateapi.ObjectRef{Atespace: testAtespace, Name: "vol"},
			Name:           resources.SingletonName,
		},
	}, {
		name: "missing external_volume",
		req:  &ateapi.DeleteExternalVolumeReferencePolicyRequest{Name: resources.SingletonName},
		want: field.ErrorList{field.Required(field.NewPath("external_volume"), "")},
	}, {
		name: "missing name",
		req: &ateapi.DeleteExternalVolumeReferencePolicyRequest{
			ExternalVolume: &ateapi.ObjectRef{Atespace: testAtespace, Name: "vol"},
		},
		want: field.ErrorList{field.Required(field.NewPath("name"), "")},
	}}
	gates := preview.NewForTest(t)
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assertValidateErr(t, ValidateDeleteExternalVolumeReferencePolicyRequest(context.Background(), gates, tc.req), tc.want)
		})
	}
}

func TestValidateReferencePolicyUpdate(t *testing.T) {
	path := field.NewPath("reference_policy")
	tests := []struct {
		name      string
		mutate    func(*ateapi.ReferencePolicy)
		wantField string
	}{{
		name:   "new consumers",
		mutate: func(p *ateapi.ReferencePolicy) { p.Atespaces = []*ateapi.ObjectRef{{Name: "team-d"}} },
	}, {
		name:      "changed atespace",
		mutate:    func(p *ateapi.ReferencePolicy) { p.Metadata.Atespace = "other" },
		wantField: "reference_policy.metadata.atespace",
	}, {
		name:      "atespace set on an entry",
		mutate:    func(p *ateapi.ReferencePolicy) { p.Atespaces[0].Atespace = "team-a" },
		wantField: "reference_policy.atespaces[0].atespace",
	}}
	gates := preview.NewForTest(t)
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			oldVal := validReferencePolicy()
			newVal := validReferencePolicy()
			tc.mutate(newVal)
			errs := ValidateReferencePolicyUpdate(context.Background(), gates, path, newVal, oldVal)
			if tc.wantField == "" {
				if len(errs) != 0 {
					t.Errorf("ValidateReferencePolicyUpdate = %v, want no errors", errs)
				}
				return
			}
			if !slices.ContainsFunc(errs, func(e *field.Error) bool { return e.Field == tc.wantField }) {
				t.Errorf("ValidateReferencePolicyUpdate = %v, want an error on %s", errs, tc.wantField)
			}
		})
	}
}
