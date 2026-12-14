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
	"maps"
	"slices"
	"strings"
	"testing"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/preview"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

const (
	testAtespace = "test-atespace"
)

const (
	// someActorUID stands in for the UID the store assigns an Actor, for tests
	// that need a well-formed snapshot URI but never exercise who owns it. Those
	// seed their Actor in a single call, before a real UID exists.
	someActorUID = "6b1f9d0c-4a2e-4d38-9c77-5e0a1b2c3d4e"
)

// assertValidate checks validate against want with no preview gates enabled.
// Then, for each entry in wantWithPreview, it enables the gates the key names
// and checks validate against that entry's errors. Only cases that set fields
// behind a preview gate need wantWithPreview.
func assertValidate(t *testing.T, validate func(*preview.Gates) field.ErrorList, want field.ErrorList, wantWithPreview map[string]field.ErrorList) {
	t.Helper()
	assertValidateErr(t, validate(previewForTest(t, "")), want)
	for _, gates := range slices.Sorted(maps.Keys(wantWithPreview)) {
		t.Run("preview="+gates, func(t *testing.T) {
			t.Helper()
			assertValidateErr(t, validate(previewForTest(t, gates)), wantWithPreview[gates])
		})
	}
}

// previewForTest returns the preview gates named by gates, a --preview value
// such as "ALL". An empty value enables none.
func previewForTest(t *testing.T, gates string) *preview.Gates {
	t.Helper()
	var values []string
	if gates != "" {
		values = strings.Split(gates, ",")
	}
	return preview.NewForTest(t, values...)
}

func selectorLabelsOfSize(n int) map[string]string {
	labels := make(map[string]string, n)
	for i := 0; i < n; i++ {
		labels[fmt.Sprintf("k%d", i)] = "v"
	}
	return labels
}

func assertValidateErr(t *testing.T, got field.ErrorList, want field.ErrorList) {
	t.Helper()
	field.ErrorMatcher{}.ByType().ByField().ByOrigin().Test(t, want, got)
}

func capabilityTokens(n int) []string {
	out := make([]string, n)
	for i := range n {
		out[i] = fmt.Sprintf("cap-%d-v1", i)
	}
	return out
}

func TestValidateSnapshotCapabilities(t *testing.T) {
	reqPath := field.NewPath("capabilities", "required")
	tests := []struct {
		name string
		caps *ateapi.SnapshotCapabilities
		want field.ErrorList
	}{
		{
			name: "nil capabilities",
			caps: nil,
		},
		{
			name: "empty capabilities",
			caps: &ateapi.SnapshotCapabilities{},
		},
		{
			name: "valid capabilities",
			caps: &ateapi.SnapshotCapabilities{Required: []string{"erofs-v1", "block-vol-v2"}},
		},
		{
			name: "at maxItems bound",
			caps: &ateapi.SnapshotCapabilities{Required: capabilityTokens(64)},
		},
		{
			name: "too many items",
			caps: &ateapi.SnapshotCapabilities{Required: capabilityTokens(65)},
			want: field.ErrorList{field.TooMany(reqPath, 65, 64).WithOrigin("maxItems")},
		},
		{
			name: "duplicate token",
			caps: &ateapi.SnapshotCapabilities{Required: []string{"erofs-v1", "erofs-v1"}},
			want: field.ErrorList{field.Duplicate(reqPath.Index(1), nil)},
		},
		{
			name: "empty token",
			caps: &ateapi.SnapshotCapabilities{Required: []string{""}},
			want: field.ErrorList{
				field.Invalid(reqPath.Index(0), nil, "").WithOrigin("format=k8s-short-name"),
			},
		},
		{
			name: "invalid short name token",
			caps: &ateapi.SnapshotCapabilities{Required: []string{"Bad_Cap"}},
			want: field.ErrorList{field.Invalid(reqPath.Index(0), nil, "").WithOrigin("format=k8s-short-name")},
		},
	}

	gates := preview.NewForTest(t)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertValidateErr(t, ValidateSnapshotCapabilities(context.Background(), gates, tt.caps), tt.want)
		})
	}
}
