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

package snapshotter

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/containerd/containerd/api/types"
	"go.ate.dev/substrate/internal/imageprovider/plugin"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestExtractMountDir(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mounts []*types.Mount
		want   string
	}{
		{name: "none"},
		{
			name:   "bind",
			mounts: []*types.Mount{{Type: "bind", Source: "/snap/1/fs", Options: []string{"ro", "rbind"}}},
			want:   "/snap/1/fs",
		},
		{
			name:   "overlay view",
			mounts: []*types.Mount{{Type: "overlay", Source: "overlay", Options: []string{"lowerdir=/snap/2/fs:/snap/1/fs"}}},
			want:   "/snap/2/fs",
		},
		{
			name:   "overlay active",
			mounts: []*types.Mount{{Type: "overlay", Source: "overlay", Options: []string{"workdir=/snap/3/work", "upperdir=/snap/3/fs", "lowerdir=/snap/1/fs"}}},
			want:   "/snap/1/fs",
		},
		{
			name:   "bind by option",
			mounts: []*types.Mount{{Source: "/snap/1/fs", Options: []string{"ro", "rbind"}}},
			want:   "/snap/1/fs",
		},
		{
			name: "bind with empty source continues to next mount",
			mounts: []*types.Mount{
				{Type: "bind", Source: "", Options: []string{"ro", "rbind"}},
				{Type: "bind", Source: "/snap/2/fs", Options: []string{"ro", "rbind"}},
			},
			want: "/snap/2/fs",
		},
		{
			name:   "overlay lowerdir+",
			mounts: []*types.Mount{{Type: "overlay", Source: "overlay", Options: []string{"lowerdir+=/snap/a:b/fs", "lowerdir+=/snap/1/fs"}}},
			want:   "/snap/a:b/fs",
		},
		{
			name:   "overlay empty lowerdir+ skips to next",
			mounts: []*types.Mount{{Type: "overlay", Source: "overlay", Options: []string{"lowerdir+=", "lowerdir+=/snap/2/fs"}}},
			want:   "/snap/2/fs",
		},
		{name: "overlay escaped colon", mounts: []*types.Mount{{Type: "overlay", Source: "overlay", Options: []string{`lowerdir=/snap/a\:b/fs:/snap/1/fs`}}}},
		{name: "overlay without lowerdir", mounts: []*types.Mount{{Type: "overlay", Source: "overlay"}}},
		{name: "block image", mounts: []*types.Mount{{Type: "erofs", Source: "/snap/1/layer.erofs", Options: []string{"ro"}}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := ExtractMountDir(tc.mounts); got != tc.want {
				t.Errorf("ExtractMountDir = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestStandardCRILayerLabels(t *testing.T) {
	digests := []string{"sha256:l0", "sha256:l1", "sha256:l2"}
	got := StandardCRILayerLabels("example.com/app@sha256:m", "sha256:m", digests, 1, "sha256:c1")
	want := map[string]string{
		"containerd.io/snapshot/remote":              "true",
		"containerd.io/snapshot.ref":                 "sha256:c1",
		"containerd.io/snapshot/cri.image-ref":       "example.com/app@sha256:m",
		"containerd.io/snapshot/cri.manifest-digest": "sha256:m",
		"containerd.io/snapshot/cri.layer-digest":    "sha256:l1",
		"containerd.io/snapshot/cri.image-layers":    "sha256:l1,sha256:l2",
	}
	if len(got) != len(want) {
		t.Errorf("labels = %v, want %v", got, want)
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("label %s = %q, want %q", k, got[k], v)
		}
	}
}

// The image-layers label stays within containerd's label limit.
func TestStandardCRILayerLabelsManyLayers(t *testing.T) {
	var digests []string
	for i := range 100 {
		digests = append(digests, fmt.Sprintf("sha256:%064d", i))
	}
	got := StandardCRILayerLabels("example.com/app@sha256:m", "sha256:m", digests, 0, "sha256:c0")[imageLayersLabel]
	if len(imageLayersLabel)+len(got) > maxLabelSize {
		t.Errorf("label is %d bytes, want at most %d", len(imageLayersLabel)+len(got), maxLabelSize)
	}
	if all := strings.Join(digests, ","); !strings.HasPrefix(all, got+",") {
		t.Errorf("label = %q, want a prefix of the layers ending at a digest", got)
	}
}

func TestSnapshotHelpers(t *testing.T) {
	diffIDs := []string{"sha256:1111111111111111111111111111111111111111111111111111111111111111"}
	chainID := plugin.ComputeChainIDs(diffIDs)[0].ChainID
	f := newFakeSnapshotsClient(t, diffIDs)
	ctx := t.Context()

	if ok, err := HasSnapshot(ctx, f, "snap", chainID); err != nil || ok {
		t.Fatalf("HasSnapshot before commit = (%v, %v), want (false, nil)", ok, err)
	}
	f.active[chainID] = true
	if ok, err := HasSnapshot(ctx, f, "snap", chainID); err == nil || ok {
		t.Fatalf("HasSnapshot of an active snapshot = (%v, %v), want an error", ok, err)
	}
	f.committed[chainID] = true
	if ok, err := HasSnapshot(ctx, f, "snap", chainID); err != nil || !ok {
		t.Fatalf("HasSnapshot after commit = (%v, %v), want (true, nil)", ok, err)
	}

	mounts, err := ViewLayerMounts(ctx, f, "snap", "view-0", chainID)
	if err != nil {
		t.Fatalf("ViewLayerMounts: %v", err)
	}
	if got := ExtractMountDir(mounts); got != f.mountDirs[chainID] {
		t.Errorf("view mount dir = %q, want %q", got, f.mountDirs[chainID])
	}

	RemoveSnapshot(ctx, f, "snap", "view-0")
	if got := f.removed(); !slices.Equal(got, []string{"view-0"}) {
		t.Errorf("removed keys = %v, want [view-0]", got)
	}
	if f.lastRemoveDeadline.IsZero() || time.Until(f.lastRemoveDeadline) > cleanupTimeout+time.Second {
		t.Errorf("RemoveSnapshot deadline = %v, want bounded within %s", f.lastRemoveDeadline, cleanupTimeout)
	}
}

// A failed view is removed even when the context is canceled, but not when
// the key was already there.
func TestViewLayerMountsCleanup(t *testing.T) {
	for _, tc := range []struct {
		name        string
		viewErr     error
		wantRemoved []string
	}{
		{name: "failed view", viewErr: status.Error(codes.Canceled, "canceled"), wantRemoved: []string{"view-0"}},
		{name: "existing key", viewErr: status.Error(codes.AlreadyExists, "exists")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFakeSnapshotsClient(t, nil)
			f.viewErr = tc.viewErr
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			if _, err := ViewLayerMounts(ctx, f, "snap", "view-0", "sha256:c0"); err == nil {
				t.Fatal("ViewLayerMounts succeeded, want error")
			}
			if got := f.removed(); !slices.Equal(got, tc.wantRemoved) {
				t.Errorf("removed keys = %v, want %v", got, tc.wantRemoved)
			}
		})
	}
}
