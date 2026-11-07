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

package imagecache

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
)

// TestValidateImageVolumeName pins which names setupImageVolumes will build a
// mount point from. The table is the decision; the assertion under it is why
// the decision matters, that an accepted name is always a direct child of the
// bundle's volumes/ directory.
func TestValidateImageVolumeName(t *testing.T) {
	const bundle = "/var/lib/ate/bundles/b1"
	volumes := filepath.Join(bundle, "volumes")

	for _, tc := range []struct {
		name  string
		valid bool
	}{
		{name: "agent", valid: true},
		{name: "my-volume-1", valid: true},
		// Dots are ordinary characters inside a path element.
		{name: "..foo", valid: true},
		{name: "foo..", valid: true},

		{name: "", valid: false},
		// "." resolves to volumes/ itself, which holds every other volume's
		// mount point in the bundle.
		{name: ".", valid: false},
		{name: "..", valid: false},
		{name: "../../../etc", valid: false},
		// A separator nests the mount somewhere below volumes/ instead; an
		// absolute or dot-prefixed form is cleaned by filepath.Join into a
		// different volume than the one named. Neither escapes the bundle,
		// but neither is the directory the caller asked for either.
		{name: "a/b", valid: false},
		{name: "./agent", valid: false},
		{name: "agent/", valid: false},
		{name: "/etc", valid: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := validateImageVolumeName(tc.name)
			if got := err == nil; got != tc.valid {
				t.Fatalf("validateImageVolumeName(%q) error = %v, want valid: %t", tc.name, err, tc.valid)
			}
			if !tc.valid {
				return
			}
			if got := ImageVolumeMountPath(bundle, tc.name); filepath.Dir(got) != volumes {
				t.Errorf("ImageVolumeMountPath(%q) = %q, want a direct child of %q", tc.name, got, volumes)
			}
		})
	}
}

// TestImageVolumeMountPathEscapesOnTraversal records the behavior the check
// above exists to prevent: without it, the mount point leaves the bundle
// entirely, and setupImageVolumes would MkdirAll, unmount and mount over it.
func TestImageVolumeMountPathEscapesOnTraversal(t *testing.T) {
	const bundle = "/var/lib/ate/bundles/b1"
	if got, want := ImageVolumeMountPath(bundle, "../../../etc"), "/var/lib/ate/etc"; got != want {
		t.Fatalf("ImageVolumeMountPath(%q, %q) = %q, want %q", bundle, "../../../etc", got, want)
	}
	if got, want := ImageVolumeMountPath(bundle, "."), filepath.Join(bundle, "volumes"); got != want {
		t.Fatalf("ImageVolumeMountPath(%q, %q) = %q, want %q", bundle, ".", got, want)
	}
}

func TestOverlaySpecRoundTrip(t *testing.T) {
	bundle := t.TempDir()
	in := &OverlaySpec{
		ImageRef:  "registry.example/app:1",
		LeaseID:   "actor-1/app",
		Layers:    []string{"/cache/layers/sha256/aaa", "/cache/layers/sha256/bbb"},
		ExtraDirs: []string{"/run/ate"},
		ImageVolumes: []ImageVolumeOverlay{{
			Name:     "models",
			ImageRef: "registry.example/models:1",
			LeaseID:  "actor-1/app/models",
			Layers:   []string{"/cache/layers/sha256/ccc"},
		}},
	}
	if err := WriteSpec(bundle, in); err != nil {
		t.Fatalf("WriteSpec: %v", err)
	}
	out, err := ReadSpec(bundle)
	if err != nil {
		t.Fatalf("ReadSpec: %v", err)
	}
	if out == nil {
		t.Fatalf("ReadSpec returned nil for a bundle with a spec")
		return // unreachable; makes the non-nil-ness explicit to static analysis
	}
	if diff := cmp.Diff(in, out); diff != "" {
		t.Errorf("ReadSpec mismatch (-want +got):\n%s", diff)
	}
}

// A bundle without a spec (e.g. prepared by a pre-imagecache atelet) reads
// as nil-and-no-error: the consumer must leave its rootfs untouched.
func TestReadSpec_Absent(t *testing.T) {
	spec, err := ReadSpec(t.TempDir())
	if err != nil {
		t.Fatalf("ReadSpec: %v", err)
	}
	if spec != nil {
		t.Errorf("ReadSpec = %+v, want nil for a bundle without a spec", spec)
	}
}

func TestReadSpec_UnknownVersion(t *testing.T) {
	bundle := t.TempDir()
	if err := os.WriteFile(filepath.Join(bundle, OverlaySpecFileName), []byte(`{"version":99}`), 0o600); err != nil {
		t.Fatalf("writing spec: %v", err)
	}
	if _, err := ReadSpec(bundle); err == nil {
		t.Errorf("ReadSpec accepted an unknown spec version")
	}
}

func TestOverlayLowerDirs(t *testing.T) {
	t.Run("reverses to top-first", func(t *testing.T) {
		got := overlayLowerDirs([]string{"/c/base", "/c/top"})
		want := []string{"/c/top/fs", "/c/base/fs"}
		if !slices.Equal(got, want) {
			t.Errorf("got %q, want %q", got, want)
		}
	})

	// Images can list the same layer at several positions (repeated
	// identical build steps produce identical diffids). overlayfs rejects a
	// repeated lowerdir with ELOOP, so duplicates must collapse to the
	// topmost occurrence. Regression test for the "too many levels of
	// symbolic links" mount failure.
	t.Run("deduplicates repeated layers keeping topmost", func(t *testing.T) {
		got := overlayLowerDirs([]string{"/c/base", "/c/dup", "/c/dup", "/c/top"})
		want := []string{"/c/top/fs", "/c/dup/fs", "/c/base/fs"}
		if !slices.Equal(got, want) {
			t.Errorf("got %q, want %q", got, want)
		}
	})
}

func TestCreateExtraDirs(t *testing.T) {
	t.Run("creates target inside rootfs", func(t *testing.T) {
		root := t.TempDir()
		if err := createExtraDirs(root, []string{"/run/ate"}); err != nil {
			t.Fatalf("createExtraDirs: %v", err)
		}
		info, err := os.Stat(filepath.Join(root, "run", "ate"))
		if err != nil {
			t.Fatalf("extra dir not created in rootfs: %v", err)
		}
		if !info.IsDir() {
			t.Errorf("extra dir must be a directory to host the identity bind mount")
		}
	})

	t.Run("refuses symlink escaping the rootfs", func(t *testing.T) {
		root := t.TempDir()
		outside := t.TempDir()
		// A malicious image could ship /run as a symlink pointing out of the
		// rootfs; os.Root must refuse to follow it.
		if err := os.Symlink(outside, filepath.Join(root, "run")); err != nil {
			t.Fatalf("planting symlink: %v", err)
		}
		if err := createExtraDirs(root, []string{"/run/ate"}); err == nil {
			t.Errorf("expected error when /run escapes the rootfs, got nil")
		}
		// Nothing may be created through the escaping symlink.
		if entries, err := os.ReadDir(outside); err != nil {
			t.Errorf("reading outside dir: %v", err)
		} else if len(entries) != 0 {
			t.Errorf("write escaped the rootfs: %s is not empty (%d entries)", outside, len(entries))
		}
	})

	t.Run("refuses parent traversal", func(t *testing.T) {
		root := t.TempDir()
		if err := createExtraDirs(root, []string{"/../escape"}); err == nil {
			t.Errorf("expected error for a parent-traversal extra dir, got nil")
		}
	})
}

func TestSpecImageDigestCompat(t *testing.T) {
	dir := t.TempDir()
	// Round trip with the new field.
	if err := WriteSpec(dir, &OverlaySpec{ImageDigest: "sha256:" + strings.Repeat("ef", 32), Layers: []string{"/pool/layers/sha256/aa"}}); err != nil {
		t.Fatalf("WriteSpec: %v", err)
	}
	spec, err := ReadSpec(dir)
	if err != nil || spec == nil {
		t.Fatalf("ReadSpec: %v, %v", spec, err)
	}
	if want := "sha256:" + strings.Repeat("ef", 32); spec.ImageDigest != want {
		t.Errorf("ImageDigest = %q, want %q", spec.ImageDigest, want)
	}

	// A spec written by an older atelet (no imageDigest) still parses.
	old, err := json.Marshal(map[string]any{"version": 1, "layers": []string{"/pool/layers/sha256/bb"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, OverlaySpecFileName), old, 0o600); err != nil {
		t.Fatal(err)
	}
	spec, err = ReadSpec(dir)
	if err != nil || spec == nil {
		t.Fatalf("ReadSpec(old): %v, %v", spec, err)
	}
	if spec.ImageDigest != "" {
		t.Errorf("old spec ImageDigest = %q, want empty", spec.ImageDigest)
	}
}

func TestWriteSpecLeavesNoTempFiles(t *testing.T) {
	dir := t.TempDir()
	if err := WriteSpec(dir, &OverlaySpec{Layers: []string{"/pool/layers/sha256/aa"}}); err != nil {
		t.Fatalf("WriteSpec: %v", err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if e.Name() != OverlaySpecFileName {
			t.Errorf("unexpected file left in bundle: %q", e.Name())
		}
	}
}
