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

package main

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/containerd/containerd/api/types"
)

func TestExtractActiveMountDir(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mounts []*types.Mount
		want   string
	}{
		{name: "none"},
		{
			name:   "bind_rw",
			mounts: []*types.Mount{{Type: "bind", Source: "/snap/1/fs", Options: []string{"rw", "rbind"}}},
			want:   "/snap/1/fs",
		},
		{
			name:   "bind_default_rw",
			mounts: []*types.Mount{{Type: "rbind", Source: "/snap/1/fs", Options: []string{"rbind"}}},
			want:   "/snap/1/fs",
		},
		{
			name:   "bind_ro_rejected",
			mounts: []*types.Mount{{Type: "bind", Source: "/snap/1/fs", Options: []string{"ro", "rbind"}}},
			want:   "",
		},
		{
			name:   "overlay_view_rejected",
			mounts: []*types.Mount{{Type: "overlay", Source: "overlay", Options: []string{"lowerdir=/snap/2/fs:/snap/1/fs"}}},
			want:   "",
		},
		{
			name:   "overlay_active",
			mounts: []*types.Mount{{Type: "overlay", Source: "overlay", Options: []string{"workdir=/snap/3/work", "upperdir=/snap/3/fs", "lowerdir=/snap/1/fs"}}},
			want:   "/snap/3/fs",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := extractActiveMountDir(tc.mounts); got != tc.want {
				t.Errorf("extractActiveMountDir = %q, want %q", got, tc.want)
			}
		})
	}
}

type tarEntry struct {
	name     string
	typeflag byte
	mode     int64
	body     string
	linkname string
}

func entriesTar(t *testing.T, entries ...tarEntry) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	for _, e := range entries {
		mode := e.mode
		if mode == 0 {
			mode = 0o644
			if e.typeflag == tar.TypeDir {
				mode = 0o755
			}
		}
		hdr := &tar.Header{Name: e.name, Typeflag: e.typeflag, Mode: mode, Size: int64(len(e.body)), Linkname: e.linkname}
		if err := tw.WriteHeader(hdr); err != nil {
			t.Fatal(err)
		}
		if _, err := tw.Write([]byte(e.body)); err != nil {
			t.Fatal(err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	return &buf
}

func TestUnpackLayerTarToDir(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "old.txt"), []byte("lower"), 0o644); err != nil {
		t.Fatal(err)
	}
	r := entriesTar(t,
		tarEntry{name: "image/", typeflag: tar.TypeDir, mode: 0o555},
		tarEntry{name: "image/image.boot", typeflag: tar.TypeReg, body: "bootstrap"},
		tarEntry{name: "removed/", typeflag: tar.TypeDir},
		tarEntry{name: "removed/file", typeflag: tar.TypeReg, body: "gone"},
		tarEntry{name: ".wh.removed", typeflag: tar.TypeReg},
		tarEntry{name: "replaced", typeflag: tar.TypeReg, body: "was file"},
		tarEntry{name: "replaced/", typeflag: tar.TypeDir},
		tarEntry{name: "replaced/inside", typeflag: tar.TypeReg, body: "now dir"},
		tarEntry{name: ".wh.old.txt", typeflag: tar.TypeReg},
		tarEntry{name: "image/.wh..wh..opq", typeflag: tar.TypeReg},
	)
	if err := unpackLayerTarToDir(t.Context(), r, dir); err != nil {
		t.Fatalf("unpackLayerTarToDir: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(filepath.Join(dir, "image"), 0o755) })
	for path, want := range map[string]string{
		"image/image.boot": "bootstrap",
		"replaced/inside":  "now dir",
	} {
		got, err := os.ReadFile(filepath.Join(dir, path))
		if err != nil || string(got) != want {
			t.Errorf("%s = (%q, %v), want %q", path, got, err, want)
		}
	}
	if info, err := os.Stat(filepath.Join(dir, "image")); err != nil || info.Mode().Perm() != 0o555 {
		t.Errorf("image dir mode = (%o, %v), want 0555", info.Mode().Perm(), err)
	}
	for _, gone := range []string{"old.txt", "removed", ".wh.old.txt", "image/.wh..wh..opq"} {
		if _, err := os.Lstat(filepath.Join(dir, gone)); !os.IsNotExist(err) {
			t.Errorf("%s exists after unpack (err=%v), want removed", gone, err)
		}
	}
}

func TestUnpackLayerTarToDirRejectsUnsafeEntries(t *testing.T) {
	for _, tc := range []struct {
		name    string
		entries []tarEntry
	}{
		{
			name:    "parent_path",
			entries: []tarEntry{{name: "../evil", typeflag: tar.TypeReg, body: "x"}},
		},
		{
			name:    "rooted_parent_escape",
			entries: []tarEntry{{name: "/../../etc/passwd", typeflag: tar.TypeReg, body: "x"}},
		},
		{
			name:    "hardlink_rejected",
			entries: []tarEntry{{name: "link", typeflag: tar.TypeLink, linkname: "etc/hosts"}},
		},
		{
			name:    "symlink_rejected",
			entries: []tarEntry{{name: "image/image.boot", typeflag: tar.TypeSymlink, linkname: "hosts"}},
		},
		{
			name: "symlink_in_parent_escape",
			entries: []tarEntry{
				{name: "d", typeflag: tar.TypeSymlink, linkname: "."},
				{name: "d/d/d/d/d/d/d/d/image/image.boot", typeflag: tar.TypeSymlink, linkname: "../../../../../../../../../etc/shadow"},
			},
		},
		{
			name: "multihop_symlink_escape",
			entries: []tarEntry{
				{name: "a/b/c/d/e/f/g/h", typeflag: tar.TypeSymlink, linkname: "../../../../../../.."},
				{name: "image/image.boot", typeflag: tar.TypeSymlink, linkname: "../a/b/c/d/e/f/g/h/../../../../../../../../etc/shadow"},
			},
		},
		{
			name:    "char_device_rejected",
			entries: []tarEntry{{name: "dev/null", typeflag: tar.TypeChar}},
		},
		{
			name:    "fifo_rejected",
			entries: []tarEntry{{name: "pipe", typeflag: tar.TypeFifo}},
		},
		{
			name:    "empty_whiteout",
			entries: []tarEntry{{name: ".wh.", typeflag: tar.TypeReg}},
		},
		{
			name:    "subdir_empty_whiteout",
			entries: []tarEntry{{name: "sub/.wh.", typeflag: tar.TypeReg}},
		},
		{
			name:    "parent_whiteout",
			entries: []tarEntry{{name: "a/b/.wh...", typeflag: tar.TypeReg}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			parent := t.TempDir()
			dir := filepath.Join(parent, "root")
			if err := os.Mkdir(dir, 0o755); err != nil {
				t.Fatal(err)
			}
			if err := unpackLayerTarToDir(t.Context(), entriesTar(t, tc.entries...), dir); err == nil {
				t.Error("unpackLayerTarToDir succeeded, want error")
			}
			if _, err := os.Lstat(filepath.Join(parent, "evil")); !os.IsNotExist(err) {
				t.Errorf("entry written outside the target dir (err=%v)", err)
			}
		})
	}

	t.Run("context_canceled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		err := unpackLayerTarToDir(ctx, entriesTar(t, tarEntry{name: "image/image.boot", typeflag: tar.TypeReg, body: "x"}), t.TempDir())
		if !errors.Is(err, context.Canceled) {
			t.Errorf("unpackLayerTarToDir after cancel = %v, want context.Canceled", err)
		}
	})
}
