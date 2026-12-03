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
	"archive/tar"
	"bytes"
	"context"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	v1 "github.com/google/go-containerregistry/pkg/v1"
	"golang.org/x/sys/unix"
)

// backdate shifts path's mtime age into the past.
func backdate(t *testing.T, path string, age time.Duration) {
	t.Helper()
	past := time.Now().Add(-age)
	if err := os.Chtimes(path, past, past); err != nil {
		t.Fatalf("backdating %q: %v", path, err)
	}
}

func mustEnsure(t *testing.T, s *Store, ref string) *Image {
	t.Helper()
	img, err := s.EnsureImage(context.Background(), ref)
	if err != nil {
		t.Fatalf("EnsureImage(%q): %v", ref, err)
	}
	return img
}

func TestLayerSizeRecordedAndBackfilled(t *testing.T) {
	_, host := newTestRegistry(t)
	ref := host + "/test/sized:latest"
	pushImage(t, ref, v1.Config{}, layerFromEntries(t, []tarEntry{
		{name: "data", typeflag: tar.TypeReg, mode: 0o644, body: strings.Repeat("x", 4096)},
	}))

	store := newTestStore(t)
	img := mustEnsure(t, store, ref)

	// The tar-stream size is still written, for older atelets.
	if _, err := os.Stat(filepath.Join(img.LayerDirs[0], layerSizeFileName)); err != nil {
		t.Fatalf("size file not written at unpack: %v", err)
	}
	sizePath := filepath.Join(img.LayerDirs[0], layerAllocatedFileName)
	if _, err := os.Stat(sizePath); err != nil {
		t.Fatalf("allocated file not written at unpack: %v", err)
	}
	recorded, err := store.layerSize(img.LayerDirs[0])
	if err != nil {
		t.Fatalf("layerSize: %v", err)
	}
	if recorded < 4096 {
		t.Errorf("recorded size = %d, want >= 4096 (content bytes)", recorded)
	}

	// Backfill: delete the allocated file (simulating a layer from an older
	// atelet) and backdate the dir, since the delete itself bumps its mtime.
	if err := os.Remove(sizePath); err != nil {
		t.Fatal(err)
	}
	backdate(t, img.LayerDirs[0], time.Hour)
	before, _ := os.Stat(img.LayerDirs[0])
	refilled, err := store.layerSize(img.LayerDirs[0])
	if err != nil {
		t.Fatalf("layerSize backfill: %v", err)
	}
	if refilled != recorded {
		t.Errorf("backfilled size = %d, want %d (the size recorded at unpack)", refilled, recorded)
	}
	if _, err := os.Stat(sizePath); err != nil {
		t.Errorf("backfill did not rewrite the size file: %v", err)
	}
	after, _ := os.Stat(img.LayerDirs[0])
	if !after.ModTime().After(before.ModTime()) {
		t.Errorf("backfill must bump the layer dir mtime (not restore it — a restore could rewind a concurrent reuse-touch): %v -> %v", before.ModTime(), after.ModTime())
	}

	// Corrupt size file: healed the same way as a missing one.
	if err := os.WriteFile(sizePath, []byte("not-a-number\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	repaired, err := store.layerSize(img.LayerDirs[0])
	if err != nil {
		t.Fatalf("layerSize on corrupt size file: %v", err)
	}
	if repaired < 4096 {
		t.Errorf("layerSize = %d, want >= 4096: corrupt file not healed by backfill", repaired)
	}
	if b, _ := os.ReadFile(sizePath); strings.TrimSpace(string(b)) == "not-a-number" {
		t.Error("backfill did not overwrite the corrupt size file")
	}

	if total, err := store.CacheSize(); err != nil || total < refilled {
		t.Errorf("CacheSize() = %d, %v; want >= %d", total, err, refilled)
	}
}

func TestEnsureImageHitTouchesRecord(t *testing.T) {
	_, host := newTestRegistry(t)
	ref := host + "/test/touch:latest"
	pushImage(t, ref, v1.Config{}, layerFromEntries(t, []tarEntry{
		{name: "f", typeflag: tar.TypeReg, mode: 0o644, body: "hi"},
	}))

	store := newTestStore(t)
	img := mustEnsure(t, store, ref)

	recPath := store.recordPath(img.Digest)
	backdate(t, recPath, time.Hour)
	stale, _ := os.Stat(recPath)

	mustEnsure(t, store, ref) // cache hit
	fresh, _ := os.Stat(recPath)
	if !fresh.ModTime().After(stale.ModTime()) {
		t.Errorf("cache hit did not advance record mtime: %v -> %v", stale.ModTime(), fresh.ModTime())
	}
}

func TestLayerSizeBackfillSkipsUnreadableDirs(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root with CAP_DAC_READ_SEARCH can list mode-0111 dirs")
	}
	store := newTestStore(t)

	dir := filepath.Join(store.layersDir(), strings.Repeat("11", 32))
	fsDir := filepath.Join(dir, layerFSDirName)
	readable := filepath.Join(fsDir, "usr")
	inner := filepath.Join(fsDir, "opt", "secret")
	for _, d := range []string{readable, inner} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(readable, "blob"), make([]byte, 4096), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(inner, "blob"), make([]byte, 8192), 0o644); err != nil {
		t.Fatal(err)
	}
	// A layer that ships a search-only dir, as some distro images do.
	if err := os.Chmod(inner, 0o111); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(inner, 0o700) })

	// The contract is "never abort, count what is countable": the 0111
	// content cannot be enumerated without CAP_DAC_READ_SEARCH (atelet
	// drops it), and chmod'ing the shared pool would change metadata
	// running actors see through overlayfs. Under-counting is the correct
	// outcome; aborting would make CacheSize credit the layer nothing.
	got, err := store.layerSize(dir)
	if err != nil {
		t.Errorf("layerSize aborted on a layer with an unreadable subdir: %v", err)
	}
	if got < 4096 {
		t.Errorf("layerSize = %d, want >= 4096: readable content was not counted", got)
	}

	// The size file must still be written, so the walk happens once ever.
	if _, err := os.Stat(filepath.Join(dir, layerAllocatedFileName)); err != nil {
		t.Errorf("backfill did not persist an allocated file: %v", err)
	}
	total, err := store.CacheSize()
	if err != nil {
		t.Fatalf("CacheSize: %v", err)
	}
	if total < 4096 {
		t.Errorf("CacheSize = %d, want >= 4096: layer omitted from the pool total", total)
	}
}

// unpackAllocated unpacks entries into a fresh dir and returns the allocated
// bytes unpackLayer reports.
func unpackAllocated(t *testing.T, entries []tarEntry) int64 {
	t.Helper()
	dir := t.TempDir()
	// Plain os.RemoveAll (t.TempDir's cleanup) can't delete under a 0111 dir.
	t.Cleanup(func() {
		if err := RemoveAllWritable(dir); err != nil {
			t.Errorf("RemoveAllWritable: %v", err)
		}
	})
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	_, allocated, err := unpackLayer(context.Background(), bytes.NewReader(buildTar(t, entries)), root)
	if err != nil {
		t.Fatalf("unpackLayer: %v", err)
	}
	return allocated
}

func TestUnpackRecordsAllocatedBytes(t *testing.T) {
	body := strings.Repeat("x", 64<<10)
	base := unpackAllocated(t, []tarEntry{
		{name: "a", typeflag: tar.TypeReg, body: body},
	})
	if base < int64(len(body)) {
		t.Fatalf("allocated = %d, want >= %d", base, len(body))
	}

	for _, tc := range []struct {
		name      string
		linuxOnly bool
		entries   []tarEntry
		want      []tarEntry
	}{{
		name: "hardlink counts once",
		entries: []tarEntry{
			{name: "a", typeflag: tar.TypeReg, body: body},
			{name: "b", typeflag: tar.TypeLink, linkname: "a"},
		},
		want: []tarEntry{{name: "a", typeflag: tar.TypeReg, body: body}},
	}, {
		name: "replaced entry not counted",
		entries: []tarEntry{
			{name: "a", typeflag: tar.TypeReg, body: strings.Repeat("y", 1<<20)},
			{name: "a", typeflag: tar.TypeReg, body: body},
		},
		want: []tarEntry{{name: "a", typeflag: tar.TypeReg, body: body}},
	}, {
		name: "unreadable dir counted",
		entries: []tarEntry{
			{name: "d/", typeflag: tar.TypeDir, mode: 0o111},
			{name: "d/a", typeflag: tar.TypeReg, body: body},
		},
		want: []tarEntry{
			{name: "d/", typeflag: tar.TypeDir},
			{name: "d/a", typeflag: tar.TypeReg, body: body},
		},
	}, {
		name:      "non-UTF-8 dir counted",
		linuxOnly: true,
		entries: []tarEntry{
			{name: "caf\xe9/", typeflag: tar.TypeDir},
			{name: "caf\xe9/a", typeflag: tar.TypeReg, body: body},
		},
		want: []tarEntry{
			{name: "d/", typeflag: tar.TypeDir},
			{name: "d/a", typeflag: tar.TypeReg, body: body},
		},
	}} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.linuxOnly && runtime.GOOS != "linux" {
				t.Skip("macOS filesystems reject names that are not valid UTF-8")
			}
			if got, want := unpackAllocated(t, tc.entries), unpackAllocated(t, tc.want); got != want {
				t.Errorf("allocated = %d, want %d", got, want)
			}
		})
	}
}

// statBlocks sums st_blocks * 512 over every entry under dir, counting each
// inode once, as a check on allocatedBytes that shares none of its code. It
// returns the totals for files and for directories.
func statBlocks(t *testing.T, dir string) (files, dirs int64) {
	t.Helper()
	seen := map[[2]uint64]bool{}
	err := filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		var stat unix.Stat_t
		if err := unix.Lstat(path, &stat); err != nil {
			return err
		}
		key := [2]uint64{uint64(stat.Dev), stat.Ino}
		if seen[key] {
			return nil
		}
		seen[key] = true
		if entry.IsDir() {
			dirs += stat.Blocks * 512
		} else {
			files += stat.Blocks * 512
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walking %q: %v", dir, err)
	}
	return files, dirs
}

// writeOneByteFiles writes count 1-byte files into dir, creating it.
func writeOneByteFiles(t *testing.T, dir string, count int) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	for i := range count {
		if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("f%d", i)), []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

// TestAllocatedBytesCountsBlocks checks that allocatedBytes counts allocated
// blocks, not file sizes. Each 1-byte file takes a whole block, so the
// allocated total is far above the bytes written.
func TestAllocatedBytesCountsBlocks(t *testing.T) {
	tests := []struct {
		name      string
		linuxOnly bool
		// build writes the tree and returns the bytes it wrote.
		build func(t *testing.T, dir string) int64
	}{{
		name: "many 1-byte files",
		build: func(t *testing.T, dir string) int64 {
			writeOneByteFiles(t, dir, 200)
			return 200
		},
	}, {
		name: "nested directories",
		build: func(t *testing.T, dir string) int64 {
			for i := range 50 {
				writeOneByteFiles(t, filepath.Join(dir, fmt.Sprintf("d%d", i), "sub"), 1)
			}
			return 50
		},
	}, {
		name:      "non-UTF-8 directory",
		linuxOnly: true,
		build: func(t *testing.T, dir string) int64 {
			writeOneByteFiles(t, filepath.Join(dir, "caf\xe9"), 100)
			return 100
		},
	}}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if tc.linuxOnly && runtime.GOOS != "linux" {
				t.Skip("macOS filesystems reject names that are not valid UTF-8")
			}
			dir := t.TempDir()
			written := tc.build(t, dir)
			root, err := os.OpenRoot(dir)
			if err != nil {
				t.Fatal(err)
			}
			defer root.Close()

			got, complete := allocatedBytes(root)
			if !complete {
				t.Error("allocatedBytes reported a skipped entry, want none")
			}
			files, dirs := statBlocks(t, dir)
			if got != files+dirs {
				t.Errorf("allocatedBytes = %d, want %d (files %d + directories %d)", got, files+dirs, files, dirs)
			}
			if got <= written {
				t.Errorf("allocatedBytes = %d, want more than the %d bytes written", got, written)
			}
			if dirs == 0 {
				t.Log("this filesystem allocates no blocks for directories, so directory blocks aren't checked")
			} else if got-files != dirs {
				t.Errorf("directory blocks counted = %d, want %d", got-files, dirs)
			}
		})
	}
}

// TestAllocatedBytesReportsSkips checks that an entry the walk can't read
// makes it report an incomplete total, so unpack leaves the size to the
// backfill instead of saving a short one.
func TestAllocatedBytesReportsSkips(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root reads directories without read permission")
	}
	dir := t.TempDir()
	writeOneByteFiles(t, filepath.Join(dir, "locked"), 10)
	files, dirs := statBlocks(t, dir)
	if err := os.Chmod(filepath.Join(dir, "locked"), 0o111); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(filepath.Join(dir, "locked"), 0o755) })
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	got, complete := allocatedBytes(root)
	if complete {
		t.Error("allocatedBytes reported a complete walk past an unreadable directory")
	}
	if got >= files+dirs {
		t.Errorf("allocatedBytes = %d, want less than the full %d, since the locked files are skipped", got, files+dirs)
	}
}
