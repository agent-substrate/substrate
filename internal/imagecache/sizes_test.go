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
	"errors"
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

	// Simulate a layer from an older atelet. Delete the allocated file, then
	// backdate the dir, since the delete itself bumps its mtime.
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
	// Measuring writes nothing, so the layer stays evictable this pass.
	if _, err := os.Stat(sizePath); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("layerSize wrote the allocated file: %v, want it left to SaveMeasuredSizes", err)
	}
	if after, _ := os.Stat(img.LayerDirs[0]); !after.ModTime().Equal(before.ModTime()) {
		t.Errorf("layerSize changed the layer dir mtime: %v -> %v", before.ModTime(), after.ModTime())
	}
	store.SaveMeasuredSizes()
	if _, err := os.Stat(sizePath); err != nil {
		t.Errorf("SaveMeasuredSizes did not write the allocated file: %v", err)
	}
	// The save bumps the mtime and doesn't restore it. A restore could
	// rewind a concurrent reuse-touch.
	if after, _ := os.Stat(img.LayerDirs[0]); !after.ModTime().After(before.ModTime()) {
		t.Errorf("SaveMeasuredSizes left the layer dir mtime at %v, want it bumped", after.ModTime())
	}

	// A corrupt allocated file is healed the same way as a missing one.
	if err := os.WriteFile(sizePath, []byte("not-a-number\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	repaired, err := store.layerSize(img.LayerDirs[0])
	if err != nil {
		t.Fatalf("layerSize on a corrupt allocated file: %v", err)
	}
	store.SaveMeasuredSizes()
	if repaired < 4096 {
		t.Errorf("layerSize = %d, want >= 4096: corrupt file not healed by backfill", repaired)
	}
	if b, _ := os.ReadFile(sizePath); strings.TrimSpace(string(b)) == "not-a-number" {
		t.Error("the backfill did not overwrite the corrupt allocated file")
	}

	if total, err := store.CacheSize(); err != nil || total < refilled {
		t.Errorf("CacheSize() = %d, %v; want >= %d", total, err, refilled)
	}
}

func TestRecordedLayerSize(t *testing.T) {
	tests := []struct {
		name    string
		content string // empty means no file
		want    int64
		wantOK  bool
	}{
		{name: "recorded", content: "8192\n", want: 8192, wantOK: true},
		{name: "zero", content: "0\n", want: 0, wantOK: true},
		{name: "missing"},
		{name: "not a number", content: "not-a-number\n"},
		{name: "negative", content: "-100\n"},
		{name: "cut short", content: "81"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			if tc.content != "" {
				if err := os.WriteFile(filepath.Join(dir, layerAllocatedFileName), []byte(tc.content), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			got, ok, err := recordedLayerSize(dir)
			if err != nil {
				t.Fatalf("recordedLayerSize() error = %v", err)
			}
			if got != tc.want || ok != tc.wantOK {
				t.Errorf("recordedLayerSize() = %d, %t, want %d, %t", got, ok, tc.want, tc.wantOK)
			}
		})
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

	// The 0111 content can't be listed without CAP_DAC_READ_SEARCH, which
	// atelet drops, and chmod'ing the shared pool would change metadata
	// running actors see through overlayfs. So an unreadable directory is
	// the one skip the backfill keeps, as an under-count. Other failures
	// return an error (see TestLayerSizeDoesNotSaveFailedBackfill).
	got, err := store.layerSize(dir)
	if err != nil {
		t.Errorf("layerSize aborted on a layer with an unreadable subdir: %v", err)
	}
	if got < 4096 {
		t.Errorf("layerSize = %d, want >= 4096: readable content was not counted", got)
	}

	// The allocated file is still saved, so the walk happens once ever.
	store.SaveMeasuredSizes()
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
	if allocated == allocatedUnknown {
		t.Fatal("unpackLayer could not measure the tree")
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

// TestAllocatedBytesCountsBlocks checks that allocatedBytes sums allocated
// blocks. Each 1-byte file takes a whole block, so the total is far above
// the bytes written. Matching statBlocks also checks directory blocks on
// filesystems that allocate them.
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

			got, err := allocatedBytes(root)
			if err != nil {
				t.Errorf("allocatedBytes skipped an entry: %v", err)
			}
			files, dirs := statBlocks(t, dir)
			if got != files+dirs {
				t.Errorf("allocatedBytes = %d, want %d (files %d + directories %d)", got, files+dirs, files, dirs)
			}
			if got <= written {
				t.Errorf("allocatedBytes = %d, want more than the %d bytes written", got, written)
			}
		})
	}
}

// TestAllocatedBytesReportsUnreadableDirs checks that a directory the walk
// may not read comes back as a permission error with a low total. The
// backfill keeps that total, and unpack leaves the size to the backfill.
func TestAllocatedBytesReportsUnreadableDirs(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root reads directories without read permission")
	}
	dir := t.TempDir()
	locked := filepath.Join(dir, "locked")
	writeOneByteFiles(t, locked, 10)
	files, dirs := statBlocks(t, dir)
	if err := os.Chmod(locked, 0o111); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(locked, 0o755) })
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	got, err := allocatedBytes(root)
	if !errors.Is(err, fs.ErrPermission) {
		t.Errorf("allocatedBytes error = %v, want a permission error", err)
	}
	if got >= files+dirs {
		t.Errorf("allocatedBytes = %d, want less than the full %d, since the locked files are skipped", got, files+dirs)
	}
}

// TestLayerSizeDoesNotSaveFailedBackfill checks that a backfill that can't
// open the layer's tree saves nothing, so the next pass measures again
// instead of recording 0 for good.
func TestLayerSizeDoesNotSaveFailedBackfill(t *testing.T) {
	store := newTestStore(t)
	layerDir := t.TempDir() // no fs tree inside
	if _, err := store.layerSize(layerDir); err == nil {
		t.Error("layerSize = nil error for a layer whose tree can't be opened")
	}
	store.SaveMeasuredSizes()
	if _, err := os.Stat(filepath.Join(layerDir, layerAllocatedFileName)); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("allocated file after a failed backfill: %v, want none", err)
	}
}

// TestCacheSizeDoesNotVetoEviction checks the first pass after an upgrade.
// CacheSize measures a layer with no allocated file without writing, so the
// layer dir keeps its age and the same pass can evict it.
func TestCacheSizeDoesNotVetoEviction(t *testing.T) {
	_, host := newTestRegistry(t)
	ref := host + "/test/upgrade:latest"
	pushImage(t, ref, v1.Config{}, layerFromEntries(t, []tarEntry{
		{name: "data", typeflag: tar.TypeReg, mode: 0o644, body: strings.Repeat("u", 8192)},
	}))
	store := newTestStore(t)
	img := mustEnsure(t, store, ref)
	if err := os.Remove(filepath.Join(img.LayerDirs[0], layerAllocatedFileName)); err != nil {
		t.Fatal(err)
	}
	backdateStore(t, store, 3*time.Hour)

	total, err := store.CacheSize()
	if err != nil || total <= 0 {
		t.Fatalf("CacheSize = %d, %v, want the layer measured", total, err)
	}
	stats, err := store.EvictUnused(context.Background(), total, false)
	if err != nil {
		t.Fatalf("EvictUnused: %v", err)
	}
	if stats.EvictedLayers != 1 || stats.FreedBytes != total {
		t.Errorf("evicted %d layers, freed %d bytes, want 1 layer and %d bytes", stats.EvictedLayers, stats.FreedBytes, total)
	}
	store.SaveMeasuredSizes() // the layer is gone, so nothing is written
}

// TestDryRunUsesRememberedSizes checks that a dry run credits the size
// CacheSize remembered instead of walking the layer again. A dry run never
// saves, so without this every pass would walk every older layer.
func TestDryRunUsesRememberedSizes(t *testing.T) {
	_, host := newTestRegistry(t)
	ref := host + "/test/remembered:latest"
	pushImage(t, ref, v1.Config{}, layerFromEntries(t, []tarEntry{
		{name: "data", typeflag: tar.TypeReg, mode: 0o644, body: strings.Repeat("r", 8192)},
	}))
	store := newTestStore(t)
	img := mustEnsure(t, store, ref)
	if err := os.Remove(filepath.Join(img.LayerDirs[0], layerAllocatedFileName)); err != nil {
		t.Fatal(err)
	}
	backdateStore(t, store, 3*time.Hour)
	total, err := store.CacheSize()
	if err != nil || total <= 0 {
		t.Fatalf("CacheSize = %d, %v, want the layer measured", total, err)
	}
	// A walk now would find less, so FreedBytes shows which value was used.
	if err := os.Remove(filepath.Join(img.LayerDirs[0], layerFSDirName, "data")); err != nil {
		t.Fatal(err)
	}
	backdateStore(t, store, 3*time.Hour)
	stats, err := store.EvictUnused(context.Background(), total, true)
	if err != nil {
		t.Fatalf("EvictUnused(dry): %v", err)
	}
	if stats.FreedBytes != total {
		t.Errorf("dry run credited %d bytes, want the remembered %d", stats.FreedBytes, total)
	}
}

// TestSaveMeasuredSizesKeepsAnExistingFile checks that a save never replaces
// a valid allocated file that appeared after the walk, as when the layer is
// pulled again and unpack records its exact size.
func TestSaveMeasuredSizesKeepsAnExistingFile(t *testing.T) {
	_, host := newTestRegistry(t)
	ref := host + "/test/keep:latest"
	pushImage(t, ref, v1.Config{}, layerFromEntries(t, []tarEntry{
		{name: "data", typeflag: tar.TypeReg, mode: 0o644, body: "k"},
	}))
	store := newTestStore(t)
	img := mustEnsure(t, store, ref)
	path := filepath.Join(img.LayerDirs[0], layerAllocatedFileName)
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if _, err := store.layerSize(img.LayerDirs[0]); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("123456\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	store.SaveMeasuredSizes()
	if got, _ := os.ReadFile(path); string(got) != "123456\n" {
		t.Errorf("allocated file = %q after SaveMeasuredSizes, want the existing %q kept", got, "123456\n")
	}
}

// TestSaveMeasuredSizesKeepsSizeUntilSaved checks that a measured size stays
// remembered, and counted by the metric, until its file is written or the
// layer is gone.
func TestSaveMeasuredSizesKeepsSizeUntilSaved(t *testing.T) {
	tests := []struct {
		name string
		// breakSave runs between measuring and saving.
		breakSave      func(t *testing.T, layerDir string)
		wantRemembered bool
		wantFile       bool
	}{{
		name:      "saved",
		breakSave: func(*testing.T, string) {},
		wantFile:  true,
	}, {
		name: "save fails",
		breakSave: func(t *testing.T, layerDir string) {
			// A directory in the file's place fails the write even as root.
			if err := os.Mkdir(filepath.Join(layerDir, layerAllocatedFileName), 0o700); err != nil {
				t.Fatal(err)
			}
		},
		wantRemembered: true,
	}, {
		name: "layer evicted",
		breakSave: func(t *testing.T, layerDir string) {
			if err := os.RemoveAll(layerDir); err != nil {
				t.Fatal(err)
			}
		},
	}}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, host := newTestRegistry(t)
			ref := host + "/test/save:latest"
			pushImage(t, ref, v1.Config{}, layerFromEntries(t, []tarEntry{
				{name: "data", typeflag: tar.TypeReg, mode: 0o644, body: "s"},
			}))
			store := newTestStore(t)
			layerDir := mustEnsure(t, store, ref).LayerDirs[0]
			path := filepath.Join(layerDir, layerAllocatedFileName)
			if err := os.Remove(path); err != nil {
				t.Fatal(err)
			}
			want, err := store.layerSize(layerDir)
			if err != nil {
				t.Fatal(err)
			}
			tc.breakSave(t, layerDir)

			store.SaveMeasuredSizes()

			if _, got := store.rememberedSize(layerDir); got != tc.wantRemembered {
				t.Errorf("remembered after SaveMeasuredSizes = %t, want %t", got, tc.wantRemembered)
			}
			if tc.wantRemembered {
				if got, err := store.recordedCacheSize(); err != nil || got != want {
					t.Errorf("recordedCacheSize() = %d, %v, want %d, nil", got, err, want)
				}
			}
			if got, ok, _ := recordedLayerSize(layerDir); ok != tc.wantFile || (ok && got != want) {
				t.Errorf("recordedLayerSize() = %d, %t, want %d, %t", got, ok, want, tc.wantFile)
			}
		})
	}
}

// TestCacheSizeSkipsNonLayerDirs checks that a directory in the pool that
// isn't named like a layer is neither sized nor warned about on every pass.
func TestCacheSizeSkipsNonLayerDirs(t *testing.T) {
	store := newTestStore(t)
	if err := os.MkdirAll(filepath.Join(store.layersDir(), "backup"), 0o755); err != nil {
		t.Fatal(err)
	}
	logs := captureLogs(t)
	if total, err := store.CacheSize(); err != nil || total != 0 {
		t.Errorf("CacheSize = %d, %v, want 0 and no error", total, err)
	}
	if strings.Contains(logs.String(), "Failed to size layer") {
		t.Errorf("CacheSize warned about a non-layer dir: %s", logs.String())
	}
}
