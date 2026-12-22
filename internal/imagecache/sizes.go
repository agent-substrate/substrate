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

// Size accounting and last-use recording are the data foundations for cache
// eviction. Both facts live in the filesystem, in a per-layer "allocated" file
// and the image record's mtime, so they survive atelet restarts without
// in-memory state.

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	v1 "github.com/google/go-containerregistry/pkg/v1"
	"golang.org/x/sys/unix"
)

// statBlockSize is the size of one st_blocks unit. Linux and macOS count
// st_blocks in 512-byte units, whatever the filesystem's own block size.
const statBlockSize = 512

// allocatedUnknown stands in for a layer's allocated bytes when unpack
// couldn't measure every entry. No allocated file is written, so the lazy
// backfill measures the layer later.
const allocatedUnknown = -1

// countingReader counts bytes read through it.
type countingReader struct {
	r io.Reader
	n int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	return n, err
}

// touchRecord refreshes the record's mtime (the persisted last-use
// timestamp). Best-effort: a failed touch only costs LRU accuracy.
func (s *Store) touchRecord(digest v1.Hash) {
	now := time.Now()
	if err := os.Chtimes(s.recordPath(digest), now, now); err != nil && !errors.Is(err, os.ErrNotExist) {
		slog.Warn("Failed to touch image record", slog.String("digest", digest.String()), slog.Any("err", err))
	}
}

// layerSize returns the layer's recorded allocated bytes. A layer with no
// allocated file, from an older atelet or a failed unpack-time measurement,
// is walked once without writing. The result is remembered until
// SaveMeasuredSizes writes it.
func (s *Store) layerSize(layerDir string) (int64, error) {
	if n, ok, err := recordedLayerSize(layerDir); err != nil || ok {
		return n, err
	}
	if n, ok := s.rememberedSize(layerDir); ok {
		return n, nil
	}
	n, err := walkLayerSize(layerDir)
	if err != nil {
		// A failed walk is neither remembered nor saved, so the next pass
		// walks again. Its partial total still counts for this pass.
		return n, err
	}
	s.measuredMu.Lock()
	if s.measured == nil {
		s.measured = map[string]int64{}
	}
	s.measured[layerDir] = n
	s.measuredMu.Unlock()
	return n, nil
}

// SaveMeasuredSizes writes an allocated file for each layer layerSize had
// to walk, so later passes read it. The GC calls it after eviction, outside
// dry run. The write bumps the layer dir's mtime, which makes the layer read
// as recently used for one min-age window, so writing before eviction would
// veto every layer just measured. The mtime is deliberately not restored.
// Restoring could rewind a concurrent ensureLayer reuse-touch and defeat
// retireLayer's freshness veto. A size stays remembered until its file is
// written. Until then ate.imagecache.size still counts the layer. The next
// pass retries a failed save without walking again.
func (s *Store) SaveMeasuredSizes() {
	s.measuredMu.Lock()
	pending := maps.Clone(s.measured)
	s.measuredMu.Unlock()
	for layerDir, n := range pending {
		if !saveMeasuredSize(layerDir, n) {
			continue
		}
		s.measuredMu.Lock()
		delete(s.measured, layerDir)
		s.measuredMu.Unlock()
	}
}

// saveMeasuredSize writes n as layerDir's allocated file. It creates the
// file only if none exists, so it never replaces the exact value a layer
// pulled again since the walk wrote at unpack. It overwrites only a corrupt
// file. It reports whether the layer is done, meaning its file now holds a
// valid size or the layer was evicted since the walk.
func saveMeasuredSize(layerDir string, n int64) bool {
	path := filepath.Join(layerDir, layerAllocatedFileName)
	content := []byte(strconv.FormatInt(n, 10) + "\n")
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	switch {
	case err == nil:
		_, writeErr := f.Write(content)
		return errors.Join(writeErr, f.Close()) == nil
	case errors.Is(err, fs.ErrNotExist):
		return true
	case !errors.Is(err, fs.ErrExist):
		return false
	}
	if _, ok, _ := recordedLayerSize(layerDir); ok {
		return true
	}
	return os.WriteFile(path, content, 0o600) == nil
}

// rememberedSize returns the size layerSize walked for layerDir, if it
// hasn't been saved yet.
func (s *Store) rememberedSize(layerDir string) (int64, bool) {
	s.measuredMu.Lock()
	defer s.measuredMu.Unlock()
	n, ok := s.measured[layerDir]
	return n, ok
}

// layerSizeReadOnly returns the allocated bytes of the layer with diffID hex,
// whose tree is now at dir, which may be its renamed-aside copy. It reads the
// allocated file, then any size layerSize remembered for the layer, and only
// then walks. It never remembers a walk, so SaveMeasuredSizes never writes for
// these dirs. Eviction and dry runs use it.
func (s *Store) layerSizeReadOnly(hex, dir string) (int64, error) {
	if n, ok, err := recordedLayerSize(dir); err != nil || ok {
		return n, err
	}
	if n, ok := s.rememberedSize(filepath.Join(s.layersDir(), hex)); ok {
		return n, nil
	}
	return walkLayerSize(dir)
}

// recordedLayerSize reads the layer's allocated-bytes file. ok is false when
// the file is absent or corrupt (the caller falls back to walking the tree).
// A value without its trailing newline is corrupt. Every writer ends the file
// with one, and a write cut short never includes it.
func recordedLayerSize(layerDir string) (n int64, ok bool, err error) {
	b, err := os.ReadFile(filepath.Join(layerDir, layerAllocatedFileName))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, false, nil
		}
		return 0, false, fmt.Errorf("while reading layer size: %w", err)
	}
	text, complete := strings.CutSuffix(string(b), "\n")
	n, perr := strconv.ParseInt(strings.TrimSpace(text), 10, 64)
	if !complete || perr != nil || n < 0 {
		return 0, false, nil
	}
	return n, true, nil
}

// walkLayerSize returns the allocated bytes of the layer's fs tree, for the
// backfill. Directories atelet may not read are skipped and the low total
// kept, as #4115 agreed. Any other failure is returned, so the caller saves
// nothing and the next GC pass measures the layer again.
func walkLayerSize(layerDir string) (int64, error) {
	root, err := os.OpenRoot(filepath.Join(layerDir, layerFSDirName))
	if err != nil {
		return 0, fmt.Errorf("while opening layer tree %q: %w", layerDir, err)
	}
	defer root.Close()
	total, err := allocatedBytes(root)
	if errors.Is(err, fs.ErrPermission) {
		return total, nil
	}
	return total, err
}

// allocatedBytes sums the disk blocks allocated to every entry in root,
// directories included. A file with several hard links counts once. GC
// compares the result with statfs, so it sums allocated blocks. It assumes
// st_blocks counts blocks before writeback, as ext4, XFS and btrfs do. On
// ZFS a file written moments ago can read low. On compressed btrfs st_blocks
// counts uncompressed bytes, so the total reads high.
//
// It reads directories through root, because root.FS() rejects names that
// are not valid UTF-8 and tar allows them. An entry it can't read is skipped,
// and the error says why. A permission error means only unreadable
// directories were skipped, which images ship (0111, 0000) and atelet can't
// read without CAP_DAC_READ_SEARCH. Any other error means the walk failed,
// for example by running out of file descriptors.
func allocatedBytes(root *os.Root) (int64, error) {
	walk := blockWalk{root: root, linked: map[[2]uint64]bool{}}
	for pending := []string{"."}; len(pending) > 0; {
		name := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		pending = append(pending, walk.readDir(name)...)
	}
	if walk.failed != nil {
		return walk.total, walk.failed
	}
	return walk.total, walk.denied
}

// blockWalk is the state of one allocatedBytes walk.
type blockWalk struct {
	root  *os.Root
	total int64
	// linked holds the files with more than one link counted so far, so
	// each counts once. Directories can't be hard-linked, and a file with
	// one link can be met only once.
	linked map[[2]uint64]bool
	// denied is the first permission error, and failed the first other
	// error, from an entry the walk had to skip.
	denied, failed error
}

// readDir counts the entries of the directory at name, plus the directory
// itself when it is the root. It stats each entry relative to the open
// directory, so only directories are opened by path. It returns the
// subdirectories still to read.
func (walk *blockWalk) readDir(name string) []string {
	dir, err := walk.root.Open(name)
	if err != nil {
		walk.skip(err)
		return nil
	}
	defer dir.Close()
	fd := int(dir.Fd())
	if name == "." {
		var stat unix.Stat_t
		if err := unix.Fstat(fd, &stat); err != nil {
			walk.skip(fmt.Errorf("while reading the layer root: %w", err))
		} else {
			walk.count(&stat)
		}
	}
	// A failed read still returns the names read before it.
	entryNames, err := dir.Readdirnames(-1)
	if err != nil {
		walk.skip(fmt.Errorf("while reading directory %q: %w", name, err))
	}
	var subdirs []string
	for _, entryName := range entryNames {
		var stat unix.Stat_t
		if err := unix.Fstatat(fd, entryName, &stat, unix.AT_SYMLINK_NOFOLLOW); err != nil {
			walk.skip(fmt.Errorf("while reading %q: %w", filepath.Join(name, entryName), err))
			continue
		}
		walk.count(&stat)
		if statIsDir(&stat) {
			subdirs = append(subdirs, filepath.Join(name, entryName))
		}
	}
	return subdirs
}

// skip records why the walk had to skip an entry.
func (walk *blockWalk) skip(err error) {
	switch {
	case errors.Is(err, fs.ErrPermission):
		if walk.denied == nil {
			walk.denied = err
		}
	case walk.failed == nil:
		walk.failed = err
	}
}

// count adds an entry's blocks to the total, once for each file with several
// links.
func (walk *blockWalk) count(stat *unix.Stat_t) {
	if !statIsDir(stat) && stat.Nlink > 1 {
		key := [2]uint64{uint64(stat.Dev), stat.Ino}
		if walk.linked[key] {
			return
		}
		walk.linked[key] = true
	}
	walk.total += stat.Blocks * statBlockSize
}

// statIsDir reports whether stat describes a directory.
func statIsDir(stat *unix.Stat_t) bool {
	return stat.Mode&unix.S_IFMT == unix.S_IFDIR
}

// CacheSize returns the sum of every layer's recorded allocated bytes (the
// accounting behind --image-cache-max-bytes, distinct from volume usage).
func (s *Store) CacheSize() (int64, error) {
	entries, err := os.ReadDir(s.layersDir())
	if err != nil {
		return 0, fmt.Errorf("while listing layer pool: %w", err)
	}
	var total int64
	for _, e := range entries {
		if !e.IsDir() || !isLayerDirName(e.Name()) {
			continue
		}
		n, err := s.layerSize(filepath.Join(s.layersDir(), e.Name()))
		if err != nil {
			slog.Warn("Failed to size layer", slog.String("layer", e.Name()), slog.Any("err", err))
		}
		total += n
	}
	return total, nil
}

// recordedCacheSize sums each layer's allocated file, or the size CacheSize
// remembered for it, and never walks a tree. A layer measured by neither is
// left out. That includes a layer from an older atelet until a GC pass
// measures it in full, and for good when the periodic pass is off. A layer it
// can't read is also left out, without a warning. The metric callback runs it
// on every collection.
func (s *Store) recordedCacheSize() (int64, error) {
	entries, err := os.ReadDir(s.layersDir())
	if err != nil {
		return 0, fmt.Errorf("while listing layer pool: %w", err)
	}
	var total int64
	for _, e := range entries {
		if !e.IsDir() || !isLayerDirName(e.Name()) {
			continue
		}
		layerDir := filepath.Join(s.layersDir(), e.Name())
		if n, ok, _ := recordedLayerSize(layerDir); ok {
			total += n
		} else if n, ok := s.rememberedSize(layerDir); ok {
			total += n
		}
	}
	return total, nil
}
