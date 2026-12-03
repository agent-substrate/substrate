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

// Size accounting and last-use recording: the data foundations for cache
// eviction. Both facts live in the filesystem — a per-layer "allocated" file
// and the image record's mtime — so they survive atelet restarts without
// in-memory state.

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	v1 "github.com/google/go-containerregistry/pkg/v1"
	"golang.org/x/sys/unix"
)

// statBlockSize is the size of one st_blocks unit. Linux and macOS count
// st_blocks in 512-byte units, not in the filesystem's block size.
const statBlockSize = 512

// allocatedUnknown stands in for a layer's allocated bytes when unpack
// couldn't measure every entry, so no allocated file is written and the lazy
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

// layerSize returns the layer's recorded allocated bytes, backfilling the
// record for layers unpacked before it existed.
func (s *Store) layerSize(layerDir string) (int64, error) {
	if n, ok, err := recordedLayerSize(layerDir); err != nil || ok {
		return n, err
	}
	total := walkLayerSize(layerDir)
	// Best-effort write; the walked total is valid regardless. The write
	// bumps the dir mtime and deliberately does NOT restore it: restoring
	// could rewind a concurrent ensureLayer reuse-touch and defeat
	// retireLayer's freshness veto. The bump just makes a freshly
	// backfilled layer read as recently used for one min-age window.
	_ = os.WriteFile(filepath.Join(layerDir, layerAllocatedFileName), []byte(strconv.FormatInt(total, 10)+"\n"), 0o600)
	return total, nil
}

// layerSizeReadOnly is layerSize without the backfill write, for dry-run
// eviction: "dry run mutates nothing" includes derived metadata.
func (s *Store) layerSizeReadOnly(layerDir string) (int64, error) {
	if n, ok, err := recordedLayerSize(layerDir); err != nil || ok {
		return n, err
	}
	return walkLayerSize(layerDir), nil
}

// recordedLayerSize reads the layer's allocated-bytes file. ok is false when
// the file is absent or corrupt (the caller falls back to walking the tree).
func recordedLayerSize(layerDir string) (n int64, ok bool, err error) {
	b, err := os.ReadFile(filepath.Join(layerDir, layerAllocatedFileName))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, false, nil
		}
		return 0, false, fmt.Errorf("while reading layer size: %w", err)
	}
	n, perr := strconv.ParseInt(strings.TrimSpace(string(b)), 10, 64)
	if perr != nil {
		return 0, false, nil
	}
	return n, true, nil
}

// walkLayerSize returns the allocated bytes of the layer's fs tree.
func walkLayerSize(layerDir string) int64 {
	root, err := os.OpenRoot(filepath.Join(layerDir, layerFSDirName))
	if err != nil {
		return 0
	}
	defer root.Close()
	total, _ := allocatedBytes(root)
	return total
}

// allocatedBytes sums the disk blocks allocated to every entry in root,
// directories included, counting each inode once so hardlinks count once.
// Blocks, not file sizes, because GC compares the result with statfs.
//
// It reads directories through root rather than root.FS(), which rejects
// names that are not valid UTF-8 and tar allows. It stats each entry relative
// to its open directory, so only directories are opened by path. An entry it
// can't read is skipped and complete is false. Images ship unreadable dirs
// (0111, 0000) and atelet lacks CAP_DAC_READ_SEARCH, so it under-counts
// rather than aborts.
func allocatedBytes(root *os.Root) (total int64, complete bool) {
	complete = true
	seen := map[[2]uint64]bool{}
	count := func(stat *unix.Stat_t) {
		key := [2]uint64{uint64(stat.Dev), stat.Ino}
		if !seen[key] {
			seen[key] = true
			total += stat.Blocks * statBlockSize
		}
	}
	for pending := []string{"."}; len(pending) > 0; {
		name := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		dir, err := root.Open(name)
		if err != nil {
			complete = false
			continue
		}
		fd := int(dir.Fd())
		if name == "." {
			var stat unix.Stat_t
			if err := unix.Fstat(fd, &stat); err != nil {
				complete = false
			} else {
				count(&stat)
			}
		}
		// A failed read still returns the names read before it.
		names, err := dir.Readdirnames(-1)
		if err != nil {
			complete = false
		}
		for _, entryName := range names {
			var stat unix.Stat_t
			if err := unix.Fstatat(fd, entryName, &stat, unix.AT_SYMLINK_NOFOLLOW); err != nil {
				complete = false
				continue
			}
			count(&stat)
			if stat.Mode&unix.S_IFMT == unix.S_IFDIR {
				pending = append(pending, filepath.Join(name, entryName))
			}
		}
		dir.Close()
	}
	return total, complete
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
		if strings.HasPrefix(e.Name(), ".") || !e.IsDir() {
			continue
		}
		n, err := s.layerSize(filepath.Join(s.layersDir(), e.Name()))
		if err != nil {
			slog.Warn("Failed to size layer", slog.String("layer", e.Name()), slog.Any("err", err))
			continue
		}
		total += n
	}
	return total, nil
}
