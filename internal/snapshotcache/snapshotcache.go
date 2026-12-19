//go:build linux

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

// Package snapshotcache disposes of staged restore files and evicts preserved
// snapshot files from the host page cache after an actor restore completes.
package snapshotcache

import (
	"context"
	"errors"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

// File identifies a snapshot data file pinned by its FileInfo at discovery time
// so delayed post-writeback passes cannot evict or unlink a newer file written
// at the same path. Path is relative to the Dir.
type File struct {
	Path string
	Info fs.FileInfo
}

// Dir pins a restore directory by open directory descriptor alongside its
// matched snapshot files. Operations on Dir stay on that directory instance
// even if its path is removed or renamed and recreated with hard links to the
// same cached snapshot files.
type Dir struct {
	root  *os.Root
	files []File
}

var (
	cachestatWarnOnce sync.Once

	// cachestatFn and fadviseFn are seams for unit tests so eviction logic can
	// be verified deterministically regardless of the backing filesystem (ext4,
	// tmpfs, overlayfs) or kernel version.
	cachestatFn = unix.Cachestat
	fadviseFn   = unix.Fadvise

	// RetryDelays are the backoff intervals between EvictWithRetries passes
	// while dirty pages wait for writeback.
	RetryDelays = []time.Duration{
		500 * time.Millisecond,
		1500 * time.Millisecond,
		3000 * time.Millisecond,
	}
)

// writebackPollDelays are the intervals between StartWriteback passes, short at
// first so a small file's loan comes back soon after it's written, and the last
// repeats.
var writebackPollDelays = []time.Duration{
	25 * time.Millisecond,
	100 * time.Millisecond,
	500 * time.Millisecond,
	1500 * time.Millisecond,
	3000 * time.Millisecond,
}

// OpenDir opens dir as an os.Root and walks it for regular files whose base
// name satisfies match, pinned by their FileInfo at discovery time. It returns
// nil if dir cannot be opened or contains no matching files. Callers must call
// Close on a non-nil Dir.
func OpenDir(dir string, match func(name string) bool) *Dir {
	if dir == "" {
		return nil
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil
	}
	keep := false
	defer func() {
		if !keep {
			_ = root.Close()
		}
	}()
	var files []File
	_ = fs.WalkDir(root.FS(), ".", func(rel string, d fs.DirEntry, err error) error {
		if err != nil || !d.Type().IsRegular() || !match(d.Name()) {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return nil
		}
		files = append(files, File{Path: rel, Info: info})
		return nil
	})
	if len(files) == 0 {
		return nil
	}
	keep = true
	return &Dir{root: root, files: files}
}

// Files returns the matched snapshot files pinned by d.
func (d *Dir) Files() []File {
	if d == nil {
		return nil
	}
	return d.files
}

// Close releases the underlying directory descriptor.
func (d *Dir) Close() error {
	if d == nil {
		return nil
	}
	return d.root.Close()
}

// Drop unlinks each matched file in d that still refers to the same inode and
// size, and reports whether any file was removed.
func (d *Dir) Drop() bool {
	if d == nil {
		return false
	}
	dropped := false
	for _, t := range d.files {
		if d.dropFile(t) {
			dropped = true
		}
	}
	return dropped
}

func (d *Dir) dropFile(t File) bool {
	st, err := d.root.Lstat(t.Path)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			slog.Debug("could not stat staged snapshot file", slog.String("path", filepath.Join(d.root.Name(), t.Path)), slog.Any("err", err))
		}
		return false
	}
	if !os.SameFile(st, t.Info) || st.Size() != t.Info.Size() {
		return false
	}
	if err := d.root.Remove(t.Path); err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			slog.Warn("could not drop staged snapshot file", slog.String("path", filepath.Join(d.root.Name(), t.Path)), slog.Any("err", err))
		}
		return false
	}
	return true
}

// StartWriteback opens paths and monitors them in the background until their
// dirty pages reach disk or the files are unlinked, then calls done once.
// While flush returns false on kernels with cachestat, dirty pages stay in page
// cache instead of being pushed to disk; flush is re-checked on each poll or
// immediately when its returned channel closes. A nil flush starts disk
// write-out right away. If any path cannot be opened, StartWriteback returns
// the error without calling done.
func StartWriteback(paths []string, flush func() (bool, <-chan struct{}), done func()) error {
	return startWriteback(kernelPageCache{}, writebackPollDelays, paths, flush, done)
}

// pageCache is the page cache state and write-out startWriteback uses
type pageCache interface {
	cachestat(f *os.File) (unix.Cachestat_t, error)
	// startWriteOut starts write-out of [off, off+n) without waiting for it
	startWriteOut(f *os.File, off, n int64) error
	// writeOut writes out all of f and waits for it
	writeOut(f *os.File) error
}

type kernelPageCache struct{}

func (kernelPageCache) cachestat(f *os.File) (unix.Cachestat_t, error) {
	var cs unix.Cachestat_t
	err := unix.Cachestat(uint(f.Fd()), &unix.CachestatRange{}, &cs, 0)
	return cs, err
}

func (kernelPageCache) startWriteOut(f *os.File, off, n int64) error {
	return unix.SyncFileRange(int(f.Fd()), off, n, unix.SYNC_FILE_RANGE_WRITE)
}

func (kernelPageCache) writeOut(f *os.File) error {
	return unix.SyncFileRange(int(f.Fd()), 0, 0, unix.SYNC_FILE_RANGE_WAIT_BEFORE|unix.SYNC_FILE_RANGE_WRITE|unix.SYNC_FILE_RANGE_WAIT_AFTER)
}

func startWriteback(pc pageCache, delays []time.Duration, paths []string, flush func() (bool, <-chan struct{}), done func()) error {
	if flush == nil {
		flush = func() (bool, <-chan struct{}) { return true, nil }
	}
	var files []*os.File
	for _, p := range paths {
		f, err := os.Open(p)
		if err != nil {
			for _, f := range files {
				_ = f.Close()
			}
			return err
		}
		files = append(files, f)
	}
	go func() {
		defer func() {
			for _, f := range files {
				if f != nil {
					_ = f.Close()
				}
			}
			if done != nil {
				done()
			}
		}()
		// Keep dirty pages in cache while memory isn't tight, still closing any
		// files that were unlinked or flushed by the kernel in the meantime.
		for i := 0; ; i++ {
			tight, recheck := flush()
			if tight {
				break
			}
			if !pollWritebackFiles(pc, files, false) {
				return
			}
			select {
			case <-time.After(delays[min(i, len(delays)-1)]):
			case <-recheck:
			}
		}
		// Memory is tight now: push remaining dirty pages to disk, starting from
		// the fast initial poll interval.
		for i := 0; pollWritebackFiles(pc, files, true); i++ {
			time.Sleep(delays[min(i, len(delays)-1)])
		}
	}()
	return nil
}

// pollWritebackFiles closes and clears each file that is clean or unlinked, and
// reports whether any are left. If flush is true, it also starts write-out of
// files that are still dirty.
func pollWritebackFiles(pc pageCache, files []*os.File, flush bool) bool {
	anyRemaining := false
	for i, f := range files {
		if f == nil {
			continue
		}
		if info, err := f.Stat(); err != nil || isUnlinked(info) {
			_ = f.Close()
			files[i] = nil
			continue
		}
		cstat, err := pc.cachestat(f)
		if err != nil {
			// no cachestat before Linux 6.5, so wait for write-out instead of
			// giving the memory back while the pages are still dirty
			_ = pc.writeOut(f)
			_ = f.Close()
			files[i] = nil
			continue
		}
		if cstat.Dirty == 0 && cstat.Writeback == 0 {
			_ = f.Close()
			files[i] = nil
			continue
		}
		if cstat.Dirty > 0 && flush && !startWriteOut(pc, f) {
			_ = f.Close()
			files[i] = nil
			continue
		}
		anyRemaining = true
	}
	return anyRemaining
}

// writeOutChunk is how much of a file startWriteOut submits per call
const writeOutChunk = 64 << 20

// startWriteOut starts write-out of f's dirty pages, and reports whether f is
// still linked. Starting write-out can block for a long time on a busy disk, so
// it goes a chunk at a time and stops once f is unlinked.
// https://github.com/torvalds/linux/blob/v6.12/fs/sync.c#L315-L317
func startWriteOut(pc pageCache, f *os.File) bool {
	for off := int64(0); ; off += writeOutChunk {
		info, err := f.Stat()
		if err != nil || isUnlinked(info) {
			return false
		}
		if off >= info.Size() {
			return true
		}
		_ = pc.startWriteOut(f, off, writeOutChunk)
	}
}

func isUnlinked(info fs.FileInfo) bool {
	st, ok := info.Sys().(*syscall.Stat_t)
	return ok && st.Nlink == 0
}

// evict evicts clean cached pages of matched files in d via POSIX_FADV_DONTNEED
// and returns true if any file still has dirty or writeback pages remaining in
// cache (or if fadvise failed). Files with dirty or writeback pages are skipped
// so FADV_DONTNEED never forces synchronous disk writeback I/O. It stops and
// returns false once ctx ends.
func (d *Dir) evict(ctx context.Context) bool {
	if d == nil {
		return false
	}
	anyRemaining := false
	for _, t := range d.files {
		if ctx.Err() != nil {
			return false
		}
		f, err := d.root.Open(t.Path)
		if err != nil {
			continue
		}
		info, err := f.Stat()
		if err == nil && os.SameFile(info, t.Info) && info.Size() == t.Info.Size() {
			var cstat unix.Cachestat_t
			if err := cachestatFn(uint(f.Fd()), &unix.CachestatRange{}, &cstat, 0); err != nil {
				loggedWarn := false
				cachestatWarnOnce.Do(func() {
					loggedWarn = true
					slog.Warn("cachestat(2) syscall failed; skipping preserved snapshot page-cache eviction",
						slog.String("path", filepath.Join(d.root.Name(), t.Path)), slog.Any("err", err))
				})
				if !loggedWarn {
					slog.Debug("cachestat(2) syscall failed; skipping preserved snapshot page-cache eviction",
						slog.String("path", filepath.Join(d.root.Name(), t.Path)), slog.Any("err", err))
				}
				_ = f.Close()
				continue
			}
			if cstat.Cache == 0 {
				_ = f.Close()
				continue
			}
			if cstat.Dirty > 0 || cstat.Writeback > 0 {
				anyRemaining = true
				_ = f.Close()
				continue
			}
			// length zero extends the Fadvise to the whole file.
			if err := fadviseFn(int(f.Fd()), 0, 0, unix.FADV_DONTNEED); err != nil {
				anyRemaining = true
			}
		}
		_ = f.Close()
	}
	return anyRemaining
}

// EvictWithRetries runs evict immediately and, while pages remain in cache,
// retries after each interval in RetryDelays until no dirty or writeback pages
// remain, RetryDelays runs out, or ctx ends.
func (d *Dir) EvictWithRetries(ctx context.Context) {
	if !d.evict(ctx) {
		return
	}
	for _, delay := range RetryDelays {
		timer := time.NewTimer(delay)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return
		}
		if !d.evict(ctx) {
			return
		}
	}
}
