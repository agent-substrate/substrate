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

package snapshotcache

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"golang.org/x/sys/unix"
)

func TestOpenDirAndDrop(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "restore-state")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"checkpoint.img", "pages.img", "durable-dir.tar", "manifest.json"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("staged data"), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	pinned := OpenDir(dir, func(name string) bool {
		ext := filepath.Ext(name)
		return ext == ".img" || ext == ".tar"
	})
	if pinned == nil {
		t.Fatal("OpenDir() = nil, want non-nil")
	}
	defer func() { _ = pinned.Close() }()
	if got := len(pinned.Files()); got != 3 {
		t.Fatalf("len(Files()) = %d, want 3", got)
	}

	if !pinned.Drop() {
		t.Fatalf("Drop() = false, want true")
	}

	for _, name := range []string{"checkpoint.img", "pages.img", "durable-dir.tar"} {
		if _, err := os.Stat(filepath.Join(dir, name)); !os.IsNotExist(err) {
			t.Fatalf("staged %s still exists after Drop: err=%v", name, err)
		}
	}
	if _, err := os.Stat(filepath.Join(dir, "manifest.json")); err != nil {
		t.Fatalf("manifest.json should be preserved: %v", err)
	}
}

func TestDropSkipsReplacedInode(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "pages.img")
	if err := os.WriteFile(path, []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}
	pinned := OpenDir(dir, func(name string) bool { return name == "pages.img" })
	if pinned == nil || len(pinned.Files()) != 1 {
		t.Fatalf("OpenDir() = %v, want 1 file", pinned)
	}
	defer func() { _ = pinned.Close() }()

	replacement := filepath.Join(dir, "pages.img.new")
	if err := os.WriteFile(replacement, []byte("new"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(replacement, path); err != nil {
		t.Fatal(err)
	}

	if pinned.Drop() {
		t.Fatalf("Drop() = true after inode replacement, want false")
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("replaced file was deleted: %v", err)
	}
	if string(got) != "new" {
		t.Fatalf("replaced file content = %q, want %q", string(got), "new")
	}
}

// TestPinnedDirSkipsRecreatedDirWithSharedHardLinks covers reverting and
// immediately resuming the same actor from a cached golden snapshot: the next
// activation recreates restore-state and hard-links the same cache inodes at
// the same paths. Because Dir stays pinned to the original directory instance,
// it never unlinks the recreated directory's links, and it skips eviction once
// the original directory is removed.
func TestPinnedDirSkipsRecreatedDirWithSharedHardLinks(t *testing.T) {
	origCachestat := cachestatFn
	origFadvise := fadviseFn
	t.Cleanup(func() {
		cachestatFn = origCachestat
		fadviseFn = origFadvise
	})

	for _, tc := range []struct {
		name           string
		retireOld      func(t *testing.T, restoreDir string)
		wantOldDropped bool
	}{
		{
			name: "removed and recreated",
			retireOld: func(t *testing.T, restoreDir string) {
				t.Helper()
				if err := os.RemoveAll(restoreDir); err != nil {
					t.Fatal(err)
				}
			},
			wantOldDropped: false,
		},
		{
			name: "renamed aside and recreated",
			retireOld: func(t *testing.T, restoreDir string) {
				t.Helper()
				if err := os.Rename(restoreDir, restoreDir+".trash"); err != nil {
					t.Fatal(err)
				}
			},
			wantOldDropped: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			cacheDir := filepath.Join(root, "cache")
			if err := os.MkdirAll(filepath.Join(cacheDir, "fs"), 0o700); err != nil {
				t.Fatal(err)
			}
			for _, rel := range []string{"checkpoint.img", "fs/pages.img"} {
				if err := os.WriteFile(filepath.Join(cacheDir, rel), []byte("cached snapshot"), 0o444); err != nil {
					t.Fatal(err)
				}
			}

			restoreDir := filepath.Join(root, "restore-state")
			linkFromCache := func() {
				t.Helper()
				if err := os.MkdirAll(filepath.Join(restoreDir, "fs"), 0o700); err != nil {
					t.Fatal(err)
				}
				for _, rel := range []string{"checkpoint.img", "fs/pages.img"} {
					if err := os.Link(filepath.Join(cacheDir, rel), filepath.Join(restoreDir, rel)); err != nil {
						t.Fatal(err)
					}
				}
			}
			linkFromCache()

			oldDir := OpenDir(restoreDir, func(name string) bool { return filepath.Ext(name) == ".img" })
			if oldDir == nil || len(oldDir.Files()) != 2 {
				t.Fatalf("OpenDir() = %v, want 2 files", oldDir)
			}
			defer func() { _ = oldDir.Close() }()

			tc.retireOld(t, restoreDir)
			linkFromCache()

			var fadviseCalls int
			cachestatFn = func(_ uint, _ *unix.CachestatRange, cstat *unix.Cachestat_t, _ uint) error {
				*cstat = unix.Cachestat_t{Cache: 16}
				return nil
			}
			fadviseFn = func(int, int64, int64, int) error {
				fadviseCalls++
				return nil
			}

			if oldDir.evict(t.Context()) {
				t.Errorf("oldDir.evict() = true, want false")
			}
			if !tc.wantOldDropped && fadviseCalls != 0 {
				t.Errorf("fadviseCalls = %d after directory removal, want 0", fadviseCalls)
			}
			if got := oldDir.Drop(); got != tc.wantOldDropped {
				t.Errorf("oldDir.Drop() = %v, want %v", got, tc.wantOldDropped)
			}

			for _, rel := range []string{"checkpoint.img", "fs/pages.img"} {
				if _, err := os.Stat(filepath.Join(restoreDir, rel)); err != nil {
					t.Fatalf("recreated %s missing after oldDir.Drop(): %v", rel, err)
				}
				if tc.wantOldDropped {
					if _, err := os.Stat(filepath.Join(restoreDir+".trash", rel)); !os.IsNotExist(err) {
						t.Fatalf("retired %s still exists after oldDir.Drop(): err=%v", rel, err)
					}
				}
			}
		})
	}
}

func TestDirEvict(t *testing.T) {
	origCachestat := cachestatFn
	origFadvise := fadviseFn
	t.Cleanup(func() {
		cachestatFn = origCachestat
		fadviseFn = origFadvise
	})

	dir := t.TempDir()
	img := filepath.Join(dir, "pages.img")
	if err := os.WriteFile(img, []byte("checkpoint pages"), 0o600); err != nil {
		t.Fatal(err)
	}
	pinned := OpenDir(dir, func(name string) bool { return name == "pages.img" })
	if pinned == nil || len(pinned.Files()) != 1 {
		t.Fatalf("OpenDir() = %v, want 1 file", pinned)
	}
	defer func() { _ = pinned.Close() }()

	t.Run("evicts clean cached pages", func(t *testing.T) {
		var fadviseCalls int
		cachestatFn = func(_ uint, _ *unix.CachestatRange, cstat *unix.Cachestat_t, _ uint) error {
			*cstat = unix.Cachestat_t{Cache: 16, Dirty: 0, Writeback: 0}
			return nil
		}
		fadviseFn = func(_ int, _ int64, _ int64, advice int) error {
			if advice != unix.FADV_DONTNEED {
				t.Errorf("fadvise advice = %d, want FADV_DONTNEED", advice)
			}
			fadviseCalls++
			return nil
		}
		if pinned.evict(t.Context()) {
			t.Errorf("evict() = true, want false when clean pages were evicted")
		}
		if fadviseCalls != 1 {
			t.Errorf("fadviseCalls = %d, want 1", fadviseCalls)
		}
	})

	t.Run("skips dirty or writeback pages without calling fadvise", func(t *testing.T) {
		var fadviseCalls int
		cachestatFn = func(_ uint, _ *unix.CachestatRange, cstat *unix.Cachestat_t, _ uint) error {
			*cstat = unix.Cachestat_t{Cache: 16, Dirty: 4, Writeback: 0}
			return nil
		}
		fadviseFn = func(int, int64, int64, int) error {
			fadviseCalls++
			return nil
		}
		if !pinned.evict(t.Context()) {
			t.Errorf("evict() = false, want true so retry passes run after writeback")
		}
		if fadviseCalls != 0 {
			t.Errorf("fadviseCalls = %d, want 0 for dirty pages", fadviseCalls)
		}
	})

	t.Run("returns false when no pages are cached", func(t *testing.T) {
		var fadviseCalls int
		cachestatFn = func(_ uint, _ *unix.CachestatRange, cstat *unix.Cachestat_t, _ uint) error {
			*cstat = unix.Cachestat_t{Cache: 0}
			return nil
		}
		fadviseFn = func(int, int64, int64, int) error {
			fadviseCalls++
			return nil
		}
		if pinned.evict(t.Context()) {
			t.Errorf("evict() = true, want false when Cache == 0")
		}
		if fadviseCalls != 0 {
			t.Errorf("fadviseCalls = %d, want 0", fadviseCalls)
		}
	})

	t.Run("returns false and skips fadvise on ENOSYS", func(t *testing.T) {
		var fadviseCalls int
		cachestatFn = func(uint, *unix.CachestatRange, *unix.Cachestat_t, uint) error {
			return unix.ENOSYS
		}
		fadviseFn = func(int, int64, int64, int) error {
			fadviseCalls++
			return nil
		}
		if pinned.evict(t.Context()) {
			t.Errorf("evict() = true on ENOSYS, want false")
		}
		if fadviseCalls != 0 {
			t.Errorf("fadviseCalls = %d, want 0", fadviseCalls)
		}
	})

	t.Run("stops eviction when inode is replaced", func(t *testing.T) {
		cachestatFn = func(_ uint, _ *unix.CachestatRange, cstat *unix.Cachestat_t, _ uint) error {
			*cstat = unix.Cachestat_t{Cache: 16}
			return nil
		}
		replacement := filepath.Join(dir, "pages.img.new")
		if err := os.WriteFile(replacement, []byte("new checkpoint pages"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(replacement, img); err != nil {
			t.Fatal(err)
		}
		if pinned.evict(t.Context()) {
			t.Errorf("evict() = true after inode replacement, want false")
		}
	})
}

func TestEvictWithRetries(t *testing.T) {
	origCachestat := cachestatFn
	origFadvise := fadviseFn
	t.Cleanup(func() {
		cachestatFn = origCachestat
		fadviseFn = origFadvise
	})

	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "pages.img"), []byte("dirty pages"), 0o600); err != nil {
		t.Fatal(err)
	}
	pinned := OpenDir(dir, func(name string) bool { return name == "pages.img" })
	if pinned == nil {
		t.Fatal("OpenDir() = nil, want non-nil")
	}
	defer func() { _ = pinned.Close() }()

	t.Run("retries until dirty pages clean", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var passes, fadviseCalls atomic.Int32
			cachestatFn = func(_ uint, _ *unix.CachestatRange, cstat *unix.Cachestat_t, _ uint) error {
				switch passes.Add(1) {
				case 1:
					*cstat = unix.Cachestat_t{Cache: 16, Dirty: 4}
				case 2:
					*cstat = unix.Cachestat_t{Cache: 16, Writeback: 2}
				default:
					*cstat = unix.Cachestat_t{Cache: 16}
				}
				return nil
			}
			fadviseFn = func(int, int64, int64, int) error {
				fadviseCalls.Add(1)
				return nil
			}

			pinned.EvictWithRetries(t.Context())
			if got := passes.Load(); got != 3 {
				t.Errorf("cachestat passes = %d, want 3", got)
			}
			if got := fadviseCalls.Load(); got != 1 {
				t.Errorf("fadvise calls = %d, want 1", got)
			}
		})
	})

	t.Run("cancels during retry backoff", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var passes atomic.Int32
			cachestatFn = func(_ uint, _ *unix.CachestatRange, cstat *unix.Cachestat_t, _ uint) error {
				passes.Add(1)
				*cstat = unix.Cachestat_t{Cache: 16, Dirty: 4}
				return nil
			}
			fadviseFn = func(int, int64, int64, int) error {
				return nil
			}

			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan struct{})
			go func() {
				defer close(done)
				pinned.EvictWithRetries(ctx)
			}()
			synctest.Wait()

			if got := passes.Load(); got != 1 {
				t.Fatalf("initial cachestat passes = %d, want 1", got)
			}
			cancel()
			<-done
			if got := passes.Load(); got != 1 {
				t.Errorf("cachestat passes after cancel = %d, want 1", got)
			}
		})
	})

	t.Run("skips work when context is already canceled", func(t *testing.T) {
		var passes atomic.Int32
		cachestatFn = func(_ uint, _ *unix.CachestatRange, cstat *unix.Cachestat_t, _ uint) error {
			passes.Add(1)
			*cstat = unix.Cachestat_t{Cache: 16}
			return nil
		}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		pinned.EvictWithRetries(ctx)
		if got := passes.Load(); got != 0 {
			t.Errorf("cachestat passes on canceled context = %d, want 0", got)
		}
	})
}

func TestStartWriteback(t *testing.T) {
	dir := t.TempDir()
	if isTmpfs(t, dir) {
		t.Skip("TMPDIR is on tmpfs, which never writes pages back")
	}
	p := filepath.Join(dir, "memory-ranges")
	if err := os.WriteFile(p, make([]byte, 8<<20), 0o600); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	if err := StartWriteback([]string{p}, nil, func() { close(done) }); err != nil {
		t.Fatalf("StartWriteback: %v", err)
	}
	select {
	case <-done:
	case <-time.After(time.Minute):
		t.Fatal("done never ran")
	}
}

type fakePageCache struct {
	noCachestat bool
	clean       atomic.Bool
	written     atomic.Bool
	writeOuts   atomic.Int32
	onWriteOut  func()
}

func (c *fakePageCache) cachestat(*os.File) (unix.Cachestat_t, error) {
	if c.noCachestat {
		return unix.Cachestat_t{}, unix.ENOSYS
	}
	if c.clean.Load() {
		return unix.Cachestat_t{Cache: 16}, nil
	}
	return unix.Cachestat_t{Cache: 16, Dirty: 16}, nil
}

func (c *fakePageCache) startWriteOut(*os.File, int64, int64) error {
	c.writeOuts.Add(1)
	if c.onWriteOut != nil {
		c.onWriteOut()
	}
	return nil
}

func (c *fakePageCache) writeOut(*os.File) error {
	c.written.Store(true)
	return nil
}

func startFakeWriteback(t *testing.T, pc pageCache) (string, <-chan struct{}) {
	t.Helper()
	p := filepath.Join(t.TempDir(), "memory-ranges")
	if err := os.WriteFile(p, make([]byte, 4<<10), 0o600); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	if err := startWriteback(pc, []time.Duration{time.Millisecond}, []string{p}, nil, func() { close(done) }); err != nil {
		t.Fatalf("startWriteback: %v", err)
	}
	return p, done
}

func TestStartWritebackWaitsForDirtyPages(t *testing.T) {
	pc := &fakePageCache{}
	_, done := startFakeWriteback(t, pc)
	select {
	case <-done:
		t.Fatal("done ran while the file was still dirty")
	case <-time.After(100 * time.Millisecond):
	}
	pc.clean.Store(true)
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("done never ran once the file was clean")
	}
}

func TestStartWritebackKeepsStartingWriteOutWhileDirty(t *testing.T) {
	pc := &fakePageCache{}
	_, done := startFakeWriteback(t, pc)
	deadline := time.Now().Add(10 * time.Second)
	for pc.writeOuts.Load() < 2 {
		if time.Now().After(deadline) {
			t.Fatalf("write-out started %d times while the file stayed dirty, want it again on a later pass", pc.writeOuts.Load())
		}
		time.Sleep(time.Millisecond)
	}
	pc.clean.Store(true)
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("done never ran once the file was clean")
	}
}

func TestStartWritebackDropsUnlinkedDirtyFile(t *testing.T) {
	pc := &fakePageCache{}
	p, done := startFakeWriteback(t, pc)
	if err := os.Remove(p); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("done never ran for an unlinked file that stays dirty")
	}
}

func TestStartWritebackFlushesOnlyWhenAsked(t *testing.T) {
	p := filepath.Join(t.TempDir(), "memory-ranges")
	if err := os.WriteFile(p, make([]byte, 4<<10), 0o600); err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{})
	pc := &fakePageCache{onWriteOut: sync.OnceFunc(func() { close(started) })}
	var tight atomic.Bool
	// Pause each poll pass until the test tells it to proceed.
	passes, proceed, stop := make(chan struct{}), make(chan struct{}), make(chan struct{})
	flush := func() (bool, <-chan struct{}) {
		select {
		case passes <- struct{}{}:
		case <-stop:
			return true, nil
		}
		select {
		case <-proceed:
		case <-stop:
			return true, nil
		}
		return tight.Load(), nil
	}
	done := make(chan struct{})
	if err := startWriteback(pc, []time.Duration{time.Millisecond}, []string{p}, flush, func() { close(done) }); err != nil {
		t.Fatalf("startWriteback: %v", err)
	}
	t.Cleanup(func() {
		pc.clean.Store(true)
		close(stop)
		<-done
	})
	receive(t, passes, "no first pass")
	proceed <- struct{}{}
	// Once pass 2 starts, pass 1 has finished polling without flushing.
	receive(t, passes, "no second pass")
	if got := pc.writeOuts.Load(); got != 0 {
		t.Fatalf("write-out started %d times before flush returned true, want 0", got)
	}
	tight.Store(true)
	proceed <- struct{}{}
	receive(t, started, "write-out didn't start once flush returned true")
	pc.clean.Store(true)
	receive(t, done, "done never ran once the file was clean")
}

func TestStartWritebackFinishesWithoutFlushing(t *testing.T) {
	for _, tc := range []struct {
		name  string
		clear func(t *testing.T, path string, pc *fakePageCache)
	}{
		{
			name: "unlinked",
			clear: func(t *testing.T, path string, _ *fakePageCache) {
				t.Helper()
				if err := os.Remove(path); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "cleaned by kernel",
			clear: func(_ *testing.T, _ string, pc *fakePageCache) {
				pc.clean.Store(true)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := filepath.Join(t.TempDir(), "memory-ranges")
			if err := os.WriteFile(p, make([]byte, 4<<10), 0o600); err != nil {
				t.Fatal(err)
			}
			pc := &fakePageCache{}
			recheck := make(chan struct{})
			parked := make(chan struct{}, 1)
			var calls atomic.Int32
			flush := func() (bool, <-chan struct{}) {
				switch calls.Add(1) {
				case 1:
					return false, recheck
				case 2:
					// Pass 1 has now polled the dirty file without flushing.
					parked <- struct{}{}
					return false, recheck
				default:
					return false, nil
				}
			}
			done := make(chan struct{})
			if err := startWriteback(pc, []time.Duration{0, time.Hour}, []string{p}, flush, func() { close(done) }); err != nil {
				t.Fatalf("startWriteback: %v", err)
			}
			t.Cleanup(func() {
				pc.clean.Store(true)
				select {
				case <-recheck:
				default:
					close(recheck)
				}
			})
			receive(t, parked, "flush never reached second pass")
			if got := pc.writeOuts.Load(); got != 0 {
				t.Fatalf("write-out started %d times while dirty and flush=false, want 0", got)
			}
			tc.clear(t, p, pc)
			close(recheck)
			receive(t, done, "done never ran while flush stayed false")
			if got := pc.writeOuts.Load(); got != 0 {
				t.Errorf("write-out started %d times while flush stayed false, want 0", got)
			}
		})
	}
}

func TestStartWritebackAsksAgainOnRecheck(t *testing.T) {
	p := filepath.Join(t.TempDir(), "memory-ranges")
	if err := os.WriteFile(p, make([]byte, 4<<10), 0o600); err != nil {
		t.Fatal(err)
	}
	// Mark clean on the first write-out so the write-out loop must sleep once
	// before seeing clean pages. Using {0, 1h} verifies both that recheck wakes
	// the 1h deferred sleep and that write-out resets to delays[0] (0).
	pc := &fakePageCache{}
	pc.onWriteOut = func() { pc.clean.Store(true) }
	recheck := make(chan struct{})
	parked := make(chan struct{}, 1)
	woken := make(chan struct{}, 1)
	var calls atomic.Int32
	flush := func() (bool, <-chan struct{}) {
		switch calls.Add(1) {
		case 1:
			return false, recheck
		case 2:
			parked <- struct{}{}
			return false, recheck
		default:
			woken <- struct{}{}
			return true, nil
		}
	}
	done := make(chan struct{})
	if err := startWriteback(pc, []time.Duration{0, time.Hour}, []string{p}, flush, func() { close(done) }); err != nil {
		t.Fatalf("startWriteback: %v", err)
	}
	t.Cleanup(func() {
		pc.clean.Store(true)
		select {
		case <-recheck:
		default:
			close(recheck)
		}
	})
	receive(t, parked, "flush never backed off to the long poll interval")
	close(recheck)
	receive(t, woken, "flush not asked again once recheck was closed")
	receive(t, done, "done never ran")
	if got := pc.writeOuts.Load(); got != 1 {
		t.Errorf("write-out started %d times, want 1", got)
	}
}

func receive(t *testing.T, ch <-chan struct{}, msg string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(10 * time.Second):
		t.Fatal(msg)
	}
}

func TestStartWritebackStopsWriteOutOnUnlink(t *testing.T) {
	p := filepath.Join(t.TempDir(), "memory-ranges")
	if err := os.WriteFile(p, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(p, 3*writeOutChunk); err != nil {
		t.Fatal(err)
	}
	pc := &fakePageCache{onWriteOut: func() { _ = os.Remove(p) }}
	done := make(chan struct{})
	if err := startWriteback(pc, []time.Duration{time.Millisecond}, []string{p}, nil, func() { close(done) }); err != nil {
		t.Fatalf("startWriteback: %v", err)
	}
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("done never ran for a file unlinked during write-out")
	}
	if got := pc.writeOuts.Load(); got != 1 {
		t.Errorf("%d write-out chunks started, want 1 before the file was unlinked", got)
	}
}

func TestStartWritebackStartsWriteOutRightAway(t *testing.T) {
	p := filepath.Join(t.TempDir(), "memory-ranges")
	if err := os.WriteFile(p, make([]byte, 4<<10), 0o600); err != nil {
		t.Fatal(err)
	}
	pc := &fakePageCache{}
	t.Cleanup(func() { pc.clean.Store(true) })
	if err := startWriteback(pc, []time.Duration{30 * time.Second}, []string{p}, nil, nil); err != nil {
		t.Fatalf("startWriteback: %v", err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for pc.writeOuts.Load() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("write-out never started")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestStartWritebackWithoutCachestat(t *testing.T) {
	pc := &fakePageCache{noCachestat: true}
	_, done := startFakeWriteback(t, pc)
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("done never ran")
	}
	if !pc.written.Load() {
		t.Error("done ran without waiting for write-out")
	}
}

func isTmpfs(t *testing.T, dir string) bool {
	t.Helper()
	var fs unix.Statfs_t
	if err := unix.Statfs(dir, &fs); err != nil {
		return false
	}
	return fs.Type == unix.TMPFS_MAGIC
}
