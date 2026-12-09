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

package trash

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

func createFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

// waitCond waits until pred() returns true using the reaper's notifyCh
// broadcast rather than polling with time.Sleep.
func waitCond(t *testing.T, r *Reaper, desc string, pred func() bool) {
	t.Helper()
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	for {
		r.mu.Lock()
		ok := pred()
		ch := r.notifyCh
		r.mu.Unlock()
		if ok {
			return
		}
		select {
		case <-ch:
		case <-timer.C:
			t.Fatalf("timed out waiting for %s", desc)
		}
	}
}

func devOf(t *testing.T, path string) uint64 {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return fileInfoDev(info)
}

func TestRetireAsync(t *testing.T) {
	root := t.TempDir()
	trashDir := filepath.Join(root, ".trash")
	src := filepath.Join(root, "actor-1", "durable-dir")
	createFile(t, filepath.Join(src, "a.txt"), "hello")

	started := make(chan string, 1)
	release := make(chan struct{})

	r := New(t.Context())
	r.workers = 1
	r.removeItemFunc = func(root *os.Root, name, p string) error {
		started <- p
		<-release
		return removeInRoot(root, name)
	}
	r.Start()
	t.Cleanup(func() {
		_ = r.Wait(context.Background())
	})

	if err := r.Retire(t.Context(), trashDir, src, RetireOptions{
		ActorUID: "actor-1",
		Category: CategoryActorDir,
	}); err != nil {
		t.Fatalf("Retire: %v", err)
	}

	// Original path is gone immediately before the worker finishes unlinking.
	if _, err := os.Stat(src); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("src still exists after Retire: %v", err)
	}

	trashedPath := <-started
	dev := devOf(t, trashDir)
	close(release)

	waitCond(t, r, "pendingItems == 0", func() bool {
		acc := r.byDev[dev]
		return acc != nil && acc.pendingItems == 0
	})
	if _, err := os.Stat(trashedPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("trashedPath still exists after drain: %v", err)
	}
}

func TestRetireEmptyDirRemovesInPlace(t *testing.T) {
	root := t.TempDir()
	trashDir := filepath.Join(root, ".trash")
	emptyDir := filepath.Join(root, "actor-empty", "durable-dir")
	if err := os.MkdirAll(emptyDir, 0o755); err != nil {
		t.Fatal(err)
	}

	r := New(t.Context())
	if err := r.Retire(t.Context(), trashDir, emptyDir, RetireOptions{
		ActorUID: "actor-empty",
		Category: CategoryActorDir,
	}); err != nil {
		t.Fatalf("Retire(emptyDir): %v", err)
	}
	if _, err := os.Stat(emptyDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("emptyDir still exists: %v", err)
	}
	if _, err := os.Stat(trashDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("trashDir should not be created for empty dir: %v", err)
	}
}

func TestRemoveAllReadOnlyFallback(t *testing.T) {
	root := t.TempDir()
	trashDir := filepath.Join(root, ".trash")
	src := filepath.Join(root, "actor-ro", "bundles")
	sub := filepath.Join(src, "readonly-dir")
	createFile(t, filepath.Join(sub, "file.txt"), "locked")
	if err := os.Chmod(sub, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = os.Chmod(sub, 0o700)
	})

	r := New(t.Context())
	r.workers = 1
	r.Start()
	t.Cleanup(func() {
		_ = r.Wait(context.Background())
	})

	if err := r.Retire(t.Context(), trashDir, src, RetireOptions{
		ActorUID: "actor-ro",
		Category: CategoryActorDir,
	}); err != nil {
		t.Fatalf("Retire: %v", err)
	}
	dev := devOf(t, trashDir)
	waitCond(t, r, "read-only dir removed", func() bool {
		acc := r.byDev[dev]
		return acc != nil && acc.pendingItems == 0
	})
	entries, err := os.ReadDir(trashDir)
	if err != nil {
		t.Fatalf("ReadDir(trashDir): %v", err)
	}
	if len(entries) != 0 {
		t.Fatalf("trashDir still has %d entries, want 0", len(entries))
	}
}

func TestRetryExhaustionClearsDevAccounting(t *testing.T) {
	root := t.TempDir()
	trashDir := filepath.Join(root, ".trash")
	src := filepath.Join(root, "actor-fail", "durable-dir")
	createFile(t, filepath.Join(src, "file.txt"), "stuck")

	var attempts atomic.Int32
	r := New(t.Context())
	r.workers = 1
	r.maxRetries = 2
	r.baseRetryDelay = 5 * time.Millisecond
	r.removeItemFunc = func(*os.Root, string, string) error {
		attempts.Add(1)
		return errors.New("immutable")
	}
	r.Start()
	t.Cleanup(func() {
		_ = r.Wait(context.Background())
	})

	if err := r.Retire(t.Context(), trashDir, src, RetireOptions{
		ActorUID:       "actor-fail",
		Category:       CategoryActorDir,
		EstimatedBytes: 1234,
	}); err != nil {
		t.Fatalf("Retire: %v", err)
	}

	dev := devOf(t, trashDir)
	waitCond(t, r, "dev accounting cleared after retry exhaustion", func() bool {
		acc := r.byDev[dev]
		return acc != nil && acc.pendingItems == 0 && acc.pendingBytes == 0
	})
	if got := attempts.Load(); got != 2 {
		t.Fatalf("attempts = %d, want 2", got)
	}
}

func TestFIFOHeadroomPreventsOversizedStarvationAndOversubscription(t *testing.T) {
	root := t.TempDir()
	trashDir := filepath.Join(root, ".trash")
	src1 := filepath.Join(root, "a1", "snap")
	src2 := filepath.Join(root, "a2", "snap")
	src3 := filepath.Join(root, "a3", "dir")
	srcNB := filepath.Join(root, "a4", "snap")
	createFile(t, filepath.Join(src1, "img"), "1")
	createFile(t, filepath.Join(src2, "img"), "2")
	createFile(t, filepath.Join(src3, "f"), "3")
	createFile(t, filepath.Join(srcNB, "img"), "4")

	started := make(chan string, 4)
	release := make(chan struct{})

	r := New(t.Context())
	r.workers = 1
	r.maxPendingBytes = 100
	r.removeItemFunc = func(root *os.Root, name, p string) error {
		started <- p
		<-release
		return removeInRoot(root, name)
	}
	r.Start()
	t.Cleanup(func() {
		_ = r.Wait(context.Background())
	})

	// Item 1 (50 bytes) fits immediately and occupies the worker.
	if err := r.Retire(t.Context(), trashDir, src1, RetireOptions{
		ActorUID:       "a1",
		Category:       CategoryLocalSnapshot,
		EstimatedBytes: 50,
	}); err != nil {
		t.Fatalf("Retire(src1): %v", err)
	}
	<-started
	dev := devOf(t, trashDir)

	// Item 2 (oversized 150 bytes) must wait in FIFO queue.
	retire2Done := make(chan error, 1)
	go func() {
		retire2Done <- r.Retire(t.Context(), trashDir, src2, RetireOptions{
			ActorUID:       "a2",
			Category:       CategoryLocalSnapshot,
			EstimatedBytes: 150,
		})
	}()
	waitCond(t, r, "src2 queued as waiter 1", func() bool {
		return len(r.byDev[dev].waiters) == 1
	})

	// Item 3 (0-byte actor dir) arrives behind src2 and must NOT cut in line
	// ahead of src2 (preventing oversized starvation).
	retire3Done := make(chan error, 1)
	go func() {
		retire3Done <- r.Retire(t.Context(), trashDir, src3, RetireOptions{
			ActorUID: "a3",
			Category: CategoryActorDir,
		})
	}()
	waitCond(t, r, "src3 queued as waiter 2", func() bool {
		return len(r.byDev[dev].waiters) == 2
	})

	// NonBlocking bypasses headroom immediately without cutting the FIFO queue.
	if err := r.Retire(t.Context(), trashDir, srcNB, RetireOptions{
		ActorUID:       "a4",
		Category:       CategoryLocalSnapshot,
		EstimatedBytes: 10,
		NonBlocking:    true,
	}); err != nil {
		t.Fatalf("Retire(srcNB, NonBlocking): %v", err)
	}

	// Neither src2 nor src3 should have completed while release is open.
	select {
	case err := <-retire2Done:
		t.Fatalf("src2 returned early: %v", err)
	case err := <-retire3Done:
		t.Fatalf("src3 cut in line ahead of src2: %v", err)
	default:
	}

	close(release)
	if err := <-retire2Done; err != nil {
		t.Fatalf("Retire(src2): %v", err)
	}
	if err := <-retire3Done; err != nil {
		t.Fatalf("Retire(src3): %v", err)
	}
	waitCond(t, r, "all items drained", func() bool {
		acc := r.byDev[dev]
		return acc.pendingItems == 0 && acc.pendingBytes == 0 && len(acc.waiters) == 0
	})
}

func TestRetireAndSweepRefuseSymlinkTrashDir(t *testing.T) {
	root := t.TempDir()
	victim := filepath.Join(root, "victim")
	createFile(t, filepath.Join(victim, "keep.txt"), "important")

	// Replace .trash with a symlink pointing to victim.
	symlinkTrash := filepath.Join(root, ".trash")
	if err := os.Symlink(victim, symlinkTrash); err != nil {
		t.Fatal(err)
	}

	srcSync := filepath.Join(root, "sync-dir")
	createFile(t, filepath.Join(srcSync, "f"), "data")
	srcNB := filepath.Join(root, "nb-dir")
	createFile(t, filepath.Join(srcNB, "f"), "data")

	r := New(t.Context())
	r.workers = 1
	r.Start(symlinkTrash)
	t.Cleanup(func() {
		_ = r.Wait(context.Background())
	})

	// Blocking Retire refuses the symlink and falls back to removing srcSync directly.
	if err := r.Retire(t.Context(), symlinkTrash, srcSync, RetireOptions{ActorUID: "a"}); err != nil {
		t.Fatalf("Retire(sync fallback): %v", err)
	}
	if _, err := os.Stat(srcSync); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("srcSync still exists after sync fallback: %v", err)
	}

	// NonBlocking Retire returns an error without touching srcNB.
	if err := r.Retire(t.Context(), symlinkTrash, srcNB, RetireOptions{ActorUID: "a", NonBlocking: true}); err == nil {
		t.Fatal("Retire(NonBlocking) = nil, want error for symlink trashDir")
	}
	if _, err := os.Stat(srcNB); err != nil {
		t.Fatalf("srcNB should remain after NonBlocking failure: %v", err)
	}

	// Wait for sweepStartup to finish and verify victim was never touched.
	if err := r.Wait(t.Context()); err != nil {
		t.Fatalf("Wait: %v", err)
	}
	if _, err := os.Stat(filepath.Join(victim, "keep.txt")); err != nil {
		t.Fatalf("victim file was deleted through symlinked .trash: %v", err)
	}
}

func TestStartupSweepSkipsLiveInstanceEntries(t *testing.T) {
	root := t.TempDir()
	trash1 := filepath.Join(root, "actors", ".trash")
	trash2 := filepath.Join(root, "snapshots", ".trash")
	orphan1 := filepath.Join(trash1, "old-actor-1")
	orphan2 := filepath.Join(trash2, "old-snap-2")
	createFile(t, filepath.Join(orphan1, "f"), "a")
	createFile(t, filepath.Join(orphan2, "f"), "b")

	liveSrc := filepath.Join(root, "actors", "live-actor", "durable-dir")
	createFile(t, filepath.Join(liveSrc, "f"), "live")

	var liveRemoves atomic.Int32
	removed := make(chan string, 4)
	releaseWorker := make(chan struct{})
	r := New(t.Context())
	r.workers = 1
	r.removeItemFunc = func(root *os.Root, name, p string) error {
		<-releaseWorker
		if filepath.Dir(p) == trash1 && filepath.Base(p) != "old-actor-1" {
			liveRemoves.Add(1)
		}
		err := removeInRoot(root, name)
		removed <- p
		return err
	}
	if err := r.Retire(t.Context(), trash1, liveSrc, RetireOptions{ActorUID: "live-actor", Category: CategoryActorDir}); err != nil {
		t.Fatalf("Retire(liveSrc): %v", err)
	}
	dev := devOf(t, trash1)
	r.Start(trash1, trash2)
	// Second Start must be a no-op.
	r.Start(trash1, trash2)
	t.Cleanup(func() {
		_ = r.Wait(context.Background())
	})

	// Hold the worker until sweepStartup has scanned both trash dirs while
	// liveSrc's retired dir is still on disk in trash1.
	waitCond(t, r, "sweepStartup enqueued both orphans", func() bool {
		acc := r.byDev[dev]
		return acc != nil && acc.pendingItems == 3
	})
	close(releaseWorker)

	seen := map[string]bool{}
	for range 3 {
		select {
		case p := <-removed:
			seen[p] = true
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for startup sweep; saw %v", seen)
		}
	}
	if !seen[orphan1] || !seen[orphan2] {
		t.Fatalf("startup sweep removed %v, want %q and %q", seen, orphan1, orphan2)
	}
	if got := liveRemoves.Load(); got != 1 {
		t.Fatalf("live item removed %d times, want 1 (startup sweep must not double-enqueue)", got)
	}
}

func TestNilReaperRemovesSynchronously(t *testing.T) {
	root := t.TempDir()
	src := filepath.Join(root, "dir")
	createFile(t, filepath.Join(src, "f"), "data")

	var r *Reaper
	if err := r.Retire(t.Context(), filepath.Join(root, ".trash"), src, RetireOptions{ActorUID: "a"}); err != nil {
		t.Fatalf("nil Retire: %v", err)
	}
	if _, err := os.Stat(src); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("src still exists after nil Retire: %v", err)
	}
}

func TestCancelHeadroomWaiterUnblocksLaterWaiter(t *testing.T) {
	root := t.TempDir()
	trashDir := filepath.Join(root, ".trash")
	src1 := filepath.Join(root, "a1", "snap")
	src2 := filepath.Join(root, "a2", "snap")
	src3 := filepath.Join(root, "a3", "snap")
	createFile(t, filepath.Join(src1, "img"), "1")
	createFile(t, filepath.Join(src2, "img"), "2")
	createFile(t, filepath.Join(src3, "img"), "3")

	started := make(chan string, 3)
	release := make(chan struct{})

	r := New(t.Context())
	r.workers = 1
	r.maxPendingBytes = 100
	r.removeItemFunc = func(root *os.Root, name, p string) error {
		started <- p
		<-release
		return removeInRoot(root, name)
	}
	r.Start()
	t.Cleanup(func() {
		_ = r.Wait(context.Background())
	})

	// Item 1 (50 bytes) occupies the worker.
	if err := r.Retire(t.Context(), trashDir, src1, RetireOptions{
		ActorUID:       "a1",
		Category:       CategoryLocalSnapshot,
		EstimatedBytes: 50,
	}); err != nil {
		t.Fatalf("Retire(src1): %v", err)
	}
	<-started
	dev := devOf(t, trashDir)

	// Waiter 2 (oversized 150 bytes) blocks at the head of the FIFO queue.
	ctx2, cancel2 := context.WithCancel(t.Context())
	defer cancel2()
	retire2Done := make(chan error, 1)
	go func() {
		retire2Done <- r.Retire(ctx2, trashDir, src2, RetireOptions{
			ActorUID:       "a2",
			Category:       CategoryLocalSnapshot,
			EstimatedBytes: 150,
		})
	}()
	waitCond(t, r, "src2 queued as waiter 1", func() bool {
		return len(r.byDev[dev].waiters) == 1
	})

	// Waiter 3 (20 bytes) would fit (50+20 <= 100), but waits behind src2 in FIFO order.
	retire3Done := make(chan error, 1)
	go func() {
		retire3Done <- r.Retire(t.Context(), trashDir, src3, RetireOptions{
			ActorUID:       "a3",
			Category:       CategoryLocalSnapshot,
			EstimatedBytes: 20,
		})
	}()
	waitCond(t, r, "src3 queued as waiter 2", func() bool {
		return len(r.byDev[dev].waiters) == 2
	})

	// Canceling waiter 2 should return context.Canceled and immediately wake waiter 3.
	cancel2()
	if err := <-retire2Done; !errors.Is(err, context.Canceled) {
		t.Fatalf("Retire(src2) = %v, want context.Canceled", err)
	}
	if err := <-retire3Done; err != nil {
		t.Fatalf("Retire(src3) = %v, want nil", err)
	}

	r.mu.Lock()
	acc := r.byDev[dev]
	gotItems, gotBytes, gotWaiters := acc.pendingItems, acc.pendingBytes, len(acc.waiters)
	r.mu.Unlock()
	if gotItems != 2 || gotBytes != 70 || gotWaiters != 0 {
		t.Fatalf("accounting after cancel = (items=%d, bytes=%d, waiters=%d), want (2, 70, 0)",
			gotItems, gotBytes, gotWaiters)
	}

	close(release)
	if err := r.WaitIdle(t.Context()); err != nil {
		t.Fatalf("WaitIdle: %v", err)
	}
	r.mu.Lock()
	gotItems, gotBytes = r.byDev[dev].pendingItems, r.byDev[dev].pendingBytes
	r.mu.Unlock()
	if gotItems != 0 || gotBytes != 0 {
		t.Fatalf("accounting after drain = (items=%d, bytes=%d), want (0, 0)", gotItems, gotBytes)
	}
}

func TestContextCancelAndWaitLeaveQueuedItemsInTrash(t *testing.T) {
	root := t.TempDir()
	trashDir := filepath.Join(root, ".trash")
	src1 := filepath.Join(root, "a1", "dir")
	src2 := filepath.Join(root, "a2", "dir")
	createFile(t, filepath.Join(src1, "f"), "1")
	createFile(t, filepath.Join(src2, "f"), "2")

	started := make(chan string, 2)
	release := make(chan struct{})
	var removedCount atomic.Int32

	reaperCtx, cancelReaper := context.WithCancel(t.Context())
	defer cancelReaper()

	r := New(reaperCtx)
	r.workers = 1
	r.removeItemFunc = func(root *os.Root, name, p string) error {
		removedCount.Add(1)
		started <- p
		<-release
		return removeInRoot(root, name)
	}
	r.Start()

	if err := r.Retire(t.Context(), trashDir, src1, RetireOptions{ActorUID: "a1"}); err != nil {
		t.Fatalf("Retire(src1): %v", err)
	}
	<-started
	if err := r.Retire(t.Context(), trashDir, src2, RetireOptions{ActorUID: "a2"}); err != nil {
		t.Fatalf("Retire(src2): %v", err)
	}

	// Canceling the reaper's context must prevent workers from dequeuing src2
	// even before Wait is called.
	cancelReaper()
	close(release)

	if err := r.Wait(t.Context()); err != nil {
		t.Fatalf("Wait: %v", err)
	}
	if got := removedCount.Load(); got != 1 {
		t.Fatalf("removedCount = %d, want 1 (src2 should remain queued in .trash)", got)
	}
	entries, err := os.ReadDir(trashDir)
	if err != nil {
		t.Fatalf("ReadDir(trashDir): %v", err)
	}
	if len(entries) != 1 {
		t.Fatalf("trashDir has %d entries, want 1 leftover queued item", len(entries))
	}
}

func TestRenameFailureReleasesHeadroomReservation(t *testing.T) {
	root := t.TempDir()
	trashDir := filepath.Join(root, ".trash")
	oldTrash := filepath.Join(root, ".trash-old")
	victim := filepath.Join(root, "victim")
	src1 := filepath.Join(root, "a1", "dir")
	src2 := filepath.Join(root, "a2", "dir")
	createFile(t, filepath.Join(victim, "keep.txt"), "important")
	createFile(t, filepath.Join(src1, "f"), "1")
	createFile(t, filepath.Join(src2, "f"), "2")

	started := make(chan string, 2)
	release := make(chan struct{})

	r := New(t.Context())
	r.workers = 1
	r.maxPendingItems = 1
	r.removeItemFunc = func(root *os.Root, name, p string) error {
		started <- p
		<-release
		return removeInRoot(root, name)
	}
	r.Start()
	t.Cleanup(func() {
		_ = r.Wait(context.Background())
	})

	if err := r.Retire(t.Context(), trashDir, src1, RetireOptions{
		ActorUID:       "a1",
		Category:       CategoryLocalSnapshot,
		EstimatedBytes: 100,
	}); err != nil {
		t.Fatalf("Retire(src1): %v", err)
	}
	<-started
	dev := devOf(t, trashDir)

	// Block src2 in reserveHeadroom, then swap .trash for a symlink to victim.
	retire2Done := make(chan error, 1)
	go func() {
		retire2Done <- r.Retire(t.Context(), trashDir, src2, RetireOptions{
			ActorUID:       "a2",
			Category:       CategoryLocalSnapshot,
			EstimatedBytes: 250,
		})
	}()
	waitCond(t, r, "src2 waiting for headroom", func() bool {
		return len(r.byDev[dev].waiters) == 1
	})

	if err := os.Rename(trashDir, oldTrash); err != nil {
		t.Fatalf("Rename(.trash): %v", err)
	}
	if err := os.Symlink(victim, trashDir); err != nil {
		t.Fatalf("Symlink(.trash): %v", err)
	}

	// Release item 1: src2 wakes with a reserved slot, renameIntoTrash refuses
	// the symlink, releases its reservation, and falls back to sync removal.
	close(release)
	if err := <-retire2Done; err != nil {
		t.Fatalf("Retire(src2): %v", err)
	}
	if _, err := os.Stat(src2); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("src2 still exists after sync fallback: %v", err)
	}
	if _, err := os.Stat(filepath.Join(victim, "keep.txt")); err != nil {
		t.Fatalf("victim was touched through symlinked .trash: %v", err)
	}

	r.mu.Lock()
	acc := r.byDev[dev]
	gotItems, gotBytes := acc.pendingItems, acc.pendingBytes
	r.mu.Unlock()
	if gotItems != 0 || gotBytes != 0 {
		t.Fatalf("accounting after rename failure = (items=%d, bytes=%d), want (0, 0)", gotItems, gotBytes)
	}
}

func TestSafeNamePart(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"", "unknown"},
		{"/", "unknown"},
		{".", "unknown"},
		{"..", "unknown"},
		{"actor-1", "actor-1"},
		{"nested/actor-2", "actor-2"},
	}
	for _, tc := range cases {
		if got := safeNamePart(tc.in); got != tc.want {
			t.Errorf("safeNamePart(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}
