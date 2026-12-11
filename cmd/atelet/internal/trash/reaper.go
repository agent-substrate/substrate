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

// Package trash renames directories aside into per-mount .trash directories
// and removes them on a bounded background worker pool.
package trash

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"go.ate.dev/substrate/internal/imagecache"
	"golang.org/x/sys/unix"
)

const (
	defaultWorkers         = 2
	defaultMaxPendingItems = 64
	defaultMaxPendingBytes = int64(4 << 30) // 4 GiB per filesystem for tracked snapshot bytes
	defaultMaxRetries      = 5
	defaultBaseRetryDelay  = 500 * time.Millisecond
)

// Category identifies what a retired directory held, for naming and logs.
type Category string

const (
	CategoryActorDir      Category = "actor_dir"
	CategoryLocalSnapshot Category = "local_snapshot"
	categoryStartupSweep  Category = "startup_sweep"
)

// RetireOptions configures a Retire call.
type RetireOptions struct {
	ActorUID string
	Category Category
	// EstimatedBytes is the pre-known allocated byte size of the retired tree.
	// Local snapshots pass their measured size; actor directories pass 0 (and
	// are bounded by the per-filesystem item ceiling rather than walking the
	// tree synchronously).
	EstimatedBytes int64
	// NonBlocking skips headroom waits and does not fall back to synchronous
	// removal on rename failure, for callers holding a lock.
	NonBlocking bool
}

type item struct {
	path           string
	trashDir       string
	name           string
	actorUID       string
	category       Category
	dev            uint64
	estimatedBytes int64
	attempts       int
}

type headroomWaiter struct {
	incomingBytes int64
	ch            chan struct{}
}

type devAccounting struct {
	pendingItems int
	pendingBytes int64
	waiters      []*headroomWaiter
}

// Reaper renames directories into per-mount .trash directories and unlinks
// them asynchronously with per-filesystem item and snapshot-byte backpressure.
type Reaper struct {
	ctx             context.Context
	instancePrefix  string
	workers         int
	maxPendingItems int
	maxPendingBytes int64
	maxRetries      int
	baseRetryDelay  time.Duration
	removeItemFunc  func(root *os.Root, name, fullPath string) error

	seq atomic.Uint64
	wg  sync.WaitGroup

	mu       sync.Mutex
	started  bool
	sweeping bool
	closing  bool
	closeCh  chan struct{}
	queue    []*item
	byDev    map[uint64]*devAccounting
	workCh   chan struct{}
	notifyCh chan struct{}
}

// New creates a Reaper bound to ctx. Call Start to launch its workers and
// startup sweep.
func New(ctx context.Context) *Reaper {
	return &Reaper{
		ctx:             ctx,
		instancePrefix:  rand.Text()[:8] + "-",
		workers:         defaultWorkers,
		maxPendingItems: defaultMaxPendingItems,
		maxPendingBytes: defaultMaxPendingBytes,
		maxRetries:      defaultMaxRetries,
		baseRetryDelay:  defaultBaseRetryDelay,
		removeItemFunc:  defaultRemoveItem,
		closeCh:         make(chan struct{}),
		byDev:           map[uint64]*devAccounting{},
		workCh:          make(chan struct{}, 1),
		notifyCh:        make(chan struct{}),
	}
}

// Start launches the worker pool and sweeps any entries left in trashDirs from
// a previous run asynchronously. Calling Start more than once is a no-op.
func (r *Reaper) Start(trashDirs ...string) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.started || r.closing {
		return
	}
	r.started = true

	for range r.workers {
		r.wg.Go(r.runWorker)
	}
	if len(trashDirs) > 0 {
		r.sweeping = true
		dirs := append([]string(nil), trashDirs...)
		r.wg.Go(func() {
			r.sweepStartup(dirs)
		})
	}
}

// Wait stops dequeuing new items and waits for in-flight removals to finish
// until ctx ends. Unprocessed items remain in .trash for the next startup sweep.
func (r *Reaper) Wait(ctx context.Context) error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	if !r.closing {
		r.closing = true
		close(r.closeCh)
		r.broadcastLocked()
	}
	r.mu.Unlock()
	r.signalWork()

	done := make(chan struct{})
	go func() {
		r.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// WaitIdle blocks until all currently queued removals across all filesystems
// finish, or ctx (or the reaper's context) ends.
func (r *Reaper) WaitIdle(ctx context.Context) error {
	if r == nil {
		return nil
	}
	for {
		r.mu.Lock()
		pending := 0
		for _, acc := range r.byDev {
			pending += acc.pendingItems
		}
		if !r.sweeping && pending == 0 {
			r.mu.Unlock()
			return nil
		}
		if r.closing {
			r.mu.Unlock()
			return context.Canceled
		}
		if err := r.ctx.Err(); err != nil {
			r.mu.Unlock()
			return err
		}
		ch := r.notifyCh
		r.mu.Unlock()

		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		case <-r.closeCh:
			return context.Canceled
		case <-r.ctx.Done():
			return r.ctx.Err()
		}
	}
}

// Retire moves path into trashDir and enqueues it for background removal.
// An empty directory is removed in place without entering trashDir.
// A nil Reaper removes path synchronously.
func (r *Reaper) Retire(ctx context.Context, trashDir, path string, opts RetireOptions) error {
	if r == nil {
		return removeAll(path)
	}
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	if info.IsDir() {
		// Remove empty directories in one syscall so ResetActorDirs cycles do
		// not fill the pending-item ceiling with empty directories.
		if err := os.Remove(path); err == nil || errors.Is(err, os.ErrNotExist) {
			return nil
		}
	}

	root, dev, err := openTrashRoot(trashDir, true)
	if err != nil {
		if opts.NonBlocking {
			return err
		}
		slog.WarnContext(ctx, "Failed to open trash directory; removing synchronously",
			slog.String("path", path), slog.String("trashDir", trashDir), slog.Any("err", err))
		return removeAll(path)
	}
	_ = root.Close()

	estimatedBytes := max(opts.EstimatedBytes, 0)
	reserved := false
	if !opts.NonBlocking {
		if err := r.reserveHeadroom(ctx, dev, estimatedBytes); err != nil {
			return err
		}
		reserved = true
	}

	category := opts.Category
	if category == "" {
		category = CategoryActorDir
	}
	name := fmt.Sprintf("%s%s-%s-%d-%d", r.instancePrefix, safeNamePart(opts.ActorUID), category, time.Now().UnixNano(), r.seq.Add(1))
	dst := filepath.Join(trashDir, name)
	if err := renameIntoTrash(trashDir, path, name); err != nil {
		if reserved {
			r.releaseReservation(dev, estimatedBytes)
		}
		if errors.Is(err, os.ErrNotExist) {
			// Only treat ENOENT as already-gone if path itself vanished;
			// otherwise trashDir may have been removed concurrently.
			if _, statErr := os.Lstat(path); errors.Is(statErr, os.ErrNotExist) {
				return nil
			}
		}
		if opts.NonBlocking {
			return err
		}
		slog.WarnContext(ctx, "Failed to move directory to trash; removing synchronously",
			slog.String("path", path), slog.String("trashDir", trashDir), slog.Any("err", err))
		return removeAll(path)
	}

	r.enqueue(&item{
		path:           dst,
		trashDir:       trashDir,
		name:           name,
		actorUID:       opts.ActorUID,
		category:       category,
		dev:            dev,
		estimatedBytes: estimatedBytes,
	}, reserved)
	return nil
}

// openTrashRoot verifies that trashDir is a real directory (not a symlink) and
// returns an open *os.Root and its filesystem device ID. When create is true,
// a missing trashDir is created first.
func openTrashRoot(trashDir string, create bool) (*os.Root, uint64, error) {
	info, err := os.Lstat(trashDir)
	if errors.Is(err, os.ErrNotExist) {
		if !create {
			return nil, 0, err
		}
		if err := os.MkdirAll(filepath.Dir(trashDir), 0o755); err != nil {
			return nil, 0, err
		}
		if err := os.Mkdir(trashDir, 0o700); err != nil && !errors.Is(err, os.ErrExist) {
			return nil, 0, err
		}
		info, err = os.Lstat(trashDir)
	}
	if err != nil {
		return nil, 0, err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return nil, 0, fmt.Errorf("trash path %s is not a real directory", trashDir)
	}
	root, err := os.OpenRoot(trashDir)
	if err != nil {
		return nil, 0, err
	}
	rootInfo, err := root.Stat(".")
	if err != nil {
		_ = root.Close()
		return nil, 0, err
	}
	if !os.SameFile(info, rootInfo) {
		_ = root.Close()
		return nil, 0, fmt.Errorf("trash path %s changed while opening", trashDir)
	}
	return root, fileInfoDev(rootInfo), nil
}

// renameIntoTrash opens trashDir without following symlinks and renames srcPath
// into it by directory fd so a concurrent symlink swap on trashDir cannot
// redirect the rename.
func renameIntoTrash(trashDir, srcPath, name string) error {
	fd, err := unix.Open(trashDir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return fmt.Errorf("while opening trash directory %s: %w", trashDir, err)
	}
	defer func() { _ = unix.Close(fd) }()
	return unix.Renameat(unix.AT_FDCWD, srcPath, fd, name)
}

func (r *Reaper) canFitLocked(acc *devAccounting, incomingBytes int64) bool {
	if acc.pendingItems >= r.maxPendingItems {
		return false
	}
	if acc.pendingItems == 0 {
		return true
	}
	if acc.pendingBytes >= r.maxPendingBytes {
		return false
	}
	if incomingBytes > 0 && acc.pendingBytes+incomingBytes > r.maxPendingBytes {
		return false
	}
	return true
}

// reserveHeadroom reserves one item slot and incomingBytes on dev in strict
// FIFO order, preventing both oversubscription and starvation of oversized
// snapshot retirements behind a trickle of small retires.
func (r *Reaper) reserveHeadroom(ctx context.Context, dev uint64, incomingBytes int64) error {
	r.mu.Lock()
	if r.closing {
		r.mu.Unlock()
		return context.Canceled
	}
	if err := r.ctx.Err(); err != nil {
		r.mu.Unlock()
		return err
	}
	acc := r.devAccountLocked(dev)
	if len(acc.waiters) == 0 && r.canFitLocked(acc, incomingBytes) {
		acc.pendingItems++
		acc.pendingBytes += incomingBytes
		r.mu.Unlock()
		return nil
	}
	w := &headroomWaiter{
		incomingBytes: incomingBytes,
		ch:            make(chan struct{}),
	}
	acc.waiters = append(acc.waiters, w)
	r.broadcastLocked()
	r.mu.Unlock()

	var waitErr error
	select {
	case <-w.ch:
		return nil
	case <-ctx.Done():
		waitErr = ctx.Err()
	case <-r.closeCh:
		waitErr = context.Canceled
	case <-r.ctx.Done():
		waitErr = r.ctx.Err()
	}

	r.mu.Lock()
	if idx := slices.Index(acc.waiters, w); idx >= 0 {
		acc.waiters = slices.Delete(acc.waiters, idx, idx+1)
		r.wakeWaitersLocked(acc)
		r.broadcastLocked()
	} else {
		// Another goroutine already popped w and reserved its slot before we
		// re-acquired r.mu; release that reservation now.
		acc.pendingItems = max(acc.pendingItems-1, 0)
		acc.pendingBytes = max(acc.pendingBytes-incomingBytes, 0)
		r.wakeWaitersLocked(acc)
		r.broadcastLocked()
	}
	r.mu.Unlock()
	return waitErr
}

func (r *Reaper) releaseReservation(dev uint64, bytes int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if acc, ok := r.byDev[dev]; ok {
		acc.pendingItems = max(acc.pendingItems-1, 0)
		acc.pendingBytes = max(acc.pendingBytes-bytes, 0)
		r.wakeWaitersLocked(acc)
	}
	r.broadcastLocked()
}

func (r *Reaper) wakeWaitersLocked(acc *devAccounting) {
	if r.closing {
		return
	}
	for len(acc.waiters) > 0 && r.canFitLocked(acc, acc.waiters[0].incomingBytes) {
		w := acc.waiters[0]
		acc.waiters[0] = nil
		acc.waiters = acc.waiters[1:]
		acc.pendingItems++
		acc.pendingBytes += w.incomingBytes
		close(w.ch)
	}
	if len(acc.waiters) == 0 {
		acc.waiters = nil
	}
}

func (r *Reaper) enqueue(it *item, alreadyReserved bool) {
	r.mu.Lock()
	if !alreadyReserved {
		acc := r.devAccountLocked(it.dev)
		acc.pendingItems++
		acc.pendingBytes += it.estimatedBytes
	}
	r.queue = append(r.queue, it)
	r.broadcastLocked()
	r.mu.Unlock()
	r.signalWork()
}

func (r *Reaper) devAccountLocked(dev uint64) *devAccounting {
	acc, ok := r.byDev[dev]
	if !ok {
		acc = &devAccounting{}
		r.byDev[dev] = acc
	}
	return acc
}

func (r *Reaper) signalWork() {
	select {
	case r.workCh <- struct{}{}:
	default:
	}
}

func (r *Reaper) broadcastLocked() {
	close(r.notifyCh)
	r.notifyCh = make(chan struct{})
}

func (r *Reaper) pop() *item {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closing || r.ctx.Err() != nil || len(r.queue) == 0 {
		return nil
	}
	it := r.queue[0]
	r.queue[0] = nil
	r.queue = r.queue[1:]
	if len(r.queue) == 0 {
		r.queue = nil
	} else {
		r.signalWork()
	}
	return it
}

func (r *Reaper) runWorker() {
	for {
		if it := r.pop(); it != nil {
			r.processItem(it)
			continue
		}
		r.mu.Lock()
		closing := r.closing
		r.mu.Unlock()
		if closing || r.ctx.Err() != nil {
			return
		}
		select {
		case <-r.workCh:
		case <-r.closeCh:
			return
		case <-r.ctx.Done():
			return
		}
	}
}

func (r *Reaper) processItem(it *item) {
	start := time.Now()
	err := r.removeItem(it)
	elapsed := time.Since(start)
	it.attempts++

	if err == nil {
		r.finishItem(it)
		slog.DebugContext(r.ctx, "Removed retired directory",
			slog.String("actorUID", it.actorUID),
			slog.String("category", string(it.category)),
			slog.String("path", it.path),
			slog.Duration("took", elapsed))
		return
	}

	slog.WarnContext(r.ctx, "Failed to remove retired directory",
		slog.String("actorUID", it.actorUID),
		slog.String("category", string(it.category)),
		slog.String("path", it.path),
		slog.Int("attempt", it.attempts),
		slog.Any("err", err))

	r.mu.Lock()
	canRetry := !r.closing && r.ctx.Err() == nil && it.attempts < r.maxRetries
	r.mu.Unlock()
	if !canRetry {
		r.finishItem(it)
		return
	}

	delay := r.baseRetryDelay << min(it.attempts-1, 6)
	r.wg.Go(func() {
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-timer.C:
			r.mu.Lock()
			if r.closing || r.ctx.Err() != nil {
				r.mu.Unlock()
				r.finishItem(it)
				return
			}
			r.queue = append(r.queue, it)
			r.mu.Unlock()
			r.signalWork()
		case <-r.closeCh:
			r.finishItem(it)
		case <-r.ctx.Done():
			r.finishItem(it)
		}
	})
}

func (r *Reaper) removeItem(it *item) error {
	// Keep the verified trash root open for the entire removal so a compromised
	// worker replacing .trash with a symlink cannot redirect deletion or chmod
	// outside .trash.
	root, _, err := openTrashRoot(it.trashDir, false)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	defer func() { _ = root.Close() }()
	return r.removeItemFunc(root, it.name, it.path)
}

func defaultRemoveItem(root *os.Root, name, _ string) error {
	return removeInRoot(root, name)
}

// removeInRoot removes name inside root, falling back to making directories
// writable through root on permission errors (such as read-only directories in
// unpacked images or guest-chmodded workspaces).
func removeInRoot(root *os.Root, name string) error {
	err := root.RemoveAll(name)
	if err == nil || !errors.Is(err, os.ErrPermission) {
		return err
	}
	_ = fs.WalkDir(root.FS(), name, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			if errors.Is(walkErr, os.ErrPermission) {
				_ = root.Chmod(p, 0o700)
			}
			return nil
		}
		if d.IsDir() {
			_ = root.Chmod(p, 0o700)
		}
		return nil
	})
	return root.RemoveAll(name)
}

func (r *Reaper) finishItem(it *item) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if acc, ok := r.byDev[it.dev]; ok {
		acc.pendingItems = max(acc.pendingItems-1, 0)
		acc.pendingBytes = max(acc.pendingBytes-it.estimatedBytes, 0)
		r.wakeWaitersLocked(acc)
	}
	r.broadcastLocked()
}

func (r *Reaper) sweepStartup(trashDirs []string) {
	defer func() {
		r.mu.Lock()
		r.sweeping = false
		r.broadcastLocked()
		r.mu.Unlock()
	}()
	for _, dir := range trashDirs {
		if r.ctx.Err() != nil {
			return
		}
		root, dev, err := openTrashRoot(dir, false)
		if err != nil {
			if !errors.Is(err, os.ErrNotExist) {
				slog.WarnContext(r.ctx, "Failed to sweep trash directory at startup",
					slog.String("trashDir", dir), slog.Any("err", err))
			}
			continue
		}
		entries, err := fs.ReadDir(root.FS(), ".")
		_ = root.Close()
		if err != nil {
			slog.WarnContext(r.ctx, "Failed to sweep trash directory at startup",
				slog.String("trashDir", dir), slog.Any("err", err))
			continue
		}
		for _, entry := range entries {
			// Skip entries retired by this Reaper instance so startup sweep
			// never double-enqueues live items from concurrent Retire calls.
			if strings.HasPrefix(entry.Name(), r.instancePrefix) {
				continue
			}
			r.mu.Lock()
			closing := r.closing
			r.mu.Unlock()
			if closing || r.ctx.Err() != nil {
				return
			}
			r.enqueue(&item{
				path:     filepath.Join(dir, entry.Name()),
				trashDir: dir,
				name:     entry.Name(),
				category: categoryStartupSweep,
				dev:      dev,
			}, false)
		}
	}
}

// removeAll removes path, falling back to imagecache.RemoveAllWritable on
// permission errors (such as read-only directories in unpacked images or
// guest-chmodded workspaces).
func removeAll(path string) error {
	err := os.RemoveAll(path)
	if err == nil || !errors.Is(err, os.ErrPermission) {
		return err
	}
	return imagecache.RemoveAllWritable(path)
}

func fileInfoDev(info os.FileInfo) uint64 {
	if st, ok := info.Sys().(*syscall.Stat_t); ok {
		return uint64(st.Dev)
	}
	return 0
}

func safeNamePart(s string) string {
	if s == "" {
		return "unknown"
	}
	base := filepath.Base(s)
	if base == "." || base == ".." || base == string(filepath.Separator) {
		return "unknown"
	}
	return base
}
