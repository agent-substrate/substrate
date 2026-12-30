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

package main

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"

	"go.ate.dev/substrate/internal/ateworker/cgroup"
	"go.ate.dev/substrate/internal/ocispec"
	"go.ate.dev/substrate/internal/proto/ateworkerpb"
	"go.ate.dev/substrate/internal/snapshotcache"
	"golang.org/x/sys/unix"
)

// Checkpointing writes about as much page cache as the sandbox holds. The new
// pages.img file would evict clean pages or throttle the sentry if it were
// charged to <uid>-_sandbox under the actor's memory limit.
// checkpointIsolated either raises the leaf's memory.high for the checkpoint,
// or moves the sentry into a sibling <uid>-_ckpt cgroup with
// memory.max = "max" and cpu.max copied from <uid>-_sandbox. Both paths raise
// cpu.weight to TransitionCPUWeight during checkpointing and restore
// DefaultCPUWeight if the sandbox stays alive.
//
// The cgroup that holds the cache is removed after sandbox teardown, the leaf
// by `runsc delete` or <uid>-_ckpt. That leaves the cache charged to the
// worker scope for fast local Resume. dropActorCheckpointCacheAsync unlinks
// non-preserved files in the restore dir or evicts preserved checkpoint page
// cache via POSIX_FADV_DONTNEED once background restore page loading completes.

const (
	// checkpointCgroupSuffix uses a leading underscore like _sandbox so it cannot
	// collide with a DNS-label application container leaf (<uid>-<container>).
	checkpointCgroupSuffix = "-_ckpt"
)

type checkpointCgroup struct {
	leaf string
	dir  string
	pid  int
}

func checkpointCgroupDir(root, actorUID string) string {
	return filepath.Join(root, actorUID+checkpointCgroupSuffix)
}

// isolateCheckpointCache moves the actor's sentry from its sandbox leaf into a
// sibling <uid>-_ckpt cgroup, preserving the sandbox leaf's cpu.max so checkpoint
// serialization remains capped to the actor's CPU limit while raising cpu.weight
// to TransitionCPUWeight so checkpointing is not starved by steady-state actors.
// cacheHigh, when set, is the sibling's memory.high.
func isolateCheckpointCache(root string, actorDirs *ateworkerpb.ActorDirs, actorUID string, cacheHigh int64) (*checkpointCgroup, error) {
	pid, err := readSandboxPID(actorDirs)
	if err != nil {
		return nil, err
	}

	sandboxLeaf := ocispec.GVisorCgroupLeaf(actorUID, ocispec.SandboxID)
	leaf := filepath.Join(root, sandboxLeaf)
	if !cgroupHasPID(leaf, pid) {
		return nil, fmt.Errorf("sandbox pid %d is not in cgroup %q", pid, leaf)
	}
	dir := checkpointCgroupDir(root, actorUID)
	if err := os.Mkdir(dir, 0o755); err != nil && !errors.Is(err, fs.ErrExist) {
		return nil, fmt.Errorf("while creating cgroup %q: %w", dir, err)
	}
	if cpuMax, err := os.ReadFile(filepath.Join(leaf, "cpu.max")); err == nil {
		if err := os.WriteFile(filepath.Join(dir, "cpu.max"), cpuMax, 0o644); err != nil {
			slog.Debug("Failed to copy cpu.max to checkpoint cgroup", slog.String("cgroup", dir), slog.Any("err", err))
		}
	}
	// written even when unset, so a leftover cgroup does not keep an old limit
	high := "max"
	if cacheHigh > 0 {
		high = strconv.FormatInt(cacheHigh, 10)
	}
	if err := writeExisting(filepath.Join(dir, "memory.high"), high); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, fmt.Errorf("while limiting cgroup %q: %w", dir, err)
	}
	// Raise <uid>-_ckpt before movePID so the migrating sentry never runs at
	// default cpu.weight.
	if err := cgroup.SetActorLeafCPUWeightUnder(root, actorUID+checkpointCgroupSuffix, cgroup.TransitionCPUWeight); err != nil {
		slog.Debug("Failed to set cpu.weight on checkpoint cgroup", slog.String("cgroup", dir), slog.Any("err", err))
	}
	c := &checkpointCgroup{leaf: leaf, dir: dir, pid: pid}
	if err := movePID(dir, pid); err != nil {
		return nil, errors.Join(err, c.remove())
	}
	// Raise <uid>-_sandbox after movePID succeeds so a failed migration leaves
	// it at DefaultCPUWeight while still boosting the gofer during checkpoint.
	if err := cgroup.SetActorLeafCPUWeightUnder(root, sandboxLeaf, cgroup.TransitionCPUWeight); err != nil {
		slog.Debug("Failed to set cpu.weight on sandbox cgroup", slog.String("cgroup", leaf), slog.Any("err", err))
	}
	return c, nil
}

// writeExisting writes a cgroup interface file without creating it, so a node
// that did not delegate the controller has nothing written.
func writeExisting(path, value string) error {
	// No O_TRUNC here to avoid write-locking the kernel's kernfs_iattr_rwsem.
	f, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	_, err = f.WriteString(value + "\n")
	return errors.Join(err, f.Close())
}

func readSandboxPID(actorDirs *ateworkerpb.ActorDirs) (int, error) {
	pidFile := pidFilePath(actorDirs, ocispec.SandboxID)
	b, err := os.ReadFile(pidFile)
	if err != nil {
		return 0, fmt.Errorf("while reading sandbox pid file %q: %w", pidFile, err)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(b)))
	if err != nil || pid <= 0 {
		return 0, fmt.Errorf("invalid sandbox pid %q in %q: %w", string(b), pidFile, err)
	}
	return pid, nil
}

func cgroupHasPID(dir string, pid int) bool {
	procs, err := os.ReadFile(filepath.Join(dir, "cgroup.procs"))
	if err != nil {
		return false
	}
	return slices.Contains(strings.Fields(string(procs)), strconv.Itoa(pid))
}

// movePID is a var so tests can model cgroup2 PID migration on a temp dir.
var movePID = writeCgroupPID

// slowCheckpointReason is a possible reason that checkpoints have to take
// the slow, high-contention path.
type slowCheckpointReason struct {
	text   string
	warned sync.Once
}

var (
	slowNotHosted    = &slowCheckpointReason{text: "the worker does not host the actor"}
	slowMemoryMax    = &slowCheckpointReason{text: "the sandbox leaf may have a memory.max"}
	slowUsageUnknown = &slowCheckpointReason{text: "the sandbox leaf's memory usage is unknown"}
	slowLiftFailed   = &slowCheckpointReason{text: "raising the sandbox leaf's memory.high failed"}
)

func writeCgroupPID(dir string, pid int) error {
	if err := os.WriteFile(filepath.Join(dir, "cgroup.procs"), []byte(strconv.Itoa(pid)), 0o644); err != nil {
		return fmt.Errorf("while moving PID %d into cgroup %q: %w", pid, dir, err)
	}
	return nil
}

// restore moves the sentry back into its sandbox leaf on checkpoint failure. It
// returns nil once the sentry has exited; any other failure leaves the sentry
// alive in the checkpoint cgroup, so the caller must terminate it.
func (c *checkpointCgroup) restore() error {
	if c == nil {
		return nil
	}
	if !cgroupHasPID(c.dir, c.pid) {
		return nil
	}
	err := movePID(c.leaf, c.pid)
	if errors.Is(err, unix.ESRCH) {
		return nil
	}
	if err != nil {
		return err
	}
	if werr := cgroup.SetActorLeafCPUWeightUnder(filepath.Dir(c.leaf), filepath.Base(c.leaf), cgroup.DefaultCPUWeight); werr != nil {
		slog.Debug("Failed to restore steady cpu.weight on sandbox cgroup", slog.String("cgroup", c.leaf), slog.Any("err", werr))
	}
	return nil
}

// remove deletes the empty sibling cgroup, reparenting its page cache.
func (c *checkpointCgroup) remove() error {
	if c == nil {
		return nil
	}
	if err := os.Remove(c.dir); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("while removing cgroup %q: %w", c.dir, err)
	}
	return nil
}

// truncateSnapshot truncates the files of a failed checkpoint in dir.
// This frees their page cache (dirty pages included), without writing it out
// to disk.
func truncateSnapshot(ctx context.Context, dir string) {
	files, err := listSnapshotFiles(dir)
	for _, f := range files {
		if terr := os.Truncate(filepath.Join(dir, f), 0); !errors.Is(terr, fs.ErrNotExist) {
			err = errors.Join(err, terr)
		}
	}
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		slog.WarnContext(ctx, "Failed to truncate the files of a failed checkpoint",
			slog.String("dir", dir), slog.Any("err", err))
	}
}

// setCheckpointLeafCPUWeight sets cpu.weight on the sandbox cgroup leaf during
// checkpointing and logs any write error without aborting the checkpoint.
func setCheckpointLeafCPUWeight(ctx context.Context, cgroupRoot, sandboxLeaf, actorUID string, weight int) {
	if err := cgroup.SetActorLeafCPUWeightUnder(cgroupRoot, sandboxLeaf, weight); err != nil {
		slog.WarnContext(ctx, "Could not set cpu.weight on sandbox cgroup",
			slog.String("actorUID", actorUID), slog.Int("weight", weight), slog.Any("err", err))
	}
}

// checkpointIsolated checkpoints the workload and tears it down, without
// letting the snapshot's page cache count against the actor's memory limit.
//
// It raises the sandbox cgroup's memory.high and cpu.weight until the
// checkpoint is done. When it can't lift memory.high (see
// slowCheckpointReason), it moves the sentry into a temporary <uid>-_ckpt
// cgroup instead, which is slow.
//
// If the checkpoint fails, the sandbox keeps running under its usual memory
// limit and steady cpu.weight.
//
// cacheHigh and leafUsed come from checkpointCacheLimit.
// waitExit waits for the sandbox to exit and reports whether it did.
func checkpointIsolated(
	ctx context.Context,
	cgroupRoot, actorUID string,
	cacheHigh, leafUsed int64,
	actorDirs *ateworkerpb.ActorDirs,
	hosted *hostedActor,
	waitExit func() bool,
	checkpoint func(context.Context) error,
	terminate func() error,
) error {
	sandboxLeaf := ocispec.GVisorCgroupLeaf(actorUID, ocispec.SandboxID)
	var slowReason *slowCheckpointReason
	var liftErr error
	switch {
	case hosted == nil:
		slowReason = slowNotHosted
	case hosted.memoryHigh == "":
		slowReason = slowMemoryMax
	case cacheHigh != 0 && leafUsed == 0:
		slowReason = slowUsageUnknown
	default:
		leafDir := filepath.Join(cgroupRoot, sandboxLeaf)
		high := filepath.Join(leafDir, "memory.high")
		limit := "max"
		if cacheHigh != 0 {
			limit = strconv.FormatInt(leafUsed+cacheHigh, 10)
		}
		var err error
		if limit != hosted.memoryHigh {
			err = writeExisting(high, limit)
		}
		if err == nil {
			setCheckpointLeafCPUWeight(ctx, cgroupRoot, sandboxLeaf, actorUID, cgroup.TransitionCPUWeight)
			hosted.leaf.freezeReading()
			err = checkpoint(ctx)
			if err == nil && terminate() == nil {
				// runsc delete removed the leaf, and the actor is unhosted
				hosted.leaf.thawReading()
				return nil
			}
			exited := false
			if errors.Is(err, errSandboxSaving) {
				// The limit put back below would throttle the rest of the save.
				slog.InfoContext(ctx, "Waiting for the sandbox to exit after a failed checkpoint",
					slog.String("actorUID", actorUID))
				exited = waitExit()
			}
			if err != nil {
				// If checkpointing fails, clear the page cache taken by the
				// checkpoint files, otherwise their page cache usage would
				// throttle the sandbox, and stay in the pod after the caller
				// returns what it borrowed for it.
				truncateSnapshot(ctx, actorDirs.GetCheckpointDir())
			}
			if exited {
				// The readings stay frozen.
				return err
			}
			// The leaf may still be there. Its limit and cpu.weight go back
			// before readings resume.
			if rerr := writeExisting(high, hosted.memoryHigh); rerr != nil && !errors.Is(rerr, fs.ErrNotExist) {
				slog.WarnContext(ctx, "Failed to put the sandbox memory.high back after a failed checkpoint",
					slog.String("actorUID", actorUID), slog.Any("err", rerr))
			}
			setCheckpointLeafCPUWeight(ctx, cgroupRoot, sandboxLeaf, actorUID, cgroup.DefaultCPUWeight)
			hosted.leaf.thawReading()
			return err
		}
		slowReason, liftErr = slowLiftFailed, err
	}
	// Log at warn-level the first time, then debug-level.
	level := slog.LevelDebug
	slowReason.warned.Do(func() { level = slog.LevelWarn })
	attrs := []slog.Attr{slog.String("actorUID", actorUID), slog.String("reason", slowReason.text)}
	if liftErr != nil {
		attrs = append(attrs, slog.Any("err", liftErr))
	}
	slog.LogAttrs(ctx, level, "Slow checkpoint: moving the sentry to a checkpoint cgroup", attrs...)
	ckptCgroup, err := isolateCheckpointCache(cgroupRoot, actorDirs, actorUID, cacheHigh)
	if err != nil {
		slog.WarnContext(ctx, "Checkpointing without page cache isolation",
			slog.String("actorUID", actorUID), slog.Any("err", err))
		setCheckpointLeafCPUWeight(ctx, cgroupRoot, sandboxLeaf, actorUID, cgroup.TransitionCPUWeight)
	}
	terminateOnExit := true
	defer func() {
		if terminateOnExit {
			if terr := terminate(); terr != nil && ckptCgroup == nil {
				setCheckpointLeafCPUWeight(ctx, cgroupRoot, sandboxLeaf, actorUID, cgroup.DefaultCPUWeight)
			}
		}
		err := ckptCgroup.remove()
		if err != nil {
			// If terminate left the sentry alive, move it back to its sandbox leaf.
			if rerr := ckptCgroup.restore(); rerr != nil {
				slog.WarnContext(ctx, "Failed to move the sentry back into its sandbox leaf",
					slog.String("actorUID", actorUID), slog.Any("err", rerr))
			} else {
				err = ckptCgroup.remove()
			}
		}
		if err != nil {
			slog.WarnContext(ctx, "Failed to remove the checkpoint cgroup",
				slog.String("actorUID", actorUID), slog.Any("err", err))
		}
	}()

	if err := checkpoint(ctx); err != nil {
		if rerr := ckptCgroup.restore(); rerr != nil {
			slog.WarnContext(ctx, "Failed to move the sentry back into its sandbox leaf; terminating workload",
				slog.String("actorUID", actorUID), slog.Any("err", rerr))
		} else {
			if ckptCgroup == nil {
				setCheckpointLeafCPUWeight(ctx, cgroupRoot, sandboxLeaf, actorUID, cgroup.DefaultCPUWeight)
			}
			terminateOnExit = false
		}
		return err
	}
	return nil
}

// removeStaleCheckpointCgroups removes empty *-_ckpt cgroups left behind on restart.
func removeStaleCheckpointCgroups(ctx context.Context, root string) {
	dirs, err := filepath.Glob(filepath.Join(root, "*"+checkpointCgroupSuffix))
	if err != nil {
		return
	}
	for _, dir := range dirs {
		if err := os.Remove(dir); err != nil && !errors.Is(err, fs.ErrNotExist) {
			slog.WarnContext(ctx, "Failed to remove a stale checkpoint cgroup", slog.String("cgroup", dir), slog.Any("err", err))
		}
	}
}

func isCheckpointDataFile(name string) bool {
	ext := filepath.Ext(name)
	return ext == ".img" || ext == ".tar"
}

// evictCheckpointCache is a var so tests can observe eviction.
var evictCheckpointCache = snapshotcache.EvictWithRetries

// dropActorCheckpointCacheAsync pins the snapshot data files in restoreDir
// while the caller holds the actor lock. When the restore dir is not preserved
// and nothing else links the files, it unlinks them immediately: the kernel
// frees pages and blocks once the sentry closes its open FDs, and the actor's
// cgroup is no longer charged for them. When the restore dir is preserved, or
// a file has another link, such as atelet's snapshot cache entry it was staged
// from, so that unlinking would free nothing, it waits in the background
// (bounded by actorCtx) for async restore page loading to finish and evicts
// clean pages from the host page cache, then unlinks the files unless the
// dir is preserved.
func dropActorCheckpointCacheAsync(actorCtx context.Context, actorUID, restoreDir string, preserveRestoreDir bool, waitRestore func(context.Context) error) {
	targets := snapshotcache.FindFiles(restoreDir, isCheckpointDataFile)
	if len(targets) == 0 {
		return
	}
	if !preserveRestoreDir && !anyLinkedElsewhere(targets) {
		snapshotcache.DropFiles(targets)
		return
	}
	go func() {
		if waitRestore != nil {
			if err := waitRestore(actorCtx); err != nil {
				slog.Warn("Skipping checkpoint page cache eviction after restore wait error",
					slog.String("actorUID", actorUID), slog.Any("err", err))
				if !preserveRestoreDir {
					snapshotcache.DropFiles(targets)
				}
				return
			}
		}
		evictCheckpointCache(targets)
		if !preserveRestoreDir {
			snapshotcache.DropFiles(targets)
		}
	}()
}

// anyLinkedElsewhere reports whether any of files has a hard link besides
// the one in the restore dir.
func anyLinkedElsewhere(files []snapshotcache.File) bool {
	for _, f := range files {
		if st, ok := f.Info.Sys().(*syscall.Stat_t); ok && st.Nlink > 1 {
			return true
		}
	}
	return false
}
