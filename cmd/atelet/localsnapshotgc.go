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
	"io/fs"
	"log/slog"
	"runtime/debug"
	"time"

	"golang.org/x/sys/unix"

	"go.ate.dev/substrate/cmd/atelet/internal/snapshottracker"
	"go.ate.dev/substrate/internal/nodepath"
)

// atelet frees local snapshots when the filesystem holding them passes a high
// watermark, down to a low one, so they can't fill the disk until kubelet
// evicts the workers. The marks are constants, set by whether kubelet watches
// that filesystem. The disk GC coordinator is to take this over.
const (
	localSnapshotGCPeriod = 30 * time.Second

	// kubeletPluginsDir is on kubelet's root filesystem, which kubelet evicts
	// pods on. atelet mounts it from the host.
	kubeletPluginsDir = "/var/lib/kubelet/plugins"

	// On kubelet's filesystem, free before kubelet's own image GC (85%).
	kubeletFSHighPct, kubeletFSLowPct = 80, 75
	// A disk kubelet doesn't watch evicts nothing. Keep room for suspends.
	otherFSHighPct, otherFSLowPct = 90, 85

	// After localSnapshotShortfallLimit shortfalls in a row (see isShortfall),
	// a shortfall warns only once every localSnapshotShortfallWarnEvery, and
	// logs at debug otherwise. Passes keep freeing every period, so snapshots
	// that arrive meanwhile are still freed.
	localSnapshotShortfallLimit     = 3
	localSnapshotShortfallWarnEvery = time.Hour
)

// localSnapshotGC frees local snapshots while the snapshots filesystem is over
// its high watermark.
type localSnapshotGC struct {
	tracker *snapshottracker.Tracker
	// consecutiveShortfalls counts the shortfalls in a row (see isShortfall).
	consecutiveShortfalls int
	// lastShortfallWarning is when a shortfall last logged a warning.
	lastShortfallWarning time.Time
}

// startLocalSnapshotGC runs a pass every localSnapshotGCPeriod until ctx ends.
func startLocalSnapshotGC(ctx context.Context, tracker *snapshottracker.Tracker) {
	gc := &localSnapshotGC{tracker: tracker}
	go func() {
		ticker := time.NewTicker(localSnapshotGCPeriod)
		defer ticker.Stop()
		for {
			gc.pass(ctx, time.Now())
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
}

// pass asks the tracker to free local snapshots when the snapshots filesystem
// is over its high watermark. It recovers from a panic, so a bug in a pass
// can't take atelet down.
func (gc *localSnapshotGC) pass(ctx context.Context, now time.Time) {
	defer func() {
		if r := recover(); r != nil {
			slog.ErrorContext(ctx, "Local snapshot GC pass panicked; skipping this pass",
				slog.Any("panic", r), slog.String("stack", string(debug.Stack())))
		}
	}()
	var fsStat unix.Statfs_t
	if err := unix.Statfs(nodepath.SnapshotsDir, &fsStat); err != nil {
		if !errors.Is(err, fs.ErrNotExist) {
			slog.WarnContext(ctx, "Failed to read the snapshots filesystem", slog.Any("err", err))
		}
		// Otherwise no actor has written a snapshot yet.
		return
	}
	blockSize := int64(fsStat.Bsize) //nolint:unconvert // Bsize is uint32 on darwin
	totalBytes := int64(fsStat.Blocks) * blockSize
	usedBytes := int64(fsStat.Blocks-fsStat.Bavail) * blockSize
	// Under kubelet's marks, the lower pair, there's nothing to do with either.
	if bytesOverLowWatermark(totalBytes, usedBytes, kubeletFSHighPct, kubeletFSLowPct) == 0 {
		gc.consecutiveShortfalls = 0
		return
	}
	highPct, lowPct, err := snapshotFSWatermarks()
	if err != nil {
		slog.WarnContext(ctx, "Failed to tell whether the snapshots filesystem is kubelet's; using kubelet's marks", slog.Any("err", err))
	}
	bytesToFree := bytesOverLowWatermark(totalBytes, usedBytes, highPct, lowPct)
	if bytesToFree == 0 {
		gc.consecutiveShortfalls = 0
		return
	}
	result, err := gc.tracker.FreeLocal(ctx, bytesToFree)
	attrs := []any{
		slog.Int64("total_bytes", totalBytes), slog.Int64("used_bytes", usedBytes),
		slog.Int("high_pct", highPct), slog.Int("low_pct", lowPct),
		slog.Int64("target_bytes", bytesToFree),
		slog.Int64("detaching_bytes", result.DetachingBytes), slog.Int64("started_bytes", result.StartedBytes),
	}
	if err != nil {
		slog.WarnContext(ctx, "Freeing local snapshots failed", append(attrs, slog.Any("err", err))...)
		return
	}
	if !isShortfall(result, bytesToFree) {
		gc.consecutiveShortfalls = 0
		slog.InfoContext(ctx, "Snapshots filesystem is over its high watermark, so freeing local snapshots", attrs...)
		return
	}
	gc.consecutiveShortfalls++
	level := slog.LevelDebug
	if gc.shouldWarn(now) {
		level = slog.LevelWarn
		gc.lastShortfallWarning = now
	}
	slog.Log(ctx, level, "Snapshots filesystem is over its high watermark, and local snapshots can't free enough",
		append(attrs, slog.Int("consecutive_shortfalls", gc.consecutiveShortfalls))...)
}

// isShortfall reports whether a pass fell short in a way that more passes
// can't fix. That's when the detaches FreeLocal counted don't cover the
// target, and it started none, since no actor was left to detach. A pass
// during a burst of suspends, which detaches new snapshots while a checkpoint
// still being written keeps it just short, isn't one.
func isShortfall(result snapshottracker.FreeLocalResult, bytesToFree int64) bool {
	return result.DetachingBytes < bytesToFree && result.StartedBytes == 0
}

// shouldWarn reports whether this shortfall should log a warning. It does for
// the first localSnapshotShortfallLimit shortfalls in a row, and then once
// every localSnapshotShortfallWarnEvery.
func (gc *localSnapshotGC) shouldWarn(now time.Time) bool {
	return gc.consecutiveShortfalls <= localSnapshotShortfallLimit ||
		now.Sub(gc.lastShortfallWarning) >= localSnapshotShortfallWarnEvery
}

// bytesOverLowWatermark returns how many bytes to free to bring usedBytes down
// to lowPct of totalBytes. It returns 0 until usedBytes passes highPct, so
// freeing starts at the high mark and stops at the low one.
func bytesOverLowWatermark(totalBytes, usedBytes int64, highPct, lowPct int) int64 {
	if usedBytes*100 <= totalBytes*int64(highPct) {
		return 0
	}
	return usedBytes - totalBytes*int64(lowPct)/100
}

// snapshotFSWatermarks returns the snapshots filesystem's high and low marks.
// It uses the looser marks only when the snapshots directory is the root of
// its own mount, on a different filesystem than kubelet's. Otherwise, and on
// any error, it uses kubelet's marks.
func snapshotFSWatermarks() (highPct, lowPct int, err error) {
	ownMount, err := isMountRoot(nodepath.SnapshotsDir)
	if err != nil || !ownMount {
		return kubeletFSHighPct, kubeletFSLowPct, err
	}
	var snapshotsDirStat, kubeletDirStat unix.Stat_t
	if err := unix.Stat(nodepath.SnapshotsDir, &snapshotsDirStat); err != nil {
		return kubeletFSHighPct, kubeletFSLowPct, err
	}
	if err := unix.Stat(kubeletPluginsDir, &kubeletDirStat); err != nil {
		return kubeletFSHighPct, kubeletFSLowPct, err
	}
	if snapshotsDirStat.Dev == kubeletDirStat.Dev {
		return kubeletFSHighPct, kubeletFSLowPct, nil
	}
	return otherFSHighPct, otherFSLowPct, nil
}
