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
	"golang.org/x/time/rate"

	"go.ate.dev/substrate/cmd/atelet/internal/snapshottracker"
	"go.ate.dev/substrate/internal/nodepath"
)

// The early detach loop frees durable local snapshots when the filesystem
// holding them passes a high watermark, down to a low one, ahead of kubelet's
// own disk thresholds. It frees only snapshots that are durable and past
// their minimum age, so a burst of suspends can stay over the high mark for a
// few minutes.
const (
	earlyDetachPeriod = 30 * time.Second

	// kubeletPluginsDir is on kubelet's root filesystem, which kubelet evicts
	// pods on. atelet mounts it from the host.
	kubeletPluginsDir = "/var/lib/kubelet/plugins"

	// Shortfalls and errors each warn for the first earlyDetachWarnFirst in a
	// row, then once every earlyDetachWarnEvery, and log at debug otherwise.
	// Passes keep freeing every period, so snapshots that become durable
	// meanwhile are still freed.
	earlyDetachWarnFirst = 3
	earlyDetachWarnEvery = time.Hour
)

// watermarks are the usage percents where a pass starts freeing (highPct) and
// what it frees down to (lowPct).
type watermarks struct {
	highPct, lowPct int
}

var (
	// kubeletDiskMarks free before kubelet's own image GC (85%).
	kubeletDiskMarks = watermarks{highPct: 80, lowPct: 75}
	// separateDiskMarks apply where kubelet's root filesystem thresholds
	// don't. They keep room for suspends.
	separateDiskMarks = watermarks{highPct: 90, lowPct: 85}
)

// fsUsage is the size of a filesystem and how much of it is used.
type fsUsage struct {
	totalBytes, usedBytes int64
}

// drained reports whether usage is at or under the low mark.
func (marks watermarks) drained(usage fsUsage) bool {
	return atOrUnderPct(usage, marks.lowPct)
}

// bytesToFree returns how many bytes bring usage down to the low mark. It
// returns 0 until usage passes the high mark, so freeing starts at the high
// mark and stops at the low one.
func (marks watermarks) bytesToFree(usage fsUsage) int64 {
	if atOrUnderPct(usage, marks.highPct) {
		return 0
	}
	return usage.usedBytes - usage.totalBytes*int64(marks.lowPct)/100
}

func atOrUnderPct(usage fsUsage, pct int) bool {
	return usage.usedBytes*100 <= usage.totalBytes*int64(pct)
}

// durableLocalFreer frees durable local snapshots, as
// snapshottracker.Tracker.FreeDurableLocal does.
type durableLocalFreer interface {
	FreeDurableLocal(ctx context.Context, targetBytes int64) (int64, error)
}

// snapshotDisk is the filesystem holding local snapshots.
type snapshotDisk interface {
	// usage measures the filesystem.
	usage() (fsUsage, error)
	// isSeparate reports whether it's a disk of its own, as isSeparateDisk
	// tells.
	isSeparate() (bool, error)
}

// earlyDetachLoop asks the snapshot tracker to detach durable local snapshots
// early while the snapshots filesystem is over its high watermark.
type earlyDetachLoop struct {
	freer durableLocalFreer
	disk  snapshotDisk
	// watermarkLookupFailed reports whether the last lookup of the marks
	// failed, so a lasting failure warns once.
	watermarkLookupFailed bool
	// consecutiveShortfalls counts the shortfalls since a pass last covered
	// its target or found the disk drained. Usage hovering at the high mark
	// doesn't start it again.
	consecutiveShortfalls int
	// shortfallWarnings and errorWarnings limit the warnings for each. A
	// streak starts again with a new limiter.
	shortfallWarnings *rate.Sometimes
	errorWarnings     *rate.Sometimes
}

func newEarlyDetachLoop(freer durableLocalFreer, disk snapshotDisk) *earlyDetachLoop {
	return &earlyDetachLoop{
		freer:             freer,
		disk:              disk,
		shortfallWarnings: newWarnLimiter(),
		errorWarnings:     newWarnLimiter(),
	}
}

func newWarnLimiter() *rate.Sometimes {
	return &rate.Sometimes{First: earlyDetachWarnFirst, Interval: earlyDetachWarnEvery}
}

// startEarlyDetachLoop runs a pass every earlyDetachPeriod until ctx ends.
func startEarlyDetachLoop(ctx context.Context, tracker *snapshottracker.Tracker) {
	loop := newEarlyDetachLoop(tracker, nodeSnapshotDisk{})
	go func() {
		ticker := time.NewTicker(earlyDetachPeriod)
		defer ticker.Stop()
		for {
			loop.pass(ctx)
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
}

// pass measures the snapshots filesystem and, when it's over its high
// watermark, asks the tracker to free enough to reach the low one.
func (loop *earlyDetachLoop) pass(ctx context.Context) {
	defer recoverPass(ctx)
	usage, err := loop.disk.usage()
	if err != nil {
		logUsageError(ctx, err)
		return
	}
	marks := loop.watermarks(ctx)
	if marks.drained(usage) {
		loop.endShortfallStreak()
		return
	}
	bytesToFree := marks.bytesToFree(usage)
	if bytesToFree == 0 {
		// Between the marks.
		return
	}
	detachingBytes, err := loop.freer.FreeDurableLocal(ctx, bytesToFree)
	if ctx.Err() != nil {
		// atelet is shutting down.
		return
	}
	result := passResult{usage: usage, marks: marks, bytesToFree: bytesToFree, detachingBytes: detachingBytes, err: err}
	loop.logPass(ctx, result, loop.record(result))
}

// recoverPass recovers from a panic in a pass, so a bug can't take atelet
// down.
func recoverPass(ctx context.Context) {
	if r := recover(); r != nil {
		slog.ErrorContext(ctx, "Early detach pass panicked, skipping this pass",
			slog.Any("panic", r), slog.String("stack", string(debug.Stack())))
	}
}

// logUsageError warns that the snapshots filesystem couldn't be read. A
// missing snapshots directory only means no actor has written a snapshot yet.
func logUsageError(ctx context.Context, err error) {
	if !errors.Is(err, fs.ErrNotExist) {
		slog.WarnContext(ctx, "Failed to read the snapshots filesystem", slog.Any("err", err))
	}
}

// watermarks returns the snapshots filesystem's marks. It checks the disk on
// every pass, since a snapshots disk can be mounted after atelet starts. When
// the check fails it uses kubeletDiskMarks, which free sooner, and warns only
// when checks start failing.
func (loop *earlyDetachLoop) watermarks(ctx context.Context) watermarks {
	separate, err := loop.disk.isSeparate()
	if err != nil {
		level := slog.LevelDebug
		if !loop.watermarkLookupFailed {
			level = slog.LevelWarn
		}
		slog.Log(ctx, level, "Failed to tell whether the snapshots filesystem is kubelet's, so using kubelet's marks", slog.Any("err", err))
	}
	loop.watermarkLookupFailed = err != nil
	if separate {
		return separateDiskMarks
	}
	return kubeletDiskMarks
}

// record updates the shortfall and error streaks for a pass that asked the
// tracker to free bytes, and returns the level to log it at. Errors and
// shortfalls have separate streaks, so one can't hide the other.
func (loop *earlyDetachLoop) record(result passResult) slog.Level {
	if result.err != nil {
		return warnLevel(loop.errorWarnings)
	}
	loop.errorWarnings = newWarnLimiter()
	if result.detachingBytes < result.bytesToFree {
		loop.consecutiveShortfalls++
		return warnLevel(loop.shortfallWarnings)
	}
	loop.endShortfallStreak()
	return slog.LevelDebug
}

func (loop *earlyDetachLoop) endShortfallStreak() {
	loop.consecutiveShortfalls = 0
	loop.shortfallWarnings = newWarnLimiter()
}

// warnLevel returns slog.LevelWarn when limiter lets this call through, and
// slog.LevelDebug otherwise.
func warnLevel(limiter *rate.Sometimes) slog.Level {
	level := slog.LevelDebug
	limiter.Do(func() { level = slog.LevelWarn })
	return level
}

// passResult is what a pass asked the tracker for and what it got back.
type passResult struct {
	usage                       fsUsage
	marks                       watermarks
	bytesToFree, detachingBytes int64
	err                         error
}

// logPass logs a pass that asked the tracker to free bytes. The tracker logs
// each detach it starts, so a pass that covers its target logs at debug.
func (loop *earlyDetachLoop) logPass(ctx context.Context, result passResult, level slog.Level) {
	attrs := []any{
		slog.Int64("total_bytes", result.usage.totalBytes), slog.Int64("used_bytes", result.usage.usedBytes),
		slog.Int("high_pct", result.marks.highPct), slog.Int("low_pct", result.marks.lowPct),
		slog.Int64("target_bytes", result.bytesToFree), slog.Int64("detaching_bytes", result.detachingBytes),
	}
	var message string
	switch {
	case result.err != nil:
		message = "Freeing durable local snapshots failed"
		attrs = append(attrs, slog.Any("err", result.err))
	case result.detachingBytes < result.bytesToFree:
		message = "Snapshots filesystem is over its high watermark, and durable local snapshots can't free enough"
		attrs = append(attrs, slog.Int("consecutive_shortfalls", loop.consecutiveShortfalls))
	default:
		message = "Snapshots filesystem is over its high watermark, so freeing durable local snapshots"
	}
	slog.Log(ctx, level, message, attrs...)
}

// nodeSnapshotDisk is the node's snapshots filesystem.
type nodeSnapshotDisk struct{}

// usage measures the snapshots filesystem, counting the blocks reserved for
// root as used.
func (nodeSnapshotDisk) usage() (fsUsage, error) {
	var fsStat unix.Statfs_t
	if err := unix.Statfs(nodepath.SnapshotsDir, &fsStat); err != nil {
		return fsUsage{}, err
	}
	blockSize := int64(fsStat.Bsize) //nolint:unconvert // Bsize is uint32 on darwin
	var usedBlocks uint64
	if fsStat.Bavail < fsStat.Blocks {
		// Guarded, since an odd virtual filesystem could report more
		// available blocks than it has.
		usedBlocks = fsStat.Blocks - fsStat.Bavail
	}
	return fsUsage{
		totalBytes: int64(fsStat.Blocks) * blockSize,
		usedBytes:  int64(usedBlocks) * blockSize,
	}, nil
}

func (nodeSnapshotDisk) isSeparate() (bool, error) {
	return isSeparateDisk(nodepath.SnapshotsDir, kubeletPluginsDir)
}

// isSeparateDisk reports whether snapshotsDir is the root of its own mount,
// with a different device number than kubeletDir. It doesn't check which disk
// backs that device, or what kubelet watches. It reports false on any error.
func isSeparateDisk(snapshotsDir, kubeletDir string) (bool, error) {
	ownMount, err := isMountRoot(snapshotsDir)
	if err != nil || !ownMount {
		return false, err
	}
	var snapshotsDirStat, kubeletDirStat unix.Stat_t
	if err := unix.Stat(snapshotsDir, &snapshotsDirStat); err != nil {
		return false, err
	}
	if err := unix.Stat(kubeletDir, &kubeletDirStat); err != nil {
		return false, err
	}
	return snapshotsDirStat.Dev != kubeletDirStat.Dev, nil
}
