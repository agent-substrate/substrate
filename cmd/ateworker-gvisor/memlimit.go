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
	"time"

	"go.ate.dev/substrate/internal/ateattr"
	"go.ate.dev/substrate/internal/ateworker/cgroup"
	"go.ate.dev/substrate/internal/ocispec"
	"go.ate.dev/substrate/internal/proto/ateworkerpb"
)

// throttleSandboxMemory swaps the memory.max runsc set on the sandbox leaf for
// a memory.high at the same limit (see cgroup.MemoryGuard). runsc reads
// memory.max back to size the sentry's --total-memory when create launches the
// sandbox, so this runs after the sandbox's create. On failure the leaf keeps
// its memory.max.
func (s *AteWorkerService) throttleSandboxMemory(ctx context.Context, hosted *hostedActor) {
	if !s.throttleMemory {
		return
	}
	limit, err := swapMemoryMaxForHigh(s.sandboxLeaf(hosted.attribution.UID))
	if err != nil {
		attrs := append(ateattr.ActorLogAttrs(hosted.attribution), slog.Any("err", err))
		slog.LogAttrs(ctx, slog.LevelWarn, "Sandbox keeps its memory.max, an OOM kill in it will restart the worker", attrs...)
		return
	}
	hosted.memory.Resume(limit)
}

// removeStaleSandbox stops the previous execution before replacing its
// records, including a sentry left in the checkpoint cgroup. Removing the
// leaves also resets their memory limits for the next activation.
func (s *AteWorkerService) removeStaleSandbox(ctx context.Context, actorUID string, containers []string) error {
	hosted := s.lookupActor(actorUID)
	if hosted != nil && hosted.session != nil {
		for _, name := range hosted.session.containers {
			if !slices.Contains(containers, name) {
				containers = append(containers, name)
			}
		}
	}
	if err := s.killSandbox(ctx, actorUID, containers); err != nil {
		return err
	}
	// Startup can finish cleanup before a retry has released this activation.
	if hosted != nil && hosted.session != nil {
		s.recordFinal(ctx, hosted)
	}
	return nil
}

// releaseStopped unhosts stopped, the activation removeStaleSandbox stopped,
// when the startup that stopped it failed before hosting its replacement.
// Nothing else would: the crash watch skips a stopping activation.
func (s *AteWorkerService) releaseStopped(ctx context.Context, stopped *hostedActor, actorDirs *ateworkerpb.ActorDirs) {
	if stopped == nil {
		return
	}
	uid := stopped.attribution.UID
	if s.lookupActor(uid) != stopped {
		return
	}
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	if err := s.tunnel.Deactivate(cleanupCtx, stopped.attribution); err != nil {
		slog.WarnContext(cleanupCtx, "Failed to deactivate the stopped actor's networking", slog.String("actorUID", uid), slog.Any("err", err))
	}
	if err := releaseContainers(actorDirs); err != nil {
		slog.WarnContext(cleanupCtx, "Failed to release the stopped actor's runtime state", slog.String("actorUID", uid), slog.Any("err", err))
	}
	if err := s.unhostActor(cleanupCtx, uid); err != nil {
		slog.WarnContext(cleanupCtx, "Failed to clean up the stopped actor's network", slog.String("actorUID", uid), slog.Any("err", err))
	}
}

// removeExecutionLeaf kills any remaining processes in a cgroup and removes it.
func (s *AteWorkerService) removeExecutionLeaf(ctx context.Context, dir string) error {
	killCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := cgroup.KillLeafUnder(killCtx, s.cgroupRoot, filepath.Base(dir)); err != nil {
		return fmt.Errorf("while clearing leftover cgroup %q: %w", dir, err)
	}
	// Removal rejects live processes even on kernels without cgroup.kill.
	if err := os.Remove(dir); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("while removing leftover cgroup %q: %w", dir, err)
	}
	return nil
}

func (s *AteWorkerService) sandboxLeaf(actorUID string) string {
	return s.containerLeaf(actorUID, sandboxCgroupContainer)
}

func (s *AteWorkerService) containerLeaf(actorUID, containerName string) string {
	return filepath.Join(s.cgroupRoot, ocispec.GVisorCgroupLeaf(actorUID, containerName))
}

// swapMemoryMaxForHigh returns the limit it moved, or 0 if the leaf has none.
func swapMemoryMaxForHigh(dir string) (uint64, error) {
	b, err := os.ReadFile(filepath.Join(dir, "memory.max"))
	if errors.Is(err, fs.ErrNotExist) {
		// memory controller not delegated
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	v := strings.TrimSpace(string(b))
	if v == "max" {
		return 0, nil
	}
	limit, err := strconv.ParseUint(v, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("parsing memory.max %q: %w", v, err)
	}
	// high first, so the leaf is never unlimited
	if err := os.WriteFile(filepath.Join(dir, "memory.high"), []byte(v), 0o644); err != nil {
		return 0, err
	}
	if err := os.WriteFile(filepath.Join(dir, "memory.max"), []byte("max"), 0o644); err != nil {
		return 0, err
	}
	return limit, nil
}

// watchMemory kills sandboxes that stay over their memory limit, until ctx is
// done.
func (s *AteWorkerService) watchMemory(ctx context.Context) {
	ticker := time.NewTicker(cgroup.MemoryGuardInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			for _, h := range s.hostedActors() {
				s.checkMemory(ctx, h)
			}
		}
	}
}

// checkMemory kills h's sandbox if it is stuck at its memory limit.
func (s *AteWorkerService) checkMemory(ctx context.Context, h *hostedActor) {
	if h.stopping.Load() {
		return
	}
	kill, ok := h.memory.Check(ctx, s.cgroupRoot, filepath.Base(s.sandboxLeaf(h.attribution.UID)))
	if !ok {
		return
	}
	attrs := append(ateattr.ActorLogAttrs(h.attribution),
		slog.Uint64("memoryLimitBytes", kill.Limit),
		slog.Uint64(string(ateattr.StatsMemoryUsageKey), kill.Current))
	slog.LogAttrs(ctx, slog.LevelWarn, "Killing a sandbox over its memory limit", attrs...)
	go func() {
		if err := <-kill.Done; err != nil {
			attrs = append(attrs, slog.Any("err", err))
			slog.LogAttrs(ctx, slog.LevelError, "Failed to kill a sandbox over its memory limit", attrs...)
		}
	}()
}
