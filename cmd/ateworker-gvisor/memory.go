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
	"go.ate.dev/substrate/internal/ateworker/cgroup"
	"go.ate.dev/substrate/internal/ocispec"
)

// checkpointWriteHeadroom is how far a checkpoint's page cache may grow when
// the actor's booking leaves less than that, and defaultCheckpointWriteSlots
// how many checkpoints may write at once by default. memoryReservedBytes
// covers both.
const (
	workerBaseReservedBytes     = 32 << 20
	checkpointWriteHeadroom     = 16 << 20
	defaultCheckpointWriteSlots = 2
)

// memoryReservedBytes returns what the worker keeps from actors: its own
// process, and the page cache of the checkpoints it lets write at once, which
// leaves the actor's cgroup with its sentry (see isolateCheckpointCache).
func memoryReservedBytes(slots int) int64 {
	return workerBaseReservedBytes + int64(slots)*checkpointWriteHeadroom
}

func (s *AteWorkerService) memoryReservedBytes() int64 {
	slots := cap(s.checkpointWrites)
	if slots <= 0 {
		slots = defaultCheckpointWriteSlots
	}
	return memoryReservedBytes(slots)
}

// unbookedMemory is the worker's reported memory capacity less what its
// actors booked.
func (s *AteWorkerService) unbookedMemory(podLimit int64) int64 {
	unbooked := podLimit - s.memoryReservedBytes()
	s.actorsMu.RLock()
	defer s.actorsMu.RUnlock()
	for _, h := range s.actors {
		unbooked -= h.memoryBytes
	}
	return unbooked
}

// cacheLimit is what checkpointCacheLimit returns.
type cacheLimit struct {
	// high is how far the page cache of the actor's checkpoint may grow.
	// Zero means no limit.
	high int64
	// leafUsed is the sandbox leaf's memory.current.
	// Zero means it couldn't be read.
	leafUsed int64
	// borrowed is what checkpointCacheLimit borrowed for the cache.
	borrowed int64
}

// checkpointCacheLimit returns how far the page cache of the actor's
// checkpoint may grow.
//
// The checkpoint writes about as much as the sandbox holds through the page
// cache, charged to the worker pod. At the worker pod's memory limit
// that can OOM-kill the whole pod, so the cache may only grow into what the
// actor booked and the sandbox left untouched, plus what it can borrow. When
// the pod can lend all of it there is no limit: memory.high also shrinks the
// cgroup's dirty page limit, which throttles the write to the disk.
func (s *AteWorkerService) checkpointCacheLimit(hosted *hostedActor, actorUID string) cacheLimit {
	used, err := cgroup.ActorLeafMemory(ocispec.GVisorCgroupLeaf(actorUID, ocispec.SandboxID))
	if err != nil {
		return cacheLimit{high: checkpointWriteHeadroom}
	}
	borrowed := s.borrow.Take(used)
	if borrowed >= used {
		return cacheLimit{leafUsed: used, borrowed: borrowed}
	}
	var booked int64
	if hosted != nil {
		booked = hosted.memoryBytes
	}
	return cacheLimit{high: max(checkpointWriteHeadroom, booked-used) + borrowed, leafUsed: used, borrowed: borrowed}
}

// checkpointFlush returns the flush func for a checkpoint's writeback, given
// what checkpointCacheLimit returned. When the pod lent the whole write,
// write-out waits until memory is tight. When it lent part or none, write-out
// starts right away: the rest of the write isn't in the ledger, and terminate
// has released the actor's booking.
func (s *AteWorkerService) checkpointFlush(cacheHigh, borrowed int64) func() (bool, <-chan struct{}) {
	if cacheHigh != 0 || borrowed <= 0 {
		return nil
	}
	return s.borrow.Tight
}
