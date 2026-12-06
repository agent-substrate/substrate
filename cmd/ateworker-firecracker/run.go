//  Copyright 2026 The Agent Substrate Authors
//
//  Licensed under the Apache License, Version 2.0 (the "License");
//  you may not use this file except in compliance with the License.
//  You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.

package main

import (
	"go.ate.dev/substrate/internal/proto/ateletpb"
)

// memoryReservedBytes is how much of the worker pod's memory limit we keep from
// actors: the worker process itself, and the page cache of snapshot writes in
// flight.
const memoryReservedBytes = 32<<20 + snapshotWriteSlots*snapshotWriteHeadroom

// TODO: compute this number once we implement FC
// actorOverhead is what an actor costs outside its guest, in the same worker
// pod cgroup, which the control plane books with every actor:
var actorOverhead = &ateletpb.RuntimeOverhead{MemoryBytes: 4 << 20, MemoryBytesPerGib: 8 << 20}

// TODO: we need to revisit this for firecracker
// runningActor holds the live state for one actor's micro-VM.
type runningActor struct {
	// executionUID identifies this run or restore. Immutable once published.
	executionUID string

	// baseID is the FROZEN base sandbox id propagated across this actor's restore
	// lineage. For a cold-run actor this is the actor's own id; for a restored
	// actor it is the id read from the snapshot's base-id file (the golden id,
	// propagated). CheckpointWorkload writes it back into the next snapshot's
	// base-id file so the chain survives suspend->resume->suspend.
	baseID string
}
