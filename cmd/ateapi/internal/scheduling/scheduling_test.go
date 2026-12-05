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

package scheduling

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"testing"

	"github.com/google/go-cmp/cmp"
	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/hardware"
	"go.ate.dev/substrate/internal/resources"
	"google.golang.org/protobuf/proto"
	"k8s.io/apimachinery/pkg/labels"
)

func TestSchedule(t *testing.T) {
	tierOne := map[string]string{"tier": "1"}
	tierTwo := map[string]string{"tier": "2"}

	tests := []struct {
		name        string
		fleet       fleet
		constraints Constraints
		wantPod     string // "" means ErrNoCapacity expected
		// wantFidelity is the fidelity Schedule picks wantPod at. Defaults to
		// SNAPSHOT_FIDELITY_MEMORY when unset.
		wantFidelity ateapi.SnapshotFidelity
		// wantDoesNotFit, with no wantPod, expects ErrDoesNotFit.
		wantDoesNotFit bool
	}{
		{
			// Two full workers precede w-free so pair sampling cannot reach w-free
			// unless full workers are filtered out.
			name: "picks the only eligible free worker",
			fleet: fleet{
				worker("w-busy-1", "gvisor", "node-a", tierTwo, assigned("demo", "other-1")),
				worker("w-busy-2", "gvisor", "node-a", tierTwo, assigned("demo", "other-2")),
				worker("w-free", "gvisor", "node-a", tierTwo),
			},
			constraints: Constraints{},
			wantPod:     "w-free",
		},
		{
			name: "worker with no sandbox class is never scheduled",
			fleet: fleet{
				worker("w-unclassed", "", "node-a", tierTwo),
			},
			constraints: Constraints{},
		},
		{
			name: "worker with no default runtime is never scheduled",
			fleet: fleet{
				worker("w-unregistered", "gvisor", "node-a", tierTwo, withRuntimes(nil)),
			},
			constraints: Constraints{},
		},
		{
			name: "template selector filters",
			fleet: fleet{
				worker("w-1", "gvisor", "node-a", tierTwo),
				worker("w-2", "gvisor", "node-a", tierOne),
			},
			constraints: Constraints{
				TemplateSelector: labels.SelectorFromSet(labels.Set{"tier": "1"})},
			wantPod: "w-2",
		},
		{
			name: "actor selector filters on top of template selector",
			fleet: fleet{
				worker("w-1", "gvisor", "node-a", map[string]string{"tier": "1", "worload": "a"}),
				worker("w-2", "gvisor", "node-b", map[string]string{"tier": "1", "workload": "b"}),
			},
			constraints: Constraints{
				TemplateSelector: labels.SelectorFromSet(labels.Set{"tier": "1"}),
				ActorSelector:    labels.SelectorFromSet(labels.Set{"workload": "b"})},
			wantPod: "w-2",
		},
		{
			name: "preferred node wins over a less loaded worker elsewhere",
			fleet: fleet{
				worker("w-a", "gvisor", "node-a", tierTwo, withMaxActors(4)),
				worker("w-b", "gvisor", "node-b", tierTwo, withMaxActors(4), assigned("demo", "other")),
			},
			constraints: Constraints{PreferredNode: "node-b"},
			wantPod:     "w-b",
		},
		{
			name: "full preferred node falls back to another node at MinFidelity",
			fleet: fleet{
				worker("w-pref", "gvisor", "node-a", tierTwo, withRuntimes(sandboxRuntime("gvisor", "amd64", "old")), assigned("demo", "other")),
				worker("w-other", "gvisor", "node-b", tierTwo, withRuntimes(sandboxRuntime("gvisor", "amd64", "new"))),
			},
			constraints: Constraints{
				SandboxClass:    "gvisor",
				SnapshotRuntime: hardware.NewRequirement(sandboxRuntime("gvisor", "amd64", "old")),
				MinFidelity:     ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS,
				PreferredNode:   "node-a",
			},
			wantPod:      "w-other",
			wantFidelity: ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS,
		},
		{
			name: "full preferred node falls back to a ROOTFS worker on the same node",
			fleet: fleet{
				worker("w-memory", "gvisor", "node-a", tierTwo, withRuntimes(sandboxRuntime("gvisor", "amd64", "old")), assigned("demo", "other")),
				worker("w-rootfs", "gvisor", "node-a", tierTwo, withRuntimes(sandboxRuntime("gvisor", "amd64", "new"))),
			},
			constraints: Constraints{
				SandboxClass:    "gvisor",
				SnapshotRuntime: hardware.NewRequirement(sandboxRuntime("gvisor", "amd64", "old")),
				MinFidelity:     ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS,
				PreferredNode:   "node-a",
			},
			wantPod:      "w-rootfs",
			wantFidelity: ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS,
		},
		{
			name: "preferred node with only ROOTFS falls back to MEMORY on another node",
			fleet: fleet{
				worker("w-pref-rootfs", "gvisor", "node-a", tierTwo, withRuntimes(sandboxRuntime("gvisor", "amd64", "new"))),
				worker("w-other-memory", "gvisor", "node-b", tierTwo, withRuntimes(sandboxRuntime("gvisor", "amd64", "old"))),
			},
			constraints: Constraints{
				SandboxClass:    "gvisor",
				SnapshotRuntime: hardware.NewRequirement(sandboxRuntime("gvisor", "amd64", "old")),
				MinFidelity:     ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS,
				PreferredNode:   "node-a",
			},
			wantPod:      "w-other-memory",
			wantFidelity: ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY,
		},
		{
			name: "actor larger than preferred node fits a full worker elsewhere yields ErrNoCapacity",
			fleet: fleet{
				worker("w-small", "gvisor", "node-a", tierTwo, withCapacity(1000, 1<<30)),
				worker("w-full", "gvisor", "node-b", tierTwo, withMaxActors(2), withCapacity(4000, 4<<30),
					assignedFor("demo", "other", resources.CPUMemory(3000, 0))),
			},
			constraints: Constraints{
				PreferredNode: "node-a",
				Limits:        resources.CPUMemory(2000, 0),
			},
		},
		{
			name: "actor larger than every worker across nodes yields ErrDoesNotFit",
			fleet: fleet{
				worker("w-small-a", "gvisor", "node-a", tierTwo, withCapacity(1000, 1<<30)),
				worker("w-small-b", "gvisor", "node-b", tierTwo, withCapacity(1000, 1<<30)),
			},
			constraints: Constraints{
				PreferredNode: "node-a",
				Limits:        resources.CPUMemory(2000, 0),
			},
			wantDoesNotFit: true,
		},
		{
			name: "nil selectors match everything",
			fleet: fleet{
				worker("w-1", "gvisor", "node-a", nil),
			},
			constraints: Constraints{},
			wantPod:     "w-1",
		},
		{
			name: "busy workers never scheduled even if eligible",
			fleet: fleet{
				worker("w-busy", "gvisor", "node-a", tierTwo, assigned("demo", "a")),
			},
			constraints: Constraints{},
		},
		{
			name: "draining workers never scheduled",
			fleet: fleet{
				worker("w-draining", "gvisor", "node-a", tierTwo, withState(ateapi.WorkerState_WORKER_STATE_DRAINING)),
			},
			constraints: Constraints{},
		},
		{
			name: "unspecified workers never scheduled",
			fleet: fleet{
				worker("w-unspecified", "gvisor", "node-a", tierTwo, withState(ateapi.WorkerState_WORKER_STATE_UNSPECIFIED)),
			},
			constraints: Constraints{},
		},
		{
			name: "picks active worker over draining one",
			fleet: fleet{
				worker("w-draining", "gvisor", "node-a", tierTwo, withState(ateapi.WorkerState_WORKER_STATE_DRAINING)),
				worker("w-active", "gvisor", "node-a", tierTwo),
			},
			constraints: Constraints{},
			wantPod:     "w-active",
		},
		{
			name: "worker with too little cpu capacity is skipped",
			fleet: fleet{
				worker("w-small", "gvisor", "node-a", tierTwo, withCapacity(1000, 8<<30)),
				worker("w-big", "gvisor", "node-a", tierTwo, withCapacity(4000, 8<<30)),
			},
			constraints: Constraints{Limits: resources.CPUMemory(2000, 0)},
			wantPod:     "w-big",
		},
		{
			name: "worker with too little memory capacity is skipped",
			fleet: fleet{
				worker("w-small", "gvisor", "node-a", tierTwo, withCapacity(4000, 1<<30)),
				worker("w-big", "gvisor", "node-a", tierTwo, withCapacity(4000, 4<<30)),
			},
			constraints: Constraints{Limits: resources.CPUMemory(0, 2<<30)},
			wantPod:     "w-big",
		},
		{
			name: "an actor larger than every worker yields ErrDoesNotFit",
			fleet: fleet{
				worker("w-small", "gvisor", "node-a", tierTwo, withCapacity(1000, 1<<30)),
			},
			constraints:    Constraints{Limits: resources.CPUMemory(2000, 0)},
			wantDoesNotFit: true,
		},
		{
			name: "a full worker the actor would fit when empty yields ErrNoCapacity",
			fleet: fleet{
				worker("w-small", "gvisor", "node-a", tierTwo, withCapacity(1000, 1<<30)),
				worker("w-full", "gvisor", "node-a", tierTwo, withMaxActors(2), withCapacity(4000, 4<<30),
					assignedFor("demo", "other", resources.CPUMemory(3000, 0))),
			},
			constraints: Constraints{Limits: resources.CPUMemory(2000, 0)},
		},
		{
			name: "a large worker that takes no actors yields ErrNoCapacity",
			fleet: fleet{
				worker("w-none", "gvisor", "node-a", tierTwo, withMaxActors(0), withCapacity(4000, 4<<30)),
			},
			constraints: Constraints{Limits: resources.CPUMemory(2000, 0)},
		},
		{
			name: "a large worker the selectors exclude does not fit the actor",
			fleet: fleet{
				worker("w-small", "gvisor", "node-a", tierTwo, withCapacity(1000, 1<<30)),
				worker("w-big", "gvisor", "node-a", tierOne, withCapacity(4000, 4<<30)),
			},
			constraints: Constraints{
				TemplateSelector: labels.SelectorFromSet(tierTwo),
				Limits:           resources.CPUMemory(2000, 0),
			},
			wantDoesNotFit: true,
		},
		{
			name: "an unavailable worker the actor would fit yields ErrNoCapacity",
			fleet: fleet{
				worker("w-small", "gvisor", "node-a", tierTwo, withCapacity(1000, 1<<30)),
				worker("w-big", "gvisor", "node-a", tierTwo, withCapacity(4000, 4<<30),
					withState(ateapi.WorkerState_WORKER_STATE_UNAVAILABLE)),
			},
			constraints: Constraints{Limits: resources.CPUMemory(2000, 0)},
		},
		{
			name: "a draining worker does not fit the actor",
			fleet: fleet{
				worker("w-small", "gvisor", "node-a", tierTwo, withCapacity(1000, 1<<30)),
				worker("w-big", "gvisor", "node-a", tierTwo, withCapacity(4000, 4<<30),
					withState(ateapi.WorkerState_WORKER_STATE_DRAINING)),
			},
			constraints:    Constraints{Limits: resources.CPUMemory(2000, 0)},
			wantDoesNotFit: true,
		},
		{
			name: "an unregistered worker does not fit the actor",
			fleet: fleet{
				worker("w-small", "gvisor", "node-a", tierTwo, withCapacity(1000, 1<<30)),
				worker("w-new", "", "node-a", tierTwo, withState(ateapi.WorkerState_WORKER_STATE_UNAVAILABLE)),
			},
			constraints:    Constraints{Limits: resources.CPUMemory(2000, 0)},
			wantDoesNotFit: true,
		},
		{
			// A Worker reports everything it has, so one that has reported no
			// compute has none: an Actor that asks for some is not placed here.
			name: "a worker that reported no compute takes no actor that needs some",
			fleet: fleet{
				worker("w-unknown", "gvisor", "node-a", tierTwo),
			},
			constraints:    Constraints{Limits: resources.CPUMemory(2000, 2<<30)},
			wantDoesNotFit: true,
		},
		{
			// An Actor that declares nothing still fits: it asks for no
			// dimension, so there is none the Worker must supply.
			name: "a worker that reported no compute still takes an actor that needs none",
			fleet: fleet{
				worker("w-unknown", "gvisor", "node-a", tierTwo),
			},
			constraints: Constraints{},
			wantPod:     "w-unknown",
		},
		{
			name: "zero constraint ignores worker capacity",
			fleet: fleet{
				worker("w-tiny", "gvisor", "node-a", tierTwo, withCapacity(100, 1<<20)),
			},
			constraints: Constraints{},
			wantPod:     "w-tiny",
		},
		{
			name:        "empty fleet",
			fleet:       fleet{},
			constraints: Constraints{},
		},
		{
			// A worker that has not said it can hold more admits one, so this is
			// the behavior every worker has until a worker reports otherwise.
			name: "unset actor capacity admits one actor",
			fleet: fleet{
				worker("w-busy", "gvisor", "node-a", tierTwo, assigned("demo", "other")),
			},
			constraints: Constraints{},
		},
		{
			name: "a worker below its actor ceiling still has room",
			fleet: fleet{
				worker("w-two", "gvisor", "node-a", tierTwo, withMaxActors(2), assigned("demo", "other")),
			},
			constraints: Constraints{},
			wantPod:     "w-two",
		},
		{
			name: "a worker at its actor ceiling is full however small the actor",
			fleet: fleet{
				worker("w-two", "gvisor", "node-a", tierTwo, withMaxActors(2),
					assigned("demo", "a"), assigned("demo", "b")),
			},
			constraints: Constraints{},
		},
		{
			// Placement is against what is left, not against the whole capacity:
			// the resident actor already took half of it.
			name: "capacity already allocated is not offered twice",
			fleet: fleet{
				worker("w-half", "gvisor", "node-a", tierTwo, withCapacity(4000, 8<<30), withMaxActors(4),
					assignedFor("demo", "other", resources.CPUMemory(3000, 4<<30))),
			},
			constraints: Constraints{Limits: resources.CPUMemory(2000, 0)},
		},
		{
			name: "what the residents left over is still placeable",
			fleet: fleet{
				worker("w-half", "gvisor", "node-a", tierTwo, withCapacity(4000, 8<<30), withMaxActors(4),
					assignedFor("demo", "other", resources.CPUMemory(3000, 4<<30))),
			},
			constraints: Constraints{Limits: resources.CPUMemory(1000, 4<<30)},
			wantPod:     "w-half",
		},
		{
			name: "prefers less-loaded worker when first sample is busier",
			fleet: fleet{
				worker("w-busy", "gvisor", "node-a", tierTwo, withMaxActors(4), assigned("demo", "a"), assigned("demo", "b")),
				worker("w-idle", "gvisor", "node-b", tierTwo, withMaxActors(4)),
			},
			constraints: Constraints{},
			wantPod:     "w-idle",
		},
		{
			name: "keeps first sample when it is already less loaded than second",
			fleet: fleet{
				worker("w-idle", "gvisor", "node-a", tierTwo, withMaxActors(4)),
				worker("w-busy", "gvisor", "node-b", tierTwo, withMaxActors(4), assigned("demo", "a")),
			},
			constraints: Constraints{},
			wantPod:     "w-idle",
		},
		{
			name: "compares actor utilization across heterogeneous worker capacities",
			fleet: fleet{
				// 1/2 (50%) vs 2/16 (12.5%): w-large has more actors but lower utilization.
				worker("w-small", "gvisor", "node-a", tierTwo, withMaxActors(2), assigned("demo", "a")),
				worker("w-large", "gvisor", "node-b", tierTwo, withMaxActors(16), assigned("demo", "b"), assigned("demo", "c")),
			},
			constraints: Constraints{},
			wantPod:     "w-large",
		},
		{
			name: "prefers lower compute utilization at equal actor utilization",
			fleet: fleet{
				worker("w-heavy", "gvisor", "node-a", tierTwo, withCapacity(4000, 8<<30), withMaxActors(4),
					assignedFor("demo", "a", resources.CPUMemory(1000, 6<<30))),
				worker("w-light", "gvisor", "node-b", tierTwo, withCapacity(4000, 8<<30), withMaxActors(4),
					assignedFor("demo", "b", resources.CPUMemory(1000, 1<<30))),
			},
			constraints: Constraints{Limits: resources.CPUMemory(500, 1<<30)},
			wantPod:     "w-light",
		},
		{
			// With a uniform actor ceiling, slot utilization alone would pick
			// w-hot (5/1000 < 6/1000) even though its memory is 95% used.
			name: "compute hotspot outweighs one fewer actor",
			fleet: fleet{
				worker("w-hot", "gvisor", "node-a", tierTwo, withCapacity(4000, 20<<30), withMaxActors(1000),
					assignedFor("demo", "a1", resources.CPUMemory(100, 19<<30)),
					assigned("demo", "a2"), assigned("demo", "a3"), assigned("demo", "a4"), assigned("demo", "a5")),
				worker("w-cool", "gvisor", "node-b", tierTwo, withCapacity(4000, 20<<30), withMaxActors(1000),
					assignedFor("demo", "b1", resources.CPUMemory(100, 2<<30)),
					assigned("demo", "b2"), assigned("demo", "b3"), assigned("demo", "b4"), assigned("demo", "b5"),
					assigned("demo", "b6")),
			},
			constraints: Constraints{Limits: resources.CPUMemory(100, 512<<20)},
			wantPod:     "w-cool",
		},
		{
			name: "prefers worker with known resource utilization over unreported capacity",
			fleet: fleet{
				worker("w-unreported", "gvisor", "node-a", tierTwo, withMaxActors(4), assigned("demo", "a")),
				worker("w-known", "gvisor", "node-b", tierTwo, withCapacity(4000, 8<<30), withMaxActors(4),
					assignedFor("demo", "b", resources.CPUMemory(1000, 2<<30))),
			},
			constraints: Constraints{},
			wantPod:     "w-known",
		},
		{
			name: "breaks utilization ties using remaining actor slots",
			fleet: fleet{
				// Both workers are at 50% actor-slot utilization (1/2 vs 4/8) and
				// equal compute utilization, so w-large wins with 4 free slots vs 1.
				worker("w-small", "gvisor", "node-a", tierTwo, withMaxActors(2), assigned("demo", "a")),
				worker("w-large", "gvisor", "node-b", tierTwo, withMaxActors(8),
					assigned("demo", "b"), assigned("demo", "c"), assigned("demo", "d"), assigned("demo", "e")),
			},
			constraints: Constraints{},
			wantPod:     "w-large",
		},
		{
			name: "skips idle worker that lacks resource room and picks busier worker with room",
			fleet: fleet{
				worker("w-idle-small", "gvisor", "node-a", tierTwo, withCapacity(1000, 1<<30), withMaxActors(4)),
				worker("w-busy-big", "gvisor", "node-b", tierTwo, withCapacity(4000, 8<<30), withMaxActors(4),
					assignedFor("demo", "a", resources.CPUMemory(1000, 2<<30))),
			},
			constraints: Constraints{Limits: resources.CPUMemory(1000, 2<<30)},
			wantPod:     "w-busy-big",
		},
		{
			name: "snapshot runtime matches worker default runtime",
			fleet: fleet{
				worker("w-arm", "gvisor", "node-a", tierTwo, withRuntimes(sandboxRuntime("gvisor", "arm64"))),
				worker("w-amd", "gvisor", "node-b", tierTwo, withRuntimes(sandboxRuntime("gvisor", "amd64"))),
			},
			constraints: Constraints{SnapshotRuntime: hardware.NewRequirement(sandboxRuntime("gvisor", "amd64"))},
			wantPod:     "w-amd",
		},
		{
			name: "snapshot runtime matches worker restorable runtime",
			fleet: fleet{
				worker("w-upgraded", "gvisor", "node-a", tierTwo,
					withRuntimes(sandboxRuntime("gvisor", "amd64", "new"), sandboxRuntime("gvisor", "amd64", "old"))),
			},
			constraints: Constraints{SnapshotRuntime: hardware.NewRequirement(sandboxRuntime("gvisor", "amd64", "old"))},
			wantPod:     "w-upgraded",
		},
		{
			name: "a restore books the overhead of the runtime it restores under",
			fleet: fleet{
				worker("w-upgraded", "gvisor", "node-a", tierTwo, withCapacity(4000, 4<<30),
					withRuntimes(sandboxRuntime("gvisor", "amd64", "new"), sandboxRuntime("gvisor", "amd64", "old")),
					withOverhead(&ateapi.RuntimeOverhead{MemoryBytes: 4 << 20}, &ateapi.RuntimeOverhead{MemoryBytes: 16 << 20})),
			},
			constraints: Constraints{
				SnapshotRuntime: hardware.NewRequirement(sandboxRuntime("gvisor", "amd64", "old")),
				Limits:          resources.CPUMemory(500, 1<<30),
			},
			wantPod: "w-upgraded",
		},
		{
			name: "snapshot runtime with no matching worker yields ErrNoCapacity when MinFidelity is MEMORY",
			fleet: fleet{
				worker("w-arm", "gvisor", "node-a", tierTwo, withRuntimes(sandboxRuntime("gvisor", "arm64"))),
			},
			constraints: Constraints{SnapshotRuntime: hardware.NewRequirement(sandboxRuntime("gvisor", "amd64"))},
		},
		{
			name: "single pass upgrades from earlier ROOTFS worker to later MEMORY worker",
			fleet: fleet{
				worker("w-rootfs", "gvisor", "node-a", tierTwo, withRuntimes(sandboxRuntime("gvisor", "amd64", "new"))),
				worker("w-memory-full", "gvisor", "node-b", tierTwo, withRuntimes(sandboxRuntime("gvisor", "amd64", "old")), assigned("demo", "other")),
				worker("w-memory-free", "gvisor", "node-c", tierTwo, withRuntimes(sandboxRuntime("gvisor", "amd64", "old"))),
			},
			constraints: Constraints{
				SandboxClass:    "gvisor",
				SnapshotRuntime: hardware.NewRequirement(sandboxRuntime("gvisor", "amd64", "old")),
				MinFidelity:     ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS,
			},
			wantPod: "w-memory-free",
		},
		{
			name: "single pass falls back to ROOTFS worker when all MEMORY workers are full",
			fleet: fleet{
				worker("w-memory-full", "gvisor", "node-a", tierTwo, withRuntimes(sandboxRuntime("gvisor", "amd64", "old")), assigned("demo", "other")),
				worker("w-rootfs-free", "gvisor", "node-b", tierTwo, withRuntimes(sandboxRuntime("gvisor", "amd64", "new"))),
			},
			constraints: Constraints{
				SandboxClass:    "gvisor",
				SnapshotRuntime: hardware.NewRequirement(sandboxRuntime("gvisor", "amd64", "old")),
				MinFidelity:     ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS,
			},
			wantPod:      "w-rootfs-free",
			wantFidelity: ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS,
		},
		{
			name: "later ROOTFS worker does not displace earlier MEMORY candidate",
			fleet: fleet{
				worker("w-memory", "gvisor", "node-a", tierTwo, withMaxActors(4), assigned("demo", "a"),
					withRuntimes(sandboxRuntime("gvisor", "amd64", "old"))),
				worker("w-rootfs-idle", "gvisor", "node-b", tierTwo, withMaxActors(4),
					withRuntimes(sandboxRuntime("gvisor", "amd64", "new"))),
			},
			constraints: Constraints{
				SandboxClass:    "gvisor",
				SnapshotRuntime: hardware.NewRequirement(sandboxRuntime("gvisor", "amd64", "old")),
				MinFidelity:     ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS,
			},
			wantPod: "w-memory",
		},
		{
			name: "a small worker with an incompatible runtime yields ErrNoCapacity for a MEMORY restore",
			fleet: fleet{
				worker("w-small-other", "gvisor", "node-a", tierTwo, withCapacity(1000, 1<<30),
					withRuntimes(sandboxRuntime("gvisor", "amd64", "new"))),
			},
			constraints: Constraints{
				SandboxClass:    "gvisor",
				SnapshotRuntime: hardware.NewRequirement(sandboxRuntime("gvisor", "amd64", "old")),
				Limits:          resources.CPUMemory(2000, 0),
			},
		},
		{
			name: "a large worker with an incompatible runtime does not fit a MEMORY restore",
			fleet: fleet{
				worker("w-small-match", "gvisor", "node-a", tierTwo, withCapacity(1000, 1<<30),
					withRuntimes(sandboxRuntime("gvisor", "amd64", "old"))),
				worker("w-big-other", "gvisor", "node-b", tierTwo, withCapacity(4000, 4<<30),
					withRuntimes(sandboxRuntime("gvisor", "amd64", "new"))),
			},
			constraints: Constraints{
				SandboxClass:    "gvisor",
				SnapshotRuntime: hardware.NewRequirement(sandboxRuntime("gvisor", "amd64", "old")),
				Limits:          resources.CPUMemory(2000, 0),
			},
			wantDoesNotFit: true,
		},
		{
			name: "a small worker with an incompatible runtime yields ErrDoesNotFit when ROOTFS is allowed",
			fleet: fleet{
				worker("w-small-other", "gvisor", "node-a", tierTwo, withCapacity(1000, 1<<30),
					withRuntimes(sandboxRuntime("gvisor", "amd64", "new"))),
			},
			constraints: Constraints{
				SandboxClass:    "gvisor",
				SnapshotRuntime: hardware.NewRequirement(sandboxRuntime("gvisor", "amd64", "old")),
				MinFidelity:     ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS,
				Limits:          resources.CPUMemory(2000, 0),
			},
			wantDoesNotFit: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			s := New(tc.fleet, WithIntn(firstIntn))
			got, err := s.Schedule(context.Background(), tc.constraints)

			if tc.wantPod != "" {
				if err != nil {
					t.Fatalf("Schedule() error = %v, want worker %q", err, tc.wantPod)
				}
				if got.Worker.GetWorkerPod() != tc.wantPod {
					t.Fatalf("Schedule() = %q, want %q", got.Worker.GetWorkerPod(), tc.wantPod)
				}
				wantFidelity := tc.wantFidelity
				if wantFidelity == ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_UNSPECIFIED {
					wantFidelity = ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY
				}
				if got.Fidelity != wantFidelity {
					t.Errorf("Schedule() fidelity = %v, want %v", got.Fidelity, wantFidelity)
				}
				// admit compares the fresh row's Booking with this one, so they
				// must agree on an unchanged worker.
				if want, _ := Booking(got.Worker, tc.constraints); !proto.Equal(got.Booking, want) {
					t.Errorf("Schedule() booking = %v, want %v", got.Booking, want)
				}
				return
			}

			if !errors.Is(err, ErrNoCapacity) {
				t.Fatalf("Schedule() error = %v, want ErrNoCapacity", err)
			}
			if got := errors.Is(err, ErrDoesNotFit); got != tc.wantDoesNotFit {
				t.Fatalf("Schedule() error = %v, ErrDoesNotFit = %t, want %t", err, got, tc.wantDoesNotFit)
			}
		})
	}
}

func TestSchedule_RequiredCapabilities(t *testing.T) {
	amd64A := sandboxRuntime("gvisor", "amd64", "bundle-a")
	amd64B := sandboxRuntime("gvisor", "amd64", "bundle-b")
	reqCaps := NewCapabilityRequirement([]string{"erofs-v1", "block-v2"})

	tests := []struct {
		name           string
		fleet          fleet
		constraints    Constraints
		wantPod        string
		wantDoesNotFit bool
	}{
		{
			name: "selects worker matching both runtime and capabilities",
			fleet: fleet{
				worker("w-no-caps", "gvisor", "node-a", nil, withRuntimes(amd64A)),
				worker("w-capable", "gvisor", "node-b", nil, withRuntimes(amd64A), withCapabilities("block-v2", "erofs-v1")),
			},
			constraints: Constraints{
				SandboxClass:         "gvisor",
				SnapshotRuntime:      hardware.NewRequirement(amd64A),
				RequiredCapabilities: reqCaps,
			},
			wantPod: "w-capable",
		},
		{
			name: "fallback relaxes runtime while enforcing required capabilities",
			fleet: fleet{
				worker("w-no-caps", "gvisor", "node-a", nil, withRuntimes(amd64A)),
				worker("w-capable-other-rt", "gvisor", "node-b", nil, withRuntimes(amd64B), withCapabilities("erofs-v1", "block-v2")),
			},
			constraints: Constraints{
				SandboxClass:         "gvisor",
				SnapshotRuntime:      hardware.NewRequirement(amd64A),
				MinFidelity:          ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS,
				RequiredCapabilities: reqCaps,
			},
			wantPod: "w-capable-other-rt",
		},
		{
			name: "returns ErrNoCapacity when non-draining worker lacks required capabilities",
			fleet: fleet{
				worker("w-old", "gvisor", "node-a", nil, withRuntimes(amd64A), withCapabilities("erofs-v1")),
			},
			constraints: Constraints{
				SandboxClass:         "gvisor",
				SnapshotRuntime:      hardware.NewRequirement(amd64A),
				RequiredCapabilities: reqCaps,
			},
		},
		{
			name: "returns ErrNoCapacity when only capable worker is draining",
			fleet: fleet{
				worker("w-draining", "gvisor", "node-a", nil, withRuntimes(amd64A), withCapabilities("erofs-v1", "block-v2"), withState(ateapi.WorkerState_WORKER_STATE_DRAINING)),
				worker("w-old", "gvisor", "node-b", nil, withRuntimes(amd64A)),
			},
			constraints: Constraints{
				SandboxClass:         "gvisor",
				RequiredCapabilities: reqCaps,
			},
		},
		{
			name: "returns ErrNoCapacity when capable worker exists but is full",
			fleet: fleet{
				worker("w-capable-full", "gvisor", "node-a", nil, withRuntimes(amd64A), withCapabilities("erofs-v1", "block-v2"), withMaxActors(1), assigned("demo", "a")),
				worker("w-old-free", "gvisor", "node-b", nil, withRuntimes(amd64A)),
			},
			constraints: Constraints{
				SandboxClass:         "gvisor",
				RequiredCapabilities: reqCaps,
			},
		},
		{
			name: "returns ErrNoCapacity when capable worker exists but is unavailable",
			fleet: fleet{
				worker("w-capable-unavail", "gvisor", "node-a", nil, withRuntimes(amd64A), withCapabilities("erofs-v1", "block-v2"), withState(ateapi.WorkerState_WORKER_STATE_UNAVAILABLE)),
				worker("w-old-free", "gvisor", "node-b", nil, withRuntimes(amd64A)),
			},
			constraints: Constraints{
				SandboxClass:         "gvisor",
				RequiredCapabilities: reqCaps,
			},
		},
		{
			name: "returns ErrDoesNotFit when capable worker is too small",
			fleet: fleet{
				worker("w-capable-small", "gvisor", "node-a", nil, withCapacity(1000, 1<<30), withCapabilities("erofs-v1", "block-v2")),
				worker("w-old-big", "gvisor", "node-b", nil, withCapacity(4000, 8<<30)),
			},
			constraints: Constraints{
				SandboxClass:         "gvisor",
				RequiredCapabilities: reqCaps,
				Limits:               resources.CPUMemory(2000, 2<<30),
			},
			wantDoesNotFit: true,
		},
		{
			name: "returns ErrNoCapacity when no worker matches sandbox class",
			fleet: fleet{
				worker("w-microvm", "microvm", "node-a", nil),
			},
			constraints: Constraints{
				SandboxClass:         "gvisor",
				RequiredCapabilities: reqCaps,
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			s := New(tc.fleet, WithIntn(firstIntn))
			got, err := s.Schedule(context.Background(), tc.constraints)
			if tc.wantPod != "" {
				if err != nil {
					t.Fatalf("Schedule() error = %v, want worker %q", err, tc.wantPod)
				}
				if got.Worker.GetWorkerPod() != tc.wantPod {
					t.Fatalf("Schedule() = %q, want %q", got.Worker.GetWorkerPod(), tc.wantPod)
				}
				return
			}
			if !errors.Is(err, ErrNoCapacity) {
				t.Fatalf("Schedule() error = %v, want ErrNoCapacity", err)
			}
			if got := errors.Is(err, ErrDoesNotFit); got != tc.wantDoesNotFit {
				t.Fatalf("Schedule() error = %v, ErrDoesNotFit = %t, want %t", err, got, tc.wantDoesNotFit)
			}
		})
	}
}

func TestRegistered(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*ateapi.Worker)
		want   bool
	}{
		{name: "registered with runtimes", mutate: func(*ateapi.Worker) {}, want: true},
		{name: "no registered epoch", mutate: func(w *ateapi.Worker) { w.Status.RegisteredEpoch = 0 }},
		{name: "no sandbox class", mutate: func(w *ateapi.Worker) { w.Status.SandboxClasses = nil }},
		{name: "no status", mutate: func(w *ateapi.Worker) { w.Status = nil }},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := Registered(worker("w", "gvisor", "node-a", nil, tc.mutate)); got != tc.want {
				t.Errorf("Registered() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestApplies(t *testing.T) {
	tierSel := labels.SelectorFromSet(labels.Set{"tier": "1"})
	workloadSel := labels.SelectorFromSet(labels.Set{"workload": "a"})

	tests := []struct {
		name        string
		worker      *ateapi.Worker
		constraints Constraints
		want        bool
	}{
		{
			name:   "satisfies all constraints",
			worker: worker("w", "gvisor", "node-a", map[string]string{"tier": "1", "workload": "a"}),
			constraints: Constraints{TemplateSelector: tierSel,
				ActorSelector: workloadSel},
			want: true,
		},
		{
			name:        "assignment is ignored",
			worker:      worker("w", "gvisor", "node-a", nil, assigned("demo", "someone-else")),
			constraints: Constraints{},
			want:        true,
		},
		{
			name:        "worker with no sandbox class",
			worker:      worker("w", "", "node-a", nil),
			constraints: Constraints{},
			want:        false,
		},
		{
			name: "worker process not registered",
			worker: worker("w", "gvisor", "node-a", nil, func(w *ateapi.Worker) {
				w.Status.RegisteredEpoch = 0
			}),
			constraints: Constraints{},
			want:        false,
		},
		{
			name:        "snapshot class pins the worker class",
			worker:      worker("w", "microvm", "node-a", nil),
			constraints: Constraints{SandboxClass: "gvisor"},
			want:        false,
		},
		{
			name:        "snapshot class matches without a runtime requirement",
			worker:      worker("w", "gvisor", "node-a", nil),
			constraints: Constraints{SandboxClass: "gvisor"},
			want:        true,
		},
		{
			name:        "no snapshot class accepts any class",
			worker:      worker("w", "microvm", "node-a", nil),
			constraints: Constraints{},
			want:        true,
		},
		{
			name:        "template selector mismatch",
			worker:      worker("w", "gvisor", "node-a", map[string]string{"tier": "2"}),
			constraints: Constraints{TemplateSelector: tierSel},
			want:        false,
		},
		{
			name:        "actor selector mismatch",
			worker:      worker("w", "gvisor", "node-a", map[string]string{"workload": "b"}),
			constraints: Constraints{ActorSelector: workloadSel},
			want:        false,
		},
		{
			name:        "preferred node does not exclude another node",
			worker:      worker("w", "gvisor", "node-b", nil),
			constraints: Constraints{PreferredNode: "node-a"},
			want:        true,
		},
		{
			name:   "AND of template and actor selectors match",
			worker: worker("w", "gvisor", "node-a", map[string]string{"tier": "1", "workload": "a"}),
			constraints: Constraints{
				TemplateSelector: tierSel,
				ActorSelector:    workloadSel},
			want: true,
		},
		{
			name:   "AND of two selectors, one fails",
			worker: worker("w", "gvisor", "node-a", map[string]string{"tier": "1", "workload": "b"}),
			constraints: Constraints{
				TemplateSelector: tierSel,
				ActorSelector:    workloadSel},
			want: false,
		},
		{
			name:        "skips draining worker",
			worker:      worker("w", "gvisor", "node-a", nil, withState(ateapi.WorkerState_WORKER_STATE_DRAINING)),
			constraints: Constraints{},
			want:        false,
		},
		{
			name:        "skips unavailable worker",
			worker:      worker("w", "gvisor", "node-a", nil, withState(ateapi.WorkerState_WORKER_STATE_UNAVAILABLE)),
			constraints: Constraints{},
			want:        false,
		},
		{
			name:        "skips unspecified worker",
			worker:      worker("w", "gvisor", "node-a", nil, withState(ateapi.WorkerState_WORKER_STATE_UNSPECIFIED)),
			constraints: Constraints{},
			want:        false,
		},
		{
			name:        "skips worker with no sandbox classes",
			worker:      worker("w", "gvisor", "node-a", nil, withRuntimes(nil)),
			constraints: Constraints{},
			want:        false,
		},
		{
			name:        "matches snapshot runtime via default runtime",
			worker:      worker("w", "gvisor", "node-a", nil, withRuntimes(sandboxRuntime("gvisor", "amd64", "old"))),
			constraints: Constraints{SnapshotRuntime: hardware.NewRequirement(sandboxRuntime("gvisor", "amd64", "old"))},
			want:        true,
		},
		{
			name: "matches snapshot runtime via restorable runtimes",
			worker: worker("w", "gvisor", "node-a", nil,
				withRuntimes(sandboxRuntime("gvisor", "amd64", "new"), sandboxRuntime("gvisor", "amd64", "old"))),
			constraints: Constraints{SnapshotRuntime: hardware.NewRequirement(sandboxRuntime("gvisor", "amd64", "old"))},
			want:        true,
		},
		{
			name:        "skips worker when snapshot runtime does not match and MinFidelity is MEMORY",
			worker:      worker("w", "gvisor", "node-a", nil, withRuntimes(sandboxRuntime("gvisor", "arm64"))),
			constraints: Constraints{SnapshotRuntime: hardware.NewRequirement(sandboxRuntime("gvisor", "amd64"))},
			want:        false,
		},
		{
			name:   "accepts mismatched runtime of same class when MinFidelity is ROOTFS",
			worker: worker("w", "gvisor", "node-a", nil, withRuntimes(sandboxRuntime("gvisor", "amd64", "new"))),
			constraints: Constraints{
				SandboxClass:    "gvisor",
				SnapshotRuntime: hardware.NewRequirement(sandboxRuntime("gvisor", "amd64", "old")),
				MinFidelity:     ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS,
			},
			want: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			s := New(fleet{})
			if got := s.Applies(tc.worker, tc.constraints); got != tc.want {
				t.Fatalf("Applies() = %v, want %v", got, tc.want)
			}
		})
	}
}

type fleet []*ateapi.Worker

func (f fleet) Workers() ([]*ateapi.Worker, error) { return f, nil }

func worker(pod, class, node string, lbls map[string]string, opts ...func(*ateapi.Worker)) *ateapi.Worker {
	w := &ateapi.Worker{
		WorkerPod: pod,
		NodeName:  node,
		Labels:    lbls,
		// A stored Worker always carries a ceiling; CreateWorker reifies one.
		Status: &ateapi.WorkerStatus{
			State:           ateapi.WorkerState_WORKER_STATE_ACTIVE,
			RegisteredEpoch: 1,
			Capacity:        &ateapi.WorkerResources{Actors: 1},
		},
	}
	if class != "" {
		withRuntimes(sandboxRuntime(class, "amd64"))(w)
	}
	for _, opt := range opts {
		opt(w)
	}
	return w
}

func sandboxRuntime(class, arch string, bundleHash ...string) *ateapi.ActorSandboxRuntime {
	attrs := []*ateapi.AttributeEntry{{Key: "architecture", Value: arch}}
	if len(bundleHash) > 0 && bundleHash[0] != "" {
		attrs = append(attrs, &ateapi.AttributeEntry{Key: "sandbox_bundle_hash", Value: bundleHash[0]})
	}
	return &ateapi.ActorSandboxRuntime{
		SandboxClass: class,
		Version: &ateapi.VersionedSandboxCompat{
			SchemaVersion: "v1",
			Attributes:    attrs,
		},
	}
}

// sandboxClass is the WorkerSandboxClass entry of def's class, with def as
// its default runtime and restorable as the others.
func sandboxClass(def *ateapi.ActorSandboxRuntime, restorable ...*ateapi.ActorSandboxRuntime) *ateapi.WorkerSandboxClass {
	c := &ateapi.WorkerSandboxClass{SandboxClass: def.GetSandboxClass(), DefaultRuntime: &ateapi.WorkerSandboxRuntime{Version: def.GetVersion()}}
	for _, r := range restorable {
		c.RestorableRuntimes = append(c.RestorableRuntimes, &ateapi.WorkerSandboxRuntime{Version: r.GetVersion()})
	}
	return c
}

// withRuntimes gives the worker one sandbox class, def's. A nil def leaves
// the worker as before it registered: no class at all.
func withRuntimes(def *ateapi.ActorSandboxRuntime, restorable ...*ateapi.ActorSandboxRuntime) func(*ateapi.Worker) {
	return func(w *ateapi.Worker) {
		w.Status.SandboxClasses = nil
		if def != nil {
			w.Status.SandboxClasses = []*ateapi.WorkerSandboxClass{sandboxClass(def, restorable...)}
		}
	}
}

func withState(state ateapi.WorkerState) func(*ateapi.Worker) {
	return func(w *ateapi.Worker) {
		w.Status.State = state
	}
}

func assigned(atespace, name string) func(*ateapi.Worker) {
	return assignedFor(atespace, name, nil)
}

// assignedFor books an actor that took resources from the worker, so a test can
// place against what is left rather than against the whole capacity. Only the
// allocation total, which is all placement reads: the assignments themselves are
// their own records and never on the worker.
func assignedFor(atespace, name string, took *ateapi.Resources) func(*ateapi.Worker) {
	return func(w *ateapi.Worker) {
		if w.Status == nil {
			w.Status = &ateapi.WorkerStatus{}
		}
		w.Status.Allocated = resources.AddToAllocated(w.Status.Allocated,
			&ateapi.ActorAssignment{ActorUid: atespace + "/" + name, Resources: took}, +1)
	}
}

func withMaxActors(n int32) func(*ateapi.Worker) {
	return func(w *ateapi.Worker) {
		if w.Status == nil {
			w.Status = &ateapi.WorkerStatus{}
		}
		if w.Status.Capacity == nil {
			w.Status.Capacity = &ateapi.WorkerResources{}
		}
		w.Status.Capacity.Actors = n
	}
}

func withCapacity(cpuMilli, memBytes int64) func(*ateapi.Worker) {
	return func(w *ateapi.Worker) {
		if w.Status.Capacity == nil {
			w.Status.Capacity = &ateapi.WorkerResources{}
		}
		w.Status.Capacity.CpuMillicores = cpuMilli
		w.Status.Capacity.MemoryBytes = memBytes
	}
}

func withCapabilities(caps ...string) func(*ateapi.Worker) {
	return func(w *ateapi.Worker) {
		if len(caps) == 0 {
			return
		}
		w.Status.SandboxClasses[0].DeclaredCapabilities = &ateapi.WorkerCapabilities{
			Supported: caps,
		}
	}
}

// The two questions are separate because a caller re-validating a worker that
// already holds the actor must not be told the placement is illegal just
// because the actor it is asking about filled the worker up.
func TestAppliesIgnoresRoom(t *testing.T) {
	full := worker("w-full", "gvisor", "node-a", nil, withMaxActors(1), assigned("demo", "resident"))
	constraints := Constraints{}
	s := New(fleet{full})

	if !s.Applies(full, constraints) {
		t.Error("Applies() = false for a full but otherwise legal worker, want true")
	}
	if s.HasRoom(full, constraints) {
		t.Error("HasRoom() = true for a worker at its actor ceiling, want false")
	}
}

// firstIntn always returns 0, sampling candidates[0] and candidates[1] when >=2 exist.
func firstIntn(int) int { return 0 }

func TestSchedulePowerOfTwoChoicesTieBreaking(t *testing.T) {
	f := fleet{
		worker("w-0", "gvisor", "node-a", nil, withMaxActors(4), assigned("demo", "a")),
		worker("w-1", "gvisor", "node-b", nil, withMaxActors(4), assigned("demo", "b")),
		worker("w-2", "gvisor", "node-c", nil, withMaxActors(4), assigned("demo", "c")),
	}
	constraints := Constraints{}

	// On equal utilization, Schedule must preserve the first sampled candidate so
	// every tied worker remains reachable via the random source.
	for wantIdx, wantPod := range []string{"w-0", "w-1", "w-2"} {
		calls := 0
		s := New(f, WithIntn(func(n int) int {
			calls++
			if calls == 1 {
				return wantIdx
			}
			return 0
		}))
		got, err := s.Schedule(context.Background(), constraints)
		if err != nil {
			t.Fatalf("Schedule() for index %d error = %v", wantIdx, err)
		}
		if got.Worker.GetWorkerPod() != wantPod {
			t.Fatalf("Schedule() for index %d = %q, want %q", wantIdx, got.Worker.GetWorkerPod(), wantPod)
		}
	}
}

// seqIntn returns vals in order, one per call.
func seqIntn(vals ...int) func(int) int {
	i := 0
	return func(int) int {
		v := vals[i]
		i++
		return v
	}
}

func TestSchedulePowerOfTwoChoicesShiftedSecondSample(t *testing.T) {
	// intn yields i=0, then j=1; since j >= i the second sample shifts to
	// candidates[2], the only lighter worker. An off-by-one in the shift would
	// compare w-0 against w-1 and return a busy worker.
	f := fleet{
		worker("w-0", "gvisor", "node-a", nil, withMaxActors(4), assigned("demo", "a"), assigned("demo", "b")),
		worker("w-1", "gvisor", "node-b", nil, withMaxActors(4), assigned("demo", "c"), assigned("demo", "d")),
		worker("w-2", "gvisor", "node-c", nil, withMaxActors(4)),
	}
	s := New(f, WithIntn(seqIntn(0, 1)))
	got, err := s.Schedule(context.Background(), Constraints{})
	if err != nil {
		t.Fatalf("Schedule() error = %v", err)
	}
	if got.Worker.GetWorkerPod() != "w-2" {
		t.Fatalf("Schedule() = %q, want %q", got.Worker.GetWorkerPod(), "w-2")
	}
}

// withOverhead sets the actor overhead on the worker's runtimes: def on the
// default, restorable on the restorable ones in order.
func withOverhead(def *ateapi.RuntimeOverhead, restorable ...*ateapi.RuntimeOverhead) func(*ateapi.Worker) {
	return func(w *ateapi.Worker) {
		c := w.Status.SandboxClasses[0]
		c.DefaultRuntime.ActorOverhead = def
		for i, o := range restorable {
			c.RestorableRuntimes[i].ActorOverhead = o
		}
	}
}

func TestBooking(t *testing.T) {
	const gib = 1 << 30
	limits := &ateapi.Resources{CpuMillicores: 500, MemoryBytes: gib / 2}
	current, old := sandboxRuntime("microvm", "amd64", "new"), sandboxRuntime("microvm", "amd64", "old")
	w := worker("w", "", "node-a", nil,
		withRuntimes(current, old),
		withOverhead(&ateapi.RuntimeOverhead{MemoryBytes: 4 << 20, MemoryBytesPerGib: 8 << 20}, &ateapi.RuntimeOverhead{MemoryBytes: 16 << 20}))
	for _, tc := range []struct {
		name        string
		constraints Constraints
		want        int64
	}{
		{name: "cold boot books the default runtime's", constraints: Constraints{Limits: limits}, want: gib/2 + 4<<20 + 4<<20},
		{
			name:        "a restore books the matching runtime's",
			constraints: Constraints{Limits: limits, SnapshotRuntime: hardware.NewRequirement(old)},
			want:        gib/2 + 16<<20,
		},
		{
			// relaxing what the worker must match doesn't change the runtime the
			// actor restores under, so it doesn't change the price
			name:        "a relaxed restore still books the matching runtime's",
			constraints: Constraints{Limits: limits, SnapshotRuntime: hardware.NewRequirement(old), MinFidelity: ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS},
			want:        gib/2 + 16<<20,
		},
		{
			name:        "a relaxed restore nothing matches books the default runtime's",
			constraints: Constraints{Limits: limits, SnapshotRuntime: hardware.NewRequirement(sandboxRuntime("microvm", "amd64", "gone")), MinFidelity: ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS},
			want:        gib/2 + 4<<20 + 4<<20,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := Booking(w, tc.constraints)
			if !ok || got.GetMemoryBytes() != tc.want || got.GetCpuMillicores() != 500 {
				t.Errorf("Booking() = %v, %v, want %d memory bytes and 500 millicores", got, ok, tc.want)
			}
		})
	}
	plain := worker("plain", "gvisor", "node-a", nil)
	if got, ok := Booking(plain, Constraints{Limits: limits}); !ok || !proto.Equal(got, limits) {
		t.Errorf("Booking() without overhead = %v, %v, want the limits %v", got, ok, limits)
	}
}

// A booking that overflows fits nowhere, rather than wrapping negative and
// fitting everywhere.
func TestBookingOverflow(t *testing.T) {
	w := worker("w", "microvm", "node-a", nil, withMaxActors(10), withCapacity(0, 1<<30),
		withOverhead(&ateapi.RuntimeOverhead{MemoryBytes: 4 << 20, MemoryBytesPerGib: 8 << 20}))
	for _, memory := range []int64{math.MaxInt64, math.MaxInt64 - 1<<20} {
		constraints := Constraints{Limits: &ateapi.Resources{MemoryBytes: memory}}
		if got, ok := Booking(w, constraints); ok {
			t.Errorf("Booking(%d) = %v, want overflow", memory, got)
		}
		if New(fleet{w}).HasRoom(w, constraints) {
			t.Errorf("HasRoom(%d) = true, want false", memory)
		}
	}
}

// An actor that fits the worker's free memory alone can still not fit with its
// runtime's overhead.
func TestHasRoomBooksRuntimeOverhead(t *testing.T) {
	const gib = 1 << 30
	constraints := Constraints{Limits: &ateapi.Resources{MemoryBytes: gib}}
	overhead := withOverhead(&ateapi.RuntimeOverhead{MemoryBytes: 4 << 20})
	tight := worker("tight", "microvm", "node-a", nil, withMaxActors(10), withCapacity(0, gib), overhead)
	roomy := worker("roomy", "microvm", "node-a", nil, withMaxActors(10), withCapacity(0, gib+4<<20), overhead)
	s := New(fleet{tight, roomy})
	if s.HasRoom(tight, constraints) {
		t.Error("HasRoom() = true without room for the actor's overhead, want false")
	}
	if !s.HasRoom(roomy, constraints) {
		t.Error("HasRoom() = false with room for the actor and its overhead, want true")
	}
}

// TestFilterReusedBuffer verifies filter() ignores whatever is already in
// the buffer it gets.
func TestFilterReusedBuffer(t *testing.T) {
	full := worker("w-full", "gvisor", "node-0", map[string]string{"pool": "a"}, assigned("demo", "other"))
	only := worker("w-only", "gvisor", "node-0", map[string]string{"pool": "a"})
	shrunk := fleet{full, only}
	miss := Constraints{TemplateSelector: labels.SelectorFromSet(labels.Set{"pool": "missing"})}

	for _, tc := range []struct {
		name        string
		constraints Constraints
		want        []int32
	}{
		{name: "full scan", constraints: Constraints{}, want: []int32{1}},
		{name: "preferred node fallback", constraints: Constraints{PreferredNode: "node-missing"}, want: []int32{1}},
		{name: "no match", constraints: miss, want: []int32{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Existing buffer. 0 index points to w-full, which isn't eligible for scheduling
			// 10 and 20 indices are out of bounds in a two-worker fleet.
			buf := []int32{0, 10, 20}
			got, _ := filter(buf, shrunk, tc.constraints)
			if diff := cmp.Diff(tc.want, got); diff != "" {
				t.Errorf("filter() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

// TestScheduleSafeConcurrentPoolReuse runs concurrent Schedule calls that share
// scheduler.pool across mixed constraints to make sure buffers are safely shared.
func TestScheduleSafeConcurrentPoolReuse(t *testing.T) {
	miss := Constraints{TemplateSelector: labels.SelectorFromSet(labels.Set{"pool": "missing"})}
	ctx := context.Background()
	large := make(fleet, 32)
	for i := range large {
		node := fmt.Sprintf("node-%d", i%4)
		large[i] = worker(fmt.Sprintf("w-%d", i), "gvisor", node, map[string]string{"pool": "a"})
	}
	s := New(large)
	var wg sync.WaitGroup
	errs := make(chan error, 16)
	for g := range 16 {
		wg.Go(func() {
			for i := range 50 {
				switch (g + i) % 4 {
				case 0:
					if _, err := s.Schedule(ctx, Constraints{}); err != nil {
						errs <- fmt.Errorf("full scan: %w", err)
						return
					}
				case 1:
					p, err := s.Schedule(ctx, Constraints{PreferredNode: "node-2"})
					if err != nil {
						errs <- fmt.Errorf("preferred node: %w", err)
						return
					}
					if p.Worker.GetNodeName() != "node-2" {
						errs <- fmt.Errorf("preferred node = %s, want node-2", p.Worker.GetNodeName())
						return
					}
				case 2:
					if _, err := s.Schedule(ctx, Constraints{PreferredNode: "node-missing"}); err != nil {
						errs <- fmt.Errorf("preferred node fallback: %w", err)
						return
					}
				case 3:
					if _, err := s.Schedule(ctx, miss); !errors.Is(err, ErrNoCapacity) {
						errs <- fmt.Errorf("miss = %v, want ErrNoCapacity", err)
						return
					}
				}
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}

// microVMRuntime is the runtime an ateworker-microvm worker reports under
// schema: hardware.SchemaVersionV1 on KVM, hardware.SchemaVersionMSHV on MSHV.
func microVMRuntime(schema string) *ateapi.ActorSandboxRuntime {
	rt := sandboxRuntime("microvm", "amd64")
	rt.Version.SchemaVersion = schema
	return rt
}

// TestScheduleMixedHypervisorPool covers a microvm fleet with KVM and MSHV
// workers: guest memory captured on one backend must only be placed on a
// worker with the same backend, and with no such worker the scheduler reports
// no capacity instead of choosing an incompatible one.
func TestScheduleMixedHypervisorPool(t *testing.T) {
	kvmRT := microVMRuntime(hardware.SchemaVersionV1)
	mshvRT := microVMRuntime(hardware.SchemaVersionMSHV)
	kvm := worker("w-kvm", "microvm", "node-kvm", nil, withRuntimes(kvmRT))
	mshv := worker("w-mshv", "microvm", "node-mshv", nil, withRuntimes(mshvRT))
	for _, tc := range []struct {
		name     string
		fleet    fleet
		snapshot *ateapi.ActorSandboxRuntime
		wantPod  string
	}{
		{name: "kvm snapshot", fleet: fleet{mshv, kvm}, snapshot: kvmRT, wantPod: "w-kvm"},
		{name: "mshv snapshot", fleet: fleet{kvm, mshv}, snapshot: mshvRT, wantPod: "w-mshv"},
		{name: "kvm snapshot without kvm workers", fleet: fleet{mshv}, snapshot: kvmRT},
		{name: "mshv snapshot without mshv workers", fleet: fleet{kvm}, snapshot: mshvRT},
	} {
		t.Run(tc.name, func(t *testing.T) {
			constraints := Constraints{SandboxClass: "microvm", SnapshotRuntime: hardware.NewRequirement(tc.snapshot)}
			s := New(tc.fleet, WithIntn(firstIntn))
			for _, w := range tc.fleet {
				want := w.GetWorkerPod() == tc.wantPod
				if got := s.Applies(w, constraints); got != want {
					t.Errorf("Applies(%s) = %v, want %v", w.GetWorkerPod(), got, want)
				}
			}
			got, err := s.Schedule(context.Background(), constraints)
			if tc.wantPod == "" {
				if !errors.Is(err, ErrNoCapacity) {
					t.Fatalf("Schedule() = %v, %v; want ErrNoCapacity", got.Worker.GetWorkerPod(), err)
				}
				return
			}
			if err != nil || got.Worker.GetWorkerPod() != tc.wantPod {
				t.Fatalf("Schedule() = %q, %v; want %q", got.Worker.GetWorkerPod(), err, tc.wantPod)
			}
		})
	}
}
