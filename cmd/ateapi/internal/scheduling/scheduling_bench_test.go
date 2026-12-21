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
	"fmt"
	"runtime"
	"runtime/metrics"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/cmd/ateapi/internal/workercache"
	"go.ate.dev/substrate/internal/hardware"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/utils/ptr"
)

// The benchmark fleets are shaped like a production gVisor pool: every worker
// is registered and ACTIVE, reports the three attributes atelet writes for
// gVisor, carries a runtime overhead, and already hosts some actors, so the
// room check and lessLoaded do real work. Fleets are built from the worker
// index alone, so every run and every branch sees the same input.
const (
	benchGiB            = int64(1) << 30
	benchMaxActors      = int32(8)
	benchWorkersPerNode = 4
	// benchCPUFeatures is a 64-digit mask, close to the width a current amd64
	// host reports, so parsing it costs what it costs in production.
	benchCPUFeatures = "f7ffbfffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"
)

var benchFleetSizes = []int{100, 1000, 10000}

func benchCompat(bundleHash string) *ateapi.VersionedSandboxCompat {
	return &ateapi.VersionedSandboxCompat{
		SchemaVersion: hardware.SchemaVersionV1,
		Attributes: []*ateapi.AttributeEntry{
			{Key: hardware.AttrArchitecture, Value: "amd64"},
			{Key: hardware.AttrCPUFeatures, Value: benchCPUFeatures},
			{Key: hardware.AttrSandboxBundleHash, Value: bundleHash},
		},
	}
}

func benchWorkerRuntime(bundleHash string) *ateapi.WorkerSandboxRuntime {
	return &ateapi.WorkerSandboxRuntime{
		Version:       benchCompat(bundleHash),
		ActorOverhead: &ateapi.RuntimeOverhead{MemoryBytes: 64 << 20, MemoryBytesPerGib: 8 << 20},
	}
}

func benchStamp(bundleHash string) *ateapi.ActorSandboxRuntime {
	return &ateapi.ActorSandboxRuntime{SandboxClass: "gvisor", Version: benchCompat(bundleHash)}
}

func benchNode(i int) string { return fmt.Sprintf("node-%d", i/benchWorkersPerNode) }

// benchPinnedNode is the middle node a pinned scenario resumes on.
func benchPinnedNode(n int) string { return benchNode(n / 2) }

type benchFleetOpts struct {
	// oldEvery > 0 gives every oldEvery-th worker the "old" runtime as a
	// RestorableRuntime; oldFull fills those workers to capacity.
	oldEvery int
	oldFull  bool
	// oldOnNode gives the workers of that node the "old" runtime.
	oldOnNode string
	// fullNode fills the workers of that node to capacity.
	fullNode string
	// restorable lists extra restorable runtime bundle hashes carried by
	// every worker ahead of "old", modeling a multi-version rollout.
	restorable []string
	// busyEvery > 0 leaves every worker empty except every busyEvery-th one.
	busyEvery int
}

func benchFleet(n int, o benchFleetOpts) fleet {
	newRT := benchWorkerRuntime("new")
	oldRT := benchWorkerRuntime("old")
	var extraRTs []*ateapi.WorkerSandboxRuntime
	for _, h := range o.restorable {
		extraRTs = append(extraRTs, benchWorkerRuntime(h))
	}
	withOld := append(append([]*ateapi.WorkerSandboxRuntime(nil), extraRTs...), oldRT)
	f := make(fleet, 0, n)
	for i := range n {
		node := benchNode(i)
		class := &ateapi.WorkerSandboxClass{
			SandboxClass:       "gvisor",
			DefaultRuntime:     newRT,
			RestorableRuntimes: extraRTs,
		}
		used := int32(1 + i%6)
		if o.busyEvery > 0 && i%o.busyEvery != 0 {
			used = 0
		}
		if (o.oldEvery > 0 && i%o.oldEvery == 0) || (o.oldOnNode != "" && node == o.oldOnNode) {
			class.RestorableRuntimes = withOld
			if o.oldFull {
				used = benchMaxActors
			}
		}
		if node == o.fullNode {
			used = benchMaxActors
		}
		f = append(f, &ateapi.Worker{
			Metadata:  &ateapi.ResourceMetadata{Name: fmt.Sprintf("uid-%d", i)},
			WorkerPod: fmt.Sprintf("w-%d", i),
			NodeName:  node,
			Labels:    map[string]string{"workload": "sandbox", "pool": "p0"},
			Status: &ateapi.WorkerStatus{
				State:           ateapi.WorkerState_WORKER_STATE_ACTIVE,
				RegisteredEpoch: 1,
				SandboxClasses:  []*ateapi.WorkerSandboxClass{class},
				Capacity:        &ateapi.WorkerResources{Actors: benchMaxActors, CpuMillicores: 4000, MemoryBytes: 16 * benchGiB},
				Allocated:       &ateapi.WorkerResources{Actors: used, CpuMillicores: int64(used) * 500, MemoryBytes: int64(used) * benchGiB},
			},
		})
	}
	return f
}

type benchScenario struct {
	name  string
	fleet func(n int) fleet
	// snapshot is the bundle hash of the snapshot's runtime, "" for a cold
	// boot. relaxable is what canRelaxRuntime reports for the actor.
	snapshot  string
	relaxable bool
	pinned    bool
	// offNode reports that the pinned node is full, so the chosen worker runs
	// on another node.
	offNode bool
	// wantOld reports whether the chosen worker must (true) or must not
	// (false) carry the "old" runtime; nil accepts either.
	wantOld *bool
}

var benchScenarios = []benchScenario{
	{
		name:  "cold-boot",
		fleet: func(n int) fleet { return benchFleet(n, benchFleetOpts{}) },
	},
	{
		// Every worker's DefaultRuntime restores the snapshot.
		name:      "memory-hit",
		fleet:     func(n int) fleet { return benchFleet(n, benchFleetOpts{}) },
		snapshot:  "new",
		relaxable: true,
	},
	{
		// The workers that could restore the snapshot's memory are full, so
		// placement falls back to a cold boot on a worker of the class.
		name:      "memory-fallback",
		fleet:     func(n int) fleet { return benchFleet(n, benchFleetOpts{oldEvery: 20, oldFull: true}) },
		snapshot:  "old",
		relaxable: true,
		wantOld:   ptr.To(false),
	},
	{
		// A tenth of the fleet still restores the snapshot's memory and has
		// room, so placement stays at MEMORY.
		name:      "memory-mixed",
		fleet:     func(n int) fleet { return benchFleet(n, benchFleetOpts{oldEvery: 10}) },
		snapshot:  "old",
		relaxable: true,
		wantOld:   ptr.To(true),
	},
	{
		// Multi-version rollout: every worker carries two non-matching
		// restorable runtimes, and a tenth also carry "old" last in the list.
		name: "memory-rollout",
		fleet: func(n int) fleet {
			return benchFleet(n, benchFleetOpts{oldEvery: 10, restorable: []string{"prev-1", "prev-2"}})
		},
		snapshot:  "old",
		relaxable: true,
		wantOld:   ptr.To(true),
	},
	{
		// A pinned actor resumes on the node that holds its local snapshot.
		name:      "pinned",
		fleet:     func(n int) fleet { return benchFleet(n, benchFleetOpts{oldOnNode: benchPinnedNode(n)}) },
		snapshot:  "old",
		relaxable: true,
		pinned:    true,
		wantOld:   ptr.To(true),
	},
	{
		// The pinned node is full, and a tenth of the other workers restore
		// the snapshot's memory.
		name: "pinned-full-memory",
		fleet: func(n int) fleet {
			return benchFleet(n, benchFleetOpts{oldOnNode: benchPinnedNode(n), fullNode: benchPinnedNode(n), oldEvery: 10})
		},
		snapshot:  "old",
		relaxable: true,
		pinned:    true,
		offNode:   true,
		wantOld:   ptr.To(true),
	},
	{
		// The pinned node is full, and no other worker restores the
		// snapshot's memory.
		name: "pinned-full-rootfs",
		fleet: func(n int) fleet {
			return benchFleet(n, benchFleetOpts{oldOnNode: benchPinnedNode(n), fullNode: benchPinnedNode(n)})
		},
		snapshot:  "old",
		relaxable: true,
		pinned:    true,
		offNode:   true,
		wantOld:   ptr.To(false),
	},
}

// scheduleResume is how assignWorkerAttempt asks for a placement: a single
// Schedule, which falls back to ROOTFS only when MinFidelity allows it.
func scheduleResume(ctx context.Context, s Scheduler, c Constraints) (*ateapi.Worker, error) {
	p, err := s.Schedule(ctx, c)
	return p.Worker, err
}

// benchConstraints is what schedulingConstraints would build for the
// scenario: the template's selector, the actor's empty selector, its limits,
// and for a resume the snapshot's class and runtime, with MinFidelity ROOTFS
// when the actor may fall back.
func benchConstraints(sc benchScenario, n int) Constraints {
	c := Constraints{
		TemplateSelector: labels.SelectorFromSet(labels.Set{"workload": "sandbox"}),
		ActorSelector:    labels.SelectorFromSet(nil),
		Limits:           &ateapi.Resources{CpuMillicores: 500, MemoryBytes: benchGiB},
	}
	if sc.snapshot != "" {
		c.SandboxClass = "gvisor"
		c.SnapshotRuntime = hardware.NewRequirement(benchStamp(sc.snapshot))
		if sc.relaxable {
			c.MinFidelity = ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS
		}
	}
	if sc.pinned {
		c.PreferredNode = benchPinnedNode(n)
	}
	return c
}

func carriesOld(w *ateapi.Worker) bool {
	for _, c := range w.GetStatus().GetSandboxClasses() {
		for _, rt := range c.GetRestorableRuntimes() {
			for _, a := range rt.GetVersion().GetAttributes() {
				if a.GetKey() == hardware.AttrSandboxBundleHash && a.GetValue() == "old" {
					return true
				}
			}
		}
	}
	return false
}

// TestBenchScenarios pins what each benchmark scenario measures: placement
// succeeds, and lands on the kind of worker the scenario is about.
func TestBenchScenarios(t *testing.T) {
	const n = 100
	for _, sc := range benchScenarios {
		t.Run(sc.name, func(t *testing.T) {
			s := New(sc.fleet(n))
			c := benchConstraints(sc, n)
			for range 20 {
				got, err := scheduleResume(context.Background(), s, c)
				if err != nil {
					t.Fatalf("scheduleResume() error = %v", err)
				}
				if sc.wantOld != nil && carriesOld(got) != *sc.wantOld {
					t.Fatalf("scheduleResume() = %s carrying old runtime %v, want %v", got.GetWorkerPod(), carriesOld(got), *sc.wantOld)
				}
				if sc.pinned && (got.GetNodeName() == benchPinnedNode(n)) == sc.offNode {
					t.Fatalf("scheduleResume() = %s on %s, pinned node %s, want off it %v", got.GetWorkerPod(), got.GetNodeName(), benchPinnedNode(n), sc.offNode)
				}
			}
		})
	}
}

// BenchmarkSchedule times one placement per scenario and fleet size, the way
// assignWorkerAttempt asks for it (see scheduleResume). The fleet is a plain
// slice, so the workercache copy is not included; BenchmarkWorkers in
// workercache measures that on its own.
func BenchmarkSchedule(b *testing.B) {
	for _, n := range benchFleetSizes {
		for _, sc := range benchScenarios {
			s := New(sc.fleet(n))
			c := benchConstraints(sc, n)
			b.Run(fmt.Sprintf("%s/n=%d", sc.name, n), func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					if _, err := scheduleResume(context.Background(), s, c); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

// benchStore serves a fixed fleet to a workercache.Cache. Its watch never
// delivers an event.
type benchStore struct {
	workers []*ateapi.Worker
}

func (s benchStore) WatchWorkers(context.Context) (*store.WorkerWatch, error) {
	return store.NewWorkerWatch(make(chan store.WorkerEvent), func() {}), nil
}

func (s benchStore) ListWorkers(context.Context, store.ListOptions) (store.ListResponse[*ateapi.Worker], error) {
	return store.ListResponse[*ateapi.Worker]{Items: s.workers}, nil
}

// BenchmarkScheduleBurst models one ate-api-server replica taking its share of
// a burst of resumes into a large, mostly empty fleet, where every worker
// passes scan and becomes a candidate. The router round-robins ResumeActor
// calls over the replicas, and each runs on its own goroutine, so resumes is
// the number of concurrent Schedule calls on one replica. The scheduler reads
// a workercache.Cache, so every call also pays for the Workers() copy. One op
// is the whole burst. It also reports the GC cycles per burst and the peak
// heap seen by a sampler while the burst runs.
func BenchmarkScheduleBurst(b *testing.B) {
	const fleetSize = 50000
	sc := benchScenario{snapshot: "new", relaxable: true}
	cache := workercache.New(benchStore{workers: benchFleet(fleetSize, benchFleetOpts{busyEvery: 20})}, time.Hour)
	if err := cache.Start(b.Context()); err != nil {
		b.Fatal(err)
	}
	c := benchConstraints(sc, fleetSize)
	ctx := context.Background()

	for _, resumes := range []int{100, 1000, 2000} {
		b.Run(fmt.Sprintf("resumes=%d", resumes), func(b *testing.B) {
			s := New(cache)
			samples := []metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}}
			var (
				peakHeap uint64
				before   runtime.MemStats
				after    runtime.MemStats
				failed   atomic.Int64
				firstErr atomic.Pointer[error]
			)
			runtime.GC()
			runtime.ReadMemStats(&before)
			b.ReportAllocs()
			for b.Loop() {
				// 1. Sample heap objects (live and not-yet-freed) until the
				// burst ends to measure peak heap pressure while concurrent
				// calls run.
				stop := make(chan struct{})
				var sampler sync.WaitGroup
				sampler.Go(func() {
					ticker := time.NewTicker(time.Millisecond)
					defer ticker.Stop()
					for {
						metrics.Read(samples)
						peakHeap = max(peakHeap, samples[0].Value.Uint64())
						select {
						case <-stop:
							return
						case <-ticker.C:
						}
					}
				})

				// 2. Start one goroutine per resume, the way the gRPC server
				// runs each ResumeActor, and release them together so they
				// all arrive at once.
				start := make(chan struct{})
				var resumeGroup sync.WaitGroup
				for range resumes {
					resumeGroup.Go(func() {
						<-start
						if _, err := scheduleResume(ctx, s, c); err != nil {
							failed.Add(1)
							firstErr.CompareAndSwap(nil, &err)
						}
					})
				}
				close(start)
				resumeGroup.Wait()
				close(stop)
				sampler.Wait()
			}
			runtime.ReadMemStats(&after)
			if n := failed.Load(); n > 0 {
				b.Fatalf("%d calls failed (first: %v)", n, *firstErr.Load())
			}

			b.ReportMetric(float64(after.NumGC-before.NumGC)/float64(b.N), "gc/burst")
			b.ReportMetric(float64(peakHeap)/(1<<20), "peak-heap-MiB")
		})
	}
}
