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

package workercache_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/workercache"
)

// BenchmarkWorkers times the copy Workers() hands to every Schedule call, on
// its own, so the scheduling benchmarks can be read as filter cost and this
// one as cache cost.
func BenchmarkWorkers(b *testing.B) {
	for _, n := range []int{100, 1000, 10000} {
		workers := make([]*ateapi.Worker, 0, n)
		for i := range n {
			workers = append(workers, makeWorker("ns", fmt.Sprintf("w-%d", i), 1))
		}
		c := workercache.New(newFakeStore(workers...), time.Hour)
		ctx, cancel := context.WithCancel(context.Background())
		if err := c.Start(ctx); err != nil {
			cancel()
			b.Fatal(err)
		}
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, err := c.Workers(); err != nil {
					b.Fatal(err)
				}
			}
		})
		cancel()
	}
}

// BenchmarkWorkersMatching times indexed reads (pinned node and narrow label
// bucket) against fleets of increasing size.
func BenchmarkWorkersMatching(b *testing.B) {
	for _, n := range []int{1000, 10000, 60000} {
		workers := make([]*ateapi.Worker, 0, n)
		for i := range n {
			w := makeWorker("ns", fmt.Sprintf("w-%d", i), 1)
			w.NodeName = fmt.Sprintf("node-%d", i/4)
			w.Labels = map[string]string{
				"pool":   "p0",
				"domain": fmt.Sprintf("d-%d", i/16),
			}
			workers = append(workers, w)
		}
		c := workercache.New(newFakeStore(workers...), time.Hour)
		ctx, cancel := context.WithCancel(context.Background())
		if err := c.Start(ctx); err != nil {
			cancel()
			b.Fatal(err)
		}
		targetNode := []string{fmt.Sprintf("node-%d", (n/2)/4)}
		poolAndDomain := [][2]string{{"pool", "p0"}, {"domain", fmt.Sprintf("d-%d", (n/2)/16)}}
		b.Run(fmt.Sprintf("pinned-node/n=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				ws, err := c.WorkersMatching(targetNode, [][2]string{{"pool", "p0"}})
				if err != nil || len(ws) != 4 {
					b.Fatalf("WorkersMatching() = (%d, %v), want (4, nil)", len(ws), err)
				}
			}
		})
		b.Run(fmt.Sprintf("narrow-label/n=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				ws, err := c.WorkersMatching(nil, poolAndDomain)
				if err != nil || len(ws) != 16 {
					b.Fatalf("WorkersMatching() = (%d, %v), want (16, nil)", len(ws), err)
				}
			}
		})
		cancel()
	}
}

// BenchmarkForEachMatching times lock-free zero-copy visitor reads across
// pinned node and narrow label buckets at production fleet sizes.
func BenchmarkForEachMatching(b *testing.B) {
	for _, n := range []int{1000, 10000, 60000} {
		workers := make([]*ateapi.Worker, 0, n)
		for i := range n {
			w := makeWorker("ns", fmt.Sprintf("w-%d", i), 1)
			w.NodeName = fmt.Sprintf("node-%d", i/4)
			w.Labels = map[string]string{
				"pool":   "p0",
				"domain": fmt.Sprintf("d-%d", i/16),
			}
			workers = append(workers, w)
		}
		c := workercache.New(newFakeStore(workers...), time.Hour)
		ctx, cancel := context.WithCancel(context.Background())
		if err := c.Start(ctx); err != nil {
			cancel()
			b.Fatal(err)
		}
		targetNode := []string{fmt.Sprintf("node-%d", (n/2)/4)}
		poolFilter := [][2]string{{"pool", "p0"}}
		poolAndDomain := [][2]string{{"pool", "p0"}, {"domain", fmt.Sprintf("d-%d", (n/2)/16)}}
		b.Run(fmt.Sprintf("pinned-node/n=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				count := 0
				err := c.ForEachMatching(targetNode, poolFilter, func(*ateapi.Worker) bool {
					count++
					return true
				})
				if err != nil || count != 4 {
					b.Fatalf("ForEachMatching() = (%d, %v), want (4, nil)", count, err)
				}
			}
		})
		b.Run(fmt.Sprintf("narrow-label/n=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				count := 0
				err := c.ForEachMatching(nil, poolAndDomain, func(*ateapi.Worker) bool {
					count++
					return true
				})
				if err != nil || count != 16 {
					b.Fatalf("ForEachMatching() = (%d, %v), want (16, nil)", count, err)
				}
			}
		})
		cancel()
	}
}
