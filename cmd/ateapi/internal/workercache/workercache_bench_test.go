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

// BenchmarkWorkers times the Workers() call every Schedule makes, on its own,
// so the scheduling benchmarks can be read as filter cost and this one as
// cache cost. No write happens between calls, so every call after the first
// reuses the snapshot.
func BenchmarkWorkers(b *testing.B) {
	benchmarkWorkers(b, func(*workercache.Cache) {})
}

// BenchmarkWorkersAfterWrite times Workers() when a write precedes every call,
// as when a placement updates a worker between two Schedule calls.
func BenchmarkWorkersAfterWrite(b *testing.B) {
	benchmarkWorkers(b, func(c *workercache.Cache) { c.Forget("absent") })
}

func benchmarkWorkers(b *testing.B, beforeEach func(*workercache.Cache)) {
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
				beforeEach(c)
				if _, err := c.Workers(); err != nil {
					b.Fatal(err)
				}
			}
		})
		cancel()
	}
}
