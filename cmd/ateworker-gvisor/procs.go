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
	"runtime"

	"go.ate.dev/substrate/internal/ateworker/pid1"
)

// actorsPerProc is how many hosted actors it takes for the worker to add 1
// proc.
const actorsPerProc = 2

// procStep is the multiple that the added procs are rounded up to.
// Changing GOMAXPROCS causes a stop-the-world in the Go runtime,
// so it must change sparingly.
const procStep = 8

// procScaler grows GOMAXPROCS with the number of running actors on a host.
// This ensures that idle workers don't have many idle threads.
type procScaler struct {
	// base is GOMAXPROCS with zero actors running.
	base int
	// limit is GOMAXPROCS as the Go runtime would have set it by default.
	limit int
}

// newProcScaler returns a procScaler, or nil if GOMAXPROCS isn't capped.
func newProcScaler() *procScaler {
	base, limit := runtime.GOMAXPROCS(0), pid1.HostProcs()
	if limit <= base {
		return nil
	}
	return &procScaler{base: base, limit: limit}
}

// procs returns GOMAXPROCS for a worker that hosts currentActors.
func (p *procScaler) procs(currentActors int) int {
	added := (currentActors/actorsPerProc + procStep - 1) / procStep * procStep
	return min(p.limit, p.base+added)
}

// resize sets GOMAXPROCS for the given number of running actors.
// This causes a stop-the-world if GOMAXPROCS's value does change.
func (p *procScaler) resize(currentActors int) {
	if p == nil {
		return
	}
	runtime.GOMAXPROCS(p.procs(currentActors))
}
