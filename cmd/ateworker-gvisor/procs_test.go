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
	"fmt"
	"runtime"
	"testing"

	"go.ate.dev/substrate/internal/resources"
)

func TestProcScalerProcs(t *testing.T) {
	p := &procScaler{base: 16, limit: 192}
	tests := []struct {
		name   string
		actors int
		want   int
	}{
		{name: "no actor", actors: 0, want: 16},
		{name: "fewer actors than one proc takes", actors: actorsPerProc - 1, want: 16},
		{name: "one more proc is rounded up to a step", actors: actorsPerProc, want: 16 + procStep},
		{name: "a full step", actors: actorsPerProc * procStep, want: 16 + procStep},
		{name: "one proc past a step", actors: actorsPerProc * (procStep + 1), want: 16 + 2*procStep},
		{name: "more actors than the host has procs for", actors: 1000, want: 192},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := p.procs(tc.actors); got != tc.want {
				t.Errorf("procs(%d) = %d, want %d", tc.actors, got, tc.want)
			}
		})
	}
}

func TestHostingAnActorResizesProcs(t *testing.T) {
	old := runtime.GOMAXPROCS(1)
	t.Cleanup(func() { runtime.GOMAXPROCS(old) })
	s := &AteWorkerService{
		actors:    map[string]*hostedActor{},
		maxActors: actorsPerProc,
		procs:     &procScaler{base: 1, limit: 1 + procStep},
	}

	for i := range actorsPerProc {
		if got := runtime.GOMAXPROCS(0); got != 1 {
			t.Errorf("GOMAXPROCS with %d actors hosted = %d, want 1", i, got)
		}
		if _, _, err := s.admitActor(resources.ActorAttribution{UID: fmt.Sprintf("actor-%d", i)}, "", 0, nil); err != nil {
			t.Fatal(err)
		}
	}
	if got, want := runtime.GOMAXPROCS(0), 1+procStep; got != want {
		t.Errorf("GOMAXPROCS with %d actors hosted = %d, want %d", actorsPerProc, got, want)
	}
	if err := s.unhostActor(context.Background(), "actor-0"); err != nil {
		t.Fatal(err)
	}
	if got := runtime.GOMAXPROCS(0); got != 1 {
		t.Errorf("GOMAXPROCS with %d actors hosted = %d, want 1", actorsPerProc-1, got)
	}
}
