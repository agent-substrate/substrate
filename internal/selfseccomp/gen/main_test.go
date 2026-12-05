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
	"bytes"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

const (
	committedDir = ".."
	vendorDir    = "../../../vendor/golang.org/x/sys/unix"
)

// deniedSyscalls are syscalls the filter must not allow unconditionally.
// io_uring_setup and io_uring_register are allowed for runsc's pin ring, but
// io_uring_enter is not. bpf is allowed only for runsc's device filter
// commands (see bpfCommands).
var deniedSyscalls = []string{
	"add_key", "bpf", "delete_module", "finit_module", "init_module", "io_uring_enter",
	"kexec_file_load", "kexec_load", "keyctl", "open_by_handle_at", "perf_event_open",
	"request_key", "userfaultfd",
}

func TestTablesUpToDate(t *testing.T) {
	tmp := t.TempDir()
	if err := generate(tmp, vendorDir); err != nil {
		t.Fatal(err)
	}
	for _, goarch := range goarchs {
		want, err := os.ReadFile(filepath.Join(tmp, tableName(goarch)))
		if err != nil {
			t.Fatal(err)
		}
		got, err := os.ReadFile(filepath.Join(committedDir, tableName(goarch)))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, want) {
			t.Errorf("%s is out of date: run go generate ./internal/selfseccomp", tableName(goarch))
		}
	}
}

func TestAllowedNames(t *testing.T) {
	for _, goarch := range goarchs {
		t.Run(goarch, func(t *testing.T) {
			names, err := allowedNames(goarch)
			if err != nil {
				t.Fatal(err)
			}
			for _, name := range workerSyscalls {
				if !slices.Contains(names, name) {
					t.Errorf("%s is not allowed, but the worker needs it", name)
				}
			}
			for _, name := range []string{"io_uring_setup", "io_uring_register"} {
				if !slices.Contains(names, name) {
					t.Errorf("%s is not allowed, but runsc's pin ring needs it", name)
				}
			}
			for _, name := range deniedSyscalls {
				if slices.Contains(names, name) {
					t.Errorf("%s is allowed", name)
				}
			}
			for other, only := range archSyscalls {
				if other == goarch {
					continue
				}
				for _, name := range only {
					if slices.Contains(names, name) {
						t.Errorf("%s allows %s, which only %s has", goarch, name, other)
					}
				}
			}
		})
	}
}

func TestSocketRulesExcludeVsockAndAlg(t *testing.T) {
	const afAlg, afVsock = 38, 40
	for _, r := range conditionalRules()["socket"] {
		for _, family := range []uint64{afAlg, afVsock} {
			if (r.op == "opEqual" && r.value == family) || (r.op == "opLessThan" && r.value > family) {
				t.Errorf("socket rule %+v allows family %d", r, family)
			}
		}
	}
}
