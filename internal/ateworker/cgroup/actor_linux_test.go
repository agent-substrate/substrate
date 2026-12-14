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

package cgroup

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"go.ate.dev/substrate/internal/roottest"
)

// A process started with the leaf's SysProcAttr is born inside the leaf.
func TestActorLeafStartsProcessesInside(t *testing.T) {
	roottest.Require(t, "creates cgroups")
	root := ownCgroup(t)
	self := "/" + strings.TrimPrefix(root, Root)

	leaf, err := openActorLeaf(root, "cgroup-test", 500, 20, 0)
	if err != nil {
		t.Skipf("cannot create a cgroup here: %v", err)
	}
	cmd := exec.Command("sleep", "30")
	cmd.SysProcAttr = leaf.SysProcAttr()
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	_ = leaf.Close()
	got, err := os.ReadFile(filepath.Join("/proc", strconv.Itoa(cmd.Process.Pid), "cgroup"))
	_ = cmd.Process.Kill()
	_ = cmd.Wait()
	if err != nil {
		t.Fatal(err)
	}
	if want := "0::" + filepath.Join(self, "cgroup-test"); !strings.Contains(string(got), want) {
		t.Errorf("process cgroup = %q, want %q", got, want)
	}
	if err := removeActorLeaf(root, "cgroup-test"); err != nil {
		t.Errorf("removing the leaf after its process exited: %v", err)
	}
}

// Killing the leaf takes down everything in it, and leaves it removable.
func TestKillActorLeaf(t *testing.T) {
	roottest.Require(t, "creates cgroups")
	root := ownCgroup(t)
	leaf, err := openActorLeaf(root, "cgroup-kill-test", 0, 0, 0)
	if err != nil {
		t.Skipf("cannot create a cgroup here: %v", err)
	}
	// A parent that forks a child, as virtiofsd does.
	cmd := exec.Command("sh", "-c", "sleep 30 & wait")
	cmd.SysProcAttr = leaf.SysProcAttr()
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	_ = leaf.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := KillLeafUnder(ctx, root, "cgroup-kill-test"); err != nil {
		t.Fatalf("KillLeafUnder: %v", err)
	}
	_ = cmd.Wait()
	if err := removeActorLeaf(root, "cgroup-kill-test"); err != nil {
		t.Errorf("removing the killed leaf: %v", err)
	}
	// Already gone: nothing to kill.
	if err := KillLeafUnder(ctx, root, "cgroup-kill-test"); err != nil {
		t.Errorf("KillLeafUnder on a removed leaf: %v", err)
	}
}

// A leftover leaf is replaced, so a process started in it survives even if the
// leftover was killed. A leftover with processes in it is an error.
func TestOpenActorLeafReplacesALeftover(t *testing.T) {
	roottest.Require(t, "creates cgroups")
	root := ownCgroup(t)
	for _, tc := range []struct {
		name string
		// leave prepares the leftover leaf and returns a func that stops
		// anything it started.
		leave   func(t *testing.T, name string, leaf *ActorLeaf) func()
		wantErr bool
	}{{
		name: "killed",
		leave: func(t *testing.T, name string, _ *ActorLeaf) func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := KillLeafUnder(ctx, root, name); err != nil {
				t.Fatalf("KillLeafUnder: %v", err)
			}
			return func() {}
		},
	}, {
		name: "busy",
		leave: func(t *testing.T, _ string, leaf *ActorLeaf) func() {
			cmd := exec.Command("sleep", "30")
			cmd.SysProcAttr = leaf.SysProcAttr()
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			return func() {
				_ = cmd.Process.Kill()
				_ = cmd.Wait()
			}
		},
		wantErr: true,
	}} {
		t.Run(tc.name, func(t *testing.T) {
			// A leaf per subtest, so one left busy cannot skip the next.
			name := "cgroup-leftover-" + tc.name
			leaf, err := openActorLeaf(root, name, 0, 0, 0)
			if err != nil {
				t.Skipf("cannot create a cgroup here: %v", err)
			}
			stop := tc.leave(t, name, leaf)
			_ = leaf.Close()
			t.Cleanup(func() {
				stop()
				_ = removeActorLeaf(root, name)
			})

			leaf, err = openActorLeaf(root, name, 0, 0, 0)
			if tc.wantErr {
				if err == nil {
					_ = leaf.Close()
					t.Fatal("openActorLeaf over a leaf with a process in it succeeded, want an error")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			next := exec.Command("true")
			next.SysProcAttr = leaf.SysProcAttr()
			err = next.Run()
			_ = leaf.Close()
			if err != nil {
				t.Errorf("process started in the replaced leaf: %v", err)
			}
		})
	}
}

// ownCgroup is the test process's own cgroup, under which it may create leaves.
func ownCgroup(t *testing.T) string {
	t.Helper()
	p, err := cgroupPath("/proc/self/cgroup")
	if err != nil {
		t.Skip(err)
	}
	return filepath.Join(Root, p)
}
