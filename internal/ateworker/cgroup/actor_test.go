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
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestCPUMax(t *testing.T) {
	for _, tc := range []struct {
		milli int64
		want  string
	}{
		{0, "max 100000"},
		{500, "50000 100000"},
		{2000, "200000 100000"},
		// Below the kernel's 1ms floor.
		{5, "1000 100000"},
	} {
		if got := cpuMax(tc.milli); got != tc.want {
			t.Errorf("cpuMax(%d) = %q, want %q", tc.milli, got, tc.want)
		}
	}
}

// limitLeaf writes the caps, and max for those that are unset.
func TestLimitLeaf(t *testing.T) {
	for _, tc := range []struct {
		milli, high       int64
		wantCPU, wantHigh string
	}{
		{milli: 500, high: 1 << 30, wantCPU: "50000 100000", wantHigh: "1073741824"},
		{milli: 0, high: 0, wantCPU: "max 100000", wantHigh: "max"},
	} {
		// A regular directory stands in for cgroupfs, which provides the files itself.
		dir := t.TempDir()
		for _, f := range []string{"cpu.max", "memory.high"} {
			if err := os.WriteFile(filepath.Join(dir, f), nil, 0o644); err != nil {
				t.Fatal(err)
			}
		}
		if err := limitLeaf(dir, tc.milli, tc.high); err != nil {
			t.Fatal(err)
		}
		if got, _ := os.ReadFile(filepath.Join(dir, "cpu.max")); string(got) != tc.wantCPU {
			t.Errorf("limitLeaf(%d, %d): cpu.max = %q, want %q", tc.milli, tc.high, got, tc.wantCPU)
		}
		if got, _ := os.ReadFile(filepath.Join(dir, "memory.high")); string(got) != tc.wantHigh {
			t.Errorf("limitLeaf(%d, %d): memory.high = %q, want %q", tc.milli, tc.high, got, tc.wantHigh)
		}
	}
}

func TestLifecycleMilliCPU(t *testing.T) {
	for _, tc := range []struct{ milli, want int64 }{
		{0, 0},
		{100, 1000},
		{250, 1000},
		{500, 2000},
		{2000, 8000},
	} {
		if got := LifecycleMilliCPU(tc.milli); got != tc.want {
			t.Errorf("LifecycleMilliCPU(%d) = %d, want %d", tc.milli, got, tc.want)
		}
	}
}

// A leaf left by an earlier incarnation is replaced, not reused.
func TestOpenActorLeafReplacesALeftoverDir(t *testing.T) {
	root := t.TempDir()
	leftover := filepath.Join(root, "uid-a")
	if err := os.Mkdir(leftover, 0o755); err != nil {
		t.Fatal(err)
	}
	// The old mtime marks the leftover: a new leaf gets the current time.
	old := time.Unix(0, 0)
	if err := os.Chtimes(leftover, old, old); err != nil {
		t.Fatal(err)
	}
	leaf, err := openActorLeaf(root, "uid-a", 500, 1<<30)
	if err != nil {
		t.Fatal(err)
	}
	_ = leaf.Close()
	info, err := os.Stat(leftover)
	if err != nil {
		t.Fatal(err)
	}
	if info.ModTime().Equal(old) {
		t.Error("openActorLeaf reused the leftover leaf")
	}
	for range 2 {
		if err := removeActorLeaf(root, "uid-a"); err != nil {
			t.Fatalf("removeActorLeaf: %v", err)
		}
	}
}

// The worker raises and lowers a running leaf's cap. Without the cpu
// controller there is no cpu.max to write.
func TestSetActorLeafCPU(t *testing.T) {
	root := t.TempDir()
	for _, uid := range []string{"uid-a", "uid-nocpu"} {
		if err := os.Mkdir(filepath.Join(root, uid), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	// A regular file stands in for cgroupfs's cpu.max.
	if err := os.WriteFile(filepath.Join(root, "uid-a", "cpu.max"), []byte("25000 100000"), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		milli int64
		want  string
	}{
		{milli: 1000, want: "100000 100000"},
		{milli: 250, want: "25000 100000"},
		{milli: 0, want: "max 100000"},
	} {
		if err := setActorLeafCPU(root, "uid-a", tc.milli); err != nil {
			t.Fatal(err)
		}
		if got, _ := os.ReadFile(filepath.Join(root, "uid-a", "cpu.max")); string(got) != tc.want {
			t.Errorf("setActorLeafCPU(%d): cpu.max = %q, want %q", tc.milli, got, tc.want)
		}
	}
	if err := setActorLeafCPU(root, "uid-nocpu", 1000); err != nil {
		t.Fatalf("without cpu.max: %v", err)
	}
	if _, err := os.Stat(filepath.Join(root, "uid-nocpu", "cpu.max")); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("without cpu.max: stat = %v, want it not created", err)
	}
}

// Without the cpu controller there is no cpu.max; the leaf still isolates.
func TestOpenActorLeafWithoutTheCPUController(t *testing.T) {
	root := t.TempDir()
	leaf, err := openActorLeaf(root, "uid-a", 500, 0)
	if err != nil {
		t.Fatalf("openActorLeaf without cpu.max: %v", err)
	}
	_ = leaf.Close()
	if _, err := os.Stat(filepath.Join(root, "uid-a", "cpu.max")); !os.IsNotExist(err) {
		t.Errorf("cpu.max was created: %v", err)
	}
}

func TestActorLeafRejectsUnsafeNames(t *testing.T) {
	for _, name := range []string{"", ".", "..", "a/b", "../escape", workerLeaf, "nul\x00"} {
		if _, err := openActorLeaf(t.TempDir(), name, 0, 0); err == nil {
			t.Errorf("openActorLeaf(%q) succeeded, want an error", name)
		}
	}
}

func TestLimitLeafGrowth(t *testing.T) {
	root := t.TempDir()
	// A regular directory stands in for cgroupfs, which provides both files itself.
	dir := filepath.Join(root, "uid-a")
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "memory.current"), []byte("1000\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "memory.high"), []byte("max\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	release, err := limitLeafGrowth(root, "uid-a", 24, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(filepath.Join(dir, "memory.high")); string(got) != "1024" {
		t.Errorf("memory.high = %q, want %q", got, "1024")
	}
	if _, err := limitLeafGrowth(root, "uid-a", 24, 4096, 0); err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(filepath.Join(dir, "memory.high")); string(got) != "4096" {
		t.Errorf("memory.high with a ceiling = %q, want %q", got, "4096")
	}
	if _, err := limitLeafGrowth(root, "uid-a", 24, 4096, 100); err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(filepath.Join(dir, "memory.high")); string(got) != "4196" {
		t.Errorf("memory.high with a borrow = %q, want %q", got, "4196")
	}
	release()
	if got, _ := os.ReadFile(filepath.Join(dir, "memory.high")); string(got) != "max" {
		t.Errorf("memory.high after release = %q, want %q", got, "max")
	}
	// Releasing after the leaf is gone is a no-op.
	if err := os.RemoveAll(dir); err != nil {
		t.Fatal(err)
	}
	release()
}

// A leaf that already has a memory.high gets it back on release.
func TestLimitLeafGrowthRestoresMemoryHigh(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "uid-a")
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	for name, v := range map[string]string{"memory.current": "1000\n", "memory.high": "2048\n"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(v), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	release, err := limitLeafGrowth(root, "uid-a", 24, 4096, 0)
	if err != nil {
		t.Fatal(err)
	}
	release()
	if got, _ := os.ReadFile(filepath.Join(dir, "memory.high")); string(got) != "2048" {
		t.Errorf("memory.high after release = %q, want %q", got, "2048")
	}
}

// Without the memory controller there is no memory.high to write.
func TestLimitLeafGrowthWithoutTheMemoryController(t *testing.T) {
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, "uid-a"), 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := limitLeafGrowth(root, "uid-a", 24, 0, 0); err == nil {
		t.Error("limitLeafGrowth succeeded without memory.current")
	}
}

func TestPodMemory(t *testing.T) {
	root := t.TempDir()
	for name, content := range map[string]string{
		"memory.max": "4294967296\n",
		// memory.stat trails memory.current, so podMemory reads it alone
		"memory.current": "4294967296\n",
		// 512MiB of file cache, 64MiB of it dirty or under writeback
		"memory.stat": "anon 1073741824\nfile 805306368\nkernel 16777216\nsock 0\nshmem 268435456\nactive_file 268435456\ninactive_file 268435456\nfile_dirty 33554432\nfile_writeback 33554432\n",
	} {
		if err := os.WriteFile(filepath.Join(root, name), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	limit, unreclaimable, err := podMemory(root)
	if want := int64(1<<30 + 256<<20 + 16<<20 + 64<<20); err != nil || limit != 4<<30 || unreclaimable != want {
		t.Errorf("podMemory() = %d, %d, %v, want %d, %d", limit, unreclaimable, err, int64(4<<30), want)
	}
	if err := os.WriteFile(filepath.Join(root, "memory.max"), []byte("max\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(root, "memory.stat")); err != nil {
		t.Fatal(err)
	}
	if limit, unreclaimable, err := podMemory(root); err != nil || limit != 0 || unreclaimable != 0 {
		t.Errorf("podMemory() without a limit = %d, %d, %v, want 0, 0 without reading memory.stat", limit, unreclaimable, err)
	}
}
