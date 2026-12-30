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
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// readCgroupValue returns the value last written to a cgroup interface file.
func readCgroupValue(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	v, _, _ := strings.Cut(string(b), "\n")
	return v
}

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

// limitLeaf writes the caps, max for those that are unset, and startup cpu.weight.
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
		for _, f := range []string{"cpu.max", "memory.high", "cpu.weight"} {
			if err := os.WriteFile(filepath.Join(dir, f), nil, 0o644); err != nil {
				t.Fatal(err)
			}
		}
		if err := limitLeaf(dir, tc.milli, tc.high); err != nil {
			t.Fatal(err)
		}
		if got := readCgroupValue(t, filepath.Join(dir, "cpu.max")); got != tc.wantCPU {
			t.Errorf("limitLeaf(%d, %d): cpu.max = %q, want %q", tc.milli, tc.high, got, tc.wantCPU)
		}
		if got := readCgroupValue(t, filepath.Join(dir, "memory.high")); got != tc.wantHigh {
			t.Errorf("limitLeaf(%d, %d): memory.high = %q, want %q", tc.milli, tc.high, got, tc.wantHigh)
		}
		if got := readCgroupValue(t, filepath.Join(dir, "cpu.weight")); got != "1000" {
			t.Errorf("limitLeaf(%d, %d): cpu.weight = %q, want %q", tc.milli, tc.high, got, "1000")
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

// Without the cpu controller there is no cpu.max or cpu.weight; the leaf still isolates.
func TestOpenActorLeafWithoutTheCPUController(t *testing.T) {
	root := t.TempDir()
	leaf, err := openActorLeaf(root, "uid-a", 500, 0)
	if err != nil {
		t.Fatalf("openActorLeaf without cpu.max: %v", err)
	}
	_ = leaf.Close()
	for _, f := range []string{"cpu.max", "cpu.weight"} {
		if _, err := os.Stat(filepath.Join(root, "uid-a", f)); !os.IsNotExist(err) {
			t.Errorf("%s was created: %v", f, err)
		}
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
	if got := readCgroupValue(t, filepath.Join(dir, "memory.high")); got != "1024" {
		t.Errorf("memory.high = %q, want %q", got, "1024")
	}
	if _, err := limitLeafGrowth(root, "uid-a", 24, 4096, 0); err != nil {
		t.Fatal(err)
	}
	if got := readCgroupValue(t, filepath.Join(dir, "memory.high")); got != "4096" {
		t.Errorf("memory.high with a ceiling = %q, want %q", got, "4096")
	}
	if _, err := limitLeafGrowth(root, "uid-a", 24, 4096, 100); err != nil {
		t.Fatal(err)
	}
	if got := readCgroupValue(t, filepath.Join(dir, "memory.high")); got != "4196" {
		t.Errorf("memory.high with a borrow = %q, want %q", got, "4196")
	}
	release()
	if got := readCgroupValue(t, filepath.Join(dir, "memory.high")); got != "max" {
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
	if got := readCgroupValue(t, filepath.Join(dir, "memory.high")); got != "2048" {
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

func TestActorLeafSetCPUWeight(t *testing.T) {
	root := t.TempDir()
	leaf, err := openActorLeaf(root, "uid-a", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer leaf.Close()

	// A regular directory stands in for cgroupfs, which provides cpu.weight itself.
	weightPath := filepath.Join(root, "uid-a", "cpu.weight")
	if err := os.WriteFile(weightPath, []byte("100"), 0o644); err != nil {
		t.Fatal(err)
	}

	// Steady (100), transition (1000), and worker max (10000) priority tiers.
	for _, tc := range []struct {
		w    int
		want string
	}{
		{TransitionCPUWeight, "1000"},
		{DefaultCPUWeight, "100"},
		{MaxCPUWeight, "10000"},
		{DefaultCPUWeight, "100"},
	} {
		if err := leaf.SetCPUWeight(tc.w); err != nil {
			t.Fatalf("SetCPUWeight(%d): %v", tc.w, err)
		}
		if got := readCgroupValue(t, weightPath); got != tc.want {
			t.Errorf("after SetCPUWeight(%d), cpu.weight = %q, want %q", tc.w, got, tc.want)
		}
	}

	// Out-of-range weights are rejected without touching the file.
	for _, bad := range []int{-1, 0, 10001} {
		if err := leaf.SetCPUWeight(bad); err == nil {
			t.Errorf("SetCPUWeight(%d) succeeded, want an error", bad)
		}
	}

	// SetActorLeafCPUWeightUnder updates the leaf by name without an open handle
	// (used on checkpoint/teardown to raise a running actor's weight).
	if err := SetActorLeafCPUWeightUnder(root, "uid-a", TransitionCPUWeight); err != nil {
		t.Fatalf("SetActorLeafCPUWeightUnder(1000): %v", err)
	}
	if got := readCgroupValue(t, weightPath); got != "1000" {
		t.Errorf("after SetActorLeafCPUWeightUnder(1000), cpu.weight = %q, want \"1000\"", got)
	}
	// Missing leaf is a no-op.
	if err := SetActorLeafCPUWeightUnder(root, "no-such-actor", TransitionCPUWeight); err != nil {
		t.Errorf("SetActorLeafCPUWeightUnder on missing leaf: %v", err)
	}
	// Unsafe name is rejected.
	if err := SetActorLeafCPUWeightUnder(root, "../escape", DefaultCPUWeight); err == nil {
		t.Error("SetActorLeafCPUWeightUnder(../escape) succeeded, want an error")
	}

	// Missing cpu.weight (no cpu controller) is a no-op.
	if err := os.Remove(weightPath); err != nil {
		t.Fatal(err)
	}
	if err := leaf.SetCPUWeight(500); err != nil {
		t.Errorf("SetCPUWeight without cpu.weight: %v", err)
	}
}

func BenchmarkActorLeafCPUWeightTransition(b *testing.B) {
	root := b.TempDir()
	leaf, err := openActorLeaf(root, "uid-bench", 0, 0)
	if err != nil {
		b.Fatal(err)
	}
	defer leaf.Close()

	weightPath := filepath.Join(root, "uid-bench", "cpu.weight")
	if err := os.WriteFile(weightPath, []byte("100"), 0o644); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if err := leaf.SetCPUWeight(TransitionCPUWeight); err != nil {
			b.Fatal(err)
		}
		if err := leaf.SetCPUWeight(DefaultCPUWeight); err != nil {
			b.Fatal(err)
		}
	}
}
