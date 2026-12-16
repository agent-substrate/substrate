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

package atomicfile

import (
	"os"
	"path/filepath"
	"testing"
)

func TestWrite(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "state.json")

	// One shared write over an existing file; each subtest checks one
	// postcondition.
	if err := os.WriteFile(target, []byte("old"), 0o600); err != nil {
		t.Fatalf("seeding target: %v", err)
	}
	if err := Write(openRoot(t, dir), "state.json", []byte("new"), 0o644); err != nil {
		t.Fatalf("Write: %v", err)
	}

	t.Run("replaces content", func(t *testing.T) {
		got, err := os.ReadFile(target)
		if err != nil {
			t.Fatalf("reading target: %v", err)
		}
		if string(got) != "new" {
			t.Errorf("content = %q, want %q", got, "new")
		}
	})

	t.Run("sets permissions", func(t *testing.T) {
		info, err := os.Stat(target)
		if err != nil {
			t.Fatalf("stat target: %v", err)
		}
		if perm := info.Mode().Perm(); perm != 0o644 {
			t.Errorf("perm = %o, want 644", perm)
		}
	})

	t.Run("leaves no temp files", func(t *testing.T) {
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatalf("reading dir: %v", err)
		}
		if len(entries) != 1 {
			names := make([]string, 0, len(entries))
			for _, e := range entries {
				names = append(names, e.Name())
			}
			t.Errorf("files in the target's directory = %v, want only the target", names)
		}
	})
}

// TestWriteSync covers the durable variant: same contract as Write, the
// file holds exactly the data afterwards and no temp file is left.
func TestWriteSync(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "runtime.json")
	root := openRoot(t, dir)
	if err := WriteSync(root, "runtime.json", []byte("v1"), 0o600); err != nil {
		t.Fatalf("WriteSync: %v", err)
	}
	if err := WriteSync(root, "runtime.json", []byte("v2"), 0o600); err != nil {
		t.Fatalf("WriteSync over an existing file: %v", err)
	}
	got, err := os.ReadFile(path)
	if err != nil || string(got) != "v2" {
		t.Fatalf("ReadFile = %q, %v; want v2", got, err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		t.Errorf("dir holds %d entries after WriteSync, want only the file", len(entries))
	}
}

// TestWriteDoesNotFollowSymlinks checks that Write replaces a symlink at the
// target and refuses a name with a directory in it, even one that stays in
// root, instead of writing where a symlink points.
func TestWriteDoesNotFollowSymlinks(t *testing.T) {
	dir := t.TempDir()
	outside := t.TempDir()
	outsideFile := filepath.Join(outside, "state.json")
	if err := os.WriteFile(outsideFile, []byte("outside"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outsideFile, filepath.Join(dir, "state.json")); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(dir, "other"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("other", filepath.Join(dir, "sub")); err != nil {
		t.Fatal(err)
	}
	root := openRoot(t, dir)

	if err := Write(root, "state.json", []byte("new"), 0o600); err != nil {
		t.Fatalf("Write over a symlink: %v", err)
	}
	if got, err := os.ReadFile(filepath.Join(dir, "state.json")); err != nil || string(got) != "new" {
		t.Errorf("target = (%q, %v), want (%q, nil)", got, err, "new")
	}
	if err := Write(root, "sub/state.json", []byte("new"), 0o600); err == nil {
		t.Errorf("Write through a symlinked directory succeeded, want an error")
	}
	if err := Write(root, ".", []byte("new"), 0o600); err == nil {
		t.Errorf("Write(.) succeeded, want an error")
	}
	if entries, err := os.ReadDir(filepath.Join(dir, "other")); err != nil || len(entries) != 0 {
		t.Errorf("directory the in-root symlink points to holds %v (err %v), want nothing", entries, err)
	}
	if got, err := os.ReadFile(outsideFile); err != nil || string(got) != "outside" {
		t.Errorf("file the symlinks point to = (%q, %v), want it unchanged", got, err)
	}
	if entries, err := os.ReadDir(outside); err != nil || len(entries) != 1 {
		t.Errorf("directory the symlink points to holds %v (err %v), want only its file", entries, err)
	}
}

// openRoot opens dir as a Root that is closed when t ends.
func openRoot(t *testing.T, dir string) *os.Root {
	t.Helper()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { root.Close() })
	return root
}
