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

package safefs

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/sys/unix"
)

func TestReadRegularFile(t *testing.T) {
	dir := t.TempDir()
	outside := filepath.Join(t.TempDir(), "outside")
	for path, content := range map[string]string{
		filepath.Join(dir, "ok"):    "hello",
		filepath.Join(dir, "exact"): strings.Repeat("a", 16),
		filepath.Join(dir, "big"):   strings.Repeat("a", 17),
		outside:                     "secret",
	} {
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink("ok", filepath.Join(dir, "link")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(dir, "link-outside")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("nonexistent", filepath.Join(dir, "dangling")); err != nil {
		t.Fatal(err)
	}
	if err := unix.Mkfifo(filepath.Join(dir, "fifo"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(dir, "dir"), 0o700); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()

	if b, err := ReadRegularFile(root, "ok", 16); err != nil || string(b) != "hello" {
		t.Errorf("ReadRegularFile(ok) = (%q, %v), want (%q, nil)", b, err, "hello")
	}
	if b, err := ReadRegularFile(root, "exact", 16); err != nil || string(b) != strings.Repeat("a", 16) {
		t.Errorf("ReadRegularFile(exact) = (%q, %v), want (%q, nil)", b, err, strings.Repeat("a", 16))
	}
	if _, err := ReadRegularFile(root, "missing", 16); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("ReadRegularFile(missing) = %v, want fs.ErrNotExist", err)
	}
	if _, err := ReadRegularFile(root, "dangling", 16); err == nil || errors.Is(err, fs.ErrNotExist) {
		t.Errorf("ReadRegularFile(dangling) = %v, want a non-ErrNotExist error", err)
	}
	for _, name := range []string{"big", "link", "link-outside", "fifo", "dir"} {
		if b, err := ReadRegularFile(root, name, 16); err == nil || !errors.Is(err, ErrRefused) {
			t.Errorf("ReadRegularFile(%s) = (%q, %v), want an ErrRefused error", name, b, err)
		}
	}
	for _, name := range []string{"nested", "dir"} {
		if err := os.WriteFile(filepath.Join(dir, "dir", name), []byte("hi"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	// name must be one path element, so a file in a subdirectory is refused
	// even when every directory on the way is real.
	for _, name := range []string{"dir/nested", "dir/", "", ".", "..", "/ok"} {
		if b, err := ReadRegularFile(root, name, 16); err == nil {
			t.Errorf("ReadRegularFile(%q) = %q, want an error", name, b)
		}
	}
}

func TestOpenDir(t *testing.T) {
	dir := t.TempDir()
	outside := t.TempDir()
	for _, d := range []string{"a/b", "other"} {
		if err := os.MkdirAll(filepath.Join(dir, d), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(dir, "file"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := unix.Mkfifo(filepath.Join(dir, "fifo"), 0o600); err != nil {
		t.Fatal(err)
	}
	for link, target := range map[string]string{
		"link-inside":  "other",
		"link-outside": outside,
	} {
		if err := os.Symlink(target, filepath.Join(dir, link)); err != nil {
			t.Fatal(err)
		}
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()

	for _, tc := range []struct {
		name    string
		wantErr bool
	}{
		{name: "a"},
		{name: "link-inside", wantErr: true},
		{name: "link-outside", wantErr: true},
		{name: "file", wantErr: true},
		{name: "fifo", wantErr: true},
		{name: "missing", wantErr: true},
		// name must be one path element.
		{name: ".", wantErr: true},
		{name: "..", wantErr: true},
		{name: "", wantErr: true},
		{name: "a/b", wantErr: true},
		{name: "a/", wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := OpenDir(root, tc.name)
			if tc.wantErr {
				if err == nil {
					got.Close()
					t.Fatalf("OpenDir(%q) = %s, want an error", tc.name, got.Name())
				}
				return
			}
			if err != nil {
				t.Fatalf("OpenDir(%q) = %v", tc.name, err)
			}
			defer got.Close()
			want, err := os.Stat(filepath.Join(dir, tc.name))
			if err != nil {
				t.Fatal(err)
			}
			if fi, err := got.Stat("."); err != nil || !os.SameFile(fi, want) {
				t.Errorf("OpenDir(%q) opened a different directory (stat err %v)", tc.name, err)
			}
		})
	}
	if _, err := OpenDir(root, "missing"); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("OpenDir(missing) = %v, want fs.ErrNotExist", err)
	}
	if _, err := OpenDir(root, "fifo"); !errors.Is(err, ErrRefused) {
		t.Errorf("OpenDir(fifo) = %v, want ErrRefused", err)
	}
	// Verify the trailing "/." traversal openChildDir relies on fails
	// immediately with ENOTDIR on a FIFO instead of blocking for a writer.
	if got, err := root.OpenRoot("fifo/."); !errors.Is(err, unix.ENOTDIR) {
		if got != nil {
			got.Close()
		}
		t.Errorf("OpenRoot(fifo/.) = %v, want ENOTDIR", err)
	}
}

// TestReplacedErr checks the error for opening an entry after its Lstat. An
// entry swapped for a symlink that escapes the root or loops is refused, a
// removed entry stays fs.ErrNotExist, and an error on the same entry, such as
// EIO, is returned as is so callers do not remove a valid entry.
func TestReplacedErr(t *testing.T) {
	dir := t.TempDir()
	outside := t.TempDir()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	swapForSymlink := func(target string) func(string) error {
		return func(path string) error {
			if err := os.Remove(path); err != nil {
				return err
			}
			return os.Symlink(target, path)
		}
	}

	for _, tc := range []struct {
		name string
		// replace changes the entry after its Lstat. When nil, the entry
		// stays and openErr stands in for the open's error.
		replace     func(path string) error
		openErr     error
		wantRefused bool
		wantIs      error
	}{
		{name: "escape", replace: swapForSymlink(outside), wantRefused: true},
		{name: "loop", replace: swapForSymlink("loop"), wantRefused: true},
		{name: "removed", replace: os.Remove, wantIs: fs.ErrNotExist},
		{name: "same", openErr: &fs.PathError{Op: "openat", Path: "same/.", Err: unix.EIO}, wantIs: unix.EIO},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(dir, tc.name)
			if err := os.Mkdir(path, 0o700); err != nil {
				t.Fatal(err)
			}
			lfi, err := root.Lstat(tc.name)
			if err != nil {
				t.Fatal(err)
			}
			openErr := tc.openErr
			if tc.replace != nil {
				if err := tc.replace(path); err != nil {
					t.Fatal(err)
				}
				got, err := root.OpenRoot(tc.name + "/.")
				if err == nil {
					got.Close()
					t.Fatalf("OpenRoot(%s/.) succeeded, want an error", tc.name)
				}
				openErr = err
			}
			err = replacedErr(root, tc.name, lfi, openErr)
			if errors.Is(err, ErrRefused) != tc.wantRefused {
				t.Errorf("replacedErr(%s) = %v, want ErrRefused %t", tc.name, err, tc.wantRefused)
			}
			if tc.wantIs != nil && !errors.Is(err, tc.wantIs) {
				t.Errorf("replacedErr(%s) = %v, want %v", tc.name, err, tc.wantIs)
			}
		})
	}
}

func TestOpenPath(t *testing.T) {
	dir := t.TempDir()
	outside := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "a", "b"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(dir, "link")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("b", filepath.Join(dir, "a", "b-link")); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		dir     string
		elems   []string
		wantErr bool
	}{
		{dir: filepath.Join(dir, "a"), elems: []string{"b"}},
		{dir: filepath.Join(dir, "a") + "/"},
		{dir: filepath.Join(dir, "link"), wantErr: true},
		{dir: filepath.Join(dir, "a"), elems: []string{"b-link"}, wantErr: true},
		{dir: filepath.Join(dir, "a"), elems: []string{"..", "link"}, wantErr: true},
		{dir: filepath.Join(dir, "a"), elems: []string{"."}, wantErr: true},
		{dir: filepath.Join(dir, "a"), elems: []string{""}, wantErr: true},
		{dir: filepath.Join(dir, "a"), elems: []string{"/b"}, wantErr: true},
		{dir: filepath.Join(dir, "a"), elems: []string{"b/"}, wantErr: true},
		{dir: filepath.Join(dir, "a"), elems: []string{"b/c"}, wantErr: true},
	} {
		got, err := OpenPath(tc.dir, tc.elems...)
		if (err != nil) != tc.wantErr {
			t.Errorf("OpenPath(%q, %q) error = %v, want error %t", tc.dir, tc.elems, err, tc.wantErr)
		}
		if err == nil {
			got.Close()
		}
	}
	got, err := CreatePath(filepath.Join(dir, "a"), 0o700, "c", "d")
	if err != nil {
		t.Fatalf("CreatePath = %v", err)
	}
	got.Close()
	if fi, err := os.Lstat(filepath.Join(dir, "a", "c", "d")); err != nil || !fi.IsDir() {
		t.Errorf("a/c/d after CreatePath: (%v, %v), want a directory", fi, err)
	}
}

func TestRemovePath(t *testing.T) {
	dir := t.TempDir()
	outside := t.TempDir()
	if err := os.WriteFile(filepath.Join(outside, "keep"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "link")
	if err := os.Symlink(outside, link); err != nil {
		t.Fatal(err)
	}
	if err := RemovePath(link + "/"); err != nil {
		t.Fatalf("RemovePath = %v", err)
	}
	if _, err := os.Lstat(link); !os.IsNotExist(err) {
		t.Errorf("link after RemovePath: Lstat = %v, want it gone", err)
	}
	if _, err := os.Stat(filepath.Join(outside, "keep")); err != nil {
		t.Errorf("file under the link's target: %v, want it kept", err)
	}
	// RemovePath is for entries that are not directories, so a directory
	// with content stays.
	full := filepath.Join(dir, "full")
	if err := os.MkdirAll(filepath.Join(full, "keep"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := RemovePath(full); err == nil {
		t.Error("RemovePath of a directory with content succeeded, want an error")
	}
	if _, err := os.Stat(filepath.Join(full, "keep")); err != nil {
		t.Errorf("directory content after RemovePath: %v, want it kept", err)
	}
}
