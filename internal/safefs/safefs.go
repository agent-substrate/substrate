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

// Package safefs opens directories and reads files in directories that a less
// trusted process can write.
package safefs

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"golang.org/x/sys/unix"
)

// ErrRefused is wrapped by the errors for a symlink or other wrong file type,
// an entry replaced while it was opened, and a file over its size limit.
var ErrRefused = errors.New("refused")

// OpenDir opens the directory name under root as a Root. Every component of
// name must be a directory and not a symlink, so the result is the directory
// at that path and not one a symlink points to.
func OpenDir(root *os.Root, name string) (*os.Root, error) {
	return openDir(root, name, false, 0)
}

// OpenPath opens dir, or elems below it, as OpenDir does, through a Root at
// dir's parent. Only that parent is resolved by path, so it must be a
// directory the less trusted process cannot replace, such as a mount point.
func OpenPath(dir string, elems ...string) (*os.Root, error) {
	return openPath(dir, elems, false, 0)
}

// CreatePath is OpenPath, creating each missing component with perm. It checks
// each component before it creates anything below it.
func CreatePath(dir string, perm os.FileMode, elems ...string) (*os.Root, error) {
	return openPath(dir, elems, true, perm)
}

// RemovePath removes dir and everything under it through a Root at dir's
// parent, so a symlink at dir is removed, not followed.
func RemovePath(dir string) error {
	dir = filepath.Clean(dir)
	parent, err := os.OpenRoot(filepath.Dir(dir))
	if err != nil {
		return err
	}
	defer parent.Close()
	return parent.RemoveAll(filepath.Base(dir))
}

func openPath(dir string, elems []string, create bool, perm os.FileMode) (*os.Root, error) {
	dir = filepath.Clean(dir)
	for _, elem := range elems {
		if !IsPathElement(elem) {
			return nil, fmt.Errorf("%q is not one local path element", elem)
		}
	}
	parent, err := os.OpenRoot(filepath.Dir(dir))
	if err != nil {
		return nil, err
	}
	defer parent.Close()
	name := strings.Join(append([]string{filepath.Base(dir)}, elems...), string(filepath.Separator))
	return openDir(parent, name, create, perm)
}

func openDir(root *os.Root, name string, create bool, perm os.FileMode) (*os.Root, error) {
	if err := checkName(name); err != nil {
		return nil, err
	}
	name = filepath.Clean(name)
	if name == "." {
		return root.OpenRoot(".")
	}
	dir := root
	for _, elem := range strings.Split(name, string(filepath.Separator)) {
		if create {
			// Mkdir does not follow a symlink at elem; openChildDir refuses it.
			if err := dir.Mkdir(elem, perm); err != nil && !errors.Is(err, fs.ErrExist) {
				if dir != root {
					dir.Close()
				}
				return nil, err
			}
		}
		next, err := openChildDir(dir, elem)
		if dir != root {
			dir.Close()
		}
		if err != nil {
			return nil, err
		}
		dir = next
	}
	return dir, nil
}

// IsPathElement reports whether name is one path element: not empty, ".",
// or "..", and without a separator.
func IsPathElement(name string) bool {
	return name != "." && name == filepath.Base(name) && filepath.IsLocal(name)
}

// checkName fails unless name is a local path without a .. element or a
// trailing separator, so splitting it into elements cannot skip one.
func checkName(name string) error {
	if !filepath.IsLocal(name) || strings.HasSuffix(name, string(filepath.Separator)) ||
		slices.Contains(strings.Split(name, string(filepath.Separator)), "..") {
		return fmt.Errorf("%q is not a local path without .. elements and a trailing separator", name)
	}
	return nil
}

func openChildDir(root *os.Root, name string) (*os.Root, error) {
	lfi, err := root.Lstat(name)
	if err != nil {
		return nil, err
	}
	if !lfi.IsDir() {
		return nil, fmt.Errorf("%w: %s is not a directory (%v)", ErrRefused, name, lfi.Mode().Type())
	}
	// Open name+"/." so os.Root traverses name with O_DIRECTORY: if name was
	// replaced with a FIFO since the Lstat, openat fails with ENOTDIR instead
	// of blocking for a writer. Root.OpenRoot still follows a symlink that
	// stays in root, so check that name was not replaced since the Lstat.
	dir, err := root.OpenRoot(name + "/.")
	if err != nil {
		return nil, replacedErr(name, err)
	}
	fi, err := dir.Stat(".")
	if err != nil {
		dir.Close()
		return nil, err
	}
	if !os.SameFile(lfi, fi) {
		dir.Close()
		return nil, fmt.Errorf("%w: %s was replaced while it was opened", ErrRefused, name)
	}
	return dir, nil
}

// replacedErr returns the error for opening name after its Lstat showed the
// expected type. ENOENT means name was removed since. Any other error means it
// was replaced, for example with a symlink that escapes root or loops, which
// os.Root reports with errors of its own.
func replacedErr(name string, err error) error {
	if errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return fmt.Errorf("%w: %s was replaced while it was opened: %w", ErrRefused, name, err)
}

// ReadRegularFile reads name under root if it is a regular file of at most
// maxBytes. The directories in name are opened as OpenDir does. A symlink,
// FIFO, socket, device or directory there is an error, as is a larger file.
func ReadRegularFile(root *os.Root, name string, maxBytes int64) ([]byte, error) {
	if err := checkName(name); err != nil {
		return nil, err
	}
	if dirName := filepath.Dir(name); dirName != "." {
		dir, err := OpenDir(root, dirName)
		if err != nil {
			return nil, err
		}
		defer dir.Close()
		root, name = dir, filepath.Base(name)
	}
	lfi, err := root.Lstat(name)
	if err != nil {
		return nil, err
	}
	if !lfi.Mode().IsRegular() {
		return nil, fmt.Errorf("%w: %s is not a regular file (%v)", ErrRefused, name, lfi.Mode().Type())
	}
	// name may have been replaced since the Lstat. O_NONBLOCK keeps a FIFO
	// from blocking the open; the mode and SameFile check rejects anything
	// else, including a symlink target (which Root.OpenFile follows) and a
	// reused inode.
	f, err := root.OpenFile(name, os.O_RDONLY|unix.O_NONBLOCK, 0)
	if err != nil {
		return nil, replacedErr(name, err)
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !fi.Mode().IsRegular() || !os.SameFile(lfi, fi) {
		return nil, fmt.Errorf("%w: %s was replaced while it was opened", ErrRefused, name)
	}
	b, err := io.ReadAll(io.LimitReader(f, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(b)) > maxBytes {
		return nil, fmt.Errorf("%w: %s holds more than %d bytes", ErrRefused, name, maxBytes)
	}
	return b, nil
}
