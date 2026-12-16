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

// Package atomicfile writes files that readers never observe partly written.
package atomicfile

import (
	"crypto/rand"
	"fmt"
	"os"
	"path/filepath"
)

// Write writes data to name, one path element, under root by writing a temp
// file beside it and renaming it over the target so readers never observe a
// truncated or partially written value. A symlink at name is replaced, not
// followed. Open the file's directory with safefs first.
//
// Write does not fsync, so after a node crash name can be empty or still
// hold its old contents; WriteSync is for a file that must survive one.
func Write(root *os.Root, name string, data []byte, perm os.FileMode) error {
	return write(root, name, data, perm, false)
}

// WriteSync is Write for a file that must survive a node crash: the data is
// synced to disk before the rename, and the directory after it, so once
// WriteSync returns the file is durable with exactly this content.
func WriteSync(root *os.Root, name string, data []byte, perm os.FileMode) error {
	return write(root, name, data, perm, true)
}

func write(root *os.Root, name string, data []byte, perm os.FileMode, sync bool) error {
	if name != filepath.Base(name) || !filepath.IsLocal(name) || name == "." {
		return fmt.Errorf("%q is not one path element", name)
	}
	tmp := "." + name + ".tmp-" + rand.Text()
	// O_EXCL also refuses a symlink someone placed at tmp.
	f, err := root.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	defer func() { _ = root.Remove(tmp) }() // no-op once the rename succeeds

	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err := f.Chmod(perm); err != nil {
		f.Close()
		return err
	}
	if sync {
		if err := f.Sync(); err != nil {
			f.Close()
			return err
		}
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := root.Rename(tmp, name); err != nil {
		return err
	}
	if !sync {
		return nil
	}
	d, err := root.Open(".")
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
