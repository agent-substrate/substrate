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

package plugin

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	imageprovider "go.ate.dev/substrate/api/imageprovider/v1preview"
)

func TestMountInfoOvermountAndWhitespace(t *testing.T) {
	// An ancestor overmount at /var/lib (parent 1) shadows an earlier child
	// mount at /var/lib/ate (also parent 1).
	mi := "1 0 0:1 / / rw - ext4 /dev/root rw\n" +
		"2 1 0:2 / /var/lib/ate rw shared:1 - tmpfs tmpfs rw\n" +
		"3 1 0:3 / /var/lib rw - tmpfs tmpfs rw\n"
	mounts, err := parseMountInfo(mi)
	if err != nil {
		t.Fatalf("parseMountInfo: %v", err)
	}
	m, ok := mountOf(mounts, "/var/lib/ate/sub")
	if !ok || m.mountPoint != "/var/lib" || m.shared {
		t.Errorf("mountOf(/var/lib/ate/sub) = %+v, %v; want private /var/lib", m, ok)
	}
	if isMountPoint(mounts, "/var/lib/ate") {
		t.Error("isMountPoint(/var/lib/ate) = true despite ancestor overmount, want false")
	}

	// Non-ASCII Unicode whitespace (U+00A0) in a mount point path must not
	// split fields.
	nbspPath := "/var/lib/ate\u00a0dir"
	mi2 := "1 0 0:1 / / rw - ext4 /dev/root rw\n" +
		"2 1 0:2 / " + nbspPath + " rw shared:1 - tmpfs tmpfs rw\n"
	mounts2, err := parseMountInfo(mi2)
	if err != nil {
		t.Fatalf("parseMountInfo with U+00A0: %v", err)
	}
	m2, ok := mountOf(mounts2, nbspPath+"/sub")
	if !ok || m2.mountPoint != nbspPath || !m2.shared {
		t.Errorf("mountOf(%q) = %+v, %v; want shared %q", nbspPath+"/sub", m2, ok, nbspPath)
	}

	// Self-parented Linux rootfs (id == parentID) must still be recognized as root.
	miSelf := "1 1 0:2 / / rw shared:1 - rootfs rootfs rw\n" +
		"2 1 0:3 / /run/ate rw shared:2 - tmpfs tmpfs rw\n"
	mountsSelf, err := parseMountInfo(miSelf)
	if err != nil {
		t.Fatalf("parseMountInfo self-parented root: %v", err)
	}
	if m, ok := mountOf(mountsSelf, "/run/ate/sub"); !ok || m.mountPoint != "/run/ate" || !m.shared {
		t.Errorf("mountOf on self-parented rootfs = %+v, %v; want shared /run/ate", m, ok)
	}

	// isMountPoint resolves symlinks so paths behind a symlink match mountinfo.
	tmp := t.TempDir()
	realDir := filepath.Join(tmp, "real")
	if err := os.MkdirAll(realDir, 0o755); err != nil {
		t.Fatal(err)
	}
	realResolved, err := filepath.EvalSymlinks(realDir)
	if err != nil {
		t.Fatal(err)
	}
	linkDir := filepath.Join(tmp, "link")
	if err := os.Symlink(realDir, linkDir); err != nil {
		t.Fatal(err)
	}
	miLink := "1 0 0:1 / / rw - ext4 /dev/root rw\n" +
		"2 1 0:2 / " + realResolved + " rw shared:1 - tmpfs tmpfs rw\n"
	mountsLink, err := parseMountInfo(miLink)
	if err != nil {
		t.Fatalf("parseMountInfo symlink: %v", err)
	}
	if !isMountPoint(mountsLink, linkDir) {
		t.Errorf("isMountPoint(%q) = false, want true via symlink to %q", linkDir, realResolved)
	}

	// Octal escapes defined by proc(5) decode back to literal bytes.
	miEsc := "1 0 0:1 / / rw - ext4 /dev/root rw\n" +
		`2 1 0:2 / /var/lib/a\040b\011c\012d\134e rw shared:1 - tmpfs tmpfs rw` + "\n"
	mountsEsc, err := parseMountInfo(miEsc)
	if err != nil {
		t.Fatalf("parseMountInfo escapes: %v", err)
	}
	wantEsc := "/var/lib/a b\tc\nd\\e"
	if m, ok := mountOf(mountsEsc, wantEsc+"/sub"); !ok || m.mountPoint != wantEsc || !m.shared {
		t.Errorf("mountOf escaped = %+v, %v; want shared %q", m, ok, wantEsc)
	}
}

func TestDriverPrepareMountRoots(t *testing.T) {
	for _, tc := range []struct {
		name string
		// mountInfo is the mountinfo file, with ROOT replaced by the
		// resolved parent of the mount roots.
		mountInfo string
		wantErr   bool
	}{
		{
			name:      "under a shared root mount",
			mountInfo: "1 0 0:1 / / rw shared:1 - ext4 /dev/root rw\n",
		},
		{
			name:      "under a private root mount",
			mountInfo: "1 0 0:1 / / rw - ext4 /dev/root rw\n",
			wantErr:   true,
		},
		{
			name:      "slave mount",
			mountInfo: "1 0 0:1 / / rw master:1 - ext4 /dev/root rw\n",
			wantErr:   true,
		},
		{
			name: "under a private mount inside a shared one",
			mountInfo: "1 0 0:1 / / rw shared:1 - ext4 /dev/root rw\n" +
				"2 1 0:2 / ROOT rw - tmpfs tmpfs rw\n",
			wantErr: true,
		},
		{
			name: "under a shared mount inside a private one",
			mountInfo: "1 0 0:1 / / rw - ext4 /dev/root rw\n" +
				"2 1 0:2 / ROOT rw shared:2 master:1 - tmpfs tmpfs rw\n",
		},
		{
			name: "under a shared mount stacked on a private one",
			mountInfo: "1 0 0:1 / / rw - ext4 /dev/root rw\n" +
				"2 1 0:2 / ROOT rw - tmpfs tmpfs rw\n" +
				"3 2 0:3 / ROOT rw shared:3 - tmpfs tmpfs rw\n",
		},
		{
			name: "a sibling with the same prefix is shared",
			mountInfo: "1 0 0:1 / / rw - ext4 /dev/root rw\n" +
				"2 1 0:2 / ROOT-other rw shared:2 - tmpfs tmpfs rw\n",
			wantErr: true,
		},
		{
			name:      "malformed",
			mountInfo: "1 0 0:1 / / rw shared:1 ext4 /dev/root rw\n",
			wantErr:   true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			parent, err := filepath.EvalSymlinks(dir)
			if err != nil {
				t.Fatal(err)
			}
			parent = filepath.Join(parent, "roots dir")
			if err := os.MkdirAll(parent, 0o755); err != nil {
				t.Fatal(err)
			}
			escaped := strings.ReplaceAll(parent, " ", `\040`)
			mountInfo := filepath.Join(dir, "mountinfo")
			if err := os.WriteFile(mountInfo, []byte(strings.ReplaceAll(tc.mountInfo, "ROOT", escaped)), 0o644); err != nil {
				t.Fatal(err)
			}
			d, err := NewDriver("test-provider", WithWorkDir(t.TempDir()), WithMountRoots(filepath.Join(parent, "a", "b")),
				WithLayerMounter(nopLayerMounter), WithMountInfoFile(mountInfo), WithAuthRefresh(imageprovider.AuthRefresh_AUTH_REFRESH_NOT_NEEDED))
			if err != nil {
				t.Fatalf("NewDriver: %v", err)
			}
			defer d.Close()
			err = d.prepareMountRoots()
			if gotErr := err != nil; gotErr != tc.wantErr {
				t.Errorf("prepareMountRoots = %v, want error %v", err, tc.wantErr)
			}
		})
	}
}
