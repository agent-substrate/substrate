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
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// DefaultMountInfoFile lists the mounts in the plugin's mount namespace.
const DefaultMountInfoFile = "/proc/self/mountinfo"

// WithMountInfoFile sets the file in /proc/<pid>/mountinfo format that the
// driver reads to check the mount roots and restored mounts.
func WithMountInfoFile(path string) Option {
	return func(d *Driver) { d.mountInfoFile = path }
}

// mountInfo is one line of a mountinfo file.
type mountInfo struct {
	id         int
	parentID   int
	mountPoint string
	shared     bool
}

// parseMountInfo parses a file in /proc/<pid>/mountinfo format.
func parseMountInfo(data string) ([]mountInfo, error) {
	var mounts []mountInfo
	for i, line := range strings.Split(data, "\n") {
		if line == "" {
			continue
		}
		// ID, parent ID, major:minor, root, mount point, options, optional
		// fields, then "-" and the filesystem fields, space-delimited.
		fields := strings.Split(line, " ")
		if len(fields) < 7 {
			return nil, fmt.Errorf("mountinfo line %d: malformed: %q", i+1, line)
		}
		id, err := strconv.Atoi(fields[0])
		if err != nil {
			return nil, fmt.Errorf("mountinfo line %d: invalid mount ID %q: %w", i+1, fields[0], err)
		}
		parentID, err := strconv.Atoi(fields[1])
		if err != nil {
			return nil, fmt.Errorf("mountinfo line %d: invalid parent ID %q: %w", i+1, fields[1], err)
		}
		sep := -1
		for j := 6; j < len(fields); j++ {
			if fields[j] == "-" {
				sep = j
				break
			}
		}
		if sep < 0 {
			return nil, fmt.Errorf("mountinfo line %d: malformed: %q", i+1, line)
		}
		m := mountInfo{
			id:         id,
			parentID:   parentID,
			mountPoint: unescapeMountInfo(fields[4]),
		}
		for _, opt := range fields[6:sep] {
			if strings.HasPrefix(opt, "shared:") {
				m.shared = true
			}
		}
		mounts = append(mounts, m)
	}
	return mounts, nil
}

// unescapeMountInfo decodes the octal escapes, such as \040 for a space, in
// a mountinfo path.
func unescapeMountInfo(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' && i+3 < len(s) && isOctal(s[i+1]) && isOctal(s[i+2]) && isOctal(s[i+3]) {
			b.WriteByte((s[i+1]-'0')<<6 | (s[i+2]-'0')<<3 | (s[i+3] - '0'))
			i += 3
			continue
		}
		b.WriteByte(s[i])
	}
	return b.String()
}

func isOctal(c byte) bool { return c >= '0' && c <= '7' }

// mountOf returns the visible mount that path resolves to by walking path
// prefixes through the mount parent/child tree, matching Linux VFS traversal
// so an ancestor overmount shadows earlier mounts beneath it.
func mountOf(mounts []mountInfo, path string) (mountInfo, bool) {
	byID := make(map[int]mountInfo, len(mounts))
	children := make(map[int][]mountInfo, len(mounts))
	for _, m := range mounts {
		byID[m.id] = m
		children[m.parentID] = append(children[m.parentID], m)
	}
	var root mountInfo
	hasRoot := false
	for _, m := range mounts {
		if m.mountPoint != "/" {
			continue
		}
		if _, parentInTree := byID[m.parentID]; !parentInTree || m.parentID == m.id {
			root, hasRoot = m, true
		}
	}
	if !hasRoot {
		return mountInfo{}, false
	}
	visited := make(map[int]bool, len(mounts))
	step := func(cur mountInfo, prefix string) mountInfo {
		for {
			visited[cur.id] = true
			var next mountInfo
			found := false
			for _, c := range children[cur.id] {
				if c.mountPoint == prefix && !visited[c.id] {
					next, found = c, true
				}
			}
			if !found {
				return cur
			}
			cur = next
		}
	}
	cur := step(root, "/")
	clean := filepath.Clean(path)
	if clean == "/" || !strings.HasPrefix(clean, "/") {
		return cur, true
	}
	for i := 1; i <= len(clean); i++ {
		if i == len(clean) || clean[i] == '/' {
			cur = step(cur, clean[:i])
		}
	}
	return cur, true
}

// isMountPoint reports whether path is an active, unshadowed mount point in
// mounts. It resolves symlinks in path when possible so paths behind symlinks
// (such as /var/run -> /run) match canonical mountinfo entries.
func isMountPoint(mounts []mountInfo, path string) bool {
	if len(mounts) == 0 {
		return false
	}
	clean := filepath.Clean(path)
	if resolved, err := filepath.EvalSymlinks(clean); err == nil {
		clean = filepath.Clean(resolved)
	}
	m, ok := mountOf(mounts, clean)
	return ok && m.mountPoint == clean
}

// readMountInfo returns the parsed mounts from d.mountInfoFile, or nil if
// the file is unavailable.
func (d *Driver) readMountInfo() []mountInfo {
	if d.mountInfoFile == "" {
		return nil
	}
	data, err := os.ReadFile(d.mountInfoFile)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			slog.Debug("Mountinfo file not found", slog.String("path", d.mountInfoFile), slog.Any("err", err))
		} else {
			slog.Warn("Failed to read mountinfo", slog.String("path", d.mountInfoFile), slog.Any("err", err))
		}
		return nil
	}
	mounts, err := parseMountInfo(string(data))
	if err != nil {
		slog.Warn("Failed to parse mountinfo", slog.String("path", d.mountInfoFile), slog.Any("err", err))
		return nil
	}
	return mounts
}

// prepareMountRoots creates each mount root and checks that it is on a mount
// with shared propagation. Otherwise the bind mounts the driver makes under
// it would not reach the clients.
func (d *Driver) prepareMountRoots() error {
	data, err := os.ReadFile(d.mountInfoFile)
	if err != nil {
		return fmt.Errorf("reading mounts: %w", err)
	}
	mounts, err := parseMountInfo(string(data))
	if err != nil {
		return fmt.Errorf("parsing %s: %w", d.mountInfoFile, err)
	}
	for _, root := range d.mountRoots {
		if err := os.MkdirAll(root, 0o755); err != nil {
			return fmt.Errorf("creating mount root: %w", err)
		}
		path, err := filepath.EvalSymlinks(root)
		if err != nil {
			return fmt.Errorf("resolving mount root: %w", err)
		}
		m, ok := mountOf(mounts, path)
		if !ok {
			return fmt.Errorf("mount root %s is on no mount in %s", root, d.mountInfoFile)
		}
		if !m.shared {
			return fmt.Errorf("mount root %s is on mount %s, which does not have shared propagation; mount it with Bidirectional mount propagation", root, m.mountPoint)
		}
	}
	return nil
}
