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

// Mounter makes the mounts that give each image its root filesystem. The
// default calls mount(2) and umount2(2).
type Mounter interface {
	// MountOverlay mounts a read-only overlayfs at target with lowerDirs,
	// top layer first.
	MountOverlay(lowerDirs []string, target string) error

	// BindReadOnly bind-mounts source read-only at target.
	BindReadOnly(source, target string) error

	// Unmount detaches the mount at target. It returns nil if target does
	// not exist or is not a mount point.
	Unmount(target string) error
}
