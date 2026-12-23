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

//go:build linux

package main

import "golang.org/x/sys/unix"

// isMountRoot reports whether path is the root of a mount, such as a disk
// mounted there. It needs Linux 5.8 for STATX_ATTR_MOUNT_ROOT.
func isMountRoot(path string) (bool, error) {
	var pathStat unix.Statx_t
	if err := unix.Statx(unix.AT_FDCWD, path, unix.AT_SYMLINK_NOFOLLOW|unix.AT_NO_AUTOMOUNT, unix.STATX_TYPE, &pathStat); err != nil {
		return false, err
	}
	return pathStat.Attributes&unix.STATX_ATTR_MOUNT_ROOT != 0, nil
}
