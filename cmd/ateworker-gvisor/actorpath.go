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

// The paths ateworker-gvisor derives from the ActorDirs atelet sends.

package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"go.ate.dev/substrate/internal/imagecache"
	"go.ate.dev/substrate/internal/proto/ateworkerpb"
)

// ociBundlePath is the container's OCI bundle.
func ociBundlePath(actorDirs *ateworkerpb.ActorDirs, containerName string) string {
	return filepath.Join(actorDirs.GetOciBundleDir(), containerName)
}

// runscStateDir is runsc --root for the actor's sandbox.
func runscStateDir(actorDirs *ateworkerpb.ActorDirs) string {
	return filepath.Join(actorDirs.GetRootDir(), "runsc-state")
}

// pidFileDir is where runsc writes <container>.pid.
func pidFileDir(actorDirs *ateworkerpb.ActorDirs) string {
	return filepath.Join(actorDirs.GetRootDir(), "pidfiles")
}

// pidFilePath is where runsc writes the container's pid.
func pidFilePath(actorDirs *ateworkerpb.ActorDirs, containerName string) string {
	return filepath.Join(pidFileDir(actorDirs), containerName+".pid")
}

// detachActorMounts detaches the actor's mounts in this worker's mount
// namespace. It leaves the files, which another worker may own by now.
func detachActorMounts(actorDirs *ateworkerpb.ActorDirs) error {
	errs := []error{imagecache.UnmountBundlesUnder(actorDirs.GetOciBundleDir())}
	for _, dir := range []string{runscStateDir(actorDirs), pidFileDir(actorDirs)} {
		errs = append(errs, imagecache.UnmountAllUnder(dir))
	}
	return errors.Join(errs...)
}

// resetRunscStateAndPidFileDirs empties both directories for a new activation.
// runsc can leave mounts behind in its state directory (its null-netns), which
// must be detached in this mount namespace before they can be removed.
func resetRunscStateAndPidFileDirs(actorDirs *ateworkerpb.ActorDirs) error {
	for _, dir := range []string{runscStateDir(actorDirs), pidFileDir(actorDirs)} {
		if err := imagecache.UnmountAllUnder(dir); err != nil {
			return fmt.Errorf("while unmounting under %q: %w", dir, err)
		}
		if err := os.RemoveAll(dir); err != nil {
			return fmt.Errorf("while clearing %q: %w", dir, err)
		}
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return fmt.Errorf("while creating %q: %w", dir, err)
		}
	}
	return nil
}
