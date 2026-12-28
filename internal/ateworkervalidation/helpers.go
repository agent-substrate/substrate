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

package ateworkervalidation

import (
	"fmt"
	"path/filepath"
	"strings"

	"go.ate.dev/substrate/internal/nodepath"
	"go.ate.dev/substrate/internal/proto/ateworkerpb"
	"k8s.io/apimachinery/pkg/api/validate/content"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

// ValidateActorDirs checks that every directory atelet passes to the worker
// is absolute and clean. Presence is enforced by the tags on the message; it
// backs the ateworkerpb.ActorDirs custom validation hook.
func ValidateActorDirs(actorDirs *ateworkerpb.ActorDirs, fldPath *field.Path) field.ErrorList {
	if actorDirs == nil {
		return nil
	}
	var errs field.ErrorList
	for _, actorDir := range []struct{ name, path string }{
		{"root_dir", actorDirs.GetRootDir()},
		{"oci_bundle_dir", actorDirs.GetOciBundleDir()},
		{"checkpoint_dir", actorDirs.GetCheckpointDir()},
		{"restore_dir", actorDirs.GetRestoreDir()},
		{"durable_dir_volume_mounts_dir", actorDirs.GetDurableDirVolumeMountsDir()},
		{"system_info_volume_roots_dir", actorDirs.GetSystemInfoVolumeRootsDir()},
		{"external_volume_mounts_dir", actorDirs.GetExternalVolumeMountsDir()},
		{"sandbox_assets_dir", actorDirs.GetSandboxAssetsDir()},
	} {
		errs = append(errs, validateAbsDir(actorDir.path, fldPath.Child(actorDir.name))...)
	}
	return errs
}

// ValidateSnapshotFidelity rejects a checkpoint or restore request whose
// fidelity the calling sandbox runtime cannot serve. Each runtime passes the
// levels it implements; anything else, including an unset fidelity, is
// refused before the request touches the guest.
func ValidateSnapshotFidelity(fidelity ateworkerpb.SnapshotFidelity, supported []ateworkerpb.SnapshotFidelity, fldPath *field.Path) field.ErrorList {
	if fidelity == ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_UNSPECIFIED {
		return field.ErrorList{field.Required(fldPath, "")}
	}
	names := make([]string, 0, len(supported))
	for _, f := range supported {
		if f == fidelity {
			return nil
		}
		names = append(names, f.String())
	}
	return field.ErrorList{field.NotSupported(fldPath, fidelity, names)}
}

func validateAbsDir(dir string, fldPath *field.Path) field.ErrorList {
	if dir == "" {
		return nil // required is enforced by tags
	}
	if !filepath.IsAbs(dir) || filepath.Clean(dir) != dir {
		return field.ErrorList{field.Invalid(fldPath, dir, "must be an absolute, clean path")}
	}
	return nil
}

// ValidateSandboxAssetsDir requires dir, the sandbox_assets_dir a request
// names, to be the actor's own, nodepath.ActorSandboxAssetsDir(actorUID), so
// a request cannot point a worker at binaries staged for another actor or
// anywhere else on the node. The actor UID is checked first: it becomes a
// path element, and must be a plain label rather than a traversal.
func ValidateSandboxAssetsDir(actorUID, dir string, fldPath *field.Path) field.ErrorList {
	if errs := content.IsDNS1123Label(actorUID); len(errs) > 0 {
		return field.ErrorList{field.Invalid(fldPath, dir, fmt.Sprintf("actor_uid %q is not a valid label: %s", actorUID, strings.Join(errs, "; ")))}
	}
	if want := nodepath.ActorSandboxAssetsDir(actorUID); dir != want {
		return field.ErrorList{field.Invalid(fldPath, dir, fmt.Sprintf("must be the actor's own sandbox assets dir %s", want))}
	}
	return nil
}
