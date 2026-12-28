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
	"testing"

	"go.ate.dev/substrate/internal/nodepath"
	"go.ate.dev/substrate/internal/proto/ateworkerpb"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

func testActorDirs() *ateworkerpb.ActorDirs {
	return &ateworkerpb.ActorDirs{
		RootDir:                   "/node/actors/a",
		OciBundleDir:              "/node/actors/a/bundles",
		CheckpointDir:             "/node/actors/a/checkpoint-state",
		RestoreDir:                "/node/actors/a/restore-state",
		DurableDirVolumeMountsDir: "/node/actors/a/durable-dir",
		SystemInfoVolumeRootsDir:  "/node/actors/a/system-info",
		ExternalVolumeMountsDir:   "/node/actors/a/volumes",
		SandboxAssetsDir:          "/node/actors/a/sandbox-assets",
	}
}

func TestValidateSnapshotFidelity(t *testing.T) {
	volumes := ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_VOLUMES
	rootfs := ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS
	memory := ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY
	all := []ateworkerpb.SnapshotFidelity{volumes, rootfs, memory}
	noRootfs := []ateworkerpb.SnapshotFidelity{volumes, memory}
	for _, tc := range []struct {
		name      string
		fidelity  ateworkerpb.SnapshotFidelity
		supported []ateworkerpb.SnapshotFidelity
		wantErr   bool
	}{
		{"volumes", volumes, all, false},
		{"memory", memory, all, false},
		{"rootfs where supported", rootfs, all, false},
		{"rootfs where unsupported", rootfs, noRootfs, true},
		{"unspecified", ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_UNSPECIFIED, all, true},
		{"outside the enum", ateworkerpb.SnapshotFidelity(99), all, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			errs := ValidateSnapshotFidelity(tc.fidelity, tc.supported, field.NewPath("fidelity"))
			if gotErr := len(errs) != 0; gotErr != tc.wantErr {
				t.Fatalf("ValidateSnapshotFidelity(%v) = %v, wantErr %t", tc.fidelity, errs, tc.wantErr)
			}
			for _, e := range errs {
				if e.Field != "fidelity" {
					t.Errorf("error names field %q, want %q", e.Field, "fidelity")
				}
			}
		})
	}
}

func TestValidateActorDirsHelper(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(*ateworkerpb.ActorDirs) *ateworkerpb.ActorDirs
		// wantField is the field the one expected error names; empty means valid.
		wantField string
	}{
		{"valid", func(actorDirs *ateworkerpb.ActorDirs) *ateworkerpb.ActorDirs { return actorDirs }, ""},
		// Presence is the tags' job: nil and empty are not this check's to report.
		{"nil", func(*ateworkerpb.ActorDirs) *ateworkerpb.ActorDirs { return nil }, ""},
		{"missing dir", func(actorDirs *ateworkerpb.ActorDirs) *ateworkerpb.ActorDirs {
			actorDirs.RestoreDir = ""
			return actorDirs
		}, ""},
		{"relative dir", func(actorDirs *ateworkerpb.ActorDirs) *ateworkerpb.ActorDirs {
			actorDirs.OciBundleDir = "bundles"
			return actorDirs
		}, "actor_dirs.oci_bundle_dir"},
		{"unclean dir", func(actorDirs *ateworkerpb.ActorDirs) *ateworkerpb.ActorDirs {
			actorDirs.CheckpointDir = "/node/actors/a/../b/checkpoint-state"
			return actorDirs
		}, "actor_dirs.checkpoint_dir"},
		{"relative root", func(actorDirs *ateworkerpb.ActorDirs) *ateworkerpb.ActorDirs {
			actorDirs.RootDir = "node/actors/a"
			return actorDirs
		}, "actor_dirs.root_dir"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			errs := ValidateActorDirs(tc.mutate(testActorDirs()), field.NewPath("actor_dirs"))
			if tc.wantField == "" {
				if len(errs) != 0 {
					t.Fatalf("ValidateActorDirs() = %v, want no errors", errs)
				}
				return
			}
			if len(errs) != 1 || errs[0].Field != tc.wantField {
				t.Fatalf("ValidateActorDirs() = %v, want one error on %s", errs, tc.wantField)
			}
		})
	}
}

func TestValidateSandboxAssetsDir(t *testing.T) {
	orig := nodepath.ActorsDir
	nodepath.ActorsDir = "/node/actors"
	t.Cleanup(func() { nodepath.ActorsDir = orig })
	for _, tc := range []struct {
		name     string
		actorUID string
		dir      string
		wantErr  bool
	}{
		{"the actor's own dir", "actor-a", "/node/actors/actor-a/sandbox-assets", false},
		{"another actor's dir", "actor-a", "/node/actors/actor-b/sandbox-assets", true},
		{"a dir elsewhere", "actor-a", "/usr/bin", true},
		{"the root", "actor-a", "/", true},
		{"a traversing uid", "../etc", "/node/etc/sandbox-assets", true},
		{"an empty uid", "", "/node/actors/sandbox-assets", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			errs := ValidateSandboxAssetsDir(tc.actorUID, tc.dir, field.NewPath("actor_dirs", "sandbox_assets_dir"))
			if (len(errs) > 0) != tc.wantErr {
				t.Errorf("ValidateSandboxAssetsDir(%q, %q) = %v, wantErr %v", tc.actorUID, tc.dir, errs, tc.wantErr)
			}
		})
	}
}
