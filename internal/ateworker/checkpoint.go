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

package ateworker

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"

	"go.ate.dev/substrate/internal/proto/ateworkerpb"
	"go.ate.dev/substrate/internal/resources"
)

// CheckpointContext returns the context a CheckpointWorkload runs in once it
// holds the actor's lock. It keeps ctx's values and deadline but not its
// cancellation, so atelet going away does not cancel a checkpoint that may
// already have stopped the workload.
func CheckpointContext(ctx context.Context) (context.Context, context.CancelFunc) {
	detached := context.WithoutCancel(ctx)
	if deadline, ok := ctx.Deadline(); ok {
		return context.WithDeadline(detached, deadline)
	}
	return context.WithCancel(detached)
}

// checkpointDoneFile is written into checkpointDir after all snapshot files are
// listed and the workload is torn down. It is wiped by os.RemoveAll(checkpointDir)
// on the next checkpoint or atelet's resetActorDirs.
const checkpointDoneFile = ".checkpoint-done.json"

type checkpointRecord struct {
	// BootID is the node's boot ID when the checkpoint finished. The worker
	// does not sync the snapshot files, so after a reboot they may be torn.
	BootID               string                       `json:"boot_id"`
	Fidelity             ateworkerpb.SnapshotFidelity `json:"fidelity"`
	SnapshotFiles        []string                     `json:"snapshot_files,omitempty"`
	DataSnapshotFiles    []string                     `json:"data_snapshot_files,omitempty"`
	RequiredCapabilities []string                     `json:"required_capabilities,omitempty"`
}

// RecordCheckpoint writes the completion marker into checkpointDir so a retry
// after a caller timeout or atelet restart on the boot bootID can reuse the
// finished CheckpointWorkloadResponse.
func RecordCheckpoint(checkpointDir, bootID string, fidelity ateworkerpb.SnapshotFidelity, resp *ateworkerpb.CheckpointWorkloadResponse) error {
	b, err := json.Marshal(checkpointRecord{
		BootID:               bootID,
		Fidelity:             fidelity,
		SnapshotFiles:        resp.GetSnapshotFiles(),
		DataSnapshotFiles:    resp.GetDataSnapshotFiles(),
		RequiredCapabilities: resp.GetCapabilities().GetRequired(),
	})
	if err != nil {
		return err
	}
	tmp := filepath.Join(checkpointDir, checkpointDoneFile+".tmp")
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, filepath.Join(checkpointDir, checkpointDoneFile))
}

// ReuseCheckpoint returns the recorded CheckpointWorkloadResponse from
// checkpointDir if the completion marker exists, was recorded on the boot
// bootID, its fidelity matches, every name passes
// resources.ValidateSnapshotFileNames, and os.Root.Lstat shows each one is
// a regular file in checkpointDir. Any failure returns nil so the caller
// takes a fresh checkpoint.
func ReuseCheckpoint(checkpointDir, bootID string, fidelity ateworkerpb.SnapshotFidelity) *ateworkerpb.CheckpointWorkloadResponse {
	b, err := os.ReadFile(filepath.Join(checkpointDir, checkpointDoneFile))
	if err != nil {
		return nil
	}
	var rec checkpointRecord
	if err := json.Unmarshal(b, &rec); err != nil || rec.BootID != bootID || rec.Fidelity != fidelity {
		return nil
	}
	// DataSnapshotFiles is the VOLUMES subset of SnapshotFiles: the same file
	// set on VOLUMES, and a strict subset on ROOTFS/MEMORY.
	if fidelity == ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_VOLUMES {
		if len(rec.SnapshotFiles) != len(rec.DataSnapshotFiles) {
			return nil
		}
		for _, f := range rec.SnapshotFiles {
			if !slices.Contains(rec.DataSnapshotFiles, f) {
				return nil
			}
		}
	} else if len(rec.SnapshotFiles) == 0 || len(rec.DataSnapshotFiles) >= len(rec.SnapshotFiles) {
		return nil
	}
	for _, f := range rec.DataSnapshotFiles {
		if !slices.Contains(rec.SnapshotFiles, f) {
			return nil
		}
	}
	if err := resources.ValidateSnapshotFileNames(rec.SnapshotFiles); err != nil {
		return nil
	}
	root, err := os.OpenRoot(checkpointDir)
	if err != nil {
		return nil
	}
	defer root.Close()
	for _, f := range rec.SnapshotFiles {
		info, err := root.Lstat(f)
		if err != nil || !info.Mode().IsRegular() {
			return nil
		}
	}
	resp := &ateworkerpb.CheckpointWorkloadResponse{
		SnapshotFiles:     rec.SnapshotFiles,
		DataSnapshotFiles: rec.DataSnapshotFiles,
	}
	if len(rec.RequiredCapabilities) > 0 {
		resp.Capabilities = &ateworkerpb.SnapshotCapabilities{Required: rec.RequiredCapabilities}
	}
	return resp
}
