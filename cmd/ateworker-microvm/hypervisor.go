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

package main

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/hardware"
)

// hypervisor is the host hypervisor backend Cloud Hypervisor drives. Its value
// is also the device name under /dev.
type hypervisor string

const (
	hypervisorKVM  hypervisor = "kvm"
	hypervisorMSHV hypervisor = "mshv"

	// hypervisorFile records the backend of a MEMORY snapshot taken on a
	// backend other than KVM. KVM is the default backend, so its snapshots
	// carry no marker.
	hypervisorFile = "hypervisor"
)

// detectHypervisor returns the backend whose device the worker was granted.
// The atecontroller requests one unit of ate.dev/hypervisor, which atelet's
// device plugin grants with the node's /dev/kvm, or /dev/mshv when the node
// has no /dev/kvm, so the container sees exactly one. Anything else is a
// misconfigured pod, and guessing would risk stamping snapshots with the
// wrong backend, so it is an error.
func detectHypervisor(devRoot string) (hypervisor, error) {
	var found []hypervisor
	for _, h := range []hypervisor{hypervisorKVM, hypervisorMSHV} {
		path := filepath.Join(devRoot, string(h))
		info, err := os.Stat(path)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return "", fmt.Errorf("while inspecting hypervisor device %s: %w", path, err)
		}
		if info.Mode()&os.ModeCharDevice == 0 {
			return "", fmt.Errorf("hypervisor device %s is not a character device", path)
		}
		found = append(found, h)
	}
	switch len(found) {
	case 1:
		return found[0], nil
	case 0:
		return "", fmt.Errorf("no hypervisor device in %s: the worker must be granted ate.dev/hypervisor", devRoot)
	default:
		return "", fmt.Errorf("both %s/kvm and %s/mshv are present: the worker must be granted exactly one hypervisor device", devRoot, devRoot)
	}
}

// compatSchema returns the compatibility schema version the worker reports
// for its runtimes. MSHV gets its own so the control plane never places a
// MEMORY restore across backends.
func (h hypervisor) compatSchema() string {
	if h == hypervisorMSHV {
		return hardware.SchemaVersionMSHV
	}
	return hardware.SchemaVersionV1
}

// writeSnapshotHypervisor records h in a MEMORY snapshot's checkpoint dir.
func writeSnapshotHypervisor(dir string, h hypervisor) error {
	path := filepath.Join(dir, hypervisorFile)
	if h == hypervisorKVM {
		if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("while removing %s: %w", hypervisorFile, err)
		}
		return nil
	}
	if err := os.WriteFile(path, []byte(h), 0o600); err != nil {
		return fmt.Errorf("while writing %s: %w", hypervisorFile, err)
	}
	return nil
}

// snapshotHypervisor reads the backend a MEMORY snapshot in dir was taken on.
func snapshotHypervisor(dir string) (hypervisor, error) {
	data, err := os.ReadFile(filepath.Join(dir, hypervisorFile))
	if errors.Is(err, fs.ErrNotExist) {
		return hypervisorKVM, nil
	}
	if err != nil {
		return "", fmt.Errorf("while reading %s: %w", hypervisorFile, err)
	}
	switch h := hypervisor(strings.TrimSpace(string(data))); h {
	case hypervisorMSHV:
		return h, nil
	default:
		return "", fmt.Errorf("unsupported hypervisor %q in %s", h, hypervisorFile)
	}
}

// validateSnapshotHypervisor rejects restoring guest memory captured on a
// different backend: Cloud Hypervisor's vCPU and device state is backend
// specific. The control plane places a MEMORY restore only on a worker with
// the snapshot's compat schema, so this guards placements that bypass it. It
// is a precondition of the placement that no retry on this worker can fix,
// hence FailedPrecondition rather than Internal.
func validateSnapshotHypervisor(dir string, want hypervisor) error {
	got, err := snapshotHypervisor(dir)
	if err != nil {
		return apierror.FailedPrecondition("snapshot hypervisor metadata is invalid: %v", err)
	}
	if got != want {
		return apierror.FailedPrecondition("snapshot was taken on hypervisor %s and cannot be restored on a %s worker", got, want)
	}
	return nil
}
