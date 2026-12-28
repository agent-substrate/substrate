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

package atunnel

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

// A worker without the EgressTCPHostnameRules gate gives an actor no map, and carries
// the one an actor comes with: the actor has it again on a worker with the gate on.
func TestWorkerWithoutDNSCorrelationCarriesTheMap(t *testing.T) {
	ctx := context.Background()
	correlating := &Tunnel{dnsCorrelation: true}
	plain := &Tunnel{}

	if sb := plain.BindSandbox(testActor); sb.served != nil || sb.state != nil {
		t.Fatalf("BindSandbox without the gate allocated state: %+v", sb)
	}
	if err := plain.Restore(testActor, t.TempDir()); err != nil {
		t.Fatalf("Restore of empty snapshot: %v", err)
	}
	if sb := plain.BindSandbox(testActor); sb.served != nil || sb.state != nil {
		t.Fatalf("BindSandbox after empty Restore without the gate allocated state: %+v", sb)
	}

	sb := correlating.BindSandbox(testActor)
	if sb.served == nil {
		t.Fatal("BindSandbox with the gate did not allocate a fake address map")
	}
	addr, _ := sb.served.Address("db.example.com")
	if !addr.IsValid() {
		t.Fatal("no fake address left")
	}
	fromCorrelating := t.TempDir()
	savedFiles := correlating.Checkpoint(ctx, testActor, fromCorrelating)
	if len(savedFiles) != 1 || savedFiles[0] == "" {
		t.Fatalf("Checkpoint() = %v, want one file", savedFiles)
	}
	sb.Close()

	// Restore onto a worker without the gate: loaded so Checkpoint carries it,
	// but not served to DNS or egress.
	if err := plain.Restore(testActor, fromCorrelating); err != nil {
		t.Fatalf("Restore on plain worker: %v", err)
	}
	plainSB := plain.BindSandbox(testActor)
	if plainSB.served != nil {
		t.Errorf("BindSandbox served the map without the gate")
	}
	fromPlain := t.TempDir()
	carriedFiles := plain.Checkpoint(ctx, testActor, fromPlain)
	if !slices.Equal(carriedFiles, savedFiles) {
		t.Fatalf("Checkpoint() of the carried map = %v, want %v", carriedFiles, savedFiles)
	}
	plainSB.Close()

	// Restore back onto a worker with the gate: the kept address resolves again.
	if err := correlating.Restore(testActor, fromPlain); err != nil {
		t.Fatalf("Restore back on correlating worker: %v", err)
	}
	backSB := correlating.BindSandbox(testActor)
	defer backSB.Close()
	if backSB.served == nil {
		t.Fatal("BindSandbox did not serve the restored map with the gate")
	}
	if name, ok := backSB.served.Name(addr); !ok || name != "db.example.com" {
		t.Fatalf("back on a worker with the gate, %s belongs to %q, %v, want db.example.com", addr, name, ok)
	}
}

func TestCheckpointAndRestoreLifecycle(t *testing.T) {
	ctx := context.Background()
	tunnel := &Tunnel{dnsCorrelation: true}

	sb := tunnel.BindSandbox(testActor)
	addr, _ := sb.served.Address("db.example.com")
	if !addr.IsValid() {
		t.Fatal("no fake address left")
	}

	// Deactivate runs before Checkpoint in workers and must keep the bound map.
	tunnel.discardUnboundRestore(testActor.UID)

	dir := t.TempDir()
	files := tunnel.Checkpoint(ctx, testActor, dir)
	if len(files) != 1 || files[0] == "" {
		t.Fatalf("Checkpoint() = %v, want one file", files)
	}
	// Close tears down the actor's in-memory state after checkpointing.
	sb.Close()
	if got := tunnel.Checkpoint(ctx, testActor, t.TempDir()); len(got) != 0 {
		t.Fatalf("Checkpoint after Close = %v, want none", got)
	}

	if err := tunnel.Restore(testActor, dir); err != nil {
		t.Fatalf("Restore: %v", err)
	}
	restoredSB := tunnel.BindSandbox(testActor)
	defer restoredSB.Close()
	if name, ok := restoredSB.served.Name(addr); !ok || name != "db.example.com" {
		t.Fatalf("after restore, %s belongs to %q, %v, want db.example.com", addr, name, ok)
	}
}

func TestStaleCloseDoesNotDropReplacement(t *testing.T) {
	tunnel := &Tunnel{dnsCorrelation: true}
	first := tunnel.BindSandbox(testActor)
	addr, _ := first.served.Address("old.example.com")
	if !addr.IsValid() {
		t.Fatal("no fake address left")
	}
	dir := t.TempDir()
	if files := tunnel.Checkpoint(context.Background(), testActor, dir); len(files) != 1 {
		t.Fatalf("Checkpoint() = %v, want one file", files)
	}

	// Restore replaces the actor's state before the stale binding closes.
	if err := tunnel.Restore(testActor, dir); err != nil {
		t.Fatalf("Restore: %v", err)
	}
	first.Close()

	next := tunnel.BindSandbox(testActor)
	defer next.Close()
	if name, ok := next.served.Name(addr); !ok || name != "old.example.com" {
		t.Fatalf("stale Close dropped restored state: Name(%s) = %q, %v", addr, name, ok)
	}
}

func TestCheckpointWithNothingToSave(t *testing.T) {
	ctx := context.Background()
	tunnel := &Tunnel{dnsCorrelation: true}

	if files := tunnel.Checkpoint(ctx, testActor, t.TempDir()); len(files) != 0 {
		t.Fatalf("Checkpoint with no actor = %v, want empty", files)
	}
	sb := tunnel.BindSandbox(testActor)
	defer sb.Close()
	if files := tunnel.Checkpoint(ctx, testActor, t.TempDir()); len(files) != 0 {
		t.Fatalf("Checkpoint with unused map = %v, want empty", files)
	}
}

// A failed save leaves the checkpoint without a file, and a map that cannot be
// loaded fails the restore, with or without the gate.
func TestCorrelationFailures(t *testing.T) {
	ctx := context.Background()
	correlating := &Tunnel{dnsCorrelation: true}
	sb := correlating.BindSandbox(testActor)
	defer sb.Close()
	if addr, _ := sb.served.Address("db.example.com"); !addr.IsValid() {
		t.Fatal("no fake address left")
	}
	if files := correlating.Checkpoint(ctx, testActor, filepath.Join(t.TempDir(), "missing")); len(files) != 0 {
		t.Errorf("Checkpoint into missing dir = %v, want empty", files)
	}

	dir := t.TempDir()
	files := correlating.Checkpoint(ctx, testActor, dir)
	if len(files) != 1 {
		t.Fatalf("Checkpoint() = %v, want one file", files)
	}
	if err := os.WriteFile(filepath.Join(dir, files[0]), []byte("not a map"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, tunnel := range []*Tunnel{{dnsCorrelation: true}, {}} {
		if err := tunnel.Restore(testActor, dir); err == nil {
			t.Errorf("Restore of an unreadable map with gate=%v succeeded, want an error", tunnel.dnsCorrelation)
		}
	}
}
