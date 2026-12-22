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
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.ate.dev/substrate/internal/imageprovider/plugin"
)

func TestRunGenerationChangeUnlinksSocket(t *testing.T) {
	sockDir, err := os.MkdirTemp("", "ipp-main-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	sock := filepath.Join(sockDir, "plugin.sock")

	mountRoot := filepath.Join(t.TempDir(), "mounts")
	dockerConfigPath := filepath.Join(t.TempDir(), "config.json")
	workDir := filepath.Join(t.TempDir(), "work")
	mountInfo := filepath.Join(t.TempDir(), "mountinfo")
	if err := os.WriteFile(mountInfo, []byte("1 0 0:1 / / rw shared:1 - tmpfs tmpfs rw\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	genPath := filepath.Join(t.TempDir(), "generation")
	writeGenFile(t, genPath, "gen-1\n")

	tick := make(chan time.Time, 1)
	snaps := &fakeNydusSnapshots{committed: make(map[string]bool)}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	done := make(chan error, 1)
	go func() {
		done <- run(ctx, mainConfig{
			mountRoots:            []string{mountRoot},
			listenSocket:          sock,
			dockerConfigPath:      dockerConfigPath,
			fuseDevPath:           "/dev/null",
			workDir:               workDir,
			idleTTL:               plugin.DefaultIdleTTL,
			credentialGracePeriod: plugin.DefaultCredentialGracePeriod,
			declineTTL:            plugin.DefaultDeclineTTL,
			listableTimeout:       plugin.DefaultListableTimeout,
			startupTimeout:        5 * time.Second,
			drainTimeout:          time.Hour,
			credentialRenewal:     plugin.CredentialRenewalClient,
			generationFile:        genPath,
			snapshotsClient:       snaps,
			driverOpts: []plugin.Option{
				plugin.WithMounter(newFakeMounter()),
				plugin.WithMountInfoFile(mountInfo),
			},
			generationTick: tick,
		})
	}()

	// Wait until the gRPC server is listening on sock.
	poll := time.NewTicker(10 * time.Millisecond)
	defer poll.Stop()
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	for {
		if err := plugin.ProbeUnixSocket(t.Context(), sock, mountRoot); err == nil {
			break
		}
		select {
		case err := <-done:
			t.Fatalf("run exited early before serving: %v", err)
		case <-deadline.C:
			t.Fatal("timed out waiting for plugin socket to serve")
		case <-poll.C:
		}
	}

	writeGenFile(t, genPath, "gen-2\n")
	tick <- time.Now()

	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "nydus generation changed") {
			t.Fatalf("run() = %v, want generation change error", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for run() to stop after generation change")
	}

	if _, err := os.Stat(sock); !os.IsNotExist(err) {
		t.Errorf("plugin socket %s still exists after generation change (err=%v)", sock, err)
	}
}

func TestRunValidation(t *testing.T) {
	for _, tc := range []struct {
		name          string
		cfg           mainConfig
		wantErrSubstr string
	}{
		{
			name:          "missing_mount_root",
			cfg:           mainConfig{},
			wantErrSubstr: "--mount-root",
		},
		{
			name: "invalid_credential_renewal",
			cfg: mainConfig{
				mountRoots:        []string{"/var/lib/ate/image-provider"},
				credentialRenewal: "bogus",
			},
			wantErrSubstr: "--credential-renewal",
		},
		{
			name: "probe_missing_socket",
			cfg: mainConfig{
				mountRoots:   []string{"/var/lib/ate/image-provider"},
				listenSocket: filepath.Join(t.TempDir(), "missing.sock"),
				probe:        true,
			},
			wantErrSubstr: "not ready",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := run(t.Context(), tc.cfg)
			if err == nil || !strings.Contains(err.Error(), tc.wantErrSubstr) {
				t.Fatalf("run() = %v, want error containing %q", err, tc.wantErrSubstr)
			}
		})
	}
}
