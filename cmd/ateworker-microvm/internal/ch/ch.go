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

// Package ch drives a single cloud-hypervisor instance over its REST
// api-socket: pause, snapshot, resume against a running VMM (e.g. the socket
// kata creates at /run/vc/vm/<id>/clh-api.sock), plus relaunching a fresh VMM
// from a snapshot directory for restore.
//
// This is the snapshot/restore half of the ateworker-microvm model: kata
// owns RUN (boot the micro-VM + run the OCI container), and ateworker drives the CH
// REST API underneath for suspend (pause+snapshot) and owns the bare-CH
// relaunch for restore (see LaunchVMM + RestoreWithNetFDs in restorefds.go). The
// REST wire format is the one cloud-hypervisor documents for snapshot/restore.
package ch

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"
)

// ErrNotReady matches the error WaitReady returns when the api-socket did not
// answer before its deadline.
var ErrNotReady = errors.New("cloud-hypervisor api socket not ready")

// notReadyError is WaitReady's deadline error. It matches ErrNotReady.
type notReadyError struct {
	apiSocket string
	deadline  time.Duration
}

func (e *notReadyError) Error() string {
	return fmt.Sprintf("cloud-hypervisor api socket %q not ready after %s", e.apiSocket, e.deadline)
}

func (e *notReadyError) Is(target error) bool { return target == ErrNotReady }

// Client talks to one cloud-hypervisor VMM over its unix api-socket.
type Client struct {
	apiSocket string
	api       *apiClient
	info      VMMInfo
}

// NewClient returns a Client bound to a cloud-hypervisor api-socket path. The
// socket need not exist yet; use WaitReady to block until the VMM answers.
func NewClient(apiSocket string) *Client {
	return &Client{apiSocket: apiSocket, api: newAPIClient(apiSocket)}
}

// Info returns what the VMM last reported about itself, zero until a successful
// Ping or WaitReady. A Client belongs to one actor's VMM and is used from that
// actor's goroutine, so this needs no synchronization.
func (c *Client) Info() VMMInfo { return c.info }

// VMMInfo is what vmm.ping reports about the running VMM. Version is a semver
// ("53.0.0"); BuildVersion is the release tag it was built from ("v53.0").
type VMMInfo struct {
	Version      string   `json:"version"`
	BuildVersion string   `json:"build_version"`
	Features     []string `json:"features"`
}

// Ping reports what the VMM says about itself, or an error if the api-socket does
// not answer vmm.ping.
func (c *Client) Ping(ctx context.Context) (VMMInfo, error) {
	var info VMMInfo
	if err := c.api.getJSON(ctx, "/api/v1/vmm.ping", &info); err != nil {
		return VMMInfo{}, err
	}
	c.info = info
	return info, nil
}

// WaitReady blocks until the api-socket answers vmm.ping or the deadline passes,
// returning what that answer said. The deadline also cuts short a ping that a
// connected VMM never answers. Callers get the VMM's version for free this way:
// the handshake already happens before every boot and restore, so nothing has to
// run the binary again to ask.
func (c *Client) WaitReady(ctx context.Context, deadline time.Duration) (VMMInfo, error) {
	end := time.Now().Add(deadline)
	for {
		pingCtx, cancel := context.WithDeadline(ctx, end)
		info, err := c.Ping(pingCtx)
		cancel()
		if err == nil {
			return info, nil
		}
		if !time.Now().Before(end) {
			return VMMInfo{}, &notReadyError{apiSocket: c.apiSocket, deadline: deadline}
		}
		select {
		case <-ctx.Done():
			return VMMInfo{}, ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
}

// State returns the VM state as reported by vm.info (e.g. "Running", "Paused").
func (c *Client) State(ctx context.Context) (string, error) {
	var info struct {
		State string `json:"state"`
	}
	if err := c.api.getJSON(ctx, "/api/v1/vm.info", &info); err != nil {
		return "", err
	}
	return info.State, nil
}

// Pause pauses the running guest (quiescing it before snapshot). Idempotent:
// already-paused is success (CH itself 500s on pausing a paused VM, which would
// otherwise wedge checkpoint retries after a partial earlier attempt).
func (c *Client) Pause(ctx context.Context) error {
	if state, err := c.State(ctx); err == nil && state == "Paused" {
		return nil
	}
	return c.api.put(ctx, "/api/v1/vm.pause", nil)
}

// Resume resumes a paused guest (after snapshot or restore).
func (c *Client) Resume(ctx context.Context) error {
	return c.api.put(ctx, "/api/v1/vm.resume", nil)
}

// Snapshot writes the (paused) guest's state to destDir as a CH snapshot
// (config.json + state.json + memory-ranges). The guest must be paused first.
func (c *Client) Snapshot(ctx context.Context, destDir string) error {
	if err := os.MkdirAll(destDir, 0o755); err != nil {
		return fmt.Errorf("while creating snapshot dir %q: %w", destDir, err)
	}
	return c.api.put(ctx, "/api/v1/vm.snapshot", snapshotConfig{DestinationURL: SnapshotURL(destDir)})
}

// SnapshotURL returns the file:// URL cloud-hypervisor expects for a snapshot
// destination or restore source directory.
func SnapshotURL(dir string) string { return "file://" + dir }
