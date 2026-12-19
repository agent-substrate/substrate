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

package snapshotter

import (
	"context"
	"fmt"
	"os"

	snapshotsapi "github.com/containerd/containerd/api/services/snapshots/v1"
	"go.ate.dev/substrate/internal/imageprovider/plugin"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// probeKey is the snapshot the health check stats. It need not exist.
const probeKey = "ate-image-provider-probe"

// Probe checks that the snapshotter answers Snapshots requests. It implements
// plugin.ProbeHookFunc.
func (b *Backend) Probe(ctx context.Context) error {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return plugin.ErrClosed
	}
	snapClient := b.snapshotsClient
	b.mu.Unlock()
	if snapClient == nil {
		fi, err := os.Stat(b.socket)
		if err != nil {
			return fmt.Errorf("stat snapshotter socket: %w", err)
		}
		if fi.Mode()&os.ModeSocket == 0 {
			return fmt.Errorf("snapshotter path %s is not a unix socket", b.socket)
		}
		// Until the first Client call, dial for each check. A shared
		// connection that failed while the snapshotter was starting would
		// stay in reconnect backoff after the snapshotter is up.
		conn, err := b.dial()
		if err != nil {
			return err
		}
		defer func() { _ = conn.Close() }()
		snapClient = snapshotsapi.NewSnapshotsClient(conn)
	}
	_, err := snapClient.Stat(b.WithNamespaceContext(ctx), &snapshotsapi.StatSnapshotRequest{
		Snapshotter: b.snapshotterName,
		Key:         probeKey,
	})
	if code := status.Code(err); code != codes.OK && code != codes.NotFound {
		return fmt.Errorf("checking snapshotter: %w", err)
	}
	return nil
}
