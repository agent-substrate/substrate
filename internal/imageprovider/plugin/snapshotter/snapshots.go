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
	"log/slog"
	"slices"
	"strings"
	"time"

	snapshotsapi "github.com/containerd/containerd/api/services/snapshots/v1"
	"github.com/containerd/containerd/api/types"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	// imageLayersLabel lists an image's layers from the prepared one up.
	imageLayersLabel = "containerd.io/snapshot/cri.image-layers"

	// maxLabelSize is containerd's limit on a label's key and value
	// together.
	maxLabelSize = 4096

	// cleanupTimeout bounds removing a snapshot after a failed call.
	cleanupTimeout = 10 * time.Second
)

// StandardCRILayerLabels returns the labels the containerd CRI plugin sets
// when it asks a remote snapshotter to prepare the layer at layerIndex.
func StandardCRILayerLabels(canonicalRef, manifestDigest string, layerDigests []string, layerIndex int, chainID string) map[string]string {
	labels := map[string]string{
		"containerd.io/snapshot/remote":              "true",
		"containerd.io/snapshot.ref":                 chainID,
		"containerd.io/snapshot/cri.image-ref":       canonicalRef,
		"containerd.io/snapshot/cri.manifest-digest": manifestDigest,
	}
	if layerIndex >= 0 && layerIndex < len(layerDigests) {
		labels["containerd.io/snapshot/cri.layer-digest"] = layerDigests[layerIndex]
		labels[imageLayersLabel] = imageLayers(layerDigests[layerIndex:])
	}
	return labels
}

// imageLayers joins digests with commas, and stops before the label would
// exceed maxLabelSize, as the CRI plugin does.
func imageLayers(digests []string) string {
	var layers string
	for _, d := range digests {
		item := d
		if layers != "" {
			item = "," + d
		}
		if len(imageLayersLabel)+len(layers)+len(item) > maxLabelSize {
			break
		}
		layers += item
	}
	return layers
}

// HasSnapshot reports whether key exists as a committed snapshot. It returns
// an error if key exists with another kind. Pass a context carrying the
// containerd-namespace gRPC metadata.
func HasSnapshot(ctx context.Context, client snapshotsapi.SnapshotsClient, snapshotter, key string) (bool, error) {
	resp, err := client.Stat(ctx, &snapshotsapi.StatSnapshotRequest{
		Snapshotter: snapshotter,
		Key:         key,
	})
	switch status.Code(err) {
	case codes.OK:
		if kind := resp.GetInfo().GetKind(); kind != snapshotsapi.Kind_COMMITTED {
			return false, fmt.Errorf("snapshot %q is %v, want committed", key, kind)
		}
		return true, nil
	case codes.NotFound:
		return false, nil
	default:
		return false, fmt.Errorf("stat snapshot %q: %w", key, err)
	}
}

// RemoveSnapshot removes key from the snapshotter. It runs on cleanup paths,
// so it logs failures instead of returning them, and caps each RPC at
// cleanupTimeout so a stalled snapshotter cannot hang cleanup indefinitely.
// A missing key is not a failure. Pass a context carrying the
// containerd-namespace gRPC metadata.
func RemoveSnapshot(ctx context.Context, client snapshotsapi.SnapshotsClient, snapshotter, key string) {
	if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > cleanupTimeout {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, cleanupTimeout)
		defer cancel()
	}
	_, err := client.Remove(ctx, &snapshotsapi.RemoveSnapshotRequest{
		Snapshotter: snapshotter,
		Key:         key,
	})
	if err != nil && status.Code(err) != codes.NotFound {
		slog.WarnContext(ctx, "Failed to remove snapshot",
			slog.String("snapshotter", snapshotter),
			slog.String("key", key),
			slog.Any("err", err))
	}
}

// ViewLayerMounts creates the read-only view viewKey of the committed
// snapshot parentChainID and returns its mounts. If the view fails, it
// removes viewKey, unless viewKey already existed, so cancellation of ctx
// does not leak the view. Pass a context carrying the containerd-namespace
// gRPC metadata.
func ViewLayerMounts(ctx context.Context, client snapshotsapi.SnapshotsClient, snapshotter, viewKey, parentChainID string) ([]*types.Mount, error) {
	resp, err := client.View(ctx, &snapshotsapi.ViewSnapshotRequest{
		Snapshotter: snapshotter,
		Key:         viewKey,
		Parent:      parentChainID,
	})
	if err == nil && len(resp.GetMounts()) == 0 {
		err = fmt.Errorf("no mounts returned for snapshot %s", parentChainID)
	}
	if err != nil {
		if status.Code(err) != codes.AlreadyExists {
			RemoveSnapshot(context.WithoutCancel(ctx), client, snapshotter, viewKey)
		}
		return nil, fmt.Errorf("creating view: %w", err)
	}
	return resp.GetMounts(), nil
}

// ExtractMountDir returns the read-only directory of a view's top layer: the
// source of a bind mount, or the first overlay lowerdir (lowerdir+= or
// lowerdir=). The lowerdir holds only that layer, not its parents, so callers
// stack the layers themselves. It returns "" for any other mount.
func ExtractMountDir(mounts []*types.Mount) string {
	for _, m := range mounts {
		if m == nil {
			continue
		}
		if m.Type == "bind" || slices.Contains(m.Options, "bind") || slices.Contains(m.Options, "rbind") {
			if m.Source != "" {
				return m.Source
			}
			continue
		}
		for _, opt := range m.Options {
			if lower, ok := strings.CutPrefix(opt, "lowerdir+="); ok {
				if lower != "" {
					return lower
				}
				continue
			}
			if lower, ok := strings.CutPrefix(opt, "lowerdir="); ok && !strings.Contains(lower, `\`) {
				if first, _, _ := strings.Cut(lower, ":"); first != "" {
					return first
				}
			}
		}
	}
	return ""
}
