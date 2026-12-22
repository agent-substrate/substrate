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
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	snapshotsapi "github.com/containerd/containerd/api/services/snapshots/v1"
	"go.ate.dev/substrate/internal/imageprovider/client"
	"go.ate.dev/substrate/internal/imageprovider/plugin"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var (
	mountRunPrefix = newMountRunPrefix()
	mountRunSeq    atomic.Uint64
)

func newMountRunPrefix() string {
	var b [8]byte
	// crypto/rand.Read never fails.
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// MountLayers prepares an image the way containerd's CRI plugin does with a
// remote snapshotter, and takes one read-only view per layer. For each layer
// missing from the snapshotter it calls Prepare with the CRI labels, and
// expects AlreadyExists, which means the snapshotter committed the layer
// remotely. A plain success means the snapshotter would need the layer
// downloaded, so the image is declined with client.ErrNotSupported. It does
// not pass env.AuthConfig to the snapshotter.
func (b *Backend) MountLayers(ctx context.Context, env *plugin.MountEnv) (*plugin.MountedLayers, error) {
	snapClient, err := b.Client()
	if err != nil {
		return nil, err
	}
	imgKey := plugin.SanitizePathKey(env.CanonicalRef)
	if env.CanonicalRef == "" {
		imgKey = plugin.SanitizePathKey(env.ImageRef)
	}
	runID := fmt.Sprintf("%s-%x", mountRunPrefix, mountRunSeq.Add(1))
	nsCtx := b.WithNamespaceContext(ctx)

	manifestDigest := env.ManifestDigest
	if manifestDigest == "" {
		manifestDigest = env.ImageDigest
	}
	for i, c := range env.ChainInfos {
		prepKey := fmt.Sprintf("%s-%s-l%d-prep", imgKey, runID, i)
		labels := StandardCRILayerLabels(env.CanonicalRef, manifestDigest, env.LayerDigests, i, c.ChainID)
		if err := b.prepareRemoteLayer(nsCtx, snapClient, c, prepKey, labels); err != nil {
			return nil, fmt.Errorf("layer %d (%s): %w", i, c.ChainID, err)
		}
	}

	mountDirs := make([]string, len(env.ChainInfos))
	viewKeys := make([]string, len(env.ChainInfos))
	errs := make([]error, len(env.ChainInfos))
	var wg sync.WaitGroup
	for i, c := range env.ChainInfos {
		viewKey := fmt.Sprintf("%s-%s-l%d-view", imgKey, runID, i)
		wg.Go(func() {
			mounts, err := ViewLayerMounts(nsCtx, snapClient, b.snapshotterName, viewKey, c.ChainID)
			if err != nil {
				errs[i] = fmt.Errorf("layer %d (%s): %w", i, c.ChainID, err)
				return
			}
			viewKeys[i] = viewKey
			if mountDirs[i] = ExtractMountDir(mounts); mountDirs[i] == "" {
				errs[i] = fmt.Errorf("layer %d (%s): no mount directory in view", i, c.ChainID)
			}
		})
	}
	wg.Wait()
	// Drop empty slots for layers whose View failed so cleanup removes only
	// views created by this call.
	created := viewKeys[:0]
	for _, k := range viewKeys {
		if k != "" {
			created = append(created, k)
		}
	}
	if err := errors.Join(errs...); err != nil {
		cleanupCtx := context.WithoutCancel(nsCtx)
		for _, k := range created {
			RemoveSnapshot(cleanupCtx, snapClient, b.snapshotterName, k)
		}
		return nil, err
	}
	return &plugin.MountedLayers{
		MountDirs:     mountDirs,
		ProviderState: MarshalState(created),
	}, nil
}

// prepareRemoteLayer makes sure the snapshotter has committed layer c,
// asking it to prepare the layer remotely if needed.
func (b *Backend) prepareRemoteLayer(nsCtx context.Context, snapClient snapshotsapi.SnapshotsClient, c plugin.ChainInfo, prepKey string, labels map[string]string) error {
	lk := b.AcquireChainLock(c.ChainID)
	lk.Lock()
	defer lk.Unlock()

	committed, err := HasSnapshot(nsCtx, snapClient, b.snapshotterName, c.ChainID)
	if err != nil || committed {
		return err
	}
	_, err = snapClient.Prepare(nsCtx, &snapshotsapi.PrepareSnapshotRequest{
		Snapshotter: b.snapshotterName,
		Key:         prepKey,
		Parent:      c.ParentChainID,
		Labels:      labels,
	})
	switch status.Code(err) {
	case codes.AlreadyExists:
		found, err := HasSnapshot(nsCtx, snapClient, b.snapshotterName, c.ChainID)
		if err != nil {
			return err
		}
		if !found {
			return errors.New("prepare returned AlreadyExists but the chain ID snapshot does not exist")
		}
		return nil
	case codes.OK:
		RemoveSnapshot(context.WithoutCancel(nsCtx), snapClient, b.snapshotterName, prepKey)
		return fmt.Errorf("declined by snapshotter: %w", client.ErrNotSupported)
	default:
		RemoveSnapshot(context.WithoutCancel(nsCtx), snapClient, b.snapshotterName, prepKey)
		return fmt.Errorf("preparing snapshot: %w", err)
	}
}
