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

package plugin

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"

	v1 "github.com/google/go-containerregistry/pkg/v1"
	"go.ate.dev/substrate/internal/imageprovider/client"
)

const (
	// imageMetadataFile holds an image's persistedImage in its work dir.
	imageMetadataFile = "image.json"

	// holdersFile has the holderRecords of an image's holders in its work
	// dir.
	holdersFile = "holders.json"

	// workDirVersionFile holds workDirLayoutVersion, and the work dir
	// generation if set, at the root of the work dir.
	workDirVersionFile = "version"

	// workDirLayoutVersion is the layout of the per-image directories under
	// the work dir. Bump it when the layout changes, so a new plugin clears
	// directories that an older one wrote.
	workDirLayoutVersion = "1"
)

// persistedImage is what a restarted plugin needs to take over a mounted
// image.
type persistedImage struct {
	ImageRef       string          `json:"imageRef"`
	Digest         string          `json:"digest"`
	ManifestDigest string          `json:"manifestDigest,omitempty"`
	Config         *v1.Config      `json:"config,omitempty"`
	DiffIDs        []string        `json:"diffIDs,omitempty"`
	LayerDigests   []string        `json:"layerDigests,omitempty"`
	ProviderState  json.RawMessage `json:"providerState,omitempty"`
	// MountDirs are the layers' mount dirs, bottom first.
	MountDirs []string `json:"mountDirs,omitempty"`
	// MountRoots are the mount roots the image is bind-mounted under.
	MountRoots []string `json:"mountRoots,omitempty"`
	// UnknownRoots are the image's unknownRoots.
	UnknownRoots []string `json:"unknownRoots,omitempty"`
}

// holderRecord is a holder on an image, as the driver records it in the
// image's work dir.
type holderRecord struct {
	MountRoot string `json:"mountRoot"`
	HolderID  string `json:"holderID"`
	ImageRef  string `json:"imageRef"`
	AuthKey   string `json:"authKey"`
	// Sequence is the highest PrepareImage sequence for the holder.
	Sequence int64 `json:"sequence,omitempty"`
}

// writeFileAtomic writes data to path via a synced unique temporary file and
// rename, removing the temporary file if any step fails.
func writeFileAtomic(path string, data []byte, perm os.FileMode) error {
	f, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".tmp-*")
	if err != nil {
		return err
	}
	tmp := f.Name()
	// Sync before the rename, so a crash cannot leave an empty file.
	err = f.Chmod(perm)
	if err == nil {
		_, err = f.Write(data)
	}
	if err == nil {
		err = f.Sync()
	}
	if err := errors.Join(err, f.Close()); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return nil
}

// writeJSON writes v to path. It replaces the file in one rename, so a
// plugin crash leaves the old or the new file.
func writeJSON(path string, v any) error {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	return writeFileAtomic(path, b, 0o600)
}

func readJSON(path string, v any) error {
	b, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if err := json.Unmarshal(b, v); err != nil {
		return fmt.Errorf("parsing %s: %w", path, err)
	}
	return nil
}

func writeImageMetadata(dir string, meta *persistedImage) error {
	return writeJSON(filepath.Join(dir, imageMetadataFile), meta)
}

func readImageMetadata(dir string) (*persistedImage, error) {
	var meta persistedImage
	if err := readJSON(filepath.Join(dir, imageMetadataFile), &meta); err != nil {
		return nil, err
	}
	return &meta, nil
}

// setImageRoots records roots as the mount roots in dir's image.json.
func setImageRoots(dir string, roots []string) error {
	meta, err := readImageMetadata(dir)
	if err != nil {
		return fmt.Errorf("reading image metadata: %w", err)
	}
	meta.MountRoots = slices.Sorted(slices.Values(roots))
	if err := writeImageMetadata(dir, meta); err != nil {
		return fmt.Errorf("writing image metadata: %w", err)
	}
	return nil
}

// saveHolders records img's current holders in its work dir without holding
// d.mu across disk I/O. It serializes writes per image key using persistLock.
func (d *Driver) saveHolders(img *mountedImage) error {
	if img == nil {
		return nil
	}
	pl := d.persistLock(img.key)
	pl.Lock()
	defer pl.Unlock()

	d.mu.Lock()
	if img.evicted || d.images[img.key] != img {
		d.mu.Unlock()
		return nil
	}
	records := []holderRecord{}
	for k, h := range d.holders {
		if h.imageKey == img.key {
			records = append(records, holderRecord{MountRoot: k.mountRoot, HolderID: k.holderID, ImageRef: h.imageRef, AuthKey: h.authKey, Sequence: h.sequence})
		}
	}
	workDir := img.workDir
	d.mu.Unlock()

	slices.SortFunc(records, func(a, b holderRecord) int {
		return cmp.Or(cmp.Compare(a.MountRoot, b.MountRoot), cmp.Compare(a.HolderID, b.HolderID))
	})
	return writeJSON(filepath.Join(workDir, holdersFile), records)
}

// saveHoldersOrWarn is saveHolders for holders the driver dropped. A restarted
// plugin restores a dropped holder it failed to record, and the client's next
// ReconcileImages drops it again.
func (d *Driver) saveHoldersOrWarn(ctx context.Context, img *mountedImage) {
	if err := d.saveHolders(img); err != nil {
		slog.WarnContext(ctx, "Failed to record image holders",
			slog.String("provider", d.name),
			slog.String("digest", img.meta.digest),
			slog.Any("err", err))
	}
}

// saveUnknownRootsOrWarn records img.unknownRoots in its image.json without
// holding d.mu across disk I/O, so they survive a restart.
func (d *Driver) saveUnknownRootsOrWarn(ctx context.Context, img *mountedImage) {
	if img == nil {
		return
	}
	pl := d.persistLock(img.key)
	pl.Lock()
	defer pl.Unlock()

	d.mu.Lock()
	if img.evicted || d.images[img.key] != img {
		d.mu.Unlock()
		return
	}
	unknown := rootList(img.unknownRoots)
	workDir := img.workDir
	digest := img.meta.digest
	d.mu.Unlock()

	meta, err := readImageMetadata(workDir)
	if err == nil {
		meta.UnknownRoots = unknown
		err = writeImageMetadata(workDir, meta)
	}
	if err != nil {
		slog.WarnContext(ctx, "Failed to record the mount roots with unknown holders",
			slog.String("provider", d.name),
			slog.String("digest", digest),
			slog.Any("err", err))
	}
}

// readHolderRecords reads the holders recorded in dir. A missing file means
// no holders.
func readHolderRecords(dir string) ([]holderRecord, error) {
	var records []holderRecord
	err := readJSON(filepath.Join(dir, holdersFile), &records)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	return records, err
}

// restoreImageLocked adds the image that meta describes to the driver,
// with no holders. Mounts still present in liveMounts are not marked stale.
func (d *Driver) restoreImageLocked(meta *persistedImage, liveMounts []mountInfo) *mountedImage {
	imageKey := CanonicalImageRef(meta.ImageRef, meta.Digest)
	workDir := d.imageWorkDir(imageKey)
	manifestDigest := meta.ManifestDigest
	if manifestDigest == "" {
		manifestDigest = meta.Digest
	}
	resolved := &resolvedImageMeta{
		digest:         meta.Digest,
		manifestDigest: manifestDigest,
		config:         meta.Config,
		diffIDs:        meta.DiffIDs,
		layerDigests:   meta.LayerDigests,
	}
	img := &mountedImage{
		key:           imageKey,
		imageRef:      meta.ImageRef,
		meta:          resolved,
		providerState: meta.ProviderState,
		layers:        meta.MountDirs,
		workDir:       workDir,
		rootfs:        imageRootfs(workDir, meta.MountDirs),
		remount:       len(meta.MountDirs) > 1 && !isMountPoint(liveMounts, filepath.Join(workDir, rootfsDir)),
		bindRoots:     make(map[string]bool),
		staleRoots:    make(map[string]bool),
	}
	for _, r := range meta.MountRoots {
		img.bindRoots[r] = true
		if !isMountPoint(liveMounts, d.bindDir(r, workDir)) {
			img.staleRoots[r] = true
		}
	}
	d.images[imageKey] = img
	if d.resolvedMeta[meta.ImageRef] == nil {
		d.resolvedMeta[meta.ImageRef] = resolved
	}
	return img
}

// restoreImages takes over the images and holders recorded in the work dir,
// as a restarted plugin. It drops the holders under mount roots the driver
// does not serve. It starts the idle timer of each image with no holders, or
// removes the image when the idle TTL is zero. It keeps an image whose
// holders it cannot read until a ReconcileImages under each mount root the
// image is bound under.
func (d *Driver) restoreImages(ctx context.Context) error {
	entries, err := os.ReadDir(d.workDir)
	if err != nil {
		return fmt.Errorf("listing work dir %s: %w", d.workDir, err)
	}
	liveMounts := d.readMountInfo()
	type teardown struct {
		img *mountedImage
		op  *imageOp
	}
	var idle []teardown
	var saveUnknown []*mountedImage
	d.mu.Lock()
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		dir := filepath.Join(d.workDir, entry.Name())
		meta, err := readImageMetadata(dir)
		if err == nil && d.imageWorkDir(CanonicalImageRef(meta.ImageRef, meta.Digest)) != dir {
			err = fmt.Errorf("image.json is for digest %s", meta.Digest)
		}
		if err != nil {
			// sweepOrphanWorkDirs left it because an unmount failed.
			slog.WarnContext(ctx, "Cannot restore an image work dir",
				slog.String("provider", d.name),
				slog.String("workDir", dir),
				slog.Any("err", err))
			continue
		}
		img := d.restoreImageLocked(meta, liveMounts)
		records, recordsErr := readHolderRecords(dir)
		if recordsErr != nil {
			slog.WarnContext(ctx, "Cannot restore the holders of an image",
				slog.String("provider", d.name),
				slog.String("digest", meta.Digest),
				slog.Any("err", recordsErr))
		}
		img.unknownRoots = make(map[string]bool)
		for _, r := range meta.UnknownRoots {
			if d.servedRoots[r] {
				img.unknownRoots[r] = true
			}
		}
		if recordsErr != nil {
			for r := range img.bindRoots {
				if d.servedRoots[r] {
					img.unknownRoots[r] = true
				}
			}
		}
		if !slices.Equal(rootList(img.unknownRoots), meta.UnknownRoots) {
			saveUnknown = append(saveUnknown, img)
		}
		for _, r := range records {
			if !d.servedRoots[r.MountRoot] {
				continue
			}
			d.holders[holderKey{mountRoot: r.MountRoot, holderID: r.HolderID}] = holderInfo{imageRef: r.ImageRef, authKey: r.AuthKey, sequence: r.Sequence, imageKey: img.key}
			if d.resolvedMeta[r.ImageRef] == nil {
				d.resolvedMeta[r.ImageRef] = img.meta
			}
		}
		n := d.holderCountLocked(img.key)
		slog.InfoContext(ctx, "Restored image",
			slog.String("provider", d.name),
			slog.String("image", meta.ImageRef),
			slog.String("digest", meta.Digest),
			slog.Int("holders", n))
		if !d.inUseLocked(img) && !d.startIdleTimerLocked(img) {
			idle = append(idle, teardown{img: img, op: d.beginImageTeardownLocked(img)})
		}
	}
	d.mu.Unlock()
	for _, img := range saveUnknown {
		d.saveUnknownRootsOrWarn(ctx, img)
	}
	for _, t := range idle {
		d.finishImageTeardown(ctx, t.img, t.op)
	}
	if d.selfRenewal > 0 {
		d.triggerSelfRenewal()
	}
	return nil
}

// ErrUnavailable reports that ReconcileImages or SetCredentials cannot
// complete now and the caller should retry.
var ErrUnavailable = errors.New("provider is temporarily unavailable")

// ReconcileImages replaces the driver's holders under mountRoot with the
// holders holderIDs names, which the client's surviving workloads need.
// Holders under other mount roots stay. snapshotSequence is the client's
// sequence when it listed holderIDs: a holder whose latest PrepareImage had a
// higher sequence stays even if holderIDs does not name it. It keeps each
// holder in holderIDs that it has on an image that is still on disk, and
// drops the rest and returns them as lost. A kept holder on an image with a
// preparation or teardown in flight is dropped if the image is gone when the
// flight ends. It unmounts from mountRoot the images with no holder under it,
// and removes the images that no holder uses. If a layer stat fails with
// anything but not-exist or ENOTCONN, it changes no holders and returns an
// error wrapping ErrUnavailable. A holder whose PrepareImage has not added it
// yet is not lost. It returns ErrClosed after Close.
func (d *Driver) ReconcileImages(ctx context.Context, mountRoot string, holderIDs []string, snapshotSequence int64) (*client.ReconcileResult, error) {
	if mountRoot == "" {
		return nil, errors.New("mount root is required")
	}
	if snapshotSequence <= 0 {
		return nil, fmt.Errorf("snapshot sequence %d must be positive", snapshotSequence)
	}
	for _, id := range holderIDs {
		if id == "" {
			return nil, errors.New("holder ID cannot be empty")
		}
	}
	if !d.servedRoots[mountRoot] {
		return nil, fmt.Errorf("mount root %s is not served: %w", mountRoot, client.ErrNotSupported)
	}
	res := &client.ReconcileResult{}
	kept := make(map[holderKey]bool)

	// Stat the layers without d.mu, since a provider's mount can hang.
	toStat := make(map[*mountedImage][]string)
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return nil, ErrClosed
	}
	for _, id := range holderIDs {
		if h, ok := d.holders[holderKey{mountRoot: mountRoot, holderID: id}]; ok {
			if img := d.images[h.imageKey]; img != nil {
				toStat[img] = slices.Clone(img.layers)
			}
		}
	}
	d.mu.Unlock()
	onDisk := make(map[*mountedImage]bool, len(toStat))
	for img, layers := range toStat {
		ok, err := d.checkLayers(layers)
		if err != nil {
			return nil, fmt.Errorf("checking the layers of image %s: %v: %w", img.meta.digest, err, ErrUnavailable)
		}
		onDisk[img] = ok
	}

	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return nil, ErrClosed
	}
	for _, id := range holderIDs {
		key := holderKey{mountRoot: mountRoot, holderID: id}
		if kept[key] || d.pending[key] > 0 {
			continue
		}
		h, ok := d.holders[key]
		if !ok {
			continue
		}
		op, busy := d.ops[h.imageKey]
		if !busy {
			continue
		}
		img := d.images[h.imageKey]
		if exists, statted := onDisk[img]; op.repreparing || (img != nil && statted && !exists) {
			d.mu.Unlock()
			return nil, fmt.Errorf("image %s is in flight: %w", h.imageKey, ErrUnavailable)
		}
	}
	var prevWinners map[string]authScope
	if d.authRefreshHook != nil && d.selfRenewal == 0 {
		prevWinners = make(map[string]authScope, len(d.images))
		for imageKey := range d.images {
			prevWinners[imageKey] = d.credsScopeLocked(imageKey)
		}
	}
	changedImgs := make(map[*mountedImage]bool)
	for _, id := range holderIDs {
		key := holderKey{mountRoot: mountRoot, holderID: id}
		if kept[key] {
			continue
		}
		h, ok := d.holders[key]
		if !ok {
			if d.pending[key] == 0 {
				res.LostHolders = append(res.LostHolders, client.LostHolder{HolderID: id, Message: "the plugin has no record of the holder"})
			}
			continue
		}
		if _, busy := d.ops[h.imageKey]; busy {
			kept[key] = true
			continue
		}
		img := d.images[h.imageKey]
		// PrepareImage checked the layers of an image that added the holder
		// after the stat.
		if exists, statted := onDisk[img]; img == nil || (statted && !exists) {
			res.LostHolders = append(res.LostHolders, client.LostHolder{HolderID: id, Message: "the image is gone from disk"})
			// The driver drops a lost holder, whatever its sequence.
			delete(d.holders, key)
			d.touchCredsLocked(authScope{mountRoot: mountRoot, authKey: h.authKey})
			if img != nil {
				changedImgs[img] = true
			}
			continue
		}
		kept[key] = true
		stopIdleTimer(img)
	}
	for key, h := range d.holders {
		// A holder with a higher sequence than the snapshot was added by a
		// PrepareImage that the client started after it listed holderIDs.
		if key.mountRoot == mountRoot && !kept[key] && h.sequence <= snapshotSequence {
			delete(d.holders, key)
			d.touchCredsLocked(authScope{mountRoot: mountRoot, authKey: h.authKey})
			if img := d.images[h.imageKey]; img != nil {
				changedImgs[img] = true
			}
		}
	}
	res.MaxSequence = d.maxSequenceLocked(mountRoot)
	slog.InfoContext(ctx, "Reconciled image holders",
		slog.String("provider", d.name),
		slog.String("mountRoot", mountRoot),
		slog.Int("holders", len(kept)),
		slog.Int("lost", len(res.LostHolders)))

	type pending struct {
		img *mountedImage
		op  *imageOp
	}
	var orphans, unbinds []pending
	var unknownImgs []*mountedImage
	for imageKey, img := range d.images {
		// holderIDs names every holder under mountRoot.
		unknown := img.unknownRoots[mountRoot]
		delete(img.unknownRoots, mountRoot)
		if _, busy := d.ops[imageKey]; busy {
			// Defer persistence and unbind to the in-flight op so
			// ReconcileImages does not block on another mount root's operation
			// and zero-holder binds under mountRoot are not leaked.
			if unknown {
				img.pendingUnknownSave = true
			}
			if img.bindRoots[mountRoot] && d.rootHolderCountLocked(mountRoot, imageKey) == 0 {
				if img.pendingUnbinds == nil {
					img.pendingUnbinds = make(map[string]bool)
				}
				img.pendingUnbinds[mountRoot] = true
			}
			continue
		}
		if unknown {
			unknownImgs = append(unknownImgs, img)
		}
		if !d.inUseLocked(img) {
			delete(changedImgs, img)
			orphans = append(orphans, pending{img: img, op: d.beginImageTeardownLocked(img)})
			continue
		}
		if img.bindRoots[mountRoot] && d.rootHolderCountLocked(mountRoot, imageKey) == 0 {
			unbinds = append(unbinds, pending{img: img, op: d.beginOpLocked(imageKey)})
		}
	}
	d.notifyDrainedLocked()
	unbindRoots := make([][]string, len(unbinds))
	for i, u := range unbinds {
		unbindRoots[i] = slices.DeleteFunc(rootList(u.img.bindRoots), func(r string) bool { return r == mountRoot })
	}
	d.mu.Unlock()

	for img := range changedImgs {
		d.saveHoldersOrWarn(ctx, img)
	}
	for _, img := range unknownImgs {
		d.saveUnknownRootsOrWarn(ctx, img)
	}
	unbindErrs := make([]error, len(unbinds))
	for i, u := range unbinds {
		unbindErrs[i] = d.unbindRootfs(u.img, mountRoot, unbindRoots[i])
	}
	for _, o := range orphans {
		d.finishImageTeardown(ctx, o.img, o.op)
	}

	d.mu.Lock()
	var idle []pending
	for i, u := range unbinds {
		if err := unbindErrs[i]; err != nil {
			slog.WarnContext(ctx, "Failed to unmount an image from a mount root",
				slog.String("provider", d.name),
				slog.String("digest", u.img.meta.digest),
				slog.String("mountRoot", mountRoot),
				slog.Any("err", err))
		} else {
			delete(u.img.bindRoots, mountRoot)
			delete(u.img.staleRoots, mountRoot)
		}
		d.drainPendingUnbindsLocked(context.WithoutCancel(ctx), u.img.key)
		d.endOpLocked(u.img.key, u.op)
		// A ReconcileImages under another mount root may have cleared the
		// image's last unknown root during the unbind.
		if !d.closed && d.images[u.img.key] == u.img && !d.inUseLocked(u.img) && !d.startIdleTimerLocked(u.img) {
			idle = append(idle, pending{img: u.img, op: d.beginImageTeardownLocked(u.img)})
		}
	}
	type failover struct {
		scope    authScope
		imageKey string
	}
	var failovers []failover
	if !d.closed && len(prevWinners) > 0 {
		for imageKey, prevWinner := range prevWinners {
			if d.images[imageKey] != nil && d.holderCountLocked(imageKey) > 0 {
				if newWinner := d.credsScopeLocked(imageKey); newWinner != (authScope{}) && newWinner != prevWinner {
					failovers = append(failovers, failover{scope: newWinner, imageKey: imageKey})
				}
			}
		}
	}
	d.mu.Unlock()
	for _, t := range idle {
		d.finishImageTeardown(ctx, t.img, t.op)
	}
	for _, f := range failovers {
		d.pushImageCreds(ctx, f.scope, f.imageKey)
	}
	return res, nil
}

// drainPendingUnbindsLocked processes deferred reconcile unbinds and unknown
// root metadata updates recorded while the caller held d.ops[imageKey]. Caller
// holds d.mu and owns d.ops[imageKey]; d.mu may be released across mount I/O.
func (d *Driver) drainPendingUnbindsLocked(ctx context.Context, imageKey string) {
	for {
		if d.closed {
			return
		}
		img := d.images[imageKey]
		if img == nil || img.evicted {
			return
		}
		saveUnknown := img.pendingUnknownSave
		img.pendingUnknownSave = false
		var toUnbind []string
		for r := range img.pendingUnbinds {
			delete(img.pendingUnbinds, r)
			if img.bindRoots[r] && !img.unknownRoots[r] && d.rootHolderCountLocked(r, imageKey) == 0 {
				toUnbind = append(toUnbind, r)
			}
		}
		if !saveUnknown && len(toUnbind) == 0 {
			return
		}
		slices.Sort(toUnbind)
		for _, r := range toUnbind {
			if d.closed || d.images[imageKey] != img || img.evicted {
				return
			}
			if !img.bindRoots[r] || img.unknownRoots[r] || d.rootHolderCountLocked(r, imageKey) > 0 {
				continue
			}
			remaining := slices.DeleteFunc(rootList(img.bindRoots), func(root string) bool { return root == r })
			d.mu.Unlock()
			if saveUnknown {
				d.saveUnknownRootsOrWarn(ctx, img)
				saveUnknown = false
			}
			err := d.unbindRootfs(img, r, remaining)
			d.mu.Lock()
			if err != nil {
				slog.WarnContext(ctx, "Failed to unmount an image from a mount root",
					slog.String("provider", d.name),
					slog.String("digest", img.meta.digest),
					slog.String("mountRoot", r),
					slog.Any("err", err))
			} else {
				delete(img.bindRoots, r)
				delete(img.staleRoots, r)
			}
		}
		if saveUnknown {
			d.mu.Unlock()
			d.saveUnknownRootsOrWarn(ctx, img)
			d.mu.Lock()
		}
	}
}

// dropImagelessHoldersLocked drops the holders on the image imageKey when the
// driver has no image for it. A flight on imageKey calls it when it ends,
// since ReconcileImages keeps holders on an image in flight without checking
// it.
func (d *Driver) dropImagelessHoldersLocked(imageKey string) {
	if _, ok := d.images[imageKey]; ok {
		return
	}
	for k, h := range d.holders {
		if h.imageKey == imageKey {
			delete(d.holders, k)
			d.touchCredsLocked(authScope{mountRoot: k.mountRoot, authKey: h.authKey})
		}
	}
}

// prepareWorkDir creates the work dir, records workDirLayoutVersion and the
// work dir generation in it, and restores the images and holders recorded
// there. When the recorded version or generation is missing or different, a
// plugin with another layout or generation wrote the directories, so it
// removes them with their mounts, including those workloads may still use.
// If it cannot remove one, it returns an error and records nothing, so the
// next start tries again. When both match, it removes the image directories
// without a readable image.json for their image key, which a plugin that
// crashed while preparing an image left.
func (d *Driver) prepareWorkDir(ctx context.Context) error {
	if err := os.MkdirAll(d.workDir, 0o755); err != nil {
		return fmt.Errorf("creating work dir %s: %w", d.workDir, err)
	}
	want := workDirLayoutVersion
	if d.workDirGeneration != "" {
		want += "\n" + d.workDirGeneration
	}
	versionPath := filepath.Join(d.workDir, workDirVersionFile)
	got, err := os.ReadFile(versionPath)
	if err == nil && strings.TrimSpace(string(got)) == want {
		// restoreImages warns about each directory the sweep left.
		_, _ = d.sweepOrphanWorkDirs(ctx, false)
		return d.restoreImages(ctx)
	}
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("reading work dir version %s: %w", versionPath, err)
	}
	slog.InfoContext(ctx, "Clearing a work dir from another layout version or generation",
		slog.String("workDir", d.workDir),
		slog.String("found", strings.TrimSpace(string(got))),
		slog.String("want", want))
	n, err := d.sweepOrphanWorkDirs(ctx, true)
	if n > 0 {
		slog.WarnContext(ctx, "Removed image work dirs from another layout version or generation, with mounts workloads may still use",
			slog.String("provider", d.name),
			slog.Int("dirs", n))
	}
	if err != nil {
		return fmt.Errorf("clearing work dir %s: %w", d.workDir, err)
	}
	if err := writeFileAtomic(versionPath, []byte(want+"\n"), 0o644); err != nil {
		return fmt.Errorf("writing work dir version %s: %w", versionPath, err)
	}
	return nil
}

// sweepOrphanWorkDirs removes the image directories under the work dir, with
// the bind mounts and provider state their image.json lists: all of them, or only
// those without a readable image.json for their image key. It returns how many
// it removed, and an error naming those it could not remove.
func (d *Driver) sweepOrphanWorkDirs(ctx context.Context, all bool) (int, error) {
	entries, err := os.ReadDir(d.workDir)
	if err != nil {
		return 0, fmt.Errorf("listing work dir %s: %w", d.workDir, err)
	}
	n := 0
	var errs []error
	for _, entry := range entries {
		dir := filepath.Join(d.workDir, entry.Name())
		if !entry.IsDir() {
			continue
		}
		mounted := &MountedLayers{}
		var roots []string
		meta, err := readImageMetadata(dir)
		if err == nil {
			if !all && d.imageWorkDir(CanonicalImageRef(meta.ImageRef, meta.Digest)) == dir {
				continue
			}
			mounted.ProviderState = meta.ProviderState
			roots = meta.MountRoots
		} else {
			roots = d.mountRoots
		}
		// teardownWorkDir logs why it leaves a directory.
		d.teardownWorkDir(ctx, "", dir, mounted, roots)
		if _, err := os.Lstat(dir); !errors.Is(err, os.ErrNotExist) {
			errs = append(errs, fmt.Errorf("image work dir %s remains", dir))
			continue
		}
		n++
		slog.InfoContext(ctx, "Removed an orphaned image work dir",
			slog.String("provider", d.name),
			slog.String("workDir", dir))
	}
	return n, errors.Join(errs...)
}
