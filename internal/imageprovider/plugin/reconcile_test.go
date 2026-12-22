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
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-containerregistry/pkg/authn"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	imageprovider "go.ate.dev/substrate/api/imageprovider/v1preview"
	"go.ate.dev/substrate/internal/imageprovider/client"
)

// restartDriver returns a new driver on d's work dir, mount roots,
// snapshotter and mounts, started as a restarted plugin would be.
func restartDriver(t *testing.T, d *Driver, snap *fakeProvider, opts ...Option) *Driver {
	t.Helper()
	_ = d.Close()
	base := append(snap.options(),
		WithWorkDir(d.workDir),
		WithMountRoots(d.mountRoots...),
		WithMounter(d.mounter),
		WithImageResolver(staticResolver(testDiffIDs)),
		WithAuthRefresh(imageprovider.AuthRefresh_AUTH_REFRESH_NOT_NEEDED),
	)
	opts = append(base, opts...)
	nd, err := NewDriver(d.name, opts...)
	if err != nil {
		t.Fatalf("NewDriver: %v", err)
	}
	t.Cleanup(func() { _ = nd.Close() })
	if err := nd.prepareWorkDir(t.Context()); err != nil {
		t.Fatalf("prepareWorkDir: %v", err)
	}
	// A restarted plugin holds no credentials until the client sets them.
	setCreds(t, nd, rootA(nd), testAuthKey, testAuth, 1)
	setCreds(t, nd, rootB(nd), testAuthKey, testAuth, 1)
	return nd
}

// testSnapshot is the snapshot sequence of reconcile. The test helpers add
// holders with sequence 0, so it drops every holder that holderIDs does not
// name.
const testSnapshot = 1

func reconcile(t *testing.T, d *Driver, mountRoot string, holderIDs ...string) *client.ReconcileResult {
	t.Helper()
	res, err := d.ReconcileImages(t.Context(), mountRoot, holderIDs, testSnapshot)
	if err != nil {
		t.Fatalf("ReconcileImages(%s): %v", mountRoot, err)
	}
	return res
}

func lostIDs(res *client.ReconcileResult) []string {
	var ids []string
	for _, h := range res.LostHolders {
		ids = append(ids, h.HolderID)
	}
	return ids
}

func imageRoots(t *testing.T, d *Driver, ref string) []string {
	t.Helper()
	meta, err := readImageMetadata(workDirOf(d, ref))
	if err != nil {
		t.Fatal(err)
	}
	return meta.MountRoots
}

// A restarted plugin restores its holders at startup, and serves them before
// any ReconcileImages.
func TestDriverRestoresHolders(t *testing.T) {
	d, snap := newTestDriver(t, WithIdleTTL(0))
	const ref, idle = "example.com/app:v1", "example.com/idle:v1"
	res := prepare(t, d, ref, "a")
	prepareIn(t, d, rootB(d), ref, "b")
	prepare(t, d, idle, "i")
	release(t, d, "i")

	nd := restartDriver(t, d, snap, WithIdleTTL(0))
	if !nd.hasHolder(rootA(nd), "a") || !nd.hasHolder(rootB(nd), "b") {
		t.Error("restarted plugin did not restore its holders")
	}
	if _, err := nd.PrepareImage(t.Context(), rootA(nd), &client.PrepareRequest{ImageRef: ref, HolderID: "a", AuthKey: "other"}); !errors.Is(err, ErrHolderConflict) {
		t.Errorf("PrepareImage of a restored holder with another auth key = %v, want ErrHolderConflict", err)
	}
	if got := prepare(t, nd, ref, "a"); got.Rootfs.Dir != res.Rootfs.Dir || mounts(nd).source(got.Rootfs.Dir) == "" {
		t.Errorf("retry of a restored holder returned %s, want %s mounted", got.Rootfs.Dir, res.Rootfs.Dir)
	}

	releaseIn(t, nd, rootB(nd), "b")
	release(t, nd, "a")
	if exists(workDirOf(nd, ref)) || mounts(nd).source(res.Rootfs.Dir) != "" {
		t.Error("image still mounted after its restored holders were released")
	}
}

// ReconcileImages keeps the holders a client still holds, and reports the
// ones it cannot restore.
func TestDriverReconcileAfterRestart(t *testing.T) {
	d, snap := newTestDriver(t, WithIdleTTL(0))
	const used, unused = "example.com/used:v1", "example.com/unused:v1"
	usedRes := prepare(t, d, used, "u1")
	prepare(t, d, used, "u2")
	unusedRes := prepare(t, d, unused, "x")

	nd := restartDriver(t, d, snap, WithIdleTTL(0))
	res := reconcile(t, nd, rootA(nd), "u1", "u2", "n")
	if got, want := lostIDs(res), []string{"n"}; !slices.Equal(got, want) {
		t.Errorf("lost holders = %v, want %v", got, want)
	}
	if exists(workDirOf(nd, unused)) || mounts(nd).source(unusedRes.Rootfs.Dir) != "" {
		t.Error("an image no workload uses is still mounted")
	}
	if got := len(snap.removed()); got != 2 {
		t.Errorf("removed %d snapshots, want the 2 views of the unused image", got)
	}
	if mounts(nd).source(usedRes.Rootfs.Dir) == "" {
		t.Error("the image a workload uses lost its bind mount")
	}

	views := snap.views()
	got := prepare(t, nd, used, "u3")
	viewsAfter := snap.views()
	if viewsAfter != views {
		t.Errorf("PrepareImage of a restored image made %d View calls, want 0", viewsAfter-views)
	}
	if got.Config == nil || got.ImageDigest != digestOf(used) || got.Rootfs.Dir != usedRes.Rootfs.Dir {
		t.Errorf("PrepareImage of a restored image = %+v, want its config, digest and rootfs", got)
	}

	// Two restored holders and the new one.
	for _, id := range []string{"u1", "u2", "u3"} {
		release(t, nd, id)
	}
	if exists(workDirOf(nd, used)) {
		t.Error("work dir still exists after the last holder was released")
	}
}

// After a restart, the plugin lists the auth keys of the restored holders
// until the client sets their credentials.
func TestDriverRestartNeedsCredentials(t *testing.T) {
	required := []Option{
		WithAuthRefresh(imageprovider.AuthRefresh_AUTH_REFRESH_REQUIRED),
		WithAuthRefreshHook(func(context.Context, string, string, *client.AuthConfig) error { return nil }),
	}
	d, snap := newTestDriver(t, required...)
	prepare(t, d, "example.com/app:v1", "a")
	setCreds(t, d, rootB(d), "other", testAuth, 1)
	if _, err := d.PrepareImage(t.Context(), rootB(d), &client.PrepareRequest{ImageRef: "example.com/app:v1", HolderID: "b", AuthKey: "other"}); err != nil {
		t.Fatal(err)
	}
	if _, err := d.PrepareImage(t.Context(), rootB(d), &client.PrepareRequest{ImageRef: "example.com/public:v1", HolderID: "c"}); err != nil {
		t.Fatal(err)
	}
	if got := authKeysNeeding(d); len(got) != 0 {
		t.Errorf("auth keys needing credentials before a restart = %q, want none", got)
	}

	nd := restartDriver(t, d, snap, required...)
	// restartDriver sets the credentials of testAuthKey. An anonymous
	// holder needs none.
	if got, want := authKeysNeeding(nd), []string{rootB(nd) + " other"}; !slices.Equal(got, want) {
		t.Errorf("auth keys needing credentials after a restart = %q, want %q", got, want)
	}
	setCreds(t, nd, rootB(nd), "other", testAuth, 2)
	if got := authKeysNeeding(nd); len(got) != 0 {
		t.Errorf("auth keys needing credentials after SetCredentials = %q, want none", got)
	}
}

// A holder on an image whose layers are gone is lost, even if it is newer
// than the snapshot.
func TestDriverReconcileLosesMissingImage(t *testing.T) {
	d, snap := newTestDriver(t)
	const ref = "example.com/app:v1"
	if _, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: ref, HolderID: "a", AuthKey: testAuthKey, Sequence: testSnapshot + 1}); err != nil {
		t.Fatal(err)
	}
	nd := restartDriver(t, d, snap)
	if err := os.RemoveAll(snap.mountDirs[ComputeChainIDs(testDiffIDs)[0].ChainID]); err != nil {
		t.Fatal(err)
	}
	res := reconcile(t, nd, rootA(nd), "a")
	if got, want := lostIDs(res), []string{"a"}; !slices.Equal(got, want) {
		t.Errorf("lost holders = %v, want %v", got, want)
	}
	if nd.hasHolder(rootA(nd), "a") || exists(workDirOf(nd, ref)) {
		t.Error("plugin still holds a lost holder or its image")
	}
	if _, err := nd.ReconcileImages(t.Context(), rootA(nd), []string{"a", ""}, testSnapshot); err == nil {
		t.Error("ReconcileImages with empty holder ID succeeded, want error")
	}
}

// A restarted plugin keeps an image whose holders it cannot read, even with
// no idle TTL, until a ReconcileImages under each mount root it is bound
// under. A ReconcileImages under one of them unbinds only that one, and a
// release under one does not unbind it.
func TestDriverRestoreKeepsImageWithUnreadableHolders(t *testing.T) {
	const ref = "example.com/app:v1"
	for _, tc := range []struct {
		name  string
		roots int
		// release prepares and releases a holder under the first mount root
		// before any ReconcileImages.
		release bool
	}{
		{name: "one mount root", roots: 1},
		{name: "two mount roots", roots: 2},
		{name: "release under an unknown mount root", roots: 2, release: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, snap := newTestDriver(t)
			roots := d.mountRoots[:tc.roots]
			for _, r := range roots {
				prepareIn(t, d, r, ref, "a")
			}
			if err := os.WriteFile(filepath.Join(workDirOf(d, ref), holdersFile), []byte("{"), 0o600); err != nil {
				t.Fatal(err)
			}
			nd := restartDriver(t, d, snap, WithIdleTTL(0))
			if tc.release {
				prepareIn(t, nd, roots[0], ref, "new")
				releaseIn(t, nd, roots[0], "new")
			}
			for i, r := range roots {
				if !exists(workDirOf(nd, ref)) {
					t.Fatalf("image removed before a ReconcileImages under %s", r)
				}
				if got := imageRoots(t, nd, ref); !slices.Equal(got, roots[i:]) {
					t.Errorf("image bound under %v before a ReconcileImages under %s, want %v", got, r, roots[i:])
				}
				if got, want := lostIDs(reconcile(t, nd, r, "a")), []string{"a"}; !slices.Equal(got, want) {
					t.Errorf("lost holders under %s = %v, want %v", r, got, want)
				}
			}
			if exists(workDirOf(nd, ref)) {
				t.Error("ReconcileImages under every mount root kept an image with no holders")
			}
		})
	}
}

// ReconcileImages clears its mount root from the unknown roots of an image in
// flight too, so the image goes with its last holder.
func TestDriverReconcileClearsUnknownRootOfBusyImage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const ref = "example.com/app:v1"
		d, snap := newTestDriver(t)
		prepare(t, d, ref, "a")
		if err := os.WriteFile(filepath.Join(workDirOf(d, ref), holdersFile), []byte("{"), 0o600); err != nil {
			t.Fatal(err)
		}
		nd := restartDriver(t, d, snap, WithIdleTTL(0))
		block := make(chan struct{})
		bindB := nd.bindDir(rootB(nd), workDirOf(nd, ref))
		mounts(nd).unmountHook = func(target string) {
			if target == bindB {
				<-block
			}
		}
		prepared := make(chan error, 1)
		go func() {
			_, err := nd.PrepareImage(t.Context(), rootB(nd), &client.PrepareRequest{ImageRef: ref, HolderID: "b", AuthKey: testAuthKey})
			prepared <- err
		}()
		synctest.Wait()
		reconcile(t, nd, rootA(nd))
		close(block)
		if err := <-prepared; err != nil {
			t.Fatalf("PrepareImage: %v", err)
		}
		releaseIn(t, nd, rootB(nd), "b")
		if exists(workDirOf(nd, ref)) {
			t.Error("image kept after its last holder, with no unknown mount roots left")
		}
	})
}

// Preparing an image again after its layers vanished keeps its unknown
// mount roots and binds it under them again.
func TestDriverReprepareKeepsUnknownRoots(t *testing.T) {
	const ref = "example.com/app:v1"
	d, snap := newTestDriver(t)
	prepare(t, d, ref, "a")
	if err := os.WriteFile(filepath.Join(workDirOf(d, ref), holdersFile), []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	nd := restartDriver(t, d, snap, WithIdleTTL(0))
	if err := os.RemoveAll(snap.mountDirs[ComputeChainIDs(testDiffIDs)[0].ChainID]); err != nil {
		t.Fatal(err)
	}
	prepareIn(t, nd, rootB(nd), ref, "b")
	releaseIn(t, nd, rootB(nd), "b")
	if !exists(workDirOf(nd, ref)) {
		t.Fatal("image removed with unknown holders under another mount root")
	}
	if got, want := imageRoots(t, nd, ref), []string{rootA(nd)}; !slices.Equal(got, want) {
		t.Errorf("image bound under %v, want %v", got, want)
	}
	meta, err := readImageMetadata(workDirOf(nd, ref))
	if want := []string{rootA(nd)}; err != nil || !slices.Equal(meta.UnknownRoots, want) {
		t.Errorf("image.json unknown roots = %v, %v; want %v", meta.UnknownRoots, err, want)
	}
}

// An unbind that ends after a ReconcileImages under another mount root
// cleared the image's last unknown root removes the image.
func TestDriverReconcileUnbindRemovesImageWithoutUnknownRoots(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const ref = "example.com/app:v1"
		d, snap := newTestDriver(t)
		prepare(t, d, ref, "a")
		prepareIn(t, d, rootB(d), ref, "b")
		if err := os.WriteFile(filepath.Join(workDirOf(d, ref), holdersFile), []byte("{"), 0o600); err != nil {
			t.Fatal(err)
		}
		nd := restartDriver(t, d, snap, WithIdleTTL(0))
		block := make(chan struct{})
		bindB := nd.bindDir(rootB(nd), workDirOf(nd, ref))
		mounts(nd).unmountHook = func(target string) {
			if target == bindB {
				<-block
			}
		}
		done := make(chan struct{})
		go func() {
			reconcile(t, nd, rootB(nd))
			close(done)
		}()
		synctest.Wait()
		reconcile(t, nd, rootA(nd))
		close(block)
		<-done
		if exists(workDirOf(nd, ref)) {
			t.Error("image kept with no holders and no unknown mount roots")
		}
	})
}

// The mount roots with unknown holders survive another restart, after the
// driver recorded its holders again.
func TestDriverKeepsUnknownRootsAcrossRestarts(t *testing.T) {
	const ref = "example.com/app:v1"
	d, snap := newTestDriver(t)
	prepare(t, d, ref, "a")
	if err := os.WriteFile(filepath.Join(workDirOf(d, ref), holdersFile), []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	nd := restartDriver(t, d, snap, WithIdleTTL(0))
	prepareIn(t, nd, rootB(nd), ref, "b")
	nd = restartDriver(t, nd, snap, WithIdleTTL(0))
	releaseIn(t, nd, rootB(nd), "b")
	if !exists(workDirOf(nd, ref)) {
		t.Fatal("image removed with holders it could not read under another mount root")
	}
	if got, want := imageRoots(t, nd, ref), []string{rootA(nd)}; !slices.Equal(got, want) {
		t.Errorf("image bound under %v, want %v", got, want)
	}
	reconcile(t, nd, rootA(nd), "a")
	if exists(workDirOf(nd, ref)) {
		t.Error("ReconcileImages kept an image with no holders")
	}
}

// A layer stat that fails with anything but not-exist fails ReconcileImages
// with ErrUnavailable, and changes no holders.
func TestDriverReconcileStatError(t *testing.T) {
	var statFails atomic.Bool
	d, _ := newTestDriver(t, WithIdleTTL(0), withStat(func(name string) (os.FileInfo, error) {
		if statFails.Load() {
			return nil, syscall.EIO
		}
		return os.Stat(name)
	}))
	const app, other = "example.com/app:v1", "example.com/other:v1"
	prepare(t, d, app, "a")
	prepare(t, d, other, "b")

	statFails.Store(true)
	if _, err := d.ReconcileImages(t.Context(), rootA(d), []string{"a"}, testSnapshot); !errors.Is(err, ErrUnavailable) {
		t.Errorf("ReconcileImages = %v, want ErrUnavailable", err)
	}
	if !d.hasHolder(rootA(d), "a") || !d.hasHolder(rootA(d), "b") || !exists(workDirOf(d, other)) {
		t.Error("a failed ReconcileImages changed the holders")
	}
	statFails.Store(false)
	if res := reconcile(t, d, rootA(d), "a"); len(res.LostHolders) != 0 || d.hasHolder(rootA(d), "b") {
		t.Errorf("ReconcileImages after the stat recovered lost %v and kept b %v, want a kept and b dropped", res.LostHolders, d.hasHolder(rootA(d), "b"))
	}
}

// ReconcileImages changes only the holders and bind mounts under its mount
// root.
func TestDriverReconcilePerMountRoot(t *testing.T) {
	d, snap := newTestDriver(t, WithIdleTTL(0))
	const shared, onlyB = "example.com/shared:v1", "example.com/only-b:v1"
	sharedA := prepareIn(t, d, rootA(d), shared, "a")
	sharedB := prepareIn(t, d, rootB(d), shared, "b")
	onlyBRes := prepareIn(t, d, rootB(d), onlyB, "b2")
	if got, want := imageRoots(t, d, shared), []string{rootA(d), rootB(d)}; !slices.Equal(got, want) {
		t.Errorf("image.json mount roots = %v, want %v", got, want)
	}

	nd := restartDriver(t, d, snap, WithIdleTTL(0))
	reconcile(t, nd, rootA(nd), "a")
	for _, dir := range []string{sharedA.Rootfs.Dir, sharedB.Rootfs.Dir, onlyBRes.Rootfs.Dir} {
		if mounts(nd).source(dir) == "" {
			t.Errorf("%s unmounted by a reconcile of root A", dir)
		}
	}
	if !nd.hasHolder(rootA(nd), "a") || !nd.hasHolder(rootB(nd), "b") || !nd.hasHolder(rootB(nd), "b2") {
		t.Error("reconcile of root A changed the holders")
	}

	// Binding a restored image under another root mounts its overlay again,
	// since the old one may be gone with the old plugin.
	overlays := mounts(nd).overlayCount()
	prepareIn(t, nd, rootA(nd), onlyB, "a2")
	if got := mounts(nd).overlayCount(); got != overlays+1 {
		t.Errorf("overlays mounted = %d, want 1", got-overlays)
	}
	releaseIn(t, nd, rootA(nd), "a2")

	reconcile(t, nd, rootB(nd))
	if mounts(nd).source(sharedB.Rootfs.Dir) != "" || exists(sharedB.Rootfs.Dir) {
		t.Error("shared image still mounted under root B after root B reconciled without it")
	}
	if mounts(nd).source(sharedA.Rootfs.Dir) == "" || !nd.hasHolder(rootA(nd), "a") {
		t.Error("reconcile of root B changed root A")
	}
	if got, want := imageRoots(t, nd, shared), []string{rootA(nd)}; !slices.Equal(got, want) {
		t.Errorf("image.json mount roots = %v, want %v", got, want)
	}
	if exists(workDirOf(nd, onlyB)) || mounts(nd).source(onlyBRes.Rootfs.Dir) != "" {
		t.Error("image only root B used is still mounted after root B reconciled without it")
	}
}

// A restarted plugin binds an image again under a mount root that its
// image.json lists, since the bind mount may be gone.
func TestDriverRebindsStaleMount(t *testing.T) {
	d, snap := newTestDriver(t)
	const ref = "example.com/app:v1"
	res := prepare(t, d, ref, "a")
	_ = d.Close()
	// For example, the plugin crashed between recording the root and binding.
	if err := mounts(d).Unmount(res.Rootfs.Dir); err != nil {
		t.Fatal(err)
	}

	nd := restartDriver(t, d, snap)
	if got := prepare(t, nd, ref, "a"); mounts(nd).source(got.Rootfs.Dir) == "" {
		t.Errorf("PrepareImage returned %s, which is not mounted", got.Rootfs.Dir)
	}
}

// A restored holder keeps its image when its tag resolves to another digest
// after the restart.
func TestDriverRestoredHolderKeepsDigest(t *testing.T) {
	d, snap := newTestDriver(t)
	const ref = "example.com/app:v1"
	res := prepare(t, d, ref, "a")

	nd := restartDriver(t, d, snap)
	// For example, another restored image was prepared with ref after the
	// tag moved.
	nd.mu.Lock()
	nd.resolvedMeta[ref] = &resolvedImageMeta{digest: digestOf("moved"), config: &v1.Config{}, diffIDs: testDiffIDs, layerDigests: testDiffIDs}
	nd.mu.Unlock()
	if got := prepare(t, nd, ref, "a"); got.ImageDigest != res.ImageDigest {
		t.Errorf("retry of a restored holder returned digest %s, want %s", got.ImageDigest, res.ImageDigest)
	}
}

// A preparation that starts while ReconcileImages removes an image keeps its
// own image.
func TestDriverReconcileRacingPrepare(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const orphan, fresh = "example.com/orphan:v1", "example.com/fresh:v1"
		block := make(chan struct{})
		d, _ := newTestDriver(t, WithIdleTTL(time.Hour))
		prepare(t, d, orphan, "o")
		release(t, d, "o")
		// Block the orphan's teardown at its overlay.
		mounts(d).unmountHook = func(target string) {
			if target == filepath.Join(workDirOf(d, orphan), rootfsDir) {
				<-block
			}
		}
		done := make(chan struct{})
		go func() {
			reconcile(t, d, rootA(d))
			close(done)
		}()
		synctest.Wait()

		res := prepare(t, d, fresh, "f")
		close(block)
		<-done
		if !exists(workDirOf(d, fresh)) || mounts(d).source(res.Rootfs.Dir) == "" {
			t.Error("ReconcileImages removed an image prepared while it ran")
		}
	})
}

// ReconcileImages drops a holder the client no longer holds, also on an image
// being prepared again.
func TestDriverReconcileDropsHolderOnBusyImage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		block := make(chan struct{})
		var calls atomic.Int32
		var snap *fakeProvider
		var d *Driver
		d, snap = newTestDriver(t, WithLayerMounter(func(ctx context.Context, env *MountEnv) (*MountedLayers, error) {
			if calls.Add(1) > 1 {
				<-block
			}
			return snap.mountLayers(ctx, env)
		}))
		const ref = "example.com/app:v1"
		prepare(t, d, ref, "old")
		if err := os.RemoveAll(snap.mountDirs[ComputeChainIDs(testDiffIDs)[0].ChainID]); err != nil {
			t.Fatal(err)
		}
		done := make(chan struct{})
		go func() {
			prepare(t, d, ref, "new")
			close(done)
		}()
		synctest.Wait()

		if res := reconcile(t, d, rootA(d), "new"); len(res.LostHolders) != 0 {
			t.Errorf("lost holders = %v, want none", res.LostHolders)
		}
		close(block)
		<-done
		if d.hasHolder(rootA(d), "old") || !d.hasHolder(rootA(d), "new") {
			t.Error("reconcile kept a holder the client no longer holds, or dropped the one it takes")
		}
	})
}

func TestDriverReconcileUnservedMountRoot(t *testing.T) {
	d, _ := newTestDriver(t)
	if _, err := d.ReconcileImages(t.Context(), "/not/served", nil, testSnapshot); !errors.Is(err, client.ErrNotSupported) {
		t.Errorf("ReconcileImages of a mount root the driver does not serve = %v, want ErrNotSupported", err)
	}
}

// A holder that ReconcileImages keeps on an image whose preparation is in
// flight goes away when the preparation fails.
func TestDriverReconcileDuringFailedPrepare(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		block := make(chan struct{})
		d, _ := newTestDriver(t, WithLayerMounter(func(context.Context, *MountEnv) (*MountedLayers, error) {
			<-block
			return nil, errors.New("boom")
		}))
		const ref = "example.com/app:v1"
		done := make(chan error)
		go func() {
			_, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: ref, HolderID: "a", AuthKey: testAuthKey})
			done <- err
		}()
		synctest.Wait()

		if res := reconcile(t, d, rootA(d), "a"); len(res.LostHolders) != 0 {
			t.Errorf("lost holders = %v, want none for a holder in flight", res.LostHolders)
		}
		close(block)
		if err := <-done; err == nil {
			t.Fatal("PrepareImage succeeded, want error")
		}
		if got := holderCount(d, ref); got != 0 {
			t.Fatalf("holders = %d after the preparation failed, want 0", got)
		}
	})
}

// ReconcileImages stats layers without the driver lock, so other calls
// finish while a provider mount hangs.
func TestDriverReconcileStatsWithoutLock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var hang atomic.Bool
		block := make(chan struct{})
		d, _ := newTestDriver(t, withStat(func(name string) (os.FileInfo, error) {
			if hang.Load() {
				<-block
			}
			return os.Stat(name)
		}))
		prepare(t, d, "example.com/app:v1", "a")
		prepare(t, d, "example.com/other:v1", "b")
		hang.Store(true)
		done := make(chan *client.ReconcileResult)
		go func() { done <- reconcile(t, d, rootA(d), "a") }()
		synctest.Wait()

		release(t, d, "b")
		if err := d.probe(t.Context()); err != nil {
			t.Errorf("probe while a stat hangs = %v, want nil", err)
		}
		hang.Store(false)
		close(block)
		if res := <-done; len(res.LostHolders) != 0 || !d.hasHolder(rootA(d), "a") {
			t.Errorf("ReconcileImages = %+v, want holder a kept", res)
		}
	})
}

// ReconcileImages does not take back a holder released while its image is
// torn down.
func TestDriverReconcileDuringTeardown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		block := make(chan struct{})
		d, _ := newTestDriver(t, WithIdleTTL(0))
		const ref = "example.com/app:v1"
		prepare(t, d, ref, "a")
		mounts(d).unmountHook = func(target string) {
			if target == filepath.Join(workDirOf(d, ref), rootfsDir) {
				<-block
			}
		}
		done := make(chan struct{})
		go func() {
			if err := d.ReleaseImage(t.Context(), rootA(d), &client.ReleaseRequest{HolderID: "a"}); err != nil {
				t.Errorf("ReleaseImage(a): %v", err)
			}
			close(done)
		}()
		synctest.Wait()

		if got, want := lostIDs(reconcile(t, d, rootA(d), "a")), []string{"a"}; !slices.Equal(got, want) {
			t.Errorf("lost holders = %v, want %v", got, want)
		}
		close(block)
		<-done
		if got := holderCount(d, ref); got != 0 {
			t.Fatalf("holders = %d after the teardown, want 0", got)
		}
	})
}

func TestDriverPrepareWorkDir(t *testing.T) {
	const ref = "example.com/app:v1"
	for _, tc := range []struct {
		name      string
		version   string
		imageJSON bool
		otherDir  bool
		// unmountFails makes the teardown of the image dir fail.
		unmountFails bool
		wantKept     bool
		wantErr      bool
	}{
		{name: "same version", version: workDirLayoutVersion + "\n", imageJSON: true, wantKept: true},
		{name: "same version without image.json", version: workDirLayoutVersion + "\n"},
		{name: "same version in another image's dir", version: workDirLayoutVersion + "\n", imageJSON: true, otherDir: true},
		{name: "other version", version: "0\n", imageJSON: true},
		{name: "no version", imageJSON: true},
		// The version stays, so the next start tries again.
		{name: "other version with a failed teardown", version: "0\n", imageJSON: true, unmountFails: true, wantKept: true, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, _ := newTestDriver(t)
			imageDir := workDirOf(d, ref)
			if tc.otherDir {
				imageDir = filepath.Join(d.workDir, "image")
			}
			if err := os.MkdirAll(imageDir, 0o755); err != nil {
				t.Fatal(err)
			}
			if tc.imageJSON {
				if err := writeImageMetadata(imageDir, &persistedImage{ImageRef: ref, Digest: digestOf(ref)}); err != nil {
					t.Fatal(err)
				}
			}
			versionPath := filepath.Join(d.workDir, workDirVersionFile)
			if tc.version == "" {
				if err := os.Remove(versionPath); err != nil {
					t.Fatal(err)
				}
			} else if err := os.WriteFile(versionPath, []byte(tc.version), 0o644); err != nil {
				t.Fatal(err)
			}
			if tc.unmountFails {
				mounts(d).unmountErr = errors.New("device busy")
			}
			if err := d.prepareWorkDir(t.Context()); (err != nil) != tc.wantErr {
				t.Fatalf("prepareWorkDir = %v, want error %v", err, tc.wantErr)
			}
			if got := exists(imageDir); got != tc.wantKept {
				t.Errorf("image dir kept = %v, want %v", got, tc.wantKept)
			}
			wantVersion := workDirLayoutVersion + "\n"
			if tc.wantErr {
				wantVersion = tc.version
			}
			got, err := os.ReadFile(filepath.Join(d.workDir, workDirVersionFile))
			if err != nil || string(got) != wantVersion {
				t.Errorf("version file = %q, %v; want %q", got, err, wantVersion)
			}
		})
	}
}

// A restarted plugin with the same work dir generation restores its images,
// and one with another generation unmounts and removes them.
func TestDriverWorkDirGeneration(t *testing.T) {
	const ref = "example.com/app:v1"
	d, snap := newTestDriver(t, WithWorkDirGeneration("a"))
	prepare(t, d, ref, "h")
	nd := restartDriver(t, d, snap, WithWorkDirGeneration("a"))
	if !nd.hasHolder(rootA(nd), "h") || !exists(workDirOf(nd, ref)) {
		t.Fatal("restarted plugin with the same generation did not restore the image")
	}
	nd = restartDriver(t, nd, snap, WithWorkDirGeneration("b"))
	if nd.hasHolder(rootA(nd), "h") || exists(workDirOf(nd, ref)) {
		t.Error("restarted plugin with another generation kept the image")
	}
	if got := mounts(nd).mountPoints(); len(got) != 0 {
		t.Errorf("mounts after a generation change = %v, want none", got)
	}
	got, err := os.ReadFile(filepath.Join(nd.workDir, workDirVersionFile))
	if want := workDirLayoutVersion + "\nb\n"; err != nil || string(got) != want {
		t.Errorf("version file = %q, %v; want %q", got, err, want)
	}
}

func TestNewDriverWorkDirGeneration(t *testing.T) {
	_, err := NewDriver("p", WithMountRoots("/r"), WithLayerMounter(nopLayerMounter), WithWorkDirGeneration("a b"))
	if err == nil || !strings.Contains(err.Error(), "generation") {
		t.Errorf("NewDriver with white space in the work dir generation = %v, want a generation error", err)
	}
}

// ReconcileImages does not report a holder as lost while its PrepareImage
// resolves the image.
func TestDriverReconcileKeepsResolvingHolder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		block := make(chan struct{})
		resolve := staticResolver(testDiffIDs)
		d, _ := newTestDriver(t, WithImageResolver(func(ctx context.Context, ref string, keychain authn.Keychain, auth *client.AuthConfig) (*ResolvedImage, error) {
			<-block
			return resolve(ctx, ref, keychain, auth)
		}))
		done := make(chan error, 1)
		go func() {
			_, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: "example.com/app:v1", HolderID: "x", AuthKey: testAuthKey})
			done <- err
		}()
		synctest.Wait()
		if res := reconcile(t, d, rootA(d), "x"); len(res.LostHolders) != 0 {
			t.Errorf("lost holders = %v while PrepareImage resolves, want none", res.LostHolders)
		}
		close(block)
		if err := <-done; err != nil {
			t.Fatalf("PrepareImage: %v", err)
		}
		if !d.hasHolder(rootA(d), "x") {
			t.Error("no holder after PrepareImage")
		}
	})
}

// A retry of a holder whose reference has no cached resolution resolves
// it again.
func TestDriverRetryWithoutCachedResolution(t *testing.T) {
	d, _ := newTestDriver(t)
	const ref = "example.com/app:v1"
	res := prepare(t, d, ref, "a")
	d.mu.Lock()
	delete(d.resolvedMeta, ref)
	d.mu.Unlock()
	if got := prepare(t, d, ref, "a"); got.ImageDigest != res.ImageDigest {
		t.Errorf("retry returned digest %s, want %s", got.ImageDigest, res.ImageDigest)
	}
}

// A stale bind mount whose unmount fails stays recorded, so a teardown
// still unmounts it.
func TestDriverKeepsStaleMountAfterFailedUnmount(t *testing.T) {
	d, snap := newTestDriver(t)
	const ref = "example.com/app:v1"
	res := prepare(t, d, ref, "a")
	nd := restartDriver(t, d, snap)
	m := mounts(nd)
	m.mu.Lock()
	m.unmountErr, m.unmountErrAt = errors.New("device busy"), res.Rootfs.Dir
	m.mu.Unlock()
	if _, err := nd.PrepareImage(t.Context(), rootA(nd), &client.PrepareRequest{ImageRef: ref, HolderID: "a", AuthKey: testAuthKey}); err == nil {
		t.Fatal("PrepareImage succeeded, want the unmount error")
	}
	if got := imageRoots(t, nd, ref); !slices.Contains(got, rootA(nd)) {
		t.Errorf("image.json roots = %v, want %s kept", got, rootA(nd))
	}
	nd.mu.Lock()
	bound := nd.images[CanonicalImageRef(ref, digestOf(ref))].bindRoots[rootA(nd)]
	nd.mu.Unlock()
	if !bound {
		t.Error("the bind mount under root A is no longer recorded")
	}
}

func TestDriverReconcileAfterClose(t *testing.T) {
	d, _ := newTestDriver(t)
	prepare(t, d, "example.com/app:v1", "a")
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := d.ReconcileImages(t.Context(), rootA(d), nil, testSnapshot); !errors.Is(err, ErrClosed) {
		t.Errorf("ReconcileImages after Close = %v, want ErrClosed", err)
	}
	if !d.hasHolder(rootA(d), "a") {
		t.Error("ReconcileImages after Close dropped a holder")
	}
}

// ReconcileImages keeps a holder it is not given if a PrepareImage with a
// sequence above the snapshot added it, also after a restart.
func TestDriverReconcileFencesNewerHolders(t *testing.T) {
	d, snap := newTestDriver(t)
	const ref = "example.com/app:v1"
	prep := func(d *Driver, holderID string, seq int64) {
		t.Helper()
		if _, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: ref, HolderID: holderID, AuthKey: testAuthKey, Sequence: seq}); err != nil {
			t.Fatalf("PrepareImage(%s): %v", holderID, err)
		}
	}
	prep(d, "old", 5)
	prep(d, "new", 20)
	prep(d, "listed", 5)
	if _, err := d.ReconcileImages(t.Context(), rootA(d), []string{"listed"}, 10); err != nil {
		t.Fatalf("ReconcileImages: %v", err)
	}
	if d.hasHolder(rootA(d), "old") {
		t.Error("ReconcileImages kept an unlisted holder older than the snapshot")
	}
	if !d.hasHolder(rootA(d), "new") || !d.hasHolder(rootA(d), "listed") {
		t.Error("ReconcileImages dropped a listed holder or one newer than the snapshot")
	}

	// The sequence survives a restart.
	nd := restartDriver(t, d, snap)
	if _, err := nd.ReconcileImages(t.Context(), rootA(nd), nil, 19); err != nil {
		t.Fatalf("ReconcileImages after restart: %v", err)
	}
	if !nd.hasHolder(rootA(nd), "new") {
		t.Error("restarted plugin dropped a holder newer than the snapshot")
	}
	if _, err := nd.ReconcileImages(t.Context(), rootA(nd), nil, 20); err != nil {
		t.Fatalf("ReconcileImages after restart: %v", err)
	}
	if nd.hasHolder(rootA(nd), "new") {
		t.Error("restarted plugin kept a holder no newer than the snapshot")
	}
}

func TestDriverReconcileNeedsSnapshotSequence(t *testing.T) {
	d, _ := newTestDriver(t)
	if _, err := d.ReconcileImages(t.Context(), rootA(d), nil, 0); err == nil {
		t.Error("ReconcileImages with snapshot sequence 0 succeeded, want error")
	}
}

// A restarted plugin keeps its holders but none of the credentials.
func TestDriverRestartDropsCredentials(t *testing.T) {
	d, snap := newTestDriver(t)
	const ref = "example.com/app:v1"
	setCreds(t, d, rootA(d), "pod", testAuth, 1)
	if _, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: ref, HolderID: "a", AuthKey: "pod"}); err != nil {
		t.Fatalf("PrepareImage: %v", err)
	}
	nd := restartDriver(t, d, snap)
	if !nd.hasHolder(rootA(nd), "a") {
		t.Fatal("restarted plugin did not restore the holder")
	}
	if _, err := nd.PrepareImage(t.Context(), rootA(nd), &client.PrepareRequest{ImageRef: ref, HolderID: "a", AuthKey: "pod"}); !errors.Is(err, client.ErrCredentialsRequired) {
		t.Errorf("PrepareImage after restart = %v, want ErrCredentialsRequired", err)
	}
	setCreds(t, nd, rootA(nd), "pod", testAuth, 2)
	if _, err := nd.PrepareImage(t.Context(), rootA(nd), &client.PrepareRequest{ImageRef: ref, HolderID: "a", AuthKey: "pod"}); err != nil {
		t.Errorf("PrepareImage after SetCredentials: %v", err)
	}
}

// A disconnected FUSE mount (ENOTCONN) is permanently gone, so ReconcileImages
// reports the holder as lost and tears down the dead image rather than looping
// on ErrUnavailable.
func TestDriverReconcileLosesENOTCONNImage(t *testing.T) {
	var dead atomic.Bool
	d, _ := newTestDriver(t, withStat(func(name string) (os.FileInfo, error) {
		if dead.Load() {
			return nil, syscall.ENOTCONN
		}
		return os.Stat(name)
	}))
	const ref = "example.com/app:v1"
	prepare(t, d, ref, "a")
	dead.Store(true)

	res := reconcile(t, d, rootA(d), "a")
	if got, want := lostIDs(res), []string{"a"}; !slices.Equal(got, want) {
		t.Errorf("lost holders = %v, want %v", got, want)
	}
	if d.hasHolder(rootA(d), "a") || exists(workDirOf(d, ref)) {
		t.Error("driver kept ENOTCONN holder or work dir")
	}
}

// If remountRootfs fails on a restored image, warm.bindRoots still tracks the
// existing bind mount so later teardown unmounts it.
func TestDriverFailedRemountKeepsBindRoot(t *testing.T) {
	d, snap := newTestDriver(t, WithIdleTTL(0))
	const ref = "example.com/app:v1"
	res := prepare(t, d, ref, "a")
	nd := restartDriver(t, d, snap, WithIdleTTL(0))

	mounts(nd).mu.Lock()
	mounts(nd).unmountErr = errors.New("overlay busy")
	mounts(nd).mu.Unlock()
	if _, err := nd.PrepareImage(t.Context(), rootA(nd), &client.PrepareRequest{ImageRef: ref, HolderID: "b", AuthKey: testAuthKey}); err == nil {
		t.Fatal("PrepareImage with failing remount succeeded, want error")
	}
	mounts(nd).mu.Lock()
	mounts(nd).unmountErr = nil
	mounts(nd).mu.Unlock()

	release(t, nd, "a")
	if mounts(nd).source(res.Rootfs.Dir) != "" || exists(workDirOf(nd, ref)) {
		t.Errorf("bind mount or work dir leaked after failed remount: mounts=%v", mounts(nd).mountPoints())
	}
}

// A restored bind mount that is still present in mountinfo is not detached and
// rebound on the first PrepareImage after restart.
func TestDriverRestoreSkipsRebindForLiveMount(t *testing.T) {
	d, snap := newTestDriver(t, WithIdleTTL(0))
	const ref = "example.com/app:v1"
	res := prepare(t, d, ref, "a")
	workDir := workDirOf(d, ref)
	rootfsMount := filepath.Join(workDir, rootfsDir)

	mountInfoPath := filepath.Join(t.TempDir(), "mountinfo")
	mi := "1 0 0:1 / / rw shared:1 - ext4 /dev/root rw\n" +
		"2 1 0:2 / " + rootfsMount + " ro - overlay overlay ro\n" +
		"3 1 0:3 / " + res.Rootfs.Dir + " ro shared:1 - overlay overlay ro\n"
	if err := os.WriteFile(mountInfoPath, []byte(mi), 0o644); err != nil {
		t.Fatal(err)
	}

	nd := restartDriver(t, d, snap, WithIdleTTL(0), WithMountInfoFile(mountInfoPath))
	var unmounted []string
	mounts(nd).unmountHook = func(target string) {
		unmounted = append(unmounted, target)
	}
	overlaysBefore := mounts(nd).overlayCount()
	if got := prepare(t, nd, ref, "b"); got.Rootfs.Dir != res.Rootfs.Dir {
		t.Fatalf("PrepareImage after restore = %q, want %q", got.Rootfs.Dir, res.Rootfs.Dir)
	}
	if len(unmounted) != 0 {
		t.Errorf("PrepareImage unmounted live restored mounts %v, want none", unmounted)
	}
	if mounts(nd).overlayCount() != overlaysBefore {
		t.Errorf("PrepareImage remounted live overlay, want none")
	}
}

// If persisting holders.json fails after bind-mounting under a mount root with
// no other holders, PrepareImage unbinds that mount root instead of leaking it.
func TestDriverPrepareUnbindsOnSaveHoldersFailure(t *testing.T) {
	d, _ := newTestDriver(t, WithIdleTTL(time.Minute))
	const ref = "example.com/app:v1"
	prepare(t, d, ref, "a")
	// Replace holders.json with a directory so rename over it fails.
	holdersPath := filepath.Join(workDirOf(d, ref), holdersFile)
	if err := os.Remove(holdersPath); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(holdersPath, 0o700); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(holdersPath) })

	if _, err := d.PrepareImage(t.Context(), rootB(d), &client.PrepareRequest{ImageRef: ref, HolderID: "b", AuthKey: testAuthKey}); err == nil {
		t.Fatal("PrepareImage with unwritable holders.json succeeded, want error")
	}
	bindB := d.bindDir(rootB(d), workDirOf(d, ref))
	if mounts(d).source(bindB) != "" {
		t.Errorf("bind mount %s leaked after saveHolders failure", bindB)
	}
}

// Close racing with ReconcileImages' layer stat returns ErrClosed without
// modifying holders or tearing down images.
func TestDriverCloseDuringReconcileStat(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entered := make(chan struct{})
		proceed := make(chan struct{})
		var block atomic.Bool
		d, _ := newTestDriver(t, withStat(func(name string) (os.FileInfo, error) {
			if block.CompareAndSwap(true, false) {
				close(entered)
				<-proceed
			}
			return os.Stat(name)
		}))
		const ref = "example.com/app:v1"
		prepare(t, d, ref, "a")
		block.Store(true)
		errc := make(chan error, 1)
		go func() {
			_, err := d.ReconcileImages(t.Context(), rootA(d), []string{"a"}, testSnapshot)
			errc <- err
		}()
		<-entered
		if err := d.Close(); err != nil {
			t.Fatal(err)
		}
		close(proceed)
		if err := <-errc; !errors.Is(err, ErrClosed) {
			t.Errorf("ReconcileImages during Close = %v, want ErrClosed", err)
		}
		if !exists(workDirOf(d, ref)) {
			t.Error("ReconcileImages tore down image after Close")
		}
	})
}

func TestLifecycleReviewFixes(t *testing.T) {
	t.Run("draining declines before creds and resolve", func(t *testing.T) {
		var resolved atomic.Bool
		d, _ := newTestDriver(t, WithImageResolver(func(ctx context.Context, ref string, k authn.Keychain, auth *client.AuthConfig) (*ResolvedImage, error) {
			resolved.Store(true)
			return staticResolver(testDiffIDs)(ctx, ref, k, auth)
		}))
		d.draining.Store(true)
		_, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: "example.com/app:v1", HolderID: "h1", AuthKey: "missing"})
		if !errors.Is(err, client.ErrNotSupported) {
			t.Fatalf("PrepareImage while draining = %v, want ErrNotSupported", err)
		}
		if resolved.Load() {
			t.Error("resolver called while draining")
		}
	})

	t.Run("zero declineTTL does not pin resolvedMeta", func(t *testing.T) {
		d1, d2 := digestOf("declined"), digestOf("ok")
		var cur atomic.Pointer[string]
		cur.Store(&d1)
		var fake *fakeProvider
		var d *Driver
		d, fake = newTestDriver(t,
			WithDeclineTTL(0),
			WithImageResolver(func(_ context.Context, _ string, _ authn.Keychain, _ *client.AuthConfig) (*ResolvedImage, error) {
				return &ResolvedImage{Digest: *cur.Load(), Config: &v1.Config{}, DiffIDs: testDiffIDs, LayerDigests: testDiffIDs}, nil
			}),
			WithLayerMounter(func(ctx context.Context, env *MountEnv) (*MountedLayers, error) {
				if env.ImageDigest == d1 {
					return nil, client.ErrNotSupported
				}
				return fake.mountLayers(ctx, env)
			}),
		)
		const ref = "example.com/app:latest"
		if _, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: ref, HolderID: "h1", AuthKey: testAuthKey}); !errors.Is(err, client.ErrNotSupported) {
			t.Fatalf("first PrepareImage = %v, want ErrNotSupported", err)
		}
		cur.Store(&d2)
		res, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: ref, HolderID: "h1", AuthKey: testAuthKey})
		if err != nil {
			t.Fatalf("second PrepareImage = %v, want nil", err)
		}
		if res.ImageDigest != d2 {
			t.Errorf("ImageDigest = %s, want %s", res.ImageDigest, d2)
		}
	})

	t.Run("reconcile returns ErrUnavailable for inflight dead or repreparing image", func(t *testing.T) {
		var missing atomic.Bool
		d, _ := newTestDriver(t, withStat(func(name string) (os.FileInfo, error) {
			if missing.Load() {
				return nil, os.ErrNotExist
			}
			return os.Stat(name)
		}))
		const ref = "example.com/app:v1"
		prepare(t, d, ref, "h1")
		imageKey := CanonicalImageRef(ref, digestOf(ref))
		missing.Store(true)
		d.mu.Lock()
		op := d.beginOpLocked(imageKey)
		d.mu.Unlock()
		if _, err := d.ReconcileImages(t.Context(), rootA(d), []string{"h1"}, testSnapshot); !errors.Is(err, ErrUnavailable) {
			t.Errorf("ReconcileImages with dead inflight image = %v, want ErrUnavailable", err)
		}
		d.mu.Lock()
		op.repreparing = true
		delete(d.images, imageKey)
		d.mu.Unlock()
		if _, err := d.ReconcileImages(t.Context(), rootA(d), []string{"h1"}, testSnapshot); !errors.Is(err, ErrUnavailable) {
			t.Errorf("ReconcileImages during reprepare = %v, want ErrUnavailable", err)
		}
		d.mu.Lock()
		d.endOpLocked(imageKey, op)
		d.mu.Unlock()
	})

	t.Run("orphan sweep with corrupt metadata unmounts known mount roots", func(t *testing.T) {
		d, _ := newTestDriver(t)
		orphan := filepath.Join(d.workDir, "corrupt")
		if err := os.MkdirAll(orphan, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(orphan, imageMetadataFile), []byte("{bad"), 0o600); err != nil {
			t.Fatal(err)
		}
		bind := d.bindDir(rootA(d), orphan)
		if err := os.MkdirAll(bind, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := mounts(d).BindReadOnly(orphan, bind); err != nil {
			t.Fatal(err)
		}
		if _, err := d.sweepOrphanWorkDirs(t.Context(), true); err != nil {
			t.Fatalf("sweepOrphanWorkDirs: %v", err)
		}
		if exists(bind) {
			t.Errorf("bind dir %s still present after corrupt orphan sweep", bind)
		}
	})

	t.Run("startIdleTimerLocked rejects closed driver", func(t *testing.T) {
		d, _ := newTestDriver(t, WithIdleTTL(time.Hour))
		if err := d.Close(); err != nil {
			t.Fatal(err)
		}
		d.mu.Lock()
		started := d.startIdleTimerLocked(&mountedImage{})
		d.mu.Unlock()
		if started {
			t.Error("startIdleTimerLocked returned true after Close")
		}
	})

	t.Run("reconcile unbinds busy image root once other root op completes", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			const ref = "example.com/busy-unbind:v1"
			d, _ := newTestDriver(t, WithIdleTTL(0))
			prepareIn(t, d, rootA(d), ref, "a")
			prepareIn(t, d, rootB(d), ref, "b")
			workDir := workDirOf(d, ref)
			bindA := d.bindDir(rootA(d), workDir)
			bindB := d.bindDir(rootB(d), workDir)

			// Start an op on rootB (ReleaseImage) that blocks inside unmountHook,
			// keeping d.ops[imageKey] busy while rootA reconciles to zero holders.
			blockB := make(chan struct{})
			enteredB := make(chan struct{})
			mounts(d).unmountHook = func(target string) {
				if target == bindB {
					close(enteredB)
					<-blockB
				}
			}
			relErr := make(chan error, 1)
			go func() {
				relErr <- d.ReleaseImage(t.Context(), rootB(d), &client.ReleaseRequest{HolderID: "b"})
			}()
			<-enteredB

			// Reconcile rootA to empty while rootB's op holds d.ops[imageKey].
			// Must return immediately without blocking on rootB's op.
			reconcile(t, d, rootA(d))

			// Unblock rootB's op; it should drain rootA's deferred unbind and tear down
			// the now-unused image.
			close(blockB)
			if err := <-relErr; err != nil {
				t.Fatalf("ReleaseImage(rootB): %v", err)
			}
			if mounts(d).source(bindA) != "" {
				t.Errorf("bindA %s still mounted after rootB op completed", bindA)
			}
			if exists(workDir) {
				t.Errorf("workDir %s still exists after all holders gone", workDir)
			}
		})
	})

	t.Run("reconcile unbinds busy image root while other root retains holder", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			const ref = "example.com/busy-unbind-keep:v1"
			d, _ := newTestDriver(t, WithIdleTTL(0))
			prepareIn(t, d, rootA(d), ref, "a")
			prepareIn(t, d, rootB(d), ref, "b1")
			prepareIn(t, d, rootB(d), ref, "b2")
			workDir := workDirOf(d, ref)
			bindA := d.bindDir(rootA(d), workDir)

			// Hold d.ops[imageKey] via a synthetic op (representing a concurrent op on
			// rootB) while ReconcileImages clears rootA's last holder, then simulate
			// a second op on rootB releasing b1 while b2 stays active.
			imageKey := CanonicalImageRef(ref, digestOf(ref))
			d.mu.Lock()
			op := d.beginOpLocked(imageKey)
			d.mu.Unlock()

			reconcile(t, d, rootA(d))

			// Drain pending unbinds as the owning op completes (rootB still holds b1+b2).
			d.mu.Lock()
			d.drainPendingUnbindsLocked(t.Context(), imageKey)
			d.endOpLocked(imageKey, op)
			d.mu.Unlock()

			if mounts(d).source(bindA) != "" {
				t.Errorf("bindA %s still mounted after pending unbind drained", bindA)
			}
			if !exists(workDir) {
				t.Errorf("workDir %s removed while rootB still has holders", workDir)
			}
		})
	})
}
